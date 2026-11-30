//! Bounded, read-only queries of one Kafka partition at a time.

mod live;

use crate::{valid_bootstrap, valid_topic, Security};
use live::LiveTail;
use rdkafka::{
    config::{ClientConfig, RDKafkaLogLevel},
    consumer::{BaseConsumer, Consumer},
    error::KafkaError,
    Message, Offset, TopicPartitionList,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::{Duration, Instant};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
const READ_TIMEOUT: Duration = Duration::from_secs(3);
const MAX_PREVIEW_BYTES: usize = 2048;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObserverConfig {
    security: Security,
    bootstrap_servers: String,
    topic: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Query {
    partition: String,
    offset: String,
    limit: String,
}

pub(crate) struct Observer {
    client: BaseConsumer,
    live: LiveTail,
    topic: String,
}

impl Observer {
    pub(crate) fn new(config: ObserverConfig) -> Result<Self, &'static str> {
        let Security::Plaintext = config.security;
        if !valid_bootstrap(&config.bootstrap_servers) || !valid_topic(&config.topic) {
            return Err("Invalid Kafka broker or topic.");
        }
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", config.bootstrap_servers)
            .set("security.protocol", "plaintext")
            .set("group.id", "vectrune-topic-observer")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("allow.auto.create.topics", "false")
            .set("auto.offset.reset", "error")
            .set("enable.partition.eof", "true")
            .set("queued.max.messages.kbytes", "1024")
            .set_log_level(RDKafkaLogLevel::Emerg);
        let client = client_config
            .create()
            .map_err(|_| "Could not initialize Kafka observer.")?;
        let live = LiveTail::new(
            client_config
                .create()
                .map_err(|_| "Could not initialize Kafka live feed.")?,
        );
        Ok(Self {
            client,
            live,
            topic: config.topic,
        })
    }

    pub(crate) fn receive(&mut self, acknowledge: bool) -> Result<Value, &'static str> {
        if acknowledge {
            self.live.acknowledge()?;
            Ok(Value::Null)
        } else {
            Ok(self
                .live
                .poll(&self.topic)?
                .map_or(Value::Null, |event| json!({"event":event})))
        }
    }

    pub(crate) fn query(&self, query: Query) -> Result<Value, &'static str> {
        let partition = query
            .partition
            .parse::<i32>()
            .ok()
            .filter(|id| *id >= 0)
            .ok_or("Partition must be a nonnegative integer.")?;
        let limit = query
            .limit
            .parse::<u16>()
            .ok()
            .filter(|n| (1..=100).contains(n))
            .ok_or("Limit must be an integer from 1 to 100.")?;
        let metadata = self
            .client
            .fetch_metadata(Some(&self.topic), REQUEST_TIMEOUT)
            .map_err(|_| "Could not reach the Kafka broker.")?;
        let topic = metadata
            .topics()
            .iter()
            .find(|topic| {
                topic.name() == self.topic
                    && topic.error().is_none()
                    && !topic.partitions().is_empty()
            })
            .ok_or("Topic is unavailable on the broker.")?;
        let partitions = topic
            .partitions()
            .iter()
            .map(|partition| partition.id())
            .collect::<Vec<_>>();
        if !partitions.contains(&partition) {
            return Err("This partition does not exist on the topic.");
        }
        let (low, high) = self
            .client
            .fetch_watermarks(&self.topic, partition, REQUEST_TIMEOUT)
            .map_err(|_| "Could not read partition offsets.")?;
        let start = match query.offset.as_str() {
            "earliest" => low,
            "latest" => high.saturating_sub(i64::from(limit)).max(low),
            offset => offset
                .parse::<i64>()
                .ok()
                .filter(|n| (low..=high).contains(n))
                .ok_or("Enter earliest, latest, or an offset within the retained range.")?,
        };
        let (records, timed_out) = if start == high {
            (Vec::new(), false)
        } else {
            let mut assignment = TopicPartitionList::new();
            assignment
                .add_partition_offset(&self.topic, partition, Offset::Offset(start))
                .map_err(|_| "Could not set the query offset.")?;
            // Manual assignment performs no subscription or group rebalance.
            self.client
                .assign(&assignment)
                .map_err(|_| "Could not assign the partition.")?;
            let result = self.read(partition, start, high, usize::from(limit));
            self.client
                .unassign()
                .map_err(|_| "Could not clear the observer assignment.")?;
            result?
        };
        Ok(json!({
            "topic": self.topic,
            "partitions": partitions,
            "earliest": low.to_string(),
            "end": high.to_string(),
            "records": records,
            "timed_out": timed_out,
        }))
    }

    fn read(
        &self,
        partition: i32,
        start: i64,
        end: i64,
        limit: usize,
    ) -> Result<(Vec<Value>, bool), &'static str> {
        let deadline = Instant::now() + READ_TIMEOUT;
        let mut records = Vec::new();
        while records.len() < limit {
            let wait = deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(100));
            if wait.is_zero() {
                return Ok((records, true));
            }
            match self.client.poll(wait) {
                None => {}
                Some(Err(KafkaError::PartitionEOF(_))) => break,
                Some(Err(_)) => {
                    return Err("Kafka could not read this offset range. Refresh to retry.")
                }
                Some(Ok(message)) => {
                    if message.partition() != partition || message.offset() < start {
                        continue;
                    }
                    if message.offset() >= end {
                        break;
                    }
                    records.push(record_json(&message));
                    if message.offset() >= end - 1 {
                        break;
                    }
                }
            }
        }
        Ok((records, false))
    }
}

fn record_json(message: &impl Message) -> Value {
    let (key, key_preview) = preview(message.key());
    let (payload, payload_preview) = preview(message.payload());
    json!({
        "partition": message.partition(),
        "offset": message.offset().to_string(),
        "timestamp": message.timestamp().to_millis(),
        "key": key,
        "payload": payload,
        "preview": key_preview || payload_preview,
    })
}

fn preview(bytes: Option<&[u8]>) -> (Option<String>, bool) {
    let Some(bytes) = bytes else {
        return (None, false);
    };
    let clipped = &bytes[..bytes.len().min(MAX_PREVIEW_BYTES)];
    let preview = bytes.len() != clipped.len() || std::str::from_utf8(clipped).is_err();
    (Some(String::from_utf8_lossy(clipped).into_owned()), preview)
}
