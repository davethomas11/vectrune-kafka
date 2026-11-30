//! Serial plaintext Kafka consumption with one pending record per instance.

use crate::{valid_bootstrap, valid_topic};
use rdkafka::{
    config::{ClientConfig, RDKafkaLogLevel},
    consumer::{BaseConsumer, CommitMode, Consumer},
    Message, Offset, TopicPartitionList,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::time::Duration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ConsumerConfig {
    security: crate::Security,
    bootstrap_servers: String,
    topic: String,
    group_id: String,
    offset_reset: OffsetReset,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum OffsetReset {
    Earliest,
    Latest,
}

#[derive(Debug)]
pub(crate) enum ReceiveError {
    InvalidConfig,
    Client,
    InvalidRecord,
    Pending,
    NoPending,
    Stopped,
}

pub(crate) struct PlaintextConsumer {
    client: BaseConsumer,
    pending: Option<TopicPartitionList>,
    stopped: bool,
}

impl PlaintextConsumer {
    pub(crate) fn new(config: ConsumerConfig) -> Result<Self, ReceiveError> {
        let crate::Security::Plaintext = config.security;
        if !valid_bootstrap(&config.bootstrap_servers)
            || !valid_topic(&config.topic)
            || config.group_id.is_empty()
            || config.group_id.len() > 255
            || config.group_id.chars().any(char::is_control)
        {
            return Err(ReceiveError::InvalidConfig);
        }
        let offset_reset = match config.offset_reset {
            OffsetReset::Earliest => "earliest",
            OffsetReset::Latest => "latest",
        };
        let client: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", config.bootstrap_servers)
            .set("security.protocol", "plaintext")
            .set("group.id", config.group_id)
            .set("auto.offset.reset", offset_reset)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("allow.auto.create.topics", "false")
            .set("session.timeout.ms", "10000")
            .set("heartbeat.interval.ms", "3000")
            .set("socket.timeout.ms", "10000")
            .set_log_level(RDKafkaLogLevel::Emerg)
            .create()
            .map_err(|_| ReceiveError::Client)?;
        client
            .subscribe(&[&config.topic])
            .map_err(|_| ReceiveError::Client)?;
        Ok(Self {
            client,
            pending: None,
            stopped: false,
        })
    }

    pub(crate) fn poll(&mut self) -> Result<Option<Value>, ReceiveError> {
        if self.stopped {
            return Err(ReceiveError::Stopped);
        }
        if self.pending.is_some() {
            return Err(ReceiveError::Pending);
        }
        match self.poll_record() {
            Ok(Some((event, offset))) => {
                self.pending = Some(offset);
                Ok(Some(event))
            }
            Ok(None) => Ok(None),
            Err(error) => {
                self.stopped = true;
                Err(error)
            }
        }
    }

    fn poll_record(&self) -> Result<Option<(Value, TopicPartitionList)>, ReceiveError> {
        let Some(message) = self.client.poll(Duration::from_millis(200)) else {
            return Ok(None);
        };
        let message = message.map_err(|_| ReceiveError::Client)?;
        let key = utf8(message.key())?;
        let payload = utf8(message.payload())?;
        let next = message
            .offset()
            .checked_add(1)
            .ok_or(ReceiveError::InvalidRecord)?;
        let mut offset = TopicPartitionList::new();
        offset
            .add_partition_offset(message.topic(), message.partition(), Offset::Offset(next))
            .map_err(|_| ReceiveError::InvalidRecord)?;
        let event = json!({
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
            "key": key,
            "payload": payload,
        });
        Ok(Some((event, offset)))
    }

    pub(crate) fn acknowledge(&mut self) -> Result<(), ReceiveError> {
        if self.stopped {
            return Err(ReceiveError::Stopped);
        }
        let Some(offset) = self.pending.take() else {
            return Err(ReceiveError::NoPending);
        };
        // No further records are polled while a handler is in flight. The
        // broker checks group ownership when committing this next offset.
        if self.client.assignment_lost() || self.client.commit(&offset, CommitMode::Sync).is_err() {
            self.stopped = true;
            return Err(ReceiveError::Client);
        }
        Ok(())
    }
}

fn utf8(value: Option<&[u8]>) -> Result<Option<&str>, ReceiveError> {
    value
        .map(|bytes| {
            if bytes.len() > 1024 * 1024 {
                return Err(ReceiveError::InvalidRecord);
            }
            std::str::from_utf8(bytes).map_err(|_| ReceiveError::InvalidRecord)
        })
        .transpose()
}
