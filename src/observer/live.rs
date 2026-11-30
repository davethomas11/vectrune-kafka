//! Best-effort live observation with no Kafka offset commits.

use rdkafka::{
    consumer::{BaseConsumer, Consumer},
    error::KafkaError,
    Offset, TopicPartitionList,
};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    time::{Duration, Instant},
};

const WINDOW: Duration = Duration::from_millis(200);
const HEARTBEAT: Duration = Duration::from_secs(2);
const RETRY: Duration = Duration::from_secs(1);
const FEED_LIMIT: usize = 8;
const BATCH_LIMIT: usize = 32;

pub(super) struct LiveTail {
    client: BaseConsumer,
    assigned: bool,
    pending: bool,
    next_poll: Instant,
    last_emit: Option<Instant>,
    status: &'static str,
    records: VecDeque<Value>,
    count: u64,
}

impl LiveTail {
    pub(super) fn new(client: BaseConsumer) -> Self {
        Self {
            client,
            assigned: false,
            pending: false,
            next_poll: Instant::now(),
            last_emit: None,
            status: "Connecting to Kafka…",
            records: VecDeque::with_capacity(FEED_LIMIT),
            count: 0,
        }
    }

    pub(super) fn acknowledge(&mut self) -> Result<(), &'static str> {
        if !std::mem::take(&mut self.pending) {
            return Err("No pending observer update.");
        }
        // Only release the ABI update. This client never commits to Kafka.
        Ok(())
    }

    pub(super) fn poll(&mut self, topic: &str) -> Result<Option<Value>, &'static str> {
        if self.pending {
            return Err("The previous observer update is pending.");
        }
        let now = Instant::now();
        if now < self.next_poll {
            return Ok(None);
        }
        let previous_status = self.status;
        let mut arrivals = 0;

        if !self.assigned {
            match self.assign_tail(topic) {
                Ok(()) => {
                    self.assigned = true;
                    self.status = "Watching for new records";
                }
                Err(()) => {
                    self.status = "Live feed unavailable · retrying";
                    self.next_poll = Instant::now() + RETRY;
                }
            }
        }

        if self.assigned {
            let deadline = Instant::now() + WINDOW;
            self.next_poll = deadline;
            while arrivals < BATCH_LIMIT {
                let wait = deadline.saturating_duration_since(Instant::now());
                if wait.is_zero() {
                    break;
                }
                match self.client.poll(wait) {
                    Some(Ok(message)) => {
                        let record = super::record_json(&message);
                        if self.records.len() == FEED_LIMIT {
                            self.records.pop_back();
                        }
                        self.records.push_front(record);
                        self.count = self.count.saturating_add(1);
                        arrivals += 1;
                    }
                    Some(Err(KafkaError::PartitionEOF(_))) => {}
                    Some(Err(_)) => {
                        let _ = self.client.unassign();
                        self.assigned = false;
                        self.status = "Live feed interrupted · reconnecting";
                        self.next_poll = Instant::now() + RETRY;
                        break;
                    }
                    None => break,
                }
            }
        }

        if arrivals == 0
            && previous_status == self.status
            && self
                .last_emit
                .is_some_and(|last| last.elapsed() < HEARTBEAT)
        {
            return Ok(None);
        }
        self.last_emit = Some(Instant::now());
        self.pending = true;
        Ok(Some(json!({
            "status": self.status,
            "count": self.count,
            "arrivals": arrivals.min(self.records.len()),
            "records": self.records,
        })))
    }

    fn assign_tail(&self, topic: &str) -> Result<(), ()> {
        let metadata = self
            .client
            .fetch_metadata(Some(topic), super::REQUEST_TIMEOUT)
            .map_err(|_| ())?;
        let topic = metadata
            .topics()
            .iter()
            .find(|entry| {
                entry.name() == topic && entry.error().is_none() && !entry.partitions().is_empty()
            })
            .ok_or(())?;
        let mut assignment = TopicPartitionList::new();
        for partition in topic.partitions() {
            assignment
                .add_partition_offset(topic.name(), partition.id(), Offset::End)
                .map_err(|_| ())?;
        }
        self.client.assign(&assignment).map_err(|_| ())
    }
}
