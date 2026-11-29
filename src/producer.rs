//! Experimental Rust-only plaintext producer; not connected to the native ABI.

use rdkafka::{
    client::ClientContext,
    config::{ClientConfig, RDKafkaLogLevel},
    producer::{BaseProducer, BaseRecord, DeliveryResult, ProducerContext},
    Message,
};
use std::{
    fmt,
    sync::mpsc,
    time::{Duration, Instant},
};

#[derive(Debug, PartialEq, Eq)]
pub enum SendError {
    InvalidInput,
    ClientInitialization,
    NotEnqueued,
    DeliveryUnknown,
    ProducerUnavailable,
}

impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidInput => "invalid producer configuration or record",
            Self::ClientInitialization => "cannot initialize Kafka producer",
            Self::NotEnqueued => "record was not enqueued",
            Self::DeliveryUnknown => "delivery outcome is unknown",
            Self::ProducerUnavailable => "producer stopped after an unknown delivery outcome",
        })
    }
}
impl std::error::Error for SendError {}

#[derive(Debug, PartialEq, Eq)]
pub struct Acknowledgement {
    pub partition: i32,
    pub offset: i64,
}

struct Context;
impl ClientContext for Context {}
impl ProducerContext for Context {
    type DeliveryOpaque = Box<mpsc::Sender<Result<Acknowledgement, ()>>>;

    fn delivery(&self, result: &DeliveryResult<'_>, sender: Self::DeliveryOpaque) {
        let value = result
            .as_ref()
            .map(|message| Acknowledgement {
                partition: message.partition(),
                offset: message.offset(),
            })
            .map_err(|_| ());
        let _ = sender.send(value);
    }
}

/// One blocking, serialized producer instance. Only explicit plaintext is supported.
pub struct PlaintextProducer {
    producer: BaseProducer<Context>,
    timeout: Duration,
    stopped: bool,
}

impl PlaintextProducer {
    /// `delivery_timeout_ms` is the librdkafka message timeout, 1000–60000 ms.
    /// Creating a producer does not establish that a broker is reachable.
    pub fn new(bootstrap_servers: &str, delivery_timeout_ms: u32) -> Result<Self, SendError> {
        if bootstrap_servers.is_empty()
            || bootstrap_servers.len() > 4096
            || bootstrap_servers
                .bytes()
                .any(|c| c.is_ascii_whitespace() || c.is_ascii_control() || c == b'@')
            || bootstrap_servers.split(',').any(str::is_empty)
            || !(1000..=60_000).contains(&delivery_timeout_ms)
        {
            return Err(SendError::InvalidInput);
        }
        let producer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("security.protocol", "plaintext")
            .set("enable.idempotence", "true")
            .set("acks", "all")
            .set("message.timeout.ms", delivery_timeout_ms.to_string())
            .set_log_level(RDKafkaLogLevel::Emerg)
            .create_with_context(Context)
            .map_err(|_| SendError::ClientInitialization)?;
        Ok(Self {
            producer,
            timeout: Duration::from_millis(u64::from(delivery_timeout_ms)) + Duration::from_secs(2),
            stopped: false,
        })
    }

    /// A successful result is a broker acknowledgement, not downstream processing.
    /// Once enqueued, any failure is conservatively reported as delivery unknown.
    /// That outcome disables subsequent sends on this instance.
    pub fn send(
        &mut self,
        topic: &str,
        key: Option<&[u8]>,
        payload: &[u8],
    ) -> Result<Acknowledgement, SendError> {
        if self.stopped {
            return Err(SendError::ProducerUnavailable);
        }
        if topic.is_empty()
            || topic.len() > 249
            || topic == "."
            || topic == ".."
            || !topic
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
            || payload.len() > 1024 * 1024
            || key.is_some_and(|k| k.len() > 1024 * 1024)
        {
            return Err(SendError::InvalidInput);
        }
        let (sender, receiver) = mpsc::channel();
        let mut record = BaseRecord::with_opaque_to(topic, Box::new(sender)).payload(payload);
        if let Some(key) = key {
            record = record.key(key);
        }
        self.producer
            .send(record)
            .map_err(|_| SendError::NotEnqueued)?;
        let deadline = Instant::now() + self.timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                self.stopped = true;
                return Err(SendError::DeliveryUnknown);
            }
            self.producer
                .poll(remaining.min(Duration::from_millis(100)));
            match receiver.try_recv() {
                Ok(Ok(ack)) => return Ok(ack),
                Ok(Err(())) | Err(mpsc::TryRecvError::Disconnected) => {
                    self.stopped = true;
                    return Err(SendError::DeliveryUnknown);
                }
                Err(mpsc::TryRecvError::Empty) => {}
            }
        }
    }
}
