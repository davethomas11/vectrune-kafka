//! This tests the client and a Kafka protocol mock, not the connector ABI.

use rdkafka::{
    client::ClientContext,
    config::ClientConfig,
    consumer::{BaseConsumer, Consumer},
    message::{BorrowedMessage, Message},
    mocking::MockCluster,
    producer::{BaseProducer, BaseRecord, DeliveryResult, Producer, ProducerContext},
    Offset, TopicPartitionList,
};
use std::{sync::mpsc, time::Duration};
use vectrune_kafka::producer::{PlaintextProducer, SendError};

struct DeliveryContext(mpsc::Sender<Result<(i32, i64), ()>>);
impl ClientContext for DeliveryContext {}
impl ProducerContext for DeliveryContext {
    type DeliveryOpaque = ();

    fn delivery(&self, result: &DeliveryResult<'_>, _: ()) {
        let report = result
            .as_ref()
            .map(|message| (message.partition(), message.offset()))
            .map_err(|_| ());
        self.0.send(report).expect("receiver remains alive");
    }
}

fn producer(
    bootstrap: &str,
    reports: mpsc::Sender<Result<(i32, i64), ()>>,
) -> BaseProducer<DeliveryContext> {
    ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("enable.idempotence", "true")
        .set("message.timeout.ms", "2000")
        .set("socket.timeout.ms", "1000")
        .create_with_context(DeliveryContext(reports))
        .expect("create producer")
}

fn wait_for_message(consumer: &BaseConsumer) -> rdkafka::message::OwnedMessage {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        assert!(std::time::Instant::now() < deadline, "consumer timed out");
        if let Some(result) = consumer.poll(Duration::from_millis(100)) {
            let message: BorrowedMessage<'_> = result.expect("consumer poll");
            return message.detach();
        }
    }
}

#[test]
fn reports_broker_ack_and_reads_the_published_record() {
    let cluster = MockCluster::new(1).expect("create mock cluster");
    cluster.create_topic("events", 1, 1).expect("create topic");
    let (sender, receiver) = mpsc::channel();
    let producer = producer(&cluster.bootstrap_servers(), sender);
    producer
        .send(
            BaseRecord::to("events")
                .partition(0)
                .key("key")
                .payload("hello"),
        )
        .expect("enqueue");
    producer
        .flush(Duration::from_secs(10))
        .expect("flush producer");
    let (partition, offset) = receiver
        .try_recv()
        .expect("delivery callback")
        .expect("broker acknowledgement");
    assert_eq!((partition, offset), (0, 0));

    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", "manual-reader")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .create()
        .expect("create consumer");
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset("events", 0, Offset::Beginning)
        .unwrap();
    consumer.assign(&assignment).expect("assign partition");
    let message = wait_for_message(&consumer);
    assert_eq!(message.topic(), "events");
    assert_eq!((message.partition(), message.offset()), (0, 0));
    assert_eq!(message.key(), Some(b"key".as_slice()));
    assert_eq!(message.payload(), Some(b"hello".as_slice()));
}

#[test]
fn enqueue_is_not_a_delivery_acknowledgement() {
    let cluster = MockCluster::new(1).expect("create mock cluster");
    cluster.create_topic("events", 1, 1).expect("create topic");
    cluster.broker_down(-1).expect("stop mock brokers");
    let (sender, receiver) = mpsc::channel();
    let producer = producer(&cluster.bootstrap_servers(), sender);
    producer
        .send(BaseRecord::to("events").key("key").payload("hello"))
        .expect("local enqueue can succeed while broker is down");
    assert!(
        receiver.try_recv().is_err(),
        "enqueue is not an acknowledgement"
    );
    producer
        .flush(Duration::from_secs(10))
        .expect("delivery failure was reported");
    assert!(receiver.try_recv().expect("delivery callback").is_err());
}

#[test]
fn prototype_producer_reports_acknowledgement_and_unknown_delivery() {
    let cluster = MockCluster::new(1).expect("create mock cluster");
    cluster.create_topic("events", 1, 1).expect("create topic");
    let mut producer = PlaintextProducer::new(&cluster.bootstrap_servers(), 2000).unwrap();
    assert_eq!(
        producer.send("events", Some(b"key"), b"hello").unwrap(),
        vectrune_kafka::producer::Acknowledgement {
            partition: 0,
            offset: 0
        }
    );
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", "prototype-reader")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .create()
        .unwrap();
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset("events", 0, Offset::Beginning)
        .unwrap();
    consumer.assign(&assignment).unwrap();
    let record = wait_for_message(&consumer);
    assert_eq!(record.key(), Some(b"key".as_slice()));
    assert_eq!(record.payload(), Some(b"hello".as_slice()));
    assert_eq!((record.partition(), record.offset()), (0, 0));
    assert_eq!(
        producer.send("../bad", None, b"secret"),
        Err(SendError::InvalidInput)
    );
    cluster.broker_down(-1).expect("stop mock brokers");
    assert_eq!(
        producer.send("events", None, b"secret"),
        Err(SendError::DeliveryUnknown)
    );
    cluster.broker_up(-1).expect("restart mock brokers");
    assert_eq!(
        producer.send("events", None, b"second"),
        Err(SendError::ProducerUnavailable)
    );
}

#[test]
fn prototype_producer_rejects_bad_config_and_records() {
    for (bootstrap, timeout) in [
        ("", 1000),
        ("localhost:9092,", 1000),
        ("user@host:9092", 1000),
        ("localhost:9092\n", 1000),
        ("localhost:9092", 999),
        ("localhost:9092", 60001),
    ] {
        assert!(matches!(
            PlaintextProducer::new(bootstrap, timeout),
            Err(SendError::InvalidInput)
        ));
    }
    let cluster = MockCluster::new(1).unwrap();
    let mut producer = PlaintextProducer::new(&cluster.bootstrap_servers(), 1000).unwrap();
    for topic in ["", ".", "..", "bad/topic"] {
        assert_eq!(
            producer.send(topic, None, b"data"),
            Err(SendError::InvalidInput)
        );
    }
    assert_eq!(
        producer.send("events", None, &vec![0; 1024 * 1024 + 1]),
        Err(SendError::InvalidInput)
    );
    assert_eq!(
        producer.send("events", Some(&vec![0; 1024 * 1024 + 1]), b""),
        Err(SendError::InvalidInput)
    );
}
