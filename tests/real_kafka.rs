//! Opt-in tests against an isolated, explicitly configured Kafka broker.

use rdkafka::{
    config::ClientConfig,
    consumer::{BaseConsumer, Consumer},
    Message, Offset, TopicPartitionList,
};
use std::{env, time::Duration};
use vectrune_kafka::producer::{PlaintextProducer, SendError};

#[test]
#[ignore = "requires an isolated plaintext broker and a pre-created single-partition topic"]
fn acknowledged_records_can_be_read_back() {
    let bootstrap = env::var("VECTRUNE_KAFKA_TEST_BOOTSTRAP").expect("test bootstrap required");
    let topic = env::var("VECTRUNE_KAFKA_TEST_TOPIC").expect("test topic required");
    let mut producer = PlaintextProducer::new(&bootstrap, 10_000).unwrap();
    let key = b"vectrune-test-key";
    let payload = b"vectrune-test-payload";
    let first = producer.send(&topic, Some(key), payload).unwrap();
    let second = producer.send(&topic, None, b"second").unwrap();
    assert_eq!(first.partition, 0);
    assert_eq!(second.partition, 0);
    assert_eq!(second.offset, first.offset + 1);
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("group.id", "vectrune-integration-manual")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .create()
        .expect("consumer creation");
    let mut assignments = TopicPartitionList::new();
    assignments
        .add_partition_offset(&topic, first.partition, Offset::Offset(first.offset))
        .unwrap();
    consumer.assign(&assignments).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    let mut received = Vec::new();
    while received.len() < 2 && std::time::Instant::now() < deadline {
        if let Some(result) = consumer.poll(Duration::from_millis(100)) {
            let message = result.expect("consumer poll");
            received.push((
                message.offset(),
                message.key().map(|value| value.to_vec()),
                message.payload().map(|value| value.to_vec()),
            ));
        }
    }
    assert_eq!(
        received,
        vec![
            (first.offset, Some(key.to_vec()), Some(payload.to_vec())),
            (second.offset, None, Some(b"second".to_vec()))
        ]
    );
}

#[test]
#[ignore = "requires an explicitly configured unavailable bootstrap address"]
fn unavailable_broker_is_not_reported_as_success() {
    let bootstrap =
        env::var("VECTRUNE_KAFKA_TEST_UNAVAILABLE").expect("unavailable address required");
    let topic = env::var("VECTRUNE_KAFKA_TEST_TOPIC").expect("test topic required");
    let mut producer = PlaintextProducer::new(&bootstrap, 1500).unwrap();
    assert_eq!(
        producer.send(&topic, None, b"test"),
        Err(SendError::DeliveryUnknown)
    );
    assert_eq!(
        producer.send(&topic, None, b"test"),
        Err(SendError::ProducerUnavailable)
    );
}
