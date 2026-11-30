//! Exercise the native ABI against librdkafka's local protocol mock.

use rdkafka::{
    config::ClientConfig,
    consumer::{BaseConsumer, Consumer},
    mocking::MockCluster,
    Message, Offset, TopicPartitionList,
};
use serde_json::{json, Value};
use std::{ffi::c_void, ptr, slice, time::Duration};
use vectrune_kafka::{
    vectrune_extension_create, vectrune_extension_destroy, vectrune_extension_free,
    vectrune_extension_invoke, Buffer,
};

struct AbiInstance(*mut c_void);

fn take_response(buffer: Buffer) -> Value {
    assert!(!buffer.data.is_null(), "ABI response buffer is null");
    unsafe {
        let response = serde_json::from_slice(slice::from_raw_parts(buffer.data, buffer.len));
        vectrune_extension_free(buffer);
        response.expect("valid ABI JSON response")
    }
}

fn empty_buffer() -> Buffer {
    Buffer {
        data: ptr::null_mut(),
        len: 0,
    }
}

impl AbiInstance {
    fn new(bootstrap: &str) -> Self {
        Self::create(json!({"producer": {
            "security": "plaintext",
            "bootstrap_servers": bootstrap,
            "delivery_timeout_ms": 2000
        }}))
    }

    fn consumer(bootstrap: &str, topic: &str, group: &str) -> Self {
        Self::create(json!({"consumer": {
            "security": "plaintext", "bootstrap_servers": bootstrap, "topic": topic,
            "group_id": group, "offset_reset": "earliest"
        }}))
    }

    fn create(config: Value) -> Self {
        let config = serde_json::to_vec(&config).unwrap();
        let mut instance = ptr::null_mut();
        let mut buffer = empty_buffer();
        let status = unsafe {
            vectrune_extension_create(config.as_ptr(), config.len(), &mut instance, &mut buffer)
        };
        let response = take_response(buffer);
        assert_eq!(status, 0, "{response}");
        assert!(!instance.is_null());
        Self(instance)
    }

    fn invoke(&mut self, action: &str, input: Value) -> (i32, Value) {
        let request =
            serde_json::to_vec(&json!({"version":1,"action":action,"input":input})).unwrap();
        let mut buffer = empty_buffer();
        let status = unsafe {
            vectrune_extension_invoke(self.0, request.as_ptr(), request.len(), &mut buffer)
        };
        (status, take_response(buffer))
    }
}

impl Drop for AbiInstance {
    fn drop(&mut self) {
        unsafe { vectrune_extension_destroy(self.0) }
    }
}

#[test]
fn abi_acknowledgements_match_mock_broker_records() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("events", 1, 1).unwrap();
    let mut instance = AbiInstance::new(&cluster.bootstrap_servers());
    assert_eq!(
        instance.invoke("extension.describe", Value::Null),
        (
            0,
            json!({"version":1,"owner":"kafka","sections":["Kafka","KafkaConsumer","KafkaObserver"],"actions":["kafka.publish","kafka.observe"],"sources":["KafkaConsumer", "KafkaObserver"],"execution":1})
        )
    );
    let inputs = [
        json!({"topic":"events","key":"clé","payload":"hello 🌍"}),
        json!({"topic":"events","key":"","payload":""}),
        json!({"topic":"events","payload":"no key"}),
    ];
    let mut offsets = Vec::new();
    for input in inputs {
        let (status, body) = instance.invoke("kafka.publish", input);
        assert_eq!(status, 0, "{body}");
        assert_eq!(body["partition"], 0);
        offsets.push(body["offset"].as_i64().unwrap());
    }
    assert_eq!(offsets, vec![0, 1, 2]);

    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", "abi-mock-reader")
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .create()
        .unwrap();
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset("events", 0, Offset::Offset(offsets[0]))
        .unwrap();
    consumer.assign(&assignment).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut records = Vec::new();
    while records.len() < offsets.len() && std::time::Instant::now() < deadline {
        if let Some(result) = consumer.poll(Duration::from_millis(100)) {
            let message = result.expect("consumer poll");
            records.push((
                message.offset(),
                message.key().map(|value| value.to_vec()),
                message.payload().map(|value| value.to_vec()),
            ));
        }
    }
    assert_eq!(
        records,
        vec![
            (
                offsets[0],
                Some("clé".as_bytes().to_vec()),
                Some("hello 🌍".as_bytes().to_vec())
            ),
            (offsets[1], Some(vec![]), Some(vec![])),
            (offsets[2], None, Some(b"no key".to_vec())),
        ]
    );
}

#[test]
fn abi_disables_producer_after_unknown_delivery_even_when_broker_returns() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("events", 1, 1).unwrap();
    let mut instance = AbiInstance::new(&cluster.bootstrap_servers());
    let input = json!({"topic":"events","payload":"private"});
    let (status, body) = instance.invoke("kafka.publish", input.clone());
    assert_eq!(status, 0, "{body}");
    cluster.broker_down(-1).unwrap();
    assert_eq!(
        instance.invoke("kafka.publish", input.clone()),
        (5, json!({"error":"delivery_unknown"}))
    );
    cluster.broker_up(-1).unwrap();
    assert_eq!(
        instance.invoke("kafka.publish", input),
        (6, json!({"error":"producer_unavailable"}))
    );
    assert_eq!(
        instance.invoke("kafka.poll", Value::Null),
        (2, json!({"error":"Kafka operations are not implemented"}))
    );
}

#[test]
fn generic_execution_reports_connector_owned_delivery_outcomes() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("events", 1, 1).unwrap();
    let mut instance = AbiInstance::new(&cluster.bootstrap_servers());
    let invoke = |instance: &mut AbiInstance, record| {
        instance.invoke(
            "extension.execute",
            json!({"action":"kafka.publish","input":record}),
        )
    };
    assert_eq!(
        invoke(
            &mut instance,
            json!({"topic":"bad/topic","payload":"secret"})
        ),
        (0, json!({"outcome":"failed"}))
    );
    assert_eq!(
        invoke(&mut instance, json!({"topic":"events","payload":"ok"})),
        (
            0,
            json!({"outcome":"acknowledged","result":{"partition":0,"offset":0}})
        )
    );
    cluster.broker_down(-1).unwrap();
    assert_eq!(
        invoke(&mut instance, json!({"topic":"events","payload":"private"})),
        (0, json!({"outcome":"unknown"}))
    );
    cluster.broker_up(-1).unwrap();
    assert_eq!(
        invoke(&mut instance, json!({"topic":"events","payload":"private"})),
        (0, json!({"outcome":"failed"}))
    );
    assert_eq!(
        instance.invoke(
            "extension.execute",
            json!({"action":"kafka.info","input":null})
        ),
        (1, json!({"error":"invalid input"}))
    );
}

#[test]
fn abi_limits_keys_and_payloads_by_utf8_bytes_without_stopping_producer() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("events", 1, 1).unwrap();
    let mut instance = AbiInstance::new(&cluster.bootstrap_servers());
    let oversized = "é".repeat(512 * 1024 + 1);
    for input in [
        json!({"topic":"events","key":oversized,"payload":"ok"}),
        json!({"topic":"events","payload":oversized}),
    ] {
        assert_eq!(
            instance.invoke("kafka.publish", input),
            (1, json!({"error":"invalid input"}))
        );
    }
    let (status, body) = instance.invoke("kafka.publish", json!({"topic":"events","payload":"ok"}));
    assert_eq!(status, 0, "{body}");
    assert_eq!(body, json!({"partition":0,"offset":0}));
}

fn next_event(instance: &mut AbiInstance, phase: &str) -> Value {
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    loop {
        let (status, body) = instance.invoke("extension.poll", Value::Null);
        assert_eq!(status, 0, "{body}");
        if !body.is_null() {
            return body["event"].clone();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "consumer poll timed out during {phase}"
        );
    }
}

fn check_consumer_replay(bootstrap: &str, topic: &str) {
    let mut producer = AbiInstance::new(bootstrap);
    for (key, payload) in [(Some("clé"), "first"), (None, "second")] {
        let (status, body) = producer.invoke(
            "kafka.publish",
            json!({"topic":topic,"key":key,"payload":payload}),
        );
        assert_eq!(status, 0, "{body}");
    }
    let group = format!(
        "vectrune-consumer-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let mut consumer = AbiInstance::consumer(bootstrap, topic, &group);
    assert_eq!(consumer.invoke("extension.ack", Value::Null).0, 1);
    let first = next_event(&mut consumer, "initial read");
    assert_eq!(first["topic"], topic);
    assert_eq!(first["partition"], 0);
    assert_eq!(first["key"], "clé");
    assert_eq!(first["payload"], "first");
    assert_eq!(consumer.invoke("extension.poll", Value::Null).0, 1);
    drop(consumer);

    let mut replay = AbiInstance::consumer(bootstrap, topic, &group);
    assert_eq!(
        next_event(&mut replay, "replay after uncommitted read"),
        first
    );
    assert_eq!(
        replay.invoke("extension.ack", Value::Null),
        (0, Value::Null)
    );
    drop(replay);

    let mut resumed = AbiInstance::consumer(bootstrap, topic, &group);
    let second = next_event(&mut resumed, "resume after commit");
    assert_eq!(second["payload"], "second");
    assert!(second["key"].is_null());
    assert_eq!(second["offset"], first["offset"].as_i64().unwrap() + 1);
    assert_eq!(
        resumed.invoke("extension.ack", Value::Null),
        (0, Value::Null)
    );
}

#[test]
fn consumer_replays_unacknowledged_records_and_resumes_after_commit() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("consumer-events", 1, 1).unwrap();
    check_consumer_replay(&cluster.bootstrap_servers(), "consumer-events");
}

#[test]
#[ignore = "requires an isolated plaintext broker and a fresh single-partition topic"]
fn real_broker_consumer_replay_and_commit() {
    let bootstrap = std::env::var("VECTRUNE_KAFKA_TEST_BOOTSTRAP").unwrap();
    let topic = std::env::var("VECTRUNE_KAFKA_CONSUMER_TEST_TOPIC").unwrap();
    check_consumer_replay(&bootstrap, &topic);
}

#[test]
fn observes_bounded_offset_ranges_repeatedly() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("observations", 1, 1).unwrap();
    let mut producer = AbiInstance::new(&cluster.bootstrap_servers());
    for payload in ["first", "second", "third"] {
        let (status, _) = producer.invoke(
            "kafka.publish",
            json!({"topic":"observations","key":"key","payload":payload}),
        );
        assert_eq!(status, 0);
    }
    let mut observer = AbiInstance::create(json!({"observer": {
        "security": "plaintext",
        "bootstrap_servers": cluster.bootstrap_servers(),
        "topic": "observations"
    }}));
    let mut query = |partition: &str, offset: &str, limit: &str| {
        let (status, body) = observer.invoke(
            "extension.execute",
            json!({
                "action": "kafka.observe",
                "input": {"partition": partition, "offset": offset, "limit": limit}
            }),
        );
        assert_eq!(status, 0, "{body}");
        assert_eq!(body["outcome"], "acknowledged", "{body}");
        body["result"].clone()
    };
    let latest = query("0", "latest", "2");
    assert_eq!(latest["end"], "3");
    assert_eq!(latest["records"].as_array().unwrap().len(), 2);
    assert_eq!(latest["records"][0]["payload"], "second");
    assert_eq!(latest["records"][1]["offset"], "2");
    let first = query("0", "0", "1");
    assert_eq!(first["records"][0]["payload"], "first");
    assert_eq!(query("0", "earliest", "1"), first);
    assert_eq!(query("0", "3", "1")["records"], json!([]));
    assert!(query("1", "0", "1")["error"].is_string());
    assert!(query("0", "0", "101")["error"].is_string());
}

#[test]
fn live_observer_reports_new_records_without_replaying_history() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("live-events", 1, 1).unwrap();
    let mut producer = AbiInstance::new(&cluster.bootstrap_servers());
    let (status, _) = producer.invoke(
        "kafka.publish",
        json!({"topic":"live-events","payload":"old"}),
    );
    assert_eq!(status, 0);
    let mut observer = AbiInstance::create(json!({"observer": {
        "security": "plaintext",
        "bootstrap_servers": cluster.bootstrap_servers(),
        "topic": "live-events"
    }}));
    let (status, feed) = observer.invoke("extension.poll", Value::Null);
    assert_eq!(status, 0, "{feed}");
    assert_eq!(feed["event"]["count"], 0);
    assert_eq!(
        observer.invoke("extension.ack", Value::Null),
        (0, Value::Null)
    );

    let (status, receipt) = producer.invoke(
        "kafka.publish",
        json!({"topic":"live-events","payload":"new"}),
    );
    assert_eq!(status, 0, "{receipt}");
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (status, feed) = observer.invoke("extension.poll", Value::Null);
        assert_eq!(status, 0, "{feed}");
        if !feed.is_null() {
            assert_eq!(
                observer.invoke("extension.ack", Value::Null),
                (0, Value::Null)
            );
            if feed["event"]["count"] == 1 {
                assert_eq!(feed["event"]["arrivals"], 1);
                assert_eq!(feed["event"]["records"].as_array().unwrap().len(), 1);
                assert_eq!(feed["event"]["records"][0]["offset"], "1");
                assert_eq!(feed["event"]["records"][0]["payload"], "new");
                break;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "live record did not arrive"
        );
        std::thread::sleep(Duration::from_millis(25));
    }
}
