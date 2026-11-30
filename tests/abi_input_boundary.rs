//! Deterministic input and failure boundaries through the native ABI.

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

fn empty_buffer() -> Buffer {
    Buffer {
        data: ptr::null_mut(),
        len: 0,
    }
}

fn response(buffer: Buffer) -> Value {
    assert!(!buffer.data.is_null());
    unsafe {
        let result = serde_json::from_slice(slice::from_raw_parts(buffer.data, buffer.len));
        vectrune_extension_free(buffer);
        result.expect("valid response JSON")
    }
}

fn create(config: &[u8]) -> (*mut c_void, i32, Value) {
    let mut instance = ptr::null_mut();
    let mut out = empty_buffer();
    let status = unsafe {
        vectrune_extension_create(config.as_ptr(), config.len(), &mut instance, &mut out)
    };
    (instance, status, response(out))
}

struct Instance(*mut c_void);

impl Instance {
    fn new(bootstrap: &str) -> Self {
        let config = serde_json::to_vec(&json!({"producer": {
            "security": "plaintext",
            "bootstrap_servers": bootstrap,
            "delivery_timeout_ms": 2000
        }}))
        .unwrap();
        let (instance, status, body) = create(&config);
        assert_eq!((status, body), (0, json!({"prototype":true})));
        assert!(!instance.is_null());
        Self(instance)
    }

    fn raw(&mut self, request: &[u8]) -> (i32, Value) {
        let mut out = empty_buffer();
        let status =
            unsafe { vectrune_extension_invoke(self.0, request.as_ptr(), request.len(), &mut out) };
        (status, response(out))
    }

    fn publish(&mut self, input: Value) -> (i32, Value) {
        self.raw(
            &serde_json::to_vec(&json!({"version":1,"action":"kafka.publish","input":input}))
                .unwrap(),
        )
    }
}

impl Drop for Instance {
    fn drop(&mut self) {
        unsafe { vectrune_extension_destroy(self.0) }
    }
}

#[test]
fn malformed_producer_configs_are_rejected_without_an_instance() {
    let configs: &[&[u8]] = &[
        br#"{"producer":{}}"#,
        br#"{"producer":{"security":"plaintext","bootstrap_servers":"localhost:9092","delivery_timeout_ms":999}}"#,
        br#"{"producer":{"security":"plaintext","bootstrap_servers":"localhost:9092","delivery_timeout_ms":60001}}"#,
        br#"{"producer":{"security":"plaintext","bootstrap_servers":"localhost:9092","delivery_timeout_ms":"1000"}}"#,
        br#"{"producer":{"security":"plaintext","bootstrap_servers":"localhost:9092,","delivery_timeout_ms":1000}}"#,
        br#"{"producer":{"security":"plaintext","bootstrap_servers":"localhost:9092","delivery_timeout_ms":1000,"extra":"private"}}"#,
        b"{\"producer\":\"\xff\"}",
    ];
    for config in configs {
        let (instance, status, body) = create(config);
        assert!(instance.is_null());
        assert_eq!((status, body), (1, json!({"error":"invalid input"})));
    }
}

#[test]
fn malformed_consumer_configs_are_rejected_without_an_instance() {
    let configs: &[&[u8]] = &[
        br#"{"consumer":{}}"#,
        br#"{"consumer":{"security":"tls","bootstrap_servers":"localhost:9092","topic":"events","group_id":"orders","offset_reset":"earliest"}}"#,
        br#"{"consumer":{"security":"plaintext","bootstrap_servers":"localhost:9092","topic":"..","group_id":"orders","offset_reset":"earliest"}}"#,
        br#"{"consumer":{"security":"plaintext","bootstrap_servers":"localhost:9092","topic":"events","group_id":"","offset_reset":"earliest"}}"#,
        br#"{"consumer":{"security":"plaintext","bootstrap_servers":"localhost:9092","topic":"events","group_id":"orders","offset_reset":"wrong"}}"#,
    ];
    for config in configs {
        let (instance, status, body) = create(config);
        assert!(instance.is_null());
        assert_eq!((status, body), (1, json!({"error":"invalid input"})));
    }
}

#[test]
fn malformed_requests_leave_a_configured_producer_usable() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("events", 1, 1).unwrap();
    let mut instance = Instance::new(&cluster.bootstrap_servers());
    let malformed: &[&[u8]] = &[
        b"{\"version\":1,\"action\":\"kafka.publish\",\"input\":\"\xff\"}",
        br#"{"version":1,"action":"kafka.publish","action":"kafka.info","input":null}"#,
        br#"{"version":1,"action":"kafka.publish","input":{"topic":"events","key":1,"payload":"private"}}"#,
        br#"{"version":1,"action":"kafka.publish","input":{"topic":"events","key":null,"payload":null}}"#,
        br#"{"version":1,"action":"kafka.publish","input":{"topic":"..","payload":"private"}}"#,
        br#"{"version":1,"action":"kafka.publish","input":{"topic":"events","payload":"private","extra":true}}"#,
    ];
    for request in malformed {
        assert_eq!(instance.raw(request), (1, json!({"error":"invalid input"})));
    }
    assert_eq!(
        instance.publish(json!({"topic":"events","payload":"ok"})),
        (0, json!({"partition":0,"offset":0}))
    );
}

#[test]
fn exact_utf8_ceiling_is_not_invalid_and_oversize_does_not_stop_producer() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("events", 1, 1).unwrap();
    let mut instance = Instance::new(&cluster.bootstrap_servers());
    let at_limit = "é".repeat(512 * 1024);
    let over_limit = format!("{at_limit}a");
    for field in ["key", "payload"] {
        let mut input = json!({"topic":"events","payload":"x"});
        input[field] = json!(at_limit);
        // The per-field ceiling accepts the value, but librdkafka rejects the
        // combined record before enqueueing due to its smaller default limit.
        assert_eq!(
            instance.publish(input.clone()),
            (4, json!({"error":"not_enqueued"}))
        );
        input[field] = json!(over_limit);
        assert_eq!(
            instance.publish(input),
            (1, json!({"error":"invalid input"}))
        );
    }
    assert_eq!(
        instance.publish(json!({"topic":"events","payload":"ok"})),
        (0, json!({"partition":0,"offset":0}))
    );
}

#[test]
fn null_and_empty_keys_remain_distinct_on_the_wire() {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("events", 1, 1).unwrap();
    let mut instance = Instance::new(&cluster.bootstrap_servers());
    for (offset, key) in [Value::Null, json!("")].into_iter().enumerate() {
        assert_eq!(
            instance.publish(json!({"topic":"events","key":key,"payload":"x"})),
            (0, json!({"partition":0,"offset":offset}))
        );
    }
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", "abi-null-empty-keys")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset("events", 0, Offset::Beginning)
        .unwrap();
    consumer.assign(&assignment).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut keys = Vec::new();
    while keys.len() < 2 && std::time::Instant::now() < deadline {
        if let Some(result) = consumer.poll(Duration::from_millis(100)) {
            keys.push(result.unwrap().key().map(<[u8]>::to_vec));
        }
    }
    assert_eq!(keys, vec![None, Some(vec![])]);
}
