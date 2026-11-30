//! Experimental native ABI for plaintext producers and consumers.

use serde::Deserialize;
use serde_json::{json, Value};
use std::{ffi::c_void, panic::catch_unwind, ptr, slice};

mod consumer;
mod observer;
pub mod producer;
use consumer::{ConsumerConfig, PlaintextConsumer, ReceiveError};
use observer::{Observer, ObserverConfig, Query};
use producer::{PlaintextProducer, SendError};

const MAX_INPUT_BYTES: usize = 8 * 1024 * 1024;
const INVALID: i32 = 1;
const UNAVAILABLE: i32 = 2;
const INTERNAL: i32 = 3;
const INVALID_JSON: &[u8] = br#"{"error":"invalid input"}"#;
const UNAVAILABLE_JSON: &[u8] = br#"{"error":"Kafka operations are not implemented"}"#;
const INTERNAL_JSON: &[u8] = br#"{"error":"internal connector error"}"#;
const CREATED_JSON: &[u8] = br#"{"prototype":true}"#;
const INFO_JSON: &[u8] =
    br#"{"prototype":true,"producer":false,"consumer":false,"broker_connection":false}"#;
const PRODUCER_INFO_JSON: &[u8] =
    br#"{"prototype":true,"producer":true,"consumer":false,"broker_connection":"not_checked"}"#;

#[repr(C)]
pub struct Buffer {
    pub data: *mut u8,
    pub len: usize,
}

struct Instance {
    producer: Option<PlaintextProducer>,
    consumer: Option<PlaintextConsumer>,
    observer: Option<Observer>,
    poisoned: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    producer: Option<ProducerConfig>,
    consumer: Option<ConsumerConfig>,
    observer: Option<ObserverConfig>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProducerConfig {
    security: Security,
    bootstrap_servers: String,
    delivery_timeout_ms: u32,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Security {
    Plaintext,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publish {
    topic: String,
    key: Option<String>,
    payload: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    version: u32,
    action: String,
    input: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Execute {
    action: String,
    input: Value,
}

fn valid_bootstrap(bootstrap: &str) -> bool {
    !bootstrap.is_empty()
        && bootstrap.len() <= 4096
        && !bootstrap
            .bytes()
            .any(|c| c.is_ascii_whitespace() || c.is_ascii_control() || c == b'@')
        && !bootstrap.split(',').any(str::is_empty)
}

fn valid_topic(topic: &str) -> bool {
    !topic.is_empty()
        && topic.len() <= 249
        && topic != "."
        && topic != ".."
        && topic
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'_' | b'-'))
}

fn receive(instance: &mut Instance, acknowledge: bool) -> (i32, Vec<u8>) {
    if instance.poisoned {
        return (INTERNAL, INTERNAL_JSON.to_vec());
    }
    if let Some(observer) = instance.observer.as_mut() {
        return match observer.receive(acknowledge) {
            Ok(event) => (0, event.to_string().into_bytes()),
            Err(error) => (INVALID, json!({"error":error}).to_string().into_bytes()),
        };
    }
    let Some(consumer) = instance.consumer.as_mut() else {
        return (
            UNAVAILABLE,
            br#"{"error":"consumer_not_configured"}"#.to_vec(),
        );
    };
    let result = if acknowledge {
        consumer.acknowledge().map(|()| Value::Null)
    } else {
        consumer
            .poll()
            .map(|event| event.map_or(Value::Null, |event| json!({"event":event})))
    };
    match result {
        Ok(event) => (0, event.to_string().into_bytes()),
        Err(ReceiveError::InvalidRecord) => {
            (INVALID, br#"{"error":"invalid_consumer_record"}"#.to_vec())
        }
        Err(ReceiveError::Pending | ReceiveError::NoPending) => {
            (INVALID, br#"{"error":"invalid_consumer_state"}"#.to_vec())
        }
        Err(_) => (
            INTERNAL,
            br#"{"error":"consumer_operation_failed"}"#.to_vec(),
        ),
    }
}

fn publish(instance: &mut Instance, input: Value) -> (i32, Value) {
    if instance.poisoned {
        return (6, json!({"error":"producer_unavailable"}));
    }
    let Some(producer) = instance.producer.as_mut() else {
        return (
            UNAVAILABLE,
            json!({"error":"Kafka operations are not implemented"}),
        );
    };
    let Ok(record) = serde_json::from_value::<Publish>(input) else {
        return (INVALID, json!({"error":"invalid input"}));
    };
    match producer.send(
        &record.topic,
        record.key.as_deref().map(str::as_bytes),
        record.payload.as_bytes(),
    ) {
        Ok(ack) => (0, json!({"partition":ack.partition,"offset":ack.offset})),
        Err(SendError::InvalidInput) => (INVALID, json!({"error":"invalid input"})),
        Err(SendError::NotEnqueued) => (4, json!({"error":"not_enqueued"})),
        Err(SendError::DeliveryUnknown) => (5, json!({"error":"delivery_unknown"})),
        Err(SendError::ProducerUnavailable) => (6, json!({"error":"producer_unavailable"})),
        Err(SendError::ClientInitialization) => {
            (INTERNAL, json!({"error":"internal connector error"}))
        }
    }
}

fn execute(instance: &mut Instance, input: Value) -> (i32, Vec<u8>) {
    let Ok(request) = serde_json::from_value::<Execute>(input) else {
        return (INVALID, INVALID_JSON.to_vec());
    };
    if request.action == "kafka.observe" {
        let Some(observer) = instance.observer.as_ref().filter(|_| !instance.poisoned) else {
            return (0, br#"{"outcome":"failed"}"#.to_vec());
        };
        let result = match serde_json::from_value::<Query>(request.input) {
            Ok(query) => observer.query(query),
            Err(_) => Err("Invalid observer query."),
        };
        let result = result.unwrap_or_else(|error| json!({"error":error}));
        return (
            0,
            json!({"outcome":"acknowledged","result":result})
                .to_string()
                .into_bytes(),
        );
    }
    if request.action != "kafka.publish" {
        return (INVALID, INVALID_JSON.to_vec());
    }
    let (status, body) = publish(instance, request.input);
    let result = match status {
        0 if body
            .get("partition")
            .and_then(Value::as_i64)
            .is_some_and(|n| (0..=i32::MAX as i64).contains(&n))
            && body
                .get("offset")
                .and_then(Value::as_i64)
                .is_some_and(|n| n >= 0) =>
        {
            json!({"outcome":"acknowledged","result":body})
        }
        1 | 2 | 4 | 6 => json!({"outcome":"failed"}),
        _ => json!({"outcome":"unknown"}),
    };
    (
        0,
        serde_json::to_vec(&result).expect("serializable outcome"),
    )
}

unsafe fn input<'a>(data: *const u8, len: usize) -> Option<&'a [u8]> {
    if data.is_null() || len > MAX_INPUT_BYTES {
        return None;
    }
    Some(slice::from_raw_parts(data, len))
}

unsafe fn response(out: *mut Buffer, data: &[u8]) {
    let bytes = data.to_vec().into_boxed_slice();
    (*out) = Buffer {
        len: bytes.len(),
        data: Box::into_raw(bytes) as *mut u8,
    };
}

#[no_mangle]
pub extern "C" fn vectrune_extension_abi_version() -> u32 {
    1
}

/// # Safety
/// Pointers must satisfy the experimental Vectrune extension ABI.
#[no_mangle]
pub unsafe extern "C" fn vectrune_extension_create(
    config: *const u8,
    len: usize,
    instance: *mut *mut c_void,
    out: *mut Buffer,
) -> i32 {
    if instance.is_null() || out.is_null() {
        return INVALID;
    }
    *instance = ptr::null_mut();
    *out = Buffer {
        data: ptr::null_mut(),
        len: 0,
    };
    match catch_unwind(|| {
        let config = match input(config, len)
            .and_then(|bytes| serde_json::from_slice::<Config>(bytes).ok())
        {
            Some(config) => config,
            None => {
                response(out, INVALID_JSON);
                return INVALID;
            }
        };
        if [
            config.producer.is_some(),
            config.consumer.is_some(),
            config.observer.is_some(),
        ]
        .into_iter()
        .filter(|configured| *configured)
        .count()
            > 1
        {
            response(out, INVALID_JSON);
            return INVALID;
        }
        let observer = match config.observer.map(Observer::new).transpose() {
            Ok(observer) => observer,
            Err(_) => {
                response(out, INVALID_JSON);
                return INVALID;
            }
        };
        let consumer = match config.consumer.map(PlaintextConsumer::new).transpose() {
            Ok(consumer) => consumer,
            Err(ReceiveError::InvalidConfig) => {
                response(out, INVALID_JSON);
                return INVALID;
            }
            Err(_) => {
                response(out, INTERNAL_JSON);
                return INTERNAL;
            }
        };
        let producer = match config.producer {
            Some(config) => {
                let Security::Plaintext = config.security;
                match PlaintextProducer::new(&config.bootstrap_servers, config.delivery_timeout_ms)
                {
                    Ok(producer) => Some(producer),
                    Err(SendError::InvalidInput) => {
                        response(out, INVALID_JSON);
                        return INVALID;
                    }
                    Err(_) => {
                        response(out, INTERNAL_JSON);
                        return INTERNAL;
                    }
                }
            }
            None => None,
        };
        response(out, CREATED_JSON);
        *instance = Box::into_raw(Box::new(Instance {
            producer,
            consumer,
            observer,
            poisoned: false,
        }))
        .cast();
        0
    }) {
        Ok(status) => status,
        Err(_) => {
            if !(*out).data.is_null() {
                vectrune_extension_free(ptr::read(out));
            }
            response(out, INTERNAL_JSON);
            INTERNAL
        }
    }
}

/// # Safety
/// Pointers and instance lifetime must satisfy the experimental extension ABI.
#[no_mangle]
pub unsafe extern "C" fn vectrune_extension_invoke(
    instance: *mut c_void,
    request: *const u8,
    len: usize,
    out: *mut Buffer,
) -> i32 {
    if out.is_null() {
        return INVALID;
    }
    *out = Buffer {
        data: ptr::null_mut(),
        len: 0,
    };
    match catch_unwind(|| {
        let request =
            input(request, len).and_then(|bytes| serde_json::from_slice::<Request>(bytes).ok());
        let (status, body) = match request {
            Some(request) if !instance.is_null() && request.version == 1 => {
                let instance = &mut *instance.cast::<Instance>();
                match (request.action.as_str(), request.input) {
                    ("extension.describe", Value::Null) => (
                        0,
                        br#"{"version":1,"owner":"kafka","sections":["Kafka","KafkaConsumer","KafkaObserver"],"actions":["kafka.publish","kafka.observe"],"sources":["KafkaConsumer","KafkaObserver"],"execution":1}"#.to_vec(),
                    ),
                    ("extension.execute", input) => execute(instance, input),
                    ("extension.poll", Value::Null) => receive(instance, false),
                    ("extension.ack", Value::Null) => receive(instance, true),
                    ("kafka.info", Value::Null) => (
                        0,
                        if instance.producer.is_some() {
                            PRODUCER_INFO_JSON.to_vec()
                        } else if instance.consumer.is_some() {
                            br#"{"prototype":true,"producer":false,"consumer":true,"broker_connection":"not_checked"}"#.to_vec()
                        } else {
                            INFO_JSON.to_vec()
                        },
                    ),
                    ("kafka.publish", input) => {
                        let (status, body) = publish(instance, input);
                        (status, serde_json::to_vec(&body).expect("serializable publish response"))
                    }
                    ("kafka.poll", _) => (UNAVAILABLE, UNAVAILABLE_JSON.to_vec()),
                    _ => (INVALID, INVALID_JSON.to_vec()),
                }
            }
            _ => (INVALID, INVALID_JSON.to_vec()),
        };
        response(out, &body);
        status
    }) {
        Ok(status) => status,
        Err(_) => {
            if !(*out).data.is_null() {
                vectrune_extension_free(ptr::read(out));
            }
            if !instance.is_null() {
                (*instance.cast::<Instance>()).poisoned = true;
            }
            response(
                out,
                br#"{"error":"internal error; delivery may be unknown"}"#,
            );
            INTERNAL
        }
    }
}

/// # Safety
/// `buffer` must be a non-null response returned by this library, freed once.
#[no_mangle]
pub unsafe extern "C" fn vectrune_extension_free(buffer: Buffer) {
    if !buffer.data.is_null() {
        drop(Box::from_raw(ptr::slice_from_raw_parts_mut(
            buffer.data,
            buffer.len,
        )));
    }
}

/// # Safety
/// `instance` must be a live instance returned by this library, destroyed once.
#[no_mangle]
pub unsafe extern "C" fn vectrune_extension_destroy(instance: *mut c_void) {
    if !instance.is_null() {
        drop(Box::from_raw(instance.cast::<Instance>()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn poisoned_instance_rejects_publish() {
        unsafe {
            let config = br#"{"producer":{"security":"plaintext","bootstrap_servers":"127.0.0.1:1","delivery_timeout_ms":1000}}"#;
            let mut instance = ptr::null_mut();
            let mut out = Buffer {
                data: ptr::null_mut(),
                len: 0,
            };
            assert_eq!(
                vectrune_extension_create(config.as_ptr(), config.len(), &mut instance, &mut out),
                0
            );
            vectrune_extension_free(out);
            let mut out = Buffer {
                data: ptr::null_mut(),
                len: 0,
            };
            (*instance.cast::<Instance>()).poisoned = true;
            let request = br#"{"version":1,"action":"kafka.publish","input":{"topic":"events","payload":"message"}}"#;
            assert_eq!(
                vectrune_extension_invoke(instance, request.as_ptr(), request.len(), &mut out),
                6
            );
            assert_eq!(
                slice::from_raw_parts(out.data, out.len),
                br#"{"error":"producer_unavailable"}"#
            );
            vectrune_extension_free(out);
            vectrune_extension_destroy(instance);
        }
    }
}
