//! Experimental ABI handshake only. No Kafka client or broker access exists yet.

use serde::Deserialize;
use serde_json::Value;
use std::{ffi::c_void, panic::catch_unwind, ptr, slice};

pub mod producer;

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

#[repr(C)]
pub struct Buffer {
    data: *mut u8,
    len: usize,
}

struct Instance;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    version: u32,
    action: String,
    input: Value,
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
        let valid = input(config, len)
            .and_then(|bytes| serde_json::from_slice::<Config>(bytes).ok())
            .is_some();
        if !valid {
            response(out, INVALID_JSON);
            return INVALID;
        }
        response(out, CREATED_JSON);
        *instance = Box::into_raw(Box::new(Instance)).cast();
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
                match (request.action.as_str(), request.input) {
                    ("kafka.info", Value::Null) => (0, INFO_JSON),
                    ("kafka.publish" | "kafka.poll", _) => (UNAVAILABLE, UNAVAILABLE_JSON),
                    _ => (INVALID, INVALID_JSON),
                }
            }
            _ => (INVALID, INVALID_JSON),
        };
        response(out, body);
        status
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
