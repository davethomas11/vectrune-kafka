#!/usr/bin/env python3
"""Exercise the built shared library through the experimental C ABI."""

import ctypes
import json
import os
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
NAME = (
    "vectrune_kafka.dll" if sys.platform == "win32"
    else "libvectrune_kafka.dylib" if sys.platform == "darwin"
    else "libvectrune_kafka.so"
)
LIBRARY = Path(os.environ.get("VECTRUNE_KAFKA_LIBRARY", ROOT / "target" / "debug" / NAME)).resolve()


class Buffer(ctypes.Structure):
    _fields_ = [("data", ctypes.c_void_p), ("len", ctypes.c_size_t)]


class AbiSmoke(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = ctypes.CDLL(str(LIBRARY))
        cls.lib.vectrune_extension_abi_version.restype = ctypes.c_uint32
        cls.lib.vectrune_extension_create.argtypes = [
            ctypes.c_void_p, ctypes.c_size_t, ctypes.POINTER(ctypes.c_void_p),
            ctypes.POINTER(Buffer),
        ]
        cls.lib.vectrune_extension_create.restype = ctypes.c_int32
        cls.lib.vectrune_extension_invoke.argtypes = [
            ctypes.c_void_p, ctypes.c_void_p, ctypes.c_size_t, ctypes.POINTER(Buffer),
        ]
        cls.lib.vectrune_extension_invoke.restype = ctypes.c_int32
        cls.lib.vectrune_extension_free.argtypes = [Buffer]
        cls.lib.vectrune_extension_destroy.argtypes = [ctypes.c_void_p]

    def response(self, status, buffer):
        self.assertTrue(buffer.data)
        try:
            data = ctypes.string_at(buffer.data, buffer.len)
            return status, json.loads(data)
        finally:
            self.lib.vectrune_extension_free(buffer)

    def create(self, data):
        instance = ctypes.c_void_p()
        out = Buffer()
        source = ctypes.create_string_buffer(data)
        status = self.lib.vectrune_extension_create(source, len(data), ctypes.byref(instance), ctypes.byref(out))
        return instance, self.response(status, out)

    def invoke(self, instance, data):
        out = Buffer()
        source = ctypes.create_string_buffer(data)
        status = self.lib.vectrune_extension_invoke(instance, source, len(data), ctypes.byref(out))
        return self.response(status, out)

    def test_creation_rejects_configuration_and_invalid_json(self):
        self.assertEqual(self.lib.vectrune_extension_abi_version(), 1)
        for data in [b"null", b"{bad", b'{"bootstrap_servers":"secret"}']:
            instance, (status, body) = self.create(data)
            self.assertFalse(instance.value)
            self.assertEqual(status, 1)
            self.assertEqual(body, {"error": "invalid input"})

    def test_info_and_fail_closed_operations(self):
        instance, (status, body) = self.create(b"{}")
        self.assertEqual((status, body), (0, {"prototype": True}))
        self.assertTrue(instance.value)
        try:
            status, body = self.invoke(instance, b'{"version":1,"action":"kafka.info","input":null}')
            self.assertEqual(status, 0)
            self.assertEqual(body, {
                "prototype": True, "producer": False, "consumer": False,
                "broker_connection": False,
            })
            status, body = self.invoke(instance, b'{"version":1,"action":"extension.describe","input":null}')
            self.assertEqual((status, body), (0, {
                "version": 1, "owner": "kafka", "sections": ["Kafka", "KafkaConsumer", "KafkaObserver"],
                "sources": ["KafkaConsumer", "KafkaObserver"],
                "actions": ["kafka.publish", "kafka.observe"], "execution": 1,
            }))
            request = json.dumps({
                "version": 1, "action": "extension.execute",
                "input": {"action": "kafka.publish", "input": {"topic": "events", "payload": "hidden"}},
            }).encode()
            self.assertEqual(self.invoke(instance, request), (0, {"outcome": "failed"}))
            for action in ["kafka.publish", "kafka.poll"]:
                request = json.dumps({"version": 1, "action": action, "input": {"secret": "hidden"}}).encode()
                status, body = self.invoke(instance, request)
                self.assertEqual(status, 2)
                self.assertEqual(body, {"error": "Kafka operations are not implemented"})
            for action in ("extension.poll", "extension.ack"):
                request = json.dumps({"version": 1, "action": action, "input": None}).encode()
                self.assertEqual(self.invoke(instance, request), (2, {"error": "consumer_not_configured"}))
            for request in [
                b"{bad",
                b'{"version":2,"action":"kafka.info","input":null}',
                b'{"version":1,"action":"kafka.info","input":{}}',
                b'{"version":1,"action":"kafka.unknown","input":null}',
                b'{"version":1,"action":"kafka.info","input":null,"extra":1}',
                b'{"version":1,"action":"kafka.info"}',
            ]:
                status, body = self.invoke(instance, request)
                self.assertEqual((status, body), (1, {"error": "invalid input"}))
        finally:
            self.lib.vectrune_extension_destroy(instance)

    def test_null_and_oversized_input_fails_without_reading(self):
        instance = ctypes.c_void_p()
        out = Buffer()
        status = self.lib.vectrune_extension_create(None, 1, ctypes.byref(instance), ctypes.byref(out))
        self.assertEqual(self.response(status, out)[0], 1)
        data = ctypes.create_string_buffer(b"{}")
        status = self.lib.vectrune_extension_create(data, 8 * 1024 * 1024 + 1, ctypes.byref(instance), ctypes.byref(out))
        self.assertEqual(self.response(status, out)[0], 1)
        self.assertFalse(instance.value)

    def test_explicit_plaintext_producer_reports_failure_without_leaking_input(self):
        config = json.dumps({"producer": {
            "security": "plaintext",
            "bootstrap_servers": "127.0.0.1:1",
            "delivery_timeout_ms": 1000,
        }}).encode()
        instance, (status, _) = self.create(config)
        self.assertEqual(status, 0)
        try:
            status, body = self.invoke(instance, b'{"version":1,"action":"kafka.info","input":null}')
            self.assertEqual(status, 0)
            self.assertTrue(body["producer"])
            self.assertEqual(body["broker_connection"], "not_checked")
            for input_value in [{}, {"topic": "bad/topic", "payload": "hidden"},
                                {"topic": "events", "payload": 42},
                                {"topic": "events", "payload": "x", "extra": 1}]:
                request = json.dumps({"version": 1, "action": "kafka.publish", "input": input_value}).encode()
                self.assertEqual(self.invoke(instance, request), (1, {"error": "invalid input"}))
            request = b'{"version":1,"action":"kafka.publish","input":{"topic":"events","payload":"hidden"}}'
            self.assertEqual(self.invoke(instance, request), (5, {"error": "delivery_unknown"}))
            self.assertEqual(self.invoke(instance, request), (6, {"error": "producer_unavailable"}))
            self.assertEqual(self.invoke(instance, b'{"version":1,"action":"kafka.poll","input":null}')[0], 2)
        finally:
            self.lib.vectrune_extension_destroy(instance)
        for config in [
            {"producer": {"bootstrap_servers": "127.0.0.1:1", "delivery_timeout_ms": 1000}},
            {"producer": {"security": "ssl", "bootstrap_servers": "127.0.0.1:1", "delivery_timeout_ms": 1000}},
            {"producer": {"security": "plaintext", "bootstrap_servers": "", "delivery_timeout_ms": 1000}},
        ]:
            instance, (status, _) = self.create(json.dumps(config).encode())
            self.assertFalse(instance.value)
            self.assertEqual(status, 1)


if __name__ == "__main__":
    unittest.main()
