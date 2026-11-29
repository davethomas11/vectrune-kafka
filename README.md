# Vectrune Kafka prototype

**Experimental and non-operational as a Vectrune dependency.** The unstable
native extension ABI does not connect to Kafka: `kafka.publish` and `kafka.poll`
always return errors, not delivery outcomes. There is no ABI producer or
consumer, TLS/SASL configuration, offset management, package activation, Rune
integration, or validated delivery guarantee yet. Do not use this
prototype for production messages.

A separate Rust-only `producer::PlaintextProducer` can send to explicitly
configured plaintext brokers and waits for a delivery report. It uses
librdkafka idempotence and `acks=all`. Successful results include a partition
and offset, but are not proof of downstream processing or durability beyond
the broker's configuration. A locally rejected enqueue is `NotEnqueued`;
all errors or timeouts after enqueue are conservatively `DeliveryUnknown` and
may have reached the broker or still be in flight. An unknown outcome disables
further sends on that producer instance. Retrying an unknown result can
duplicate a message, particularly after a producer restart. This blocking
prototype has been exercised against a local single-node Apache Kafka 4.0.1
plaintext broker and librdkafka's mock cluster; it is not production-ready.
It intentionally supports **plaintext only**; do not send credentials or
sensitive data over it. TLS/SASL and a consumer are future work.

The shared library accepts only `{}` configuration. With the experimental host
envelope, `{"version":1,"action":"kafka.info","input":null}` reports these
limitations. The intended publish and poll names are placeholders, not a
stable API. Native libraries execute unsandboxed and must only be loaded by
a caller that independently trusts the exact library and its dependencies.
`vectrune.toml` provides descriptive package metadata only; installation does
not load the library, enable actions, or provide an operational connector.

```sh
cargo test
cargo build
python3 tests/abi_smoke.py
```

Building the client compiles bundled librdkafka and needs a C toolchain and
make; Windows also requires CMake. The mock tests use local network listeners
and exercise an acknowledged send, readback, and unavailable-broker outcomes;
they are not TLS or SASL tests. The smoke test loads the locally built library
and checks its ABI. Consumer rebalances and commits, external side effects,
and authorization must be designed and tested before this can become an
operational connector.

Run just the broker mock workflow with `cargo test --locked --test mock_kafka`;
the test demonstrates the Rust producer and reads back its message.

The opt-in real-broker test uses a pre-created, single-partition topic on an
isolated plaintext Kafka broker. It writes test records and reads them back;
never point it at production. For example, with a broker on `127.0.0.1:19092`
and an existing topic `vectrune-integration`:

```sh
VECTRUNE_KAFKA_TEST_BOOTSTRAP=127.0.0.1:19092 \
VECTRUNE_KAFKA_TEST_UNAVAILABLE=127.0.0.1:1 \
VECTRUNE_KAFKA_TEST_TOPIC=vectrune-integration \
cargo test --locked --test real_kafka -- --ignored --test-threads=1
```

The unavailable address must be known to refuse connections. These tests cover
two acknowledged records, partition/offset and payload readback, and an
unavailable bootstrap address. They do not prove crash/recovery behavior,
replication durability, TLS/SASL, or end-to-end processing guarantees. CI is
configured to run the same tests against a single-node Apache Kafka 4.0.1
container.
