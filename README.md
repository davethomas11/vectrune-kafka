# Vectrune Kafka prototype

[How to use](https://davethomas11.github.io/vectrune-kafka/) · [Rune-Web source](docs/usage.rune)

This experimental package adds `@Kafka`, `kafka.publish`, and
`@KafkaConsumer` to native Vectrune REST applications. Import it as
`pkg:kafka` and approve a reviewed local build of the connector. Use an
isolated plaintext broker for development. TLS/SASL and transactions remain
future work.

The ABI uses the Rust `producer::PlaintextProducer` and waits for a delivery
report. It uses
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
sensitive data over it.

## Release downloads

A version tag matching both manifests triggers the release workflow. It
packages Linux x86-64, Apple Silicon and Intel macOS, and Windows x86-64
libraries. Each archive contains the library, examples, manifest, and its
library SHA-256. The GitHub Release includes a separate `SHA256SUMS` for
the archives. The release then runs Vectrune’s catalog submission tool
if `VECTRUNE_CATALOG_TOKEN` is configured. The proposed catalog change is
reviewed before it becomes available by short name. Match the downloaded build to the installed package revision
and use the extracted library's digest for `vectrune native approve`.
Vectrune's native approval currently runs on macOS and Linux.

## Local experimental REST example

[`examples/orders.rune`](examples/orders.rune) targets a plaintext broker on
`127.0.0.1:19092` with an existing `orders` topic. Use a Vectrune build with
native package support. Run the following from this connector's checkout on
Unix. Substitute a reviewed Git revision containing the `[native]` manifest
and use the corresponding built artifact. On Linux the library ends in `.so`.

```sh
cargo build --locked
LIBRARY="$(pwd)/target/debug/libvectrune_kafka.dylib"
PROJECT="$(mktemp -d)"
cp examples/orders.rune "$PROJECT/orders.rune"
vectrune deps add "file://$(pwd)" --name kafka --rev REVIEWED_COMMIT --project "$PROJECT"
vectrune deps install --project "$PROJECT"
vectrune native inspect "$LIBRARY"
vectrune native approve "$LIBRARY" --sha256 REVIEWED_SHA256 --package kafka --project "$PROJECT"
vectrune "$PROJECT/orders.rune"
```

In another terminal, send a sample order to either route:

```sh
ORDER='{"id":1,"name":"Sample order","email":"orders@example.invalid","skus":[{"id":2,"price":3.50,"amount":1}]}'
curl -sS http://127.0.0.1:3000/orders -H 'Content-Type: application/json' -d "$ORDER"
curl -sS http://127.0.0.1:3000/ordersAsync -H 'Content-Type: application/json' -d "$ORDER"
# Use the returned queueId in GET /ordersAsync/status/<queueId>.
```

The direct response awaits a broker acknowledgement. A `202` from the queue
means only in-memory admission; work and status can be lost on process crash.
Status distinguishes acknowledged, failed and delivery unknown; never
automatically retry an unknown result. Shutdown drains accepted work without a
hard deadline. Approvals authorize unsandboxed native code and its dynamic
dependencies; digest checks do not eliminate path replacement races. Windows
approval is currently unavailable. To revoke, run
`vectrune native revoke --package kafka --project "$PROJECT"`.

## Consume orders

Copy [`examples/consume_orders.rune`](examples/consume_orders.rune) into the
same test project. Start it with `vectrune "$PROJECT/consume_orders.rune"`.
It listens on port 3001 while the producer example uses 3000. Publish an
order using either producer route and look for the receiver's log message.

```rune
@KafkaConsumer/orders
security = plaintext
bootstrap_servers = "127.0.0.1:19092"
topic = "orders"
group_id = "orders-api"
offset_reset = earliest
receiver = handleOrder

@BackgroundJob/handleOrder
mode = receiver
onreceive(record):
    log "Received {record.topic} at {record.partition}/{record.offset}"
```

`topic` names an existing topic. `group_id` selects the Kafka consumer group.
`offset_reset` must be `earliest` or `latest` and applies when Kafka has no
usable committed offset. `receiver` names an exclusive core receiver job.
Vectrune passes a record with `topic`, `partition`, `offset`, `key`, and
`payload` to its `onreceive` block. Keys and payloads are UTF-8 strings
limited to 1 MiB each. Absent keys and tombstone payloads arrive as `null`.
Invalid or oversized records stop processing without a commit.

Each consumer instance processes one record at a time. It commits the next
offset synchronously after the handler succeeds. Handler failures or timeouts
stop the service without committing that record. A crash after an external
effect and before a commit can cause redelivery. Make handlers idempotent
using a stable application identifier or the topic, partition, and offset.
A failed commit can leave the outcome uncertain and stops consumption.
Use an updated Vectrune build with native source support and approve the new
library digest when moving from the producer-only build.

## Observe a topic

The observer ships in Kafka v0.2.0 and requires Vectrune v0.3.14 with
native package-tool support. From the consuming project, install version
0.2.0 and approve the matching shared library from the release archive.

```sh
vectrune deps add kafka --version 0.2.0
vectrune native approve kafka LIBRARY
vectrune kafka --observe-topic orders --host 127.0.0.1:19092 --security plaintext
```

The CLI prints a loopback URL and opens the Rune-Web observer in your browser.
The live panel follows new records across the topic's partitions and keeps the
eight latest arrivals. It uses WebSocket updates and highlights new cards.
Use query results beside it to inspect retained offsets, including records
published before the observer started.
Pass `--no-browser` to print the URL alone. Query a partition with a numeric
start offset, `earliest`, or `latest`. The latest query starts near the end
of the retained offset range. Each query returns up to 100 records. The page
shows offsets, keys, timestamps, and payload previews, including tombstones.
Previews are limited to the first 2 KiB of each field and replace non-UTF-8
bytes. The observer reads with a manually assigned partition and never
commits consumer offsets. The live feed starts at the end of each partition
and resumes from the end when it has to reassign. Query retained offsets to
inspect earlier records. Ctrl-C stops the observer.

## Experimental ABI

An approved host can invoke `extension.describe` with `null` input.
The descriptor lists `Kafka` and `KafkaConsumer` as sections,
`kafka.publish` as an action, and `KafkaConsumer` as a source.
Vectrune checks the descriptor against the imported manifest after checking
the operator's approval. The manifest maps `@Kafka/<instance>` settings to
the ABI's `producer` object. The connector validates those settings when it
creates an instance. A `@KafkaConsumer/<instance>` maps to the `consumer`
configuration object. Host-only `extension.poll` returns `null` when idle or
`{"event":{...}}` for a record. A successful `extension.ack` commits its
next offset and returns `null`. Both requests have `null` input.

An authorized host can invoke `extension.execute` with
`{"action":"kafka.publish","input":{...}}` to obtain a generic outcome.
Successful calls return status `0` and one of:

```json
{"outcome":"acknowledged","result":{"partition":0,"offset":123}}
{"outcome":"failed"}
{"outcome":"unknown"}
```

The connector, not the host, maps Kafka's delivery statuses into these
outcomes. `failed` means that invocation is known not to have published;
`unknown` means it might have published and must not be automatically retried.
An error, malformed outcome, worker failure or cancellation after admission
must be treated as unknown. Host-side admission rejection before a call starts
is a known failure. `extension.execute` accepts only contributed actions;
the raw `kafka.publish` ABI and its status codes below remain available to
explicit Rust hosts.

The shared library accepts `{}` for an instance without a producer, or an
explicit configuration such as:

```json
{"producer":{"security":"plaintext","bootstrap_servers":"127.0.0.1:19092","delivery_timeout_ms":10000}}
```

`delivery_timeout_ms` must be between 1000 and 60000. Creating the client does
not verify connectivity. With the experimental host envelope,
`{"version":1,"action":"kafka.info","input":null}` reports `producer: true`,
`consumer: false`, and `broker_connection: "not_checked"` for a configured
instance.

Publish accepts UTF-8 strings for the payload and optional key (omitted or
`null` means no key):

```json
{"version":1,"action":"kafka.publish","input":{"topic":"events","key":"customer-1","payload":"hello"}}
```

A successful response is `{"partition":0,"offset":123}` with status `0`.
Each key and payload is limited to 1 MiB of UTF-8 bytes; topic names use
Kafka's ASCII letters, digits, `.`, `_`, and `-`, with a maximum of 249 bytes.
These are input ceilings, not a promise that every record within them can be
sent: librdkafka and the broker can impose smaller limits on the combined
record and its protocol overhead.
Status `1` means invalid input, `2` means unavailable or unimplemented,
`3` means an internal error (delivery may be unknown after an invocation
panic), `4` means not enqueued, `5` means delivery unknown, and `6` means
the producer is unavailable after an unknown outcome or internal panic.
The host exposes nonzero status and response through typed errors; formatted
errors omit the response body. After a post-enqueue timeout or error, the
instance refuses further publishes, but the record could still be in flight.
The wrapper can wait up to two seconds beyond the configured message timeout.
Publishing without a configured producer returns status `2`.

These names and shapes are not a stable API. Native libraries execute
unsandboxed and must only be loaded by a caller that independently trusts the
exact library and its dependencies. `vectrune.toml` advertises the package syntax.
Installation reads metadata and stores the Git sources. The operator approves
the native library separately.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo build --locked
python3 tests/abi_smoke.py
```

Building the client compiles bundled librdkafka and needs a C toolchain and
make; Windows also requires CMake. The mock tests use local network listeners
and exercise an acknowledged send, readback, and unavailable-broker outcomes;
they are not TLS or SASL tests. The smoke test loads the locally built library
and checks its ABI. The tests cover consumer replay and resuming at committed offsets.
Multi-member rebalances and production delivery guarantees need further verification.

Run the mock broker workflows with
`cargo test --locked --test mock_kafka --test abi_mock_kafka`. They exercise
both the Rust producer and the native ABI, including acknowledged record
readback, UTF-8 byte limits, and disabling publishing after unknown delivery.

The opt-in real-broker test uses an exclusively used, pre-created,
single-partition topic on an isolated plaintext Kafka broker. It writes test
records and reads them back; never point it at production. For example, with a
broker on `127.0.0.1:19092` and an existing topic `vectrune-integration`:

```sh
VECTRUNE_KAFKA_TEST_BOOTSTRAP=127.0.0.1:19092 \
VECTRUNE_KAFKA_TEST_UNAVAILABLE=127.0.0.1:1 \
VECTRUNE_KAFKA_TEST_TOPIC=vectrune-integration \
cargo test --locked --test real_kafka -- --ignored --test-threads=1
```

The unavailable address must be known to refuse connections. These tests cover
two acknowledged records and a generic execution ABI call, partition/offset
and payload readback, and an
unavailable bootstrap address. They do not prove crash/recovery behavior,
replication durability, TLS/SASL, or end-to-end processing guarantees. CI runs formatting, Clippy, tests, and the C ABI smoke check across Linux,
macOS, and Windows. Its Linux job runs producer and consumer checks against
Apache Kafka 4.0.1. Local builds and GitHub release libraries can both be approved for use with Vectrune.

Vectrune also has an opt-in `kafka_native_host` integration test that loads a
trusted built library and publishes through its action registry. See its
`knowledge/runtime/native-extensions.md` for the required environment
variables and safety precautions. This host test does not read records back;
the real-broker ABI test above verifies readback separately.


To repeat the consumer test against an isolated broker, create a fresh
single-partition topic and run the opt-in consumer test.

```sh
VECTRUNE_KAFKA_TEST_BOOTSTRAP=127.0.0.1:19092 \
VECTRUNE_KAFKA_CONSUMER_TEST_TOPIC=vectrune-consumer \
cargo test --locked --test abi_mock_kafka real_broker_consumer_replay_and_commit -- --ignored
```
