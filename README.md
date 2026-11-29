# Vectrune Kafka prototype

**Experimental and non-operational.** This repository currently exercises
Vectrune's unstable native extension ABI; it does not connect to Kafka.
`kafka.publish` and `kafka.poll` always return errors, not delivery outcomes.
There is no producer, consumer, TLS/SASL configuration, offset management,
package activation, Rune integration, or broker-tested delivery guarantee yet.
Do not use this prototype to send or receive production messages.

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

The smoke test loads the locally built library and checks its ABI; it does not
start a broker. Producer acknowledgements, timeout ambiguity, consumer
rebalances and commits, external side effects, and authorization must be
designed and broker-tested before this can become an operational connector.
