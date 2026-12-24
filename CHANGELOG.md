# avant-nats Changelog

## 0.3.0 - 2026-12-24

### Changed

* **Upstream `nats.c v3.15.0` CI & docs (`.github/workflows/ci.yml`, `README.md`):** replaced OS `libnats-dev` (`3.12.0`) in CI with a cached, SHA-256 verified build of upstream `nats-io/nats.c` `v3.15.0` with TLS hostname verification and compiler hardening enabled, documented upstream `nats.c` installation in `README.md`, and fixed the repository URL to `https://github.com/avant-lang/nats.git`.

## 0.2.0 - 2026-12-22

### Added

* **Zero-copy `Bytes` payloads (`nats.av`, `c/avant_nats_shim.c`):** added `publish_bytes`, `request_bytes`, and `Msg.data_bytes()` using Avant's first-class `Bytes` FFI.
* **JetStream & Key-Value store bindings (`nats.av`, `c/avant_nats_shim.c`):** added `JetStream` (`add_stream`, `delete_stream`, `publish`, `publish_bytes`, `subscribe`, `pull_subscribe`, `fetch`, `ack`, `nak`) and `KvBucket` (`create_kv`, `kv`, `delete_kv`, `put`, `put_bytes`, `get`, `get_bytes`, `delete`, `keys`).

### Changed

* Upgraded `.github/workflows/ci.yml` to trigger on `master` with SHA-pinned `actions/checkout` `v7.0.1`, NATS readiness checks, container cleanup, and fixed Avant binary `PATH`.

## 0.1.0 - 2026-12-21

### Added

* Initial thread-safe `const class Client` backed by `libnats`, synchronous subscriptions, queue groups, request/reply, graceful `drain`, benchmarks (`1.05×`–`1.09×` of C single-thread, `0.86×` 8-thread shared publish), and CI.
