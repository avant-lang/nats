# avant-nats

A fast, thread-safe NATS client for [Avant](https://github.com/avant-lang/avant) backed by `nats.c` (`libnats`). It provides a `const class Client` that can be shared safely across `spawn` tasks, synchronous subscriptions that compose naturally with Avant concurrency without foreign-thread callbacks, queue groups, request/reply, graceful `drain`, and full GC safepoint safety.

## Table of Contents

- [Quick Start](#quick-start)
- [Installation](#installation)
- [Core Concepts](#core-concepts)
  - [Client (Thread-Safe)](#client-thread-safe)
  - [Publish and Flush](#publish-and-flush)
  - [Subscriptions and Queue Groups](#subscriptions-and-queue-groups)
  - [Request and Reply](#request-and-reply)
  - [JetStream and Key-Value Store](#jetstream-and-key-value-store)
  - [Graceful Drain and Close](#graceful-drain-and-close)
- [Error Handling and Safety](#error-handling-and-safety)
- [Benchmarks](#benchmarks)
- [Testing and CI](#testing-and-ci)
- [License](#license)

## Quick Start

```avant
import nats

fn main {
  c = nats.connect("nats://127.0.0.1:4222") else e {
    panic(e.message())
  }
  defer c.close()

  sub = c.subscribe("events.>") else e { panic(e.message()) }
  defer sub.close()

  _ = c.publish("events.user.created", "{\"id\":1}")
  _ = c.flush()

  if msg = sub.next_msg(2000) {
    print("${msg.subject}: ${msg.data}\n")
  }
}
```

## Installation

Install `libnats` via your OS package manager (`libnats-dev` on Debian/Ubuntu, `cnats` on Homebrew) or build the latest upstream release directly from [`nats-io/nats.c`](https://github.com/nats-io/nats.c) (recommended for up-to-date security fixes and JetStream/KV hardening; CI builds and caches `nats.c v3.15.0` with TLS + compiler hardening enabled):

```sh
curl -fsSL https://github.com/nats-io/nats.c/archive/refs/tags/v3.15.0.tar.gz -o /tmp/nats-c.tar.gz
tar -xzf /tmp/nats-c.tar.gz -C /tmp
cmake -S /tmp/nats.c-3.15.0 -B /tmp/nats-c-build \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=/usr/local/nats-c \
  -DNATS_BUILD_WITH_TLS=ON -DNATS_BUILD_TLS_FORCE_HOST_VERIFY=ON \
  -DNATS_BUILD_EXAMPLES=OFF -DNATS_BUILD_STREAMING=OFF -DNATS_COMPILER_HARDENING=ON -DBUILD_TESTING=OFF
cmake --build /tmp/nats-c-build -j"$(nproc)" && sudo cmake --install /tmp/nats-c-build
export PKG_CONFIG_PATH="/usr/local/nats-c/lib/pkgconfig:${PKG_CONFIG_PATH:-}"
export LD_LIBRARY_PATH="/usr/local/nats-c/lib:${LD_LIBRARY_PATH:-}"
```

Then add `avant-nats` to your `avant.toml`:

```toml
[dependencies]
nats = { git = "https://github.com/avant-lang/nats.git" }
```

Avant resolves `libnats` automatically via `pkg-config` and compiles `c/avant_nats_shim.c`.

## Core Concepts

### Client (Thread-Safe)

`Client` is a `const class` backed by an atomic-refcounted handle table in C, so a single connection can be captured directly by multiple `spawn` tasks and shared across HTTP/WebSocket worker loops with zero use-after-free risk even under concurrent `close()` or `drain()`.

| Constructor / Method | Description |
| --- | --- |
| `nats.connect(url = "nats://127.0.0.1:4222", timeout_ms = 5000)` | Connects to a NATS server (alias for `Client.connect`). |
| `c.is_closed()` | Returns `true` after `close()`, `drain()`, or server disconnect. |
| `c.close()` | Immediately closes the connection (idempotent; also guarded by a GC finalizer). |
| `c.drain(timeout_ms = 5000)` | Gracefully flushes outbound messages, drains active subscriptions, and closes the connection. |

### Publish and Flush

Payloads are binary-safe (preserving embedded NUL bytes). Subjects are validated before hitting the wire.

```avant
_ = c.publish("orders.new", payload)
_ = c.publish_request("orders.new", "inbox.42", payload)
_ = c.flush(timeout_ms: 5000)
```

| Method | Description |
| --- | --- |
| `c.publish(subject, payload)` / `c.publish_bytes(subject, payload: Bytes)` | Publishes `String` or zero-copy `Bytes` payload to `subject` (wildcards `*` and `>` rejected). |
| `c.publish_request(subject, reply, payload)` / `c.publish_request_bytes(...)` | Publishes with an explicit `reply` subject. |
| `c.flush(timeout_ms = 5000)` | Flushes buffered outbound commands to the server (`0` uses libnats default timeout). |

### Subscriptions and Queue Groups

Synchronous `Subscription` handles read already-queued messages through a fast non-blocking path (`nowait`) before releasing the GC safepoint for blocking waits.

```avant
sub = c.subscribe("jobs.*") else e { panic(e.message()) }
defer sub.close()

qsub = c.queue_subscribe("jobs.work", "workers") else e { panic(e.message()) }
defer qsub.close()

if msg = qsub.next_msg(timeout_ms: 5000) {
  print("${msg.subject} (${msg.data.size} bytes)\n")
} else e {
  if e.is_timeout() {
    // idle poll
  }
}
```

| Method / Field | Description |
| --- | --- |
| `c.subscribe(subject)` | Subscribes to `subject` (supports `*` and `>` wildcards). |
| `c.queue_subscribe(subject, queue)` | Joins a load-balanced queue group so only one subscriber receives each message. |
| `sub.next_msg(timeout_ms = 5000)` | Returns the next `Message` (`subject`, `reply`, `data`, zero-copy `data_bytes()`) or `NatsError`. |
| `sub.unsubscribe()` | Unsubscribes from the server while keeping the handle inspectable. |
| `sub.is_closed()` / `sub.close()` | Inspects or destroys the subscription (also guarded by a GC finalizer). |

### Request and Reply

`c.request` performs a synchronous request/reply round-trip with automatic inbox management:

```avant
ready = sync.Channel(Bool).new(1)
responder = spawn {
  if sub = c.subscribe("rpc.echo") {
    defer sub.close()
    _ = c.flush()
    _ = ready.send(true)
    if req = sub.next_msg(2000) {
      _ = c.publish(req.reply, "echo:${req.data}")
      _ = c.flush()
    }
  }
  0
}
_ = ready.recv()
reply = c.request("rpc.echo", "hello", timeout_ms: 2000) else e { panic(e.message()) }
// Binary zero-copy variant: c.request_bytes("rpc.echo", payload_bytes, timeout_ms: 2000)
```

### JetStream and Key-Value Store

`c.jetstream(timeout_ms = 5000)` returns a thread-safe `const class JetStream` handle supporting durable streams, `publish` / `publish_bytes`, push and pull consumers (`subscribe`, `pull_subscribe`, `fetch`, `ack`, `ack_sync`, `nak`), and JetStream Key-Value buckets (`const class KvStore`):

```avant
js = c.jetstream() else e { panic(e.message()) }
defer js.close()

_ = js.add_stream("ORDERS", ["orders.>"], storage_memory: true)
ack = js.publish_bytes("orders.new", payload_bytes) else e { panic(e.message()) }

sub = js.pull_subscribe("orders.new", "worker-1") else e { panic(e.message()) }
defer sub.close()
for msg in sub.fetch(10, 2000) else e { panic(e.message()) } {
  _ = msg.ack_sync()
  msg.close()
}

kv = js.create_kv("SESSIONS") else e { panic(e.message()) }
defer kv.close()
_ = kv.put_bytes("tok-1", payload_bytes)
```

| Type / Method | Description |
| --- | --- |
| `js.add_stream(name, subjects, max_msgs = -1, max_bytes = -1, storage_memory = false)` | Creates a JetStream stream and returns `StreamInfo`. |
| `js.stream_info(name)` / `js.purge_stream(name)` / `js.delete_stream(name)` | Inspects, purges, or deletes a stream. |
| `js.publish(subject, payload)` / `js.publish_bytes(subject, payload)` | Publishes persistently and returns `PubAck` (`stream`, `sequence`, `duplicate`). |
| `js.subscribe(subject, durable = "")` / `js.pull_subscribe(subject, durable)` | Creates a push (`next_msg`) or pull (`fetch`) `JsSubscription`. |
| `msg.ack()` / `msg.ack_sync()` / `msg.nak()` / `msg.close()` | Acknowledges or requests redelivery on `JsMessage`. |
| `js.create_kv(bucket, history = 1, max_bytes = -1)` / `js.kv(bucket)` / `js.delete_kv(bucket)` | Creates, opens, or deletes a `const class KvStore` bucket (`put`, `put_bytes`, `get`, `delete`). |

### Graceful Drain and Close

Call `c.drain(timeout_ms = 5000)` on server shutdown to finish flushing pending publishes and processing in-flight subscription messages before closing the socket. Call `c.close()` for immediate teardown. Both are idempotent and safe to race against in-flight operations in other tasks.

## Error Handling and Safety

- **Typed errors with timeout detection:** Fallible operations return `T | NatsError`. Use `e.message()` for the diagnostic text and `e.is_timeout()` to distinguish `NATS_TIMEOUT` from connection or protocol errors without matching strings.
- **GC safepoint safety:** Blocking FFI calls (`connect`, `publish`, `request`, `next_msg`, `flush`, `drain`, `close`) are declared `fun blocking` so stop-the-world GC collections never stall behind network waits.
- **Input validation:** URLs reject embedded NUL bytes, control characters, whitespace, quotes, and backslashes; subjects/queues/replies reject embedded NUL bytes, whitespace, control characters, and invalid wildcards; timeouts reject negative values and clamp extreme `Int` values to prevent deadline overflow in `libnats`.

## Benchmarks

Measured against local Docker `nats:2-alpine` with Avant v0.86.0 (`avant compile --release --cpu=native`) against a direct C client using the same system `libnats` (`cc -O3 -march=native`), median of 3 rounds (32-byte payload):

| Workload | C (`libnats -O3`) | Avant (`--release`) | Avant / C |
| --- | ---: | ---: | ---: |
| Single-thread `publish` (msgs/s) | 2,434,833 | 2,500,000 | **1.03×** |
| Pub/Sub throughput (msgs/s) | 808,588 | 819,672 | **1.01×** |
| Request/Reply RTT (reqs/s) | 999 | 999 | **1.00×** |
| 8-thread shared `publish` (msgs/s) | 989,499 | 968,523 | **0.98×** |
| Peak RSS (`VmHWM`) | 8.0 MiB | 11.3 MiB | 1.4× |

Lock-free atomic connection acquisition keeps multi-threaded `publish()` at ~0.98× of raw C while guaranteeing memory-safe concurrent `close()` and `drain()` across tasks (which raw `nats.c` callers must synchronize manually).

Reproduce locally against any running `nats-server`:

```sh
NATS_URL=nats://127.0.0.1:4222 sh bench/run.sh
```

## Testing and CI

- **Offline unit & protocol suite (140 assertions):**
  ```sh
  avant test --coverage
  ```
- **Live NATS 2 + JetStream integration suite (20 assertions):**
  ```sh
  NATS_URL=nats://127.0.0.1:4222 avant run tests/live_nats.av
  ```
- **CI:** `.github/workflows/ci.yml` runs `avant format --check`, `avant test --coverage`, and `tests/live_nats.av` against `nats:2-alpine -js` on every push and pull request.

## License

MIT
