# nats

A fast, type-safe core NATS messaging client for [Avant](https://github.com/avant-lang/avant) backed by [nats.c](https://github.com/nats-io/nats.c) (`libnats`) via Avant's native C FFI. Subscriptions use synchronous `next_msg(timeout_ms)` with `blocking` FFI calls and a non-blocking fast path, avoiding foreign-thread C callbacks while keeping GC safepoints responsive.

## Quick Example

```avant
import nats

fn main {
  if c = nats.connect("nats://127.0.0.1:4222") {
    defer c.close()
    if sub = c.subscribe("greetings") {
      defer sub.close()
      _ = c.publish("greetings", "hello avant")
      _ = c.flush()
      if msg = sub.next_msg(1000) {
        puts("${msg.subject}: ${msg.data}")
      } else e {
        puts("receive failed: ${e.message()}")
      }
    }
  } else e {
    puts("connect failed: ${e.message()}")
  }
}
```

---

## Table of Contents

- [Features and Scope](#features-and-scope)
- [Requirements and Installation](#requirements-and-installation)
- [Connecting and Lifecycle](#connecting-and-lifecycle)
- [Publishing](#publishing)
- [Subscribing](#subscribing)
- [Request-Reply](#request-reply)
- [Messages](#messages)
- [Error Handling](#error-handling)
- [Concurrency, Lifetimes, and Validation](#concurrency-lifetimes-and-validation)
- [API Reference](#api-reference)
- [Testing and Coverage](#testing-and-coverage)
- [Contributing](#contributing)
- [License](#license)

---

## Features and Scope

- Core NATS publish, publish-with-reply, and flush.
- Synchronous subscriptions and queue-group subscriptions (with `*` and `>` wildcards).
- Non-blocking fast path on `next_msg` before entering the `blocking` FFI wait.
- Synchronous request-reply (`request`).
- Strict input validation on URLs, subjects, reply subjects, queues, and timeouts.
- Binary-safe and empty payloads (up to `2,147,483,647` bytes).

**Out of scope in this version:** JetStream, Key-Value store, Object Store, NATS message headers, async callback subscriptions, `drain`, `auto_unsubscribe`, TLS/reconnect/credentials option builders, and multi-server URL arrays.

---

## Requirements and Installation

- **Avant** `>= 0.59.0`
- **`libnats-dev`** providing the `pkg-config` package `libnats`.

Add `nats` to your project's `avant.toml` and opt in to its C shim under `[link]`:

```toml
[dependencies]
nats = { git = "https://github.com/avant-lang/nats.git", rev = "v0.1.0" }

[link]
nats = "source"
```

Then fetch dependencies:

```sh
avant fetch
```

---

## Connecting and Lifecycle

Connect with `nats.connect(url, timeout_ms)` or `nats.Client.connect(url, timeout_ms)`:

- `url` defaults to `"nats://127.0.0.1:4222"`. Inline credentials supported by `nats.c` (such as `nats://user:pass@host:4222` or `nats://token@host:4222`) are accepted via the URL string.
- `timeout_ms` defaults to `5000`. Passing `0` omits `natsOptions_SetTimeout` and uses the `nats.c` default. Negative values return `NatsError` (`"Invalid Argument"`).
- `client.is_closed(): Bool` reports whether the handle has been closed.
- `client.close()` is idempotent and closes the underlying connection.

---

## Publishing

- `client.publish(subject, payload): Void | NatsError` — sends `payload` to `subject`.
- `client.publish_request(subject, reply, payload): Void | NatsError` — publishes with a reply subject (`reply` may be `""`).
- `client.flush(timeout_ms: 5000): Void | NatsError` — flushes buffered outbound data (`timeout_ms > 0` uses `natsConnection_FlushTimeout`; `timeout_ms == 0` uses `natsConnection_Flush` with no explicit timeout).

Wildcards (`*`, `>`) are rejected on publish subjects and non-empty reply subjects.

---

## Subscribing

- `client.subscribe(subject): Subscription | NatsError` — subscribes to `subject` (supports `*` and `>` wildcards).
- `client.queue_subscribe(subject, queue): Subscription | NatsError` — subscribes as part of a queue group (wildcards are allowed in `subject`, rejected in `queue`).
- `sub.next_msg(timeout_ms: 5000): Message | NatsError` — returns the next queued message.
- `sub.unsubscribe(): Void | NatsError` — unsubscribes explicitly (calling `unsubscribe` a second time on an unclosed subscription returns a `nats.c` error).
- `sub.close()` — unsubscribes if active and releases the handle (idempotent).
- `sub.is_closed(): Bool` — returns `true` if `sub` or its parent `Client` is closed.

### `next_msg` Timeout Semantics

1. `timeout_ms < 0` returns `NatsError` (`"Invalid Argument"`) **before** reading, preserving any queued message.
2. Otherwise, `next_msg` performs a non-blocking poll first: if a message is ready, it returns immediately; if the subscription or connection is closed, it returns the error immediately without waiting.
3. On an empty queue, it falls through to the `blocking` FFI wait for `timeout_ms` milliseconds (`timeout_ms == 0` returns a timeout error immediately).

---

## Request-Reply

```avant
if reply = c.request("math.double", "21", timeout_ms: 2000) {
  puts("reply: ${reply.data}")
} else e {
  puts("request failed: ${e.message()}")
}
```

For manual request-reply workflows, subscribe to a reply subject first and publish with `publish_request(subject, reply, payload)`.

---

## Messages

`Message` is a struct with three fields:

```avant
pub struct Message {
  pub subject: String
  pub reply: String // "" when no reply subject is present
  pub data: String  // "" for empty payloads
}
```

Payloads are copied eagerly into Avant `String` values with explicit byte lengths (and the underlying `natsMsg` is destroyed immediately before returning). Payloads are not scanned for NUL bytes or UTF-8, so binary data and embedded NUL bytes are preserved, up to `2,147,483,647` bytes (`INT32_MAX`).

---

## Error Handling

All fallible methods return `T | NatsError`:

```avant
pub struct NatsError: Error {
  pub msg: String
  pub fn message: String
}
```

Errors are populated from `natsStatus_GetText` in a 256-byte thread-local buffer (truncated at 255 bytes). `NatsError` does not expose a numeric status code enum or helper predicates such as `is_timeout()`. Calling methods on a closed `Client` or `Subscription` returns `"connection closed"` or `"subscription closed"`.

---

## Concurrency, Lifetimes, and Validation

- **Not `const class`:** Neither `Client` nor `Subscription` is a `const class`, so they cannot be shared directly across `spawn` tasks as immutable handles. Open a connection inside a spawned task when you need an independent background reader or writer.
- **GC safepoints:** All potentially blocking `libnats` operations (`connect`, `close`, `publish`, `publish_request`, `request`, `subscribe`, `queue_subscribe`, `next_msg`, `unsubscribe`, `sub_destroy`, `flush`) are declared `fun blocking` so they yield their worker-pool slot.
- **Refcounting and cleanup:** Both `Client` and `Subscription` register `gc.finalize` callbacks and provide idempotent `close()`. Prefer `defer c.close()` and `defer sub.close()`. Every `Subscription` retains both an Avant reference to its parent `Client` and a C-level reference count so premature GC or `Client.close()` cannot cause use-after-free.
- **Timeout clamping:** Positive `timeout_ms` values are clamped to `3,153,600,000,000` ms (~100 years) to prevent deadline overflow inside `libnats`.
- **Input validation:**
  - `url` rejects embedded NUL, bytes `<= 32` (whitespace/control characters including CR/LF), `"` (34), and DEL (127).
  - `subject`, `reply`, and `queue` reject embedded NUL, empty strings (except empty `reply` in `publish_request`), bytes `<= 0x20`, and `0x7f`.

---

## API Reference

| Symbol | Signature |
| --- | --- |
| `nats.connect` | `fn(url: String = "nats://127.0.0.1:4222", timeout_ms: Int = 5000): Client \| NatsError` |
| `Client.connect` | `fn(url: String = "nats://127.0.0.1:4222", timeout_ms: Int = 5000): Client \| NatsError` |
| `Client.is_closed` | `fn: Bool` |
| `Client.close` | `fn` |
| `Client.publish` | `fn(subject: String, payload: String): Void \| NatsError` |
| `Client.publish_request` | `fn(subject: String, reply: String, payload: String): Void \| NatsError` |
| `Client.request` | `fn(subject: String, payload: String, timeout_ms: Int = 5000): Message \| NatsError` |
| `Client.subscribe` | `fn(subject: String): Subscription \| NatsError` |
| `Client.queue_subscribe` | `fn(subject: String, queue: String): Subscription \| NatsError` |
| `Client.flush` | `fn(timeout_ms: Int = 5000): Void \| NatsError` |
| `Subscription.is_closed` | `fn: Bool` |
| `Subscription.next_msg` | `fn(timeout_ms: Int = 5000): Message \| NatsError` |
| `Subscription.unsubscribe` | `fn: Void \| NatsError` |
| `Subscription.close` | `fn` |

---

## Testing and Coverage

```sh
avant test --coverage
```

The test suite runs an in-process NATS wire-protocol server over loopback TCP so `libnats` success and error paths are verified deterministically without an external `nats-server`.

---

## Contributing

Contributions are welcome. Please open an issue before starting significant work.

```sh
git clone https://github.com/avant-lang/nats
cd nats
avant test --coverage
```

---

## License

MIT — see [LICENSE](LICENSE).
