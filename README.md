# avant-nats

A fast, type-safe NATS messaging client for Avant backed by [nats.c](https://github.com/nats-io/nats.c) (`libnats`) via Avant's native C FFI. Subscriptions use synchronous `next_msg(timeout_ms)` with `blocking` FFI calls, composing cleanly with Avant `spawn` tasks without foreign-thread C callbacks.

## Requirements

- Avant `>= 0.59.0`
- `libnats-dev` (`pkg-config` package `libnats`)

## Installation

Add `nats` to your project's `avant.toml` and opt in to its C link:

```toml
[dependencies]
nats = { git = "https://github.com/avant-lang/avant-nats.git", tag = "v0.1.0" }

[link]
nats = "source"
```

Then run `avant fetch`.

## Usage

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
      }
    }
  }
}
```

## Testing & Coverage

```sh
avant test --coverage
```

The test suite runs an in-process NATS wire-protocol server over loopback TCP so every `libnats` code path and error path is verified deterministically with 100% coverage.

## License

MIT
