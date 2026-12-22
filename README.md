<p align="center">
  <img
    src="https://raw.githubusercontent.com/iridiumdesign/iridium-stomp/main/branding/iridium-stomp-github-banner.png"
    alt="iridium-stomp"
    width="880">
</p>

[![CI](https://github.com/iridiumdesign/iridium-stomp/actions/workflows/ci.yml/badge.svg)](https://github.com/iridiumdesign/iridium-stomp/actions/workflows/ci.yml)

An asynchronous STOMP 1.2 client library for Rust.

> **Early Production Testing**: This library is heavily tested (400+ unit,
> integration and fuzz tests) and is currently in early production use as a monitoring and
> message processing tool. In that role it has shown improved reliability over
> previous libraries, surviving broker restarts, message queue cycling, and
> heartbeat delays with automatic reconnection. Not all features have been
> exercised in production yet. APIs may change.

## Design Goals

- **Async-first architecture** — Built on Tokio from the ground up.

- **Correct frame parsing** — Handles arbitrary TCP chunk boundaries, binary
  bodies with embedded NULs, and the full STOMP 1.2 frame format.

- **Automatic heartbeat management** — Negotiates heartbeat intervals per the
  spec, sends a heartbeat whenever the connection has been quiet for one
  interval, and drops and re-establishes the connection when the server goes
  silent.

- **Transparent reconnection** — Stability-aware exponential backoff, automatic
  resubscription, and pending message cleanup on disconnect. Connection
  attempts and writes are bounded, so a broker that stops answering or stops
  reading cannot hang the client.

- **Small, explicit API** — One way to do things, clearly documented, easy to
  understand.

- **Production-ready testing** — 400+ tests including fuzz testing, stress
  testing, stub brokers that misbehave on purpose, and regression capture for
  previously-failing edge cases.

## Installation

```toml
[dependencies]
iridium-stomp = "0.7"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The minimum supported Rust version is 1.88. The default feature set is empty;
the `cli` feature builds the [`stomp` command-line client](#cli).

By default the connection is plain TCP, so credentials and messages cross the
network unencrypted. The `tls` feature adds [`stomps://`](#tls), and the `ws`
feature adds [`ws://` and `wss://`](#websocket).

## Quick Start

**Send a message:**

```rust,no_run
use iridium_stomp::Connection;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let conn = Connection::connect(
        "127.0.0.1:61613",
        "guest",
        "guest",
        Connection::DEFAULT_HEARTBEAT,
    ).await?;

    conn.send("/queue/test", "hello from iridium-stomp").await?;

    conn.close().await?;
    Ok(())
}
```

**Listen for messages** (add `futures = "0.3"` to your `Cargo.toml`)**:**

```rust,no_run
use futures::StreamExt;
use iridium_stomp::{AckMode, Connection};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let conn = Connection::connect(
        "127.0.0.1:61613",
        "guest",
        "guest",
        Connection::DEFAULT_HEARTBEAT,
    ).await?;

    let mut sub = conn.subscribe("/queue/test", AckMode::Auto).await?;

    while let Some(frame) = sub.next().await {
        println!("Received: {}", frame);
    }

    conn.close().await?;
    Ok(())
}
```

## Documentation

For a deeper understanding, read the docs in this order:

1. **[STOMP 1.2 overview](docs/stomp_spec.md)** — protocol concepts (frames, commands, ack modes)
2. **[Subscriber guide](docs/subscriber-guide.md)** — full tutorial covering connect, subscribe, ack, reconnect, and error handling
3. **Reference docs** — [subscriptions](docs/subscriptions.md), [durable subscriptions](docs/durable_subscriptions.md), [heartbeats](docs/heartbeats.md), [WebSocket](docs/websocket.md), [HTTP proxy](docs/proxy.md)

### Examples

Run any example with `cargo run --example <name>` (requires a local STOMP broker):

| Example | What it demonstrates |
|---------|---------------------|
| `send` | Send a text message with the convenience method |
| `send_advanced` | Build a SEND frame with custom headers |
| `listen` | Subscribe and print incoming messages |
| `subscribe` | Single subscription with `SubscriptionOptions` and per-message ack |
| `multi_subscribe` | Multiple subscriptions merged into one stream, error monitoring, graceful shutdown |
| `subscribe_with_headers` | Passing broker-specific headers via `subscribe_with_headers` |
| `ack_roundtrip` | Diagnostic: does an ACK take on this broker? Sends a message, acknowledges it in `client-individual` mode, reconnects, and reports whether the broker redelivers it (takes arguments; see the file's header) |
| `transactions` | Begin, commit, and abort transactions |

## Features

### Heartbeat Negotiation

Heartbeats are negotiated automatically during connection. Use the provided
constants or the `Heartbeat` struct for type-safe configuration:

```rust,ignore
use iridium_stomp::{Connection, Heartbeat};

// Use predefined constants
let conn = Connection::connect(addr, login, pass, Connection::DEFAULT_HEARTBEAT).await?;
let conn = Connection::connect(addr, login, pass, Connection::NO_HEARTBEAT).await?;

// Or use the Heartbeat struct for custom intervals
let hb = Heartbeat::new(5000, 10000);  // send every 5s, expect every 10s
let conn = Connection::connect(addr, login, pass, &hb.to_string()).await?;

// Create from Duration for symmetric intervals
use std::time::Duration;
let hb = Heartbeat::from_duration(Duration::from_secs(15));
```

The library handles the negotiation (taking the maximum of client and server
preferences). It sends a heartbeat once one interval has passed since it last
wrote anything, and if nothing arrives for twice the receive interval it drops
the connection and reconnects, whether or not the client itself is busy
sending. See [docs/heartbeats.md](docs/heartbeats.md).

### Subscription Management

Subscribe to destinations with automatic resubscription on reconnect:

```rust,ignore
use iridium_stomp::AckMode;

// Auto-acknowledge (server considers delivered immediately)
let sub = conn.subscribe("/queue/events", AckMode::Auto).await?;

// Client-acknowledge (cumulative)
let sub = conn.subscribe("/queue/jobs", AckMode::Client).await?;

// Client-individual (per-message acknowledgement)
let sub = conn.subscribe("/queue/tasks", AckMode::ClientIndividual).await?;
```

In the client modes, acknowledge each message with the frame you received:

```rust,ignore
while let Some(frame) = sub.next().await {
    // ... handle it ...
    sub.ack_frame(&frame).await?;   // or sub.nack_frame(&frame)
}
```

`ack_frame` reads the id from the frame: the `ack` header on STOMP 1.2, the
`message-id` on 1.1. Some brokers (ActiveMQ Classic) silently ignore an ACK
that carries the wrong one, so prefer it to building the id yourself.

For broker-specific headers (durable subscriptions, selectors, etc.):

```rust,ignore
use iridium_stomp::SubscriptionOptions;
use iridium_stomp::AckMode;

let options = SubscriptionOptions::new()
    .header("activemq.subscriptionName", "my-durable-sub")
    .header("selector", "priority > 5");

let sub = conn.subscribe_with_options("/topic/events", AckMode::Client, options).await?;
```

When a subscription's stream ends (`sub.next()` yields `None`), the handle
says why:

```rust,ignore
use iridium_stomp::SubscriptionEnd;

while let Some(frame) = sub.next().await {
    // ...
}
match sub.ended() {
    Some(SubscriptionEnd::Abandoned { message }) => eprintln!("broker refused it: {message}"),
    Some(SubscriptionEnd::Overflowed { limit }) => eprintln!("fell more than {limit} behind"),
    Some(SubscriptionEnd::Unsubscribed) | Some(SubscriptionEnd::ConnectionClosed) => {}
    other => eprintln!("ended: {other:?}"),
}
```

A subscription is abandoned after repeated broker ERROR frames for its
destination, and failed when more than `overflow_limit` messages are parked
behind a consumer that has stopped reading. A reconnect is neither: the
subscription is re-established and `ended()` stays `None`.

### Cloneable Connection

The `Connection` is cloneable and thread-safe. Multiple tasks can share the
same connection:

```rust,ignore
let conn = Connection::connect(...).await?;
let conn2 = conn.clone();

tokio::spawn(async move {
    conn2.send_frame(some_frame).await.unwrap();
});
```

### TLS

Enable the `tls` feature and connect with a `stomps://` URL. The port defaults
to 61614:

```toml
iridium-stomp = { version = "0.7", features = ["tls"] }
```

```rust,ignore
use iridium_stomp::{ConnectOptions, Connection, TlsOptions};

// Only needed for a private CA or mutual TLS. By default the operating
// system's certificate authorities are trusted.
let tls = TlsOptions::new()
    .ca_file("corp-ca.pem")
    .client_cert("client.pem", "client.key");

let conn = Connection::connect_url(
    "stomps://broker.example.com:61614",
    login,
    passcode,
    Connection::DEFAULT_HEARTBEAT,
    ConnectOptions::new().tls(tls),
).await?;
```

Reconnects use TLS too. If either side refuses the other's certificate, the
first connection fails at once with `ConnError::Tls` instead of retrying.
`TlsOptions::server_name` covers a broker reached under another name than its
certificate's. TLS is provided by `rustls`, with `aws-lc-rs`, which needs a C
compiler to build.

Hybrid post-quantum key exchange (X25519MLKEM768) is used when the broker
supports it, and classical key exchange when it does not. Each connection logs
which it got, in the `key_exchange` field of the `TLS established` event.

`connect_url` also takes `stomp://` for plain TCP, with or without the feature.

### WebSocket

For brokers reached over HTTP, enable the `ws` feature and use a `ws://` URL, or
`wss://` with the `tls` feature as well:

```rust,ignore
let conn = Connection::connect_url(
    "wss://broker.example.com/ws",
    login,
    passcode,
    Connection::DEFAULT_HEARTBEAT,
    ConnectOptions::new(),
).await?;
```

`WsOptions` adds headers to the upgrade request. Brokers differ over
WebSocket, and binary bodies need care on both RabbitMQ and ActiveMQ Classic:
see [docs/websocket.md](docs/websocket.md) before sending any.

### HTTP Proxy

To reach the broker through an HTTP proxy, with any kind of address:

```rust,ignore
let proxy = ProxyOptions::new("http://proxy.example.com:3128")
    .credentials("alice", password);    // only if the proxy wants them

let options = ConnectOptions::new().proxy(proxy);
```

The tunnel is made with `CONNECT`, and TLS runs through it to the broker.
Many proxies allow only port 443. See [docs/proxy.md](docs/proxy.md).

### Custom CONNECT Headers

Use `ConnectOptions` to customize the STOMP CONNECT frame for broker-specific
requirements like durable subscriptions or virtual hosts:

```rust,ignore
use iridium_stomp::{Connection, ConnectOptions};

let options = ConnectOptions::new()
    .client_id("my-durable-client")     // Required for ActiveMQ durable subscriptions
    .host("/production")                 // Virtual host (RabbitMQ)
    .accept_version("1.1,1.2")          // Version negotiation
    .header("custom-key", "value");     // Broker-specific headers

let conn = Connection::connect_with_options(
    "localhost:61613",
    "guest",
    "guest",
    Connection::DEFAULT_HEARTBEAT,
    options,
).await?;
```

### Receipt Confirmation

Request delivery confirmation from the broker using RECEIPT frames:

```rust,ignore
use iridium_stomp::{Connection, Frame};
use std::time::Duration;

let msg = Frame::new("SEND")
    .header("destination", "/queue/important")
    .set_body(b"critical data".to_vec());

// Send and wait for confirmation (with timeout). The receipt header is added
// for you - do not set one yourself.
conn.send_frame_confirmed(msg, Duration::from_secs(5)).await?;

// Or hold the confirmation and await it later. The receipt id is generated
// for you and carried by the returned handle.
let msg = Frame::new("SEND")
    .header("destination", "/queue/test")
    .set_body(b"data".to_vec());
let handle = conn.send_frame_with_receipt(msg).await?;
handle.wait(Duration::from_secs(5)).await?;
```

### Connection Error Handling

Connection failures (invalid credentials, server unreachable) are reported immediately:

```rust,ignore
use iridium_stomp::Connection;
use iridium_stomp::connection::ConnError;

match Connection::connect("localhost:61613", "user", "pass", Connection::DEFAULT_HEARTBEAT).await {
    Ok(conn) => {
        // Connected successfully
    }
    Err(ConnError::ServerRejected(err)) => {
        // Authentication failed or server rejected connection
        eprintln!("Server rejected: {}", err.message);
    }
    Err(ConnError::Io(err)) => {
        // Network error (connection refused, timeout, etc.)
        eprintln!("Network error: {}", err);
    }
    Err(err) => {
        eprintln!("Connection failed: {}", err);
    }
}
```

### Server Error Handling

Errors received after connection are surfaced as `ReceivedFrame::Error`:

```rust,ignore
use iridium_stomp::{Connection, ReceivedFrame};

while let Some(received) = conn.next_frame().await {
    match received {
        ReceivedFrame::Frame(frame) => {
            println!("Got {}: {:?}", frame.command, frame.get_header("destination"));
        }
        ReceivedFrame::Error(err) => {
            eprintln!("Server error: {}", err.message);
            if let Some(body) = &err.body {
                eprintln!("Details: {}", body);
            }
            break;
        }
        // `ReceivedFrame` is non-exhaustive: keep a wildcard arm.
        _ => {}
    }
}
```

### Connection Retry and Reconnection Backoff

The library uses exponential backoff (1s → 2s → 4s → 8s → 16s → 30s cap)
for both the **initial connection** and **reconnection after a drop**. This
means your application can start before the broker is available —
`Connection::connect` will retry until the broker comes up.

Authentication failures (`ConnError::ServerRejected`) fail immediately on
the initial connection so that bad configuration is surfaced fast. Other
handshake and protocol failures are retried with exponential backoff.

**Initial connection:**

| Scenario | Behavior |
|----------|----------|
| Broker unreachable at startup | Retries with exponential backoff up to 30s cap |
| Broker crashes mid-handshake | Retries with exponential backoff |
| Broker accepts the connection and never answers | The attempt is given up after `handshake_timeout` and retried with backoff |
| Bad credentials | Fails immediately (`ConnError::ServerRejected`) |

By default the initial connection retries for as long as it takes. A
command-line tool or a script should set `connect_timeout` so that a wrong
address is an error and not a hang.

**Timeouts**, all set on `ConnectOptions`:

| Option | Default | What it bounds |
|--------|---------|----------------|
| `connect_timeout` | none | The initial connection as a whole, across retries. On expiry `connect` returns the last error it saw. |
| `handshake_timeout` | 30s | One connection attempt (TCP connect, CONNECT, CONNECTED), on the first connection and on every reconnect. |
| `write_timeout` | 30s | The write of one frame. A broker that has stopped reading makes a write stall; on expiry the connection is dropped and re-established. Raise it if you send very large frames over a slow link. |
| `disconnect_timeout` | 5s | How long `close()` takes at most, including the wait for the broker's RECEIPT. The connection is torn down either way. |

**Reconnection after a drop (stability-aware):**

- If the connection was alive for at least `max(current_backoff, 5)` seconds,
  it is considered stable. On disconnect, backoff resets to 1 second for a fast
  reconnect.
- If the connection dies quickly after establishing (e.g., the broker closes the
  connection during resubscription), backoff doubles on each attempt up to a 30
  second cap: 1s → 2s → 4s → 8s → 16s → 30s.
- Authentication failures during reconnection continue exponential backoff
  without checking connection stability (they do not trigger a backoff reset).

Subscriptions are re-established automatically, each exactly once: one made
while the client is reconnecting is not sent a second time, and one ended
while reconnecting is neither replayed nor withdrawn from a session that never
had it. In the `client` and
`client-individual` ack modes, where the destination keeps unacknowledged
messages for the subscriber (a queue, or a durable topic subscription), the
broker redelivers them, so a message that was already in a subscription's
channel at the moment of the reconnect is seen twice; consumers should be
idempotent. Acknowledging the first copy sends nothing, since its id belongs
to the old session; the redelivered copy is acknowledged as usual.
See [what a consumer sees across a reconnect](docs/subscriber-guide.md#what-a-consumer-sees-across-a-reconnect)
for each ack mode.

| Scenario | Behavior |
|----------|----------|
| Stable connection drops after minutes | Reconnect in 1s (backoff resets) |
| Broker rejects subscriptions and closes connection | 1s, 2s, 4s, 8s, 16s, 30s cap |
| Authentication failure on reconnect | Exponential backoff (no stability-based reset) |
| Broker unreachable | Exponential backoff up to 30s |

#### Broker-Specific Notes

These were observed with RabbitMQ 3.11, ActiveMQ Classic 6.2 and ActiveMQ
Artemis 2.44; other versions may differ.

**A refused SUBSCRIBE.** RabbitMQ and Artemis answer with an ERROR frame and
close the connection, as the
[STOMP 1.2 specification](https://stomp.github.io/stomp-specification-1.2.html)
requires. The library reconnects and replays its subscriptions, the broker
refuses again, and after three ERROR frames for the destination the library
abandons that destination instead of looping: the stream of every
subscription to it ends, `Subscription::ended()` returns
`SubscriptionEnd::Abandoned`, and none of them is replayed again.
Abandonment is per destination, not per subscription, so a second
subscription to the same destination ends with the refused one;
subscriptions to other destinations carry on. (Earlier
Artemis releases were seen to leave the connection open after the ERROR;
2.44 closes it.)

**Subscription ids.** RabbitMQ and Artemis close the connection on a second
SUBSCRIBE with an id already in use, and Artemis on an UNSUBSCRIBE for an id it
does not know. Across a reconnect the library sends each SUBSCRIBE once and
does not send an UNSUBSCRIBE to a session that never had the subscription. If
you send raw SUBSCRIBE frames through `send_frame`, keeping ids unique is up to
you.

**Credentials with special characters.** A colon in a login or passcode works
on all three brokers. A backslash works on RabbitMQ and ActiveMQ Classic and is
rejected by Artemis: brokers disagree on whether CONNECT headers are escaped,
and no encoding of a backslash satisfies all of them. See
[docs/stomp_spec.md](docs/stomp_spec.md#content-and-encoding).

**Acknowledgements.** ActiveMQ Classic sends different values in a MESSAGE's
`ack` and `message-id` headers and silently ignores an ACK that carries the
wrong one. Acknowledge with `ack_frame`, which reads the right header.

## CLI

See [docs/cli.md](docs/cli.md) for the full reference (all commands, TUI
keyboard shortcuts, session reports, and exit codes).

An interactive CLI is included for testing and ad-hoc messaging. Install with
the `cli` feature:

```bash
cargo install iridium-stomp --features cli
```

Or run from source:

```bash
cargo run --features cli --bin stomp -- --help
```

### CLI Usage

```bash
# Connect and subscribe to a queue
stomp -a 127.0.0.1:61613 -s /queue/test

# Connect with custom credentials
stomp -a broker.example.com:61613 -l myuser -p mypass -s /queue/events

# Subscribe to multiple queues
stomp -s /queue/orders -s /queue/notifications

# Enable TUI mode for live monitoring
stomp --tui -a 127.0.0.1:61613 -s /topic/events

# Connect over TLS or WebSocket (install with --features cli,tls,ws)
stomp -a stomps://broker.example.com:61614 -s /queue/events
stomp -a wss://broker.example.com/ws -s /queue/events

# Through an HTTP proxy
stomp -a stomps://broker.example.com --proxy http://proxy.example.com:3128

# Send one message and exit; the exit code says whether the broker took it
stomp -a 127.0.0.1:61613 --send /queue/test 'hello'
```

### TUI Mode

The `--tui` flag enables a full terminal interface with:

- **Activity panel** - Live subscription counts with color coding
- **Message panel** - Scrollable message history with timestamps
- **Heartbeat indicator** - Animated pulse showing connection health
- **Command history** - Up/down arrows to navigate previous commands
- **Header toggle** - Press `Ctrl+H` to show/hide message headers

<!--
  SCREENSHOT TODO: capture the TUI (header + heartbeat, the messages pane, and
  a broker-errors pane if you can provoke one) and save it as
  branding/iridium-stomp-tui.png, then push to main so this absolute URL
  resolves on GitHub, crates.io, and docs.rs (relative paths do not render on
  crates.io — this matches the banner at the top).
-->
<p align="center">
  <img
    src="https://raw.githubusercontent.com/iridiumdesign/iridium-stomp/main/branding/iridium-stomp-tui.png"
    alt="iridium-stomp TUI: activity, messages, and heartbeat panels"
    width="880">
</p>

### Plain Mode

Without `--tui`, the CLI runs in plain mode with simple scrolling output:

```text
> send /queue/test Hello, World!
Sent to /queue/test

> sub /queue/other
Subscribed to: /queue/other

> help
Commands:
  send <destination> <message>  - Send a message
  sub <destination>             - Subscribe to a destination
  about                         - Show copyright and license
  summary [file]                - Print session summary (or save to file)
  report [file]                 - Full report with message history (or save to file)
  clear                         - Clear message history
  quit                          - Exit

> quit
Disconnecting...
```

<!--
  SCREENSHOT TODO: capture a plain-mode session (a subscribe, a received
  message with headers, a send) and save it as
  branding/iridium-stomp-cli.png, then push to main so this absolute URL
  resolves everywhere the README is rendered.
-->
<p align="center">
  <img
    src="https://raw.githubusercontent.com/iridiumdesign/iridium-stomp/main/branding/iridium-stomp-cli.png"
    alt="iridium-stomp plain CLI: interactive send and subscribe session"
    width="880">
</p>

## Running a Local Broker

The examples, the CLI, and the integration tests need a STOMP broker. The
included Docker Compose file starts RabbitMQ with the STOMP plugin enabled:

```bash
docker compose up -d
```

STOMP then listens on `127.0.0.1:61613` with `guest`/`guest`, and the
management UI is at <http://localhost:15672>. Point the CLI at it:

```bash
stomp -a 127.0.0.1:61613 -s /queue/test
```

Stop and remove the broker:

```bash
docker compose down -v
```

## Testing

The library includes comprehensive tests:

```bash
# Run all tests
cargo test

# Run specific test suites
cargo test --test heartbeat_unit    # Heartbeat parsing/negotiation
cargo test --test codec_heartbeat   # Wire format encoding/decoding
cargo test --test parser_unit       # Frame parsing edge cases
cargo test --test codec_fuzz        # Randomized chunk splitting
cargo test --test codec_stress      # Concurrent stress testing
cargo test --test liveness          # Silent, stalled and unresponsive brokers
cargo test --test resubscribe       # SUBSCRIBE/UNSUBSCRIBE across a reconnect
```

The CLI's own tests and the TLS and WebSocket ones need their features:
`cargo test --features cli,tls,ws`.

### Against a Real Broker

`tests/live_broker.rs` runs against a real broker when `STOMP_LIVE_ADDR` is
set, and is skipped otherwise. It checks what a fake broker cannot vouch
for: that acks take, that the broker redelivers after an overflow, that an
idle connection outlives the broker's TTL, and that a subscription survives
the broker restarting. See CONTRIBUTING for the recipe; it is run against
Artemis, ActiveMQ Classic and RabbitMQ before a release.

### Integration Tests in CI

The CI workflow includes a smoke integration test that verifies the library
works against a real RabbitMQ broker with STOMP enabled. This test ensures
end-to-end functionality beyond unit tests.

**How it works:**

1. **Broker Setup**: CI builds a Docker image with RabbitMQ 3.11 and the STOMP plugin pre-enabled (see `.github/docker/rabbitmq-stomp/Dockerfile`)

2. **Readiness Checks**: Before running tests, CI performs multi-stage readiness verification:
   - Waits for RabbitMQ management API to respond (indicates broker is starting)
   - Verifies STOMP plugin is fully enabled via the management API
   - Confirms STOMP port 61613 accepts TCP connections
   
   This ensures the broker is truly ready, preventing flaky test failures from timing issues.

3. **Smoke Test**: Runs `tests/stomp_smoke.rs` which:
   - Attempts a STOMP CONNECT with retry logic (5 attempts with backoff)
   - Verifies the broker responds with CONNECTED frame
   - Reports detailed connection diagnostics on failure

4. **Debugging**: If tests fail, CI automatically dumps RabbitMQ logs for troubleshooting

**Running integration tests locally:**

Use the provided helper script which mimics the CI workflow:

```bash
./scripts/test-with-rabbit.sh
```

Or manually with docker compose:

```bash
# Start RabbitMQ with STOMP
docker compose up -d

# Wait for it to be ready (management UI at http://localhost:15672)
# Then run the smoke test
RUN_STOMP_SMOKE=1 cargo test --test stomp_smoke

# Cleanup
docker compose down -v
```

The smoke test is skipped by default unless `RUN_STOMP_SMOKE=1` is set, since it requires an external broker.

## Security

- **TLS is opt-in.** `connect`, `connect_with_options`, and `stomp://` and
  `ws://` URLs speak plaintext: logins, passcodes and message bodies are readable by anything
  on the network path. Use a [`stomps://`](#tls) or `wss://` URL across any network you do
  not control. The broker's certificate is verified unless you call
  `TlsOptions::danger_accept_invalid_certs`, which is for development only.
- **The broker is treated as untrusted input.** Inbound frames are bounded by
  `ConnectOptions::max_frame_size` (16 MiB by default), so an oversized or
  never-ending frame is rejected rather than buffered. The crate contains no
  `unsafe`.
- **The CLI takes the passcode as a flag** (`-p`), which is visible in the
  process list and in shell history. Prefer a throwaway account when using it
  on a shared machine.

To report a vulnerability, see
[SECURITY.md](https://github.com/iridiumdesign/iridium-stomp/blob/main/SECURITY.md).

## License

Licensed under either of

- Apache License, Version 2.0
  ([LICENSE-APACHE](https://github.com/iridiumdesign/iridium-stomp/blob/main/LICENSE-APACHE))
- MIT License
  ([LICENSE-MIT](https://github.com/iridiumdesign/iridium-stomp/blob/main/LICENSE-MIT))

at your option. Releases through 0.6.0 were published under MIT alone, and
remain available under those terms.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in the work by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.

