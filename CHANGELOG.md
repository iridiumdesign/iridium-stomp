# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.7.1] - 2026-12-21

### Added

- **Connecting through an HTTP proxy.** `ProxyOptions`, set with `ConnectOptions::proxy`, names an `http://` proxy and, if it wants them, a user name and password for Basic authentication. The proxy is asked for a tunnel with `CONNECT`, so it works with `stomp://`, `stomps://`, `ws://`, `wss://` and plain `host:port` addresses, TLS stays end to end, and the broker's name is resolved by the proxy. Reconnects use the proxy too. A refusal, such as 407 or 403, fails the first connection at once with the new `ConnError::Proxy`; 5xx answers are retried. The `stomp` CLI takes `--proxy` and `--proxy-user`. See `docs/proxy.md` (#113)

## [0.7.0] - 2026-12-21

### Changed

- **The crate is now licensed under `MIT OR Apache-2.0`**, the Rust ecosystem's usual dual license, instead of MIT alone. Apache-2.0 adds an express patent grant that some downstream users need, and keeping MIT alongside it preserves GPLv2 compatibility. The license texts are `LICENSE-MIT` (the former `LICENSE`) and `LICENSE-APACHE`. Releases through 0.6.0 remain available under MIT. The code contributed under MIT alone (#72, #87, #88, #90) has been rewritten, with the same behaviour and public names, and the first-connection half of #72 now has its own test (#111, #75)
- The minimum `bytes` version is now 1.9, up from 1, which the WebSocket library needs (#113)

### Added

- **STOMP over WebSocket.** With the new `ws` feature, `Connection::connect_url` takes `ws://` URLs, and `wss://` with `tls` as well, for brokers reached over HTTP. `WsOptions`, set with `ConnectOptions::ws`, adds headers to the upgrade request and sets the size above which a STOMP frame is sent in fragments (64 KiB, the most Artemis accepts by default). An upgrade refused with a redirect or a 4xx status fails the first connection at once with the new `ConnError::WebSocket`. Tested against RabbitMQ, Artemis and ActiveMQ Classic; `docs/websocket.md` covers what each needs, binary bodies in particular (#113)
- **TLS.** With the new `tls` feature, `Connection::connect_url` takes a `stomps://` URL. The broker's certificate is checked against the operating system's trust store, and `TlsOptions`, set with `ConnectOptions::tls`, adds a private CA, a client certificate for mutual TLS, an expected server name, or, for development, turns verification off. Reconnects use TLS too. A certificate refused by either side fails the first connection at once with the new `ConnError::Tls` instead of being retried, and TLS options on a connection that would be plaintext are an error. Hybrid post-quantum key exchange (X25519MLKEM768) is used when the broker supports it, and each connection logs the TLS version and key exchange it got. TLS is `rustls` with `aws-lc-rs`; the default feature set is still empty (#94)
- `Connection::connect_url` also takes `stomp://` URLs for plain TCP, with or without the feature. A URL that cannot be used returns the new `ConnError::InvalidUrl`. The `stomp` CLI's `-a` accepts all of these URLs as well as `host:port` (#94, #113)
- The `stomp` CLI takes `--host <VHOST>`, also spelled `--vhost`, which sets the `host` header of the CONNECT frame. RabbitMQ selects a vhost with it, so the CLI can now reach one other than the default. The library has had `ConnectOptions::host` all along; only the flag was missing. It applies to the interactive client, the TUI and `--send` alike, and without it `/` is sent as before (#92)
- `ConnectOptions::handshake_timeout` bounds one connection attempt: the TCP connect, the CONNECT frame and the wait for CONNECTED. It applies to the first connection and to every reconnect, and defaults to `Connection::DEFAULT_HANDSHAKE_TIMEOUT` (30 seconds). An attempt that runs out fails with an `io::ErrorKind::TimedOut` error and is retried with backoff like any other. `connect_timeout` still bounds the first connection as a whole, across attempts (#134)
- `ConnectOptions::write_timeout` bounds the write of a single frame, defaulting to `Connection::DEFAULT_WRITE_TIMEOUT` (30 seconds). A frame not written in full within it ends the connection, which is then re-established. The bound covers the whole frame, so raise it if you send frames large enough, over a link slow enough, that one legitimately takes longer (#133)

### Fixed

- `close()` signals shutdown and drops the last handle to the connection at the same moment, and the I/O loop could act on either. On the second it hung up without closing the transport properly. Plain TCP does not show the difference; WebSocket and TLS do, and now always get their closing message (#113)
- **After giving up on a stalled write, the client kept the old socket open until its reconnect backoff was over**, up to 30 seconds. For that long the broker still saw the old session as connected and held its unacknowledged messages and subscriptions. The transport is now dropped as soon as the connection is given up on (#142)
- **A client that kept writing never noticed a broker that had gone silent.** The receive watchdog was restarted by every pass through the I/O loop, so it fired only if the loop sat idle for half the receive interval. A client sending more often than that never checked, which is the half-open connection heartbeats exist to catch. The check is now a deadline two receive intervals after the last thing received, and only receiving moves it. Heartbeat timing is also on the monotonic clock instead of the system clock, so a step in the system time no longer trips the check or holds heartbeats back (#132)
- **Heartbeats could be sent later than the negotiated interval.** They came from a fixed tick that skipped whenever a frame had been written within the last interval, so a frame sent partway through one pushed the next heartbeat out by a further tick, and the gap between writes could approach twice what was negotiated. A heartbeat is now due one interval after the last write, whatever that write was (#135)
- **A broker that stopped reading wedged the connection, and `close()` with it.** Writes were unbounded, so once the socket buffer filled the I/O loop sat in a write that would never finish: no reads, no heartbeat check, no shutdown. `close()` then waited without limit for room in the outbound queue, before its timeout had started, contrary to its documentation. Writes are now bounded by `write_timeout` and give way to shutdown, and `disconnect_timeout` covers queuing the DISCONNECT as well as the wait for its receipt; when the DISCONNECT cannot be queued in time, `close()` returns a `ConnError::Io` of kind `TimedOut` and tears the connection down as before (#133)
- **A reconnect to a broker that accepted the connection and never answered CONNECT hung for good.** The reconnect handshake had no timeout, so the client never backed off to try again, and it did not watch for shutdown, so after `close()` returned the background task and its socket stayed alive. Each attempt is now bounded by `handshake_timeout` and gives way to `close()` at any point. The first connection is bounded per attempt in the same way, so with no `connect_timeout` set it retries a silent broker instead of waiting on it. The first connection and reconnects now share one routine; their warnings read `initial connect failed` and `reconnect failed`, with the cause in the `error` field, where there used to be a message per stage (#134)
- **One subscription could be sent UNSUBSCRIBE twice on the same connection.** When a subscription overflowed, the library withdrew it and the `Subscription` handle, dropped afterwards, withdrew it again; so did a handle dropped after `Connection::unsubscribe` had been called with its id. The broker answers the second with an ERROR, and Artemis closes the connection. Each subscription's UNSUBSCRIBE is now written at most once (#148)
- **A login, passcode or other CONNECT header value containing a colon was rejected by ActiveMQ Artemis.** The colon was escaped as `\c`, as in any other frame, but STOMP 1.2 exempts CONNECT from that and Artemis reads the value verbatim, so correct credentials failed. A colon in a CONNECT (or STOMP) header value is now written as it is, which Artemis 2.44, RabbitMQ 3.11 and ActiveMQ Classic 6.2 all accept. A backslash, CR or LF is still escaped: no single form of a backslash works on every broker (RabbitMQ rejects it unescaped, Artemis reads the escape literally), so a credential containing one works on RabbitMQ and ActiveMQ Classic and not on Artemis, as before. When reading CONNECTED, a header value that is not validly escaped is taken verbatim instead of failing the handshake (#136)
- **Subscribing while the client was reconnecting sent SUBSCRIBE twice with the same id.** The subscription was replayed from the registry on the new connection, and then its own queued SUBSCRIBE was written as well. RabbitMQ and Artemis answer a duplicate subscription id with an ERROR and close the connection, costing a second reconnect; ActiveMQ Classic lets it pass. Unsubscribing, or dropping a `Subscription`, while reconnecting had the mirror fault: an UNSUBSCRIBE written to a session that never had the subscription, which every broker answers with an ERROR and Artemis by closing the connection. A queued SUBSCRIBE is now written only if its subscription is still registered and has not been subscribed on the current connection, and an UNSUBSCRIBE only on the connection its SUBSCRIBE went out on. A subscription made and ended before its SUBSCRIBE was written sends neither. A dropped `Subscription` whose cleanup lost the registry lock is now removed when its UNSUBSCRIBE is reached, where it used to linger, and be replayed after a reconnect, until the next MESSAGE for it (#137)
- **Every unacknowledged message was held in memory twice.** In the `client` and `client-individual` ack modes the library kept a copy of each whole MESSAGE frame beside the ids it needs to acknowledge it, and never read the copy. With large bodies and a consumer that acknowledges in batches that doubled the memory held for messages in flight. Only the ids are kept now (#143)
- **After a reconnect, acknowledging a message delivered on the old connection sent an ACK the new session had never issued.** Frames already in a subscription's channel, or still being processed, when the connection dropped could not be recalled. In the `client` and `client-individual` ack modes the broker redelivers them, so the application saw each one twice, and the first ack carried a dead id. Brokers ignore such an ACK or answer it with an ERROR on `next_frame()`, with nothing tying the ERROR to its cause. The library forgets a session's pending messages as soon as its connection drops, and, on a `client` or `client-individual` subscription it manages, an `ack`, `nack`, `ack_frame` or `nack_frame` for an id that is not outstanding now returns `Ok(())` without sending anything, logging at `debug`. Such an id was already acknowledged (directly, cumulatively, or by its other header) or belongs to a connection that has dropped, so sending it could only be ignored or rejected. Each ACK or NACK also carries the connection its message was delivered on, so one still queued when that connection drops is discarded rather than written to the next session. The redelivered copy is acknowledged as usual, and a broker that reuses message ids across sessions gets each message acknowledged exactly once, however the application interleaves its acks with redelivery. On a subscription the library does not manage (a raw SUBSCRIBE through `send_frame`), an unknown id is still sent as given (#118)

## [0.6.0] - 2026-09-18

### Changed

- **BREAKING — `ConnError::ServerRejected` and `ConnError::FrameRejected` now hold `Box<ServerError>` instead of `ServerError`.** `ServerError` is 144 bytes (it carries the whole ERROR `Frame`), which made `ConnError` 152 bytes and every `Result<_, ConnError>` in the crate that size — paid on the success path too, and copied up the stack at each `?`. Boxing drops `Result<(), ConnError>` from 152 bytes to 32. Reading is unaffected, since `Box<ServerError>` derefs: `err.message`, `err.body`, and `err.receipt_id` compile unchanged. Constructing needs `Box::new(...)`, and destructuring through the variant in a pattern no longer matches. This also clears `clippy::result_large_err`, which began failing CI when clippy 0.1.98 tightened the lint (#112)
- **BREAKING — a MESSAGE delivered to a subscription no longer also appears on `Connection::next_frame()`.** The background task used to hand every MESSAGE to its subscribers and then push it onto the connection-wide inbound channel as well, with an awaiting `send`. That channel holds 32 frames, so an application consuming only through `Subscription` handles — which is what the docs and `examples/subscribe.rs` show — filled it without knowing it existed, and the task blocked for good on the 33rd message: no heartbeats, no RECEIPTs (every `send_frame_confirmed` timed out), no further deliveries, and no reconnect, with nothing logged. `next_frame()` now yields, best effort within its channel's capacity (see the next entry), only a MESSAGE that matched no subscription, broker ERROR frames, the synthetic `x-abandoned` ERROR, and any other frame the library does not consume itself. If you were reading subscribed messages from `next_frame()`, read them from the `Subscription` instead (#114)
- The background task never waits on the inbound channel. Frames for `next_frame()` — the `x-abandoned` notice included — are offered with `try_send`; when the channel is full the frame is dropped and logged with `tracing::warn!`. A slow or absent `next_frame()` reader costs frames, never the connection (#114)
- **BREAKING — `SubscriptionOptions`, `ConnectOptions`, `ServerError`, `ConnError`, `ReceivedFrame` and `AckMode` are now `#[non_exhaustive]`.** This release had to break every `SubscriptionOptions { headers }` literal to add `channel_capacity` and `overflow_limit` (#115); marking the types that will plausibly grow means later fields and variants need not break anyone again. Outside the crate the structs can no longer be built with a literal, not even with `..Default::default()`, and a `match` on the enums needs a wildcard arm. `SubscriptionOptions` gains `new()` and a single-header `header(key, value)` builder, mirroring `ConnectOptions`; a `ServerError` is built with `ServerError::from_frame`. Reading the public fields is unchanged (#125)
  - Before: `SubscriptionOptions { headers: vec![("selector".into(), "priority > 5".into())] }`
  - After: `SubscriptionOptions::new().header("selector", "priority > 5")`, with `.channel_capacity(n)` and `.overflow_limit(n)` for the new fields
  - Before: `match err { ConnError::Io(e) => ..., ConnError::Protocol(m) => ..., ConnError::ReceiptTimeout(id) => ..., ConnError::ServerRejected(e) => ..., ConnError::FrameRejected(e) => ... }`
  - After: the same arms, plus `other => ...` (or `_ => ...`). The same goes for `ReceivedFrame` and `AckMode`
- The dependency floors in `Cargo.toml` are raised to the lowest versions the crate is actually built and tested against, which nothing checked before: `tokio` 1 → 1.38 (the test suite uses `mpsc::Receiver::max_capacity` and `is_closed`), `thiserror` 1 → 1.0.2 (`#[from]`), `tracing` 0.1 → 0.1.6 (the field-then-message macro form), and `chrono` 0.4 → 0.4.10 (the `std` feature). `bytes` 1, `tokio-util` 0.7, `futures` 0.3, `clap` 4, `ratatui` 0.30, `crossterm` 0.28 and `rand` 0.8 already held. `just minimal-versions` and a non-blocking CI job keep them true; both minimise direct dependencies only (#123)

### Added

- `Subscription::ended()` says why a subscription's stream ended, as a `SubscriptionEnd`: `Abandoned { message }` after repeated broker ERROR frames (with the broker's message), `Overflowed { limit }` at the overflow limit, `Unsubscribed`, or `ConnectionClosed`. It is `None` while the subscription is live and is set before `next()` yields `None`, so a consumer that leaves its `while let Some(..)` loop can always tell what happened. Until now all four looked the same, and the only signal for abandonment was the `x-abandoned` ERROR on `next_frame()`, which still exists. A reconnect is not an end; the subscription is re-established and `ended()` stays `None`. The enum is `#[non_exhaustive]` (#89)
- `Subscription::ack_frame(&frame)` and `nack_frame(&frame)`, with `Connection::ack_frame(sub_id, &frame)` and `nack_frame`, acknowledge a received MESSAGE by the frame itself, choosing its `ack` header (STOMP 1.2) or, when the broker sent none, its `message-id` (1.0/1.1). This is the form the examples and docs now teach, because the caller cannot pick the wrong header. A frame with neither header returns the new `ConnError::MissingAckId` (#119)
- `SubscriptionOptions::channel_capacity` sets the size of a subscription's channel, which was fixed at 16. `None`, the default, means `SubscriptionOptions::DEFAULT_CHANNEL_CAPACITY` (still 16), which `subscribe` and `subscribe_with_headers` also use; zero is treated as one. `SubscriptionOptions::headers` and `SubscriptionOptions::channel_capacity` are builder methods for the two fields, alongside `new()` and `header(key, value)` (#115, #125)
- `SubscriptionOptions::overflow_limit`, with a builder method of the same name, bounds how many messages may be parked behind a full subscription channel. `None`, the default, means `SubscriptionOptions::DEFAULT_OVERFLOW_LIMIT` (1024), which `subscribe` and `subscribe_with_headers` also use; zero allows no parking. See Fixed for what happens at the limit (#115)

### Fixed

- `Connection::close` during a reconnect backoff was not seen until the backoff, up to thirty seconds, had run out; the four backoff sleeps inside the background task now race the shutdown signal, so the task, and every subscription's stream, ends at once.
- `Connection::close` (or the background task ending) left every `Subscription` stream open: the registry, and with it each subscription's sender, was never dropped, so `sub.next()` waited forever on a connection that no longer existed. The background task now ends every remaining subscription on its way out, and `sub.ended()` reports `ConnectionClosed` (#89)
- **An ACK built the way the examples showed was silently ignored by ActiveMQ Classic, and every message was processed at least twice.** STOMP 1.2 requires an ACK's `id` to be the MESSAGE's `ack` header, but the crate acknowledged by `message-id` and never read `ack`. On RabbitMQ and Artemis the two headers carry the same value, so it worked by luck; on Classic they differ (`message-id: ID:…-3:3:-1:1:1`, `ack: ID:…-4:1`), the ACK is dropped without an ERROR frame, and the message comes back on the next connection with `redelivered:true`. The library now records each delivered MESSAGE's `ack` header and sends that in the ACK or NACK. `ack(id)` and `nack(id)` accept either header's value and translate it, so callers passing `message-id` are fixed without a change, and callers already passing the `ack` header value (the workaround) keep working and now also get their local pending entry cleared instead of leaking it until a reconnect (#119)
  - RabbitMQ 3.11: `ack` == `message-id`; unaffected either way
  - Artemis 2.44: `ack` == `message-id`; unaffected either way
  - ActiveMQ Classic: `ack` != `message-id`; an ACK by `message-id` was ignored and the message redelivered
- A full subscription channel silently dropped the MESSAGE. In the `client` and `client-individual` ack modes it then sat unacked at the broker, never to be seen again on that connection and still counted against the consumer's credit, while the crate's own pending map claimed the application had it; in `auto` mode it was simply gone. The background task now parks such a message in a per-subscription overflow queue and moves it into the channel as the consumer frees room. Order is preserved — while anything is parked, new messages queue behind it — and the task never waits on a consumer, so one slow subscription cannot hold up heartbeats, receipts, or other subscriptions. The first time a subscription starts parking, and each time its parked depth doubles, is logged with `tracing::warn!`. The queue is bounded by `SubscriptionOptions::overflow_limit` (default 1024 parked messages, in every ack mode). A message that would exceed it fails the subscription instead of growing the queue or being dropped quietly: the library logs a `tracing::error!`, sends UNSUBSCRIBE, forgets the subscription so it is not resubscribed, discards the parked messages, ends the `Subscription` stream after what was already in its channel, and puts a synthetic ERROR with `x-overflow: true` and the `destination` and `subscription` headers on `next_frame()`. In the client ack modes the broker redelivers the unacknowledged messages to the next subscriber; in `auto` mode they are lost. Dropping or unsubscribing the `Subscription` discards whatever is parked for it. On reconnect, parked messages are discarded for `client` and `client-individual` subscriptions, because the broker redelivers what was never acknowledged, and kept for `auto` subscriptions, because it does not (#115)
- `Connection::unsubscribe`, `Subscription::unsubscribe`, and dropping a `Subscription` removed the subscription but left its unacknowledged messages in the connection's pending map, under an id nothing could ack any more. The map was only emptied on reconnect, so a long-lived connection that subscribed and unsubscribed over its lifetime held a clone of every such frame for good. The pending queue now goes with the subscription; the broker redelivers those messages to the next subscriber (#117)
- `Connection::ack` and `nack` locked the pending map and then the subscription registry, while the background task, recording a MESSAGE that carried no `subscription` header, locked them in the opposite order. With an `ack` in flight as such a MESSAGE arrived, each could end up holding the lock the other wanted, and the background task stopped for good with the symptoms of #114. STOMP 1.2 brokers always send the header, so this needed a 1.0/1.1 session or a broker or proxy that omits it. No code path holds both locks any more (#124)

## [0.5.0] - 2026-07-16

### Security

- The frame decoder rejected nothing on frame size, so a malicious or buggy broker could crash or exhaust any connected client. Two related fixes, both bounded by a new frame-size limit (`ConnectOptions::max_frame_size`, default 16 MiB):
  - A `content-length` near `usize::MAX` overflowed the decoder's length arithmetic (`pos + content_len + 1`) — a debug-build panic, and in release a wrap past the bounds check followed by an out-of-range slice panic. Because the decoder runs on the connection's background task, a single crafted frame took the connection down. Oversized lengths are now rejected as a protocol error, and the remaining arithmetic is checked.
  - A large-but-not-overflowing `content-length`, or a frame that never sent its terminating NUL, made the codec buffer without limit while waiting for bytes that never came. The codec now errors once a single frame exceeds the bound.
  - All published 0.4.x releases are affected. There is no configuration to disable the guard; raise `max_frame_size` if you legitimately exchange messages larger than 16 MiB.

### Added

- `ConnectOptions::max_frame_size` bounds the largest inbound frame, defaulting to `parser::DEFAULT_MAX_FRAME_SIZE` (16 MiB). See the Security note above.

- `stomp --send <DESTINATION> <BODY>` sends one message and exits, without starting the interactive client ([#93])
  - The CLI previously scripted only by closing stdin and driving the REPL through a pipe, which could not report whether the broker accepted the message.
  - The message carries a receipt request and the tool waits for the answer, so the exit code is meaningful: 0 confirmed, 4 rejected (`FRAME_REJECTED`, which no CLI path could previously reach because nothing requested a receipt), 3 unanswered, 1 unreachable.
  - `--timeout <SECONDS>` (default 5) bounds the whole operation. It also bounds the connection, which matters more than it appears: `Connection::connect` retries an unreachable broker indefinitely (see [#68]), so without this a `--send` at a dead broker would never return — as `stomp -a <dead> < /dev/null` still does not today.
  - `--send` conflicts with `--tui`, `--subscribe`, and `--summary`, which belong to the interactive client.

- `Connection::close` performs the STOMP 1.2 shutdown sequence ([#81])
  - It now sends a DISCONNECT frame carrying a `receipt` header, waits for the broker's RECEIPT, and only then stops the background task and closes the socket. Previously the broker saw a bare TCP FIN and could not distinguish a graceful exit from a crashed client, so anything it does on protocol-level disconnect — transactional rollback, durable subscription cleanup, audit logging — may not have run.
  - A confirmed close also proves that everything previously sent on the connection reached the broker. Frames are written in the order submitted and the broker answers the DISCONNECT only after processing what came before, so awaiting the receipt drains the outbound queue. This closes a gap where a frame submitted immediately before `close` could be abandoned at the shutdown signal — reachable from the CLI by issuing `send` and then `quit`.
- `ConnectOptions::disconnect_timeout` bounds that wait, defaulting to `Connection::DEFAULT_DISCONNECT_TIMEOUT` (5 seconds) ([#81])

- `ConnectOptions::connect_timeout` bounds the initial connect and handshake ([#68])
  - `Connection::connect` retries an unreachable broker indefinitely with exponential backoff — the right default for a long-lived service that should wait for its broker to come up, but the wrong one for a CLI tool or one-shot script pointed at a misconfigured address, which hangs forever with no way to bail out short of wrapping the call in `tokio::time::timeout`.
  - When set, the whole operation is bounded; on expiry `connect_with_options` returns the last error it encountered — a `ConnError::Io`, or a `ConnError::Protocol` from a broker that closed the socket mid-handshake — or a synthesized `ErrorKind::TimedOut` if no attempt had produced one yet. A `ServerRejected` still fails immediately, before the bound, because retrying bad credentials is pointless.
  - Defaults to `None`, preserving the retry-forever behaviour for existing callers.

### Changed

Every breaking change in this release is listed here, with its migration.

- **Breaking**: `Connection::send_frame_with_receipt` returns `ReceiptHandle` instead of `String`. Await the confirmation with `handle.wait(timeout)` and read the generated id with `handle.receipt_id()`. ([#82])
- **Breaking**: `Connection::wait_for_receipt` is removed, superseded by `ReceiptHandle::wait` ([#82])
  - Before: `let id = conn.send_frame_with_receipt(f).await?; conn.wait_for_receipt(&id, t).await?;`
  - After: `let h = conn.send_frame_with_receipt(f).await?; h.wait(t).await?;`
  - Sending several frames before awaiting any still works — each handle is independent
- **Breaking**: `Connection::close` returns `Result<(), ConnError>` instead of `()` ([#81])
  - The connection is torn down either way; the result reports only whether the shutdown was clean. `Err(ConnError::ReceiptTimeout)` means the broker never confirmed within the disconnect timeout — it does not mean the connection is still open.
  - Migration: `conn.close().await?;` to surface an unclean shutdown, or `let _ = conn.close().await;` to keep the previous fire-and-forget behaviour.
- **Breaking**: `SubscriptionOptions::durable_queue` is removed ([#91])
  - Despite the name it did not request durability. Its only effect was to override the `destination` argument, so a user who set it expecting an ActiveMQ durable subscription silently got a plain one against a different destination — and because STOMP cannot reject a "wrong" subscription header, the broker accepted it without complaint and messages quietly failed to persist across a disconnect.
  - Durability is requested through `SubscriptionOptions::headers`, which is what the struct-level docs already described. Pass the broker's own header (ActiveMQ's `activemq.subscriptionName`, for example). Where the durable queue is declared administratively, as on RabbitMQ, name it as the `destination` and no options are needed.
  - Migration: move the value into the `destination` argument. `subscribe_with_options("/exchange/x", ack, opts)` with `durable_queue: Some("/queue/y")` was only ever subscribing to `/queue/y`, so it becomes `subscribe_with_options("/queue/y", ack, opts)`.
- **Breaking**: `ConnectOptions::with_heartbeat_notify` is renamed to `heartbeat_notify`
  - It was the only `with_`-prefixed builder on the type, and the only one in the public API; `accept_version`, `client_id`, `host`, `header`, and `disconnect_timeout` are all unprefixed, as is the convention for Rust builders. Renamed now because 0.5.0 is already a breaking release.
  - Migration: drop the `with_` prefix at the call site.
- `send_frame_confirmed` is now a thin wrapper over `send_frame_with_receipt` + `ReceiptHandle::wait`, rather than duplicating the registration and timeout logic ([#82])
- Dropping a `Subscription` now sends a best-effort UNSUBSCRIBE and prunes the subscription locally, instead of silently leaving it registered and streaming — and being replayed on reconnect ([#83]). `Subscription::unsubscribe` remains the explicit form that reports whether the frame was queued; `Subscription::into_receiver` hands the stream to the caller and suppresses the drop-time UNSUBSCRIBE. This aligns behaviour with what the subscriptions guide already described.

### Fixed

- The interactive CLI and TUI hung forever against an unreachable broker ([#101]). They now apply the `--timeout` bound to the connection (via `ConnectOptions::connect_timeout`, added in [#68]), so `stomp -a <dead>` and `stomp --tui -a <dead>` exit with `NETWORK_ERROR` instead of retrying indefinitely. `--timeout` (default 5s) is no longer restricted to `--send`; raise it if you expect to wait for a broker that is still coming up.
- The TUI and the session summary/report panicked on multibyte message bodies, headers, or broker errors. Display truncation and line-wrapping sliced strings by byte offset, so a cut landing inside a UTF-8 character (accents, emoji, CJK — ordinary payloads for a messaging client) aborted the render or the report; in the TUI that also left the terminal in raw mode. Truncation and wrapping now operate on character boundaries, and the TUI installs a panic hook that restores the terminal on any unexpected panic.

- MESSAGE dispatch pruned dead subscriptions inconsistently across its two delivery paths ([#83])
  - The subscription-id path always kept an entry even after its receiver was dropped, so a discarded subscription leaked and kept being replayed on reconnect. The destination path did the opposite and removed an entry on *any* send failure, including a merely full channel — so a slow-but-alive consumer could have its subscription silently dropped.
  - Both paths now share one rule: a full channel (slow consumer) is kept and the message is dropped; only a closed channel (the receiving `Subscription` was dropped) is pruned. Emptied destination entries are removed too. This is also the backstop that reaps a dropped subscription whose best-effort `Drop` could not take the registry lock.

- `Connection::close` did not terminate the background task; it reconnected indefinitely ([#96])
  - Every closed connection left a task re-establishing a broker session every 30s for the life of the process, so a long-running service accumulated them. From the broker's side this looked like sessions and reconnects with no client that owned them.
  - Two independent causes. The task subscribed to the shutdown broadcast from inside its own loop, so a `close` issued before the task was first polled reached a channel with no subscribers and was discarded outright, and a shutdown arriving during the reconnect backoff was dropped by the next iteration's re-subscribe. Separately, the inner select consumed the shutdown message while the reconnect check re-read the same drained receiver and concluded it should reconnect — reachable whenever a `Connection` clone kept the outbound channel open, as the CLI does.
  - The task now subscribes once, before it is spawned, and keeps that receiver for its lifetime; the reconnect check consults a flag set where the signal is consumed rather than re-reading it

- Fast RECEIPT could be lost between `send_frame_with_receipt` and `wait_for_receipt` ([#82])
  - `send_frame_with_receipt` registered a sender whose receiver it dropped immediately. A RECEIPT arriving before `wait_for_receipt` ran was delivered to that orphaned receiver and its registration removed, so the subsequent wait blocked for its full timeout and returned `ConnError::ReceiptTimeout` for a frame the broker had accepted. Most likely against a localhost or LAN broker.
  - The confirmation receiver is now owned by the caller from the moment the frame is queued, so the response cannot arrive before there is somewhere to put it
- `send_frame_with_receipt` no longer leaves a stale registration behind when the send itself fails
- A caller-supplied `receipt` header silently broke `send_frame_with_receipt` and `send_frame_confirmed`
  - `Frame::header` appends rather than overwrites, so a hand-set id put two `receipt` headers on the wire. Brokers honour the first, while the client tracked the generated id, so the confirmation never matched and the wait always timed out.
  - Caller-supplied `receipt` headers are now replaced by the generated one, matched case-insensitively to agree with header lookup

### Documentation

- `docs/durable_subscriptions.md` no longer presents `durable_queue` as the RabbitMQ durability mechanism ([#91]). Durability there is a property of the administratively declared queue, so the guide now simply subscribes to it by name. `docs/subscriptions.md` gains a note that STOMP has no durable-subscription concept of its own and that durability is whatever the broker defines it to be.
- `examples/subscribe.rs` passed `/exchange/topic` as the destination while setting `durable_queue` to `/queue/example-durable`, so it silently subscribed to the latter and demonstrated the confusion the field caused ([#91]). It now names the queue it means.
- README's receipt examples no longer set a `receipt` header by hand. Both `send_frame_with_receipt` and `send_frame_confirmed` add a generated one, and because `Frame::header` appends rather than overwrites, a hand-set id produced a frame with two `receipt` headers; brokers honour the first, so the confirmation never matched and the wait always timed out.

## [0.4.2] - 2026-06-24

### Added

- Project banner in the README

### Changed

- Repository moved to the `iridiumdesign` GitHub organization; `repository` and
  `homepage` metadata and the URL printed by the CLI now point to
  `github.com/iridiumdesign/iridium-stomp`

## [0.4.1] - 2026-05-13

### Fixed

- Resubscribe loop ran on the initial connection, causing duplicate subscriptions ([#72])
  - User-issued `SUBSCRIBE` raced the background loop's resubscribe pass on the first iteration, producing duplicate deliveries on ActiveMQ Classic and `There already is a subscription for: <id>` errors on Artemis
  - Resubscribe is now correctly limited to reconnect iterations
- Silent failures during resubscription after reconnect ([#48])
  - `sink.send()` errors during the resubscribe pass were swallowed; they are now surfaced via `tracing::warn!` with destination, subscription id, and error context

### Changed

- Restored 100% rustdoc coverage on the public API ([#73])
- Applied `clippy::unnecessary_sort_by` fix in CLI state module (lint added in clippy 1.95) ([#73])

### Dependencies

- `rand` 0.8.5 → 0.8.6 ([#70])

## [0.4.0] - 2026-04-03

### Added

- Initial connection retry with exponential backoff ([#67])
  - `Connection::connect` now retries automatically when the broker is unreachable or crashes mid-handshake (1s → 2s → 4s → 8s → 16s, capped at 30s)
  - Services can start before the broker is available
  - Authentication failures (`ConnError::ServerRejected`) still fail immediately so bad configuration surfaces fast
- `Connection::send()` convenience method for sending a text message in one call
- Tracing observability — connect and reconnect lifecycle events instrumented with the `tracing` crate (warn on failures, info on success)

### Changed

- **Breaking**: `Connection::connect` no longer returns `ConnError::Io` on initial connection failure — it retries instead. Only `ConnError::ServerRejected` returns immediately.
- Examples split into focused use cases: `send`, `send_advanced`, `listen` (replaces `quickstart`)
- Docker Swarm config replaced with Docker Compose for broader accessibility
- Documentation overhaul across subscriber guide, heartbeats, durable subscriptions, README, and all examples ([#64], [#65])

## [0.3.2] - 2026-03-17

### Added

- New `multi_subscribe` example demonstrating multiple destinations, per-message ACK, and error monitoring ([#63])
- Subscriber guide at `docs/subscriber-guide.md`
- `tokio::signal` support in the CLI

### Changed

- Reconnect backoff is now stability-aware: stable connections reset to 1s instead of continuing to back off ([#60])
- CLI error handling improvements ([#63])

### Dependencies

- `bytes` 1.10.1 → 1.11.1 ([#61])
- `time` 0.3.46 → 0.3.47 ([#62])

## [0.3.1] - 2026-01-24

### Fixed

- Update `ratatui` to 0.30 to fix transitive `lru` vulnerability (RUSTSEC-2026-0002)

## [0.3.0] - 2026-01-24

### Added

- Full TUI mode for CLI with `--tui` flag ([#54])
  - Activity panel with live subscription counts and color coding
  - Message panel with scrollable history and timestamps
  - Animated heartbeat indicator (✦ pulse when active, ◇ idle, ! late)
  - Command history navigation with up/down arrows
  - Header toggle with Ctrl+H
  - Session reports with `report <file>` and `summary <file>` commands
  - Destination validation with warnings for non-standard patterns
  - Color-coded messages: errors (red), warnings (yellow), info (cyan), sent (blue)
- `ConnectOptions::with_heartbeat_notify()` for subscribing to heartbeat events
- `--summary` CLI flag to print session summary on exit

### Changed

- CLI refactored into modular structure (args, commands, state, tui, plain modules)

## [0.2.1] - 2026-01-22

### Fixed

- Connection errors (invalid credentials, server rejections) are now reported immediately
  - Previously, ERROR frames during CONNECT were silently ignored
  - `connect()` now returns `ConnError::ServerRejected` on authentication failure
  - Initial STOMP handshake completes before `connect()` returns

### Added

- `ConnError::ServerRejected(ServerError)` variant for connection-time errors

### Changed

- CLI now reports connection errors with clear messages and distinct exit codes
  - Exit 1: Network errors (connection refused, timeout)
  - Exit 2: Authentication errors (invalid credentials)
  - Exit 3: Protocol errors

## [0.2.0] - 2026-01-16

### Fixed

- Implement header escaping per STOMP 1.2 spec ([#32], [#37])
  - Headers containing `\`, `\n`, `\r`, or `:` are now properly escaped/unescaped
  - Invalid escape sequences now return parse errors

### Added

- RECEIPT frame support for delivery confirmation ([#33])
  - `Frame::receipt()` builder method for requesting receipts
  - `Connection::send_frame_with_receipt()` to send with tracking
  - `Connection::wait_for_receipt()` to await confirmation with timeout
  - `Connection::send_frame_confirmed()` convenience method
  - `ConnError::ReceiptTimeout` error variant for timeout handling
- Custom CONNECT headers and version negotiation support ([#34])
  - `ConnectOptions` struct with builder methods for customizing connection
  - `Connection::connect_with_options()` for advanced connection setup
  - Support for `client-id` header (required for ActiveMQ durable subscriptions)
  - Configurable `host` header for virtual hosts
  - Configurable `accept-version` for STOMP version negotiation
  - Custom headers support for broker-specific requirements
- ERROR frames surfaced as first-class type ([#35])
  - `ReceivedFrame` enum distinguishes normal frames from errors
  - `ServerError` struct with `message`, `body`, `receipt_id`, and original frame
  - `Connection::next_frame()` now returns `Option<ReceivedFrame>` (**breaking change**)
  - Pattern matching enables type-safe error handling
- Heartbeat configuration constants and builder ([#36])
  - `Connection::NO_HEARTBEAT` constant for disabling heartbeats
  - `Connection::DEFAULT_HEARTBEAT` constant for 10-second intervals
  - `Heartbeat` struct for type-safe heartbeat configuration
  - `Heartbeat::new()`, `Heartbeat::disabled()`, `Heartbeat::from_duration()` constructors
  - `Display` implementation for STOMP protocol format
- `Frame::get_header()` helper method for retrieving header values

### Changed

- **Breaking**: `Connection::next_frame()` now returns `Option<ReceivedFrame>` instead of `Option<Frame>`. Use pattern matching to handle both normal frames and server errors.

## [0.1.0] - 2025-01-14

### Added

- Initial release
- Async STOMP 1.2 client with Tokio runtime
- Automatic heartbeat negotiation and management
- Transparent reconnection with exponential backoff
- Subscription management with automatic resubscription on reconnect
- ACK modes: Auto, Client (cumulative), ClientIndividual
- Transaction support (BEGIN/COMMIT/ABORT)
- Binary body handling with content-length
- Feature-gated CLI (`--features cli`)
- Comprehensive test suite (150+ tests)

[Unreleased]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.7.1...HEAD
[0.7.1]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.4.2...v0.5.0
[0.4.2]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.4.1...v0.4.2
[0.4.1]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.3.2...v0.4.0
[0.3.2]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/iridiumdesign/iridium-stomp/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/iridiumdesign/iridium-stomp/releases/tag/v0.1.0
[#32]: https://github.com/iridiumdesign/iridium-stomp/issues/32
[#33]: https://github.com/iridiumdesign/iridium-stomp/issues/33
[#34]: https://github.com/iridiumdesign/iridium-stomp/issues/34
[#35]: https://github.com/iridiumdesign/iridium-stomp/issues/35
[#36]: https://github.com/iridiumdesign/iridium-stomp/issues/36
[#37]: https://github.com/iridiumdesign/iridium-stomp/pull/37
[#48]: https://github.com/iridiumdesign/iridium-stomp/issues/48
[#54]: https://github.com/iridiumdesign/iridium-stomp/pull/54
[#60]: https://github.com/iridiumdesign/iridium-stomp/pull/60
[#61]: https://github.com/iridiumdesign/iridium-stomp/pull/61
[#62]: https://github.com/iridiumdesign/iridium-stomp/pull/62
[#63]: https://github.com/iridiumdesign/iridium-stomp/pull/63
[#64]: https://github.com/iridiumdesign/iridium-stomp/pull/64
[#65]: https://github.com/iridiumdesign/iridium-stomp/pull/65
[#67]: https://github.com/iridiumdesign/iridium-stomp/pull/67
[#70]: https://github.com/iridiumdesign/iridium-stomp/pull/70
[#72]: https://github.com/iridiumdesign/iridium-stomp/pull/72
[#73]: https://github.com/iridiumdesign/iridium-stomp/pull/73
[#81]: https://github.com/iridiumdesign/iridium-stomp/issues/81
[#68]: https://github.com/iridiumdesign/iridium-stomp/issues/68
[#82]: https://github.com/iridiumdesign/iridium-stomp/issues/82
[#83]: https://github.com/iridiumdesign/iridium-stomp/issues/83
[#91]: https://github.com/iridiumdesign/iridium-stomp/issues/91
[#93]: https://github.com/iridiumdesign/iridium-stomp/issues/93
[#96]: https://github.com/iridiumdesign/iridium-stomp/issues/96
[#101]: https://github.com/iridiumdesign/iridium-stomp/issues/101
