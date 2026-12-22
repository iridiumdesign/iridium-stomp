# STOMP over WebSocket

Some networks let traffic out only as HTTP, and some brokers are reachable
only through an HTTP gateway. For those, enable the `ws` feature and connect
with a `ws://` URL, or `wss://` for WebSocket over TLS, which also needs `tls`:

```toml
iridium-stomp = { version = "0.7", features = ["tls", "ws"] }
```

```rust,ignore
let conn = Connection::connect_url(
    "wss://broker.example.com/ws",
    login,
    passcode,
    Connection::DEFAULT_HEARTBEAT,
    ConnectOptions::new(),
).await?;
```

Everything above the transport is the same: subscriptions, acks, receipts,
transactions, heartbeats, and reconnection, which uses the same URL. If you can
reach the broker's STOMP port directly, prefer `stomp://` or `stomps://`; there
is less in the way.

There is no support yet for going through an HTTP forward proxy.

## The URL

| Broker | Usual URL |
|--------|-----------|
| RabbitMQ (`rabbitmq_web_stomp` plugin) | `ws://host:15674/ws` |
| ActiveMQ Artemis | `ws://host:61613/`, the STOMP port itself |
| ActiveMQ Classic (`ws` connector) | `ws://host:61614/` |

Without a port, `ws://` means 80 and `wss://` 443. A gateway in front of the
broker will have a path of its own.

## Headers

A gateway may want a token, a cookie or an `Origin` on the HTTP request that
opens the WebSocket. Those go in `WsOptions`:

```rust,ignore
let ws = WsOptions::new().header("Authorization", format!("Bearer {token}"));
let options = ConnectOptions::new().ws(ws);
```

Reconnects send the same headers, so the token has to outlive the connection.

## Errors

If the server answers the upgrade with a redirect or a 4xx status, or does not
offer a STOMP subprotocol, the first connection fails at once with
`ConnError::WebSocket`: the path or the token is wrong, and asking again would
not help. 408, 425, 429 and 5xx are retried like an unreachable broker.

## Message sizes

One STOMP frame is sent as one WebSocket message. If it is over 64 KiB it is
sent in fragments, because Artemis refuses a larger WebSocket frame.
`WsOptions::max_frame_payload` changes the size. Inbound messages are bounded by
`ConnectOptions::max_frame_size`, though never to less than 1 MiB.

## Known quirks

*Tested against RabbitMQ 3.11, and the Artemis and ActiveMQ Classic images
current in December 2026.*

**RabbitMQ sends binary bodies as text.** A WebSocket text message must be
UTF-8, and one that is not has to end the connection. The broker then delivers
the same message again, so a single binary body in a queue keeps its consumer
reconnecting. The client logs a warning that says so. If anything publishes
bodies that are not UTF-8, set this in `rabbitmq.conf`:

```ini
web_stomp.ws_frame = binary
```

**ActiveMQ Classic ignores binary messages.** A frame that is not valid UTF-8
has to be sent as one, so a `SEND` with a binary body disappears: no error, and
no receipt. Only a send that waits for its receipt will notice. Encode the body
as text, Base64 for instance, or use plain STOMP.

**ActiveMQ Classic closes the connection on a message over 64 KiB**, whether or
not it is fragmented. Raise the limit on the connector:

```xml
<transportConnector name="ws"
  uri="ws://0.0.0.0:61614?websocket.maxTextMessageSize=1048576"/>
```
