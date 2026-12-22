# Connecting through an HTTP proxy

Where the only way out of a network is an HTTP proxy, give `ConnectOptions` its
address. This needs iridium-stomp 0.7.1 or later, and no feature:

```rust,ignore
let proxy = ProxyOptions::new("http://proxy.example.com:3128")
    .credentials("alice", password);    // only if the proxy wants them

let conn = Connection::connect_url(
    "wss://broker.example.com/ws",
    login,
    passcode,
    Connection::DEFAULT_HEARTBEAT,
    ConnectOptions::new().proxy(proxy),
).await?;
```

The proxy is asked for a tunnel to the broker with the HTTP `CONNECT` method,
and the connection then runs through it unchanged. That works for all four
kinds of URL, and for a plain `host:port`. Reconnects go through the proxy too.

## Which URL to use

Most proxies allow tunnels only to port 443, so a broker behind one is usually
reached with `wss://`. If yours allows the broker's own port, `stomps://` has
less in the way.

With `stomps://` or `wss://` the tunnel is encrypted from here to the broker.
The proxy sees the broker's host and port and nothing else. A proxy that
decrypts traffic to inspect it presents a certificate of its own; name its
authority in `TlsOptions::ca_file`, or the connection fails with
`ConnError::Tls`.

The proxy looks up the broker's host name. It does not have to resolve on this
side.

## What is not supported

- Authentication other than Basic, such as NTLM or Kerberos. A local proxy that
  adds it can stand in between.
- A proxy that is itself reached over TLS (`https://`), and SOCKS proxies. The
  proxy credentials therefore cross the network to the proxy unencrypted.
- The `HTTPS_PROXY` and `NO_PROXY` environment variables. They are not read.

## Errors

If the proxy answers with a redirect or a 4xx status, the first connection
fails at once with `ConnError::Proxy`, because asking again would not help. Two
are common: 407, for missing or wrong proxy credentials, and 403, when the
proxy forbids the broker's host or port.

408, 425, 429 and 5xx are retried with backoff, like an unreachable broker. So
is a proxy that cannot be reached. A proxy answers 502 or 503 when it cannot
reach the broker, or cannot look up its name.

## Idle connections

A proxy may close a tunnel that has been quiet for a while. Keep heartbeats on,
at an interval shorter than the proxy's idle timeout.
