//! The byte stream underneath a connection: where the broker is, and how to
//! open a stream to it. Everything above this deals in `BoxedStream` and
//! does not know which transport it is on.

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;

use crate::connection::ConnError;

/// What the codec needs from a transport.
pub(crate) trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}

pub(crate) type BoxedStream = Box<dyn Stream>;

/// The parts of a broker URL.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BrokerUrl {
    /// `stomps://` or `wss://`.
    pub(crate) tls: bool,
    /// For `ws://` and `wss://`, the path and any query, from the slash on.
    pub(crate) ws_path: Option<String>,
    /// Host name or IP address. An IPv6 address is without its brackets.
    pub(crate) host: String,
    pub(crate) port: u16,
}

impl BrokerUrl {
    /// Parse `stomp://host[:port]`, `stomps://host[:port]`,
    /// `ws://host[:port][/path]` or `wss://host[:port][/path]`.
    ///
    /// Errors never quote the URL: one with credentials in it is refused, and
    /// the refusal must not be what puts them in a log.
    pub(crate) fn parse(url: &str) -> Result<Self, ConnError> {
        let invalid = |why: &str| ConnError::InvalidUrl(why.to_string());

        let (scheme, rest) = url
            .split_once("://")
            .ok_or_else(|| invalid("expected scheme://host:port, such as stomp://host:61613"))?;
        let (tls, ws, default_port) = match scheme.to_ascii_lowercase().as_str() {
            "stomp" => (false, false, 61613),
            "stomps" => (true, false, 61614),
            "ws" => (false, true, 80),
            "wss" => (true, true, 443),
            _ => return Err(invalid("the scheme must be stomp, stomps, ws or wss")),
        };

        let end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, path) = rest.split_at(end);
        if authority.contains('@') {
            return Err(invalid(
                "credentials do not go in the URL; pass them as login and passcode",
            ));
        }
        if path.contains('#') {
            return Err(invalid("a fragment is not supported"));
        }
        let ws_path = if ws {
            let slash = if path.starts_with('/') { "" } else { "/" };
            Some(format!("{slash}{path}"))
        } else if matches!(path, "" | "/") {
            None
        } else {
            return Err(invalid("only ws:// and wss:// URLs have a path or query"));
        };

        let (host, port) = split_host_port(authority).map_err(invalid)?;

        Ok(BrokerUrl {
            tls,
            ws_path,
            host: host.to_string(),
            port: port.unwrap_or(default_port),
        })
    }

    /// The `host:port` form that `TcpStream::connect` takes.
    pub(crate) fn addr(&self) -> String {
        join_host_port(&self.host, self.port)
    }
}

/// Split `host[:port]`, taking an IPv6 address out of its brackets.
pub(crate) fn split_host_port(authority: &str) -> Result<(&str, Option<u16>), &'static str> {
    let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
        let (host, after) = v6.split_once(']').ok_or("unclosed [ in the host")?;
        if host.parse::<std::net::Ipv6Addr>().is_err() {
            return Err("the host in brackets is not an IPv6 address");
        }
        match after.strip_prefix(':') {
            Some(port) => (host, Some(port)),
            None if after.is_empty() => (host, None),
            None => return Err("unexpected text after the host"),
        }
    } else {
        match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        }
    };
    if host.is_empty() {
        return Err("the host is missing");
    }
    // No lookup of these can succeed, and a failed lookup is retried.
    if host.contains(|c: char| c.is_whitespace() || c.is_control() || matches!(c, '[' | ']')) {
        return Err("the host contains a character it cannot have");
    }

    let port = match port {
        // Digits only: `u16::from_str` would also take a leading `+`.
        Some(p) if p.bytes().all(|b| b.is_ascii_digit()) => Some(
            p.parse()
                .ok()
                .filter(|&p| p != 0)
                .ok_or("the port must be between 1 and 65535")?,
        ),
        Some(_) => return Err("the port is not a number (an IPv6 address needs [brackets])"),
        None => None,
    };
    Ok((host, port))
}

/// The opposite of `split_host_port`.
pub(crate) fn join_host_port(host: &str, port: u16) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// How to reach the broker. Kept for the life of the connection, so every
/// reconnect uses the transport the first connection did.
pub(crate) struct Target {
    /// `host:port`.
    pub(crate) addr: String,
    pub(crate) proxy: Option<crate::proxy::ProxyClient>,
    #[cfg(feature = "tls")]
    pub(crate) tls: Option<crate::tls::TlsClient>,
    #[cfg(feature = "ws")]
    pub(crate) ws: Option<crate::ws::WsClient>,
}

impl Target {
    /// Open a stream to the broker, ready for the CONNECT frame.
    pub(crate) async fn open(&self) -> Result<BoxedStream, ConnError> {
        // Each layer is opened over the one before it.
        let stream: BoxedStream = Box::new(match &self.proxy {
            Some(proxy) => proxy.open().await?,
            None => TcpStream::connect(&self.addr).await?,
        });
        #[cfg(feature = "tls")]
        let stream = match &self.tls {
            Some(tls) => Box::new(tls.handshake(stream).await?),
            None => stream,
        };
        #[cfg(feature = "ws")]
        let stream = match &self.ws {
            Some(ws) => Box::new(ws.handshake(stream).await?),
            None => stream,
        };
        Ok(stream)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(url: &str) -> (bool, String) {
        let url = BrokerUrl::parse(url).unwrap();
        (url.tls, url.addr())
    }

    #[test]
    fn scheme_picks_the_transport_and_the_default_port() {
        assert_eq!(parsed("stomp://broker"), (false, "broker:61613".into()));
        assert_eq!(parsed("stomps://broker"), (true, "broker:61614".into()));
        assert_eq!(parsed("STOMPS://broker:1/"), (true, "broker:1".into()));
    }

    #[test]
    fn websocket_urls_have_a_path() {
        for (url, tls, addr, path) in [
            ("ws://broker", false, "broker:80", "/"),
            ("wss://broker/", true, "broker:443", "/"),
            ("ws://broker:15674/ws", false, "broker:15674", "/ws"),
            ("wss://[::1]/a/b?c=d@e", true, "[::1]:443", "/a/b?c=d@e"),
            ("ws://broker?c=d", false, "broker:80", "/?c=d"),
        ] {
            assert_eq!(parsed(url), (tls, addr.to_string()), "{url}");
            let ws_path = BrokerUrl::parse(url).unwrap().ws_path;
            assert_eq!(ws_path.as_deref(), Some(path), "{url}");
        }
        assert_eq!(BrokerUrl::parse("stomp://broker/").unwrap().ws_path, None);
    }

    #[test]
    fn ipv6_addresses_are_bracketed() {
        assert_eq!(parsed("stomp://[::1]"), (false, "[::1]:61613".into()));
        assert_eq!(parsed("stomps://[::1]:9"), (true, "[::1]:9".into()));
        assert_eq!(BrokerUrl::parse("stomps://[::1]:9").unwrap().host, "::1");
    }

    #[test]
    fn malformed_urls_are_refused() {
        for url in [
            "broker:61613",
            "http://broker",
            "stomp://",
            "stomp://:61613",
            "stomp://broker:",
            "stomp://broker:0",
            "stomp://broker:65536",
            "stomp://broker:+1",
            "stomp://broker:port",
            "stomp://::1",
            "stomp://[::1",
            "stomp://[::1]61613",
            "stomp://[broker]:61613",
            "stomp://bro ker",
            "stomp://broker]",
            "stomp://bro[ker:61613",
            "stomp://bro\0ker",
            "stomp://broker/path",
            "stomp://broker?x=y",
            "ws://broker/ws#top",
            "ws:///ws",
        ] {
            assert!(
                matches!(BrokerUrl::parse(url), Err(ConnError::InvalidUrl(_))),
                "{url} was accepted"
            );
        }
    }

    #[test]
    fn credentials_in_a_url_are_refused_and_not_repeated() {
        for url in ["stomps://me:hunter2@broker", "ws://me:hunter2/@broker/ws"] {
            let err = BrokerUrl::parse(url).unwrap_err();
            assert!(!err.to_string().contains("hunter2"), "{err}");
        }
    }
}
