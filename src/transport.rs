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

/// Port for a `stomp://` URL that does not name one.
const DEFAULT_PORT: u16 = 61613;
/// Port for a `stomps://` URL that does not name one.
const DEFAULT_TLS_PORT: u16 = 61614;

/// The parts of a broker URL.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct BrokerUrl {
    /// `stomps://` rather than `stomp://`.
    pub(crate) tls: bool,
    /// Host name or IP address. An IPv6 address is without its brackets.
    pub(crate) host: String,
    pub(crate) port: u16,
}

impl BrokerUrl {
    /// Parse `stomp://host[:port]` or `stomps://host[:port]`.
    ///
    /// Errors never quote the URL: one with credentials in it is refused, and
    /// the refusal must not be what puts them in a log.
    pub(crate) fn parse(url: &str) -> Result<Self, ConnError> {
        let invalid = |why: &str| ConnError::InvalidUrl(why.to_string());

        let (scheme, rest) = url
            .split_once("://")
            .ok_or_else(|| invalid("expected stomp://host:port or stomps://host:port"))?;
        let tls = if scheme.eq_ignore_ascii_case("stomp") {
            false
        } else if scheme.eq_ignore_ascii_case("stomps") {
            true
        } else {
            return Err(invalid("the scheme must be stomp or stomps"));
        };

        if rest.contains('@') {
            return Err(invalid(
                "credentials do not go in the URL; pass them as login and passcode",
            ));
        }
        let authority = rest.strip_suffix('/').unwrap_or(rest);
        if authority.contains(['/', '?', '#']) {
            return Err(invalid("a path, query or fragment is not supported"));
        }

        let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
            let (host, after) = v6
                .split_once(']')
                .ok_or_else(|| invalid("unclosed [ in the host"))?;
            if host.parse::<std::net::Ipv6Addr>().is_err() {
                return Err(invalid("the host in brackets is not an IPv6 address"));
            }
            match after.strip_prefix(':') {
                Some(port) => (host, Some(port)),
                None if after.is_empty() => (host, None),
                None => return Err(invalid("unexpected text after the host")),
            }
        } else {
            match authority.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            }
        };
        if host.is_empty() {
            return Err(invalid("the host is missing"));
        }
        // No lookup of these can succeed, and a failed lookup is retried.
        if host.contains(|c: char| c.is_whitespace() || c.is_control() || matches!(c, '[' | ']')) {
            return Err(invalid("the host contains a character it cannot have"));
        }

        let port = match port {
            // Digits only: `u16::from_str` would also take a leading `+`.
            Some(p) if p.bytes().all(|b| b.is_ascii_digit()) => p
                .parse()
                .ok()
                .filter(|&p| p != 0)
                .ok_or_else(|| invalid("the port must be between 1 and 65535"))?,
            Some(_) => {
                return Err(invalid(
                    "the port is not a number (an IPv6 address needs [brackets])",
                ));
            }
            None if tls => DEFAULT_TLS_PORT,
            None => DEFAULT_PORT,
        };

        Ok(BrokerUrl {
            tls,
            host: host.to_string(),
            port,
        })
    }

    /// The `host:port` form that `TcpStream::connect` takes.
    pub(crate) fn addr(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

/// How to reach the broker. Kept for the life of the connection, so every
/// reconnect uses the transport the first connection did.
pub(crate) struct Target {
    /// `host:port`.
    pub(crate) addr: String,
    #[cfg(feature = "tls")]
    pub(crate) tls: Option<crate::tls::TlsClient>,
}

impl Target {
    /// Open a stream to the broker, ready for the CONNECT frame.
    pub(crate) async fn open(&self) -> Result<BoxedStream, ConnError> {
        let tcp = TcpStream::connect(&self.addr).await?;
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls {
            return Ok(Box::new(tls.handshake(tcp).await?));
        }
        Ok(Box::new(tcp))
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
        ] {
            assert!(
                matches!(BrokerUrl::parse(url), Err(ConnError::InvalidUrl(_))),
                "{url} was accepted"
            );
        }
    }

    #[test]
    fn credentials_in_a_url_are_refused_and_not_repeated() {
        let err = BrokerUrl::parse("stomps://me:hunter2@broker").unwrap_err();
        assert!(!err.to_string().contains("hunter2"), "{err}");
    }
}
