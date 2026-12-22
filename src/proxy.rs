//! Reaching the broker through an HTTP forward proxy.
//!
//! The proxy is asked, with `CONNECT`, for a tunnel to the broker. Once it
//! has one, the connection to the proxy is a byte stream to the broker, and
//! TLS and WebSocket are opened over it as they would be over TCP.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::connection::ConnError;
use crate::transport::{join_host_port, split_host_port};

/// The most that is read of the proxy's answer, interim responses included. A
/// real one is a few hundred bytes.
const MAX_RESPONSE: usize = 16 * 1024;

/// An HTTP forward proxy to reach the broker through.
///
/// The proxy opens a tunnel with the HTTP `CONNECT` method, so it works with
/// every kind of address, as long as the proxy allows tunnels to the broker's
/// port. Many allow only 443, which is where a `wss://` broker usually is.
///
/// The broker's host name is resolved by the proxy, not here. With TLS the
/// tunnel is encrypted end to end; the proxy sees only the broker's host and
/// port. The `HTTPS_PROXY` family of environment variables is not read.
///
/// # Example
///
/// ```no_run
/// use iridium_stomp::{ConnectOptions, Connection, ProxyOptions};
///
/// # async fn example(password: &str) -> Result<(), iridium_stomp::ConnError> {
/// let proxy = ProxyOptions::new("http://proxy.example.com:3128")
///     .credentials("alice", password);
///
/// let conn = Connection::connect_url(
///     "stomps://broker.example.com",
///     "user",
///     "passcode",
///     Connection::DEFAULT_HEARTBEAT,
///     ConnectOptions::new().proxy(proxy),
/// ).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct ProxyOptions {
    url: String,
    credentials: Option<(String, String)>,
}

/// Credentials are left out, and so is a URL that has some in it: it will be
/// refused, but it may be printed first.
impl std::fmt::Debug for ProxyOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let url = if self.url.contains('@') {
            "[hidden]"
        } else {
            &self.url
        };
        f.debug_struct("ProxyOptions")
            .field("url", &url)
            .field(
                "credentials",
                &self.credentials.as_ref().map(|_| "[hidden]"),
            )
            .finish()
    }
}

impl ProxyOptions {
    /// Use the proxy at `url`, in the form `http://host:port`.
    ///
    /// The port is required, because there is no agreed default. The `http`
    /// is how the proxy itself is spoken to; `https://` proxies are not
    /// supported. A URL that cannot be used is reported on connecting, as
    /// [`ConnError::Proxy`](crate::ConnError::Proxy).
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            credentials: None,
        }
    }

    /// Set the user name and password for the proxy (builder style).
    ///
    /// They are sent with HTTP Basic authentication, the only kind supported,
    /// and not encrypted: anyone on the network between here and the proxy
    /// can read them. They are not the broker's login and passcode.
    pub fn credentials(mut self, user: impl Into<String>, password: impl Into<String>) -> Self {
        self.credentials = Some((user.into(), password.into()));
        self
    }
}

/// `ProxyOptions` and the broker's address, checked and ready to use.
pub(crate) struct ProxyClient {
    /// `host:port` of the proxy.
    addr: String,
    /// The whole `CONNECT` request.
    request: String,
    has_credentials: bool,
}

impl ProxyClient {
    /// `broker` is the broker's `host:port`.
    pub(crate) fn new(options: ProxyOptions, broker: &str) -> Result<Self, ConnError> {
        let addr = proxy_addr(&options.url)
            .map_err(|why| ConnError::Proxy(format!("invalid proxy URL: {why}")))?;

        // It goes into the request, so it must not be able to add lines to it.
        let broker = match split_host_port(broker) {
            Ok((host, Some(port))) if host.bytes().all(|b| b.is_ascii_graphic()) => {
                join_host_port(host, port)
            }
            _ => {
                return Err(ConnError::Proxy(
                    "to go through a proxy the broker's address must be an ASCII host and a port"
                        .into(),
                ));
            }
        };

        let mut request = format!("CONNECT {broker} HTTP/1.1\r\nHost: {broker}\r\n");
        if let Some((user, password)) = &options.credentials {
            if user.contains(':') {
                return Err(ConnError::Proxy(
                    "a proxy user name cannot contain a colon".into(),
                ));
            }
            let encoded = base64(format!("{user}:{password}").as_bytes());
            request.push_str(&format!("Proxy-Authorization: Basic {encoded}\r\n"));
        }
        request.push_str("\r\n");

        Ok(Self {
            addr,
            request,
            has_credentials: options.credentials.is_some(),
        })
    }

    /// Connect to the proxy and have it open a tunnel to the broker.
    pub(crate) async fn open(&self) -> Result<TcpStream, ConnError> {
        let mut stream = TcpStream::connect(&self.addr)
            .await
            .map_err(|e| self.io_error(e))?;
        stream
            .write_all(self.request.as_bytes())
            .await
            .map_err(|e| self.io_error(e))?;
        let mut allowance = MAX_RESPONSE;
        loop {
            let head = read_head(&mut stream, &mut allowance)
                .await
                .map_err(|e| match e {
                    ConnError::Io(e) => self.io_error(e),
                    other => other,
                })?;
            let (status, answer) = parse_status(&head).ok_or_else(not_a_proxy)?;
            // Interim responses, such as 103 Early Hints, come before the
            // real one. 101 is not one of them.
            if (100..200).contains(&status) && status != 101 {
                continue;
            }
            self.check(status, answer, &head)?;
            return Ok(stream);
        }
    }

    /// Say that it was the proxy that failed, not the broker.
    fn io_error(&self, error: io::Error) -> ConnError {
        ConnError::Io(io::Error::new(
            error.kind(),
            format!("proxy {}: {error}", self.addr),
        ))
    }

    /// Whether the answer opens the tunnel. One that asking again will not
    /// change becomes `ConnError::Proxy`; any other is an I/O error, and
    /// retried.
    fn check(&self, status: u16, answer: &str, head: &str) -> Result<(), ConnError> {
        if (200..300).contains(&status) {
            return Ok(());
        }
        if status == 407 {
            return Err(ConnError::Proxy(self.why_unauthorized(head).into()));
        }
        // The reason is the proxy's own text, and on its way to a log.
        let answer: String = answer
            .chars()
            .filter(|c| c.is_ascii_graphic() || *c == ' ')
            .take(100)
            .collect();
        let message = format!("the proxy answered {}", answer.trim());
        if is_final(status) {
            Err(ConnError::Proxy(message))
        } else {
            Err(self.io_error(io::Error::other(message)))
        }
    }

    fn why_unauthorized(&self, head: &str) -> &'static str {
        let offers_basic = head.lines().any(|line| {
            line.split_once(':').is_some_and(|(name, value)| {
                name.eq_ignore_ascii_case("proxy-authenticate")
                    && value.to_ascii_lowercase().contains("basic")
            })
        });
        match (offers_basic, self.has_credentials) {
            (false, _) => {
                "the proxy wants a kind of authentication other than Basic, \
                 the only one supported (407)"
            }
            (true, false) => "the proxy wants a user name and password (407)",
            (true, true) => "the proxy did not accept the user name and password (407)",
        }
    }
}

/// The status code, and the status line from there on.
fn parse_status(head: &str) -> Option<(u16, &str)> {
    let (_, answer) = head.lines().next()?.split_once(' ')?;
    let code = answer.split(' ').next()?;
    if code.len() != 3 || !code.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let status = code.parse().ok()?;
    (100..600).contains(&status).then_some((status, answer))
}

fn not_a_proxy() -> ConnError {
    ConnError::Proxy("what answered is not an HTTP proxy".into())
}

/// Whether asking again would get the same answer as this HTTP status.
pub(crate) fn is_final(status: u16) -> bool {
    // Request Timeout, Too Early and Too Many Requests are passing.
    (300..500).contains(&status) && !matches!(status, 408 | 425 | 429)
}

/// The proxy's `host:port`. As for a broker's URL, errors never quote it.
fn proxy_addr(url: &str) -> Result<String, &'static str> {
    let (scheme, rest) = url
        .split_once("://")
        .ok_or("expected http://host:port, such as http://proxy:3128")?;
    match scheme.to_ascii_lowercase().as_str() {
        "http" => {}
        "https" => return Err("a proxy that itself needs TLS is not supported"),
        _ => return Err("the scheme must be http"),
    }
    if rest.contains('@') {
        return Err("credentials do not go in the URL; use ProxyOptions::credentials");
    }
    let (host, port) = split_host_port(rest.strip_suffix('/').unwrap_or(rest))?;
    if host.contains(['/', '?', '#']) {
        return Err("a proxy URL has no path");
    }
    let port = port.ok_or("the port is missing")?;
    Ok(join_host_port(host, port))
}

/// Read the answer up to the blank line that ends it, and nothing after:
/// that already belongs to the broker. Hence a byte at a time. What is read
/// comes off `allowance`.
async fn read_head(
    stream: &mut (impl AsyncRead + Unpin),
    allowance: &mut usize,
) -> Result<String, ConnError> {
    const START: &[u8] = b"HTTP/";
    let mut head = Vec::new();
    while !(head.ends_with(b"\n\r\n") || head.ends_with(b"\n\n")) {
        if *allowance == 0 {
            return Err(not_a_proxy());
        }
        *allowance -= 1;
        match stream.read_u8().await {
            Ok(byte) => head.push(byte),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                return Err(ConnError::Io(io::Error::new(
                    e.kind(),
                    "closed the connection without a full answer",
                )));
            }
            Err(e) => return Err(ConnError::Io(e)),
        }
        // Something else that is waiting for us to speak would never send
        // the blank line.
        if head.len() == START.len() && head != START {
            return Err(not_a_proxy());
        }
    }
    Ok(String::from_utf8_lossy(&head).into_owned())
}

/// Standard Base64 with padding, for the one short header that needs it.
fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let byte = |i: usize| u32::from(chunk.get(i).copied().unwrap_or(0));
        let group = byte(0) << 16 | byte(1) << 8 | byte(2);
        for i in 0..4 {
            if i <= chunk.len() {
                let index = (group >> (18 - 6 * i)) & 0x3f;
                out.push(char::from(ALPHABET[index as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn client(options: ProxyOptions, broker: &str) -> Result<ProxyClient, String> {
        ProxyClient::new(options, broker).map_err(|e| e.to_string())
    }

    #[test]
    fn base64_matches_rfc_4648() {
        for (plain, encoded) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64(plain.as_bytes()), encoded);
        }
        assert_eq!(base64(&[0xfb, 0xff, 0xfe]), "+//+");
    }

    #[test]
    fn proxy_urls() {
        for (url, addr) in [
            ("http://proxy:3128", "proxy:3128"),
            ("HTTP://proxy:3128/", "proxy:3128"),
            ("http://[::1]:3128", "[::1]:3128"),
        ] {
            assert_eq!(proxy_addr(url), Ok(addr.to_string()));
        }
        for url in [
            "proxy:3128",
            "http://proxy",
            "http://:3128",
            "http://proxy:0",
            "http://proxy:3128/path",
            "http://pro/xy:3128",
            "https://proxy:3128",
            "socks5://proxy:1080",
        ] {
            assert!(proxy_addr(url).is_err(), "{url} was accepted");
        }
    }

    #[test]
    fn credentials_are_not_shown() {
        let in_url = ProxyOptions::new("http://me:hunter2@proxy:3128");
        let shown = format!(
            "{in_url:?} {}",
            client(in_url.clone(), "b:1").err().unwrap()
        );
        assert!(!shown.contains("hunter2"), "{shown}");

        let proper = ProxyOptions::new("http://proxy:3128").credentials("me", "hunter2");
        let shown = format!("{proper:?}");
        assert!(!shown.contains("hunter2") && shown.contains("proxy:3128"));
    }

    #[test]
    fn the_broker_address_cannot_add_to_the_request() {
        let proxy = || ProxyOptions::new("http://proxy:3128");
        for broker in ["b:1\r\nX: y", "b\r\nX: y:1", "b c:1", "b", "brök:1", ""] {
            assert!(client(proxy(), broker).is_err(), "{broker:?} was accepted");
        }
        let request = client(proxy(), "[::1]:61613").unwrap().request;
        assert_eq!(
            request,
            "CONNECT [::1]:61613 HTTP/1.1\r\nHost: [::1]:61613\r\n\r\n"
        );
    }

    #[test]
    fn a_user_name_with_a_colon_is_refused() {
        let options = ProxyOptions::new("http://proxy:3128").credentials("a:b", "c");
        assert!(client(options, "b:1").is_err());
    }

    #[test]
    fn a_status_code_is_three_digits() {
        assert_eq!(parse_status("HTTP/1.1 200\r\n"), Some((200, "200")));
        let refused = parse_status("HTTP/1.0 503 Go away\r\nX: y\r\n");
        assert_eq!(refused, Some((503, "503 Go away")));
        for code in ["2000", "20", "+20", "2x0", "099", "600", "", " 200"] {
            let head = format!("HTTP/1.1 {code} OK\r\n");
            assert_eq!(parse_status(&head), None, "{code:?} was accepted");
        }
    }

    #[test]
    fn only_answers_worth_repeating_are_retried() {
        for (status, last) in [
            (302, true),
            (401, true),
            (404, true),
            (407, true),
            (408, false),
            (429, false),
            (502, false),
            (503, false),
        ] {
            assert_eq!(is_final(status), last, "{status}");
        }
    }
}
