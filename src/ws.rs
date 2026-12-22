//! STOMP over WebSocket, for `ws://` and `wss://` connections.
//!
//! `WsStream` turns a WebSocket back into the byte stream the codec expects.
//! Nothing promises that a WebSocket message holds exactly one STOMP frame,
//! so inbound messages are simply run together and the codec finds the frame
//! boundaries. Outbound, each flush becomes one message, and the connection
//! flushes once per STOMP frame.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::{Buf, Bytes, BytesMut};
use futures::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::Sleep;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::client::Request;
use tokio_tungstenite::tungstenite::http::header::{HOST, SEC_WEBSOCKET_PROTOCOL};
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue, StatusCode, Uri};
use tokio_tungstenite::tungstenite::protocol::frame::Frame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::{CloseCode, Data, OpCode};
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Error as WsError, Message, error::ProtocolError};
use tokio_tungstenite::{WebSocketStream, client_async_with_config};

use crate::connection::ConnError;
use crate::transport::BoxedStream;

/// The STOMP versions, by their registered WebSocket subprotocol names. The
/// version spoken is still settled by CONNECT and CONNECTED.
const SUBPROTOCOLS: HeaderValue = HeaderValue::from_static("v12.stomp, v11.stomp, v10.stomp");

/// The least an inbound WebSocket message may be allowed to hold, however
/// small `max_frame_size` is: a broker may put several STOMP frames in one.
const MIN_MESSAGE_LIMIT: usize = 1024 * 1024;

/// How long to spend answering the broker's close frame. It may have stopped
/// reading, and the reconnect should not have to wait for that.
const CLOSE_REPLY_TIMEOUT: Duration = Duration::from_secs(1);

/// WebSocket settings for a `ws://` or `wss://` connection.
///
/// The path is part of the URL given to
/// [`Connection::connect_url`](crate::Connection::connect_url). These are the
/// things that do not fit there, and most brokers need none of them.
///
/// # Example
///
/// ```no_run
/// use iridium_stomp::{ConnectOptions, Connection, WsOptions};
///
/// # async fn example(token: &str) -> Result<(), iridium_stomp::ConnError> {
/// let ws = WsOptions::new().header("Authorization", format!("Bearer {token}"));
///
/// let conn = Connection::connect_url(
///     "ws://broker.example.com:15674/ws",
///     "user",
///     "passcode",
///     Connection::DEFAULT_HEARTBEAT,
///     ConnectOptions::new().ws(ws),
/// ).await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Default)]
pub struct WsOptions {
    headers: Vec<(String, String)>,
    max_frame_payload: Option<usize>,
}

/// Header values are left out: they are where tokens and cookies go.
impl std::fmt::Debug for WsOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<_> = self.headers.iter().map(|(name, _)| name).collect();
        f.debug_struct("WsOptions")
            .field("header_names", &names)
            .field("max_frame_payload", &self.max_frame_payload)
            .finish()
    }
}

impl WsOptions {
    /// Largest payload sent in one WebSocket frame unless
    /// [`max_frame_payload`](Self::max_frame_payload) says otherwise: 64 KiB,
    /// the most ActiveMQ Artemis takes as configured out of the box.
    pub const DEFAULT_MAX_FRAME_PAYLOAD: usize = 64 * 1024;

    /// Create a `WsOptions` with the default settings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a header to the HTTP request that opens the WebSocket (builder
    /// style), for a gateway that wants a token, a cookie or an `Origin`.
    ///
    /// This is not a STOMP header; those are
    /// [`ConnectOptions::header`](crate::ConnectOptions::header). `Host`
    /// replaces the one taken from the URL. The headers of the WebSocket
    /// handshake itself (`Connection`, `Upgrade`, `Sec-WebSocket-*`) cannot
    /// be set. Reconnects send the same values, so a token has to outlive the
    /// connection.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Set the largest payload to send in one WebSocket frame, in bytes
    /// (builder style).
    ///
    /// A larger STOMP frame is sent as a fragmented message, in pieces of
    /// this size. Lower it for a broker or gateway with a smaller limit. Zero
    /// is treated as one.
    ///
    /// Defaults to
    /// [`DEFAULT_MAX_FRAME_PAYLOAD`](Self::DEFAULT_MAX_FRAME_PAYLOAD). What
    /// may be received is bounded by
    /// [`ConnectOptions::max_frame_size`](crate::ConnectOptions::max_frame_size).
    pub fn max_frame_payload(mut self, bytes: usize) -> Self {
        self.max_frame_payload = Some(bytes);
        self
    }
}

/// `WsOptions` and the URL, checked and ready to use.
pub(crate) struct WsClient {
    uri: Uri,
    headers: Vec<(HeaderName, HeaderValue)>,
    config: WebSocketConfig,
    max_frame_payload: usize,
}

impl WsClient {
    /// `authority` is `host:port`, and `path` starts with a slash and may
    /// have a query.
    pub(crate) fn new(
        options: WsOptions,
        tls: bool,
        authority: &str,
        path: &str,
        max_stomp_frame: usize,
    ) -> Result<Self, ConnError> {
        let scheme = if tls { "wss" } else { "ws" };
        let uri = format!("{scheme}://{authority}{path}")
            .parse::<Uri>()
            .map_err(|e| ConnError::InvalidUrl(e.to_string()))?;

        let mut headers = Vec::new();
        for (name, value) in &options.headers {
            let refused = |why| ConnError::WebSocket(format!("header {name:?} {why}"));
            let parsed = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| refused("is not a valid header name"))?;
            let handshake = parsed.as_str().starts_with("sec-websocket-")
                || matches!(parsed.as_str(), "connection" | "upgrade");
            if handshake {
                return Err(refused("belongs to the WebSocket handshake"));
            }
            let value = HeaderValue::from_str(value)
                .map_err(|_| refused("has a value that cannot be sent"))?;
            headers.push((parsed, value));
        }

        let inbound = max_stomp_frame.max(MIN_MESSAGE_LIMIT);
        Ok(WsClient {
            uri,
            headers,
            config: WebSocketConfig::default()
                .max_message_size(Some(inbound))
                .max_frame_size(Some(inbound)),
            max_frame_payload: options
                .max_frame_payload
                .unwrap_or(WsOptions::DEFAULT_MAX_FRAME_PAYLOAD)
                .max(1),
        })
    }

    /// Open a WebSocket over `stream`, which already leads to the broker.
    pub(crate) async fn handshake(&self, stream: BoxedStream) -> Result<WsStream, ConnError> {
        let request = self.request().map_err(handshake_error)?;
        let (ws, _response) = client_async_with_config(request, stream, Some(self.config))
            .await
            .map_err(handshake_error)?;
        Ok(WsStream {
            ws,
            unread: Bytes::new(),
            unsent: BytesMut::new(),
            frames: VecDeque::new(),
            max_frame_payload: self.max_frame_payload,
            closing: None,
            closed: false,
        })
    }

    /// Built anew for each handshake, which needs a key of its own.
    fn request(&self) -> Result<Request, WsError> {
        let mut request = self.uri.clone().into_client_request()?;
        let headers = request.headers_mut();
        headers.insert(SEC_WEBSOCKET_PROTOCOL, SUBPROTOCOLS);
        for (name, value) in &self.headers {
            if name == HOST {
                headers.insert(name, value.clone());
            } else {
                headers.append(name, value.clone());
            }
        }
        Ok(request)
    }
}

/// An answer that asking again will not change becomes
/// `ConnError::WebSocket`; anything else is an I/O error, and retried.
fn handshake_error(error: WsError) -> ConnError {
    match error {
        WsError::Http(response) if is_final(response.status()) => ConnError::WebSocket(format!(
            "the server answered the upgrade request with {}",
            response.status()
        )),
        WsError::Protocol(e @ ProtocolError::SecWebSocketSubProtocolError(_)) => {
            ConnError::WebSocket(format!("the server does not offer STOMP here: {e}"))
        }
        other => ConnError::Io(io_error(other)),
    }
}

fn is_final(status: StatusCode) -> bool {
    let passing = matches!(
        status,
        StatusCode::REQUEST_TIMEOUT | StatusCode::TOO_EARLY | StatusCode::TOO_MANY_REQUESTS
    );
    (status.is_redirection() || status.is_client_error()) && !passing
}

/// The I/O error underneath is handed on as it is: over TLS it may be what
/// says that a certificate was refused.
fn io_error(error: WsError) -> io::Error {
    match error {
        WsError::Io(e) => e,
        other => io::Error::other(other),
    }
}

/// A WebSocket as a byte stream.
pub(crate) struct WsStream {
    ws: WebSocketStream<BoxedStream>,
    /// What is left of the last message received.
    unread: Bytes,
    /// Written, but not flushed: the next message.
    unsent: BytesMut,
    /// Flushed, and waiting for the WebSocket to take them.
    frames: VecDeque<Frame>,
    max_frame_payload: usize,
    /// The broker has sent a close frame. What it gets in reply is waiting
    /// to be flushed, until this runs out.
    closing: Option<Pin<Box<Sleep>>>,
    /// The WebSocket has said goodbye; only the stream below is left.
    closed: bool,
}

impl WsStream {
    /// Make one message of `unsent`, fragmented if it is over the limit. Text
    /// if it can be: not every broker reads STOMP from binary messages.
    fn queue_message(&mut self) {
        let mut rest = self.unsent.split().freeze();
        let kind = if std::str::from_utf8(&rest).is_ok() {
            Data::Text
        } else {
            Data::Binary
        };
        let mut opcode = OpCode::Data(kind);
        while !rest.is_empty() {
            let piece = rest.split_to(rest.len().min(self.max_frame_payload));
            self.frames
                .push_back(Frame::message(piece, opcode, rest.is_empty()));
            opcode = OpCode::Data(Data::Continue);
        }
    }
}

impl WsStream {
    /// Flush the reply to the broker's close frame, which the library only
    /// queues. The end of the stream is reported after it, not before: the
    /// connection is dropped as soon as that is seen.
    fn poll_close_reply(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(limit) = &mut self.closing else {
            return Poll::Ready(());
        };
        if self.ws.poll_flush_unpin(cx).is_ready() {
            return Poll::Ready(());
        }
        limit.as_mut().poll(cx)
    }
}

impl AsyncRead for WsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        // Around again for anything that carries no data, since returning
        // without any means the end of the stream.
        while this.unread.is_empty() {
            if this.closing.is_some() {
                ready!(this.poll_close_reply(cx));
                return Poll::Ready(Ok(()));
            }
            match ready!(this.ws.poll_next_unpin(cx)) {
                Some(Ok(Message::Text(text))) => this.unread = text.into(),
                Some(Ok(Message::Binary(data))) => this.unread = data,
                Some(Ok(Message::Close(reason))) => {
                    log_close(reason);
                    this.closing = Some(Box::pin(tokio::time::sleep(CLOSE_REPLY_TIMEOUT)));
                }
                // Pings are answered by the library. They say nothing about
                // STOMP, so they do not count as a heartbeat.
                Some(Ok(_)) => {}
                Some(Err(e)) => {
                    log_read_error(&e);
                    return Poll::Ready(Err(io_error(e)));
                }
                None => return Poll::Ready(Ok(())),
            }
        }
        let n = this.unread.len().min(buf.remaining());
        buf.put_slice(&this.unread[..n]);
        this.unread.advance(n);
        Poll::Ready(Ok(()))
    }
}

/// A broker that closes for a reason, such as a frame over its limit, says so
/// here and nowhere else.
fn log_close(reason: Option<CloseFrame>) {
    match reason {
        Some(CloseFrame { code, reason })
            if !matches!(code, CloseCode::Normal | CloseCode::Away) =>
        {
            tracing::warn!(%code, %reason, "broker closed the WebSocket");
        }
        _ => tracing::debug!("broker closed the WebSocket"),
    }
}

/// Broken rules and exceeded limits, as opposed to a connection that merely
/// went away. They tend to recur: the message that caused one is delivered
/// again after the reconnect.
fn log_read_error(error: &WsError) {
    match error {
        WsError::Utf8(_) => tracing::warn!(
            "broker sent a WebSocket text message that is not UTF-8, which has to end the connection; if it is RabbitMQ, set web_stomp.ws_frame = binary",
        ),
        WsError::Capacity(_) => tracing::warn!(
            %error,
            "broker sent a WebSocket message over the limit max_frame_size sets",
        ),
        _ => {}
    }
}

impl AsyncWrite for WsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().unsent.extend_from_slice(data);
        Poll::Ready(Ok(data.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            while !this.frames.is_empty() {
                ready!(this.ws.poll_ready_unpin(cx)).map_err(io_error)?;
                if let Some(frame) = this.frames.pop_front() {
                    this.ws
                        .start_send_unpin(Message::Frame(frame))
                        .map_err(io_error)?;
                }
            }
            if this.unsent.is_empty() {
                break;
            }
            this.queue_message();
        }
        this.ws.poll_flush_unpin(cx).map_err(io_error)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !this.closed {
            // Failing to say goodbye is no reason not to hang up.
            let _ = ready!(this.ws.poll_close_unpin(cx));
            this.closed = true;
        }
        Pin::new(this.ws.get_mut()).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::tungstenite::protocol::Role;

    fn client(options: WsOptions) -> Result<WsClient, ConnError> {
        WsClient::new(options, false, "broker:80", "/ws", 1)
    }

    #[test]
    fn handshake_headers_cannot_be_overridden_but_host_can() {
        for name in [
            "Upgrade",
            "connection",
            "Sec-WebSocket-Protocol",
            "bad name",
        ] {
            let result = client(WsOptions::new().header(name, "x"));
            assert!(matches!(result, Err(ConnError::WebSocket(_))), "{name}");
        }
        let client = client(WsOptions::new().header("Host", "other")).unwrap();
        let hosts: Vec<_> = client.request().unwrap().headers()[HOST].as_bytes().into();
        assert_eq!(hosts, b"other");
    }

    #[test]
    fn header_values_stay_out_of_errors_and_debug() {
        let options = WsOptions::new().header("Authorization", "secret\n");
        assert!(!format!("{options:?}").contains("secret"));
        let Err(error) = client(options) else {
            panic!("a header value with a newline was accepted");
        };
        assert!(!error.to_string().contains("secret"), "{error}");
    }

    /// The reply to a close frame does not fit in this pipe, and the peer
    /// never reads to make room.
    #[tokio::test]
    async fn a_peer_that_stopped_reading_cannot_hold_up_the_end() {
        let (ours, mut theirs) = tokio::io::duplex(2);
        let ours: BoxedStream = Box::new(ours);
        let mut stream = WsStream {
            ws: WebSocketStream::from_raw_socket(ours, Role::Client, None).await,
            unread: Bytes::new(),
            unsent: BytesMut::new(),
            frames: VecDeque::new(),
            max_frame_payload: 1,
            closing: None,
            closed: false,
        };
        theirs.write_all(&[0x88, 0]).await.unwrap();
        let read = tokio::time::timeout(CLOSE_REPLY_TIMEOUT * 5, stream.read_u8()).await;
        let ended = read
            .expect("the end of the stream was held up")
            .unwrap_err();
        assert_eq!(ended.kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn only_answers_worth_repeating_are_retried() {
        for (status, last) in [
            (302, true),
            (401, true),
            (404, true),
            (429, false),
            (503, false),
        ] {
            let status = StatusCode::from_u16(status).unwrap();
            assert_eq!(is_final(status), last, "{status}");
        }
    }
}
