use futures::{SinkExt, StreamExt, future};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use thiserror::Error;
use tokio::sync::{Mutex, broadcast, mpsc, oneshot};
use tokio_util::codec::Framed;

use crate::codec::{StompCodec, StompItem};
use crate::frame::Frame;
use crate::parser::DEFAULT_MAX_FRAME_SIZE;
use crate::subscription::SubscriptionEnd;
use crate::transport::{BoxedStream, BrokerUrl, Target};

/// Configuration for STOMP heartbeat intervals.
///
/// Provides a type-safe way to configure heartbeat values instead of using
/// raw strings. The `Display` implementation formats the value as required
/// by the STOMP protocol ("send_ms,receive_ms").
///
/// # Example
///
/// ```
/// use iridium_stomp::Heartbeat;
///
/// // Create a custom heartbeat configuration
/// let hb = Heartbeat::new(5000, 10000);
/// assert_eq!(hb.to_string(), "5000,10000");
///
/// // Use predefined configurations
/// assert_eq!(Heartbeat::disabled().to_string(), "0,0");
/// assert_eq!(Heartbeat::default().to_string(), "10000,10000");
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Heartbeat {
    /// Minimum interval (in milliseconds) between heartbeats the client can send.
    /// A value of 0 means the client cannot send heartbeats.
    pub send_ms: u32,

    /// Minimum interval (in milliseconds) between heartbeats the client wants to receive.
    /// A value of 0 means the client does not want to receive heartbeats.
    pub receive_ms: u32,
}

impl Heartbeat {
    /// Create a new heartbeat configuration with the specified intervals.
    ///
    /// # Arguments
    ///
    /// * `send_ms` - Minimum interval in milliseconds between heartbeats the client can send.
    /// * `receive_ms` - Minimum interval in milliseconds between heartbeats the client wants to receive.
    ///
    /// # Example
    ///
    /// ```
    /// use iridium_stomp::Heartbeat;
    ///
    /// let hb = Heartbeat::new(5000, 10000);
    /// assert_eq!(hb.send_ms, 5000);
    /// assert_eq!(hb.receive_ms, 10000);
    /// ```
    pub fn new(send_ms: u32, receive_ms: u32) -> Self {
        Self {
            send_ms,
            receive_ms,
        }
    }

    /// Create a heartbeat configuration that disables heartbeats entirely.
    ///
    /// This is equivalent to `Heartbeat::new(0, 0)`.
    ///
    /// # Example
    ///
    /// ```
    /// use iridium_stomp::Heartbeat;
    ///
    /// let hb = Heartbeat::disabled();
    /// assert_eq!(hb.send_ms, 0);
    /// assert_eq!(hb.receive_ms, 0);
    /// assert_eq!(hb.to_string(), "0,0");
    /// ```
    pub fn disabled() -> Self {
        Self::new(0, 0)
    }

    /// Create a heartbeat configuration from a Duration for symmetric heartbeats.
    ///
    /// Both send and receive intervals will be set to the same value.
    ///
    /// The maximum supported Duration is approximately 49.7 days (u32::MAX milliseconds,
    /// or 4,294,967,295 ms). If a larger Duration is provided, it will be clamped to
    /// u32::MAX milliseconds to prevent overflow.
    ///
    /// # Example
    ///
    /// ```
    /// use iridium_stomp::Heartbeat;
    /// use std::time::Duration;
    ///
    /// let hb = Heartbeat::from_duration(Duration::from_secs(15));
    /// assert_eq!(hb.send_ms, 15000);
    /// assert_eq!(hb.receive_ms, 15000);
    /// ```
    pub fn from_duration(interval: Duration) -> Self {
        let ms = interval.as_millis().min(u32::MAX as u128) as u32;
        Self::new(ms, ms)
    }
}

impl Default for Heartbeat {
    /// Returns the default heartbeat configuration: 10 seconds for both send and receive.
    fn default() -> Self {
        Self::new(10000, 10000)
    }
}

impl std::fmt::Display for Heartbeat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{},{}", self.send_ms, self.receive_ms)
    }
}

/// Internal subscription entry stored for each destination.
#[derive(Clone)]
pub(crate) struct SubscriptionEntry {
    pub(crate) id: String,
    pub(crate) sender: mpsc::Sender<Frame>,
    pub(crate) ack: AckMode,
    pub(crate) headers: Vec<(String, String)>,
    /// Frames waiting for room in `sender`'s channel, oldest first.
    pub(crate) overflow: Overflow,
    /// Why the subscription ended, shared with its `Subscription` handle.
    /// Whoever removes the entry sets this first, then lets `sender` drop:
    /// the handle reads it after `next()` yields `None`.
    pub(crate) ended: Arc<OnceLock<SubscriptionEnd>>,
    /// The connection its SUBSCRIBE was last written on. Decides whether a
    /// queued SUBSCRIBE or UNSUBSCRIBE still has anything to say to the
    /// current session (#137). Shared with the `Subscription` handle and
    /// with a queued UNSUBSCRIBE, so the record outlives this entry.
    pub(crate) sent_on: SentOn,
}

/// The connection a subscription's SUBSCRIBE was last written on, or none
/// while that frame is still queued.
///
/// One record is shared by the registry entry, the `Subscription` handle and
/// any UNSUBSCRIBE queued for the subscription. The I/O loop writes it; the
/// UNSUBSCRIBE is checked against it when it is reached, not when it was
/// queued. So it does not matter who removed the entry in the meantime, or
/// when: a dropped handle that could not take the registry lock, the loop
/// pruning a closed receiver, or a reconnect that replayed the subscription
/// first.
#[derive(Clone, Debug)]
pub(crate) struct SentOn(Arc<AtomicU64>);

impl SentOn {
    /// Stands for "not written on any connection". Connections are counted
    /// from 0 and one process will not make this many.
    const NEVER: u64 = u64::MAX;

    fn get(&self) -> Option<u64> {
        match self.0.load(Ordering::SeqCst) {
            Self::NEVER => None,
            session => Some(session),
        }
    }

    fn set(&self, session: u64) {
        self.0.store(session, Ordering::SeqCst);
    }

    /// Clear the record if it names `session`, and say whether it did.
    ///
    /// This is the question to ask before writing an UNSUBSCRIBE: `true`
    /// means the subscription is the current session's to withdraw, and that
    /// this caller is the one withdrawing it. Any later UNSUBSCRIBE for the
    /// same subscription, from whichever path, gets `false`, so the broker is
    /// never asked twice (#148).
    fn take(&self, session: u64) -> bool {
        self.0
            .compare_exchange(session, Self::NEVER, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
    }
}

impl Default for SentOn {
    fn default() -> Self {
        Self(Arc::new(AtomicU64::new(Self::NEVER)))
    }
}

/// Record why `entry` is about to go. A second reason is ignored: the first
/// one to end the subscription is the one the handle reports.
fn end_subscription(entry: &SubscriptionEntry, end: SubscriptionEnd) {
    let _ = entry.ended.set(end);
}

/// Per-subscription overflow: MESSAGE frames that arrived while the
/// subscription's channel was full. The I/O loop parks them here instead of
/// dropping them or awaiting the consumer, and moves them into the channel, in
/// order, as the consumer frees capacity.
///
/// The queue is bounded by `limit`. A frame that would take it past the limit
/// fails the subscription (see `Delivery::Overflowed`) rather than growing the
/// queue or being dropped quietly.
#[derive(Clone)]
pub(crate) struct Overflow {
    pub(crate) queue: VecDeque<Frame>,
    /// Most frames `queue` may hold. Zero means no parking at all.
    pub(crate) limit: usize,
    /// Capacity the subscription's channel was created with; the first
    /// depth at which growth is logged.
    pub(crate) capacity: usize,
    /// Set once the first parked frame of an episode has been logged, so a
    /// consumer that stays behind is reported once rather than once per frame.
    /// Cleared when the queue drains to empty.
    pub(crate) warned: bool,
    /// Queue depth at which growth is next logged: the channel capacity, then
    /// double that, and so on. Reset along with `warned`.
    pub(crate) warn_at: usize,
}

impl Overflow {
    pub(crate) fn new(limit: usize, capacity: usize) -> Self {
        Self {
            queue: VecDeque::new(),
            limit,
            capacity: capacity.max(1),
            warned: false,
            warn_at: 0,
        }
    }

    /// Forget the current parking episode so the next one is logged afresh.
    fn reset_warnings(&mut self) {
        self.warned = false;
        self.warn_at = 0;
    }
}

impl Default for Overflow {
    fn default() -> Self {
        Self::new(
            crate::subscription::SubscriptionOptions::DEFAULT_OVERFLOW_LIMIT,
            crate::subscription::SubscriptionOptions::DEFAULT_CHANNEL_CAPACITY,
        )
    }
}

/// What became of a MESSAGE offered to one subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Delivery {
    /// In the subscription's channel, or parked for it. Keep the entry.
    Taken,
    /// The receiver is gone. Prune the entry.
    Closed,
    /// Parking the frame would exceed the overflow limit. The frame is
    /// discarded and the subscription must be failed: entry removed, broker
    /// told to UNSUBSCRIBE, application told through `next_frame()`.
    Overflowed,
}

/// Alias for the subscription dispatch map: destination -> list of
/// `SubscriptionEntry`.
pub(crate) type Subscriptions = HashMap<String, Vec<SubscriptionEntry>>;

/// A delivered MESSAGE the application has not yet acknowledged.
#[derive(Debug, Clone)]
pub(crate) struct PendingMessage {
    /// The value an ACK or NACK must carry in its `id` header: the MESSAGE's
    /// `ack` header (STOMP 1.2), or its `message-id` when the broker sent no
    /// `ack` header (STOMP 1.0/1.1), in which case the two are the same.
    pub(crate) ack_id: String,
    /// The MESSAGE's `message-id` header. Kept so a caller may name the
    /// message by either value.
    pub(crate) message_id: String,
    /// The connection it was delivered on, counted from 0 by the background
    /// task. An ack for it carries this, so one that is still queued when
    /// that connection drops is not written to the next (#118).
    pub(crate) session: u64,
}

impl PendingMessage {
    pub(crate) fn new(ack_id: Option<&str>, message_id: &str, session: u64) -> Self {
        Self {
            ack_id: ack_id.unwrap_or(message_id).to_string(),
            message_id: message_id.to_string(),
            session,
        }
    }
}

/// Alias for the pending map: subscription_id -> queue of `PendingMessage`.
pub(crate) type PendingMap = HashMap<String, VecDeque<PendingMessage>>;

/// Internal type for resubscribe snapshot entries: (destination, id, ack, headers)
pub(crate) type ResubEntry = (String, String, AckMode, Vec<(String, String)>);

/// The broker's answer to a frame that asked for a receipt: a RECEIPT, or an
/// ERROR carrying the frame's receipt id.
pub(crate) type ReceiptOutcome = Result<(), Box<ServerError>>;

/// Receipts still awaited, by receipt id, each with the sender that settles
/// its `ReceiptHandle`.
pub(crate) type PendingReceipts = HashMap<String, oneshot::Sender<ReceiptOutcome>>;

/// What the background task writes to the broker, in the order it was queued.
pub(crate) enum Outbound {
    /// A frame or heartbeat, written as is.
    Item(StompItem),
    /// An ACK or NACK for a message delivered on connection `session`. It is
    /// written only while that connection is the current one: one queued
    /// before a drop, or while the client reconnected, names an id the next
    /// session never issued (#118).
    Ack { frame: Frame, session: u64 },
    /// The SUBSCRIBE for subscription `id`, queued by one of the subscribe
    /// methods. It is written only if the subscription is still registered
    /// and has not been subscribed on the current connection already: one
    /// queued while the client was reconnecting is covered by the replay of
    /// registered subscriptions, and a second SUBSCRIBE with the same id
    /// makes RabbitMQ and Artemis close the connection (#137).
    Subscribe { frame: Frame, id: String },
    /// The UNSUBSCRIBE for subscription `id`. `sent_on` is the
    /// subscription's record of the connection its SUBSCRIBE was written
    /// on, read when this is reached. It is written only while that
    /// connection is the current one: a session that never saw the SUBSCRIBE
    /// answers its UNSUBSCRIBE with an ERROR, and Artemis closes the
    /// connection (#137).
    Unsubscribe {
        frame: Frame,
        id: String,
        sent_on: SentOn,
    },
}

impl Outbound {
    /// What to write for this on connection `session`: the item, or `None`
    /// for an ACK or NACK issued for an earlier connection. One of those was
    /// queued but not yet written when its connection dropped, and its id
    /// belongs to a session that is gone.
    ///
    /// `Subscribe` and `Unsubscribe` are settled by the I/O loop, which has
    /// the registry, through [`settle_subscribe`] and [`settle_unsubscribe`];
    /// by the time one of them gets here it is to be written.
    fn writable_in(self, session: u64) -> Option<StompItem> {
        match self {
            Outbound::Item(item) => Some(item),
            Outbound::Subscribe { frame, .. } | Outbound::Unsubscribe { frame, .. } => {
                Some(StompItem::Frame(frame))
            }
            Outbound::Ack {
                frame,
                session: issued,
            } if issued == session => Some(StompItem::Frame(frame)),
            Outbound::Ack { frame, .. } => {
                tracing::debug!(
                    command = %frame.command,
                    id = frame.get_header("id").unwrap_or(""),
                    "acknowledgement was queued for an earlier connection; not sending it",
                );
                None
            }
        }
    }
}

impl From<StompItem> for Outbound {
    fn from(item: StompItem) -> Self {
        Outbound::Item(item)
    }
}

#[cfg(test)]
impl Outbound {
    /// The frame to be written, whichever kind of item this is.
    fn into_frame(self) -> Option<Frame> {
        match self {
            Outbound::Item(StompItem::Frame(frame))
            | Outbound::Ack { frame, .. }
            | Outbound::Subscribe { frame, .. }
            | Outbound::Unsubscribe { frame, .. } => Some(frame),
            Outbound::Item(StompItem::Heartbeat) => None,
        }
    }
}

/// Errors returned by `Connection` operations.
#[derive(Error, Debug)]
#[non_exhaustive]
pub enum ConnError {
    /// I/O-level error
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    /// Protocol-level error
    #[error("protocol error: {0}")]
    Protocol(String),
    /// Receipt timeout error
    #[error("receipt timeout: no RECEIPT received for '{0}' within timeout")]
    ReceiptTimeout(String),
    /// Server rejected the connection (e.g., authentication failure).
    ///
    /// This error is returned when the server sends an ERROR frame in response
    /// to the CONNECT frame. Common causes include invalid credentials,
    /// unauthorized access, or broker configuration issues.
    #[error("server rejected connection: {0}")]
    ServerRejected(Box<ServerError>),
    /// The broker answered a frame sent with a receipt request with an ERROR
    /// naming that receipt, instead of a RECEIPT.
    ///
    /// Whether the connection survives is up to the broker: STOMP lets it
    /// close the socket after any ERROR, and some do.
    #[error("frame rejected: {0}")]
    FrameRejected(Box<ServerError>),
    /// `ack_frame` or `nack_frame` was given a frame with neither an `ack` nor
    /// a `message-id` header, so there is nothing to acknowledge it by.
    #[error("frame has no `ack` or `message-id` header to acknowledge")]
    MissingAckId,
    /// The URL given to [`Connection::connect_url`] cannot be used.
    #[error("invalid broker URL: {0}")]
    InvalidUrl(String),
    /// TLS could not be set up, or a certificate was refused.
    ///
    /// Either a file named in the TLS options is unusable, or the broker's
    /// certificate was not accepted, or the broker did not accept the
    /// client's. Connecting again would end the same way, so on the first
    /// connection this is returned at once rather than retried. Other TLS
    /// failures are [`ConnError::Io`].
    #[error("tls error: {0}")]
    Tls(String),
    /// The server refused to open a WebSocket, or the WebSocket options are
    /// unusable.
    ///
    /// A wrong path, a missing token or a server that does not speak STOMP
    /// over WebSocket ends up here. Asking again would get the same answer,
    /// so on the first connection this is returned at once rather than
    /// retried. An answer that may change, such as 503, is a
    /// [`ConnError::Io`].
    #[error("websocket error: {0}")]
    WebSocket(String),
    /// The HTTP proxy refused to open a tunnel to the broker, or the proxy
    /// options are unusable.
    ///
    /// Missing or wrong proxy credentials (407) and a proxy that forbids the
    /// broker's host or port (403) end up here. Asking again would get the
    /// same answer, so on the first connection this is returned at once
    /// rather than retried. A proxy that cannot be reached, or that answers
    /// 502 or 503 because it cannot reach the broker, is a [`ConnError::Io`].
    #[error("proxy error: {0}")]
    Proxy(String),
}

/// Represents an ERROR frame received from the STOMP server.
///
/// STOMP servers send ERROR frames to indicate protocol violations, authentication
/// failures, or other server-side errors. After sending an ERROR frame, the server
/// typically closes the connection.
///
/// # Example
///
/// ```no_run
/// use iridium_stomp::ReceivedFrame;
///
/// # async fn example(conn: iridium_stomp::Connection) {
/// while let Some(received) = conn.next_frame().await {
///     match received {
///         ReceivedFrame::Frame(frame) => {
///             // Normal message processing
///         }
///         ReceivedFrame::Error(err) => {
///             eprintln!("Server error: {}", err.message);
///             if let Some(body) = &err.body {
///                 eprintln!("Details: {}", body);
///             }
///             break;
///         }
///         // `ReceivedFrame` is non-exhaustive.
///         _ => {}
///     }
/// }
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ServerError {
    /// The error message from the `message` header.
    pub message: String,

    /// The error body, if present. Contains additional error details.
    pub body: Option<String>,

    /// The receipt-id if this error is in response to a specific frame.
    pub receipt_id: Option<String>,

    /// The original ERROR frame for access to additional headers.
    pub frame: Frame,
}

impl ServerError {
    /// Create a `ServerError` from an ERROR frame.
    ///
    /// This is primarily used internally but is public for testing and
    /// advanced use cases where you need to construct a `ServerError` manually.
    pub fn from_frame(frame: Frame) -> Self {
        let message = frame
            .get_header("message")
            .unwrap_or("unknown error")
            .to_string();

        let body = if frame.body.is_empty() {
            None
        } else {
            String::from_utf8(frame.body.clone()).ok()
        };

        let receipt_id = frame.get_header("receipt-id").map(|s| s.to_string());

        Self {
            message,
            body,
            receipt_id,
            frame,
        }
    }
}

impl std::fmt::Display for ServerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "STOMP server error: {}", self.message)?;
        if let Some(body) = &self.body {
            write!(f, " - {}", body)?;
        }
        Ok(())
    }
}

impl std::error::Error for ServerError {}

/// The result of receiving a frame from the server.
///
/// STOMP servers can send either normal frames (MESSAGE, RECEIPT, etc.) or
/// ERROR frames indicating a problem. This enum allows callers to handle
/// both cases with pattern matching.
///
/// # Example
///
/// ```no_run
/// use iridium_stomp::ReceivedFrame;
///
/// # async fn example(conn: iridium_stomp::Connection) {
/// match conn.next_frame().await {
///     Some(ReceivedFrame::Frame(frame)) => {
///         println!("Got frame: {}", frame.command);
///     }
///     Some(ReceivedFrame::Error(err)) => {
///         eprintln!("Server error: {}", err);
///     }
///     // `ReceivedFrame` is non-exhaustive.
///     Some(_) => {}
///     None => {
///         println!("Connection closed");
///     }
/// }
/// # }
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ReceivedFrame {
    /// A normal STOMP frame (MESSAGE, RECEIPT, etc.)
    Frame(Frame),
    /// An ERROR frame from the server
    Error(ServerError),
}

impl ReceivedFrame {
    /// Returns `true` if this is an error frame.
    pub fn is_error(&self) -> bool {
        matches!(self, ReceivedFrame::Error(_))
    }

    /// Returns `true` if this is a normal frame.
    pub fn is_frame(&self) -> bool {
        matches!(self, ReceivedFrame::Frame(_))
    }

    /// Returns the frame if this is a normal frame, or `None` if it's an error.
    pub fn into_frame(self) -> Option<Frame> {
        match self {
            ReceivedFrame::Frame(f) => Some(f),
            ReceivedFrame::Error(_) => None,
        }
    }

    /// Returns the error if this is an error frame, or `None` if it's a normal frame.
    pub fn into_error(self) -> Option<ServerError> {
        match self {
            ReceivedFrame::Frame(_) => None,
            ReceivedFrame::Error(e) => Some(e),
        }
    }
}

/// Subscription acknowledgement modes as defined by STOMP 1.2.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AckMode {
    /// Server considers the message delivered as soon as it is sent (no
    /// explicit acknowledgement required from the client).
    Auto,
    /// Client must send an ACK frame; the ACK is cumulative — it
    /// acknowledges all messages up to and including the specified one.
    Client,
    /// Client must send an ACK frame for each individual message.
    ClientIndividual,
}

impl AckMode {
    fn as_str(&self) -> &'static str {
        match self {
            AckMode::Auto => "auto",
            AckMode::Client => "client",
            AckMode::ClientIndividual => "client-individual",
        }
    }
}

/// Options for customizing the STOMP CONNECT frame.
///
/// Use this struct with `Connection::connect_with_options()` to set custom
/// headers, specify supported STOMP versions, or configure broker-specific
/// options like `client-id` for durable subscriptions.
///
/// # Validation
///
/// This struct performs minimal validation. Values are passed to the broker
/// as-is, and invalid configurations will be rejected by the broker at
/// connection time. Empty strings are technically accepted but may cause
/// broker-specific errors.
///
/// # Custom Headers
///
/// Custom headers added via `header()` cannot override critical STOMP headers
/// (`accept-version`, `host`, `login`, `passcode`, `heart-beat`, `client-id`).
/// Such headers are silently ignored. Use the dedicated builder methods to
/// set these values.
///
/// # Example
///
/// ```ignore
/// use iridium_stomp::{Connection, ConnectOptions};
///
/// let options = ConnectOptions::default()
///     .client_id("my-durable-client")
///     .host("my-vhost")
///     .header("custom-header", "value");
///
/// let conn = Connection::connect_with_options(
///     "localhost:61613",
///     "guest",
///     "guest",
///     Connection::DEFAULT_HEARTBEAT,
///     options,
/// ).await?;
/// ```
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct ConnectOptions {
    /// STOMP version(s) to accept (e.g., "1.2" or "1.0,1.1,1.2").
    /// Defaults to "1.2" if not set.
    pub accept_version: Option<String>,

    /// Client ID for durable subscriptions (required by ActiveMQ, etc.).
    pub client_id: Option<String>,

    /// Virtual host header value. Defaults to "/" if not set.
    pub host: Option<String>,

    /// Additional custom headers to include in the CONNECT frame.
    /// Note: Headers that would override critical STOMP headers are ignored.
    pub headers: Vec<(String, String)>,

    /// Optional channel to receive heartbeat notifications.
    /// When set, the connection will send a `()` on this channel each time
    /// a heartbeat is received from the server.
    pub heartbeat_tx: Option<mpsc::Sender<()>>,

    /// How long `Connection::close` waits for the broker's RECEIPT after it
    /// sends DISCONNECT. Defaults to
    /// [`Connection::DEFAULT_DISCONNECT_TIMEOUT`] if not set.
    pub disconnect_timeout: Option<Duration>,

    /// Upper bound on the initial connect-and-handshake before
    /// [`Connection::connect_with_options`] gives up. When `None` (the
    /// default), an unreachable broker is retried indefinitely with backoff.
    /// When set, the whole operation is bounded and, on expiry, the last
    /// error encountered is returned.
    pub connect_timeout: Option<Duration>,

    /// Largest inbound frame to accept, in bytes. When `None`, the default is
    /// [`crate::parser::DEFAULT_MAX_FRAME_SIZE`] (16 MiB). A frame larger than
    /// this — whether via an oversized `content-length` or a body that never
    /// terminates — is rejected as a `ConnError::Io`, so a malicious or buggy
    /// broker cannot exhaust client memory or panic the decoder.
    pub max_frame_size: Option<usize>,

    /// How long one connection attempt — the TCP connect, any proxy, TLS or
    /// WebSocket handshake, the CONNECT frame and the wait for CONNECTED —
    /// may take before it counts as failed and is retried with backoff.
    /// Applies to the first connection and to every reconnect. Defaults to
    /// [`Connection::DEFAULT_HANDSHAKE_TIMEOUT`] if not set.
    pub handshake_timeout: Option<Duration>,

    /// How long the write of a single frame may take before the connection
    /// is treated as dead and re-established. Defaults to
    /// [`Connection::DEFAULT_WRITE_TIMEOUT`] if not set.
    pub write_timeout: Option<Duration>,

    /// TLS settings for a `stomps://` or `wss://` URL. Only
    /// [`Connection::connect_url`] can use them; without them such a
    /// connection uses the defaults.
    #[cfg(feature = "tls")]
    pub tls: Option<crate::TlsOptions>,

    /// WebSocket settings for a `ws://` or `wss://` URL. Only
    /// [`Connection::connect_url`] can use them; without them such a
    /// connection uses the defaults.
    #[cfg(feature = "ws")]
    pub ws: Option<crate::WsOptions>,

    /// HTTP proxy to reach the broker through. Without one the connection is
    /// made directly.
    pub proxy: Option<crate::ProxyOptions>,
}

impl std::fmt::Debug for ConnectOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("ConnectOptions");
        s.field("accept_version", &self.accept_version)
            .field("client_id", &self.client_id)
            .field("host", &self.host)
            .field("headers", &self.headers)
            .field(
                "heartbeat_tx",
                &self.heartbeat_tx.as_ref().map(|_| "Some(...)"),
            )
            .field("disconnect_timeout", &self.disconnect_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("max_frame_size", &self.max_frame_size)
            .field("handshake_timeout", &self.handshake_timeout)
            .field("write_timeout", &self.write_timeout);
        #[cfg(feature = "tls")]
        s.field("tls", &self.tls);
        #[cfg(feature = "ws")]
        s.field("ws", &self.ws);
        s.field("proxy", &self.proxy);
        s.finish()
    }
}

impl ConnectOptions {
    /// Create a new `ConnectOptions` with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the STOMP version(s) to accept (builder style).
    ///
    /// Examples: "1.2", "1.1,1.2", "1.0,1.1,1.2"
    pub fn accept_version(mut self, version: impl Into<String>) -> Self {
        self.accept_version = Some(version.into());
        self
    }

    /// Set the client ID for durable subscriptions (builder style).
    ///
    /// Required by some brokers (e.g., ActiveMQ) for durable topic subscriptions.
    pub fn client_id(mut self, id: impl Into<String>) -> Self {
        self.client_id = Some(id.into());
        self
    }

    /// Set the virtual host (builder style).
    ///
    /// Defaults to "/" if not set.
    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    /// Add a custom header to the CONNECT frame (builder style).
    pub fn header(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((key.into(), value.into()));
        self
    }

    /// Set how long [`Connection::close`] waits for the broker to confirm the
    /// DISCONNECT (builder style).
    ///
    /// Defaults to [`Connection::DEFAULT_DISCONNECT_TIMEOUT`]. The socket is
    /// torn down when the timeout expires regardless, so this bounds how long a
    /// clean shutdown may take against an unresponsive broker; it does not
    /// decide whether the connection closes.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let options = ConnectOptions::default()
    ///     .disconnect_timeout(Duration::from_secs(2));
    /// ```
    pub fn disconnect_timeout(mut self, timeout: Duration) -> Self {
        self.disconnect_timeout = Some(timeout);
        self
    }

    /// Bound the initial connect and STOMP handshake (builder style).
    ///
    /// By default [`Connection::connect_with_options`] retries an unreachable
    /// broker indefinitely with exponential backoff, which is the right choice
    /// for a long-lived service that should wait for its broker to come up. It
    /// is the wrong choice for a CLI tool or one-shot script pointed at a
    /// misconfigured address: without a bound it hangs forever. Set this to cap
    /// the whole operation.
    ///
    /// When the timeout expires, `connect_with_options` returns the last error
    /// it encountered — a [`ConnError::Io`], or a [`ConnError::Protocol`] such
    /// as a broker that closed the socket mid-handshake — or a synthesized
    /// [`std::io::ErrorKind::TimedOut`] if no attempt had produced one yet. A
    /// `ConnError::ServerRejected` still fails immediately, before the bound is
    /// consulted, because retrying bad credentials is pointless.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let options = ConnectOptions::default()
    ///     .connect_timeout(Duration::from_secs(60));
    /// ```
    pub fn connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    /// Set the largest inbound frame to accept, in bytes (builder style).
    ///
    /// Defaults to [`crate::parser::DEFAULT_MAX_FRAME_SIZE`] (16 MiB). A frame
    /// exceeding this — an oversized `content-length`, or a body that never
    /// terminates — is rejected rather than buffered or allocated, so a
    /// malicious or buggy broker cannot exhaust client memory. Raise it if you
    /// legitimately exchange larger messages.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let options = ConnectOptions::default()
    ///     .max_frame_size(64 * 1024 * 1024);
    /// ```
    pub fn max_frame_size(mut self, max_frame_size: usize) -> Self {
        self.max_frame_size = Some(max_frame_size);
        self
    }

    /// Bound a single connection attempt (builder style).
    ///
    /// One attempt is the TCP connect, any proxy, TLS or WebSocket handshake,
    /// the CONNECT frame and the wait for the broker's CONNECTED. Something
    /// that accepts the connection and then says nothing — a broker that is
    /// still starting, a load balancer with no healthy backend — would otherwise hold the attempt open for good,
    /// and the client would never back off and try again. When the bound
    /// expires the attempt fails with a [`std::io::ErrorKind::TimedOut`]
    /// error and is retried like any other failure.
    ///
    /// Defaults to [`Connection::DEFAULT_HANDSHAKE_TIMEOUT`]. This is per
    /// attempt, on the first connection and on every reconnect;
    /// [`connect_timeout`](Self::connect_timeout) bounds the first connection
    /// as a whole, across attempts.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let options = ConnectOptions::default()
    ///     .handshake_timeout(Duration::from_secs(5));
    /// ```
    pub fn handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = Some(timeout);
        self
    }

    /// Bound the write of a single frame (builder style).
    ///
    /// A broker that stops reading eventually fills the socket's send buffer,
    /// and a write then makes no progress. A frame that has not been written
    /// in full within this time ends the connection, which is then
    /// re-established as after any other drop. The frame being written is
    /// lost; frames still queued behind it are sent on the next connection.
    ///
    /// Defaults to [`Connection::DEFAULT_WRITE_TIMEOUT`]. The bound covers
    /// the whole frame, so raise it if you send frames large enough, over a
    /// link slow enough, that one legitimately takes longer.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let options = ConnectOptions::default()
    ///     .write_timeout(Duration::from_secs(120));
    /// ```
    pub fn write_timeout(mut self, timeout: Duration) -> Self {
        self.write_timeout = Some(timeout);
        self
    }

    /// Reach the broker through an HTTP proxy (builder style).
    ///
    /// Works with every kind of address, and reconnects go through the proxy
    /// too. See [`ProxyOptions`](crate::ProxyOptions).
    pub fn proxy(mut self, proxy: crate::ProxyOptions) -> Self {
        self.proxy = Some(proxy);
        self
    }

    /// Set how a `ws://` or `wss://` connection uses WebSocket (builder
    /// style).
    ///
    /// Only needed to change the defaults. Connecting with these set and any
    /// other kind of address fails.
    #[cfg(feature = "ws")]
    pub fn ws(mut self, ws: crate::WsOptions) -> Self {
        self.ws = Some(ws);
        self
    }

    /// Set how a `stomps://` or `wss://` connection uses TLS (builder style).
    ///
    /// Only needed to change the defaults, which trust the system's
    /// certificate authorities. Connecting with these set and any other kind
    /// of address fails, rather than silently sending the passcode in
    /// the clear.
    #[cfg(feature = "tls")]
    pub fn tls(mut self, tls: crate::TlsOptions) -> Self {
        self.tls = Some(tls);
        self
    }

    /// Set a channel to receive heartbeat notifications (builder style).
    ///
    /// When set, the connection will send a `()` on this channel each time
    /// a heartbeat is received from the server. This is useful for CLI tools
    /// or monitoring applications that want to display heartbeat status.
    ///
    /// # Note
    ///
    /// Notifications are sent using `try_send()` to avoid blocking the
    /// connection's background task. If the channel buffer is full,
    /// notifications will be silently dropped. Use a sufficiently sized
    /// channel buffer (e.g., 16) to avoid missing notifications.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use tokio::sync::mpsc;
    /// use iridium_stomp::ConnectOptions;
    ///
    /// let (tx, mut rx) = mpsc::channel(16);
    /// let options = ConnectOptions::default()
    ///     .heartbeat_notify(tx);
    ///
    /// // In another task:
    /// while rx.recv().await.is_some() {
    ///     println!("Heartbeat received!");
    /// }
    /// ```
    pub fn heartbeat_notify(mut self, tx: mpsc::Sender<()>) -> Self {
        self.heartbeat_tx = Some(tx);
        self
    }
}

/// Parse the STOMP `heart-beat` header value (format: "cx,cy").
///
/// Parameters
/// - `header`: header string from the server or client (for example
///   "10000,10000"). The values represent milliseconds.
///
/// Returns a tuple `(cx, cy)` where each value is the heartbeat interval in
/// milliseconds. Missing or invalid fields default to `0`.
pub fn parse_heartbeat_header(header: &str) -> (u64, u64) {
    let mut parts = header.split(',');
    let cx = parts
        .next()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let cy = parts
        .next()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    (cx, cy)
}

/// Negotiate heartbeat intervals between client and server.
///
/// Parameters
/// - `client_out`: client's desired outgoing heartbeat interval in
///   milliseconds (how often the client will send heartbeats).
/// - `client_in`: client's desired incoming heartbeat interval in
///   milliseconds (how often the client expects to receive heartbeats).
/// - `server_out`: server's advertised outgoing interval in milliseconds.
/// - `server_in`: server's advertised incoming interval in milliseconds.
///
/// Returns `(outgoing, incoming)` where each element is `Some(Duration)` if
/// heartbeats are enabled in that direction, or `None` if disabled. The
/// negotiated interval uses the STOMP rule of taking the maximum of the
/// corresponding client and server values.
pub fn negotiate_heartbeats(
    client_out: u64,
    client_in: u64,
    server_out: u64,
    server_in: u64,
) -> (Option<Duration>, Option<Duration>) {
    let negotiated_out_ms = std::cmp::max(client_out, server_in);
    let negotiated_in_ms = std::cmp::max(client_in, server_out);

    let outgoing = if negotiated_out_ms == 0 {
        None
    } else {
        Some(Duration::from_millis(negotiated_out_ms))
    };
    let incoming = if negotiated_in_ms == 0 {
        None
    } else {
        Some(Duration::from_millis(negotiated_in_ms))
    };
    (outgoing, incoming)
}

/// Extract the destination from an ERROR frame.
///
/// Tries multiple strategies:
/// 1. Check for a `destination` header (some brokers include it)
/// 2. Parse the error message/body for `/topic/...` or `/queue/...` patterns
///
/// Returns `None` if no destination can be identified.
fn extract_destination_from_error(frame: &Frame) -> Option<String> {
    // Strategy 1: Check for destination header
    if let Some(dest) = frame.get_header("destination") {
        return Some(dest.to_string());
    }

    // Strategy 2: Look for destination pattern in message header or body
    let message = frame.get_header("message").unwrap_or("");
    let body = String::from_utf8_lossy(&frame.body);

    // Combine message and body for searching
    let text = format!("{} {}", message, body);

    // Look for /topic/ or /queue/ patterns
    for prefix in ["/topic/", "/queue/"] {
        if let Some(start) = text.find(prefix) {
            // Extract until whitespace, comma, quote, or end of string
            let rest = &text[start..];
            let end = rest
                .find(|c: char| c.is_whitespace() || c == ',' || c == '"' || c == '\'')
                .unwrap_or(rest.len());
            if end > prefix.len() {
                return Some(rest[..end].to_string());
            }
        }
    }

    None
}

/// Extract subscription ID from an ERROR frame message.
///
/// Looks for patterns like "subscription 1" or "subscription sub-1" in the
/// error message or body. Artemis uses this format for subscription errors.
fn extract_subscription_id_from_error(frame: &Frame) -> Option<String> {
    let message = frame.get_header("message").unwrap_or("");
    let body = String::from_utf8_lossy(&frame.body);
    let text = format!("{} {}", message, body);

    // Look for "subscription X" pattern (Artemis format)
    if let Some(idx) = text.to_lowercase().find("subscription ") {
        let rest = &text[idx + 13..]; // "subscription " is 13 chars
        // Extract the subscription ID (could be numeric or alphanumeric like "sub-1")
        let end = rest
            .find(|c: char| c.is_whitespace() || c == ',' || c == '"' || c == '\'')
            .unwrap_or(rest.len());
        if end > 0 {
            return Some(rest[..end].to_string());
        }
    }

    None
}

/// Look up a destination by subscription ID in the subscriptions map.
async fn lookup_destination_by_sub_id(
    sub_id: &str,
    subscriptions: &Arc<Mutex<Subscriptions>>,
) -> Option<String> {
    let map = subscriptions.lock().await;
    for (dest, entries) in map.iter() {
        for entry in entries {
            if entry.id == sub_id {
                return Some(dest.clone());
            }
        }
    }
    None
}

/// Move parked frames into the subscriber's channel, oldest first, until the
/// queue is empty or the channel is full again. Returns `false` when the
/// channel is `Closed`, in which case the entry is dead and whatever is still
/// parked goes with it.
fn drain_overflow(entry: &mut SubscriptionEntry) -> bool {
    while let Some(parked) = entry.overflow.queue.pop_front() {
        match entry.sender.try_send(parked) {
            Ok(()) => {}
            Err(mpsc::error::TrySendError::Full(parked)) => {
                entry.overflow.queue.push_front(parked);
                break;
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                entry.overflow.queue.clear();
                return false;
            }
        }
    }
    if entry.overflow.queue.is_empty() {
        entry.overflow.reset_warnings();
    }
    true
}

/// Park a frame for a subscriber whose channel is full, logging the start of
/// a parking episode and each doubling of the queue depth after that. Returns
/// `false`, parking nothing, when the queue is already at its limit.
fn park(entry: &mut SubscriptionEntry, destination: &str, frame: Frame) -> bool {
    if entry.overflow.queue.len() >= entry.overflow.limit {
        tracing::error!(
            destination = %destination,
            subscription_id = %entry.id,
            ack = entry.ack.as_str(),
            limit = entry.overflow.limit,
            "subscription overflow limit exceeded; failing the subscription",
        );
        return false;
    }
    entry.overflow.queue.push_back(frame);
    let depth = entry.overflow.queue.len();
    if !entry.overflow.warned {
        entry.overflow.warned = true;
        entry.overflow.warn_at = entry.overflow.capacity;
        tracing::warn!(
            destination = %destination,
            subscription_id = %entry.id,
            queue_depth = depth,
            "subscription channel full; parking messages until the consumer catches up",
        );
    } else if depth >= entry.overflow.warn_at {
        tracing::warn!(
            destination = %destination,
            subscription_id = %entry.id,
            queue_depth = depth,
            limit = entry.overflow.limit,
            "subscription is falling further behind",
        );
    }
    while entry.overflow.warn_at <= depth {
        entry.overflow.warn_at *= 2;
    }
    true
}

/// Deliver a MESSAGE frame to one subscriber and report what became of it;
/// the entry is kept only on `Delivery::Taken`.
///
/// The distinction the two delivery paths previously got wrong: a `Full`
/// channel is a slow-but-live consumer — keep the subscription, and park the
/// message in the entry's overflow queue until the consumer catches up — while
/// a `Closed` channel means the receiving `Subscription` was dropped, so the
/// entry is dead and must be pruned. Reporting `Closed` only then gives
/// both paths one consistent rule and is the backstop that reaps a dropped
/// subscription whose `Drop` could not take the registry lock.
///
/// Parking is bounded: a frame that finds the overflow queue at its limit is
/// discarded and reported as `Overflowed`, and the caller fails the
/// subscription.
///
/// Order is preserved: anything already parked is offered to the channel
/// first, and while any of it remains the new frame joins the back of the
/// queue rather than overtaking it. Nothing here awaits, so a slow consumer
/// cannot stall the I/O loop.
fn deliver_and_keep(entry: &mut SubscriptionEntry, destination: &str, frame: &Frame) -> Delivery {
    if !drain_overflow(entry) {
        return Delivery::Closed;
    }
    let parked = if entry.overflow.queue.is_empty() {
        match entry.sender.try_send(frame.clone()) {
            Ok(()) => return Delivery::Taken,
            Err(mpsc::error::TrySendError::Full(parked)) => parked,
            Err(mpsc::error::TrySendError::Closed(_)) => return Delivery::Closed,
        }
    } else {
        frame.clone()
    };
    if park(entry, destination, parked) {
        Delivery::Taken
    } else {
        Delivery::Overflowed
    }
}

/// Resolve to the id of a parked subscription whose channel has room again,
/// or whose receiver is gone. Pends forever when nothing is parked.
///
/// The permit is released straight away: the I/O loop is the only sender, so
/// the capacity it proves is still there when the loop drains under the
/// registry lock.
async fn parked_capacity(parked: &[(String, mpsc::Sender<Frame>)]) -> String {
    if parked.is_empty() {
        return future::pending().await;
    }
    let waits = parked.iter().map(|(id, sender)| {
        Box::pin(async move {
            let _ = sender.reserve().await;
            id.clone()
        })
    });
    future::select_all(waits).await.0
}

/// Drop wake-list items whose subscription no longer has anything parked or is
/// no longer registered. Entries leave the registry from outside the I/O loop
/// too (`unsubscribe`, a dropped `Subscription`), and a wake-list item whose
/// channel stays full would otherwise never resolve, holding its sender — and
/// so the channel — open for the life of the task.
fn prune_parked(parked: &mut Vec<(String, mpsc::Sender<Frame>)>, map: &Subscriptions) {
    parked.retain(|(id, _)| {
        map.values()
            .flatten()
            .any(|entry| entry.id == *id && !entry.overflow.queue.is_empty())
    });
}

/// Forward a frame to the connection-wide inbound channel without awaiting.
/// A slow or absent `next_frame()` reader costs frames, never the I/O loop.
fn forward_inbound(in_tx: &mpsc::Sender<Frame>, frame: Frame) {
    if let Err(mpsc::error::TrySendError::Full(frame)) = in_tx.try_send(frame) {
        tracing::warn!(
            command = %frame.command,
            destination = frame.get_header("destination").unwrap_or(""),
            message_id = frame.get_header("message-id").unwrap_or(""),
            "inbound channel full (next_frame() is not being read); dropping frame",
        );
    }
}

/// Settle the `ReceiptHandle` waiting on `frame`'s `receipt-id`, if one is.
/// The outcome is built only when there is a handle to give it to, so an
/// ERROR naming no awaited receipt is not cloned for nothing.
async fn settle_receipt(
    pending_receipts: &Mutex<PendingReceipts>,
    frame: &Frame,
    outcome: impl FnOnce() -> ReceiptOutcome,
) {
    let Some(receipt_id) = frame.get_header("receipt-id") else {
        return;
    };
    let waiter = pending_receipts.lock().await.remove(receipt_id);
    if let Some(tx) = waiter {
        // The handle may have been dropped, or timed out, meanwhile.
        let _ = tx.send(outcome());
    }
}

/// What the background task needs to make a connection, the first one and
/// every one after it.
struct ConnectParams {
    target: Target,
    accept_version: String,
    host: String,
    login: String,
    passcode: String,
    client_hb: String,
    client_id: Option<String>,
    custom_headers: Vec<(String, String)>,
    max_frame_size: usize,
    handshake_timeout: Duration,
}

/// The transport once the STOMP handshake is done, with the negotiated
/// heartbeat intervals: (framed, send interval, receive interval).
type Established = (
    Framed<BoxedStream, StompCodec>,
    Option<Duration>,
    Option<Duration>,
);

/// The instant `after` from now, or `None` when there is no interval or the
/// sum is out of range (a broker may advertise any heart-beat it likes), in
/// which case nothing is scheduled.
fn deadline_after(after: Option<Duration>) -> Option<tokio::time::Instant> {
    tokio::time::Instant::now().checked_add(after?)
}

/// Resolve at `deadline`; pend forever when there is none.
async fn until(deadline: Option<tokio::time::Instant>) {
    match deadline {
        Some(at) => tokio::time::sleep_until(at).await,
        None => future::pending().await,
    }
}

/// Decide whether the queued SUBSCRIBE for `id` is still to be written on
/// connection `session`, and record that it has been if so. It is not when
/// the subscription is gone (unsubscribed before the frame was reached) or
/// when the replay after a reconnect has already subscribed it on this
/// connection.
async fn settle_subscribe(subscriptions: &Mutex<Subscriptions>, id: &str, session: u64) -> bool {
    let mut map = subscriptions.lock().await;
    match map.values_mut().flatten().find(|entry| entry.id == id) {
        Some(entry) if entry.sent_on.get() != Some(session) => {
            entry.sent_on.set(session);
            true
        }
        Some(_) => {
            tracing::debug!(
                subscription_id = id,
                "subscription was replayed on this connection; not sending its queued SUBSCRIBE",
            );
            false
        }
        None => {
            tracing::debug!(
                subscription_id = id,
                "subscription is gone; not sending its queued SUBSCRIBE",
            );
            false
        }
    }
}

/// Decide whether the queued UNSUBSCRIBE for `id` is to be written on
/// connection `session`: only if that is the connection its SUBSCRIBE went
/// out on.
///
/// `sent_on` is the subscription's own record, shared with its entry, so it
/// is current whoever removed the entry and whenever: the caller, the I/O
/// loop pruning a closed receiver, or nobody yet.
///
/// The last case is a dropped `Subscription` that could not take the registry
/// lock. Its entry, if still registered under `id`, is removed here and ended
/// as `Unsubscribed`. Left in place it would be replayed after the next
/// reconnect.
async fn settle_unsubscribe(
    subscriptions: &Mutex<Subscriptions>,
    id: &str,
    sent_on: &SentOn,
    session: u64,
) -> bool {
    {
        let mut map = subscriptions.lock().await;
        for vec in map.values_mut() {
            vec.retain(|entry| {
                if entry.id != id {
                    return true;
                }
                end_subscription(entry, SubscriptionEnd::Unsubscribed);
                false
            });
        }
        map.retain(|_, vec| !vec.is_empty());
    }
    if sent_on.take(session) {
        return true;
    }
    tracing::debug!(
        subscription_id = id,
        "subscription is not this connection's to withdraw (never made on it, or withdrawn already); not sending its UNSUBSCRIBE",
    );
    false
}

/// Close the transport, without waiting on a broker that has stopped reading.
/// Over TLS closing is itself a write (`close_notify`), which a full socket
/// buffer would hold up for good. The socket is dropped right after this, so
/// giving up costs only the goodbye.
async fn close_transport<S>(sink: &mut S)
where
    S: futures::Sink<StompItem, Error = std::io::Error> + Unpin,
{
    let _ = tokio::time::timeout(Duration::from_secs(1), sink.close()).await;
}

/// How a write to the broker ended.
enum Written {
    /// The item is on the wire.
    Done,
    /// The write failed, or did not finish within the write timeout. The
    /// connection is to be dropped.
    Failed,
    /// `close()` was called while the write was in progress.
    Shutdown,
}

/// Write one item, giving up when `limit` has passed or shutdown is
/// signalled. Without the bound a broker that stops reading would hold the
/// I/O loop in this write for good, and with it the heartbeat watchdog and
/// the shutdown signal (#133).
async fn write_item<S>(
    sink: &mut S,
    item: StompItem,
    limit: Duration,
    shutdown: &mut broadcast::Receiver<()>,
) -> Written
where
    S: futures::Sink<StompItem, Error = std::io::Error> + Unpin,
{
    tokio::select! {
        biased;
        _ = shutdown.recv() => Written::Shutdown,
        sent = tokio::time::timeout(limit, sink.send(item)) => match sent {
            Ok(Ok(())) => Written::Done,
            Ok(Err(e)) => {
                tracing::debug!(error = %e, "write to broker failed");
                Written::Failed
            }
            Err(_) => {
                tracing::warn!(
                    timeout_ms = limit.as_millis() as u64,
                    "write to broker stalled; dropping the connection",
                );
                Written::Failed
            }
        },
    }
}

/// High-level connection object that manages a single TCP/STOMP connection.
///
/// The `Connection` spawns a background task that maintains the TCP transport,
/// sends/receives STOMP frames using `StompCodec`, negotiates heartbeats, and
/// performs simple reconnect logic with exponential backoff.
#[derive(Clone)]
pub struct Connection {
    outbound_tx: mpsc::Sender<Outbound>,
    /// The inbound receiver is shared behind a mutex so the `Connection`
    /// handle may be cloned and callers can call `next_frame` concurrently.
    inbound_rx: Arc<Mutex<mpsc::Receiver<Frame>>>,
    shutdown_tx: broadcast::Sender<()>,
    /// Map of destination -> list of (subscription id, sender) for dispatching
    /// inbound MESSAGE frames to subscribers.
    ///
    /// Lock rule: never hold this and `pending` at the same time. Read what
    /// you need, release, then take the other (#124).
    subscriptions: Arc<Mutex<Subscriptions>>,
    /// Monotonic counter used to allocate subscription ids.
    sub_id_counter: Arc<AtomicU64>,
    /// Pending messages awaiting ACK/NACK from the application.
    ///
    /// Organized by subscription id. For `client` ack mode the ACK is
    /// cumulative: acknowledging message `M` for subscription `S` acknowledges
    /// all messages previously delivered for `S` up to and including `M`.
    /// For `client-individual` the ACK/NACK applies only to the single
    /// message.
    ///
    /// Lock rule: never hold this and `subscriptions` at the same time.
    pending: Arc<Mutex<PendingMap>>,
    /// Pending receipt confirmations.
    ///
    /// When a frame is sent with a `receipt` header, the receipt-id is stored
    /// here with a oneshot sender. When the server responds with a RECEIPT
    /// frame, the sender is notified.
    pending_receipts: Arc<Mutex<PendingReceipts>>,
    /// How long `close` waits for the broker's RECEIPT after DISCONNECT.
    disconnect_timeout: Duration,
}

/// A pending receipt confirmation for a frame sent with
/// [`Connection::send_frame_with_receipt`].
///
/// The handle owns the receiving half of the confirmation channel from the
/// moment the frame is queued for sending. A RECEIPT that arrives before
/// [`wait`](ReceiptHandle::wait) is called is therefore buffered in the channel
/// rather than dropped, so the confirmation cannot be lost to a fast broker.
///
/// Handles are independent, so several frames may be sent before any of them is
/// awaited:
///
/// ```ignore
/// let mut handles = Vec::new();
/// for order in orders {
///     handles.push(conn.send_frame_with_receipt(order).await?);
/// }
/// for handle in handles {
///     handle.wait(Duration::from_secs(5)).await?;
/// }
/// ```
#[derive(Debug)]
pub struct ReceiptHandle {
    /// The client-generated receipt id carried by the sent frame.
    receipt_id: String,
    /// Resolves when the broker answers with RECEIPT or a matching ERROR.
    rx: oneshot::Receiver<ReceiptOutcome>,
    /// Shared registry, used to deregister this receipt if the wait times out.
    pending_receipts: Arc<Mutex<PendingReceipts>>,
}

impl ReceiptHandle {
    /// The receipt id the client generated for this frame.
    ///
    /// This is the value sent in the frame's `receipt` header and echoed by the
    /// broker in the `receipt-id` header of its response.
    pub fn receipt_id(&self) -> &str {
        &self.receipt_id
    }

    /// Wait for the broker to confirm the frame.
    ///
    /// # Parameters
    /// - `timeout`: maximum time to wait for the broker's response.
    ///
    /// # Returns
    /// `Ok(())` if the broker sent a RECEIPT, `Err(ConnError::FrameRejected)`
    /// if it answered with an ERROR carrying this receipt id, or
    /// `Err(ConnError::ReceiptTimeout)` if the timeout expired first.
    pub async fn wait(self, timeout: Duration) -> Result<(), ConnError> {
        let ReceiptHandle {
            receipt_id,
            rx,
            pending_receipts,
        } = self;

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(outcome)) => outcome.map_err(ConnError::FrameRejected),
            Ok(Err(_)) => {
                // Sender dropped without a response - connection likely gone.
                Err(ConnError::Protocol(
                    "receipt channel closed unexpectedly".into(),
                ))
            }
            Err(_) => {
                let mut receipts = pending_receipts.lock().await;
                receipts.remove(&receipt_id);
                Err(ConnError::ReceiptTimeout(receipt_id))
            }
        }
    }
}

impl Connection {
    /// Heartbeat value that disables heartbeats entirely.
    ///
    /// Use this when you don't want the client or server to send heartbeats.
    /// Note that some brokers may still require heartbeats for long-lived connections.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let conn = Connection::connect(
    ///     "localhost:61613",
    ///     "guest",
    ///     "guest",
    ///     Connection::NO_HEARTBEAT,
    /// ).await?;
    /// ```
    pub const NO_HEARTBEAT: &'static str = "0,0";

    /// Default heartbeat value: 10 seconds for both send and receive.
    ///
    /// This is a reasonable default for most applications. The actual heartbeat
    /// interval will be negotiated with the server (taking the maximum of client
    /// and server preferences).
    ///
    /// # Example
    ///
    /// ```ignore
    /// let conn = Connection::connect(
    ///     "localhost:61613",
    ///     "guest",
    ///     "guest",
    ///     Connection::DEFAULT_HEARTBEAT,
    /// ).await?;
    /// ```
    pub const DEFAULT_HEARTBEAT: &'static str = "10000,10000";

    /// How long [`close`](Connection::close) waits for the broker to confirm the
    /// DISCONNECT before giving up and tearing the socket down anyway.
    ///
    /// Override per connection with
    /// [`ConnectOptions::disconnect_timeout`].
    pub const DEFAULT_DISCONNECT_TIMEOUT: Duration = Duration::from_secs(5);

    /// How long one connection attempt (TCP connect, CONNECT, CONNECTED) may
    /// take before it is abandoned and retried.
    ///
    /// Override per connection with [`ConnectOptions::handshake_timeout`].
    pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);

    /// How long the write of one frame may take before the connection is
    /// treated as dead.
    ///
    /// Override per connection with [`ConnectOptions::write_timeout`].
    pub const DEFAULT_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

    /// Establish a connection to the STOMP server at `addr` with the given
    /// credentials and heartbeat header string (e.g. "10000,10000").
    ///
    /// This is a convenience wrapper around `connect_with_options()` that uses
    /// default options (STOMP 1.2, host="/", no client-id).
    ///
    /// If the broker is unreachable, this method retries with exponential
    /// backoff (1s → 2s → 4s → … → 30s cap). Authentication errors
    /// (`ConnError::ServerRejected`) fail immediately. See
    /// [`connect_with_options`](Self::connect_with_options) for full details.
    ///
    /// Parameters
    /// - `addr`: TCP address (host:port) of the STOMP server.
    /// - `login`: login username for STOMP `CONNECT`.
    /// - `passcode`: passcode for STOMP `CONNECT`.
    /// - `client_hb`: client's `heart-beat` header value ("cx,cy" in
    ///   milliseconds) that will be sent in the `CONNECT` frame.
    ///
    /// Returns a `Connection` which provides `send`, `send_frame`,
    /// `next_frame`, and `close` helpers. The detailed connection handling
    /// (I/O, heartbeats, reconnects) runs on a background task spawned by
    /// this method.
    pub async fn connect(
        addr: &str,
        login: &str,
        passcode: &str,
        client_hb: &str,
    ) -> Result<Self, ConnError> {
        Self::connect_with_options(addr, login, passcode, client_hb, ConnectOptions::default())
            .await
    }

    /// Establish a connection to the STOMP server with custom options.
    ///
    /// Use this method when you need to set a custom `client-id` (for durable
    /// subscriptions), specify a virtual host, negotiate different STOMP
    /// versions, or add custom CONNECT headers.
    ///
    /// Parameters
    /// - `addr`: TCP address (host:port) of the STOMP server.
    /// - `login`: login username for STOMP `CONNECT`.
    /// - `passcode`: passcode for STOMP `CONNECT`.
    /// - `client_hb`: client's `heart-beat` header value ("cx,cy" in
    ///   milliseconds) that will be sent in the `CONNECT` frame.
    /// - `options`: custom connection options (version, host, client-id, etc.).
    ///
    /// # Connection Behavior
    ///
    /// If the broker is unreachable, the method retries with exponential
    /// backoff (1s → 2s → 4s → … → 30s cap) — the same strategy used for
    /// reconnection after a connection drop. This means your application can
    /// start before the broker is available and will connect once it comes up.
    ///
    /// This retry is unbounded by default. Set
    /// [`ConnectOptions::connect_timeout`] to cap it — useful for CLI tools and
    /// one-shot scripts that must not hang forever on a misconfigured address.
    ///
    /// # Errors
    ///
    /// Returns an error immediately (no retry) if:
    /// - The server rejects the connection, e.g., due to invalid credentials
    ///   (`ConnError::ServerRejected`)
    /// - A proxy is set, and refuses to open a tunnel or cannot be used
    ///   (`ConnError::Proxy`)
    ///
    /// All other errors (TCP refused, connection closed mid-handshake, I/O
    /// failures) are retried with backoff. So is an attempt that gets no
    /// CONNECTED within [`ConnectOptions::handshake_timeout`].
    ///
    /// # Example
    ///
    /// ```ignore
    /// use iridium_stomp::{Connection, ConnectOptions};
    ///
    /// // Connect with a client-id for durable subscriptions
    /// let options = ConnectOptions::default()
    ///     .client_id("my-app-instance-1");
    ///
    /// let conn = Connection::connect_with_options(
    ///     "localhost:61613",
    ///     "guest",
    ///     "guest",
    ///     Connection::DEFAULT_HEARTBEAT,
    ///     options,
    /// ).await?;
    /// ```
    pub async fn connect_with_options(
        addr: &str,
        login: &str,
        passcode: &str,
        client_hb: &str,
        options: ConnectOptions,
    ) -> Result<Self, ConnError> {
        #[cfg(feature = "tls")]
        if options.tls.is_some() {
            return Err(Self::unused_tls_options());
        }
        #[cfg(feature = "ws")]
        if options.ws.is_some() {
            return Err(Self::unused_ws_options());
        }
        let target = Target {
            addr: addr.to_string(),
            proxy: Self::prepare_proxy(&options, addr)?,
            #[cfg(feature = "tls")]
            tls: None,
            #[cfg(feature = "ws")]
            ws: None,
        };
        Self::connect_to(target, login, passcode, client_hb, options).await
    }

    /// Establish a connection to the broker at `url`, whose scheme picks the
    /// transport.
    ///
    /// | URL | Transport | Default port |
    /// |-----|-----------|--------------|
    /// | `stomp://host[:port]` | plain TCP | 61613 |
    /// | `stomps://host[:port]` | TLS (needs the `tls` feature) | 61614 |
    /// | `ws://host[:port][/path]` | WebSocket (needs `ws`) | 80 |
    /// | `wss://host[:port][/path]` | WebSocket over TLS (needs `ws` and `tls`) | 443 |
    ///
    /// An IPv6 address goes in brackets: `stomps://[::1]:61614`. Credentials
    /// in the URL are refused; pass them as `login` and `passcode`. The host
    /// in the URL is not sent as the STOMP `host` header, which names a
    /// virtual host; set that with [`ConnectOptions::host`].
    ///
    /// Brokers differ in what they accept over WebSocket, binary bodies in
    /// particular; `docs/websocket.md` in the repository says how.
    ///
    /// Everything else, including retries and reconnection, is as for
    /// [`connect_with_options`](Self::connect_with_options). A reconnect uses
    /// the same transport.
    ///
    /// # Errors
    ///
    /// As for `connect_with_options`, and also immediately, without a retry:
    /// - [`ConnError::InvalidUrl`] if the URL cannot be used
    /// - [`ConnError::Tls`] if TLS cannot be set up, or a certificate is
    ///   refused by either side
    /// - [`ConnError::WebSocket`] if the server refuses to open a WebSocket
    ///
    /// # Example
    ///
    /// ```no_run
    /// use iridium_stomp::{ConnectOptions, Connection};
    ///
    /// # async fn example() -> Result<(), iridium_stomp::ConnError> {
    /// let conn = Connection::connect_url(
    ///     "stomps://broker.example.com",
    ///     "user",
    ///     "passcode",
    ///     Connection::DEFAULT_HEARTBEAT,
    ///     ConnectOptions::new(),
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn connect_url(
        url: &str,
        login: &str,
        passcode: &str,
        client_hb: &str,
        options: ConnectOptions,
    ) -> Result<Self, ConnError> {
        let url = BrokerUrl::parse(url)?;
        #[cfg(not(feature = "tls"))]
        if url.tls {
            return Err(ConnError::InvalidUrl(
                "stomps:// and wss:// need iridium-stomp built with its `tls` feature".into(),
            ));
        }
        #[cfg(not(feature = "ws"))]
        if url.ws_path.is_some() {
            return Err(ConnError::InvalidUrl(
                "ws:// and wss:// need iridium-stomp built with its `ws` feature".into(),
            ));
        }
        #[cfg_attr(not(feature = "tls"), allow(unused_mut))]
        let mut options = options;
        let proxy = Self::prepare_proxy(&options, &url.addr())?;

        #[cfg(feature = "ws")]
        let ws = match (&url.ws_path, options.ws.take()) {
            (Some(path), ws) => Some(crate::ws::WsClient::new(
                ws.unwrap_or_default(),
                url.tls,
                &url.addr(),
                path,
                options.max_frame_size.unwrap_or(DEFAULT_MAX_FRAME_SIZE),
            )?),
            (None, Some(_)) => return Err(Self::unused_ws_options()),
            (None, None) => None,
        };
        #[cfg(feature = "tls")]
        let tls = match (url.tls, options.tls.take()) {
            (true, tls) => {
                let tls = tls.unwrap_or_default();
                Some(Self::prepare_tls(tls, &url.host, &mut options.connect_timeout).await?)
            }
            (false, Some(_)) => return Err(Self::unused_tls_options()),
            (false, None) => None,
        };

        let target = Target {
            addr: url.addr(),
            proxy,
            #[cfg(feature = "tls")]
            tls,
            #[cfg(feature = "ws")]
            ws,
        };
        Self::connect_to(target, login, passcode, client_hb, options).await
    }

    fn prepare_proxy(
        options: &ConnectOptions,
        broker: &str,
    ) -> Result<Option<crate::proxy::ProxyClient>, ConnError> {
        let proxy = options.proxy.clone();
        proxy
            .map(|proxy| crate::proxy::ProxyClient::new(proxy, broker))
            .transpose()
    }

    #[cfg(feature = "tls")]
    fn unused_tls_options() -> ConnError {
        ConnError::Tls("TLS options need a stomps:// or wss:// URL, given to connect_url".into())
    }

    #[cfg(feature = "ws")]
    fn unused_ws_options() -> ConnError {
        ConnError::WebSocket(
            "WebSocket options need a ws:// or wss:// URL, given to connect_url".into(),
        )
    }

    /// Read what TLS needs. That counts against `connect_timeout`, which is
    /// left holding what remains of it, to bound the connecting.
    #[cfg(feature = "tls")]
    async fn prepare_tls(
        tls: crate::TlsOptions,
        host: &str,
        connect_timeout: &mut Option<Duration>,
    ) -> Result<crate::tls::TlsClient, ConnError> {
        let preparing = crate::tls::TlsClient::new(tls, host);
        let Some(limit) = *connect_timeout else {
            return preparing.await;
        };
        let start = tokio::time::Instant::now();
        let tls = tokio::time::timeout(limit, preparing).await.map_err(|_| {
            ConnError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("reading TLS certificates took longer than {limit:?}"),
            ))
        })??;
        *connect_timeout = Some(limit.saturating_sub(start.elapsed()));
        Ok(tls)
    }

    /// Connect to `target` and start the background task. What the public
    /// constructors come down to.
    async fn connect_to(
        target: Target,
        login: &str,
        passcode: &str,
        client_hb: &str,
        options: ConnectOptions,
    ) -> Result<Self, ConnError> {
        let (out_tx, mut out_rx) = mpsc::channel::<Outbound>(32);
        let (in_tx, in_rx) = mpsc::channel::<Frame>(32);
        let subscriptions: Arc<Mutex<Subscriptions>> = Arc::new(Mutex::new(HashMap::new()));
        let sub_id_counter = Arc::new(AtomicU64::new(1));
        let (shutdown_tx, _) = broadcast::channel::<()>(1);
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));
        let pending_clone = pending.clone();
        let pending_receipts: Arc<Mutex<PendingReceipts>> = Arc::new(Mutex::new(HashMap::new()));
        let pending_receipts_clone = pending_receipts.clone();

        let heartbeat_notify_tx = options.heartbeat_tx;
        let connect_timeout = options.connect_timeout;
        let write_timeout = options.write_timeout.unwrap_or(Self::DEFAULT_WRITE_TIMEOUT);
        // Owned by the background task once the first connection is made.
        let params = ConnectParams {
            target,
            accept_version: options.accept_version.unwrap_or_else(|| "1.2".to_string()),
            host: options.host.unwrap_or_else(|| "/".to_string()),
            login: login.to_string(),
            passcode: passcode.to_string(),
            client_hb: client_hb.to_string(),
            client_id: options.client_id,
            custom_headers: options.headers,
            max_frame_size: options.max_frame_size.unwrap_or(DEFAULT_MAX_FRAME_SIZE),
            handshake_timeout: options
                .handshake_timeout
                .unwrap_or(Self::DEFAULT_HANDSHAKE_TIMEOUT),
        };

        // Perform initial connection and STOMP handshake before spawning
        // background task. Retries with exponential backoff on I/O and
        // protocol errors (broker unreachable, silent, or crashing
        // mid-handshake) using the same strategy as reconnection. Only
        // ServerRejected (authentication failure), Tls (a certificate
        // refused), WebSocket (the upgrade refused) and Proxy (the tunnel
        // refused) fail immediately.
        //
        // `last_err` remembers the most recent failure so that, if a
        // `connect_timeout` bound elapses, the caller gets that error rather
        // than a bare "timed out". It is written by the retry arm and read
        // only after the attempt future below has been dropped.
        let mut backoff_secs: u64 = 1;
        let mut last_err: Option<ConnError> = None;
        let attempt = async {
            loop {
                match Self::establish(&params).await {
                    Ok(established) => {
                        tracing::info!(addr = %params.target.addr, "connected to broker");
                        return Ok::<_, ConnError>(established);
                    }
                    // Auth, certificate, upgrade and proxy errors fail immediately — bad
                    // config should not be retried
                    Err(
                        e @ (ConnError::ServerRejected(_)
                        | ConnError::Tls(_)
                        | ConnError::WebSocket(_)
                        | ConnError::Proxy(_)),
                    ) => {
                        return Err(e);
                    }
                    Err(e) => {
                        tracing::warn!(
                            addr = %params.target.addr,
                            error = %e,
                            backoff_secs,
                            "initial connect failed, retrying in {}s",
                            backoff_secs,
                        );
                        last_err = Some(e);
                        tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                        backoff_secs = (backoff_secs * 2).min(30);
                        continue;
                    }
                }
            }
        };

        let (framed, send_interval, recv_interval) = match connect_timeout {
            Some(timeout) => match tokio::time::timeout(timeout, attempt).await {
                Ok(result) => result?,
                Err(_elapsed) => {
                    // The bound elapsed. Hand back the last error seen, or
                    // synthesize a timeout if the very first attempt was still
                    // in flight and had not recorded one yet.
                    return Err(last_err.unwrap_or_else(|| {
                        ConnError::Io(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            format!(
                                "connect to {} timed out after {:?}",
                                params.target.addr, timeout
                            ),
                        ))
                    }));
                }
            },
            None => attempt.await?,
        };

        // Now spawn background task for ongoing I/O and reconnection.
        //
        // Subscribe before spawning, and keep the one receiver for the task's
        // whole life. A broadcast drops a message when nobody is subscribed and
        // delivers only to receivers that existed when it was sent, so
        // subscribing inside the task would lose a shutdown signalled before the
        // task is first polled, and re-subscribing per iteration would discard
        // one that arrived during the reconnect backoff.
        let mut shutdown_sub = shutdown_tx.subscribe();
        let subscriptions_clone = subscriptions.clone();

        tokio::spawn(async move {
            let mut backoff_secs: u64 = 1;

            // Use the already-established connection for the first iteration
            let mut current_framed = Some(framed);
            let mut current_send_interval = send_interval;
            let mut current_recv_interval = recv_interval;
            // Which connection this is, from 0 for the one `connect` made.
            // Stamped on each pending message, and checked against the
            // session an ACK or NACK was issued for before it is written.
            let mut session: u64 = 0;
            // Track subscription errors across reconnections. If a subscription
            // receives too many consecutive errors, we remove it to prevent
            // error loops (e.g., Artemis sending repeated permission errors).
            let mut subscription_errors: HashMap<String, u32> = HashMap::new();
            // Track subscription IDs that have been abandoned so we can ignore
            // subsequent errors for them.
            let mut abandoned_sub_ids: std::collections::HashSet<String> =
                std::collections::HashSet::new();
            const SUBSCRIPTION_ERROR_THRESHOLD: u32 = 3;
            // Subscription ids failed for exceeding their overflow limit. The
            // broker keeps sending until it has processed the UNSUBSCRIBE, and
            // those MESSAGEs are dropped rather than flooding `next_frame()`.
            let mut overflowed_sub_ids: std::collections::HashSet<String> =
                std::collections::HashSet::new();
            // Subscriptions with frames parked in their overflow queue, by id,
            // each with a sender to wait on for capacity. Only a wake list: the
            // queues themselves live on the entries in `subscriptions`, and the
            // list is pruned against that registry (`prune_parked`) before
            // every wait so a removed subscription does not linger here.
            let mut parked: Vec<(String, mpsc::Sender<Frame>)> = Vec::new();

            'task: loop {
                // Check for shutdown before attempting connection
                tokio::select! {
                    biased;
                    _ = shutdown_sub.recv() => break,
                    _ = future::ready(()) => {},
                }

                // Either use existing connection or establish new one (reconnect).
                // Only a new one needs the subscriptions replayed: on the
                // connection `connect` made, the caller has not subscribed yet.
                let (framed, just_reconnected) = if let Some(f) = current_framed.take() {
                    (f, false)
                } else {
                    // Reconnection attempt. Bounded by the handshake timeout
                    // inside `establish`, and raced against shutdown as a
                    // whole: a broker that accepts the connection and never
                    // answers must not hold up the next attempt, or a
                    // close() (#134).
                    let attempt = tokio::select! {
                        biased;
                        _ = shutdown_sub.recv() => break,
                        attempt = Self::establish(&params) => attempt,
                    };
                    match attempt {
                        Ok((framed, si, ri)) => {
                            tracing::info!(addr = %params.target.addr, "reconnected to broker");
                            current_send_interval = si;
                            current_recv_interval = ri;
                            (framed, true)
                        }
                        Err(e) => {
                            tracing::warn!(
                                addr = %params.target.addr,
                                error = %e,
                                backoff_secs,
                                "reconnect failed, retrying in {}s",
                                backoff_secs,
                            );
                            tokio::select! {
                                biased;
                                // A close() during the backoff must not wait it out.
                                _ = shutdown_sub.recv() => break,
                                _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                            }
                            backoff_secs = (backoff_secs * 2).min(30);
                            continue;
                        }
                    }
                };

                let (send_interval, recv_interval) = (current_send_interval, current_recv_interval);

                // Heartbeat timing, on the monotonic clock. `hb_due` is when
                // the next heartbeat must go out: one send interval after the
                // last write, and every write moves it (#135). `rx_dead` is
                // when the broker is given up on: two receive intervals after
                // the last thing received. Only receiving moves it, so a
                // client that keeps writing still notices a silent broker
                // (#132).
                let rx_grace = recv_interval.and_then(|d| d.checked_mul(2));
                let mut hb_due = deadline_after(send_interval);
                let mut rx_dead = deadline_after(rx_grace);
                // An inbound item read ahead of its turn by the receive
                // deadline's check below, for the read branch to take next.
                let mut read_ahead = None;
                // Cleared when a resubscribe cannot be written: the
                // connection is no good and is dropped before it is used.
                let mut usable = true;

                let (mut sink, mut stream) = framed.split();
                let in_tx = in_tx.clone();
                let subscriptions = subscriptions_clone.clone();

                // The same goes for parked frames. In the client ack modes the
                // broker redelivers what was never acknowledged, and an ack for
                // the old copy would name a message this session does not
                // know, so discard them. In `auto` mode the broker considers
                // them delivered and will not send them again, so keep them.
                {
                    let mut map = subscriptions.lock().await;
                    for entry in map.values_mut().flatten() {
                        if entry.ack != AckMode::Auto && !entry.overflow.queue.is_empty() {
                            entry.overflow.queue.clear();
                            entry.overflow.reset_warnings();
                        }
                    }
                    prune_parked(&mut parked, &map);
                }

                // Resubscribe any existing subscriptions after reconnect.
                // We snapshot the subscription entries while holding the lock
                // and then issue SUBSCRIBE frames using the sink.
                if just_reconnected {
                    let subs_snapshot: Vec<ResubEntry> = {
                        let mut map = subscriptions.lock().await;
                        let mut v: Vec<ResubEntry> = Vec::new();
                        for (dest, vec) in map.iter_mut() {
                            for entry in vec.iter_mut() {
                                // A SUBSCRIBE still queued for this
                                // entry is not to be written as well.
                                entry.sent_on.set(session);
                                v.push((
                                    dest.clone(),
                                    entry.id.clone(),
                                    entry.ack,
                                    entry.headers.clone(),
                                ));
                            }
                        }
                        v
                    };

                    for (dest, id, ack, headers) in subs_snapshot {
                        let mut sf = Frame::new("SUBSCRIBE");
                        sf = sf
                            .header("id", &id)
                            .header("destination", &dest)
                            .header("ack", ack.as_str());
                        for (k, v) in headers {
                            sf = sf.header(&k, &v);
                        }
                        match write_item(
                            &mut sink,
                            StompItem::Frame(sf),
                            write_timeout,
                            &mut shutdown_sub,
                        )
                        .await
                        {
                            Written::Done => hb_due = deadline_after(send_interval),
                            Written::Failed => {
                                tracing::warn!(
                                    destination = %dest,
                                    subscription_id = %id,
                                    "failed to resubscribe after reconnect",
                                );
                                usable = false;
                                break;
                            }
                            Written::Shutdown => break 'task,
                        }
                    }
                }
                let conn_start = tokio::time::Instant::now();

                // Set when the branch below takes the shutdown signal. The
                // reconnect check after this loop cannot re-read it from
                // `shutdown_sub`, which is drained by then.
                let mut shutting_down = false;

                'conn: loop {
                    if !usable {
                        break 'conn;
                    }
                    if !parked.is_empty() {
                        let map = subscriptions.lock().await;
                        prune_parked(&mut parked, &map);
                    }
                    // The receive deadline is not enforced while an item read
                    // ahead is still waiting for the read branch: a second
                    // look would put another item in its place and lose it,
                    // or find nothing new and drop a connection that had just
                    // proved itself.
                    let watchdog = if read_ahead.is_none() { rx_dead } else { None };
                    tokio::select! {
                        _ = shutdown_sub.recv() => { close_transport(&mut sink).await; shutting_down = true; break 'conn; }
                        maybe = out_rx.recv() => {
                            match maybe {
                                Some(out) => {
                                    // Nothing can ack for a subscription once its
                                    // UNSUBSCRIBE is reached, written or not:
                                    // forget what was pending for it.
                                    // `unsubscribe` and a dropped `Subscription`
                                    // try this themselves; here it cannot be
                                    // missed or raced by a MESSAGE that was
                                    // mid-delivery.
                                    let unsubscribed = match &out {
                                        Outbound::Unsubscribe { id, .. } => Some(id.as_str()),
                                        Outbound::Item(StompItem::Frame(frame))
                                            if frame.command == "UNSUBSCRIBE" =>
                                        {
                                            frame.get_header("id")
                                        }
                                        _ => None,
                                    };
                                    if let Some(id) = unsubscribed {
                                        pending_clone.lock().await.remove(id);
                                    }
                                    // A SUBSCRIBE or UNSUBSCRIBE queued for
                                    // another connection than this one has
                                    // nothing to say to it (#137).
                                    let wanted = match &out {
                                        Outbound::Subscribe { id, .. } => {
                                            settle_subscribe(&subscriptions, id, session).await
                                        }
                                        Outbound::Unsubscribe { id, sent_on, .. } => {
                                            settle_unsubscribe(&subscriptions, id, sent_on, session).await
                                        }
                                        _ => true,
                                    };
                                    if !wanted {
                                        continue 'conn;
                                    }
                                    let Some(item) = out.writable_in(session) else {
                                        continue 'conn;
                                    };
                                    match write_item(&mut sink, item, write_timeout, &mut shutdown_sub).await {
                                        Written::Done => hb_due = deadline_after(send_interval),
                                        Written::Failed => break 'conn,
                                        Written::Shutdown => { shutting_down = true; break 'conn; }
                                    }
                                }
                                // Every handle is gone. That includes a
                                // `close()`, which drops the last one as it
                                // signals shutdown: either branch may win.
                                None => { close_transport(&mut sink).await; break 'conn; }
                            }
                        }
                        item = async {
                            match read_ahead.take() {
                                Some(item) => item,
                                None => stream.next().await,
                            }
                        } => {
                            match item {
                                Some(Ok(StompItem::Heartbeat)) => {
                                    rx_dead = deadline_after(rx_grace);
                                    if let Some(ref tx) = heartbeat_notify_tx {
                                        let _ = tx.try_send(());
                                    }
                                }
                                Some(Ok(StompItem::Frame(f))) => {
                                    rx_dead = deadline_after(rx_grace);
                                    // Dispatch MESSAGE frames to any matching subscribers.
                                    if f.command == "MESSAGE" {
                                        // try to find destination, subscription and message-id headers
                                        let mut dest_opt: Option<String> = None;
                                        let mut sub_opt: Option<String> = None;
                                        let mut msg_id_opt: Option<String> = None;
                                        let mut ack_id_opt: Option<String> = None;
                                        for (k, v) in &f.headers {
                                            let kl = k.to_lowercase();
                                            if kl == "destination" {
                                                dest_opt = Some(v.clone());
                                            } else if kl == "subscription" {
                                                sub_opt = Some(v.clone());
                                            } else if kl == "message-id" {
                                                msg_id_opt = Some(v.clone());
                                            } else if kl == "ack" && ack_id_opt.is_none() {
                                                ack_id_opt = Some(v.clone());
                                            }
                                        }

                                        // Still in flight for a subscription
                                        // that was failed at its overflow limit.
                                        if let Some(sub_id) = &sub_opt
                                            && overflowed_sub_ids.contains(sub_id)
                                        {
                                            continue;
                                        }

                                        // Determine whether we need to track this message as pending
                                        let mut need_pending = false;
                                        if let Some(sub_id) = &sub_opt {
                                            let map = subscriptions.lock().await;
                                            for vec in map.values() {
                                                for entry in vec.iter() {
                                                    if &entry.id == sub_id && entry.ack != AckMode::Auto {
                                                        need_pending = true;
                                                    }
                                                }
                                            }
                                        } else if let Some(dest) = &dest_opt {
                                            let map = subscriptions.lock().await;
                                            if let Some(vec) = map.get(dest) {
                                                for entry in vec.iter() {
                                                    if entry.ack != AckMode::Auto {
                                                        need_pending = true;
                                                        break;
                                                    }
                                                }
                                            }
                                        }

                                        // If required, add to pending map (per-subscription) before
                                        // delivery so ACK/NACK requests from the application can
                                        // reference the message. We require a `message-id` header
                                        // to track messages; if missing, we cannot support ACK/NACK.
                                        if let Some(msg_id) = msg_id_opt.clone().filter(|_| need_pending) {
                                            // If the server provided a subscription id in the
                                            // MESSAGE, store pending under that subscription.
                                            if let Some(sub_id) = &sub_opt {
                                                let mut p = pending_clone.lock().await;
                                                let q = p
                                                    .entry(sub_id.clone())
                                                    .or_insert_with(VecDeque::new);
                                                q.push_back(PendingMessage::new(ack_id_opt.as_deref(), &msg_id, session));
                                            } else if let Some(dest) = &dest_opt {
                                                // Destination-based delivery: add the message to
                                                // the pending queue for each matching
                                                // subscription on that destination.
                                                // Collect the ids and let go
                                                // of the registry before taking
                                                // `pending`: the two locks are
                                                // never held together. Only
                                                // subscriptions that acknowledge:
                                                // an `auto` one never drains a
                                                // pending queue, whether it shares
                                                // the destination or was added
                                                // since `need_pending` was worked
                                                // out.
                                                let ids: Vec<String> = {
                                                    let map = subscriptions.lock().await;
                                                    map.get(dest)
                                                        .map(|vec| {
                                                            vec.iter()
                                                                .filter(|entry| entry.ack != AckMode::Auto)
                                                                .map(|entry| entry.id.clone())
                                                                .collect()
                                                        })
                                                        .unwrap_or_default()
                                                };
                                                if !ids.is_empty() {
                                                    let mut p = pending_clone.lock().await;
                                                    for id in ids {
                                                        let q = p
                                                            .entry(id)
                                                            .or_insert_with(VecDeque::new);
                                                        q.push_back(PendingMessage::new(ack_id_opt.as_deref(), &msg_id, session));
                                                    }
                                                }
                                            }
                                        }

                                        // Deliver to subscribers. Both paths use
                                        // `deliver_and_keep` so a dropped
                                        // subscriber (Closed channel) is pruned
                                        // and a slow one (Full channel) is kept
                                        // with the frame parked for it, then any
                                        // emptied destination key is removed.
                                        // `delivered` records whether any
                                        // subscription took the frame.
                                        let mut delivered = false;
                                        // (subscription id, destination, limit,
                                        // whether to send UNSUBSCRIBE)
                                        let mut overflowed: Vec<(String, String, usize, bool)> = Vec::new();
                                        let mut deliver = |entry: &mut SubscriptionEntry, dest: &str| {
                                            let outcome = deliver_and_keep(entry, dest, &f);
                                            let keep = outcome == Delivery::Taken;
                                            delivered |= keep;
                                            if outcome == Delivery::Overflowed {
                                                // Before `retain` drops the entry.
                                                end_subscription(
                                                    entry,
                                                    SubscriptionEnd::Overflowed {
                                                        limit: entry.overflow.limit,
                                                    },
                                                );
                                                overflowed.push((
                                                    entry.id.clone(),
                                                    dest.to_string(),
                                                    entry.overflow.limit,
                                                    // Taken here so the
                                                    // handle, when the
                                                    // application drops it,
                                                    // does not withdraw the
                                                    // subscription again.
                                                    entry.sent_on.take(session),
                                                ));
                                            }
                                            if keep
                                                && !entry.overflow.queue.is_empty()
                                                && !parked.iter().any(|(id, _)| *id == entry.id)
                                            {
                                                parked.push((entry.id.clone(), entry.sender.clone()));
                                            }
                                            keep
                                        };
                                        // Ids still registered once the pass
                                        // is done, for the sweep below.
                                        // A set, so the sweep stays linear
                                        // in the number of subscriptions.
                                        let live_ids = |map: &Subscriptions| -> std::collections::HashSet<String> {
                                            map.values().flatten().map(|entry| entry.id.clone()).collect()
                                        };
                                        let mut live: Option<std::collections::HashSet<String>> = None;
                                        if let Some(sub_id) = sub_opt {
                                            let mut map = subscriptions.lock().await;
                                            for (dest, vec) in map.iter_mut() {
                                                vec.retain_mut(|entry| {
                                                    entry.id != sub_id || deliver(entry, dest)
                                                });
                                            }
                                            map.retain(|_, vec| !vec.is_empty());
                                            live = Some(live_ids(&map));
                                        } else if let Some(dest) = dest_opt {
                                            let mut map = subscriptions.lock().await;
                                            if let Some(vec) = map.get_mut(&dest) {
                                                vec.retain_mut(|entry| deliver(entry, &dest));
                                                if vec.is_empty() {
                                                    map.remove(&dest);
                                                }
                                            }
                                            live = Some(live_ids(&map));
                                        }

                                        // Nothing can ack for a subscription
                                        // that is no longer registered: forget
                                        // what was pending for it. That covers
                                        // an entry pruned above, this frame
                                        // included, and a queue orphaned by a
                                        // dropped `Subscription` whose
                                        // best-effort cleanup lost both the
                                        // `pending` lock and the outbound send.
                                        // Only this task adds to `pending`, and
                                        // only under ids it found registered,
                                        // so a live subscription's queue is
                                        // never swept. The registry lock is
                                        // released first: the two locks are
                                        // never held together.
                                        if let Some(live) = live {
                                            let mut p = pending_clone.lock().await;
                                            if !p.is_empty() {
                                                p.retain(|id, _| live.contains(id));
                                            }
                                        }

                                        // Fail each subscription that hit
                                        // its overflow limit. Its entry, and
                                        // with it the sender and the parked
                                        // frames, went in the pass above; tell
                                        // the broker to stop and the
                                        // application what happened.
                                        let failed = !overflowed.is_empty();
                                        for (id, dest, limit, withdraw) in overflowed {
                                            parked.retain(|(parked_id, _)| *parked_id != id);
                                            let msg = format!(
                                                "Subscription failed: more than {} messages parked for {}",
                                                limit, dest
                                            );
                                            let overflow_frame = Frame::new("ERROR")
                                                .header("message", &msg)
                                                .header("destination", &dest)
                                                .header("subscription", &id)
                                                .header("x-overflow", "true");
                                            forward_inbound(&in_tx, overflow_frame);
                                            let unsub = Frame::new("UNSUBSCRIBE").header("id", &id);
                                            overflowed_sub_ids.insert(id);
                                            if !withdraw {
                                                continue;
                                            }
                                            match write_item(&mut sink, StompItem::Frame(unsub), write_timeout, &mut shutdown_sub).await {
                                                Written::Done => hb_due = deadline_after(send_interval),
                                                Written::Failed => break 'conn,
                                                Written::Shutdown => { shutting_down = true; break 'conn; }
                                            }
                                        }

                                        // A MESSAGE a subscription took is not
                                        // also forwarded to `next_frame()`. Nor
                                        // is the one that failed a subscription:
                                        // the ERROR above is the notice.
                                        if delivered || failed {
                                            continue;
                                        }
                                    } else if f.command == "RECEIPT" {
                                        settle_receipt(&pending_receipts_clone, &f, || Ok(())).await;
                                        // Don't forward RECEIPT frames to inbound channel
                                        continue;
                                    } else if f.command == "ERROR" {
                                        // The broker may be refusing a frame that asked for
                                        // a receipt; if so, its handle fails with this
                                        // error. The ERROR still reaches `next_frame()`
                                        // below, as every ERROR does.
                                        settle_receipt(&pending_receipts_clone, &f, || {
                                            Err(Box::new(ServerError::from_frame(f.clone())))
                                        })
                                        .await;

                                        // Track subscription-related errors. If we see repeated
                                        // errors for the same destination, remove the subscription
                                        // to prevent error loops.
                                        //
                                        // First, check if this error is for an already-abandoned
                                        // subscription (Artemis keeps sending errors after we abandon).
                                        let sub_id = extract_subscription_id_from_error(&f);
                                        if let Some(ref id) = sub_id
                                            && abandoned_sub_ids.contains(id)
                                        {
                                            // Skip this error - subscription already abandoned
                                            continue;
                                        }

                                        // Try to identify the destination:
                                        // 1. Extract directly from ERROR frame
                                        // 2. Look up by subscription ID (Artemis uses "subscription N")
                                        let dest = if let Some(d) = extract_destination_from_error(&f)
                                        {
                                            Some(d)
                                        } else if let Some(ref id) = sub_id {
                                            lookup_destination_by_sub_id(id, &subscriptions).await
                                        } else {
                                            None
                                        };

                                        if let Some(dest) = dest {
                                            let count = {
                                                let c = subscription_errors
                                                    .entry(dest.clone())
                                                    .or_insert(0);
                                                *c += 1;
                                                *c
                                            };

                                            if count >= SUBSCRIPTION_ERROR_THRESHOLD {
                                                // Remove the subscription from auto-resubscribe
                                                let mut map = subscriptions.lock().await;
                                                // Tell the handles first; removing
                                                // the entries drops their senders.
                                                if let Some(entries) = map.get(&dest) {
                                                    let message = f
                                                        .get_header("message")
                                                        .unwrap_or("")
                                                        .to_string();
                                                    for entry in entries {
                                                        end_subscription(
                                                            entry,
                                                            SubscriptionEnd::Abandoned {
                                                                message: message.clone(),
                                                            },
                                                        );
                                                    }
                                                }
                                                if map.remove(&dest).is_some() {
                                                    // Track the subscription ID as abandoned
                                                    if let Some(id) = sub_id {
                                                        abandoned_sub_ids.insert(id);
                                                    }
                                                    // Send abandonment notification
                                                    let msg = format!(
                                                        "Subscription abandoned: {} errors for {}",
                                                        count, dest
                                                    );
                                                    let abandon_frame = Frame::new("ERROR")
                                                        .header("message", &msg)
                                                        .header("destination", &dest)
                                                        .header("x-abandoned", "true");
                                                    forward_inbound(&in_tx, abandon_frame);
                                                }
                                            }
                                        }
                                    }

                                    forward_inbound(&in_tx, f);
                                }
                                Some(Err(_)) | None => break 'conn,
                            }
                        }
                        // A parked subscription has room again (or its
                        // receiver is gone): move what fits into its channel.
                        sub_id = parked_capacity(&parked) => {
                            let mut closed = false;
                            {
                                let mut map = subscriptions.lock().await;
                                for vec in map.values_mut() {
                                    vec.retain_mut(|entry| {
                                        if entry.id != sub_id {
                                            return true;
                                        }
                                        closed = !drain_overflow(entry);
                                        !closed
                                    });
                                }
                                map.retain(|_, vec| !vec.is_empty());
                                prune_parked(&mut parked, &map);
                            }
                            if closed {
                                pending_clone.lock().await.remove(&sub_id);
                            }
                        }
                        _ = until(hb_due) => {
                            match write_item(&mut sink, StompItem::Heartbeat, write_timeout, &mut shutdown_sub).await {
                                Written::Done => hb_due = deadline_after(send_interval),
                                Written::Failed => break 'conn,
                                Written::Shutdown => { shutting_down = true; break 'conn; }
                            }
                        }
                        _ = until(watchdog) => {
                            // Nothing is read while a write is in progress,
                            // so the deadline can pass with the broker's
                            // heartbeats sitting unread behind a slow write,
                            // and this branch can be taken ahead of the read
                            // that would have moved it. Look before giving
                            // up: anything that can be read right now means
                            // the broker is there. It is handed to the read
                            // branch, and the deadline starts over. The
                            // deadline itself is never stretched, so a broker
                            // that is silent is still dropped on time however
                            // long the writes take.
                            let ready = tokio::select! {
                                biased;
                                item = stream.next() => Some(item),
                                _ = future::ready(()) => None,
                            };
                            if let Some(item) = ready {
                                read_ahead = Some(item);
                                rx_dead = deadline_after(rx_grace);
                                continue 'conn;
                            }
                            tracing::warn!(
                                addr = %params.target.addr,
                                "nothing received from broker for twice the heartbeat interval; dropping the connection",
                            );
                            close_transport(&mut sink).await;
                            break 'conn;
                        }
                    }
                }

                // Let go of the transport now, not when the backoff below is
                // over. Usually it is dead already. After a write that
                // stalled it is not: the socket is still open, and for as
                // long as it stays open the broker holds the old session,
                // with its unacknowledged messages and its subscriptions
                // (#142).
                drop(sink);
                drop(stream);

                if shutting_down || shutdown_sub.try_recv().is_ok() {
                    break;
                }

                // The connection is gone, and with it every id its session
                // issued: the broker redelivers what was left unacknowledged,
                // under ids of the next session. Forget the pending messages
                // now, before the reconnect, so an ack for one, whenever it
                // comes, finds nothing outstanding and is not sent (#118).
                // Messages from the next connection carry the next session
                // number.
                session += 1;
                pending_clone.lock().await.clear();
                let stable_duration = conn_start.elapsed();
                if stable_duration >= Duration::from_secs(backoff_secs.max(5)) {
                    // Connection was stable — reset backoff
                    backoff_secs = 1;
                    tracing::info!(
                        addr = %params.target.addr,
                        stable_secs = stable_duration.as_secs(),
                        "connection dropped after stable session, reconnecting in 1s",
                    );
                } else {
                    // Connection died quickly — increase backoff
                    backoff_secs = (backoff_secs * 2).min(30);
                    tracing::warn!(
                        addr = %params.target.addr,
                        stable_secs = stable_duration.as_secs(),
                        backoff_secs,
                        "connection dropped quickly, reconnecting in {}s",
                        backoff_secs,
                    );
                }
                tokio::select! {
                    biased;
                    // A close() during the backoff must not wait it out.
                    _ = shutdown_sub.recv() => break,
                    _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
                }
            }

            // The task is done: every subscription still registered ends
            // here. Tell the handles, then drop the entries (and with them the
            // senders) so `next()` yields `None`. In that order, so a handle
            // that sees `None` never finds `ended()` unset.
            let mut map = subscriptions_clone.lock().await;
            for entry in map.values().flatten() {
                end_subscription(entry, SubscriptionEnd::ConnectionClosed);
            }
            map.clear();
        });

        Ok(Connection {
            outbound_tx: out_tx,
            inbound_rx: Arc::new(Mutex::new(in_rx)),
            shutdown_tx,
            subscriptions,
            sub_id_counter,
            pending,
            pending_receipts,
            disconnect_timeout: options
                .disconnect_timeout
                .unwrap_or(Self::DEFAULT_DISCONNECT_TIMEOUT),
        })
    }

    /// Make one connection attempt: open the transport, CONNECT, and the wait for
    /// CONNECTED, all within the handshake timeout. Used for the first
    /// connection and for every reconnect, so the two cannot drift apart.
    async fn establish(params: &ConnectParams) -> Result<Established, ConnError> {
        let attempt = async {
            let stream = params.target.open().await?;
            let mut framed = Framed::new(
                stream,
                StompCodec::with_max_frame_size(params.max_frame_size),
            );
            let connect = Self::build_connect_frame(
                &params.accept_version,
                &params.host,
                &params.login,
                &params.passcode,
                &params.client_hb,
                &params.client_id,
                &params.custom_headers,
            );
            framed.send(StompItem::Frame(connect)).await?;
            let server_hb = Self::await_connected_response(&mut framed).await?;
            let (cx, cy) = parse_heartbeat_header(&params.client_hb);
            let (sx, sy) = parse_heartbeat_header(&server_hb);
            let (send_interval, recv_interval) = negotiate_heartbeats(cx, cy, sx, sy);
            Ok((framed, send_interval, recv_interval))
        };
        match tokio::time::timeout(params.handshake_timeout, attempt).await {
            #[cfg(feature = "tls")]
            Ok(result) => result.map_err(crate::tls::surface_refused_cert),
            #[cfg(not(feature = "tls"))]
            Ok(result) => result,
            Err(_elapsed) => Err(ConnError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!(
                    "no CONNECTED from {} within {:?}",
                    params.target.addr, params.handshake_timeout
                ),
            ))),
        }
    }

    /// Build a CONNECT frame with all specified headers.
    fn build_connect_frame(
        accept_version: &str,
        host: &str,
        login: &str,
        passcode: &str,
        heartbeat: &str,
        client_id: &Option<String>,
        custom_headers: &[(String, String)],
    ) -> Frame {
        let mut connect = Frame::new("CONNECT")
            .header("accept-version", accept_version)
            .header("host", host)
            .header("login", login)
            .header("passcode", passcode)
            .header("heart-beat", heartbeat);

        if let Some(id) = client_id {
            connect = connect.header("client-id", id);
        }

        // Reserved headers that custom_headers cannot override
        let reserved = [
            "accept-version",
            "host",
            "login",
            "passcode",
            "heart-beat",
            "client-id",
        ];

        for (k, v) in custom_headers {
            if !reserved.contains(&k.to_lowercase().as_str()) {
                connect = connect.header(k, v);
            }
        }

        connect
    }

    /// Wait for CONNECTED or ERROR response from the server.
    ///
    /// Returns the server's heartbeat header value on success, or an error
    /// if the server sends an ERROR frame or closes the connection.
    async fn await_connected_response(
        framed: &mut Framed<BoxedStream, StompCodec>,
    ) -> Result<String, ConnError> {
        loop {
            match framed.next().await {
                Some(Ok(StompItem::Frame(f))) => {
                    if f.command == "CONNECTED" {
                        // Extract heartbeat from server
                        let server_hb = f.get_header("heart-beat").unwrap_or("0,0").to_string();
                        return Ok(server_hb);
                    } else if f.command == "ERROR" {
                        // Server rejected connection (e.g., invalid credentials)
                        return Err(ConnError::ServerRejected(Box::new(
                            ServerError::from_frame(f),
                        )));
                    }
                    // Ignore other frames during CONNECT phase
                }
                Some(Ok(StompItem::Heartbeat)) => {
                    // Ignore heartbeats during handshake
                    continue;
                }
                Some(Err(e)) => {
                    return Err(ConnError::Io(e));
                }
                None => {
                    return Err(ConnError::Protocol(
                        "connection closed before CONNECTED received".to_string(),
                    ));
                }
            }
        }
    }

    /// Send a text message to a destination.
    ///
    /// This is a convenience wrapper around [`send_frame`](Self::send_frame)
    /// for the common case of sending a string payload with no extra headers.
    ///
    /// # Example
    /// ```ignore
    /// conn.send("/queue/test", "hello").await?;
    /// ```
    pub async fn send(&self, destination: &str, body: impl AsRef<str>) -> Result<(), ConnError> {
        let frame = Frame::new("SEND")
            .header("destination", destination)
            .set_body(body.as_ref().as_bytes().to_vec());
        self.send_frame(frame).await
    }

    /// Send an arbitrary STOMP frame to the broker.
    ///
    /// Use this when you need full control over the frame (custom headers,
    /// binary body, receipt requests, etc.). For simple text messages, prefer
    /// [`send`](Self::send).
    pub async fn send_frame(&self, frame: Frame) -> Result<(), ConnError> {
        // Send a frame to the background writer task.
        //
        // Parameters
        // - `frame`: ownership of the `Frame` to send. The frame is converted
        //   into a `StompItem::Frame` and sent over the internal mpsc channel.
        self.outbound_tx
            .send(StompItem::Frame(frame).into())
            .await
            .map_err(|_| ConnError::Protocol("send channel closed".into()))
    }

    /// Generate a unique receipt ID.
    fn generate_receipt_id() -> String {
        static RECEIPT_COUNTER: AtomicU64 = AtomicU64::new(1);
        format!("rcpt-{}", RECEIPT_COUNTER.fetch_add(1, Ordering::SeqCst))
    }

    /// Send a frame with a receipt request and return a handle to its
    /// confirmation.
    ///
    /// This method adds a unique `receipt` header to the frame, registers the
    /// receipt id for tracking, and returns a [`ReceiptHandle`]. Call
    /// [`ReceiptHandle::wait`] to await the broker's RECEIPT response.
    ///
    /// Any `receipt` header already present on `frame` is ignored in favour of
    /// the generated id; use [`ReceiptHandle::receipt_id`] to read it back.
    ///
    /// The returned handle owns the confirmation channel from the moment the
    /// frame is queued, so the broker's response cannot arrive before there is
    /// somewhere to put it. Awaiting may be deferred freely - see
    /// [`ReceiptHandle`] for sending several frames before awaiting any.
    ///
    /// # Parameters
    /// - `frame`: the frame to send. A `receipt` header will be added.
    ///
    /// # Returns
    /// A [`ReceiptHandle`] for the sent frame.
    ///
    /// # Example
    /// ```ignore
    /// let handle = conn.send_frame_with_receipt(frame).await?;
    /// handle.wait(Duration::from_secs(5)).await?;
    /// ```
    pub async fn send_frame_with_receipt(&self, frame: Frame) -> Result<ReceiptHandle, ConnError> {
        let receipt_id = Self::generate_receipt_id();

        // Create the oneshot channel for notification. The receiver goes into
        // the returned handle, so it stays alive for as long as the caller
        // cares about the response.
        let (tx, rx) = oneshot::channel();

        // Take a place in the outbound queue first. This is the only await
        // that can be long (the queue is full while the broker is not
        // reading), and a caller may give up on it, as `close` does at its
        // timeout. Nothing is registered yet at that point, so a cancelled
        // call leaves no receipt behind that nothing will ever answer.
        let permit = self
            .outbound_tx
            .reserve()
            .await
            .map_err(|_| ConnError::Protocol("send channel closed".into()))?;

        // Register the pending receipt before sending, so the background task
        // can never see the response with nothing registered for it.
        {
            let mut receipts = self.pending_receipts.lock().await;
            receipts.insert(receipt_id.clone(), tx);
        }

        // Drop any caller-supplied receipt header before adding ours. `Frame::header`
        // appends rather than overwrites, so leaving one in place would put two
        // receipt headers on the wire; brokers honour the first, which would never
        // match the id registered above. Matched case-insensitively, as header
        // lookup is.
        let mut frame = frame;
        frame
            .headers
            .retain(|(key, _)| !key.eq_ignore_ascii_case("receipt"));

        // Add receipt header and queue the frame in the place reserved for it.
        permit.send(StompItem::Frame(frame.receipt(&receipt_id)).into());

        Ok(ReceiptHandle {
            receipt_id,
            rx,
            pending_receipts: self.pending_receipts.clone(),
        })
    }

    /// Send a frame and wait for server confirmation via RECEIPT.
    ///
    /// This is a convenience method that combines
    /// [`send_frame_with_receipt`](Connection::send_frame_with_receipt) and
    /// [`ReceiptHandle::wait`]. Use this when you want to ensure a frame was
    /// processed by the server before continuing.
    ///
    /// Any `receipt` header already present on `frame` is ignored in favour of
    /// a generated id. Reach for `send_frame_with_receipt` directly when you
    /// need to send several frames before awaiting any of them.
    ///
    /// # Parameters
    /// - `frame`: the frame to send.
    /// - `timeout`: maximum time to wait for the receipt.
    ///
    /// # Returns
    /// `Ok(())` if the frame was sent and receipt confirmed, or an error if
    /// sending failed or the receipt timed out.
    ///
    /// # Example
    /// ```ignore
    /// let frame = Frame::new("SEND")
    ///     .header("destination", "/queue/orders")
    ///     .set_body(b"order data".to_vec());
    ///
    /// conn.send_frame_confirmed(frame, Duration::from_secs(5)).await?;
    /// println!("Order sent and confirmed!");
    /// ```
    pub async fn send_frame_confirmed(
        &self,
        frame: Frame,
        timeout: Duration,
    ) -> Result<(), ConnError> {
        self.send_frame_with_receipt(frame)
            .await?
            .wait(timeout)
            .await
    }

    /// Subscribe to a destination using optional extra headers.
    ///
    /// This variant accepts additional headers which are stored locally and
    /// re-sent on reconnect. Use `subscribe` as a convenience wrapper when no
    /// extra headers are needed.
    ///
    /// Returns a [`Subscription`](crate::Subscription): a `Stream` of the
    /// MESSAGE frames delivered to it, which also carries the subscription id
    /// and the `ack`/`nack`/`unsubscribe` helpers.
    pub async fn subscribe_with_headers(
        &self,
        destination: &str,
        ack: AckMode,
        extra_headers: Vec<(String, String)>,
    ) -> Result<crate::subscription::Subscription, ConnError> {
        self.subscribe_with_capacity(
            destination,
            ack,
            extra_headers,
            crate::subscription::SubscriptionOptions::DEFAULT_CHANNEL_CAPACITY,
            crate::subscription::SubscriptionOptions::DEFAULT_OVERFLOW_LIMIT,
        )
        .await
    }

    /// Shared body of the subscribe methods. `capacity` is the size of the
    /// subscription's channel; zero is treated as one. `overflow_limit` bounds
    /// the frames parked behind a full channel.
    async fn subscribe_with_capacity(
        &self,
        destination: &str,
        ack: AckMode,
        extra_headers: Vec<(String, String)>,
        capacity: usize,
        overflow_limit: usize,
    ) -> Result<crate::subscription::Subscription, ConnError> {
        let id = self
            .sub_id_counter
            .fetch_add(1, Ordering::SeqCst)
            .to_string();
        let (tx, rx) = mpsc::channel::<Frame>(capacity.max(1));
        let ended = Arc::new(OnceLock::new());
        let sent_on = SentOn::default();
        {
            let mut map = self.subscriptions.lock().await;
            map.entry(destination.to_string())
                .or_insert_with(Vec::new)
                .push(SubscriptionEntry {
                    id: id.clone(),
                    sender: tx.clone(),
                    ack,
                    headers: extra_headers.clone(),
                    overflow: Overflow::new(overflow_limit, capacity),
                    ended: ended.clone(),
                    sent_on: sent_on.clone(),
                });
        }

        let mut f = Frame::new("SUBSCRIBE");
        f = f
            .header("id", &id)
            .header("destination", destination)
            .header("ack", ack.as_str());
        for (k, v) in &extra_headers {
            f = f.header(k, v);
        }
        self.outbound_tx
            .send(Outbound::Subscribe {
                frame: f,
                id: id.clone(),
            })
            .await
            .map_err(|_| ConnError::Protocol("send channel closed".into()))?;

        Ok(crate::subscription::Subscription::new(
            id,
            destination.to_string(),
            rx,
            self.clone(),
            ended,
            sent_on,
        ))
    }

    /// Subscribe to a destination (e.g. "/queue/foo") with the given ack mode
    /// and no extra headers.
    ///
    /// Returns a [`Subscription`](crate::Subscription): a `Stream` of the
    /// MESSAGE frames delivered to it, which also carries the subscription id
    /// and the `ack`/`nack`/`unsubscribe` helpers.
    pub async fn subscribe(
        &self,
        destination: &str,
        ack: AckMode,
    ) -> Result<crate::subscription::Subscription, ConnError> {
        self.subscribe_with_headers(destination, ack, Vec::new())
            .await
    }

    /// Subscribe with a typed `SubscriptionOptions` structure.
    ///
    /// `SubscriptionOptions.headers` are forwarded to the broker and persisted
    /// for automatic resubscribe after reconnect. Durable subscriptions are
    /// requested through those headers - see the module docs for
    /// [`SubscriptionOptions`](crate::subscription::SubscriptionOptions).
    /// `SubscriptionOptions.channel_capacity` sizes the subscription's channel
    /// and `SubscriptionOptions.overflow_limit` bounds what may be parked
    /// behind it.
    ///
    /// Returns a [`Subscription`](crate::Subscription): a `Stream` of the
    /// MESSAGE frames delivered to it, which also carries the subscription id
    /// and the `ack`/`nack`/`unsubscribe` helpers.
    pub async fn subscribe_with_options(
        &self,
        destination: &str,
        ack: AckMode,
        options: crate::subscription::SubscriptionOptions,
    ) -> Result<crate::subscription::Subscription, ConnError> {
        let capacity = options
            .channel_capacity
            .unwrap_or(crate::subscription::SubscriptionOptions::DEFAULT_CHANNEL_CAPACITY);
        let overflow_limit = options
            .overflow_limit
            .unwrap_or(crate::subscription::SubscriptionOptions::DEFAULT_OVERFLOW_LIMIT);
        self.subscribe_with_capacity(destination, ack, options.headers, capacity, overflow_limit)
            .await
    }

    /// Unsubscribe a previously created subscription by its local subscription id.
    ///
    /// Messages of a `client` or `client-individual` subscription that were
    /// delivered but not yet acknowledged are forgotten locally; the broker
    /// redelivers them to the next subscriber.
    pub async fn unsubscribe(&self, subscription_id: &str) -> Result<(), ConnError> {
        let mut found = false;
        // The entry's record of the connection its SUBSCRIBE went out on, for
        // the background task to check before it writes the UNSUBSCRIBE.
        let mut sent_on = None;
        {
            let mut map = self.subscriptions.lock().await;
            let mut remove_keys: Vec<String> = Vec::new();
            for (dest, vec) in map.iter_mut() {
                if let Some(pos) = vec.iter().position(|entry| entry.id == subscription_id) {
                    end_subscription(&vec[pos], SubscriptionEnd::Unsubscribed);
                    sent_on = Some(vec.remove(pos).sent_on);
                    found = true;
                }
                if vec.is_empty() {
                    remove_keys.push(dest.clone());
                }
            }
            for k in remove_keys {
                map.remove(&k);
            }
        }

        if !found {
            return Err(ConnError::Protocol("subscription id not found".into()));
        }

        // Nothing can ack for it any more; the background task does the same
        // when the UNSUBSCRIBE goes out.
        self.pending.lock().await.remove(subscription_id);

        let mut f = Frame::new("UNSUBSCRIBE");
        f = f.header("id", subscription_id);
        self.outbound_tx
            .send(Outbound::Unsubscribe {
                frame: f,
                id: subscription_id.to_string(),
                // `found` says there was an entry, so there is a record.
                sent_on: sent_on.unwrap_or_default(),
            })
            .await
            .map_err(|_| ConnError::Protocol("send channel closed".into()))?;

        Ok(())
    }

    /// Best-effort UNSUBSCRIBE for use from `Subscription`'s `Drop`.
    ///
    /// `Drop` cannot `.await`, so this cannot use the async paths: it
    /// `try_lock`s the registry to remove the entry and `try_send`s the
    /// UNSUBSCRIBE frame, and silently gives up on either if it would block. A
    /// dropped subscription whose registry removal loses the lock race is
    /// removed by the background task when it reaches the UNSUBSCRIBE, or
    /// failing that reaped by [`deliver_and_keep`] on the next message, since
    /// its receiver is now closed; the frame is the only part that can be
    /// genuinely missed (when
    /// the outbound channel is full or gone), which is acceptable for a handle
    /// that is being discarded rather than closed explicitly.
    pub(crate) fn unsubscribe_best_effort(&self, subscription_id: &str, sent_on: SentOn) {
        // If the lock is busy the entry stays, and the background task
        // removes it when it reaches the UNSUBSCRIBE below, unless a MESSAGE
        // finds the closed receiver first. Either way the UNSUBSCRIBE carries
        // the handle's share of the record, so it needs nothing from the
        // entry.
        if let Ok(mut map) = self.subscriptions.try_lock() {
            for vec in map.values_mut() {
                vec.retain(|entry| {
                    if entry.id == subscription_id {
                        end_subscription(entry, SubscriptionEnd::Unsubscribed);
                    }
                    entry.id != subscription_id
                });
            }
            map.retain(|_, vec| !vec.is_empty());
        }
        // Same for its pending queue. If the lock is busy, the background task
        // removes the queue when it writes the UNSUBSCRIBE below.
        if let Ok(mut pending) = self.pending.try_lock() {
            pending.remove(subscription_id);
        }

        let f = Frame::new("UNSUBSCRIBE").header("id", subscription_id);
        let _ = self.outbound_tx.try_send(Outbound::Unsubscribe {
            frame: f,
            id: subscription_id.to_string(),
            sent_on,
        });
    }

    /// Acknowledge a message previously received in `client` or
    /// `client-individual` ack modes.
    ///
    /// Prefer [`ack_frame`](Self::ack_frame), which takes the MESSAGE itself
    /// and cannot be given the wrong header.
    ///
    /// STOMP ack semantics:
    /// - `auto`: server considers message delivered immediately; the client
    ///   should not ack.
    /// - `client`: cumulative acknowledgements. ACKing message `M` for
    ///   subscription `S` acknowledges all messages delivered to `S` up to
    ///   and including `M`.
    /// - `client-individual`: only the named message is acknowledged.
    ///
    /// Parameters
    /// - `subscription_id`: the local subscription id returned by
    ///   `Connection::subscribe`. This disambiguates which subscription's
    ///   pending queue to advance for cumulative ACKs.
    /// - `message_id`: the MESSAGE's `ack` header value or its `message-id`
    ///   header value; either identifies the message.
    ///
    /// Behavior
    /// - The pending queue for `subscription_id` is searched for the message,
    ///   by `ack` header first and then by `message-id`. If the subscription
    ///   used `client` ack mode, all pending messages up to and including the
    ///   matched message are removed. If the subscription used
    ///   `client-individual`, only the matched message is removed.
    /// - An `ACK` frame is sent to the server with `subscription` and `id`
    ///   headers. STOMP 1.2 requires `id` to be the MESSAGE's `ack` header, so
    ///   that is what is sent for a message found in the pending queue,
    ///   whichever of the two values the caller gave. Brokers whose `ack` and
    ///   `message-id` differ (ActiveMQ Classic) silently ignore an ACK that
    ///   carries the `message-id`.
    /// - On a `client` or `client-individual` subscription made through this
    ///   library, an id that is not outstanding sends nothing and returns
    ///   `Ok(())`. Every message such a subscription receives is recorded, so
    ///   the id was already acknowledged (directly, cumulatively, or by its
    ///   other header) or was delivered before a reconnect, when its session
    ///   ended and the broker began redelivering it. Acknowledge the
    ///   redelivered copy. See
    ///   [what a consumer sees across a reconnect][reconnect].
    /// - On a subscription the library does not manage (a SUBSCRIBE sent
    ///   with `send_frame`), there is nothing to look the id up in, and it is
    ///   sent as given.
    ///
    /// [reconnect]: https://github.com/iridiumdesign/iridium-stomp/blob/main/docs/subscriber-guide.md#what-a-consumer-sees-across-a-reconnect
    pub async fn ack(&self, subscription_id: &str, message_id: &str) -> Result<(), ConnError> {
        self.acknowledge("ACK", subscription_id, message_id).await
    }

    /// Negative-acknowledge a message (NACK).
    ///
    /// Prefer [`nack_frame`](Self::nack_frame), which takes the MESSAGE itself.
    ///
    /// Parameters
    /// - `subscription_id`: the local subscription id the message was delivered under.
    /// - `message_id`: the MESSAGE's `ack` header value or its `message-id`
    ///   header value, as for [`ack`](Self::ack).
    ///
    /// Behavior
    /// - Removes the message from the local pending queue (cumulatively if the
    ///   subscription used `client` ack mode, otherwise only the single
    ///   message). Sends a `NACK` frame to the server with `subscription` and
    ///   `id` headers, `id` chosen as for [`ack`](Self::ack).
    pub async fn nack(&self, subscription_id: &str, message_id: &str) -> Result<(), ConnError> {
        self.acknowledge("NACK", subscription_id, message_id).await
    }

    /// Acknowledge a received MESSAGE frame.
    ///
    /// Reads the id from the frame: its `ack` header (STOMP 1.2), or its
    /// `message-id` when the broker sent no `ack` header (STOMP 1.0/1.1).
    /// Returns [`ConnError::MissingAckId`] if the frame has neither.
    /// Otherwise as [`ack`](Self::ack).
    pub async fn ack_frame(&self, subscription_id: &str, frame: &Frame) -> Result<(), ConnError> {
        let id = Self::ack_id_of(frame)?;
        self.acknowledge("ACK", subscription_id, id).await
    }

    /// Negative-acknowledge a received MESSAGE frame. See
    /// [`ack_frame`](Self::ack_frame) for how the id is chosen.
    pub async fn nack_frame(&self, subscription_id: &str, frame: &Frame) -> Result<(), ConnError> {
        let id = Self::ack_id_of(frame)?;
        self.acknowledge("NACK", subscription_id, id).await
    }

    /// The id to acknowledge `frame` with: `ack`, then `message-id`.
    fn ack_id_of(frame: &Frame) -> Result<&str, ConnError> {
        frame
            .get_header("ack")
            .or_else(|| frame.get_header("message-id"))
            .ok_or(ConnError::MissingAckId)
    }

    /// Shared body of `ack` and `nack`: settle the local pending queue and
    /// send `command` with the id the broker expects.
    async fn acknowledge(
        &self,
        command: &str,
        subscription_id: &str,
        id: &str,
    ) -> Result<(), ConnError> {
        // Determine ack mode for this subscription, if the library manages
        // it. Read and released before `pending` is taken: the two locks are
        // never held together.
        let mut managed = None;
        {
            let map = self.subscriptions.lock().await;
            'outer: for vec in map.values() {
                for entry in vec.iter() {
                    if entry.id == subscription_id {
                        managed = Some(entry.ack);
                        break 'outer;
                    }
                }
            }
        }
        let ack_mode = managed.unwrap_or(AckMode::Client);

        // Remove from the local pending queue according to subscription ack
        // mode, and learn the id to send. The caller may have named the
        // message by its `ack` header or by its `message-id`.
        let mut send_id = id.to_string();
        // The connection a found message was delivered on, for the
        // background task to check when it comes to write the frame.
        let mut delivered_on = None;
        {
            let mut p = self.pending.lock().await;
            if let Some(queue) = p.get_mut(subscription_id) {
                let pos = queue
                    .iter()
                    .position(|m| m.ack_id == id)
                    .or_else(|| queue.iter().position(|m| m.message_id == id));
                if let Some(pos) = pos {
                    send_id = queue[pos].ack_id.clone();
                    delivered_on = Some(queue[pos].session);
                    match ack_mode {
                        // cumulative: remove up to and including pos
                        AckMode::Client => {
                            queue.drain(..=pos);
                        }
                        // only the specific message
                        AckMode::ClientIndividual | AckMode::Auto => {
                            queue.remove(pos);
                        }
                    }

                    if queue.is_empty() {
                        p.remove(subscription_id);
                    }
                }
            }
        }

        // The library records every MESSAGE a subscription it manages in a
        // client ack mode receives, so an id not outstanding there was
        // already acknowledged, cumulatively or by its other header, or
        // belongs to a connection that has since dropped. Sending it would
        // name a delivery the broker has settled or a session it no longer
        // has (#118).
        if delivered_on.is_none()
            && matches!(managed, Some(AckMode::Client | AckMode::ClientIndividual))
        {
            tracing::debug!(
                subscription_id,
                id,
                command,
                "message is not outstanding (already settled, or delivered before a reconnect); not sending its {command}",
            );
            return Ok(());
        }

        // A subscription the library does not manage (a SUBSCRIBE sent with
        // `send_frame`, say) has nothing pending to look in: send the frame
        // with the id as given; the server may ignore it or treat it as a
        // no-op. (Include the subscription header for clarity.)
        let mut f = Frame::new(command);
        f = f
            .header("id", &send_id)
            .header("subscription", subscription_id);
        let out = match delivered_on {
            Some(session) => Outbound::Ack { frame: f, session },
            None => StompItem::Frame(f).into(),
        };
        self.outbound_tx
            .send(out)
            .await
            .map_err(|_| ConnError::Protocol("send channel closed".into()))?;

        Ok(())
    }

    /// Helper to send a transaction frame (BEGIN, COMMIT, or ABORT).
    async fn send_transaction_frame(
        &self,
        command: &str,
        transaction_id: &str,
    ) -> Result<(), ConnError> {
        let f = Frame::new(command).header("transaction", transaction_id);
        self.outbound_tx
            .send(StompItem::Frame(f).into())
            .await
            .map_err(|_| ConnError::Protocol("send channel closed".into()))
    }

    /// Begin a transaction.
    ///
    /// Parameters
    /// - `transaction_id`: unique identifier for the transaction. The caller is
    ///   responsible for ensuring uniqueness within the connection.
    ///
    /// Behavior
    /// - Sends a `BEGIN` frame to the server with `transaction:<transaction_id>`
    ///   header. Subsequent `SEND`, `ACK`, and `NACK` frames may include this
    ///   transaction id to group them into the transaction. The transaction must
    ///   be finalized with either `commit` or `abort`.
    pub async fn begin(&self, transaction_id: &str) -> Result<(), ConnError> {
        self.send_transaction_frame("BEGIN", transaction_id).await
    }

    /// Commit a transaction.
    ///
    /// Parameters
    /// - `transaction_id`: the transaction identifier previously passed to `begin`.
    ///
    /// Behavior
    /// - Sends a `COMMIT` frame to the server with `transaction:<transaction_id>`
    ///   header. All operations within the transaction are applied atomically.
    pub async fn commit(&self, transaction_id: &str) -> Result<(), ConnError> {
        self.send_transaction_frame("COMMIT", transaction_id).await
    }

    /// Abort a transaction.
    ///
    /// Parameters
    /// - `transaction_id`: the transaction identifier previously passed to `begin`.
    ///
    /// Behavior
    /// - Sends an `ABORT` frame to the server with `transaction:<transaction_id>`
    ///   header. All operations within the transaction are discarded.
    pub async fn abort(&self, transaction_id: &str) -> Result<(), ConnError> {
        self.send_transaction_frame("ABORT", transaction_id).await
    }

    /// Receive the next frame that did not go to a subscription.
    ///
    /// Yields these frames, best effort (see below):
    ///
    /// - a MESSAGE that matched no subscription on this connection, as
    ///   `ReceivedFrame::Frame`. A MESSAGE taken by at least one
    ///   [`Subscription`](crate::Subscription) is delivered there only and
    ///   does not appear here, and neither does one still arriving for a
    ///   subscription the library failed at its overflow limit;
    /// - broker ERROR frames, as `ReceivedFrame::Error`, except repeats
    ///   for a subscription the library has already abandoned;
    /// - the synthetic ERROR carrying `x-abandoned: true` that the library
    ///   emits when it abandons a subscription after repeated broker errors;
    /// - the synthetic ERROR carrying `x-overflow: true`, with `destination`
    ///   and `subscription` headers, that the library emits when it fails a
    ///   subscription whose consumer fell further behind than its
    ///   [`overflow_limit`](crate::SubscriptionOptions::overflow_limit);
    /// - any other server frame the library does not consume itself, as
    ///   `ReceivedFrame::Frame`. RECEIPT frames are consumed and never appear.
    ///
    /// Returns `None` once the connection has been closed.
    ///
    /// Delivery is best effort, bounded by the channel behind this method,
    /// which holds 32 frames. The background task never waits on it: a frame
    /// of any kind above that finds the channel full is dropped, with a
    /// `tracing::warn!` in the log. An application that consumes only through
    /// `Subscription` handles does not have to call this at all; one that
    /// needs every ERROR must keep reading it.
    ///
    /// # Example
    ///
    /// ```no_run
    /// use iridium_stomp::ReceivedFrame;
    ///
    /// # async fn example(conn: iridium_stomp::Connection) {
    /// while let Some(received) = conn.next_frame().await {
    ///     match received {
    ///         ReceivedFrame::Frame(frame) => {
    ///             println!("Got {}: {:?}", frame.command, frame.body);
    ///         }
    ///         ReceivedFrame::Error(err) => {
    ///             eprintln!("Server error: {}", err);
    ///             break;
    ///         }
    ///         // `ReceivedFrame` is non-exhaustive.
    ///         _ => {}
    ///     }
    /// }
    /// # }
    /// ```
    pub async fn next_frame(&self) -> Option<ReceivedFrame> {
        let mut rx = self.inbound_rx.lock().await;
        let frame = rx.recv().await?;

        // Convert ERROR frames to ServerError for better ergonomics
        if frame.command == "ERROR" {
            Some(ReceivedFrame::Error(ServerError::from_frame(frame)))
        } else {
            Some(ReceivedFrame::Frame(frame))
        }
    }

    /// Gracefully shut down the connection.
    ///
    /// Performs the STOMP 1.2 shutdown sequence: sends a DISCONNECT frame
    /// carrying a `receipt` header, waits for the broker's RECEIPT, then stops
    /// the background task and closes the socket.
    ///
    /// Because frames are written in the order they are submitted, and the
    /// broker only answers a DISCONNECT once it has processed what came before,
    /// a confirmed close also proves that everything previously sent on this
    /// connection reached the broker.
    ///
    /// # Returns
    /// `Ok(())` once the broker has confirmed the DISCONNECT.
    /// `Err(ConnError::ReceiptTimeout)` if it did not answer within the
    /// disconnect timeout, or another `ConnError` if the DISCONNECT could not be
    /// submitted or was rejected. A broker that has stopped reading altogether
    /// can leave no room to queue the DISCONNECT; that is reported as a
    /// `ConnError::Io` of kind [`TimedOut`](std::io::ErrorKind::TimedOut) once
    /// the same timeout has passed.
    ///
    /// **The connection is torn down either way.** An error reports that the
    /// shutdown was not clean - that the broker may not have run whatever it
    /// does on a protocol-level disconnect, such as transactional rollback or
    /// durable subscription cleanup - not that the connection is still open.
    /// Callers with nothing to do about that may discard the result.
    ///
    /// The wait is bounded by [`ConnectOptions::disconnect_timeout`], defaulting
    /// to [`DEFAULT_DISCONNECT_TIMEOUT`](Connection::DEFAULT_DISCONNECT_TIMEOUT),
    /// so an unresponsive broker cannot make `close` hang.
    ///
    /// # Example
    /// ```ignore
    /// // Report an unclean shutdown.
    /// conn.close().await?;
    ///
    /// // Or shut down best-effort.
    /// let _ = conn.close().await;
    /// ```
    pub async fn close(self) -> Result<(), ConnError> {
        // Queued frames are written before this one, and the broker answers the
        // receipt only after processing them, so awaiting it drains the outbound
        // queue rather than abandoning it at the shutdown signal below.
        //
        // The timeout covers queuing the DISCONNECT as well as the wait for
        // its receipt. When the broker has stopped reading, the outbound
        // queue is full and stays full, and an unbounded wait for room in it
        // would never reach the shutdown signal below (#133).
        let started = tokio::time::Instant::now();
        let submitted = tokio::time::timeout(
            self.disconnect_timeout,
            self.send_frame_with_receipt(Frame::new("DISCONNECT")),
        )
        .await;
        let result = match submitted {
            Ok(Ok(handle)) => {
                let left = self.disconnect_timeout.saturating_sub(started.elapsed());
                handle.wait(left).await
            }
            Ok(Err(err)) => Err(err),
            Err(_elapsed) => Err(ConnError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "DISCONNECT could not be queued within the disconnect timeout",
            ))),
        };

        // Tear down regardless of how the broker answered: the caller asked for
        // the connection to close, and `result` reports only whether it got to
        // do so cleanly.
        let _ = self.shutdown_tx.send(());

        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use tokio::sync::mpsc;

    // Helper to build a MESSAGE frame with given message-id and subscription/destination headers
    fn make_message(
        message_id: &str,
        subscription: Option<&str>,
        destination: Option<&str>,
    ) -> Frame {
        let mut f = Frame::new("MESSAGE");
        f = f.header("message-id", message_id);
        if let Some(s) = subscription {
            f = f.header("subscription", s);
        }
        if let Some(d) = destination {
            f = f.header("destination", d);
        }
        f
    }

    /// The broker's end of one loopback connection, played by a test script
    /// on a plain thread. Frames go both ways as raw text, NUL included, so a
    /// script reads like the wire.
    struct StubBroker {
        wire: BufReader<TcpStream>,
    }

    impl StubBroker {
        /// Listen on a loopback port and run `script` against the first
        /// client to connect. Returns the address to dial and the thread.
        fn spawn(
            script: impl FnOnce(StubBroker) + Send + 'static,
        ) -> (String, thread::JoinHandle<()>) {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let thread = thread::spawn(move || {
                let (socket, _) = listener.accept().unwrap();
                script(StubBroker {
                    wire: BufReader::new(socket),
                });
            });
            (addr, thread)
        }

        /// The client's next frame, through its terminating NUL.
        fn recv(&mut self) -> String {
            let mut raw = Vec::new();
            self.wire.read_until(b'\0', &mut raw).unwrap();
            assert_eq!(raw.last(), Some(&b'\0'), "client closed mid-frame");
            String::from_utf8(raw).unwrap()
        }

        fn send(&mut self, raw: &str) {
            let socket = self.wire.get_mut();
            socket.write_all(raw.as_bytes()).unwrap();
            socket.flush().unwrap();
        }

        /// Take the client's CONNECT and accept it, with heart-beats off.
        fn accept_connect(&mut self) {
            let connect = self.recv();
            assert!(
                connect.starts_with("CONNECT\n"),
                "expected CONNECT, got {connect:?}"
            );
            self.send("CONNECTED\nversion:1.2\nheart-beat:0,0\n\n\0");
        }

        /// Keep the socket open a moment, so the client reads what was sent
        /// before it sees the close.
        fn linger(self) {
            thread::sleep(Duration::from_millis(100));
        }

        /// Keep the socket open until the client closes it.
        fn wait_for_close(mut self) {
            let mut rest = Vec::new();
            let _ = self.wire.read_to_end(&mut rest);
        }
    }

    /// Connect with a short disconnect timeout. These stubs do not answer a
    /// DISCONNECT, so the default would make every teardown wait out the full
    /// receipt timeout.
    async fn connect_for_test(addr: &str) -> Connection {
        Connection::connect_with_options(
            addr,
            "guest",
            "guest",
            "0,0",
            ConnectOptions::default().disconnect_timeout(Duration::from_millis(50)),
        )
        .await
        .unwrap()
    }

    /// Read a header from a raw frame the way a broker does: the first
    /// occurrence wins, and the name is matched case-insensitively.
    fn header_value<'a>(frame: &'a str, name: &str) -> &'a str {
        frame
            .lines()
            .find_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case(name).then_some(value)
            })
            .unwrap()
    }

    /// A broker that accepts the connection, waits `delay` after the first
    /// frame, and answers it with `reply(receipt id)`.
    fn answer_first_receipt(
        delay: Duration,
        reply: impl FnOnce(&str) -> String + Send + 'static,
    ) -> (String, thread::JoinHandle<()>) {
        StubBroker::spawn(move |mut broker| {
            broker.accept_connect();
            let frame = broker.recv();
            let receipt = header_value(&frame, "receipt").to_string();
            thread::sleep(delay);
            broker.send(&reply(&receipt));
            broker.linger();
        })
    }

    fn confirm(receipt: &str) -> String {
        format!("RECEIPT\nreceipt-id:{receipt}\n\n\0")
    }

    /// The ERROR a broker sends to refuse a frame, naming its receipt.
    fn refuse(receipt: &str) -> String {
        format!(
            "ERROR\nreceipt-id:{receipt}\nmessage:not authorized\n\nno write access to /queue/locked\0"
        )
    }

    /// Check that `result` is the `refuse` ERROR as a `FrameRejected`, and that
    /// the same ERROR still reaches `next_frame()`, where an application
    /// watching for broker errors looks. Returns the rejected receipt id.
    async fn assert_refused(conn: &Connection, result: Result<(), ConnError>) -> String {
        let err = match result {
            Err(ConnError::FrameRejected(err)) => err,
            other => panic!("expected FrameRejected, got {other:?}"),
        };
        assert_eq!(err.message, "not authorized");
        assert_eq!(
            err.body.as_deref(),
            Some("no write access to /queue/locked")
        );
        let receipt = err
            .receipt_id
            .clone()
            .expect("the refusal names its receipt");

        match tokio::time::timeout(Duration::from_secs(1), conn.next_frame()).await {
            Ok(Some(ReceivedFrame::Error(seen))) => {
                assert_eq!(seen.receipt_id.as_deref(), Some(receipt.as_str()));
            }
            other => panic!("expected the ERROR on next_frame(), got {other:?}"),
        }
        receipt
    }

    #[tokio::test]
    async fn connect_timeout_bounds_an_unreachable_broker() {
        // Bind, then drop the listener so the port is closed. A connect there
        // is refused immediately, and without a bound the retry loop would back
        // off and try again forever (#68). The bound must cut it short and hand
        // back the last I/O error it saw, not hang.
        let addr = {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap()
        };

        let start = std::time::Instant::now();
        let result = Connection::connect_with_options(
            &addr.to_string(),
            "guest",
            "guest",
            "0,0",
            ConnectOptions::default().connect_timeout(Duration::from_millis(200)),
        )
        .await;
        let elapsed = start.elapsed();

        // `Connection` is not `Debug`, so inspect the error side only.
        let err = result.err();
        assert!(
            matches!(err, Some(ConnError::Io(_))),
            "expected an Io error, got {:?}",
            err
        );
        // The first refusal is instant; the bound fires during the 1s backoff
        // sleep that follows, well under a second.
        assert!(
            elapsed < Duration::from_secs(1),
            "connect should have given up near the 200ms bound, took {:?}",
            elapsed
        );
    }

    #[tokio::test]
    async fn connect_timeout_surfaces_the_last_handshake_error() {
        // A broker that accepts the TCP connection then closes without ever
        // sending CONNECTED — a TLS-only port, say. The handshake fails with
        // ConnError::Protocol ("closed before CONNECTED received"), and the
        // bound must surface that real reason rather than a synthesized
        // timeout.
        let (addr, handle) = StubBroker::spawn(|mut broker| {
            broker.recv();
            // Drop the stream without answering: closed mid-handshake.
        });

        let result = Connection::connect_with_options(
            &addr,
            "guest",
            "guest",
            "0,0",
            ConnectOptions::default().connect_timeout(Duration::from_millis(200)),
        )
        .await;

        let err = result.err();
        assert!(
            matches!(err, Some(ConnError::Protocol(_))),
            "expected the handshake Protocol error, got {:?}",
            err
        );
        handle.join().unwrap();
    }

    #[tokio::test]
    async fn connect_timeout_does_not_disturb_a_reachable_broker() {
        // A generous bound must not interfere with a broker that answers
        // promptly: the connection still succeeds.
        let (addr, handle) = StubBroker::spawn(|mut broker| {
            broker.accept_connect();
            broker.linger();
        });

        let result = Connection::connect_with_options(
            &addr,
            "guest",
            "guest",
            "0,0",
            ConnectOptions::default()
                .connect_timeout(Duration::from_secs(5))
                .disconnect_timeout(Duration::from_millis(50)),
        )
        .await;

        assert!(
            result.is_ok(),
            "expected a connection, got error {:?}",
            result.as_ref().err()
        );
        handle.join().unwrap();
    }

    #[test]
    fn deliver_and_keep_parks_on_full_prunes_closed() {
        let msg = |n: u32| Frame::new("MESSAGE").header("message-id", n.to_string());
        let id_of = |f: Frame| f.get_header("message-id").unwrap().to_string();

        // A full channel is a slow-but-live consumer: keep the subscription and
        // park the message. Fill a capacity-1 channel so the next send is Full.
        let (tx, mut rx) = mpsc::channel::<Frame>(1);
        tx.try_send(msg(0)).unwrap();
        let mut full = SubscriptionEntry {
            id: "1".into(),
            sender: tx,
            ack: AckMode::Auto,
            headers: vec![],
            overflow: Overflow::default(),
            ended: Arc::new(OnceLock::new()),
            sent_on: SentOn::default(),
        };
        assert_eq!(
            deliver_and_keep(&mut full, "/queue/t", &msg(1)),
            Delivery::Taken,
            "a full (slow-consumer) channel must be kept, not pruned"
        );
        assert_eq!(
            deliver_and_keep(&mut full, "/queue/t", &msg(2)),
            Delivery::Taken
        );
        assert_eq!(full.overflow.queue.len(), 2, "both frames must be parked");
        assert!(full.overflow.warned);

        // Room for one: the oldest parked frame goes first, and a new frame
        // queues behind what is still parked instead of overtaking it.
        assert_eq!(id_of(rx.try_recv().unwrap()), "0");
        assert_eq!(
            deliver_and_keep(&mut full, "/queue/t", &msg(3)),
            Delivery::Taken
        );
        assert_eq!(id_of(rx.try_recv().unwrap()), "1");
        assert!(drain_overflow(&mut full));
        assert_eq!(id_of(rx.try_recv().unwrap()), "2");
        assert!(drain_overflow(&mut full));
        assert_eq!(id_of(rx.try_recv().unwrap()), "3");
        assert!(full.overflow.queue.is_empty());

        // A closed channel means the receiving Subscription was dropped: prune,
        // and discard whatever was parked for it.
        assert_eq!(
            deliver_and_keep(&mut full, "/queue/t", &msg(4)),
            Delivery::Taken
        );
        assert_eq!(
            deliver_and_keep(&mut full, "/queue/t", &msg(5)),
            Delivery::Taken
        );
        assert_eq!(full.overflow.queue.len(), 1);
        drop(rx);
        assert_eq!(
            deliver_and_keep(&mut full, "/queue/t", &msg(6)),
            Delivery::Closed,
            "a closed channel (dropped receiver) must be pruned"
        );
        assert!(full.overflow.queue.is_empty());

        let (tx, rx) = mpsc::channel::<Frame>(1);
        drop(rx);
        let mut closed = SubscriptionEntry {
            id: "2".into(),
            sender: tx,
            ack: AckMode::Auto,
            headers: vec![],
            overflow: Overflow::default(),
            ended: Arc::new(OnceLock::new()),
            sent_on: SentOn::default(),
        };
        assert_eq!(
            deliver_and_keep(&mut closed, "/queue/t", &msg(0)),
            Delivery::Closed,
            "a closed channel (dropped receiver) must be pruned"
        );
    }

    #[test]
    fn overflow_limit_bounds_parking_and_each_episode_is_logged() {
        let msg = |n: u32| Frame::new("MESSAGE").header("message-id", n.to_string());
        let (tx, mut rx) = mpsc::channel::<Frame>(1);
        let mut entry = SubscriptionEntry {
            id: "1".into(),
            sender: tx,
            ack: AckMode::Auto,
            headers: vec![],
            overflow: Overflow::new(2, 1),
            ended: Arc::new(OnceLock::new()),
            sent_on: SentOn::default(),
        };

        // One in the channel, two parked: at the limit, not past it.
        for n in 0..3 {
            assert_eq!(
                deliver_and_keep(&mut entry, "/queue/t", &msg(n)),
                Delivery::Taken
            );
        }
        assert_eq!(entry.overflow.queue.len(), 2);
        assert!(entry.overflow.warned, "the first episode must be logged");
        // Capacity 1: logged at depth 1 and again at 2, next at 4.
        assert_eq!(entry.overflow.warn_at, 4);

        // Draining to empty ends the episode...
        for _ in 0..2 {
            rx.try_recv().unwrap();
            assert!(drain_overflow(&mut entry));
        }
        assert!(entry.overflow.queue.is_empty());
        assert!(
            !entry.overflow.warned,
            "draining to empty must re-arm the log"
        );
        assert_eq!(entry.overflow.warn_at, 0);

        // ...so the next one is logged again.
        assert_eq!(
            deliver_and_keep(&mut entry, "/queue/t", &msg(3)),
            Delivery::Taken
        );
        assert!(entry.overflow.warned, "the second episode must be logged");

        // Past the limit the frame is refused and nothing more is parked.
        assert_eq!(
            deliver_and_keep(&mut entry, "/queue/t", &msg(4)),
            Delivery::Taken
        );
        assert_eq!(
            deliver_and_keep(&mut entry, "/queue/t", &msg(5)),
            Delivery::Overflowed
        );
        assert_eq!(entry.overflow.queue.len(), 2);

        // A limit of zero means no parking at all.
        let (tx, _rx) = mpsc::channel::<Frame>(1);
        let mut none = SubscriptionEntry {
            id: "2".into(),
            sender: tx,
            ack: AckMode::Auto,
            headers: vec![],
            overflow: Overflow::new(0, 1),
            ended: Arc::new(OnceLock::new()),
            sent_on: SentOn::default(),
        };
        assert_eq!(
            deliver_and_keep(&mut none, "/queue/t", &msg(0)),
            Delivery::Taken
        );
        assert_eq!(
            deliver_and_keep(&mut none, "/queue/t", &msg(1)),
            Delivery::Overflowed
        );
        assert!(none.overflow.queue.is_empty());
    }

    #[tokio::test]
    async fn overflowed_client_subscription_leaves_nothing_pending() {
        let (addr, server) = StubBroker::spawn(|mut broker| {
            broker.accept_connect();

            let subscribe = broker.recv();
            let sub_id = header_value(&subscribe, "id").to_string();
            // Capacity 1 and a limit of 2: the fourth message trips it.
            let mut burst = String::new();
            for n in 0..10 {
                burst.push_str(&format!(
                    "MESSAGE\nsubscription:{sub_id}\nmessage-id:m{n}\ndestination:/queue/t\n\n\0"
                ));
            }
            broker.send(&burst);

            // The UNSUBSCRIBE and the client's SEND race; take them in
            // either order.
            let mut unsubscribed = false;
            let mut receipt_id = None;
            while !unsubscribed || receipt_id.is_none() {
                let frame = broker.recv();
                if frame.starts_with("UNSUBSCRIBE") {
                    assert_eq!(header_value(&frame, "id"), sub_id);
                    unsubscribed = true;
                } else {
                    receipt_id = Some(header_value(&frame, "receipt").to_string());
                }
            }
            broker.send(&confirm(&receipt_id.unwrap()));
            broker.linger();
        });

        let conn = connect_for_test(&addr).await;
        let options = crate::subscription::SubscriptionOptions::default()
            .channel_capacity(1)
            .overflow_limit(2);
        let sub = conn
            .subscribe_with_options("/queue/t", AckMode::ClientIndividual, options)
            .await
            .unwrap();
        let mut rx = sub.into_receiver();

        conn.send_frame_confirmed(
            Frame::new("SEND").header("destination", "/queue/out"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();

        assert!(
            conn.subscriptions.lock().await.is_empty(),
            "the overflowed subscription must be removed"
        );
        assert!(
            conn.pending.lock().await.is_empty(),
            "a failed subscription must not leave pending messages behind"
        );
        assert_eq!(
            rx.recv().await.unwrap().get_header("message-id"),
            Some("m0")
        );
        assert!(rx.recv().await.is_none());

        let _ = conn.close().await;
        server.join().unwrap();
    }

    #[tokio::test]
    async fn message_for_a_closed_subscription_leaves_nothing_pending() {
        let (addr, server) = StubBroker::spawn(|mut broker| {
            broker.accept_connect();

            let subscribe = broker.recv();
            let sub_id = header_value(&subscribe, "id").to_string();
            // By the time the SEND arrives the client has dropped the receiver.
            let send = broker.recv();
            let receipt_id = header_value(&send, "receipt");
            broker.send(&format!(
                "MESSAGE\nsubscription:{sub_id}\nmessage-id:m1\ndestination:/queue/t\n\n\0{}",
                confirm(receipt_id)
            ));
            broker.linger();
        });

        let conn = connect_for_test(&addr).await;
        let sub = conn
            .subscribe("/queue/t", AckMode::ClientIndividual)
            .await
            .unwrap();
        // The entry stays registered; only the closed channel gives it away.
        drop(sub.into_receiver());

        conn.send_frame_confirmed(
            Frame::new("SEND").header("destination", "/queue/out"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();

        assert!(
            conn.subscriptions.lock().await.is_empty(),
            "the closed subscription must be pruned"
        );
        assert!(
            conn.pending.lock().await.is_empty(),
            "a pruned subscription must not leave a pending message behind"
        );

        let _ = conn.close().await;
        server.join().unwrap();
    }

    /// Deliver three messages to a client-individual subscription, ack none,
    /// let go of the subscription, and check `pending` forgot them (#117).
    async fn pending_is_forgotten(explicit_unsubscribe: bool) {
        let (addr, server) = StubBroker::spawn(|mut broker| {
            broker.accept_connect();

            let subscribe = broker.recv();
            let sub_id = header_value(&subscribe, "id").to_string();
            let mut burst = String::new();
            for n in 0..3 {
                burst.push_str(&format!(
                    "MESSAGE\nsubscription:{sub_id}\nmessage-id:m{n}\ndestination:/queue/t\n\n\0"
                ));
            }
            broker.send(&burst);

            // UNSUBSCRIBE, then the SEND whose receipt the client waits for.
            loop {
                let frame = broker.recv();
                if frame.starts_with("SEND") {
                    broker.send(&confirm(header_value(&frame, "receipt")));
                    break;
                }
            }
            broker.linger();
        });

        let conn = connect_for_test(&addr).await;
        let mut sub = conn
            .subscribe("/queue/t", AckMode::ClientIndividual)
            .await
            .unwrap();
        let sub_id = sub.id().to_string();
        for _ in 0..3 {
            sub.next().await.unwrap();
        }
        assert_eq!(
            conn.pending.lock().await.get(&sub_id).map(|q| q.len()),
            Some(3)
        );

        if explicit_unsubscribe {
            sub.unsubscribe().await.unwrap();
            assert!(
                !conn.pending.lock().await.contains_key(&sub_id),
                "unsubscribe must forget the subscription's pending messages"
            );
        } else {
            drop(sub);
        }

        // A round trip: the background task has written the UNSUBSCRIBE.
        conn.send_frame_confirmed(
            Frame::new("SEND").header("destination", "/queue/out"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert!(
            !conn.pending.lock().await.contains_key(&sub_id),
            "no pending queue may outlive its subscription"
        );

        let _ = conn.close().await;
        server.join().unwrap();
    }

    /// #137: a `Subscription` dropped while the registry is locked queues an
    /// UNSUBSCRIBE that knows nothing of its entry. If a MESSAGE gets there
    /// first, the loop prunes the entry for its closed receiver, and the
    /// record of which connection subscribed it must outlive that, or the
    /// UNSUBSCRIBE is skipped and the broker goes on delivering.
    #[tokio::test]
    async fn unsubscribe_is_sent_after_the_entry_was_pruned_first() {
        let (addr, server) = StubBroker::spawn(|mut broker| {
            broker.accept_connect();

            let subscribe = broker.recv();
            let sub_id = header_value(&subscribe, "id").to_string();
            // The client says when it holds the registry.
            let go = broker.recv();
            assert!(go.starts_with("SEND\n"), "expected SEND, got {go:?}");
            broker.send(&format!(
                "MESSAGE\nsubscription:{sub_id}\nmessage-id:m1\ndestination:/queue/t\n\n\0"
            ));

            let unsubscribe = broker.recv();
            assert!(
                unsubscribe.starts_with("UNSUBSCRIBE\n"),
                "expected UNSUBSCRIBE, got {unsubscribe:?}"
            );
            assert_eq!(header_value(&unsubscribe, "id"), sub_id);
            broker.linger();
        });

        let conn = connect_for_test(&addr).await;
        let sub = conn.subscribe("/queue/t", AckMode::Auto).await.unwrap();
        // Wait for the SUBSCRIBE to be written, and so recorded.
        for _ in 0..200 {
            let written = conn
                .subscriptions
                .lock()
                .await
                .values()
                .flatten()
                .any(|entry| entry.sent_on.get().is_some());
            if written {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        let registry = conn.subscriptions.lock().await;
        conn.send("/queue/go", "").await.unwrap();
        // The loop reads the MESSAGE and stops at the registry lock.
        tokio::time::sleep(Duration::from_millis(100)).await;
        // `Drop` cannot take the lock either: its UNSUBSCRIBE is queued
        // without a record, behind the MESSAGE the loop is holding.
        drop(sub);
        drop(registry);

        // If the UNSUBSCRIBE was skipped, the broker reads this DISCONNECT
        // in its place and fails.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _ = conn.close().await;
        server.join().unwrap();
    }

    /// An UNSUBSCRIBE is for the connection its SUBSCRIBE went out on, and
    /// the record says which with no entry left to ask.
    #[tokio::test]
    async fn unsubscribe_is_settled_by_the_record_alone() {
        let subscriptions: Mutex<Subscriptions> = Mutex::new(HashMap::new());
        let sent_on = SentOn::default();
        assert!(!settle_unsubscribe(&subscriptions, "1", &sent_on, 3).await);
        sent_on.set(2);
        assert!(!settle_unsubscribe(&subscriptions, "1", &sent_on, 3).await);
        sent_on.set(3);
        assert!(settle_unsubscribe(&subscriptions, "1", &sent_on, 3).await);
        // Once only: the record is cleared by the UNSUBSCRIBE it allowed.
        assert!(!settle_unsubscribe(&subscriptions, "1", &sent_on, 3).await);
        assert_eq!(sent_on.get(), None);
    }

    #[tokio::test]
    async fn unsubscribe_forgets_pending_messages() {
        pending_is_forgotten(true).await;
    }

    #[tokio::test]
    async fn dropping_a_subscription_forgets_pending_messages() {
        pending_is_forgotten(false).await;
    }

    #[tokio::test]
    async fn orphaned_pending_queue_is_swept_on_the_next_message() {
        let (addr, server) = StubBroker::spawn(|mut broker| {
            broker.accept_connect();

            let subscribe = broker.recv();
            let sub_id = header_value(&subscribe, "id").to_string();
            // First SEND: a bare RECEIPT, so the client knows the background
            // task is past its start-up `pending.clear()`.
            let send = broker.recv();
            broker.send(&confirm(header_value(&send, "receipt")));

            let send = broker.recv();
            let receipt_id = header_value(&send, "receipt");
            broker.send(&format!(
                "MESSAGE\nsubscription:{sub_id}\nmessage-id:m0\ndestination:/queue/t\n\n\0{}",
                confirm(receipt_id)
            ));
            broker.linger();
        });

        let conn = connect_for_test(&addr).await;
        let sub = conn
            .subscribe("/queue/t", AckMode::ClientIndividual)
            .await
            .unwrap();
        conn.send_frame_confirmed(
            Frame::new("SEND").header("destination", "/queue/out"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();

        // What a dropped `Subscription` leaves when its best-effort cleanup
        // loses both the `pending` lock and the outbound send.
        conn.pending.lock().await.insert(
            "gone".to_string(),
            VecDeque::from([PendingMessage::new(None, "old", 0)]),
        );

        conn.send_frame_confirmed(
            Frame::new("SEND").header("destination", "/queue/out"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();

        let p = conn.pending.lock().await;
        assert!(!p.contains_key("gone"), "the orphan queue must be swept");
        let live: Vec<&str> = p[sub.id()].iter().map(|m| m.message_id.as_str()).collect();
        assert_eq!(
            live,
            ["m0"],
            "the live subscription's record must be intact"
        );
        drop(p);

        let _ = conn.close().await;
        server.join().unwrap();
    }

    /// A connection whose broker answers SUBSCRIBE with three MESSAGEs in
    /// which `ack` and `message-id` differ, as ActiveMQ Classic sends them
    /// (#119). Returns the connection, the subscription and the three frames.
    async fn three_messages_with_differing_ack_headers(
        ack: AckMode,
    ) -> (Connection, crate::subscription::Subscription, Vec<Frame>) {
        let (addr, _) = StubBroker::spawn(|mut broker| {
            broker.accept_connect();
            let subscribe = broker.recv();
            let sub_id = header_value(&subscribe, "id").to_string();
            let mut burst = String::new();
            for n in 1..=3 {
                burst.push_str(&format!(
                    "MESSAGE\nsubscription:{sub_id}\nmessage-id:M{n}\nack:A{n}\ndestination:/queue/t\n\n\0"
                ));
            }
            broker.send(&burst);
            // Keep the socket open while the test acks.
            broker.wait_for_close();
        });

        let conn = connect_for_test(&addr).await;
        let mut sub = conn.subscribe("/queue/t", ack).await.unwrap();
        let mut frames = Vec::new();
        for _ in 0..3 {
            frames.push(sub.next().await.unwrap());
        }
        (conn, sub, frames)
    }

    async fn pending_message_ids(conn: &Connection, sub_id: &str) -> Vec<String> {
        conn.pending
            .lock()
            .await
            .get(sub_id)
            .map(|q| q.iter().map(|m| m.message_id.clone()).collect())
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn ack_by_either_header_or_by_frame_clears_pending() {
        let (conn, sub, frames) =
            three_messages_with_differing_ack_headers(AckMode::ClientIndividual).await;
        assert_eq!(
            pending_message_ids(&conn, sub.id()).await,
            ["M1", "M2", "M3"]
        );

        sub.ack("M1").await.unwrap();
        assert_eq!(pending_message_ids(&conn, sub.id()).await, ["M2", "M3"]);
        sub.nack("A2").await.unwrap();
        assert_eq!(pending_message_ids(&conn, sub.id()).await, ["M3"]);
        sub.ack_frame(&frames[2]).await.unwrap();
        assert!(!conn.pending.lock().await.contains_key(sub.id()));
    }

    #[tokio::test]
    async fn cumulative_ack_by_message_id_clears_everything_before_it() {
        let (conn, sub, _frames) = three_messages_with_differing_ack_headers(AckMode::Client).await;
        assert_eq!(pending_message_ids(&conn, sub.id()).await.len(), 3);

        sub.ack("M3").await.unwrap();
        assert!(!conn.pending.lock().await.contains_key(sub.id()));
    }

    /// `close` gives up on a full outbound queue at its timeout. A receipt
    /// registered before the frame had a place in the queue would then stay
    /// in the registry with nothing ever going to answer it.
    #[tokio::test]
    async fn a_cancelled_receipt_send_registers_nothing() {
        let (conn, mut out_rx) = setup_test_connection();
        while conn
            .outbound_tx
            .try_send(StompItem::Heartbeat.into())
            .is_ok()
        {}

        let send = conn.send_frame_with_receipt(Frame::new("DISCONNECT"));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), send)
                .await
                .is_err(),
            "the queue is full, so the send cannot have finished"
        );
        assert!(conn.pending_receipts.lock().await.is_empty());

        // With room in the queue the same call registers and queues as usual.
        out_rx.recv().await.unwrap();
        let handle = conn
            .send_frame_with_receipt(Frame::new("DISCONNECT"))
            .await
            .unwrap();
        assert!(
            conn.pending_receipts
                .lock()
                .await
                .contains_key(handle.receipt_id())
        );
    }

    #[tokio::test]
    async fn receipt_arriving_before_the_wait_is_not_lost() {
        // The broker answers with no delay, so the RECEIPT lands while the
        // caller is still holding the handle. Before #82 the background task
        // fired an orphaned sender and removed the registration, so the wait
        // below timed out on a frame the broker had already confirmed.
        let (addr, server) = answer_first_receipt(Duration::ZERO, confirm);

        let conn = connect_for_test(&addr).await;

        let handle = conn
            .send_frame_with_receipt(
                Frame::new("SEND")
                    .header("destination", "/queue/fast")
                    .set_body(b"payload".to_vec()),
            )
            .await
            .unwrap();

        // Let the response arrive and be dispatched before anyone awaits it.
        tokio::time::sleep(Duration::from_millis(200)).await;

        handle
            .wait(Duration::from_secs(2))
            .await
            .expect("RECEIPT delivered before the wait began must still resolve it");

        let _ = conn.close().await;
        server.join().unwrap();
    }

    #[tokio::test]
    async fn caller_supplied_receipt_header_is_replaced_not_appended() {
        // The stub echoes back the first receipt header it reads. If a
        // caller-set header survived, the broker would answer with that id
        // while the client tracked the generated one, and the wait would time
        // out. Mixed case, since header lookup is case-insensitive.
        let (addr, server) = answer_first_receipt(Duration::ZERO, confirm);

        let conn = connect_for_test(&addr).await;

        let handle = conn
            .send_frame_with_receipt(
                Frame::new("SEND")
                    .header("destination", "/queue/test")
                    .header("Receipt", "caller-set")
                    .set_body(b"payload".to_vec()),
            )
            .await
            .unwrap();

        assert_ne!(handle.receipt_id(), "caller-set");

        handle
            .wait(Duration::from_secs(2))
            .await
            .expect("generated receipt id must be the only one on the wire");

        let _ = conn.close().await;
        server.join().unwrap();
    }

    #[tokio::test]
    async fn closing_does_not_wait_on_a_peer_that_stopped_reading() {
        let (ours, _theirs) = tokio::io::duplex(1);
        let mut wire = Framed::new(ours, StompCodec::new());
        wire.feed(StompItem::Frame(Frame::new("SEND")))
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), close_transport(&mut wire))
            .await
            .expect("the close was held up");
    }

    #[test]
    fn an_ack_from_an_earlier_connection_is_not_written() {
        // An ACK still queued when its connection dropped is dropped too,
        // instead of reaching the next session under an id it never issued
        // (#118). Anything else is written whatever the connection.
        let ack = |session| Outbound::Ack {
            frame: Frame::new("ACK").header("id", "m1"),
            session,
        };
        assert!(ack(3).writable_in(3).is_some());
        assert!(ack(2).writable_in(3).is_none());
        let send = Outbound::from(StompItem::Frame(Frame::new("SEND")));
        assert!(send.writable_in(3).is_some());
    }

    #[tokio::test]
    async fn the_first_connection_does_not_replay_subscriptions() {
        // Subscriptions are replayed only after a reconnect (#72). On the
        // connection `connect` made, the caller's SUBSCRIBE is the only one.
        let (addr, broker) = StubBroker::spawn(|mut broker| {
            broker.accept_connect();
            let mut subscribes = 0;
            loop {
                let frame = broker.recv();
                if frame.starts_with("SUBSCRIBE\n") {
                    subscribes += 1;
                } else if frame.starts_with("SEND\n") {
                    assert_eq!(
                        subscribes, 1,
                        "only the caller's SUBSCRIBE may precede the SEND"
                    );
                    broker.send(&confirm(header_value(&frame, "receipt")));
                    break;
                }
            }
            broker.linger();
        });
        let conn = connect_for_test(&addr).await;
        let _sub = conn.subscribe("/queue/t", AckMode::Auto).await.unwrap();
        // The SEND goes out behind anything the background task queued.
        conn.send_frame_confirmed(
            Frame::new("SEND").header("destination", "/queue/out"),
            Duration::from_secs(2),
        )
        .await
        .unwrap();

        let _ = conn.close().await;
        broker.join().unwrap();
    }

    #[tokio::test]
    async fn a_refused_confirmed_send_fails_with_the_brokers_error() {
        let (addr, broker) = answer_first_receipt(Duration::ZERO, refuse);
        let conn = connect_for_test(&addr).await;

        let sent = conn
            .send_frame_confirmed(
                Frame::new("SEND").header("destination", "/queue/locked"),
                Duration::from_secs(2),
            )
            .await;
        assert_refused(&conn, sent).await;

        let _ = conn.close().await;
        broker.join().unwrap();
    }

    #[tokio::test]
    async fn a_refusal_settles_a_handle_already_being_awaited() {
        // The ERROR lands after `wait` has begun: the other order from the
        // test above, where it can arrive before anyone is waiting.
        let (addr, broker) = answer_first_receipt(Duration::from_millis(100), refuse);
        let conn = connect_for_test(&addr).await;

        let handle = conn
            .send_frame_with_receipt(Frame::new("SEND").header("destination", "/queue/locked"))
            .await
            .unwrap();
        let ours = handle.receipt_id().to_string();
        let refused = assert_refused(&conn, handle.wait(Duration::from_secs(2)).await).await;
        assert_eq!(refused, ours);

        let _ = conn.close().await;
        broker.join().unwrap();
    }

    #[tokio::test]
    async fn test_cumulative_ack_removes_prefix() {
        // setup channels
        let (out_tx, mut out_rx) = mpsc::channel::<Outbound>(8);
        let (_in_tx, in_rx) = mpsc::channel::<Frame>(8);
        let (shutdown_tx, _) = broadcast::channel::<()>(1);

        let subscriptions: Arc<Mutex<Subscriptions>> = Arc::new(Mutex::new(HashMap::new()));
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));

        let sub_id_counter = Arc::new(AtomicU64::new(1));

        // create a subscription entry s1 with client (cumulative) ack
        let (sub_sender, _sub_rx) = mpsc::channel::<Frame>(4);
        {
            let mut map = subscriptions.lock().await;
            map.insert(
                "/queue/x".to_string(),
                vec![SubscriptionEntry {
                    id: "s1".to_string(),
                    sender: sub_sender,
                    ack: AckMode::Client,
                    headers: Vec::new(),
                    overflow: Overflow::default(),
                    ended: Arc::new(OnceLock::new()),
                    sent_on: SentOn::default(),
                }],
            );
        }

        // fill pending queue for s1: m1,m2,m3
        {
            let mut p = pending.lock().await;
            let mut q = VecDeque::new();
            q.push_back(PendingMessage::new(None, "m1", 0));
            q.push_back(PendingMessage::new(None, "m2", 0));
            q.push_back(PendingMessage::new(None, "m3", 0));
            p.insert("s1".to_string(), q);
        }

        let conn = Connection {
            outbound_tx: out_tx,
            inbound_rx: Arc::new(Mutex::new(in_rx)),
            shutdown_tx,
            subscriptions: subscriptions.clone(),
            sub_id_counter,
            pending: pending.clone(),
            pending_receipts: Arc::new(Mutex::new(HashMap::new())),
            disconnect_timeout: Connection::DEFAULT_DISCONNECT_TIMEOUT,
        };

        // ack m2 cumulatively: should remove m1 and m2, leaving m3
        conn.ack("s1", "m2").await.expect("ack failed");

        // verify pending for s1 contains only m3
        {
            let p = pending.lock().await;
            let q = p.get("s1").expect("missing s1");
            assert_eq!(q.len(), 1);
            assert_eq!(q.front().unwrap().message_id, "m3");
        }

        // verify an ACK frame was emitted
        if let Some(item) = out_rx.recv().await {
            match item.into_frame() {
                Some(f) => assert_eq!(f.command, "ACK"),
                None => panic!("expected frame"),
            }
        } else {
            panic!("no outbound frame sent")
        }
    }

    #[tokio::test]
    async fn test_client_individual_ack_removes_only_one() {
        // setup channels
        let (out_tx, mut out_rx) = mpsc::channel::<Outbound>(8);
        let (_in_tx, in_rx) = mpsc::channel::<Frame>(8);
        let (shutdown_tx, _) = broadcast::channel::<()>(1);

        let subscriptions: Arc<Mutex<Subscriptions>> = Arc::new(Mutex::new(HashMap::new()));
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));

        let sub_id_counter = Arc::new(AtomicU64::new(1));

        // create a subscription entry s2 with client-individual ack
        let (sub_sender, _sub_rx) = mpsc::channel::<Frame>(4);
        {
            let mut map = subscriptions.lock().await;
            map.insert(
                "/queue/y".to_string(),
                vec![SubscriptionEntry {
                    id: "s2".to_string(),
                    sender: sub_sender,
                    ack: AckMode::ClientIndividual,
                    headers: Vec::new(),
                    overflow: Overflow::default(),
                    ended: Arc::new(OnceLock::new()),
                    sent_on: SentOn::default(),
                }],
            );
        }

        // fill pending queue for s2: a,b,c
        {
            let mut p = pending.lock().await;
            let mut q = VecDeque::new();
            q.push_back(PendingMessage::new(None, "a", 0));
            q.push_back(PendingMessage::new(None, "b", 0));
            q.push_back(PendingMessage::new(None, "c", 0));
            p.insert("s2".to_string(), q);
        }

        let conn = Connection {
            outbound_tx: out_tx,
            inbound_rx: Arc::new(Mutex::new(in_rx)),
            shutdown_tx,
            subscriptions: subscriptions.clone(),
            sub_id_counter,
            pending: pending.clone(),
            pending_receipts: Arc::new(Mutex::new(HashMap::new())),
            disconnect_timeout: Connection::DEFAULT_DISCONNECT_TIMEOUT,
        };

        // ack only 'b' individually
        conn.ack("s2", "b").await.expect("ack failed");

        // verify pending for s2 contains a and c
        {
            let p = pending.lock().await;
            let q = p.get("s2").expect("missing s2");
            assert_eq!(q.len(), 2);
            assert_eq!(q[0].message_id, "a");
            assert_eq!(q[1].message_id, "c");
        }

        // verify an ACK frame was emitted
        if let Some(item) = out_rx.recv().await {
            match item.into_frame() {
                Some(f) => assert_eq!(f.command, "ACK"),
                None => panic!("expected frame"),
            }
        } else {
            panic!("no outbound frame sent")
        }
    }

    #[tokio::test]
    async fn test_subscription_receive_delivers_message() {
        // setup channels
        let (out_tx, _out_rx) = mpsc::channel::<Outbound>(8);
        let (_in_tx, in_rx) = mpsc::channel::<Frame>(8);
        let (shutdown_tx, _) = broadcast::channel::<()>(1);

        let subscriptions: Arc<Mutex<Subscriptions>> = Arc::new(Mutex::new(HashMap::new()));
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));

        let sub_id_counter = Arc::new(AtomicU64::new(1));

        let conn = Connection {
            outbound_tx: out_tx,
            inbound_rx: Arc::new(Mutex::new(in_rx)),
            shutdown_tx,
            subscriptions: subscriptions.clone(),
            sub_id_counter,
            pending: pending.clone(),
            pending_receipts: Arc::new(Mutex::new(HashMap::new())),
            disconnect_timeout: Connection::DEFAULT_DISCONNECT_TIMEOUT,
        };

        // subscribe
        let subscription = conn
            .subscribe("/queue/test", AckMode::Auto)
            .await
            .expect("subscribe failed");

        // find the sender stored in the subscriptions map and push a message
        {
            let map = conn.subscriptions.lock().await;
            let vec = map.get("/queue/test").expect("missing subscription vec");
            let sender = &vec[0].sender;
            let f = make_message("m1", Some(&vec[0].id), Some("/queue/test"));
            sender.try_send(f).expect("send to subscription failed");
        }

        // consume from the subscription receiver
        let mut rx = subscription.into_receiver();
        if let Some(received) = rx.recv().await {
            assert_eq!(received.command, "MESSAGE");
            // message-id header should be present
            let mut found = false;
            for (k, _v) in &received.headers {
                if k.to_lowercase() == "message-id" {
                    found = true;
                    break;
                }
            }
            assert!(found, "message-id header missing");
        } else {
            panic!("no message received on subscription")
        }
    }

    #[tokio::test]
    async fn test_subscription_ack_removes_pending_and_sends_ack() {
        // setup channels
        let (out_tx, mut out_rx) = mpsc::channel::<Outbound>(8);
        let (_in_tx, in_rx) = mpsc::channel::<Frame>(8);
        let (shutdown_tx, _) = broadcast::channel::<()>(1);

        let subscriptions: Arc<Mutex<Subscriptions>> = Arc::new(Mutex::new(HashMap::new()));
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));

        let sub_id_counter = Arc::new(AtomicU64::new(1));

        let conn = Connection {
            outbound_tx: out_tx,
            inbound_rx: Arc::new(Mutex::new(in_rx)),
            shutdown_tx,
            subscriptions: subscriptions.clone(),
            sub_id_counter,
            pending: pending.clone(),
            pending_receipts: Arc::new(Mutex::new(HashMap::new())),
            disconnect_timeout: Connection::DEFAULT_DISCONNECT_TIMEOUT,
        };

        // subscribe with client ack
        let subscription = conn
            .subscribe("/queue/ack", AckMode::Client)
            .await
            .expect("subscribe failed");

        let sub_id = subscription.id().to_string();

        // drain any initial outbound frames (SUBSCRIBE) emitted by subscribe()
        while out_rx.try_recv().is_ok() {}

        // populate pending queue for this subscription
        {
            let mut p = conn.pending.lock().await;
            let mut q = VecDeque::new();
            q.push_back(PendingMessage::new(None, "mid-1", 0));
            p.insert(sub_id.clone(), q);
        }

        // ack the message via the subscription helper
        subscription.ack("mid-1").await.expect("ack failed");

        // ensure pending queue no longer contains the message
        {
            let p = conn.pending.lock().await;
            assert!(p.get(&sub_id).is_none() || p.get(&sub_id).unwrap().is_empty());
        }

        // verify an ACK frame was emitted
        if let Some(item) = out_rx.recv().await {
            match item.into_frame() {
                Some(f) => assert_eq!(f.command, "ACK"),
                None => panic!("expected frame"),
            }
        } else {
            panic!("no outbound frame sent")
        }
    }

    // Helper function to create a test connection and output receiver
    fn setup_test_connection() -> (Connection, mpsc::Receiver<Outbound>) {
        let (out_tx, out_rx) = mpsc::channel::<Outbound>(8);
        let (_in_tx, in_rx) = mpsc::channel::<Frame>(8);
        let (shutdown_tx, _) = broadcast::channel::<()>(1);

        let subscriptions: Arc<Mutex<Subscriptions>> = Arc::new(Mutex::new(HashMap::new()));
        let pending: Arc<Mutex<PendingMap>> = Arc::new(Mutex::new(HashMap::new()));
        let sub_id_counter = Arc::new(AtomicU64::new(1));

        let conn = Connection {
            outbound_tx: out_tx,
            inbound_rx: Arc::new(Mutex::new(in_rx)),
            shutdown_tx,
            subscriptions,
            sub_id_counter,
            pending,
            pending_receipts: Arc::new(Mutex::new(HashMap::new())),
            disconnect_timeout: Connection::DEFAULT_DISCONNECT_TIMEOUT,
        };

        (conn, out_rx)
    }

    // Helper function to verify a frame with a transaction header
    fn verify_transaction_frame(frame: Frame, expected_command: &str, expected_tx_id: &str) {
        assert_eq!(frame.command, expected_command);
        assert!(
            frame
                .headers
                .iter()
                .any(|(k, v)| k == "transaction" && v == expected_tx_id),
            "transaction header with id '{}' not found",
            expected_tx_id
        );
    }

    #[tokio::test]
    async fn an_ack_for_an_unmanaged_subscription_is_sent_as_given() {
        // A subscription made with a raw SUBSCRIBE has nothing pending to
        // check against, so its acks go out unchanged. Only subscriptions the
        // library manages skip ids that are not outstanding (#118).
        let (conn, mut out_rx) = setup_test_connection();

        conn.ack("raw-sub", "m7").await.unwrap();

        // `ack` has queued the frame by the time it returns.
        let frame = out_rx
            .try_recv()
            .ok()
            .and_then(Outbound::into_frame)
            .expect("the ACK must be sent");
        assert_eq!(frame.command, "ACK");
        assert_eq!(frame.get_header("id"), Some("m7"));
        assert_eq!(frame.get_header("subscription"), Some("raw-sub"));
    }

    #[tokio::test]
    async fn test_begin_transaction_sends_frame() {
        let (conn, mut out_rx) = setup_test_connection();

        conn.begin("tx1").await.expect("begin failed");

        // verify BEGIN frame was emitted
        if let Some(f) = out_rx.recv().await.and_then(Outbound::into_frame) {
            verify_transaction_frame(f, "BEGIN", "tx1");
        } else {
            panic!("no outbound frame sent")
        }
    }

    #[tokio::test]
    async fn test_commit_transaction_sends_frame() {
        let (conn, mut out_rx) = setup_test_connection();

        conn.commit("tx1").await.expect("commit failed");

        // verify COMMIT frame was emitted
        if let Some(f) = out_rx.recv().await.and_then(Outbound::into_frame) {
            verify_transaction_frame(f, "COMMIT", "tx1");
        } else {
            panic!("no outbound frame sent")
        }
    }

    #[tokio::test]
    async fn test_abort_transaction_sends_frame() {
        let (conn, mut out_rx) = setup_test_connection();

        conn.abort("tx1").await.expect("abort failed");

        // verify ABORT frame was emitted
        if let Some(f) = out_rx.recv().await.and_then(Outbound::into_frame) {
            verify_transaction_frame(f, "ABORT", "tx1");
        } else {
            panic!("no outbound frame sent")
        }
    }

    #[tokio::test]
    async fn test_send_convenience_produces_correct_frame() {
        let (conn, mut out_rx) = setup_test_connection();

        conn.send("/queue/events", "hello world")
            .await
            .expect("send failed");

        if let Some(f) = out_rx.recv().await.and_then(Outbound::into_frame) {
            assert_eq!(f.command, "SEND");
            assert_eq!(f.get_header("destination"), Some("/queue/events"));
            assert_eq!(f.body, b"hello world");
        } else {
            panic!("no outbound frame sent")
        }
    }

    #[test]
    fn test_extract_destination_from_error_header() {
        // When ERROR frame has destination header, extract it directly
        let frame = Frame::new("ERROR")
            .header("message", "AMQ339016: Error creating STOMP subscription")
            .header("destination", "/topic/test.restricted");

        let dest = extract_destination_from_error(&frame);
        assert_eq!(dest, Some("/topic/test.restricted".to_string()));
    }

    #[test]
    fn test_extract_destination_from_error_message() {
        // When destination is in message header text
        let frame = Frame::new("ERROR").header(
            "message",
            "AMQ339016: Error creating subscription for /topic/test.restricted",
        );

        let dest = extract_destination_from_error(&frame);
        assert_eq!(dest, Some("/topic/test.restricted".to_string()));
    }

    #[test]
    fn test_extract_destination_from_error_body() {
        // When destination is in body text
        let frame = Frame::new("ERROR")
            .header("message", "AMQ339016: Error creating subscription")
            .set_body(b"User guest is not authorized for /queue/orders".to_vec());

        let dest = extract_destination_from_error(&frame);
        assert_eq!(dest, Some("/queue/orders".to_string()));
    }

    #[test]
    fn test_extract_destination_from_error_none() {
        // When no destination can be identified
        let frame = Frame::new("ERROR").header("message", "Generic error without destination info");

        let dest = extract_destination_from_error(&frame);
        assert_eq!(dest, None);
    }

    #[test]
    fn test_extract_destination_from_error_with_trailing_punct() {
        // When destination has trailing punctuation
        let frame = Frame::new("ERROR").header(
            "message",
            "Error for /topic/events, please check permissions",
        );

        let dest = extract_destination_from_error(&frame);
        assert_eq!(dest, Some("/topic/events".to_string()));
    }

    #[test]
    fn test_extract_subscription_id_from_error_artemis_format() {
        // Artemis format: "AMQ339016 Error creating subscription 1"
        let frame =
            Frame::new("ERROR").header("message", "AMQ339016 Error creating subscription 1");

        let sub_id = extract_subscription_id_from_error(&frame);
        assert_eq!(sub_id, Some("1".to_string()));
    }

    #[test]
    fn test_extract_subscription_id_from_error_numeric() {
        // Multiple digit subscription ID
        let frame = Frame::new("ERROR").header("message", "Error for subscription 123 on server");

        let sub_id = extract_subscription_id_from_error(&frame);
        assert_eq!(sub_id, Some("123".to_string()));
    }

    #[test]
    fn test_extract_subscription_id_from_error_none() {
        // No subscription ID in error
        let frame = Frame::new("ERROR").header("message", "Generic connection error");

        let sub_id = extract_subscription_id_from_error(&frame);
        assert_eq!(sub_id, None);
    }

    #[tokio::test]
    async fn test_lookup_destination_by_sub_id() {
        let subscriptions: Arc<Mutex<Subscriptions>> = Arc::new(Mutex::new(HashMap::new()));
        let (sender, _rx) = mpsc::channel::<Frame>(4);

        // Add a subscription
        {
            let mut map = subscriptions.lock().await;
            map.insert(
                "/topic/test.restricted".to_string(),
                vec![SubscriptionEntry {
                    id: "1".to_string(),
                    sender,
                    ack: AckMode::Auto,
                    headers: Vec::new(),
                    overflow: Overflow::default(),
                    ended: Arc::new(OnceLock::new()),
                    sent_on: SentOn::default(),
                }],
            );
        }

        // Should find the destination
        let dest = lookup_destination_by_sub_id("1", &subscriptions).await;
        assert_eq!(dest, Some("/topic/test.restricted".to_string()));

        // Should not find non-existent subscription
        let dest = lookup_destination_by_sub_id("999", &subscriptions).await;
        assert_eq!(dest, None);
    }
}
