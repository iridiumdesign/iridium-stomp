//! `stomps://` against an in-process broker whose certificates are made up
//! on the spot.
#![cfg(feature = "tls")]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use iridium_stomp::{
    AckMode, ConnError, ConnectOptions, Connection, Frame, ProxyOptions, StompCodec, StompItem,
    TlsOptions,
};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::crypto::aws_lc_rs;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::server::WebPkiClientVerifier;
use tokio_rustls::rustls::{NamedGroup, RootCertStore, ServerConfig};
use tokio_util::codec::Framed;

const WAIT: Duration = Duration::from_secs(10);

/// A directory of PEM files, removed when the test is done with it.
struct Pki {
    dir: PathBuf,
}

impl Pki {
    /// `ca.pem`, and `server` and `client` certificates it signed. The
    /// server's is for `server_name`.
    fn new(test: &str, server_name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("iridium-tls-{test}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        let ca_key = KeyPair::generate().unwrap();
        let mut ca = CertificateParams::new(Vec::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca_cert = ca.self_signed(&ca_key).unwrap();
        std::fs::write(dir.join("ca.pem"), ca_cert.pem()).unwrap();

        let issuer = Issuer::new(ca, ca_key);
        for (file, name) in [("server", server_name), ("client", "client.test")] {
            let key = KeyPair::generate().unwrap();
            let cert = CertificateParams::new(vec![name.to_string()])
                .unwrap()
                .signed_by(&key, &issuer)
                .unwrap();
            std::fs::write(dir.join(format!("{file}.pem")), cert.pem()).unwrap();
            std::fs::write(dir.join(format!("{file}.key")), key.serialize_pem()).unwrap();
        }
        Pki { dir }
    }

    fn path(&self, file: &str) -> PathBuf {
        self.dir.join(file)
    }

    fn trusting_ca(&self) -> TlsOptions {
        TlsOptions::new().ca_file(self.path("ca.pem"))
    }

    fn acceptor(&self, require_client_cert: bool) -> TlsAcceptor {
        let provider = Arc::new(aws_lc_rs::default_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap();
        let builder = if require_client_cert {
            let mut roots = RootCertStore::empty();
            roots
                .add(CertificateDer::from_pem_file(self.path("ca.pem")).unwrap())
                .unwrap();
            builder.with_client_cert_verifier(
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                    .build()
                    .unwrap(),
            )
        } else {
            builder.with_no_client_auth()
        };
        let config = builder
            .with_single_cert(
                vec![CertificateDer::from_pem_file(self.path("server.pem")).unwrap()],
                PrivateKeyDer::from_pem_file(self.path("server.key")).unwrap(),
            )
            .unwrap();
        TlsAcceptor::from(Arc::new(config))
    }
}

impl Drop for Pki {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// A broker that confirms receipts and hands every SEND to the subscription
/// it last saw. A SEND to `/hang-up` makes it drop the connection. Reports the
/// commands it receives, and `EOF` or `ERR` for how each session ended.
async fn broker(acceptor: TlsAcceptor) -> (u16, mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let tls = match acceptor.accept(tcp).into_fallible().await {
                Ok(tls) => tls,
                Err((_, mut tcp)) => {
                    // The alert has been sent. Read until the client is gone:
                    // closing on unread data would reset the connection, and
                    // the alert could be lost with it.
                    let _ = tx.send("REFUSED".into());
                    tokio::spawn(async move {
                        let mut buf = [0u8; 1024];
                        while matches!(tcp.read(&mut buf).await, Ok(n) if n > 0) {}
                    });
                    continue;
                }
            };
            // Both ends support it, so anything else means the client has
            // stopped offering post-quantum key exchange.
            let group = tls.get_ref().1.negotiated_key_exchange_group();
            assert_eq!(group.unwrap().name(), NamedGroup::X25519MLKEM768);
            serve(Framed::new(tls, StompCodec::new()), &tx).await;
        }
    });
    (port, rx)
}

async fn serve(
    mut wire: Framed<tokio_rustls::server::TlsStream<tokio::net::TcpStream>, StompCodec>,
    events: &mpsc::UnboundedSender<String>,
) {
    let mut subscription = String::new();
    loop {
        let frame = match wire.next().await {
            Some(Ok(StompItem::Frame(frame))) => frame,
            Some(Ok(StompItem::Heartbeat)) => continue,
            end => {
                let how = if end.is_none() { "EOF" } else { "ERR" };
                let _ = events.send(how.into());
                return;
            }
        };
        let _ = events.send(frame.command.clone());
        let mut replies = Vec::new();
        match frame.command.as_str() {
            "CONNECT" => replies.push(Frame::new("CONNECTED").header("version", "1.2")),
            "SUBSCRIBE" => subscription = frame.get_header("id").unwrap().to_string(),
            "SEND" => {
                let destination = frame.get_header("destination").unwrap();
                if destination == "/hang-up" {
                    return;
                }
                replies.push(
                    Frame::new("MESSAGE")
                        .header("destination", destination)
                        .header("subscription", &subscription)
                        .header("message-id", "1")
                        .set_body(frame.body.clone()),
                );
            }
            _ => {}
        }
        if let Some(receipt) = frame.get_header("receipt") {
            replies.push(Frame::new("RECEIPT").header("receipt-id", receipt));
        }
        for reply in replies {
            wire.send(StompItem::Frame(reply)).await.unwrap();
        }
    }
}

/// Connect with no `connect_timeout`, so an error that is wrongly retried
/// shows up as this running out of time.
async fn connect(url: &str, tls: TlsOptions) -> Result<Connection, ConnError> {
    timeout(
        WAIT,
        Connection::connect_url(url, "u", "p", "0,0", ConnectOptions::new().tls(tls)),
    )
    .await
    .expect("connect_url neither succeeded nor failed")
}

/// The message of the `ConnError::Tls` this must be.
fn tls_error(result: Result<Connection, ConnError>) -> String {
    match result {
        Err(ConnError::Tls(message)) => message,
        Err(other) => panic!("expected ConnError::Tls, got {other:?}"),
        Ok(_) => panic!("expected ConnError::Tls, but it connected"),
    }
}

async fn expect_events(events: &mut mpsc::UnboundedReceiver<String>, expected: &[&str]) {
    for want in expected {
        let got = timeout(WAIT, events.recv()).await.expect("no event");
        assert_eq!(got.as_deref(), Some(*want));
    }
}

#[tokio::test]
async fn messages_round_trip_and_close_is_clean() {
    let pki = Pki::new("roundtrip", "localhost");
    let (port, mut events) = broker(pki.acceptor(false)).await;
    let conn = connect(&format!("stomps://localhost:{port}"), pki.trusting_ca())
        .await
        .unwrap();
    let mut sub = conn.subscribe("/queue/a", AckMode::Auto).await.unwrap();

    // Far more than one TLS record, and with NULs in it.
    let body: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
    let frame = Frame::new("SEND")
        .header("destination", "/queue/a")
        .set_body(body.clone());
    conn.send_frame_confirmed(frame, WAIT).await.unwrap();
    let got = timeout(WAIT, sub.next()).await.unwrap().unwrap();
    assert!(got.body == body, "the body came back changed");

    // EOF rather than ERR: the client said goodbye at the TLS level too. With
    // the subscription gone, `close` drops the last handle to the connection.
    drop(sub);
    conn.close().await.unwrap();
    expect_events(
        &mut events,
        &[
            "CONNECT",
            "SUBSCRIBE",
            "SEND",
            "UNSUBSCRIBE",
            "DISCONNECT",
            "EOF",
        ],
    )
    .await;
}

#[tokio::test]
async fn an_untrusted_broker_is_refused_at_once() {
    let pki = Pki::new("untrusted", "localhost");
    let (port, mut events) = broker(pki.acceptor(false)).await;
    let url = format!("stomps://localhost:{port}");

    let start = Instant::now();
    let message = tls_error(connect(&url, TlsOptions::new()).await);
    assert!(message.contains("broker's certificate"), "{message}");
    assert!(start.elapsed() < Duration::from_secs(5));
    // The passcode never left: the session ended before a CONNECT.
    expect_events(&mut events, &["REFUSED"]).await;

    let unverified = TlsOptions::new().danger_accept_invalid_certs(true);
    let conn = connect(&url, unverified).await.unwrap();
    conn.close().await.unwrap();
}

#[tokio::test]
async fn the_certificate_must_be_for_the_expected_name() {
    let pki = Pki::new("name", "broker.test");
    let (port, _events) = broker(pki.acceptor(false)).await;
    let url = format!("stomps://127.0.0.1:{port}");

    tls_error(connect(&url, pki.trusting_ca()).await);

    let conn = connect(&url, pki.trusting_ca().server_name("broker.test"))
        .await
        .unwrap();
    conn.close().await.unwrap();
}

#[tokio::test]
async fn mutual_tls_needs_the_client_certificate() {
    let pki = Pki::new("mutual", "localhost");
    let (port, _events) = broker(pki.acceptor(true)).await;
    let url = format!("stomps://localhost:{port}");

    let message = tls_error(connect(&url, pki.trusting_ca()).await);
    assert!(message.contains("client certificate"), "{message}");

    let tls = pki
        .trusting_ca()
        .client_cert(pki.path("client.pem"), pki.path("client.key"));
    let conn = connect(&url, tls).await.unwrap();
    conn.close().await.unwrap();
}

#[tokio::test]
async fn a_reconnect_is_over_tls_and_replays_subscriptions() {
    let pki = Pki::new("reconnect", "localhost");
    let (port, mut events) = broker(pki.acceptor(false)).await;
    let conn = connect(&format!("stomps://localhost:{port}"), pki.trusting_ca())
        .await
        .unwrap();
    let mut sub = conn.subscribe("/queue/a", AckMode::Auto).await.unwrap();
    conn.send("/hang-up", "").await.unwrap();

    // The broker only speaks TLS, so a second CONNECT came over it.
    expect_events(
        &mut events,
        &["CONNECT", "SUBSCRIBE", "SEND", "CONNECT", "SUBSCRIBE"],
    )
    .await;
    conn.send("/queue/a", "back").await.unwrap();
    let got = timeout(WAIT, sub.next()).await.unwrap().unwrap();
    assert_eq!(got.body, b"back");
    conn.close().await.unwrap();
}

#[tokio::test]
async fn tls_options_never_end_up_on_a_plaintext_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();

    tls_error(connect(&format!("stomp://{addr}"), TlsOptions::new()).await);
    let options = ConnectOptions::new().tls(TlsOptions::new());
    tls_error(Connection::connect_with_options(&addr, "u", "p", "0,0", options).await);

    let dialled = timeout(Duration::from_millis(100), listener.accept()).await;
    assert!(dialled.is_err(), "the broker was contacted");
}

#[tokio::test]
async fn unusable_files_are_named_in_the_error() {
    let pki = Pki::new("files", "localhost");
    let url = "stomps://localhost:1";

    let missing = TlsOptions::new().ca_file(pki.path("nowhere.pem"));
    assert!(tls_error(connect(url, missing).await).contains("nowhere.pem"));

    // A key where a certificate should be.
    let not_a_cert = TlsOptions::new().ca_file(pki.path("server.key"));
    assert!(tls_error(connect(url, not_a_cert).await).contains("server.key"));

    let mismatched = pki
        .trusting_ca()
        .client_cert(pki.path("client.pem"), pki.path("server.key"));
    assert!(tls_error(connect(url, mismatched).await).contains("client.pem"));
}

/// A FIFO nobody writes to stands in for a certificate on a stalled network
/// mount.
#[cfg(unix)]
#[tokio::test]
async fn connect_timeout_covers_reading_the_certificates() {
    let pki = Pki::new("slow", "localhost");
    let fifo = pki.path("stalled.pem");
    let made = std::process::Command::new("mkfifo").arg(&fifo).status();
    assert!(made.unwrap().success());

    let options = ConnectOptions::new()
        .tls(TlsOptions::new().ca_file(&fifo))
        .connect_timeout(Duration::from_millis(200));
    let connecting = Connection::connect_url("stomps://localhost:1", "u", "p", "0,0", options);
    let result = timeout(Duration::from_secs(5), connecting).await;

    // The read is still blocked. Were the runtime to wait for it on the way
    // out, this test would never finish.
    match result.expect("connect_timeout did not apply") {
        Err(ConnError::Io(e)) => assert_eq!(e.kind(), std::io::ErrorKind::TimedOut),
        Err(other) => panic!("expected a timeout, got {other:?}"),
        Ok(_) => panic!("connected with no certificate to go on"),
    }
}

/// WebSocket over TLS, and a certificate problem underneath it still being
/// reported as one.
#[cfg(feature = "ws")]
#[tokio::test]
async fn wss_is_websocket_over_tls() {
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    let pki = Pki::new("wss", "localhost");
    let acceptor = pki.acceptor(true);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "wss://localhost:{}/ws",
        listener.local_addr().unwrap().port()
    );
    tokio::spawn(async move {
        // The first client brings no certificate.
        let (tcp, _) = listener.accept().await.unwrap();
        let Err((_, mut tcp)) = acceptor.accept(tcp).into_fallible().await else {
            panic!("a client without a certificate was let in");
        };
        let mut buf = [0u8; 1024];
        while matches!(tcp.read(&mut buf).await, Ok(n) if n > 0) {}

        let (tcp, _) = listener.accept().await.unwrap();
        let tls = acceptor.accept(tcp).await.unwrap();
        #[allow(clippy::result_large_err)] // the callback's type is tungstenite's
        let stomp = |_: &Request, mut response: Response| {
            let protocol = "v12.stomp".parse().unwrap();
            response
                .headers_mut()
                .insert("Sec-WebSocket-Protocol", protocol);
            Ok(response)
        };
        let mut ws = tokio_tungstenite::accept_hdr_async(tls, stomp)
            .await
            .unwrap();
        let connect = ws.next().await.unwrap().unwrap();
        assert!(connect.into_text().unwrap().starts_with("CONNECT\n"));
        ws.send(Message::text("CONNECTED\nversion:1.2\n\n\0"))
            .await
            .unwrap();
        while let Some(Ok(_)) = ws.next().await {}
    });

    let message = tls_error(connect(&url, pki.trusting_ca()).await);
    assert!(message.contains("client certificate"), "{message}");
    let tls = pki
        .trusting_ca()
        .client_cert(pki.path("client.pem"), pki.path("client.key"));
    connect(&url, tls).await.unwrap();
}

/// The proxy is given a name that does not resolve here, and the certificate
/// is still checked against that name rather than the proxy's.
#[tokio::test]
async fn tls_goes_through_a_proxy_to_the_broker() {
    let pki = Pki::new("proxy", "broker.invalid");
    let (port, mut events) = broker(pki.acceptor(false)).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            head.push(client.read_u8().await.unwrap());
        }
        assert!(head.starts_with(b"CONNECT broker.invalid:61614 HTTP/1.1\r\n"));
        let mut broker = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        client.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await.unwrap();
        let _ = tokio::io::copy_bidirectional(&mut client, &mut broker).await;
    });

    let options = ConnectOptions::new()
        .tls(pki.trusting_ca())
        .proxy(ProxyOptions::new(proxy));
    let connecting = Connection::connect_url("stomps://broker.invalid", "u", "p", "0,0", options);
    let conn = timeout(WAIT, connecting).await.unwrap().unwrap();
    conn.close().await.unwrap();
    expect_events(&mut events, &["CONNECT", "DISCONNECT", "EOF"]).await;
}
