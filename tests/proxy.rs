//! Reaching the broker through an HTTP proxy. The proxy here is in-process
//! and plays the broker too, once it has opened the tunnel. TLS through a
//! proxy is in `tests/tls.rs`, with the certificates it needs.

use std::time::Duration;

use iridium_stomp::{AckMode, ConnError, ConnectOptions, Connection, ProxyOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(10);
/// Nothing can resolve this, so a client that tried to would never connect.
const BROKER: &str = "broker.invalid:61613";
const OPENED: &str = "HTTP/1.1 200 Connection established\r\nX-Proxy: test\r\n\r\n";
const CONNECTED: &str = "CONNECTED\nversion:1.2\nheart-beat:0,0\n\n\0";

async fn listen() -> (TcpListener, ProxyOptions) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (listener, ProxyOptions::new(url))
}

async fn read_until(sock: &mut TcpStream, end: &[u8]) -> String {
    let mut seen = Vec::new();
    while !seen.ends_with(end) {
        let byte = timeout(WAIT, sock.read_u8()).await;
        seen.push(byte.expect("nothing from the client").unwrap());
    }
    String::from_utf8(seen).unwrap()
}

/// Accept a connection, answer its request, and return both.
async fn answer(listener: &TcpListener, response: &str) -> (TcpStream, String) {
    let (mut sock, _) = timeout(WAIT, listener.accept())
        .await
        .expect("the proxy was not used")
        .unwrap();
    let request = read_until(&mut sock, b"\r\n\r\n").await;
    sock.write_all(response.as_bytes()).await.unwrap();
    (sock, request)
}

async fn tunnel(listener: &TcpListener) -> (TcpStream, String) {
    let (mut sock, request) = answer(listener, OPENED).await;
    let connect = read_until(&mut sock, b"\0").await;
    assert!(connect.starts_with("CONNECT\n"), "{connect}");
    sock.write_all(CONNECTED.as_bytes()).await.unwrap();
    (sock, request)
}

/// Connect with no `connect_timeout`, so an error that is wrongly retried
/// shows up as this running out of time.
async fn connect(proxy: ProxyOptions) -> Result<Connection, ConnError> {
    let options = ConnectOptions::new().proxy(proxy);
    let connecting = Connection::connect_with_options(BROKER, "u", "p", "0,0", options);
    timeout(WAIT, connecting)
        .await
        .expect("connecting neither succeeded nor failed")
}

/// What `ConnError::Proxy` says when the proxy gives this answer.
async fn refusal(proxy: ProxyOptions, listener: TcpListener, response: &str) -> String {
    let (result, _sock) = tokio::join!(connect(proxy), answer(&listener, response));
    match result {
        Err(ConnError::Proxy(message)) => message,
        Err(other) => panic!("not a proxy error: {other}"),
        Ok(_) => panic!("connected"),
    }
}

#[tokio::test]
async fn the_proxy_is_asked_for_the_broker_by_name() {
    let (listener, proxy) = listen().await;
    let (conn, (_sock, request)) = tokio::join!(connect(proxy), tunnel(&listener));
    conn.unwrap();
    assert_eq!(
        request,
        format!("CONNECT {BROKER} HTTP/1.1\r\nHost: {BROKER}\r\n\r\n")
    );
}

#[tokio::test]
async fn credentials_are_sent_as_basic_authentication() {
    let (listener, proxy) = listen().await;
    let proxy = proxy.credentials("Aladdin", "open sesame");
    let (conn, (_sock, request)) = tokio::join!(connect(proxy), tunnel(&listener));
    conn.unwrap();
    // The example in RFC 7617.
    let expected = "\r\nProxy-Authorization: Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ==\r\n";
    assert!(request.contains(expected), "{request}");
}

/// The proxy may pass on the first bytes of the tunnel along with its answer.
#[tokio::test]
async fn bytes_right_behind_the_answer_are_the_brokers() {
    let (listener, proxy) = listen().await;
    let both = format!("{OPENED}{CONNECTED}");
    let (conn, _sock) = tokio::join!(connect(proxy), answer(&listener, &both));
    conn.unwrap();
}

/// An interim response is not the answer, only something said before it.
#[tokio::test]
async fn interim_responses_are_passed_over() {
    let (listener, proxy) = listen().await;
    let hints = "HTTP/1.1 103 Early Hints\r\nLink: </x>\r\n\r\n";
    let all = format!("HTTP/1.1 100 Continue\r\n\r\n{hints}{OPENED}{CONNECTED}");
    let (conn, _sock) = tokio::join!(connect(proxy), answer(&listener, &all));
    conn.unwrap();
}

#[tokio::test]
async fn a_407_fails_at_once_and_says_what_is_wrong() {
    let basic = "HTTP/1.1 407 No\r\nProxy-Authenticate: Basic realm=\"x\"\r\n\r\n";
    let ntlm = "HTTP/1.1 407 No\r\nProxy-Authenticate: NTLM\r\n\r\n";

    let (listener, proxy) = listen().await;
    let message = refusal(proxy, listener, basic).await;
    assert!(message.contains("wants a user name"), "{message}");

    let (listener, proxy) = listen().await;
    let message = refusal(proxy.credentials("me", "hunter2"), listener, basic).await;
    assert!(message.contains("did not accept"), "{message}");
    assert!(!message.contains("hunter2"), "{message}");

    let (listener, proxy) = listen().await;
    let message = refusal(proxy.credentials("me", "hunter2"), listener, ntlm).await;
    assert!(message.contains("other than Basic"), "{message}");
}

#[tokio::test]
async fn a_forbidden_broker_fails_at_once() {
    let (listener, proxy) = listen().await;
    let message = refusal(proxy, listener, "HTTP/1.1 403 Port\x1b[31m denied\r\n\r\n").await;
    assert!(message.ends_with("403 Port[31m denied"), "{message:?}");
}

/// A server waiting for the client to speak HTTP never ends a header, and one
/// that never stops sending must not fill memory.
#[tokio::test]
async fn something_that_is_not_a_proxy_fails_at_once() {
    let endless = format!("HTTP/1.1 200 OK\r\nX: {}", "x".repeat(20_000));
    let never_final = "HTTP/1.1 103 Early Hints\r\n\r\n".repeat(1000);
    for response in [
        "SSH-2.0-OpenSSH_9.9\r\n",
        "HTTP/1.1 yes\r\n\r\n",
        "HTTP/1.1 2000 Rejected\r\n\r\n",
        &endless,
        &never_final,
    ] {
        let (listener, proxy) = listen().await;
        let message = refusal(proxy, listener, response).await;
        assert!(message.contains("not an HTTP proxy"), "{message}");
    }
}

#[tokio::test]
async fn a_proxy_that_cannot_reach_the_broker_is_asked_again() {
    let (listener, proxy) = listen().await;
    let (conn, _sock) = tokio::join!(connect(proxy), async {
        answer(&listener, "HTTP/1.1 503 Service Unavailable\r\n\r\n").await;
        tunnel(&listener).await
    });
    conn.unwrap();
}

#[tokio::test]
async fn an_unreachable_proxy_is_named_in_the_error() {
    let (listener, proxy) = listen().await;
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let options = ConnectOptions::new()
        .proxy(proxy)
        .connect_timeout(Duration::from_millis(500));
    let result = Connection::connect_with_options(BROKER, "u", "p", "0,0", options).await;
    let Err(ConnError::Io(error)) = result else {
        panic!("not an I/O error");
    };
    assert_eq!(error.kind(), std::io::ErrorKind::ConnectionRefused);
    assert!(error.to_string().contains(&format!("proxy {addr}")));
}

#[tokio::test]
async fn a_reconnect_goes_through_the_proxy_and_replays_subscriptions() {
    let (listener, proxy) = listen().await;
    let (conn, (mut sock, first)) = tokio::join!(connect(proxy), tunnel(&listener));
    let conn = conn.unwrap();
    let _sub = conn.subscribe("/queue/a", AckMode::Auto).await.unwrap();
    let subscribe = read_until(&mut sock, b"\0").await;
    drop(sock);

    let (mut sock, second) = tunnel(&listener).await;
    assert_eq!(first, second);
    assert_eq!(read_until(&mut sock, b"\0").await, subscribe);
}

#[tokio::test]
async fn an_unusable_proxy_url_fails_at_once() {
    for url in ["proxy:3128", "https://proxy:3128", "http://me:hunter2@p:1"] {
        let result = connect(ProxyOptions::new(url)).await;
        let Err(ConnError::Proxy(message)) = result else {
            panic!("{url} was accepted");
        };
        assert!(!message.contains("hunter2"), "{message}");
    }
}

#[cfg(feature = "ws")]
#[tokio::test]
async fn a_websocket_is_opened_with_the_broker_not_the_proxy() {
    let (listener, proxy) = listen().await;
    let options = ConnectOptions::new()
        .proxy(proxy)
        .connect_timeout(Duration::from_millis(500));
    let connecting = Connection::connect_url("ws://broker.invalid/ws", "u", "p", "0,0", options);
    let (_, (request, upgrade)) = tokio::join!(connecting, async {
        let (mut sock, request) = answer(&listener, OPENED).await;
        (request, read_until(&mut sock, b"\r\n\r\n").await)
    });
    assert!(request.starts_with("CONNECT broker.invalid:80 HTTP/1.1\r\n"));
    assert!(upgrade.starts_with("GET /ws HTTP/1.1\r\n"), "{upgrade}");
    let upgrade = upgrade.to_ascii_lowercase();
    assert!(upgrade.contains("\r\nhost: broker.invalid"), "{upgrade}");
    assert!(!upgrade.contains("proxy"), "{upgrade}");
}
