//! `Connection::connect_url` over plain TCP. `tests/tls.rs` and `tests/ws.rs`
//! have the rest.

use std::time::Duration;

use iridium_stomp::{ConnError, ConnectOptions, Connection};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::timeout;

#[tokio::test]
async fn a_stomp_url_is_plain_tcp() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("stomp://{}", listener.local_addr().unwrap());
    let broker = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 1024];
        let n = sock.read(&mut buf).await.unwrap();
        sock.write_all(b"CONNECTED\nversion:1.2\n\n\0")
            .await
            .unwrap();
        String::from_utf8_lossy(&buf[..n]).into_owned()
    });

    let connecting = Connection::connect_url(&url, "u", "p", "0,0", ConnectOptions::new());
    let _conn = timeout(Duration::from_secs(5), connecting)
        .await
        .unwrap()
        .unwrap();
    assert!(broker.await.unwrap().starts_with("CONNECT\n"));
}

/// At once, although an unreachable broker would be retried forever.
#[tokio::test]
async fn a_bad_url_fails_at_once() {
    let connecting =
        Connection::connect_url("http://localhost", "u", "p", "0,0", ConnectOptions::new());
    let result = timeout(Duration::from_secs(5), connecting).await.unwrap();
    assert!(matches!(result, Err(ConnError::InvalidUrl(_))));
}

#[cfg(not(feature = "ws"))]
#[tokio::test]
async fn ws_without_the_feature_says_so() {
    let connecting =
        Connection::connect_url("ws://localhost", "u", "p", "0,0", ConnectOptions::new());
    let result = timeout(Duration::from_secs(5), connecting).await.unwrap();
    let Err(ConnError::InvalidUrl(message)) = result else {
        panic!("ws:// was accepted without WebSocket support");
    };
    assert!(message.contains("`ws` feature"), "{message}");
}

#[cfg(not(feature = "tls"))]
#[tokio::test]
async fn stomps_without_the_feature_says_so() {
    let connecting =
        Connection::connect_url("stomps://localhost", "u", "p", "0,0", ConnectOptions::new());
    let result = timeout(Duration::from_secs(5), connecting).await.unwrap();
    let Err(ConnError::InvalidUrl(message)) = result else {
        panic!("stomps:// was accepted without TLS support");
    };
    assert!(message.contains("`tls` feature"), "{message}");
}
