//! `ws://` against an in-process broker. `wss://` is in `tests/tls.rs`, with
//! the certificates it needs.
#![cfg(feature = "ws")]

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use iridium_stomp::{AckMode, ConnError, ConnectOptions, Connection, Frame, WsOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{WebSocketStream, accept_hdr_async_with_config};

const WAIT: Duration = Duration::from_secs(10);
const CONNECTED: &str = "CONNECTED\nversion:1.2\nheart-beat:0,0\n\n\0";

type Ws = WebSocketStream<TcpStream>;

async fn listen() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/stomp", listener.local_addr().unwrap());
    (listener, url)
}

/// Accept a WebSocket, returning the request that opened it. Frames over
/// `max_frame` are refused, as Artemis refuses those over 64 KiB.
#[allow(clippy::result_large_err)] // the callback's type is tungstenite's
async fn accept_ws(listener: &TcpListener, max_frame: usize) -> (Ws, Request) {
    let (tcp, _) = listener.accept().await.unwrap();
    let mut seen = None;
    let config = WebSocketConfig::default().max_frame_size(Some(max_frame));
    let callback = |request: &Request, mut response: Response| {
        seen = Some(request.clone());
        response.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            HeaderValue::from_static("v12.stomp"),
        );
        Ok(response)
    };
    let ws = accept_hdr_async_with_config(tcp, callback, Some(config))
        .await
        .unwrap();
    (ws, seen.unwrap())
}

async fn next(ws: &mut Ws) -> Message {
    timeout(WAIT, ws.next())
        .await
        .expect("nothing from the client")
        .expect("the client hung up")
        .expect("the client broke the protocol")
}

async fn accept_stomp(listener: &TcpListener, max_frame: usize) -> (Ws, Request) {
    let (mut ws, request) = accept_ws(listener, max_frame).await;
    let connect = next(&mut ws).await.into_text().unwrap();
    assert!(connect.starts_with("CONNECT\n"), "{connect}");
    ws.send(Message::text(CONNECTED)).await.unwrap();
    (ws, request)
}

/// Connect with no `connect_timeout`, so an error that is wrongly retried
/// shows up as this running out of time.
async fn connect(url: &str, options: ConnectOptions) -> Result<Connection, ConnError> {
    timeout(WAIT, Connection::connect_url(url, "u", "p", "0,0", options))
        .await
        .expect("connect_url neither succeeded nor failed")
}

/// The header `name` of a STOMP frame given as text.
fn header<'a>(frame: &'a str, name: &str) -> &'a str {
    frame
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'))
        .unwrap_or_else(|| panic!("no {name} in {frame:?}"))
}

#[tokio::test]
async fn the_upgrade_carries_the_path_the_headers_and_the_subprotocols() {
    let (listener, url) = listen().await;
    let ws = WsOptions::new().header("Authorization", "Bearer t");
    let url = format!("{url}?tenant=a");
    let (conn, (_ws, request)) = tokio::join!(
        connect(&url, ConnectOptions::new().ws(ws)),
        accept_stomp(&listener, 65536)
    );
    conn.unwrap();
    assert_eq!(request.uri(), "/stomp?tenant=a");
    assert_eq!(request.headers()["authorization"], "Bearer t");
    assert_eq!(
        request.headers()["sec-websocket-protocol"],
        "v12.stomp, v11.stomp, v10.stomp"
    );
}

/// One STOMP frame to a message, as text unless it is not UTF-8, and never a
/// WebSocket frame over the limit: the broker would refuse it.
#[tokio::test]
async fn each_frame_is_one_message_fragmented_to_the_limit() {
    let (listener, url) = listen().await;
    let options = ConnectOptions::new().ws(WsOptions::new().max_frame_payload(1000));
    let (conn, (mut ws, _)) = tokio::join!(connect(&url, options), accept_stomp(&listener, 1000));
    let conn = conn.unwrap();

    // Two bytes to a character, so fragments cut characters in half.
    let text = "é".repeat(5001);
    conn.send("/queue/a", &text).await.unwrap();
    let Message::Text(got) = next(&mut ws).await else {
        panic!("UTF-8 was not sent as text");
    };
    assert!(got.starts_with("SEND\n") && got.contains(&text) && got.ends_with('\0'));

    let binary: Vec<u8> = (0..10_000u32).map(|i| i as u8).collect();
    let frame = Frame::new("SEND")
        .header("destination", "/queue/a")
        .set_body(binary.clone());
    conn.send_frame(frame).await.unwrap();
    let Message::Binary(got) = next(&mut ws).await else {
        panic!("a body that is not UTF-8 was sent as text");
    };
    assert!(got.starts_with(b"SEND\n"));
    assert!(got[..got.len() - 1].ends_with(&binary));
}

#[tokio::test]
async fn inbound_message_boundaries_mean_nothing() {
    let (listener, url) = listen().await;
    let (conn, (mut ws, _)) = tokio::join!(
        connect(&url, ConnectOptions::new()),
        accept_stomp(&listener, 65536)
    );
    let conn = conn.unwrap();
    let mut sub = conn.subscribe("/queue/a", AckMode::Auto).await.unwrap();
    let subscribe = next(&mut ws).await.into_text().unwrap();
    let id = header(&subscribe, "id");
    let message = |body: &str| {
        format!("MESSAGE\ndestination:/queue/a\nsubscription:{id}\nmessage-id:1\n\n{body}\0")
    };

    // Two frames and the start of a third in one message; an empty message,
    // which is not the end of the stream; then the rest, as binary.
    let third = message("three");
    let (start, rest) = third.split_at(20);
    let first = format!("{}{}{start}", message("one"), message("two"));
    ws.send(Message::text(first)).await.unwrap();
    ws.send(Message::text("")).await.unwrap();
    ws.send(Message::binary(rest.as_bytes().to_vec()))
        .await
        .unwrap();

    for want in ["one", "two", "three"] {
        let got = timeout(WAIT, sub.next()).await.unwrap().unwrap();
        assert_eq!(got.body, want.as_bytes());
    }
}

#[tokio::test]
async fn a_websocket_close_is_a_dropped_connection() {
    let (listener, url) = listen().await;
    let (conn, (mut ws, _)) = tokio::join!(
        connect(&url, ConnectOptions::new()),
        accept_stomp(&listener, 65536)
    );
    let conn = conn.unwrap();
    let _sub = conn.subscribe("/queue/a", AckMode::Auto).await.unwrap();
    let first = next(&mut ws).await.into_text().unwrap();

    // The TCP connection stays open: the close frame alone must do it.
    ws.close(None).await.unwrap();
    assert!(matches!(next(&mut ws).await, Message::Close(_)), "no reply");
    let (mut again, _) = timeout(WAIT, accept_stomp(&listener, 65536)).await.unwrap();
    let replayed = next(&mut again).await.into_text().unwrap();
    assert!(replayed.starts_with("SUBSCRIBE\n"), "{replayed}");
    assert_eq!(header(&replayed, "id"), header(&first, "id"));
}

/// A server that answers pings but whose broker has gone quiet is a dead
/// broker, and WebSocket pings of its own do not make it a live one.
#[tokio::test]
async fn pings_are_answered_but_are_not_stomp_heartbeats() {
    let (listener, url) = listen().await;
    let connecting = Connection::connect_url(&url, "u", "p", "100,100", ConnectOptions::new());
    let broker = async {
        let (mut ws, _) = accept_ws(&listener, 65536).await;
        next(&mut ws).await;
        let connected = CONNECTED.replace("0,0", "100,100");
        ws.send(Message::text(connected)).await.unwrap();
        ws
    };
    let (conn, mut ws) = tokio::join!(connecting, broker);
    let _conn = conn.unwrap();

    let (mut pongs, mut heartbeats) = (0, 0);
    let hung_up = timeout(WAIT, async {
        loop {
            // Pings more often than the 200ms after which silence is fatal.
            let _ = ws.send(Message::Ping("p".into())).await;
            match timeout(Duration::from_millis(50), ws.next()).await {
                Ok(Some(Ok(Message::Pong(_)))) => pongs += 1,
                Ok(Some(Ok(Message::Text(text)))) => {
                    assert_eq!(text.as_str(), "\n");
                    heartbeats += 1;
                }
                Ok(None | Some(Err(_)) | Some(Ok(Message::Close(_)))) => break,
                _ => {}
            }
        }
    })
    .await;
    assert!(hung_up.is_ok(), "pings kept a silent broker alive");
    assert!(pongs > 0, "pings went unanswered");
    assert!(heartbeats > 0, "no STOMP heartbeat was sent");
}

/// Answer one upgrade request with `status`, and nothing else.
async fn answer(listener: &TcpListener, status: &str) {
    let (mut tcp, _) = listener.accept().await.unwrap();
    let mut buf = [0u8; 4096];
    let _ = tcp.read(&mut buf).await.unwrap();
    let response = format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n");
    tcp.write_all(response.as_bytes()).await.unwrap();
}

#[tokio::test]
async fn a_refused_upgrade_fails_at_once_unless_it_may_pass() {
    let (listener, url) = listen().await;
    let (result, ()) = tokio::join!(
        connect(&url, ConnectOptions::new()),
        answer(&listener, "404 Not Found")
    );
    match result {
        Err(ConnError::WebSocket(message)) => assert!(message.contains("404"), "{message}"),
        Err(other) => panic!("expected ConnError::WebSocket, got {other:?}"),
        Ok(_) => panic!("a 404 connected"),
    }

    let (result, _broker) = tokio::join!(connect(&url, ConnectOptions::new()), async {
        answer(&listener, "503 Service Unavailable").await;
        accept_stomp(&listener, 65536).await
    });
    result.expect("a 503 was not retried");
}

#[tokio::test]
async fn a_server_without_a_stomp_subprotocol_is_refused() {
    let (listener, url) = listen().await;
    let server = async {
        let (tcp, _) = listener.accept().await.unwrap();
        tokio_tungstenite::accept_async(tcp).await.unwrap()
    };
    let (result, _ws) = tokio::join!(connect(&url, ConnectOptions::new()), server);
    assert!(matches!(result, Err(ConnError::WebSocket(_))));
}

#[tokio::test]
async fn close_says_goodbye() {
    let (listener, url) = listen().await;
    let (conn, (mut ws, _)) = tokio::join!(
        connect(&url, ConnectOptions::new()),
        accept_stomp(&listener, 65536)
    );
    let broker = async {
        let disconnect = next(&mut ws).await.into_text().unwrap();
        assert!(disconnect.starts_with("DISCONNECT\n"), "{disconnect}");
        let receipt = header(&disconnect, "receipt");
        let reply = format!("RECEIPT\nreceipt-id:{receipt}\n\n\0");
        ws.send(Message::text(reply)).await.unwrap();
        assert!(matches!(next(&mut ws).await, Message::Close(_)));
    };
    let (closed, ()) = tokio::join!(conn.unwrap().close(), broker);
    closed.unwrap();
}

#[tokio::test]
async fn websocket_options_need_a_websocket_url() {
    let options = || ConnectOptions::new().ws(WsOptions::new());
    let by_url = connect("stomp://127.0.0.1:1", options()).await;
    assert!(matches!(by_url, Err(ConnError::WebSocket(_))));
    let by_addr = Connection::connect_with_options("127.0.0.1:1", "u", "p", "0,0", options()).await;
    assert!(matches!(by_addr, Err(ConnError::WebSocket(_))));
}
