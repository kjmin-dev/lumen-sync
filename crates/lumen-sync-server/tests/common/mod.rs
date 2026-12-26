#![allow(dead_code)]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use lumen_sync_core::{Hlc, MutationEnvelope, SqliteAuthorityEngine, SyncFrame};
use lumen_sync_server::{App, ServerConfig, serve};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

pub const TOKEN: &str = "integration-token-0123456789";

pub struct Server {
    pub addr: SocketAddr,
    pub app: Arc<App>,
    pub stop: watch::Sender<bool>,
    pub task: JoinHandle<std::io::Result<()>>,
}

pub async fn start(config: ServerConfig) -> Server {
    let engine = SqliteAuthorityEngine::open_in_memory(1, 60_000).expect("engine");
    start_with(engine, config).await
}

pub async fn start_with(engine: SqliteAuthorityEngine, config: ServerConfig) -> Server {
    let app = App::new(engine, config).expect("app");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, stop_rx) = watch::channel(false);
    let task = tokio::spawn(serve(listener, Arc::clone(&app), stop_rx));
    Server {
        addr,
        app,
        stop,
        task,
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_millis() as u64
}

pub fn mutation(client: &str, id: u64, row: &str) -> MutationEnvelope {
    MutationEnvelope {
        client_id: client.to_owned(),
        mutation_id: id,
        table: "notes".to_owned(),
        row_id: row.to_owned(),
        hlc: Hlc::new(now_ms(), 0, 2),
        patch: Some(json!({ "body": format!("{client}#{id}") })),
    }
}

pub struct HttpReply {
    pub status: u16,
    pub head: String,
    pub body: Vec<u8>,
}

impl HttpReply {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.head.lines().skip(1).find_map(|line| {
            let (key, value) = line.split_once(':')?;
            key.trim()
                .eq_ignore_ascii_case(name)
                .then_some(value.trim())
        })
    }

    pub fn code(&self) -> String {
        let body: serde_json::Value = serde_json::from_slice(&self.body).expect("json error body");
        body["code"].as_str().expect("code").to_owned()
    }

    pub fn frame(&self) -> SyncFrame {
        assert_eq!(self.status, 200, "{}", String::from_utf8_lossy(&self.body));
        SyncFrame::decode(&self.body).expect("frame")
    }
}

/// Sends raw request bytes on a fresh connection and reads until the server closes it.
pub async fn raw_http(addr: SocketAddr, request: &[u8]) -> HttpReply {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(request).await.expect("write");
    read_reply(&mut stream).await.expect("reply")
}

pub async fn read_reply(stream: &mut TcpStream) -> Option<HttpReply> {
    let mut bytes = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut bytes))
        .await
        .expect("server answered in time")
        .ok()?;
    let split = bytes.windows(4).position(|w| w == b"\r\n\r\n")?;
    let head = String::from_utf8(bytes[..split].to_vec()).expect("utf8 head");
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .expect("status");
    Some(HttpReply {
        status,
        head,
        body: bytes[split + 4..].to_vec(),
    })
}

/// `POST /v1/sync` with one frame and `Connection: close`.
pub async fn post_frame(addr: SocketAddr, frame: &SyncFrame, extra_headers: &str) -> HttpReply {
    let body = frame.encode().expect("encode");
    let mut request = format!(
        "POST /v1/sync HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\n{extra_headers}\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(&body);
    raw_http(addr, &request).await
}

pub type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub async fn ws_connect(addr: SocketAddr, headers: &[(&'static str, &str)]) -> Ws {
    try_ws_connect(addr, headers).await.expect("websocket")
}

pub async fn try_ws_connect(
    addr: SocketAddr,
    headers: &[(&'static str, &str)],
) -> Result<Ws, tokio_tungstenite::tungstenite::Error> {
    let mut request = format!("ws://{addr}/v1/ws")
        .into_client_request()
        .expect("request");
    for (name, value) in headers {
        request
            .headers_mut()
            .insert(*name, value.parse().expect("header value"));
    }
    tokio_tungstenite::connect_async(request)
        .await
        .map(|(ws, _)| ws)
}

pub async fn send(ws: &mut Ws, frame: &SyncFrame) {
    ws.send(Message::Binary(frame.encode().expect("encode").into()))
        .await
        .expect("send");
}

pub enum Received {
    Frame(SyncFrame),
    Closed(Option<CloseFrame>),
}

pub async fn recv_any(ws: &mut Ws) -> Received {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("message in time");
        match message {
            Some(Ok(Message::Binary(bytes))) => {
                return Received::Frame(SyncFrame::decode(&bytes).expect("frame"));
            }
            Some(Ok(Message::Close(frame))) => return Received::Closed(frame),
            None | Some(Err(_)) => return Received::Closed(None),
            Some(Ok(_)) => {}
        }
    }
}

pub async fn recv(ws: &mut Ws) -> SyncFrame {
    match recv_any(ws).await {
        Received::Frame(frame) => frame,
        Received::Closed(frame) => panic!("socket closed: {frame:?}"),
    }
}

pub async fn recv_close(ws: &mut Ws) -> Option<CloseFrame> {
    loop {
        match recv_any(ws).await {
            Received::Closed(frame) => return frame,
            Received::Frame(_) => {}
        }
    }
}

/// Asserts that nothing arrives within `window`.
pub async fn assert_silent(ws: &mut Ws, window: Duration) {
    if let Ok(message) = tokio::time::timeout(window, ws.next()).await {
        panic!("expected silence, got {message:?}");
    }
}

pub fn subscribe(client: &str, since_version: u64) -> SyncFrame {
    SyncFrame::PullRequest {
        since_version,
        client_id: client.to_owned(),
        shape: None,
    }
}
