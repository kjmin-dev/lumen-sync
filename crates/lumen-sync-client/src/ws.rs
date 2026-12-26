//! Carries out [`Action`]s on a background thread, so hosts with their own event loop (GPUI, a
//! game loop, a CLI) need no Tokio runtime.

use std::fmt;
use std::time::Duration;

use futures_util::stream::SplitStream;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::task::JoinHandle;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval_at, sleep, timeout};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::http::header::{AUTHORIZATION, SEC_WEBSOCKET_PROTOCOL};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{
    Connector as TlsConnector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
};

use crate::session::{Action, Event};

const WS_PROTOCOL: &str = "lumen-sync.v1";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Where the authority listens.
#[derive(Clone)]
pub struct Endpoint {
    url: String,
    token: Option<String>,
    heartbeat: Duration,
}

impl Endpoint {
    /// `url` is `ws(s)://host[:port]/v1/ws`.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            token: None,
            heartbeat: Duration::from_secs(10),
        }
    }

    /// Bearer token, sent as an `Authorization` header.
    pub fn with_token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// How often [`Event::Heartbeat`] fires. The authority closes sessions idle for 60 s, and
    /// [`SessionOptions::heartbeat_timeout`](crate::SessionOptions) must be longer than this.
    pub const fn with_heartbeat(mut self, heartbeat: Duration) -> Self {
        self.heartbeat = heartbeat;
        self
    }
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint")
            .field("url", &self.url)
            .field("token", &self.token.as_ref().map(|_| "<redacted>"))
            .field("heartbeat", &self.heartbeat)
            .finish()
    }
}

/// Handle to the socket thread. Dropping it closes the socket and ends the thread.
#[derive(Debug)]
pub struct Connector {
    actions: UnboundedSender<Action>,
}

impl Connector {
    /// Queues actions for the socket thread, in order.
    pub fn run(&self, actions: impl IntoIterator<Item = Action>) {
        for action in actions {
            // The thread outlives this handle, so sending only fails if it panicked; the event
            // stream then ends, which is how the host learns of it.
            let _ = self.actions.send(action);
        }
    }
}

/// Starts the socket thread. Feed the returned events to
/// [`Session::handle`](crate::Session::handle), and pass the actions it produces to
/// [`Connector::run`]. The receiver may be awaited on any executor.
pub fn connect(endpoint: Endpoint) -> std::io::Result<(Connector, UnboundedReceiver<Event>)> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (actions, action_rx) = mpsc::unbounded_channel();
    let (event_tx, events) = mpsc::unbounded_channel();
    std::thread::Builder::new()
        .name("lumen-sync-ws".to_owned())
        .spawn(move || runtime.block_on(drive(endpoint, action_rx, event_tx)))?;
    Ok((Connector { actions }, events))
}

struct Live {
    conn: u64,
    stream: SplitStream<Socket>,
    /// To the task that owns the write half. Writing apart from reading keeps both ends from
    /// waiting for each other when large pushes and large pages cross.
    writer: UnboundedSender<Message>,
    writing: JoinHandle<()>,
    heartbeat: Interval,
}

enum Link {
    Idle,
    Connecting { conn: u64, attempt: Attempt },
    Open(Live),
}

type Attempt = std::pin::Pin<Box<dyn Future<Output = Result<Socket, String>> + Send>>;

async fn drive(
    endpoint: Endpoint,
    mut actions: UnboundedReceiver<Action>,
    events: UnboundedSender<Event>,
) {
    let mut link = Link::Idle;
    loop {
        // One event at a time; `link` is replaced only after the select dropped its borrows.
        let event = tokio::select! {
            biased;
            action = actions.recv() => {
                let Some(action) = action else {
                    // The runtime ends with this future, so let the close frame out first.
                    if let Link::Open(Live { writer, writing, .. }) = link {
                        drop(writer);
                        let _ = timeout(CLOSE_TIMEOUT, writing).await;
                    }
                    return;
                };
                link = perform(action, link, &endpoint);
                continue;
            }
            event = next_event(&mut link) => event,
        };
        link = match (event, link) {
            (Progress::Connected(socket), Link::Connecting { conn, .. }) => {
                let live = open(conn, *socket, endpoint.heartbeat);
                if events.send(Event::Opened { conn }).is_err() {
                    return;
                }
                Link::Open(live)
            }
            (Progress::Event(event), link) => {
                let ended = matches!(event, Event::Closed { .. });
                if events.send(event).is_err() {
                    return;
                }
                if ended { Link::Idle } else { link }
            }
            (Progress::Connected(_), link) => link,
        };
    }
}

enum Progress {
    Connected(Box<Socket>),
    Event(Event),
}

/// The next thing the socket does. Cancel-safe: the attempt, stream, and interval all keep their
/// state in `link`.
async fn next_event(link: &mut Link) -> Progress {
    match link {
        Link::Idle => std::future::pending().await,
        Link::Connecting { conn, attempt } => match attempt.await {
            Ok(socket) => Progress::Connected(Box::new(socket)),
            Err(reason) => Progress::Event(Event::Closed {
                conn: *conn,
                reason,
            }),
        },
        Link::Open(live) => {
            let conn = live.conn;
            loop {
                let message = tokio::select! {
                    message = live.stream.next() => message,
                    _ = live.heartbeat.tick() => {
                        return Progress::Event(Event::Heartbeat { conn });
                    }
                };
                return Progress::Event(match message {
                    Some(Ok(Message::Binary(bytes))) => Event::Message {
                        conn,
                        bytes: bytes.into(),
                    },
                    // Pings are answered by tungstenite; the authority sends no text.
                    Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                    Some(Ok(Message::Text(_))) => Event::Closed {
                        conn,
                        reason: "the authority sent a text message".to_owned(),
                    },
                    Some(Ok(Message::Close(frame))) => Event::Closed {
                        conn,
                        reason: frame.map_or_else(
                            || "closed by the authority".to_owned(),
                            |f| format!("closed with {} {}", f.code, f.reason),
                        ),
                    },
                    Some(Err(err)) => Event::Closed {
                        conn,
                        reason: err.to_string(),
                    },
                    None => Event::Closed {
                        conn,
                        reason: "connection lost".to_owned(),
                    },
                });
            }
        }
    }
}

/// Replacing or dropping an open link closes its socket: the writer task sends what was queued
/// before, then the close frame.
fn perform(action: Action, link: Link, endpoint: &Endpoint) -> Link {
    match action {
        Action::Connect { conn, delay } => {
            let endpoint = endpoint.clone();
            let attempt: Attempt = Box::pin(async move {
                sleep(delay).await;
                match timeout(CONNECT_TIMEOUT, handshake(&endpoint)).await {
                    Ok(result) => result.map_err(|err| describe(&err)),
                    Err(_) => Err("connection attempt timed out".to_owned()),
                }
            });
            Link::Connecting { conn, attempt }
        }
        Action::Send { conn, bytes } => {
            if let Link::Open(live) = &link
                && live.conn == conn
            {
                // A failed write ends the writer task and drops the socket, which the read half
                // then reports.
                let _ = live.writer.send(Message::Binary(bytes.into()));
            }
            link
        }
        Action::Close { .. } => Link::Idle,
    }
}

fn open(conn: u64, socket: Socket, heartbeat: Duration) -> Live {
    let (mut sink, stream) = socket.split();
    let (writer, mut outbox) = mpsc::unbounded_channel::<Message>();
    let writing = tokio::spawn(async move {
        while let Some(message) = outbox.recv().await {
            if !matches!(timeout(WRITE_TIMEOUT, sink.send(message)).await, Ok(Ok(()))) {
                break;
            }
        }
        // Reached on a failed write, and when `Live` was dropped after queueing its close frame.
        let _ = timeout(WRITE_TIMEOUT, sink.close()).await;
    });
    let mut heartbeat = interval_at(Instant::now() + heartbeat, heartbeat);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    Live {
        conn,
        stream,
        writer,
        writing,
        heartbeat,
    }
}

async fn handshake(endpoint: &Endpoint) -> Result<Socket, WsError> {
    let mut request = endpoint.url.as_str().into_client_request()?;
    let headers = request.headers_mut();
    headers.insert(
        SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static(WS_PROTOCOL),
    );
    if let Some(token) = &endpoint.token {
        let mut value = HeaderValue::from_str(&format!("Bearer {token}"))?;
        value.set_sensitive(true);
        headers.insert(AUTHORIZATION, value);
    }
    let tls = tls_connector(request.uri().scheme_str())?;
    // The authority decides how large a page is, so a frame may be as large as a message. The
    // default would end every session at a page above 16 MiB.
    let config = WebSocketConfig::default().max_frame_size(Some(MAX_MESSAGE_BYTES));
    // Nagle off: single writes are small and should reach peers right away.
    let (socket, _) = connect_async_tls_with_config(request, Some(config), true, tls).await?;
    Ok(socket)
}

/// Keeps the authority's rejection (`401`, `403`, …) readable in `last_error`.
fn describe(err: &WsError) -> String {
    match err {
        WsError::Http(response) => format!("the authority answered {}", response.status()),
        other => other.to_string(),
    }
}

#[cfg(feature = "tls")]
fn tls_connector(scheme: Option<&str>) -> Result<Option<TlsConnector>, WsError> {
    use std::io;
    use std::sync::Arc;

    if scheme != Some("wss") {
        return Ok(None);
    }
    let mut roots = rustls::RootCertStore::empty();
    let (added, _) =
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    if added == 0 {
        return Err(io::Error::other("the system has no trusted root certificates").into());
    }
    // The provider is named instead of taken from the process default, which an application that
    // links two of them would have to install first.
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(io::Error::other)?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(Some(TlsConnector::Rustls(Arc::new(config))))
}

#[cfg(not(feature = "tls"))]
fn tls_connector(_scheme: Option<&str>) -> Result<Option<TlsConnector>, WsError> {
    // `connect_async_tls_with_config` reports `wss` as unsupported on its own.
    Ok(None)
}
