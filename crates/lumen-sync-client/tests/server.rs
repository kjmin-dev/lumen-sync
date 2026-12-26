//! The native replica against a real `lumen-sync-server`, over real sockets.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use lumen_sync_client::{
    ConnectionState, Connector, Endpoint, Event, Fields, Presence, Row, Session, SessionOptions,
    SyncEngine, connect,
};
use lumen_sync_core::{Principal, SqliteAuthorityEngine};
use lumen_sync_server::{App, ServerConfig, serve};
use serde_json::json;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::{broadcast, watch};

const TOKEN: &str = "client-integration-token-01";

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_millis() as u64
}

struct Authority {
    addr: SocketAddr,
    app: Arc<App>,
    _stop: watch::Sender<bool>,
}

async fn authority() -> Authority {
    let engine = SqliteAuthorityEngine::open_in_memory(1, 60_000).expect("engine");
    let config = ServerConfig {
        // Small pages, so catching up takes several.
        max_pull_records: 7,
        auth_token: Some(TOKEN.to_owned()),
        ..ServerConfig::default()
    };
    let app = App::new(engine, config).expect("app");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (stop, stop_rx) = watch::channel(false);
    tokio::spawn(serve(listener, Arc::clone(&app), stop_rx));
    Authority {
        addr,
        app,
        _stop: stop,
    }
}

/// An engine, its session, and its socket thread, pumped by the test.
struct Replica {
    engine: SyncEngine,
    session: Session,
    connector: Connector,
    events: UnboundedReceiver<Event>,
}

impl Replica {
    fn start(addr: SocketAddr, token: &str) -> Self {
        let endpoint = Endpoint::new(format!("ws://{addr}/v1/ws"))
            .with_token(token)
            .with_heartbeat(Duration::from_millis(100));
        let (connector, events) = connect(endpoint).expect("socket thread");
        let options = SessionOptions {
            initial_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(20),
            max_push_batch: 3,
            ..SessionOptions::default()
        };
        let mut replica = Self {
            engine: SyncEngine::with_random_identity().expect("engine"),
            session: Session::new(options),
            connector,
            events,
        };
        replica.session.start(&replica.engine);
        replica.flush();
        replica
    }

    fn flush(&mut self) {
        self.connector.run(self.session.take_actions());
    }

    fn write(&mut self, row: &str, n: u64) {
        let patch = Fields::from_iter([("n".to_owned(), json!(n))]);
        self.engine
            .mutate("tasks", row, Some(patch), now_ms())
            .expect("mutate");
        self.session.engine_changed(&self.engine);
        self.flush();
    }

    /// Handles events until `done` holds.
    async fn until(&mut self, what: &str, done: impl Fn(&mut Self) -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !done(self) {
            let left = deadline.saturating_duration_since(Instant::now());
            let event = tokio::time::timeout(left, self.events.recv())
                .await
                .unwrap_or_else(|_| panic!("timed out waiting for {what}: {:?}", self.session))
                .expect("socket thread is alive");
            self.session.handle(&mut self.engine, event, now_ms());
            self.flush();
        }
    }

    fn numbers(&mut self) -> Vec<(String, u64)> {
        let number = |row: &Arc<Row>| {
            let n = row.get("n").and_then(serde_json::Value::as_u64);
            (row.id().to_owned(), n.expect("n"))
        };
        self.engine.query("tasks").iter().map(number).collect()
    }
}

/// TCP proxy that resets every live connection on demand.
async fn proxy(target: SocketAddr) -> (SocketAddr, broadcast::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let (cut, _) = broadcast::channel(4);
    let cuts = cut.clone();
    tokio::spawn(async move {
        while let Ok((mut inbound, _)) = listener.accept().await {
            let mut cut = cuts.subscribe();
            tokio::spawn(async move {
                let Ok(mut outbound) = TcpStream::connect(target).await else {
                    return;
                };
                tokio::select! {
                    _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound) => {}
                    _ = cut.recv() => {}
                }
            });
        }
    });
    (addr, cut)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_replicas_converge_and_see_each_other() {
    let server = authority().await;
    let mut a = Replica::start(server.addr, TOKEN);
    for n in 0..20 {
        a.write(&format!("a{n:02}"), n);
    }
    a.until("a to drain", |r| r.engine.pending().is_empty())
        .await;

    let mut b = Replica::start(server.addr, TOKEN);
    b.until("b to catch up", |r| r.engine.query("tasks").len() == 20)
        .await;
    b.write("a00", 100);
    b.write("b", 1);
    b.until("b to drain", |r| r.engine.pending().is_empty())
        .await;
    a.until("a to see b's writes", |r| {
        r.engine.query("tasks").len() == 21
            && r.engine.query("tasks")[0].get("n") == Some(&json!(100))
    })
    .await;
    assert_eq!(a.numbers(), b.numbers());

    for replica in [&mut a, &mut b] {
        let cursor = Presence {
            room: "board".to_owned(),
            cursor_x: 3,
            cursor_y: 4,
            selection_id: Some("a00".to_owned()),
        };
        replica
            .session
            .send_presence(&replica.engine, cursor)
            .expect("room");
        replica.flush();
        // A room's presence reaches only those who joined it before. Frames of a session are
        // handled in order, so once this write is acknowledged, `replica` has joined.
        replica.write("joined", 1);
        replica
            .until("the join", |r| r.engine.pending().is_empty())
            .await;
    }
    a.until("a to see b's cursor", |r| {
        r.session.active_peers(now_ms()).len() == 1
    })
    .await;
    a.until("a round trip", |r| r.session.snapshot().rtt_ms.is_some())
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loses_and_duplicates_nothing_across_30_socket_drops() {
    let server = authority().await;
    let (addr, cut) = proxy(server.addr).await;
    let mut replica = Replica::start(addr, TOKEN);
    for drop in 1..=30_u64 {
        replica
            .until("a session", |r| r.session.snapshot().sessions >= drop)
            .await;
        for n in 0..5 {
            let id = (drop - 1) * 5 + n;
            replica.write(&format!("r{id:03}"), id);
        }
        cut.send(()).expect("proxy is connected");
        replica
            .until("the drop", |r| {
                r.session.snapshot().connection != ConnectionState::Open
            })
            .await;
    }
    replica
        .until("the queue to drain", |r| r.engine.pending().is_empty())
        .await;
    let expected: Vec<(String, u64)> = (0..150).map(|n| (format!("r{n:03}"), n)).collect();
    assert_eq!(replica.numbers(), expected);
    let client_id = replica.engine.client_id().to_owned();
    let page = server
        .app
        .authority()
        .pull(Arc::new(Principal::anonymous()), client_id, 0, None)
        .await
        .expect("pull");
    assert_eq!(page.last_mutation_id, 150);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rejected_token_is_reported_and_retried() {
    let server = authority().await;
    let mut replica = Replica::start(server.addr, "wrong-token-0123456789");
    replica
        .until("two attempts", |r| r.session.snapshot().attempt >= 2)
        .await;
    let error = replica
        .session
        .snapshot()
        .last_error
        .clone()
        .expect("error");
    assert!(error.message.contains("401"), "{error:?}");
}

#[test]
fn debug_output_hides_the_token() {
    let endpoint = Endpoint::new("wss://sync.example/v1/ws").with_token(TOKEN);
    assert!(!format!("{endpoint:?}").contains(TOKEN));
}
