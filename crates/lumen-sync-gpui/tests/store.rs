//! The ROADMAP milestone 5 gate on GPUI, plus one run against a real `lumen-sync-server`.

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use gpui::{
    AppContext as _, Context, Entity, IntoElement, ParentElement as _, Render, TestAppContext,
    Window, div,
};
use lumen_sync_core::{
    Decision, DeltaRecord, Hlc, Policy, Principal, SqliteAuthorityEngine, Write,
};
use lumen_sync_gpui::{
    AuthorityClock, Condition, ConnectionState, Endpoint, Fields, Op, Presence, PullPage, Query,
    Rejected, Shape, SyncEngine, SyncStore, TableShape,
};
use lumen_sync_server::{App, ServerConfig, serve};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::watch;

/// A view of one table that counts how often GPUI renders it.
struct QueryView {
    query: Entity<Query>,
    renders: Rc<Cell<usize>>,
}

impl QueryView {
    fn new(
        store: &Entity<SyncStore>,
        table: &str,
        renders: Rc<Cell<usize>>,
        cx: &mut Context<Self>,
    ) -> Self {
        let query = store.update(cx, |store, cx| store.query(table, cx));
        cx.observe(&query, |_, _, cx| cx.notify()).detach();
        Self { query, renders }
    }
}

impl Render for QueryView {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.renders.set(self.renders.get() + 1);
        div().children(
            self.query
                .read(cx)
                .rows()
                .iter()
                .map(|row| row.id().to_owned()),
        )
    }
}

fn title(text: &str) -> Fields {
    Fields::from_iter([("title".to_owned(), json!(text))])
}

fn open_store(cx: &mut TestAppContext) -> Entity<SyncStore> {
    let engine = SyncEngine::new("c-test", 1).expect("engine");
    cx.new(|cx| SyncStore::new(engine, cx))
}

fn write(store: &Entity<SyncStore>, table: &str, row: &str, text: &str, cx: &mut TestAppContext) {
    store.update(cx, |store, cx| {
        store
            .mutate(table, row, Some(title(text)), cx)
            .expect("mutate");
    });
    cx.run_until_parked();
}

/// Opens a window on `table`; returns its render counter.
fn open_view(store: &Entity<SyncStore>, table: &str, cx: &mut TestAppContext) -> Rc<Cell<usize>> {
    let renders = Rc::new(Cell::new(0));
    let counter = Rc::clone(&renders);
    cx.add_window(|_, cx| QueryView::new(store, table, counter, cx));
    cx.run_until_parked();
    renders
}

#[gpui::test]
fn an_unchanged_query_renders_zero_more_times_across_unrelated_writes(cx: &mut TestAppContext) {
    let store = open_store(cx);
    write(&store, "tasks", "t1", "a", cx);
    let tasks = open_view(&store, "tasks", cx);
    let labels = open_view(&store, "labels", cx);
    let (tasks_before, labels_before) = (tasks.get(), labels.get());
    assert!(tasks_before > 0);

    for n in 0..200 {
        write(
            &store,
            "labels",
            &format!("l{}", n % 10),
            &n.to_string(),
            cx,
        );
    }
    assert_eq!(tasks.get(), tasks_before);
    assert_eq!(labels.get(), labels_before + 200);

    // The authority confirms the task and changes another table; the replica goes offline.
    let record = |version, table: &str, row: &str, data: Value| DeltaRecord {
        server_version: version,
        table: table.to_owned(),
        row_id: row.to_owned(),
        hlc: Hlc::new(1, 0, 2),
        deleted: false,
        data,
    };
    let page = PullPage {
        server_version: 2,
        last_mutation_id: 1,
        records: vec![
            record(1, "tasks", "t1", json!({"title": "a"})),
            record(2, "people", "p1", json!({"title": "x"})),
        ],
        has_more: false,
        authority_id: "authority".to_owned(),
        compacted_through: 0,
        view_id: String::new(),
        clock: AuthorityClock {
            now_ms: 0,
            max_drift_ms: u64::MAX,
        },
    };
    store.update(cx, |store, cx| {
        store.rebase(page, cx).expect("rebase");
        store.set_online(false, cx);
    });
    cx.run_until_parked();
    assert_eq!(tasks.get(), tasks_before);
    assert_eq!(labels.get(), labels_before + 200);

    write(&store, "tasks", "t1", "b", cx);
    assert_eq!(tasks.get(), tasks_before + 1);
    assert_eq!(labels.get(), labels_before + 200);
}

#[gpui::test]
fn queries_are_shared_while_held_and_released_afterwards(cx: &mut TestAppContext) {
    let store = open_store(cx);
    let first = store.update(cx, |store, cx| store.query("tasks", cx));
    let second = store.update(cx, |store, cx| store.query("tasks", cx));
    assert_eq!(first, second);
    write(&store, "tasks", "t1", "a", cx);
    first.read_with(cx, |query, _| {
        assert_eq!((query.table(), query.rows().len()), ("tasks", 1));
    });

    let weak = first.downgrade();
    drop((first, second));
    cx.run_until_parked();
    assert!(weak.upgrade().is_none());
    write(&store, "tasks", "t2", "b", cx);
    let again = store.update(cx, |store, cx| store.query("tasks", cx));
    again.read_with(cx, |query, _| assert_eq!(query.rows().len(), 2));
}

#[gpui::test]
fn status_follows_the_replica_and_rejected_writes_change_nothing(cx: &mut TestAppContext) {
    let store = open_store(cx);
    let status = store.read_with(cx, |store, _| store.status().clone());
    write(&store, "tasks", "t1", "a", cx);
    status.read_with(cx, |status, _| assert_eq!(status.pending_count, 1));
    store.update(cx, |store, cx| {
        let nested = Fields::from_iter([("tags".to_owned(), json!([1]))]);
        assert!(store.mutate("tasks", "t1", Some(nested), cx).is_err());
    });
    status.read_with(cx, |status, _| assert_eq!(status.pending_count, 1));
}

/// Refuses writes to every table but `tasks`.
struct TasksOnly;

impl Policy for TasksOnly {
    fn revision(&self) -> &'static str {
        "1"
    }

    fn authorize(&self, _: &Principal, write: &Write<'_>) -> Decision {
        if write.table == "tasks" {
            Decision::Accept
        } else {
            Decision::Reject("read-only".to_owned())
        }
    }
}

/// Runs a real server on its own thread. It stops when the returned sender is dropped.
fn start_server() -> (SocketAddr, watch::Sender<bool>) {
    let (stop, stop_rx) = watch::channel(false);
    let (addr_tx, addr_rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        runtime.block_on(async move {
            let engine = SqliteAuthorityEngine::open_in_memory(1, 60_000)
                .expect("engine")
                .with_policy(Arc::new(TasksOnly));
            let app = App::new(engine, ServerConfig::default()).expect("app");
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            addr_tx
                .send(listener.local_addr().expect("addr"))
                .expect("test is running");
            serve(listener, Arc::clone(&app), stop_rx)
                .await
                .expect("serve");
        });
    });
    (addr_rx.recv().expect("server started"), stop)
}

/// Lets real sockets deliver until `done` holds.
fn wait_for(cx: &mut TestAppContext, what: &str, done: impl Fn(&mut TestAppContext) -> bool) {
    for _ in 0..2_000 {
        cx.run_until_parked();
        if done(cx) {
            return;
        }
        // Real time, not the test clock: the peer is a real server on another thread.
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out waiting for {what}");
}

#[gpui::test]
fn two_stores_sync_through_a_real_server(cx: &mut TestAppContext) {
    cx.executor().allow_parking();
    let (addr, _stop) = start_server();
    let mut connect = |node| {
        let engine = SyncEngine::new(format!("gpui-{node}"), node).expect("engine");
        let store = cx.new(|cx| SyncStore::new(engine, cx));
        store.update(cx, |store, cx| {
            let endpoint = Endpoint::new(format!("ws://{addr}/v1/ws"));
            store.connect(endpoint, cx).expect("socket thread");
        });
        store
    };
    let (a, b) = (connect(1), connect(2));
    let rows = b.update(cx, |store, cx| store.query("tasks", cx));
    write(&a, "tasks", "t1", "from a", cx);
    wait_for(cx, "b to show a's write", |cx| {
        rows.read_with(cx, |query, _| {
            query
                .rows()
                .first()
                .is_some_and(|row| row.get("title") == Some(&json!("from a")))
        })
    });
    wait_for(cx, "a's queue to drain", |cx| {
        a.read_with(cx, |store, cx| store.status().read(cx).pending_count == 0)
    });

    let refused = Rc::new(Cell::new(0));
    let count = Rc::clone(&refused);
    let _subscription = cx.update(|cx| {
        cx.subscribe(&a, move |_, Rejected(rejection), _| {
            assert_eq!(rejection.reason, "read-only");
            count.set(count.get() + 1);
        })
    });
    let labels = a.update(cx, |store, cx| store.query("labels", cx));
    write(&a, "labels", "l1", "x", cx);
    labels.read_with(cx, |query, _| assert_eq!(query.rows().len(), 1));
    wait_for(cx, "the refused write to roll back", |cx| {
        labels.read_with(cx, |query, _| query.rows().is_empty())
    });
    assert_eq!(refused.get(), 1);

    write(&a, "tasks", "t2", "second", cx);
    let only_second = Shape {
        tables: vec![TableShape {
            table: "tasks".to_owned(),
            r#where: vec![Condition {
                field: "title".to_owned(),
                op: Op::Eq,
                value: json!("second"),
            }],
        }],
    };
    b.update(cx, |store, cx| store.set_shape(Some(only_second), cx));
    wait_for(cx, "b's shape", |cx| {
        rows.read_with(cx, |query, _| {
            query.rows().len() == 1 && query.rows()[0].id() == "t2"
        })
    });

    for store in [&a, &b] {
        store.update(cx, |store, cx| {
            let presence = Presence {
                room: "board".to_owned(),
                cursor_x: 1,
                cursor_y: 2,
                selection_id: None,
            };
            store.send_presence(presence, cx).expect("room");
        });
        // A room's presence reaches only those who joined it before. Frames of a session are
        // handled in order, so once this write is acknowledged, `store` has joined.
        write(store, "tasks", "joined", "yes", cx);
        wait_for(cx, "the join", |cx| {
            store.read_with(cx, |store, cx| store.status().read(cx).pending_count == 0)
        });
    }
    let connection = a.read_with(cx, |store, _| store.connection().clone());
    wait_for(cx, "b's cursor", |cx| {
        connection.read_with(cx, |c, _| {
            c.peers().iter().any(|p| p.state.client_id == "gpui-2")
        })
    });

    a.update(cx, SyncStore::disconnect);
    connection.read_with(cx, |c, _| {
        assert_eq!(c.snapshot().connection, ConnectionState::Stopped);
    });
}
