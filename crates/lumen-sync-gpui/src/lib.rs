//! GPUI bindings for Lumen Sync, for `@xds` and other GPUI desktop apps.
//!
//! [`SyncStore`] owns a replica and its connection. What views read lives in entities of its own:
//! one [`Query`] per table, one [`Status`], one [`Connection`]. Each notifies only when what it
//! holds changed, so a view that observes `tasks` is not rendered again by writes to other tables,
//! by status changes, or by the authority confirming rows that were already on screen.
//!
//! ```no_run
//! use gpui::{AppContext as _, Context, Entity, IntoElement, ParentElement as _, Render, Window, div};
//! use lumen_sync_gpui::{Endpoint, Query, SyncEngine, SyncStore};
//!
//! struct Tasks {
//!     tasks: Entity<Query>,
//! }
//!
//! impl Tasks {
//!     fn new(store: &Entity<SyncStore>, cx: &mut Context<Self>) -> Self {
//!         let tasks = store.update(cx, |store, cx| store.query("tasks", cx));
//!         cx.observe(&tasks, |_, _, cx| cx.notify()).detach();
//!         Self { tasks }
//!     }
//! }
//!
//! impl Render for Tasks {
//!     fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
//!         div().children(self.tasks.read(cx).rows().iter().map(|row| row.id().to_owned()))
//!     }
//! }
//!
//! fn open_store(cx: &mut gpui::App) -> Result<Entity<SyncStore>, Box<dyn std::error::Error>> {
//!     let engine = SyncEngine::with_random_identity()?;
//!     let store = cx.new(|cx| SyncStore::new(engine, cx));
//!     store.update(cx, |store, cx| {
//!         store.connect(Endpoint::new("wss://sync.example/v1/ws"), cx)
//!     })?;
//!     Ok(store)
//! }
//! ```

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use gpui::{AppContext as _, Context, Entity, EventEmitter, Task, WeakEntity};
pub use lumen_sync_client::{
    AuthorityClock, Condition, ConnectionSnapshot, ConnectionState, Endpoint, Fields,
    MutationEnvelope, Op, Peer, Presence, PullPage, RebaseOutcome, Rejection, ResyncReason, Row,
    Rows, SessionOptions, Shape, SyncEngine, SyncError, SyncStatus, TableShape,
};
use lumen_sync_client::{Connector, Event, Session};

/// Live rows of one table, from [`SyncStore::query`].
#[derive(Debug)]
pub struct Query {
    table: Arc<str>,
    rows: Rows,
}

impl Query {
    pub fn table(&self) -> &str {
        &self.table
    }

    /// Projected rows sorted by id. Cheap to clone; unchanged rows keep their `Arc`.
    pub const fn rows(&self) -> &Rows {
        &self.rows
    }
}

/// Live replica status, from [`SyncStore::status`].
#[derive(Debug)]
pub struct Status(SyncStatus);

impl std::ops::Deref for Status {
    type Target = SyncStatus;

    fn deref(&self) -> &SyncStatus {
        &self.0
    }
}

/// Live connection state and peers, from [`SyncStore::connection`]. Also notifies on every peer
/// presence frame and heartbeat, so presence that expired disappears within a heartbeat.
#[derive(Debug)]
pub struct Connection {
    snapshot: ConnectionSnapshot,
    peers: Vec<Peer>,
}

impl Connection {
    pub const fn snapshot(&self) -> &ConnectionSnapshot {
        &self.snapshot
    }

    /// Peers seen in any joined room within the presence TTL.
    pub fn peers(&self) -> &[Peer] {
        &self.peers
    }
}

/// A write the authority's policy refused, emitted by [`SyncStore`]: `cx.subscribe` to show why it
/// disappears.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rejected(pub Rejection);

impl EventEmitter<Rejected> for SyncStore {}

/// A replica, its connection, and the entities views observe.
#[derive(Debug)]
pub struct SyncStore {
    engine: SyncEngine,
    session: Session,
    connector: Option<Connector>,
    /// Delivers socket events; dropping it stops them.
    pump: Option<Task<()>>,
    queries: HashMap<Arc<str>, WeakEntity<Query>>,
    status: Entity<Status>,
    connection: Entity<Connection>,
    now: fn() -> u64,
}

impl SyncStore {
    pub fn new(engine: SyncEngine, cx: &mut Context<Self>) -> Self {
        Self::with_options(engine, SessionOptions::default(), cx)
    }

    pub fn with_options(
        engine: SyncEngine,
        options: SessionOptions,
        cx: &mut Context<Self>,
    ) -> Self {
        let session = Session::new(options);
        let status = Status(engine.status());
        let connection = Connection {
            snapshot: session.snapshot().clone(),
            peers: Vec::new(),
        };
        Self {
            engine,
            session,
            connector: None,
            pump: None,
            queries: HashMap::new(),
            status: cx.new(|_| status),
            connection: cx.new(|_| connection),
            now: system_now_ms,
        }
    }

    /// Connects to the authority and stays connected until [`disconnect`](Self::disconnect) or
    /// until the store is dropped. Replaces a previous connection.
    pub fn connect(&mut self, endpoint: Endpoint, cx: &mut Context<Self>) -> std::io::Result<()> {
        self.disconnect(cx);
        let (connector, mut events) = lumen_sync_client::connect(endpoint)?;
        self.connector = Some(connector);
        self.pump = Some(cx.spawn(async move |store, cx| {
            while let Some(event) = events.recv().await {
                if store
                    .update(cx, |store, cx| store.on_event(event, cx))
                    .is_err()
                {
                    return;
                }
            }
        }));
        self.session.start(&self.engine);
        self.sync(cx);
        Ok(())
    }

    /// Closes the connection. Local writes keep working and are sent after the next `connect`.
    pub fn disconnect(&mut self, cx: &mut Context<Self>) {
        self.session.stop();
        self.sync(cx);
        self.connector = None;
        self.pump = None;
    }

    pub const fn engine(&self) -> &SyncEngine {
        &self.engine
    }

    /// The live rows of `table`. Views that ask for the same table share one entity, which exists
    /// for as long as one of them holds it.
    pub fn query(&mut self, table: &str, cx: &mut Context<Self>) -> Entity<Query> {
        if let Some(query) = self.queries.get(table).and_then(WeakEntity::upgrade) {
            return query;
        }
        let table: Arc<str> = table.into();
        let query = Query {
            table: Arc::clone(&table),
            rows: self.engine.query(&table),
        };
        let query = cx.new(|_| query);
        self.queries.insert(table, query.downgrade());
        query
    }

    pub const fn status(&self) -> &Entity<Status> {
        &self.status
    }

    pub const fn connection(&self) -> &Entity<Connection> {
        &self.connection
    }

    /// Writes `patch` to the row (`None` deletes it). Queries show it at once; the authority gets
    /// it as soon as the store is connected.
    pub fn mutate(
        &mut self,
        table: &str,
        row_id: &str,
        patch: Option<Fields>,
        cx: &mut Context<Self>,
    ) -> Result<MutationEnvelope, SyncError> {
        let mutation = self.engine.mutate(table, row_id, patch, (self.now)())?;
        self.session.engine_changed(&self.engine);
        self.sync(cx);
        Ok(mutation)
    }

    /// Subscribes to other rows (`None`: all the caller may read). Queries keep the old rows until
    /// the new ones are complete.
    pub fn set_shape(&mut self, shape: Option<Shape>, cx: &mut Context<Self>) {
        self.engine.set_shape(shape);
        self.session.engine_changed(&self.engine);
        self.sync(cx);
    }

    /// `false` partitions the replica from the authority; writes keep queueing.
    pub fn set_online(&mut self, online: bool, cx: &mut Context<Self>) {
        self.engine.set_online(online);
        self.session.engine_changed(&self.engine);
        self.sync(cx);
    }

    /// Shows this replica's cursor to the peers in `presence.room`, and joins that room. Fails on
    /// a presence the authority would refuse.
    pub fn send_presence(
        &mut self,
        presence: Presence,
        cx: &mut Context<Self>,
    ) -> Result<(), SyncError> {
        self.session.send_presence(&self.engine, presence)?;
        self.sync(cx);
        Ok(())
    }

    /// Leaves a presence room. Its peers are told at once.
    pub fn leave_room(&mut self, room: &str, cx: &mut Context<Self>) {
        self.session.leave_room(&self.engine, room);
        self.sync(cx);
    }

    /// Applies an authoritative page that did not come through [`connect`](Self::connect), for
    /// hosts with a transport of their own.
    pub fn rebase(
        &mut self,
        page: PullPage,
        cx: &mut Context<Self>,
    ) -> Result<RebaseOutcome, SyncError> {
        let outcome = self.engine.rebase(page, (self.now)())?;
        self.sync(cx);
        Ok(outcome)
    }

    fn on_event(&mut self, event: Event, cx: &mut Context<Self>) {
        self.session.handle(&mut self.engine, event, (self.now)());
        self.sync(cx);
    }

    /// Hands the session's actions to the socket, then updates each entity whose content changed.
    fn sync(&mut self, cx: &mut Context<Self>) {
        let actions = self.session.take_actions();
        if let Some(connector) = &self.connector {
            connector.run(actions);
        }
        for rejection in self.session.take_rejections() {
            cx.emit(Rejected(rejection));
        }

        let engine = &mut self.engine;
        self.queries.retain(|table, query| {
            let Some(query) = query.upgrade() else {
                return false;
            };
            let rows = engine.query(table);
            if !Arc::ptr_eq(&rows, &query.read(cx).rows) {
                query.update(cx, |query, cx| {
                    query.rows = rows;
                    cx.notify();
                });
            }
            true
        });

        let status = self.engine.status();
        if status != self.status.read(cx).0 {
            self.status.update(cx, |current, cx| {
                current.0 = status;
                cx.notify();
            });
        }

        let snapshot = self.session.snapshot();
        let peers = self.session.active_peers((self.now)());
        let current = self.connection.read(cx);
        if *snapshot != current.snapshot || !peers.iter().copied().eq(&current.peers) {
            let next = Connection {
                snapshot: snapshot.clone(),
                peers: peers.into_iter().cloned().collect(),
            };
            self.connection.update(cx, |current, cx| {
                *current = next;
                cx.notify();
            });
        }
    }
}

fn system_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
