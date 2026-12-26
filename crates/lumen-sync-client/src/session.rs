//! The WebSocket binding of `docs/design.md` §4 as a state machine without I/O or timers.
//!
//! The host feeds it [`Event`]s and carries out the [`Action`]s it returns; [`crate::connect`]
//! does both sides of the socket on a background thread. The rules match `WebSocketSyncClient` in
//! `@lumen-sync/core`.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use lumen_sync_core::{
    MutationEnvelope, PresenceState, PullPage, PushLimits, Rejection, SyncError, SyncFrame,
};

use crate::engine::{RebaseOutcome, ResyncReason, SyncEngine, mutation_bytes};

/// Error codes after which the base and mutation ids no longer match the authority: it was
/// replaced (`authority_mismatch`) or restored from an older backup (`version_ahead`).
const AUTHORITY_RESET_CODES: [&str; 2] = ["authority_mismatch", "version_ahead"];

#[derive(Debug, Clone)]
pub struct SessionOptions {
    /// First reconnect delay; doubles per failed attempt up to `max_backoff`.
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    /// Drop and reconnect when nothing arrived for this long (half-open sockets).
    pub heartbeat_timeout: Duration,
    /// Mutations per push frame. The authority accepts 1,000 by default.
    pub max_push_batch: usize,
    /// JSON bytes per push frame. The authority reads messages of up to 4 MiB by default.
    pub max_push_bytes: usize,
    /// Consecutive resyncs started without one completing before the session gives up.
    pub max_resyncs: u32,
    /// Rooms this replica may join. The authority allows 16 per session by default.
    pub max_presence_rooms: usize,
    /// How long a peer's presence stays visible without an update.
    pub presence_ttl: Duration,
    /// Jitter source in `[0, 1)`.
    pub random: fn() -> f64,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(10),
            heartbeat_timeout: Duration::from_secs(25),
            max_push_batch: 500,
            max_push_bytes: 1024 * 1024,
            max_resyncs: 3,
            max_presence_rooms: 16,
            presence_ttl: Duration::from_secs(15),
            random: system_random,
        }
    }
}

fn system_random() -> f64 {
    let mut bytes = [0_u8; 4];
    // Without randomness every client backs off by the same delay, which is only less polite.
    let _ = getrandom::fill(&mut bytes);
    f64::from(u32::from_ne_bytes(bytes)) / (f64::from(u32::MAX) + 1.0)
}

/// What happened to the socket. `conn` is the number given in [`Action::Connect`]; events of a
/// socket the session already replaced are ignored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    Opened {
        conn: u64,
    },
    Message {
        conn: u64,
        bytes: Vec<u8>,
    },
    /// The attempt failed or the socket closed.
    Closed {
        conn: u64,
        reason: String,
    },
    /// Sent at every heartbeat interval while the socket is open.
    Heartbeat {
        conn: u64,
    },
}

/// What the host must do with the socket. There is at most one: `Connect` replaces it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Open a socket after `delay` and report on it as `conn`.
    Connect { conn: u64, delay: Duration },
    /// Send one binary message on `conn`.
    Send { conn: u64, bytes: Vec<u8> },
    /// Close the socket, or cancel the pending attempt. No event is expected in return.
    Close { reason: &'static str },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionState {
    /// `start` was not called, or `stop` was.
    Stopped,
    /// Handshake in progress.
    Connecting,
    /// Subscribed: deltas stream in and pending writes stream out.
    Open,
    /// Waiting to reconnect.
    Backoff,
    /// The engine is partitioned (`set_online(false)`).
    Offline,
    /// The authority kept demanding resyncs; `stop` and look at `last_error`.
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionError {
    pub code: String,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionSnapshot {
    pub connection: ConnectionState,
    /// Consecutive failed attempts; reset by the first complete page of a session, or after a
    /// refusal by the first `pong`.
    pub attempt: u32,
    /// Sockets opened so far.
    pub sessions: u64,
    pub last_error: Option<SessionError>,
    /// Round trip of the last `ping`/`pong`.
    pub rtt_ms: Option<u64>,
    /// Bumped on every peer presence frame.
    pub presence_revision: u64,
}

/// This replica's cursor in one room, as sent by [`Session::send_presence`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Presence {
    pub room: String,
    pub cursor_x: i32,
    pub cursor_y: i32,
    pub selection_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Peer {
    pub state: PresenceState,
    pub updated_at_ms: u64,
}

/// Keeps one [`SyncEngine`] subscribed to its authority.
///
/// Delivery is at-least-once with exactly-once effect: every new socket resubscribes from the
/// engine's pull cursor and resends every pending mutation, and the authority skips the ones it
/// already committed. Only complete pages retire mutations, so a dropped socket loses nothing.
#[derive(Debug)]
pub struct Session {
    options: SessionOptions,
    started: bool,
    /// The current socket or attempt.
    conn: Option<u64>,
    open: bool,
    next_conn: u64,
    /// Highest mutation id sent on the current socket, under numbering `sent_epoch`.
    sent_through: u64,
    sent_epoch: u64,
    /// `subscription_epoch` the current socket subscribed with.
    subscribed_epoch: u64,
    /// Rejections up to this mutation id were reported, under numbering `reported_epoch`.
    reported_through: u64,
    reported_epoch: u64,
    rejections: Vec<Rejection>,
    /// Resyncs started since the last complete page.
    /// The authority refused something this session sent, and no socket has outlived it yet.
    refused: bool,
    resync_streak: u32,
    last_inbound_ms: u64,
    own_presence: BTreeMap<String, Presence>,
    /// By room and client id: a peer has a cursor in every room it joined.
    peers: HashMap<(String, String), Peer>,
    snapshot: ConnectionSnapshot,
    actions: Vec<Action>,
}

impl Session {
    pub fn new(options: SessionOptions) -> Self {
        Self {
            options,
            started: false,
            conn: None,
            open: false,
            next_conn: 1,
            sent_through: 0,
            sent_epoch: 0,
            subscribed_epoch: 0,
            reported_through: 0,
            reported_epoch: 0,
            rejections: Vec::new(),
            refused: false,
            resync_streak: 0,
            last_inbound_ms: 0,
            own_presence: BTreeMap::new(),
            peers: HashMap::new(),
            snapshot: ConnectionSnapshot {
                connection: ConnectionState::Stopped,
                attempt: 0,
                sessions: 0,
                last_error: None,
                rtt_ms: None,
                presence_revision: 0,
            },
            actions: Vec::new(),
        }
    }

    pub const fn snapshot(&self) -> &ConnectionSnapshot {
        &self.snapshot
    }

    /// Actions to carry out, in order. Take them after every call that can change the session.
    #[must_use]
    pub fn take_actions(&mut self) -> Vec<Action> {
        std::mem::take(&mut self.actions)
    }

    /// Mutations the authority's policy refused since the last call, each reported once. The
    /// optimistic copy goes with the next complete page.
    #[must_use]
    pub fn take_rejections(&mut self) -> Vec<Rejection> {
        std::mem::take(&mut self.rejections)
    }

    pub fn start(&mut self, engine: &SyncEngine) {
        if self.started {
            return;
        }
        self.started = true;
        self.resync_streak = 0;
        self.snapshot.connection = ConnectionState::Offline;
        self.snapshot.last_error = None;
        self.engine_changed(engine);
    }

    pub fn stop(&mut self) {
        if !self.started {
            return;
        }
        self.started = false;
        self.close("client stopped");
        self.snapshot.connection = ConnectionState::Stopped;
    }

    /// Call after every local write, `set_shape`, and `set_online`: sends new mutations,
    /// resubscribes, or follows the partition switch.
    pub fn engine_changed(&mut self, engine: &SyncEngine) {
        if !self.started || self.snapshot.connection == ConnectionState::Failed {
            return;
        }
        if !engine.is_online() {
            self.close("partitioned");
            self.snapshot.connection = ConnectionState::Offline;
        } else if self.conn.is_none() {
            self.connect(Duration::ZERO, ConnectionState::Connecting);
        } else if self.open && self.subscribed_epoch != engine.subscription_epoch() {
            // Pages in flight answer the old shape, so the new one gets a session of its own.
            self.close("shape changed");
            self.connect(Duration::ZERO, ConnectionState::Connecting);
        } else {
            self.flush(engine);
        }
    }

    /// Publishes this replica's cursor in its room (joining it) and keeps it alive on every
    /// heartbeat. While disconnected it is sent once connected.
    ///
    /// Fails on a presence the authority would refuse: it is sent again on every socket, so it
    /// would end each of them.
    pub fn send_presence(
        &mut self,
        engine: &SyncEngine,
        presence: Presence,
    ) -> Result<(), SyncError> {
        let max = PushLimits::default().max_identifier_bytes;
        let selection = presence.selection_id.as_deref().unwrap_or_default();
        if presence.room.is_empty() || presence.room.len() > max || selection.len() > max {
            return Err(SyncError::LimitExceeded(format!(
                "a presence room takes 1 to {max} bytes and a selection up to {max}"
            )));
        }
        if !self.own_presence.contains_key(&presence.room)
            && self.own_presence.len() >= self.options.max_presence_rooms
        {
            return Err(SyncError::LimitExceeded(format!(
                "a replica may join at most {} presence rooms",
                self.options.max_presence_rooms
            )));
        }
        self.send_presence_state(engine, &presence, false);
        self.own_presence.insert(presence.room.clone(), presence);
        Ok(())
    }

    /// Leaves a presence room. Its peers are told at once.
    pub fn leave_room(&mut self, engine: &SyncEngine, room: &str) {
        if let Some(presence) = self.own_presence.remove(room) {
            self.send_presence_state(engine, &presence, true);
        }
        self.peers.retain(|(joined, _), _| joined != room);
    }

    /// Peers seen in any joined room within the presence TTL, one entry per room and client,
    /// ordered by client id.
    pub fn active_peers(&self, now_ms: u64) -> Vec<&Peer> {
        let ttl = millis(self.options.presence_ttl);
        let mut peers: Vec<&Peer> = self
            .peers
            .values()
            .filter(|peer| now_ms.saturating_sub(peer.updated_at_ms) <= ttl)
            .collect();
        peers.sort_by(|a, b| {
            let (a, b) = (&a.state, &b.state);
            (&a.client_id, &a.room).cmp(&(&b.client_id, &b.room))
        });
        peers
    }

    pub fn handle(&mut self, engine: &mut SyncEngine, event: Event, now_ms: u64) {
        let (Event::Opened { conn }
        | Event::Message { conn, .. }
        | Event::Closed { conn, .. }
        | Event::Heartbeat { conn }) = event;
        if self.conn != Some(conn) {
            return;
        }
        match event {
            Event::Opened { .. } => self.on_open(engine, now_ms),
            Event::Message { bytes, .. } => {
                self.last_inbound_ms = now_ms;
                match SyncFrame::decode(&bytes) {
                    Ok(frame) => self.on_frame(engine, frame, now_ms),
                    Err(err) => self.drop_socket(engine, err.code(), err.to_string()),
                }
            }
            Event::Closed { reason, .. } => {
                self.conn = None;
                self.open = false;
                self.record_error("socket_closed", reason);
                self.back_off(engine);
            }
            Event::Heartbeat { .. } => self.on_heartbeat(engine, now_ms),
        }
    }

    fn on_open(&mut self, engine: &SyncEngine, now_ms: u64) {
        self.open = true;
        self.last_inbound_ms = now_ms;
        self.sent_through = 0;
        self.sent_epoch = engine.mutation_epoch();
        self.subscribed_epoch = engine.subscription_epoch();
        self.snapshot.connection = ConnectionState::Open;
        self.snapshot.sessions += 1;
        self.request_page(engine);
        self.resend_presence(engine);
        self.flush(engine);
    }

    /// Subscribes, or continues a catch-up: the authority sends one partial page per request.
    fn request_page(&mut self, engine: &SyncEngine) {
        self.send(&SyncFrame::PullRequest {
            since_version: engine.pull_cursor(),
            client_id: engine.client_id().to_owned(),
            shape: engine.shape().cloned(),
        });
    }

    fn on_heartbeat(&mut self, engine: &SyncEngine, now_ms: u64) {
        let timeout = millis(self.options.heartbeat_timeout);
        if now_ms.saturating_sub(self.last_inbound_ms) > timeout {
            let message = format!("nothing received for {timeout} ms");
            self.drop_socket(engine, "heartbeat_timeout", message);
            return;
        }
        self.send(&SyncFrame::Ping { sent_at_ms: now_ms });
        self.resend_presence(engine);
    }

    fn on_frame(&mut self, engine: &mut SyncEngine, frame: SyncFrame, now_ms: u64) {
        match frame {
            SyncFrame::PullDelta {
                server_version,
                last_mutation_id,
                records,
                has_more,
                authority_id,
                compacted_through,
                view_id,
                clock,
            } => {
                let page = PullPage {
                    server_version,
                    last_mutation_id,
                    records,
                    has_more,
                    authority_id,
                    compacted_through,
                    view_id,
                    clock,
                };
                match engine.rebase(page, now_ms) {
                    Ok(RebaseOutcome::Resync) => self.restart_for_resync(engine),
                    Ok(RebaseOutcome::Applied) => {
                        if has_more {
                            self.request_page(engine);
                        } else {
                            self.resync_streak = 0;
                            // Pages arrive before the authority answers what was sent, so after
                            // a refusal they do not show that this session gets any further.
                            if !self.refused {
                                self.snapshot.attempt = 0;
                            }
                            // A completed authority resync renumbered the queue: send it now.
                            self.flush(engine);
                        }
                    }
                    Err(err) => self.drop_socket(engine, err.code(), err.to_string()),
                }
            }
            SyncFrame::Presence { state } => {
                let key = (state.room.clone(), state.client_id.clone());
                if state.left {
                    self.peers.remove(&key);
                } else {
                    let updated_at_ms = now_ms;
                    self.peers.insert(
                        key,
                        Peer {
                            state,
                            updated_at_ms,
                        },
                    );
                }
                let ttl = millis(self.options.presence_ttl);
                self.peers
                    .retain(|_, peer| now_ms.saturating_sub(peer.updated_at_ms) <= ttl);
                self.snapshot.presence_revision += 1;
            }
            SyncFrame::Pong { sent_at_ms } => {
                self.snapshot.rtt_ms = Some(now_ms.saturating_sub(sent_at_ms));
                // Frames are answered in order: everything sent before the ping was accepted.
                self.refused = false;
                self.snapshot.attempt = 0;
            }
            SyncFrame::PushAck { receipt } => {
                if self.reported_epoch != engine.mutation_epoch() {
                    self.reported_epoch = engine.mutation_epoch();
                    self.reported_through = 0;
                }
                for rejection in receipt.rejections {
                    if rejection.mutation_id > self.reported_through {
                        self.reported_through = rejection.mutation_id;
                        self.rejections.push(rejection);
                    }
                }
            }
            SyncFrame::Error { code, message } => {
                if AUTHORITY_RESET_CODES.contains(&code.as_str()) {
                    self.record_error(&code, message);
                    engine.begin_resync(ResyncReason::Authority);
                    self.restart_for_resync(engine);
                } else {
                    // Pushes already in flight after a rejected one would only hit
                    // `mutation_gap`; a new session resends from the acknowledged watermark.
                    self.refused = true;
                    self.drop_socket(engine, &code, message);
                }
            }
            SyncFrame::Push { .. } | SyncFrame::PullRequest { .. } | SyncFrame::Ping { .. } => {
                let message = "the authority sent a client-to-server frame".to_owned();
                self.drop_socket(engine, "unexpected_frame", message);
            }
        }
    }

    /// Sends every pushable mutation the current socket has not carried yet.
    fn flush(&mut self, engine: &SyncEngine) {
        if !self.open {
            return;
        }
        if self.sent_epoch != engine.mutation_epoch() {
            self.sent_epoch = engine.mutation_epoch();
            self.sent_through = 0;
        }
        let queue = engine.pushable();
        let from = queue.partition_point(|m| m.mutation_id <= self.sent_through);
        for batch in batches(
            &queue[from..],
            self.options.max_push_batch,
            self.options.max_push_bytes,
        ) {
            self.send(&SyncFrame::Push {
                client_id: engine.client_id().to_owned(),
                mutations: batch.to_vec(),
                authority_id: engine.authority_id().map(str::to_owned),
            });
        }
        if let Some(last) = queue.last() {
            self.sent_through = last.mutation_id;
        }
    }

    fn resend_presence(&mut self, engine: &SyncEngine) {
        for presence in std::mem::take(&mut self.own_presence).into_values() {
            self.send_presence_state(engine, &presence, false);
            self.own_presence.insert(presence.room.clone(), presence);
        }
    }

    fn send_presence_state(&mut self, engine: &SyncEngine, presence: &Presence, left: bool) {
        self.send(&SyncFrame::Presence {
            state: PresenceState {
                room: presence.room.clone(),
                client_id: engine.client_id().to_owned(),
                cursor_x: presence.cursor_x,
                cursor_y: presence.cursor_y,
                selection_id: presence.selection_id.clone(),
                left,
            },
        });
    }

    fn send(&mut self, frame: &SyncFrame) {
        let Some(conn) = self.conn.filter(|_| self.open) else {
            return;
        };
        match frame.encode() {
            Ok(bytes) => self.actions.push(Action::Send { conn, bytes }),
            Err(err) => self.record_error(err.code(), err.to_string()),
        }
    }

    /// Replaces the socket right away: the next session subscribes from the resync cursor.
    fn restart_for_resync(&mut self, engine: &SyncEngine) {
        self.resync_streak += 1;
        if self.resync_streak > self.options.max_resyncs {
            let message = format!("{} resyncs without completing one", self.resync_streak);
            self.record_error("resync_loop", message);
            self.close("unrecoverable");
            self.snapshot.connection = ConnectionState::Failed;
            return;
        }
        self.close("resync");
        self.engine_changed(engine);
    }

    fn drop_socket(&mut self, engine: &SyncEngine, code: &str, message: String) {
        self.record_error(code, message);
        self.close("dropped");
        self.back_off(engine);
    }

    fn back_off(&mut self, engine: &SyncEngine) {
        if !engine.is_online() {
            self.snapshot.connection = ConnectionState::Offline;
            return;
        }
        self.snapshot.attempt = self.snapshot.attempt.saturating_add(1);
        let doublings = (self.snapshot.attempt - 1).min(31);
        let ceiling = self
            .options
            .initial_backoff
            .saturating_mul(1 << doublings)
            .min(self.options.max_backoff);
        // "Equal jitter": half fixed, half random, so a fleet does not reconnect in lockstep.
        let jitter = (self.options.random)().clamp(0.0, 1.0);
        self.connect(
            ceiling.mul_f64(0.5 + jitter / 2.0),
            ConnectionState::Backoff,
        );
    }

    fn connect(&mut self, delay: Duration, state: ConnectionState) {
        let conn = self.next_conn;
        self.next_conn += 1;
        self.conn = Some(conn);
        self.open = false;
        self.snapshot.connection = state;
        self.actions.push(Action::Connect { conn, delay });
    }

    fn close(&mut self, reason: &'static str) {
        self.open = false;
        if self.conn.take().is_some() {
            self.actions.push(Action::Close { reason });
        }
    }

    fn record_error(&mut self, code: &str, message: String) {
        self.snapshot.last_error = Some(SessionError {
            code: code.to_owned(),
            message,
        });
    }
}

/// Splits a queue into consecutive pushes. A mutation above `max_bytes` gets one of its own.
fn batches(
    mut queue: &[MutationEnvelope],
    max_count: usize,
    max_bytes: usize,
) -> impl Iterator<Item = &[MutationEnvelope]> {
    std::iter::from_fn(move || {
        let mut bytes = 0_usize;
        let fitting = queue
            .iter()
            .take(max_count)
            .take_while(|m| {
                bytes = bytes.saturating_add(mutation_bytes(m));
                bytes <= max_bytes
            })
            .count();
        let (batch, rest) = queue.split_at_checked(fitting.max(1))?;
        queue = rest;
        Some(batch)
    })
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use lumen_sync_core::{AuthorityClock, PushReceipt, Shape};
    use serde_json::json;

    use super::*;
    use crate::engine::Fields;

    const NOW: u64 = 1_000_000;

    fn options() -> SessionOptions {
        SessionOptions {
            random: || 0.0,
            ..SessionOptions::default()
        }
    }

    fn write(engine: &mut SyncEngine, row: &str) {
        let patch = Fields::from_iter([("n".to_owned(), json!(1))]);
        engine
            .mutate("tasks", row, Some(patch), NOW)
            .expect("mutate");
    }

    fn setup() -> (SyncEngine, Session) {
        (
            SyncEngine::new("c-test", 1).expect("engine"),
            Session::new(options()),
        )
    }

    /// Splits actions into the connects, the frames sent, and whether anything was closed.
    fn drain(session: &mut Session) -> (Vec<(u64, Duration)>, Vec<SyncFrame>, bool) {
        let (mut connects, mut frames, mut closed) = (Vec::new(), Vec::new(), false);
        for action in session.take_actions() {
            match action {
                Action::Connect { conn, delay } => connects.push((conn, delay)),
                Action::Send { bytes, .. } => {
                    frames.push(SyncFrame::decode(&bytes).expect("frame"));
                }
                Action::Close { .. } => closed = true,
            }
        }
        (connects, frames, closed)
    }

    fn message(conn: u64, frame: &SyncFrame) -> Event {
        Event::Message {
            conn,
            bytes: frame.encode().expect("encode"),
        }
    }

    fn delta(version: u64, last_mutation_id: u64, authority: &str) -> SyncFrame {
        page(version, last_mutation_id, authority, false)
    }

    fn page(version: u64, last_mutation_id: u64, authority: &str, has_more: bool) -> SyncFrame {
        SyncFrame::PullDelta {
            server_version: version,
            last_mutation_id,
            records: vec![],
            has_more,
            authority_id: authority.to_owned(),
            compacted_through: 0,
            view_id: String::new(),
            clock: AuthorityClock {
                now_ms: NOW,
                max_drift_ms: 60_000,
            },
        }
    }

    fn error(code: &str) -> SyncFrame {
        SyncFrame::Error {
            code: code.to_owned(),
            message: "test".to_owned(),
        }
    }

    /// Starts the session and opens its first socket (conn 1), discarding the actions.
    fn open(engine: &mut SyncEngine, session: &mut Session) {
        session.start(engine);
        session.handle(engine, Event::Opened { conn: 1 }, NOW);
        let _ = session.take_actions();
    }

    fn pushed_ids(frames: &[SyncFrame]) -> Vec<Vec<u64>> {
        frames
            .iter()
            .filter_map(|frame| match frame {
                SyncFrame::Push { mutations, .. } => {
                    Some(mutations.iter().map(|m| m.mutation_id).collect())
                }
                _ => None,
            })
            .collect()
    }

    #[test]
    fn subscribes_pushes_the_queue_in_batches_and_sends_each_write_once() {
        let mut engine = SyncEngine::new("c-test", 1).expect("engine");
        let mut session = Session::new(SessionOptions {
            max_push_batch: 2,
            ..options()
        });
        for row in ["a", "b", "c"] {
            write(&mut engine, row);
        }
        session.start(&engine);
        assert_eq!(drain(&mut session).0, [(1, Duration::ZERO)]);
        session.engine_changed(&engine);
        assert_eq!(session.take_actions(), [], "nothing before the open");

        session.handle(&mut engine, Event::Opened { conn: 1 }, NOW);
        let (_, frames, _) = drain(&mut session);
        assert!(matches!(
            frames[0],
            SyncFrame::PullRequest {
                since_version: 0,
                ..
            }
        ));
        assert_eq!(pushed_ids(&frames), [vec![1, 2], vec![3]]);

        write(&mut engine, "d");
        session.engine_changed(&engine);
        session.engine_changed(&engine);
        assert_eq!(pushed_ids(&drain(&mut session).1), [vec![4]]);
    }

    #[test]
    fn pushes_are_split_by_size_as_well() {
        let mut engine = SyncEngine::new("c-test", 1).expect("engine");
        let mut session = Session::new(SessionOptions {
            max_push_bytes: 700,
            ..options()
        });
        for (row, size) in [("a", 10), ("b", 400), ("c", 10), ("d", 900), ("e", 10)] {
            let patch = Fields::from_iter([("n".to_owned(), json!("x".repeat(size)))]);
            engine
                .mutate("tasks", row, Some(patch), NOW)
                .expect("mutate");
        }
        session.start(&engine);
        session.handle(&mut engine, Event::Opened { conn: 1 }, NOW);
        let pushed = pushed_ids(&drain(&mut session).1);
        assert_eq!(pushed, [vec![1, 2], vec![3], vec![4], vec![5]]);
    }

    #[test]
    fn a_partial_page_is_followed_by_a_request_for_the_next() {
        let (mut engine, mut session) = setup();
        open(&mut engine, &mut session);
        session.handle(&mut engine, message(1, &page(4, 0, "x", true)), NOW);
        let next = SyncFrame::PullRequest {
            since_version: 4,
            client_id: "c-test".to_owned(),
            shape: None,
        };
        assert_eq!(drain(&mut session).1, [next]);
        session.handle(&mut engine, message(1, &page(5, 0, "x", false)), NOW);
        assert_eq!(session.take_actions(), []);
    }

    /// The first page of a session arrives before the answer to its pushes, so it must not reset
    /// the backoff of a queue that is refused every time.
    #[test]
    fn repeated_refusals_back_off_until_a_session_outlives_them() {
        let (mut engine, mut session) = setup();
        write(&mut engine, "a");
        open(&mut engine, &mut session);
        let mut delays = Vec::new();
        for conn in 1..=4 {
            session.handle(&mut engine, message(conn, &delta(1, 0, "x")), NOW);
            session.handle(&mut engine, message(conn, &error("limit_exceeded")), NOW);
            delays.extend(drain(&mut session).0.into_iter().map(|(_, delay)| delay));
            session.handle(&mut engine, Event::Opened { conn: conn + 1 }, NOW);
        }
        assert_eq!(delays, [125, 250, 500, 1_000].map(Duration::from_millis));
        session.handle(
            &mut engine,
            message(5, &SyncFrame::Pong { sent_at_ms: NOW }),
            NOW,
        );
        assert_eq!(session.snapshot().attempt, 0);
    }

    #[test]
    fn a_dropped_socket_backs_off_and_resends_what_is_still_pending() {
        let (mut engine, mut session) = setup();
        write(&mut engine, "a");
        write(&mut engine, "b");
        open(&mut engine, &mut session);
        session.handle(&mut engine, message(1, &delta(1, 1, "x")), NOW);
        assert_eq!(engine.pending().len(), 1);

        let closed = |conn| Event::Closed {
            conn,
            reason: "reset".to_owned(),
        };
        session.handle(&mut engine, closed(1), NOW);
        assert_eq!(session.snapshot().connection, ConnectionState::Backoff);
        assert_eq!(drain(&mut session).0, [(2, Duration::from_millis(125))]);
        session.handle(&mut engine, closed(2), NOW);
        assert_eq!(drain(&mut session).0, [(3, Duration::from_millis(250))]);

        // A late event of a replaced socket changes nothing.
        session.handle(&mut engine, closed(1), NOW);
        assert_eq!(session.take_actions(), []);

        session.handle(&mut engine, Event::Opened { conn: 3 }, NOW);
        assert_eq!(pushed_ids(&drain(&mut session).1), [vec![2]]);
        assert_eq!(session.snapshot().attempt, 2);
        session.handle(&mut engine, message(3, &delta(2, 2, "x")), NOW);
        assert_eq!(session.snapshot().attempt, 0);
        assert_eq!(engine.pending(), []);
    }

    #[test]
    fn a_replaced_authority_resyncs_on_a_fresh_socket_and_renumbers() {
        let (mut engine, mut session) = setup();
        open(&mut engine, &mut session);
        session.handle(&mut engine, message(1, &delta(4, 0, "old")), NOW);
        write(&mut engine, "a");
        session.engine_changed(&engine);
        let _ = session.take_actions();

        session.handle(&mut engine, message(1, &error("authority_mismatch")), NOW);
        let (connects, frames, closed) = drain(&mut session);
        assert_eq!((connects, closed), (vec![(2, Duration::ZERO)], true));
        assert_eq!(frames, []);

        session.handle(&mut engine, Event::Opened { conn: 2 }, NOW);
        let (_, frames, _) = drain(&mut session);
        assert_eq!(pushed_ids(&frames).len(), 0, "no push before the rebuild");
        session.handle(&mut engine, message(2, &delta(9, 7, "new")), NOW);
        assert_eq!(pushed_ids(&drain(&mut session).1), [vec![8]]);
    }

    #[test]
    fn gives_up_when_resyncs_never_complete() {
        let (mut engine, mut session) = setup();
        open(&mut engine, &mut session);
        for conn in 1..=4 {
            session.handle(&mut engine, Event::Opened { conn }, NOW);
            session.handle(&mut engine, message(conn, &error("version_ahead")), NOW);
        }
        let snapshot = session.snapshot();
        assert_eq!(snapshot.connection, ConnectionState::Failed);
        assert_eq!(
            snapshot.last_error.as_ref().map(|e| e.code.as_str()),
            Some("resync_loop")
        );
        let _ = session.take_actions();
        write(&mut engine, "a");
        session.engine_changed(&engine);
        assert_eq!(session.take_actions(), []);
    }

    #[test]
    fn a_changed_shape_resubscribes_on_a_fresh_socket() {
        let (mut engine, mut session) = setup();
        open(&mut engine, &mut session);
        session.handle(&mut engine, message(1, &delta(4, 0, "x")), NOW);
        let shape = Shape { tables: vec![] };
        engine.set_shape(Some(shape.clone()));
        session.engine_changed(&engine);
        let (connects, _, closed) = drain(&mut session);
        assert_eq!((connects, closed), (vec![(2, Duration::ZERO)], true));
        session.handle(&mut engine, Event::Opened { conn: 2 }, NOW);
        let subscribe = SyncFrame::PullRequest {
            since_version: 0,
            client_id: "c-test".to_owned(),
            shape: Some(shape),
        };
        assert_eq!(drain(&mut session).1, [subscribe]);
    }

    #[test]
    fn rejections_are_reported_once_and_roll_back_with_the_next_page() {
        let (mut engine, mut session) = setup();
        open(&mut engine, &mut session);
        session.handle(&mut engine, message(1, &delta(4, 0, "x")), NOW);
        write(&mut engine, "a");
        write(&mut engine, "b");
        session.engine_changed(&engine);
        let ack = SyncFrame::PushAck {
            receipt: PushReceipt {
                server_version: 5,
                last_mutation_id: 2,
                applied_count: 1,
                deduplicated_count: 0,
                rejections: vec![Rejection {
                    mutation_id: 1,
                    table: "tasks".to_owned(),
                    row_id: "a".to_owned(),
                    reason: "no".to_owned(),
                }],
            },
        };
        session.handle(&mut engine, message(1, &ack), NOW);
        session.handle(&mut engine, message(1, &ack), NOW);
        assert_eq!(session.take_rejections().len(), 1);
        assert_eq!(engine.query("tasks").len(), 2);
        session.handle(&mut engine, message(1, &delta(5, 2, "x")), NOW);
        assert!(engine.query("tasks").is_empty());
    }

    #[test]
    fn heartbeats_ping_and_drop_a_silent_socket() {
        let (mut engine, mut session) = setup();
        open(&mut engine, &mut session);
        session.handle(&mut engine, Event::Heartbeat { conn: 1 }, NOW + 10_000);
        assert!(matches!(
            drain(&mut session).1[..],
            [SyncFrame::Ping { sent_at_ms }] if sent_at_ms == NOW + 10_000
        ));
        let pong = SyncFrame::Pong {
            sent_at_ms: NOW + 10_000,
        };
        session.handle(&mut engine, message(1, &pong), NOW + 10_007);
        assert_eq!(session.snapshot().rtt_ms, Some(7));

        session.handle(&mut engine, Event::Heartbeat { conn: 1 }, NOW + 40_000);
        let (connects, _, closed) = drain(&mut session);
        assert_eq!((connects.len(), closed), (1, true));
    }

    #[test]
    fn a_partition_holds_no_socket_and_keeps_queueing() {
        let (mut engine, mut session) = setup();
        open(&mut engine, &mut session);
        engine.set_online(false);
        session.engine_changed(&engine);
        assert_eq!(session.snapshot().connection, ConnectionState::Offline);
        assert_eq!(session.take_actions().len(), 1);
        write(&mut engine, "a");
        session.engine_changed(&engine);
        assert_eq!(session.take_actions(), []);

        engine.set_online(true);
        session.engine_changed(&engine);
        assert_eq!(drain(&mut session).0, [(2, Duration::ZERO)]);
        session.stop();
        assert_eq!(session.snapshot().connection, ConnectionState::Stopped);
        assert!(drain(&mut session).2);
    }

    #[test]
    fn presence_is_resent_on_reconnect_and_peers_expire() {
        let (mut engine, mut session) = setup();
        let own = Presence {
            room: "r".to_owned(),
            cursor_x: 1,
            cursor_y: 2,
            selection_id: None,
        };
        session.send_presence(&engine, own.clone()).expect("room");
        for (room, selection_id) in [("", None), ("r2", Some("x".repeat(257)))] {
            let refused = Presence {
                room: room.to_owned(),
                selection_id,
                ..own.clone()
            };
            assert!(session.send_presence(&engine, refused).is_err());
        }
        session.start(&engine);
        session.handle(&mut engine, Event::Opened { conn: 1 }, NOW);
        let sent = drain(&mut session).1;
        assert!(
            sent.iter()
                .any(|f| matches!(f, SyncFrame::Presence { state } if state.client_id == "c-test"))
        );

        let peer = |room: &str, left| SyncFrame::Presence {
            state: PresenceState {
                room: room.to_owned(),
                client_id: "peer".to_owned(),
                cursor_x: 0,
                cursor_y: 0,
                selection_id: Some("t1".to_owned()),
                left,
            },
        };
        session.handle(&mut engine, message(1, &peer("r", false)), NOW);
        session.handle(&mut engine, message(1, &peer("r2", false)), NOW);
        assert_eq!(session.snapshot().presence_revision, 2);
        assert_eq!(session.active_peers(NOW + 15_000).len(), 2, "one per room");
        assert_eq!(session.active_peers(NOW + 15_001).len(), 0);
        session.handle(&mut engine, message(1, &peer("r2", true)), NOW);
        assert_eq!(session.active_peers(NOW).len(), 1);

        session.leave_room(&engine, "r");
        assert!(matches!(
            &drain(&mut session).1[..],
            [SyncFrame::Presence { state }] if state.left && state.room == "r"
        ));
        assert_eq!(session.active_peers(NOW).len(), 0);
    }

    #[test]
    fn a_malformed_frame_drops_the_socket() {
        let (mut engine, mut session) = setup();
        open(&mut engine, &mut session);
        let garbage = Event::Message {
            conn: 1,
            bytes: vec![0, 1, 2],
        };
        session.handle(&mut engine, garbage, NOW);
        let code = session
            .snapshot()
            .last_error
            .as_ref()
            .map(|e| e.code.clone());
        assert_eq!(code.as_deref(), Some("invalid_frame"));
        assert_eq!(session.snapshot().connection, ConnectionState::Backoff);
    }
}
