//! Native Lumen Sync replica: the Rust counterpart of `@lumen-sync/core`'s client side
//! (`docs/design.md` §6).
//!
//! - [`SyncEngine`] keeps the authoritative base and the optimistic queue. It is synchronous and
//!   does no I/O.
//! - [`Session`] is the WebSocket protocol as a state machine: events in, [`Action`]s out. It
//!   does no I/O either, so every reconnect and resync path is testable without a socket.
//! - [`connect`] carries out those actions on a background thread, for hosts with their own event
//!   loop (see `lumen-sync-gpui`).

mod engine;
mod session;
mod ws;

pub use engine::{
    Fields, MAX_MUTATION_BYTES, RebaseOutcome, ResyncReason, Row, Rows, SyncEngine, SyncStatus,
};
pub use lumen_sync_core::{
    AuthorityClock, Condition, Hlc, MutationEnvelope, Op, PresenceState, PullPage, PushLimits,
    Rejection, Shape, SyncError, SyncFrame, TableShape,
};
pub use session::{
    Action, ConnectionSnapshot, ConnectionState, Event, Peer, Presence, Session, SessionError,
    SessionOptions,
};
pub use ws::{Connector, Endpoint, connect};
