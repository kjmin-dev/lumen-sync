//! `lumen-sync-server`: the HTTP and WebSocket transport around
//! [`lumen_sync_core::SqliteAuthorityEngine`] (see `docs/design.md` §4).

mod authority;
mod config;
mod error;
mod http;
mod ws;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ::http::{HeaderMap, StatusCode};
use lumen_sync_core::{PresenceState, Principal, SqliteAuthorityEngine, SyncFrame};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, broadcast, mpsc, watch};
use tracing::{info, warn};

pub use crate::authority::Authority;
use crate::config::bearer_tokens;
pub use crate::config::{Authenticator, ServerConfig, WS_BEARER_PREFIX, WS_PROTOCOL};
pub use crate::error::ApiError;

/// Presence frames buffered per WebSocket session before a slow session starts skipping them.
/// Presence is ephemeral, so dropping stale cursor positions is the intended behavior.
const PRESENCE_BUFFER: usize = 1_024;

#[derive(Debug, Clone)]
pub(crate) struct PresenceEvent {
    /// Session that sent it, so it is not echoed back; `None` for HTTP.
    from_session: Option<u64>,
    state: PresenceState,
}

/// Shared server state: configuration, the authority, and the presence hub.
pub struct App {
    config: ServerConfig,
    authenticator: Option<Box<dyn Authenticator>>,
    authority: Authority,
    presence: broadcast::Sender<PresenceEvent>,
    connections: Arc<Semaphore>,
    next_session: AtomicU64,
    /// Same bound as push identifiers, applied to presence fields (which never reach storage).
    max_identifier_bytes: usize,
}

impl App {
    pub fn new(engine: SqliteAuthorityEngine, config: ServerConfig) -> Result<Arc<Self>, String> {
        Self::build(engine, config, None)
    }

    /// An app whose callers have identities, for an engine with a
    /// [`Policy`](lumen_sync_core::Policy). `examples/policy_server.rs` is a complete one.
    pub fn with_authenticator(
        engine: SqliteAuthorityEngine,
        config: ServerConfig,
        authenticator: impl Authenticator + 'static,
    ) -> Result<Arc<Self>, String> {
        if config.auth_token.is_some() {
            return Err("set either an auth token or an authenticator, not both".to_owned());
        }
        Self::build(engine, config, Some(Box::new(authenticator)))
    }

    fn build(
        engine: SqliteAuthorityEngine,
        config: ServerConfig,
        authenticator: Option<Box<dyn Authenticator>>,
    ) -> Result<Arc<Self>, String> {
        config.validate()?;
        let max_identifier_bytes = engine.limits().max_identifier_bytes;
        let authority =
            Authority::new(engine, config.max_pull_records).map_err(|err| err.to_string())?;
        Ok(Arc::new(Self {
            connections: Arc::new(Semaphore::new(config.max_connections)),
            presence: broadcast::Sender::new(PRESENCE_BUFFER),
            next_session: AtomicU64::new(1),
            max_identifier_bytes,
            authenticator,
            authority,
            config,
        }))
    }

    pub const fn config(&self) -> &ServerConfig {
        &self.config
    }

    pub const fn authority(&self) -> &Authority {
        &self.authority
    }

    /// The caller's identity, or `None` to answer 401.
    fn authenticate(&self, headers: &HeaderMap) -> Option<Principal> {
        match &self.authenticator {
            Some(authenticator) => authenticator.authenticate(bearer_tokens(headers).next()),
            None => self.config.authorized(headers).then(Principal::anonymous),
        }
    }

    fn session_id(&self) -> u64 {
        self.next_session.fetch_add(1, Ordering::Relaxed)
    }

    fn publish_presence(
        &self,
        from_session: Option<u64>,
        state: &PresenceState,
    ) -> Result<(), ApiError> {
        let max = self.max_identifier_bytes;
        let fields = [
            Some(state.room.as_str()),
            Some(state.client_id.as_str()),
            state.selection_id.as_deref(),
        ];
        if state.room.is_empty() || state.client_id.is_empty() {
            return Err(ApiError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_presence",
                "presence room and clientId must not be empty",
            ));
        }
        if fields.into_iter().flatten().any(|f| f.len() > max) {
            return Err(ApiError::new(
                StatusCode::PAYLOAD_TOO_LARGE,
                "limit_exceeded",
                format!("presence identifiers must be at most {max} bytes"),
            ));
        }
        // No receivers is not an error: nobody is in any room yet.
        let _ = self.presence.send(PresenceEvent {
            from_session,
            state: state.clone(),
        });
        Ok(())
    }
}

/// Per-connection context handed to request handlers.
#[derive(Clone)]
pub(crate) struct ConnContext {
    shutdown: watch::Receiver<bool>,
    /// Held by every connection and WebSocket session; `serve` waits for all clones to drop.
    _drain: mpsc::Sender<()>,
    /// Released when the connection, or the WebSocket session it upgraded into, ends.
    _permit: Arc<OwnedSemaphorePermit>,
    peer: SocketAddr,
}

/// Accepts connections until `shutdown` turns `true` (or its sender is dropped), then lets
/// in-flight requests and WebSocket sessions finish for up to
/// [`ServerConfig::shutdown_grace`]. Sessions are told to close with code 1001.
pub async fn serve(
    listener: TcpListener,
    app: Arc<App>,
    shutdown: watch::Receiver<bool>,
) -> std::io::Result<()> {
    let (drain_tx, mut drain_rx) = mpsc::channel::<()>(1);
    let mut stop = shutdown.clone();
    if let Some(retention) = app.config.tombstone_retention {
        tokio::spawn(compact_periodically(
            Arc::clone(&app),
            retention,
            shutdown.clone(),
        ));
    }
    loop {
        tokio::select! {
            biased;
            () = stopped(&mut stop) => break,
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        // Typically EMFILE; back off instead of spinning or exiting.
                        warn!(%err, "accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let Ok(permit) = Arc::clone(&app.connections).try_acquire_owned() else {
                    warn!(%peer, limit = app.config.max_connections, "connection limit reached; closing");
                    drop(stream);
                    continue;
                };
                let ctx = ConnContext {
                    shutdown: shutdown.clone(),
                    _drain: drain_tx.clone(),
                    _permit: Arc::new(permit),
                    peer,
                };
                tokio::spawn(http::serve_connection(stream, Arc::clone(&app), ctx));
            }
        }
    }
    drop(listener);
    drop(drain_tx);
    info!("shutdown requested; draining connections");
    if tokio::time::timeout(app.config.shutdown_grace, drain_rx.recv())
        .await
        .is_err()
    {
        warn!("shutdown grace elapsed with connections still open");
    }
    Ok(())
}

/// Purges old tombstones at startup and then every [`ServerConfig::compaction_interval`] until
/// shutdown. Failures are logged and retried on the next tick.
async fn compact_periodically(
    app: Arc<App>,
    retention: Duration,
    mut shutdown: watch::Receiver<bool>,
) {
    let mut ticks = tokio::time::interval(app.config.compaction_interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            () = stopped(&mut shutdown) => return,
            _ = ticks.tick() => {}
        }
        match app.authority.compact(retention).await {
            Ok(done) if done.purged > 0 => info!(
                purged = done.purged,
                compacted_through = done.compacted_through,
                "purged tombstones"
            ),
            Ok(_) => {}
            Err(err) => {
                warn!(code = err.code, message = %err.message, "tombstone compaction failed");
            }
        }
    }
}

/// Resolves once shutdown is requested or the shutdown sender is gone. The `watch::Ref` that
/// `wait_for` yields is dropped here, so callers can hold this future across awaits in `Send`
/// tasks.
pub(crate) async fn stopped(shutdown: &mut watch::Receiver<bool>) {
    let _ = shutdown.wait_for(|stop| *stop).await;
}

pub(crate) const fn frame_kind(frame: &SyncFrame) -> &'static str {
    match frame {
        SyncFrame::Push { .. } => "push",
        SyncFrame::PushAck { .. } => "pushAck",
        SyncFrame::PullRequest { .. } => "pullRequest",
        SyncFrame::PullDelta { .. } => "pullDelta",
        SyncFrame::Presence { .. } => "presence",
        SyncFrame::Ping { .. } => "ping",
        SyncFrame::Pong { .. } => "pong",
        SyncFrame::Error { .. } => "error",
    }
}
