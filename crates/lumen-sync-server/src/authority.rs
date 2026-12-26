use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use http::StatusCode;
use std::time::Duration;

use lumen_sync_core::{
    Compaction, MutationEnvelope, Principal, PullPage, PushReceipt, Shape, SqliteAuthorityEngine,
    SyncError,
};
use tokio::sync::watch;

use crate::error::ApiError;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Async handle to the synchronous SQLite authority.
///
/// Every engine call runs on Tokio's blocking pool, so a slow commit or fsync never stalls the
/// async workers that drive sockets. Commits that raise `server_version` are published on a
/// `watch` channel; WebSocket sessions wake on it to stream deltas.
#[derive(Clone)]
pub struct Authority {
    engine: Arc<Mutex<SqliteAuthorityEngine>>,
    version: Arc<watch::Sender<u64>>,
    page_size: usize,
    identity: Arc<str>,
}

impl Authority {
    pub fn new(engine: SqliteAuthorityEngine, page_size: usize) -> Result<Self, SyncError> {
        let current = engine.current_version()?;
        let identity = Arc::from(engine.authority_id());
        Ok(Self {
            engine: Arc::new(Mutex::new(engine)),
            version: Arc::new(watch::Sender::new(current)),
            page_size,
            identity,
        })
    }

    /// The database's identity, reported on every `pullDelta` and by `/healthz`.
    pub fn authority_id(&self) -> &str {
        &self.identity
    }

    async fn run<T, F>(&self, op: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&mut SqliteAuthorityEngine) -> Result<T, SyncError> + Send + 'static,
    {
        let engine = Arc::clone(&self.engine);
        tokio::task::spawn_blocking(move || {
            // A panic while the lock was held rolled back its SQLite transaction (dropping a
            // `Transaction` rolls back) before the authority clock was updated, but the engine
            // is still treated as unusable rather than trusted after an unexpected panic.
            let mut guard = engine.lock().map_err(|_| {
                ApiError::new(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "poisoned",
                    "authority lock poisoned",
                )
            })?;
            op(&mut guard).map_err(ApiError::from)
        })
        .await
        .map_err(|err| {
            ApiError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                format!("authority task failed: {err}"),
            )
        })?
    }

    pub async fn push(
        &self,
        principal: Arc<Principal>,
        client_id: String,
        mutations: Vec<MutationEnvelope>,
        authority_id: Option<String>,
    ) -> Result<PushReceipt, ApiError> {
        // The clock is read after the lock is taken, so queueing behind another commit does not
        // make the drift check stricter.
        let receipt = self
            .run(move |engine| {
                engine.verify_authority(authority_id.as_deref())?;
                engine.apply_push_as(&principal, &client_id, &mutations, now_ms())
            })
            .await?;
        self.version.send_if_modified(|current| {
            let advanced = receipt.server_version > *current;
            if advanced {
                *current = receipt.server_version;
            }
            advanced
        });
        Ok(receipt)
    }

    pub async fn pull(
        &self,
        principal: Arc<Principal>,
        client_id: String,
        since_version: u64,
        shape: Option<Arc<Shape>>,
    ) -> Result<PullPage, ApiError> {
        let page_size = self.page_size;
        self.run(move |engine| {
            engine.pull_as(
                &principal,
                &client_id,
                since_version,
                shape.as_deref(),
                page_size,
                now_ms(),
            )
        })
        .await
    }

    pub async fn current_version(&self) -> Result<u64, ApiError> {
        self.run(|engine| engine.current_version()).await
    }

    /// Purges tombstones committed more than `retention` ago. Versions do not move, so no
    /// session is woken; replicas learn the new horizon from their next page.
    pub async fn compact(&self, retention: Duration) -> Result<Compaction, ApiError> {
        let retention_ms = u64::try_from(retention.as_millis()).unwrap_or(u64::MAX);
        self.run(move |engine| engine.compact_tombstones(now_ms().saturating_sub(retention_ms)))
            .await
    }

    pub async fn checkpoint(&self) -> Result<(), ApiError> {
        self.run(|engine| engine.checkpoint()).await
    }

    /// Receives the newest committed `server_version` whenever a push raises it.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.version.subscribe()
    }
}
