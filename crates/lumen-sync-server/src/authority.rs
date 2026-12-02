use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use http::StatusCode;
use lumen_sync_core::{MutationEnvelope, PullPage, PushReceipt, SqliteAuthorityEngine, SyncError};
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
}

impl Authority {
    pub fn new(engine: SqliteAuthorityEngine, page_size: usize) -> Result<Self, SyncError> {
        let current = engine.current_version()?;
        Ok(Self {
            engine: Arc::new(Mutex::new(engine)),
            version: Arc::new(watch::Sender::new(current)),
            page_size,
        })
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
        client_id: String,
        mutations: Vec<MutationEnvelope>,
    ) -> Result<PushReceipt, ApiError> {
        // The clock is read after the lock is taken, so queueing behind another commit does not
        // make the drift check stricter.
        let receipt = self
            .run(move |engine| engine.apply_push(&client_id, &mutations, now_ms()))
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

    pub async fn pull(&self, client_id: String, since_version: u64) -> Result<PullPage, ApiError> {
        let page_size = self.page_size;
        self.run(move |engine| engine.pull(&client_id, since_version, page_size))
            .await
    }

    pub async fn current_version(&self) -> Result<u64, ApiError> {
        self.run(|engine| engine.current_version()).await
    }

    pub async fn checkpoint(&self) -> Result<(), ApiError> {
        self.run(|engine| engine.checkpoint()).await
    }

    /// Receives the newest committed `server_version` whenever a push raises it.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.version.subscribe()
    }
}
