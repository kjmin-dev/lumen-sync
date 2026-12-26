use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http::StatusCode;

use lumen_sync_core::{
    AuthorityReader, Compaction, MutationEnvelope, Principal, PullPage, PushReceipt, Shape,
    SqliteAuthorityEngine, SyncError,
};
use tokio::sync::{AcquireError, OwnedSemaphorePermit, Semaphore, watch};

use crate::error::ApiError;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Connections that serve pulls. More would only compete for the same cores.
const MAX_READERS: usize = 8;

/// Async handle to the synchronous SQLite authority.
///
/// Every engine call runs on Tokio's blocking pool, so a slow commit or fsync never stalls the
/// async workers that drive sockets. Calls wait for their turn before they take a thread: one
/// commit wakes every session, and each would otherwise hold a thread just to queue for the
/// database.
///
/// Pushes go through the one engine that writes. Pulls use read-only connections of their own, so
/// they run beside each other and never wait for a commit. Commits that raise `server_version`
/// are published on a `watch` channel; WebSocket sessions wake on it to stream deltas.
#[derive(Clone)]
pub struct Authority {
    engine: Arc<Mutex<SqliteAuthorityEngine>>,
    /// One permit: held by whoever uses `engine`.
    writer: Arc<Semaphore>,
    /// `None` for in-memory databases, whose only connection is the engine's.
    readers: Option<Arc<Readers>>,
    version: Arc<watch::Sender<u64>>,
    page_size: usize,
    identity: Arc<str>,
}

struct Readers {
    idle: Mutex<Vec<AuthorityReader>>,
    /// One permit per connection.
    permits: Arc<Semaphore>,
}

impl Readers {
    fn open(engine: &SqliteAuthorityEngine) -> Result<Option<Arc<Self>>, SyncError> {
        let count = std::thread::available_parallelism().map_or(1, usize::from);
        let count = count.min(MAX_READERS);
        let mut idle = Vec::with_capacity(count);
        for _ in 0..count {
            let Some(reader) = engine.reader()? else {
                return Ok(None);
            };
            idle.push(reader);
        }
        Ok(Some(Arc::new(Self {
            idle: Mutex::new(idle),
            permits: Arc::new(Semaphore::new(count)),
        })))
    }

    fn idle(&self) -> MutexGuard<'_, Vec<AuthorityReader>> {
        // Held for a push or a pop, neither of which can leave the list half changed.
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn poisoned() -> ApiError {
    let message = "authority lock poisoned";
    ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "poisoned", message)
}

/// Runs `op` on the blocking pool while holding `turn`.
async fn blocking<T: Send + 'static>(
    turn: Result<OwnedSemaphorePermit, AcquireError>,
    op: impl FnOnce() -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    let failed = |err: String| {
        let message = format!("authority task failed: {err}");
        ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "internal", message)
    };
    let turn = turn.map_err(|err| failed(err.to_string()))?;
    // The permit comes back with the result. Released any earlier, the next caller would find this
    // thread still busy and start another one.
    let (result, _turn) = tokio::task::spawn_blocking(move || (op(), turn))
        .await
        .map_err(|err| failed(err.to_string()))?;
    result
}

impl Authority {
    pub fn new(engine: SqliteAuthorityEngine, page_size: usize) -> Result<Self, SyncError> {
        let current = engine.current_version()?;
        let identity = Arc::from(engine.authority_id());
        Ok(Self {
            readers: Readers::open(&engine)?,
            engine: Arc::new(Mutex::new(engine)),
            writer: Arc::new(Semaphore::new(1)),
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
        blocking(Arc::clone(&self.writer).acquire_owned().await, move || {
            // A panic while the lock was held rolled back its SQLite transaction (dropping a
            // `Transaction` rolls back) before the authority clock was updated, but the engine
            // is still treated as unusable rather than trusted after an unexpected panic.
            let mut guard = engine.lock().map_err(|_| poisoned())?;
            op(&mut guard).map_err(ApiError::from)
        })
        .await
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
        if let Some(readers) = &self.readers {
            let readers = Arc::clone(readers);
            let turn = Arc::clone(&readers.permits).acquire_owned().await;
            return blocking(turn, move || {
                let missing = || {
                    let message = "no reader for a permit";
                    ApiError::new(StatusCode::INTERNAL_SERVER_ERROR, "internal", message)
                };
                let reader = readers.idle().pop().ok_or_else(missing)?;
                let page = reader.pull_as(
                    &principal,
                    &client_id,
                    since_version,
                    shape.as_deref(),
                    page_size,
                    now_ms(),
                );
                readers.idle().push(reader);
                page.map_err(ApiError::from)
            })
            .await;
        }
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

    /// The newest committed version, without touching the database. Fails once the engine is
    /// unusable, so health checks notice.
    pub fn current_version(&self) -> Result<u64, ApiError> {
        if self.engine.is_poisoned() {
            return Err(poisoned());
        }
        Ok(*self.version.borrow())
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
