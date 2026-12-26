mod policy;
mod shape;

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use thiserror::Error;

pub use crate::policy::{Audience, Decision, Policy, Principal, Rejection, Write};
use crate::policy::{Candidate, Departures, View, Visibility, run_hook};
pub use crate::shape::{Condition, MAX_SHAPE_BYTES, Op, Shape, TableShape};

pub const FRAME_MAGIC: [u8; 2] = *b"LS";
pub const FRAME_VERSION: u8 = 1;
pub const FRAME_HEADER_LEN: usize = 8;

/// `PRAGMA user_version` written by [`SqliteAuthorityEngine`]. Schema 1 and 2 databases are
/// migrated in place; any other version is refused instead of being reinterpreted.
pub const SCHEMA_VERSION: i64 = 3;

/// Rejections remembered per client, so a retry whose first answer was lost reports them again.
const MAX_STORED_REJECTIONS: usize = 256;

/// Stored bytes after which a pull page ends, whatever its record limit. A page is one message: it
/// must fit in memory once per session, and reach a slow replica before its write times out. The
/// first row always fits, so every page makes progress.
pub const DEFAULT_PAGE_BYTES: usize = 1024 * 1024;

/// Rough size of a record on the wire besides its names and data.
const ROW_OVERHEAD_BYTES: usize = 128;

/// Pages of rows one pull may scan while none of them is visible to the replica.
const MAX_HIDDEN_SCANS: usize = 16;

#[derive(Debug, Error)]
pub enum SyncError {
    #[error("clock drift exceeded maximum ({drift_ms} ms > {max_drift_ms} ms)")]
    ClockDriftExceeded { drift_ms: u64, max_drift_ms: u64 },
    #[error("invalid binary frame: {0}")]
    InvalidFrame(&'static str),
    #[error("invalid push: {0}")]
    InvalidPush(String),
    #[error(
        "mutation gap for client `{client_id}`: expected mutation_id {expected}, received {received}"
    )]
    MutationGap {
        client_id: String,
        expected: u64,
        received: u64,
    },
    #[error("corrupt authority row: {0}")]
    CorruptRow(String),
    #[error("unsupported authority schema version {found} (expected {expected})")]
    UnsupportedSchema { found: i64, expected: i64 },
    #[error("push exceeds authority limits: {0}")]
    LimitExceeded(String),
    #[error(
        "pull since version {since_version} is ahead of the authority (server_version {server_version}); the replica belongs to a different or reset authority"
    )]
    VersionAhead {
        since_version: u64,
        server_version: u64,
    },
    #[error(
        "push addressed to authority `{expected}`, but this is authority `{actual}`; the replica must resynchronize"
    )]
    AuthorityMismatch { expected: String, actual: String },
    #[error("client `{client_id}` belongs to another identity")]
    ClientForbidden { client_id: String },
    #[error("invalid shape: {0}")]
    InvalidShape(String),
    #[error("policy failed: {0}")]
    Policy(String),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

impl SyncError {
    /// Stable machine-readable error code, shared with the TypeScript transport.
    pub const fn code(&self) -> &'static str {
        match self {
            Self::ClockDriftExceeded { .. } => "clock_drift_exceeded",
            Self::InvalidFrame(_) => "invalid_frame",
            Self::InvalidPush(_) => "invalid_push",
            Self::MutationGap { .. } => "mutation_gap",
            Self::CorruptRow(_) => "corrupt_row",
            Self::UnsupportedSchema { .. } => "unsupported_schema",
            Self::LimitExceeded(_) => "limit_exceeded",
            Self::VersionAhead { .. } => "version_ahead",
            Self::AuthorityMismatch { .. } => "authority_mismatch",
            Self::ClientForbidden { .. } => "client_forbidden",
            Self::InvalidShape(_) => "invalid_shape",
            Self::Policy(_) => "policy_failed",
            Self::Sqlite(_) => "storage",
            Self::Json(_) => "invalid_json",
        }
    }
}

/// Hybrid Logical Clock combining 48-bit physical UTC milliseconds, 16-bit logical counter, and node ID.
///
/// Ordering is total: `(wall_ms, logical, node_id)`. The node ID is the final tie-break, so every
/// replica must use a distinct `node_id` for concurrent writes to resolve deterministically.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Hlc {
    pub wall_ms: u64,
    pub logical: u16,
    pub node_id: u32,
}

impl Ord for Hlc {
    fn cmp(&self, other: &Self) -> Ordering {
        self.wall_ms
            .cmp(&other.wall_ms)
            .then_with(|| self.logical.cmp(&other.logical))
            .then_with(|| self.node_id.cmp(&other.node_id))
    }
}

impl PartialOrd for Hlc {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Hlc {
    pub const fn new(wall_ms: u64, logical: u16, node_id: u32) -> Self {
        Self {
            wall_ms,
            logical,
            node_id,
        }
    }

    /// Packs wall time and logical counter into one integer. The node ID is not included, so the
    /// packed value is not a total order; compare [`Hlc`] values directly for conflict resolution.
    pub const fn pack_u64(&self) -> u64 {
        (self.wall_ms << 16) | (self.logical as u64)
    }

    /// The next clock this node issues: `physical_now_ms` if it is ahead of the last one,
    /// otherwise the successor of the last one.
    pub fn tick_local(&self, physical_now_ms: u64) -> Self {
        self.after((self.wall_ms, self.logical), physical_now_ms)
    }

    /// Advances past `remote`, unless it runs ahead of `physical_now_ms + max_drift_ms`.
    pub fn observe_remote(
        &self,
        remote: &Self,
        physical_now_ms: u64,
        max_drift_ms: u64,
    ) -> Result<Self, SyncError> {
        if remote.wall_ms > physical_now_ms.saturating_add(max_drift_ms) {
            return Err(SyncError::ClockDriftExceeded {
                drift_ms: remote.wall_ms - physical_now_ms,
                max_drift_ms,
            });
        }
        let latest = (self.wall_ms, self.logical).max((remote.wall_ms, remote.logical));
        Ok(self.after(latest, physical_now_ms))
    }

    /// This node's first clock after both `latest` and `physical_now_ms`. A full logical counter
    /// carries into the next millisecond. Failing instead would let one accepted clock with a
    /// full counter, up to the drift bound ahead, stop every node that observed it until physical
    /// time caught up.
    fn after(&self, latest: (u64, u16), physical_now_ms: u64) -> Self {
        let (wall_ms, logical) = latest;
        let (wall_ms, logical) = if physical_now_ms > wall_ms {
            (physical_now_ms, 0)
        } else {
            logical
                .checked_add(1)
                .map_or((wall_ms.saturating_add(1), 0), |next| (wall_ms, next))
        };
        Self::new(wall_ms, logical, self.node_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MutationEnvelope {
    pub client_id: String,
    /// Strictly contiguous per client, starting at 1.
    pub mutation_id: u64,
    pub table: String,
    pub row_id: String,
    pub hlc: Hlc,
    /// `None` deletes the row (tombstone); `Some(object)` upserts the listed fields. Field values
    /// must be JSON scalars (string, number, boolean, or null).
    pub patch: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaRecord {
    pub server_version: u64,
    pub table: String,
    pub row_id: String,
    /// Newest clock that changed the row (latest accepted upsert or delete).
    pub hlc: Hlc,
    pub deleted: bool,
    /// Full visible row (`{}` when deleted).
    pub data: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushReceipt {
    pub server_version: u64,
    pub last_mutation_id: u64,
    pub applied_count: u32,
    pub deduplicated_count: u32,
    /// Mutations of this push the policy refused, now or on an earlier attempt.
    pub rejections: Vec<Rejection>,
}

/// The authority's physical clock when it answered, and how far ahead of it a mutation may be. A
/// replica whose own clock runs further ahead corrects itself from this: the authority would refuse
/// everything it writes (`docs/design.md` §6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AuthorityClock {
    pub now_ms: u64,
    pub max_drift_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PresenceState {
    pub room: String,
    pub client_id: String,
    pub cursor_x: i32,
    pub cursor_y: i32,
    pub selection_id: Option<String>,
    /// The client left the room, by itself or because its last session there ended.
    pub left: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum SyncFrame {
    Push {
        client_id: String,
        mutations: Vec<MutationEnvelope>,
        /// The authority the replica's base state and mutation ids belong to, as reported by its
        /// last `PullDelta`; `None` before the replica has pulled. A push addressed to another
        /// authority is rejected with [`SyncError::AuthorityMismatch`] before touching storage.
        authority_id: Option<String>,
    },
    PushAck {
        receipt: PushReceipt,
    },
    PullRequest {
        since_version: u64,
        client_id: String,
        /// The rows to sync; `None` for every row the caller may read.
        shape: Option<Shape>,
    },
    /// One page of authoritative rows. `server_version` is the version the replica has caught up
    /// to after applying `records`; when `has_more` is set the replica must request the next page
    /// from it, on streaming transports too, and must not retire pending mutations against `last_mutation_id` (see `docs/design.md` §6).
    PullDelta {
        server_version: u64,
        last_mutation_id: u64,
        records: Vec<DeltaRecord>,
        has_more: bool,
        /// Identity of the authority database; a replica that sees it change must resynchronize.
        authority_id: String,
        /// Every tombstone at or below this version may have been purged (`docs/design.md` §5).
        compacted_through: u64,
        /// Identifies the set of rows the page was filtered to (empty: unfiltered). A replica
        /// that sees it change must rebuild its base (`docs/design.md` §8).
        view_id: String,
        clock: AuthorityClock,
    },
    Presence {
        state: PresenceState,
    },
    Ping {
        sent_at_ms: u64,
    },
    Pong {
        sent_at_ms: u64,
    },
    /// Rejection sent on streaming transports, where there is no HTTP status to carry it.
    /// `code` matches [`SyncError::code`] and the HTTP binding's error codes.
    Error {
        code: String,
        message: String,
    },
}

impl SyncFrame {
    pub const fn tag(&self) -> u8 {
        match self {
            Self::Push { .. } => 1,
            Self::PushAck { .. } => 2,
            Self::PullRequest { .. } => 3,
            Self::PullDelta { .. } => 4,
            Self::Presence { .. } => 5,
            Self::Ping { .. } => 6,
            Self::Pong { .. } => 7,
            Self::Error { .. } => 8,
        }
    }

    /// Encodes frame with `LS` magic, protocol version, frame tag, big-endian u32 length, and a
    /// UTF-8 JSON payload.
    pub fn encode(&self) -> Result<Vec<u8>, SyncError> {
        let body = serde_json::to_vec(self)?;
        let len =
            u32::try_from(body.len()).map_err(|_| SyncError::InvalidFrame("payload > 4GiB"))?;
        let mut buf = Vec::with_capacity(FRAME_HEADER_LEN + body.len());
        buf.extend_from_slice(&FRAME_MAGIC);
        buf.push(FRAME_VERSION);
        buf.push(self.tag());
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&body);
        Ok(buf)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, SyncError> {
        if bytes.len() < FRAME_HEADER_LEN {
            return Err(SyncError::InvalidFrame("frame shorter than 8-byte header"));
        }
        if bytes[0..2] != FRAME_MAGIC {
            return Err(SyncError::InvalidFrame("magic mismatch"));
        }
        if bytes[2] != FRAME_VERSION {
            return Err(SyncError::InvalidFrame("unsupported frame version"));
        }
        let expected_len = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
        if bytes.len() != FRAME_HEADER_LEN + expected_len {
            return Err(SyncError::InvalidFrame("payload length mismatch"));
        }
        let decoded: Self = serde_json::from_slice(&bytes[FRAME_HEADER_LEN..])?;
        if decoded.tag() != bytes[3] {
            return Err(SyncError::InvalidFrame("frame tag mismatch"));
        }
        Ok(decoded)
    }
}

/// Per-row conflict-resolution clocks persisted next to the visible row data.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RowClocks {
    /// Clock of the write that currently owns each visible field.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    fields: BTreeMap<String, Hlc>,
    /// Newest accepted upsert.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    upserted: Option<Hlc>,
    /// Newest accepted delete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tombstone: Option<Hlc>,
}

/// Field-level Last-Write-Wins register set with delete tombstones.
///
/// Every operation is resolved by comparing full [`Hlc`] values, so the final state depends only
/// on the set of accepted operations, never on their arrival order:
///
/// - an upsert older than (or equal to) the tombstone is ignored entirely;
/// - each upserted field wins only if its clock is newer than the field's current clock;
/// - a delete newer than the tombstone drops every field written before it, while fields written
///   after it survive and keep the row visible.
#[derive(Debug, Clone, Default, PartialEq)]
struct RowState {
    data: Map<String, Value>,
    clocks: RowClocks,
}

impl RowState {
    /// State of a row the authority holds no record of. Once tombstones were purged, an absent
    /// row may be one of them, so it behaves as deleted at the purge floor: writes older than
    /// every purged tombstone cannot resurrect it.
    fn absent(purge_floor: Option<&Hlc>) -> Self {
        Self {
            data: Map::new(),
            clocks: RowClocks {
                tombstone: purge_floor.cloned(),
                ..RowClocks::default()
            },
        }
    }

    /// The fields a reader sees, or `None` when the row is deleted or was never written.
    fn visible(&self) -> Option<&Map<String, Value>> {
        (self.clocks.upserted.is_some() && !self.is_deleted()).then_some(&self.data)
    }

    fn is_deleted(&self) -> bool {
        match (&self.clocks.tombstone, &self.clocks.upserted) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(tombstone), Some(upserted)) => upserted < tombstone,
        }
    }

    fn row_hlc(&self) -> Option<&Hlc> {
        match (&self.clocks.upserted, &self.clocks.tombstone) {
            (Some(u), Some(t)) => Some(u.max(t)),
            (Some(h), None) | (None, Some(h)) => Some(h),
            (None, None) => None,
        }
    }

    fn apply_upsert(&mut self, patch: &Map<String, Value>, hlc: &Hlc) -> bool {
        if self.clocks.tombstone.as_ref().is_some_and(|t| hlc <= t) {
            return false;
        }
        let mut changed = false;
        if self.clocks.upserted.as_ref().is_none_or(|u| hlc > u) {
            self.clocks.upserted = Some(hlc.clone());
            changed = true;
        }
        for (field, value) in patch {
            if self.clocks.fields.get(field).is_none_or(|c| hlc > c) {
                self.data.insert(field.clone(), value.clone());
                self.clocks.fields.insert(field.clone(), hlc.clone());
                changed = true;
            }
        }
        changed
    }

    fn apply_delete(&mut self, hlc: &Hlc) -> bool {
        if self.clocks.tombstone.as_ref().is_some_and(|t| hlc <= t) {
            return false;
        }
        self.clocks.tombstone = Some(hlc.clone());
        let data = &mut self.data;
        self.clocks.fields.retain(|field, clock| {
            let keep = &*clock > hlc;
            if !keep {
                data.remove(field);
            }
            keep
        });
        true
    }
}

/// Upper bounds on what one push may carry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PushLimits {
    /// Mutations per push frame. A larger push is refused whole with
    /// [`SyncError::LimitExceeded`]; clients split longer queues into several pushes.
    pub max_mutations: usize,
    /// Fields in one upsert patch.
    pub max_fields_per_patch: usize,
    /// UTF-8 bytes in `client_id`, `table`, `row_id`, and each field name.
    pub max_identifier_bytes: usize,
    /// UTF-8 bytes in one string field value.
    pub max_value_bytes: usize,
}

impl Default for PushLimits {
    fn default() -> Self {
        Self {
            max_mutations: 1_000,
            max_fields_per_patch: 256,
            max_identifier_bytes: 256,
            max_value_bytes: 64 * 1024,
        }
    }
}

impl MutationEnvelope {
    /// Why no authority with these limits can store this mutation, or `None` when one can. The
    /// authority consumes such a mutation like one its policy rejects: failing the push would
    /// hold up everything queued behind it for good.
    pub fn violation(&self, limits: &PushLimits) -> Option<String> {
        let max_name = limits.max_identifier_bytes;
        if self.table.is_empty() || self.row_id.is_empty() {
            return Some("table and row_id must not be empty".to_owned());
        }
        if self.table.len() > max_name || self.row_id.len() > max_name {
            return Some(format!("table and row_id must be at most {max_name} bytes"));
        }
        let fields = match &self.patch {
            None => return None,
            Some(Value::Object(fields)) => fields,
            Some(_) => return Some("patch must be a JSON object or null".to_owned()),
        };
        if fields.len() > limits.max_fields_per_patch {
            return Some(format!(
                "{} fields in one patch (max {})",
                fields.len(),
                limits.max_fields_per_patch
            ));
        }
        fields.iter().find_map(|(name, value)| {
            if name.len() > max_name {
                return Some(format!("field names must be at most {max_name} bytes"));
            }
            if !shape::is_scalar(value) {
                return Some("patch values must be string, number, boolean, or null".to_owned());
            }
            let too_long = value
                .as_str()
                .is_some_and(|text| text.len() > limits.max_value_bytes);
            too_long.then(|| {
                format!(
                    "field `{name}` is longer than {} bytes",
                    limits.max_value_bytes
                )
            })
        })
    }
}

/// Checks what makes a push a well-formed batch, before any storage work. What a single mutation
/// holds is checked by [`MutationEnvelope::violation`].
fn validate_push(
    client_id: &str,
    mutations: &[MutationEnvelope],
    limits: &PushLimits,
) -> Result<(), SyncError> {
    if client_id.is_empty() {
        return Err(SyncError::InvalidPush(
            "client_id must not be empty".to_owned(),
        ));
    }
    if client_id.len() > limits.max_identifier_bytes {
        return Err(SyncError::LimitExceeded(format!(
            "client_id is longer than {} bytes",
            limits.max_identifier_bytes
        )));
    }
    if mutations.len() > limits.max_mutations {
        return Err(SyncError::LimitExceeded(format!(
            "{} mutations in one push (max {})",
            mutations.len(),
            limits.max_mutations
        )));
    }
    for m in mutations {
        let fail = |reason: &str| {
            Err(SyncError::InvalidPush(format!(
                "mutation {}: {reason}",
                m.mutation_id
            )))
        };
        if m.client_id != client_id {
            return fail("client_id does not match the push frame");
        }
        if m.mutation_id == 0 {
            return fail("mutation_id must start at 1");
        }
    }
    Ok(())
}

/// One consistent page of a pull, read in a single SQLite read transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PullPage {
    /// Version the replica has caught up to after applying `records`: the last record's version
    /// when `has_more`, otherwise the authority's current version.
    pub server_version: u64,
    /// The client's idempotency watermark. Only meaningful when `has_more` is false: on a partial
    /// page the rows produced by acknowledged mutations may still be on later pages.
    pub last_mutation_id: u64,
    pub records: Vec<DeltaRecord>,
    pub has_more: bool,
    pub authority_id: String,
    /// Tombstones at or below this version may have been purged.
    pub compacted_through: u64,
    /// Identifies the set of rows the page was filtered to; empty when unfiltered.
    pub view_id: String,
    pub clock: AuthorityClock,
}

impl From<PullPage> for SyncFrame {
    fn from(page: PullPage) -> Self {
        Self::PullDelta {
            server_version: page.server_version,
            last_mutation_id: page.last_mutation_id,
            records: page.records,
            has_more: page.has_more,
            authority_id: page.authority_id,
            compacted_through: page.compacted_through,
            view_id: page.view_id,
            clock: page.clock,
        }
    }
}

/// Outcome of [`SqliteAuthorityEngine::compact_tombstones`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Compaction {
    /// Tombstones deleted by this call.
    pub purged: u64,
    /// Highest version whose tombstones may be gone; replicas behind it resynchronize.
    pub compacted_through: u64,
    /// Newest clock of any purged tombstone; absent rows count as deleted at this clock.
    pub purge_floor: Option<Hlc>,
}

/// What a committed push survives.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Durability {
    /// Every commit reaches the disk before it is acknowledged (`synchronous = FULL`).
    #[default]
    Full,
    /// Commits reach the disk at the next checkpoint (`synchronous = NORMAL`). They survive a
    /// crash of the process, but a power failure can lose the newest ones after they were
    /// acknowledged. Replicas that saw them do not notice once newer commits reuse their
    /// versions, and stay different for good. Only for data that can be thrown away.
    Normal,
}

pub struct SqliteAuthorityEngine {
    conn: Connection,
    clock: Hlc,
    max_drift_ms: u64,
    limits: PushLimits,
    page_bytes: usize,
    authority_id: String,
    policy: Option<Arc<dyn Policy>>,
}

impl SqliteAuthorityEngine {
    pub fn open(
        path: impl AsRef<Path>,
        node_id: u32,
        max_drift_ms: u64,
    ) -> Result<Self, SyncError> {
        Self::with_connection(Connection::open(path)?, node_id, max_drift_ms)
    }

    pub fn open_in_memory(node_id: u32, max_drift_ms: u64) -> Result<Self, SyncError> {
        Self::with_connection(Connection::open_in_memory()?, node_id, max_drift_ms)
    }

    fn with_connection(
        mut conn: Connection,
        node_id: u32,
        max_drift_ms: u64,
    ) -> Result<Self, SyncError> {
        init_schema(&mut conn)?;
        let authority_id =
            conn.query_row("SELECT authority_id FROM sync_meta WHERE id = 1", [], |r| {
                r.get(0)
            })?;
        Ok(Self {
            conn,
            clock: Hlc::new(0, 0, node_id),
            max_drift_ms,
            limits: PushLimits::default(),
            page_bytes: DEFAULT_PAGE_BYTES,
            authority_id,
            policy: None,
        })
    }

    /// Random identity generated when the database was created. It survives restarts and
    /// migrations; a new database, even at the same path, gets a new one, which tells replicas
    /// that their base state and mutation ids no longer apply.
    pub fn authority_id(&self) -> &str {
        &self.authority_id
    }

    /// Gives this database a new random identity and returns it. Run it once after restoring a
    /// backup: replicas that synced with the newer history then rebuild their base and resend
    /// their queues instead of continuing from versions and mutation ids this copy never saw.
    pub fn rotate_authority_id(&mut self) -> Result<&str, SyncError> {
        let id: String = self.conn.query_row(
            "UPDATE sync_meta SET authority_id = lower(hex(randomblob(16))) WHERE id = 1
             RETURNING authority_id",
            [],
            |r| r.get(0),
        )?;
        self.authority_id = id;
        Ok(&self.authority_id)
    }

    /// Rejects a push addressed to another authority (see [`SyncFrame::Push`]). `None` (a replica
    /// that never pulled) is accepted.
    pub fn verify_authority(&self, expected: Option<&str>) -> Result<(), SyncError> {
        match expected {
            Some(expected) if expected != self.authority_id => Err(SyncError::AuthorityMismatch {
                expected: expected.to_owned(),
                actual: self.authority_id.clone(),
            }),
            _ => Ok(()),
        }
    }

    /// Highest version whose tombstones may have been purged.
    pub fn compacted_through(&self) -> Result<u64, SyncError> {
        let v: i64 = self.conn.query_row(
            "SELECT compacted_through FROM sync_meta WHERE id = 1",
            [],
            |r| r.get(0),
        )?;
        Ok(v as u64)
    }

    /// Deletes tombstones committed before `committed_before_ms` and raises the compaction
    /// horizon and purge floor to cover them, in one transaction.
    ///
    /// Two rules keep this safe (see `docs/design.md` §5): replicas whose version is behind the
    /// horizon may have missed a purged delete, so they rebuild their base from version 0; and an
    /// absent row counts as deleted at the purge floor, so a write older than every purged
    /// tombstone cannot resurrect a row it deleted. Live rows and `server_version` never change.
    pub fn compact_tombstones(
        &mut self,
        committed_before_ms: u64,
    ) -> Result<Compaction, SyncError> {
        let tx = self.conn.transaction()?;
        let cutoff = i64::try_from(committed_before_ms).unwrap_or(i64::MAX);
        let (mut horizon, mut floor) = read_compaction(&tx)?;
        let mut purged = 0_u64;
        {
            let mut stmt = tx.prepare(
                "SELECT table_name, row_id, server_version, clocks_json FROM sync_rows
                 WHERE deleted = 1 AND committed_ms < ?1",
            )?;
            let rows = stmt.query_map(params![cutoff], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)? as u64,
                    r.get::<_, String>(3)?,
                ))
            })?;
            for row in rows {
                let (table, row_id, version, clocks_json) = row?;
                let state = RowState {
                    data: Map::new(),
                    clocks: parse_stored(&table, &row_id, &clocks_json)?,
                };
                if let Some(hlc) = state.row_hlc()
                    && floor.as_ref().is_none_or(|f| hlc > f)
                {
                    floor = Some(hlc.clone());
                }
                horizon = horizon.max(version);
                purged += 1;
            }
        }
        if purged > 0 {
            tx.execute(
                "DELETE FROM sync_rows WHERE deleted = 1 AND committed_ms < ?1",
                params![cutoff],
            )?;
            tx.execute(
                "UPDATE sync_meta SET compacted_through = ?1, purge_floor_json = ?2 WHERE id = 1",
                params![
                    horizon as i64,
                    floor.as_ref().map(serde_json::to_string).transpose()?
                ],
            )?;
        }
        tx.commit()?;
        Ok(Compaction {
            purged,
            compacted_through: horizon,
            purge_floor: floor,
        })
    }

    /// Replaces [`Durability::Full`].
    pub fn with_durability(self, durability: Durability) -> Result<Self, SyncError> {
        let mode = match durability {
            Durability::Full => "FULL",
            Durability::Normal => "NORMAL",
        };
        self.conn.pragma_update(None, "synchronous", mode)?;
        Ok(self)
    }

    /// Replaces the default [`PushLimits`].
    pub fn with_limits(mut self, limits: PushLimits) -> Self {
        self.limits = limits;
        self
    }

    /// Replaces [`DEFAULT_PAGE_BYTES`].
    pub const fn with_page_bytes(mut self, page_bytes: usize) -> Self {
        self.page_bytes = page_bytes;
        self
    }

    /// Installs mutator hooks and read authorization. Without one, every caller may write and
    /// read everything.
    pub fn with_policy(mut self, policy: Arc<dyn Policy>) -> Self {
        self.policy = Some(policy);
        self
    }

    pub const fn limits(&self) -> &PushLimits {
        &self.limits
    }

    /// Folds the WAL back into the main database file. Called on graceful shutdown so the next
    /// start does not replay a long WAL; a no-op for in-memory databases.
    pub fn checkpoint(&self) -> Result<(), SyncError> {
        self.conn
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |_| Ok(()))?;
        Ok(())
    }

    pub fn current_version(&self) -> Result<u64, SyncError> {
        let v: i64 = self.conn.query_row(
            "SELECT server_version FROM sync_meta WHERE id = 1",
            [],
            |r| r.get(0),
        )?;
        Ok(v as u64)
    }

    pub fn client_watermark(&self, client_id: &str) -> Result<u64, SyncError> {
        let v: Option<i64> = self
            .conn
            .query_row(
                "SELECT last_mutation_id FROM client_watermarks WHERE client_id = ?1",
                params![client_id],
                |r| r.get(0),
            )
            .optional()?;
        Ok(v.unwrap_or(0) as u64)
    }

    /// [`apply_push_as`](Self::apply_push_as) for an anonymous caller.
    pub fn apply_push(
        &mut self,
        client_id: &str,
        mutations: &[MutationEnvelope],
        physical_now_ms: u64,
    ) -> Result<PushReceipt, SyncError> {
        self.apply_push_as(
            &Principal::anonymous(),
            client_id,
            mutations,
            physical_now_ms,
        )
    }

    /// Applies a batch of client mutations atomically, enforcing contiguous per-client idempotency
    /// watermarks and field-level HLC Last-Write-Wins merging.
    ///
    /// Mutations at or below the client's watermark are skipped as retries. The next new mutation
    /// must carry exactly `watermark + 1`; a gap rejects the whole batch with
    /// [`SyncError::MutationGap`]. Any error rolls back every row, watermark, version, and clock
    /// change made by the batch.
    ///
    /// A mutation the [`Policy`] rejects, or that holds what the authority cannot store
    /// ([`MutationEnvelope::violation`]), is consumed: it changes no row but advances the
    /// watermark, so the replica retires it and the mutations queued behind it go through. The
    /// first identified principal to push for a client id owns it from then on.
    pub fn apply_push_as(
        &mut self,
        principal: &Principal,
        client_id: &str,
        mutations: &[MutationEnvelope],
        physical_now_ms: u64,
    ) -> Result<PushReceipt, SyncError> {
        validate_push(client_id, mutations, &self.limits)?;

        let policy = self.policy.clone();
        let tx = self.conn.transaction()?;
        let mut client = read_client(&tx, client_id)?;
        client.check_owner(principal, client_id)?;
        let claimed = client.subject.is_none() && principal.subject.is_some();
        client.subject.clone_from(&principal.subject);
        let initial_watermark = client.watermark;
        let initial_version = read_version(&tx)?;
        let (_, purge_floor) = read_compaction(&tx)?;
        let mut server_version = initial_version;
        let mut clock = self.clock.clone();
        let mut applied_count = 0_u32;
        let mut deduplicated_count = 0_u32;
        let mut rejections = Vec::new();

        for m in mutations {
            if m.mutation_id <= client.watermark {
                deduplicated_count += 1;
                if m.mutation_id <= initial_watermark {
                    let earlier = client
                        .rejections
                        .iter()
                        .find(|r| r.mutation_id == m.mutation_id);
                    rejections.extend(earlier.cloned());
                }
                continue;
            }
            if m.mutation_id != client.watermark + 1 {
                return Err(SyncError::MutationGap {
                    client_id: client_id.to_owned(),
                    expected: client.watermark + 1,
                    received: m.mutation_id,
                });
            }
            clock = clock.observe_remote(&m.hlc, physical_now_ms, self.max_drift_ms)?;
            client.watermark = m.mutation_id;
            if let Some(violation) = m.violation(&self.limits) {
                let rejection = Rejection::new(m, format!("invalid mutation: {violation}"));
                client.rejections.push(rejection.clone());
                rejections.push(rejection);
                continue;
            }

            let mut row = read_row(&tx, &m.table, &m.row_id)?
                .unwrap_or_else(|| StoredRow::absent(purge_floor.as_ref()));
            // Anything but an object was refused above.
            let patch = m.patch.as_ref().and_then(Value::as_object);
            let decision = policy.as_deref().map_or(Ok(Decision::Accept), |policy| {
                let write = Write {
                    table: &m.table,
                    row_id: &m.row_id,
                    patch,
                    current: row.state.visible(),
                };
                run_hook(|| policy.authorize(principal, &write))
            })?;
            let rewritten;
            let patch = match decision {
                Decision::Accept => patch,
                Decision::Rewrite(patch) => {
                    if patch
                        .iter()
                        .flat_map(Map::values)
                        .any(|value| !shape::is_scalar(value))
                    {
                        return Err(SyncError::Policy(
                            "a rewritten patch holds a non-scalar value".to_owned(),
                        ));
                    }
                    rewritten = patch;
                    rewritten.as_ref()
                }
                Decision::Reject(reason) => {
                    let rejection = Rejection::new(m, reason);
                    client.rejections.push(rejection.clone());
                    rejections.push(rejection);
                    continue;
                }
            };

            let before = row.audience(policy.as_deref(), m)?;
            let changed = match patch {
                None => row.state.apply_delete(&m.hlc),
                Some(fields) => row.state.apply_upsert(fields, &m.hlc),
            };
            if changed {
                server_version += 1;
                let after = row.audience(policy.as_deref(), m)?;
                row.left.record(before, after.as_ref(), server_version);
                write_row(&tx, m, server_version, physical_now_ms, &row)?;
            }
            applied_count += 1;
        }

        if client.watermark != initial_watermark || claimed {
            write_client(&tx, client_id, &client)?;
        }
        if server_version != initial_version {
            tx.execute(
                "UPDATE sync_meta SET server_version = ?1 WHERE id = 1",
                params![server_version as i64],
            )?;
        }
        tx.commit()?;
        self.clock = clock;

        Ok(PushReceipt {
            server_version,
            last_mutation_id: client.watermark,
            applied_count,
            deduplicated_count,
            rejections,
        })
    }

    /// Every row changed after `since_version`, unpaged and unfiltered: the policy does not
    /// apply. Use [`Self::pull_as`] for serving replicas.
    pub fn pull_since(&self, since_version: u64) -> Result<Vec<DeltaRecord>, SyncError> {
        let scan = read_rows(&self.conn, since_version, None)?;
        Ok(scan.rows.into_iter().map(|row| row.record).collect())
    }

    /// [`pull_as`](Self::pull_as) for an anonymous caller that wants every row.
    pub fn pull(
        &self,
        client_id: &str,
        since_version: u64,
        limit: usize,
        physical_now_ms: u64,
    ) -> Result<PullPage, SyncError> {
        self.pull_as(
            &Principal::anonymous(),
            client_id,
            since_version,
            None,
            limit,
            physical_now_ms,
        )
    }

    /// Reads one page of at most `limit` rows (and about [`DEFAULT_PAGE_BYTES`]) changed after
    /// `since_version`, together with the version and the client's watermark, inside one read transaction.
    ///
    /// Only rows `principal` may read and `shape` selects are included. A row that stopped being
    /// one of them since `since_version` is included as deleted, without data.
    ///
    /// Every row holds a distinct `server_version` (each changed row takes the next version and
    /// overwrites its previous one), so cutting a page after any record never splits a version. A
    /// page can be partial and hold no records when everything it scanned was hidden.
    pub fn pull_as(
        &self,
        principal: &Principal,
        client_id: &str,
        since_version: u64,
        shape: Option<&Shape>,
        limit: usize,
        physical_now_ms: u64,
    ) -> Result<PullPage, SyncError> {
        if let Some(shape) = shape {
            shape.validate(&self.limits)?;
        }
        let view = View::new(self.policy.as_deref(), principal, shape)?;
        let view_id = view.id()?;

        let tx = self.conn.unchecked_transaction()?;
        let current = read_version(&tx)?;
        if since_version > current {
            return Err(SyncError::VersionAhead {
                since_version,
                server_version: current,
            });
        }
        let client = read_client(&tx, client_id)?;
        client.check_owner(principal, client_id)?;
        let (compacted_through, _) = read_compaction(&tx)?;
        let limit = limit.max(1);
        let mut server_version = since_version;
        let mut has_more = true;
        let mut records = Vec::new();
        for _ in 0..MAX_HIDDEN_SCANS {
            let scan = read_rows(&tx, server_version, Some((limit, self.page_bytes)))?;
            has_more = scan.has_more;
            server_version = match scan.rows.last() {
                Some(last) if has_more => last.record.server_version,
                _ => current,
            };
            for row in scan.rows {
                match view.judge(&row.candidate(), since_version)? {
                    Visibility::Row => records.push(row.record),
                    Visibility::Removed => records.push(DeltaRecord {
                        deleted: true,
                        data: Value::Object(Map::new()),
                        ..row.record
                    }),
                    Visibility::Hidden => {}
                }
            }
            if !has_more || !records.is_empty() {
                break;
            }
        }
        tx.finish()?;
        Ok(PullPage {
            server_version,
            last_mutation_id: client.watermark,
            records,
            has_more,
            authority_id: self.authority_id.clone(),
            compacted_through,
            view_id,
            clock: AuthorityClock {
                now_ms: physical_now_ms,
                max_drift_ms: self.max_drift_ms,
            },
        })
    }
}

/// What the authority keeps per client id.
#[derive(Debug, Default)]
struct Client {
    watermark: u64,
    /// The identity that owns the client id; `None` until an identified principal pushes for it.
    subject: Option<String>,
    /// Newest last, at most [`MAX_STORED_REJECTIONS`].
    rejections: Vec<Rejection>,
}

impl Client {
    /// Mutation ids are a client's private sequence: anyone able to push for another's client id
    /// could make the authority discard its next writes as retries.
    fn check_owner(&self, principal: &Principal, client_id: &str) -> Result<(), SyncError> {
        if self.subject.is_some() && self.subject != principal.subject {
            return Err(SyncError::ClientForbidden {
                client_id: client_id.to_owned(),
            });
        }
        Ok(())
    }
}

/// A row with what decides its visibility.
struct ScannedRow {
    record: DeltaRecord,
    first_version: u64,
    left: Departures,
}

impl ScannedRow {
    fn candidate(&self) -> Candidate<'_> {
        static EMPTY: std::sync::LazyLock<Map<String, Value>> = std::sync::LazyLock::new(Map::new);
        Candidate {
            table: &self.record.table,
            row_id: &self.record.row_id,
            deleted: self.record.deleted,
            fields: self.record.data.as_object().unwrap_or(&EMPTY),
            first_version: self.first_version,
            left: &self.left,
        }
    }
}

/// A row as the authority stores it.
struct StoredRow {
    state: RowState,
    /// Version that created the row; `None` before its first write.
    first_version: Option<u64>,
    left: Departures,
}

impl StoredRow {
    fn absent(purge_floor: Option<&Hlc>) -> Self {
        Self {
            state: RowState::absent(purge_floor),
            first_version: None,
            left: Departures::default(),
        }
    }

    /// Who can read the row now; `None` when nobody can, or no policy asks.
    fn audience(
        &self,
        policy: Option<&dyn Policy>,
        m: &MutationEnvelope,
    ) -> Result<Option<Audience>, SyncError> {
        policy
            .zip(self.state.visible())
            .map(|(policy, fields)| run_hook(|| policy.audience(&m.table, &m.row_id, fields)))
            .transpose()
    }
}

struct Scan {
    rows: Vec<ScannedRow>,
    /// Rows after the last one were left out.
    has_more: bool,
}

/// Rows changed after `since_version`, up to `(rows, bytes)` of them, and always at least one.
fn read_rows(
    conn: &Connection,
    since_version: u64,
    limit: Option<(usize, usize)>,
) -> Result<Scan, SyncError> {
    let mut stmt = conn.prepare_cached(
        "SELECT server_version, table_name, row_id, deleted, data_json, clocks_json,
                first_version, left_json
         FROM sync_rows
         WHERE server_version > ?1
         ORDER BY server_version ASC
         LIMIT ?2",
    )?;
    // SQLite treats a negative LIMIT as "no limit".
    let fetch = limit.map_or(-1, |(rows, _)| {
        i64::try_from(rows.saturating_add(1)).unwrap_or(i64::MAX)
    });
    let rows = stmt.query_map(params![since_version as i64, fetch], |r| {
        Ok((
            r.get::<_, i64>(0)? as u64,
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, i64>(3)? != 0,
            r.get::<_, String>(4)?,
            r.get::<_, String>(5)?,
            r.get::<_, i64>(6)? as u64,
            r.get::<_, Option<String>>(7)?,
        ))
    })?;

    let mut out = Vec::new();
    let mut bytes = 0_usize;
    for row in rows {
        let (
            server_version,
            table,
            row_id,
            deleted,
            data_json,
            clocks_json,
            first_version,
            left_json,
        ) = row?;
        bytes += table.len() + row_id.len() + data_json.len() + ROW_OVERHEAD_BYTES;
        if let Some((max_rows, max_bytes)) = limit
            && !out.is_empty()
            && (out.len() >= max_rows || bytes > max_bytes)
        {
            return Ok(Scan {
                rows: out,
                has_more: true,
            });
        }
        let clocks: RowClocks = parse_stored(&table, &row_id, &clocks_json)?;
        let state = RowState {
            data: Map::new(),
            clocks,
        };
        let hlc = state
            .row_hlc()
            .cloned()
            .ok_or_else(|| SyncError::CorruptRow(format!("{table}/{row_id} has no clock")))?;
        let data = parse_stored(&table, &row_id, &data_json)?;
        let left = parse_departures(&table, &row_id, left_json.as_deref())?;
        out.push(ScannedRow {
            record: DeltaRecord {
                server_version,
                table,
                row_id,
                hlc,
                deleted,
                data,
            },
            first_version,
            left,
        });
    }
    Ok(Scan {
        rows: out,
        has_more: false,
    })
}

/// Schema 3 layout. `committed_ms` and the partial tombstone index serve
/// [`SqliteAuthorityEngine::compact_tombstones`]; `first_version` and `left_json` decide who is
/// told that a row is gone (`docs/design.md` §8).
const CREATE_SCHEMA: &str = "
    CREATE TABLE sync_meta (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        server_version INTEGER NOT NULL,
        authority_id TEXT NOT NULL,
        compacted_through INTEGER NOT NULL DEFAULT 0,
        purge_floor_json TEXT
    );
    INSERT INTO sync_meta (id, server_version, authority_id)
        VALUES (1, 0, lower(hex(randomblob(16))));

    CREATE TABLE client_watermarks (
        client_id TEXT PRIMARY KEY,
        last_mutation_id INTEGER NOT NULL,
        subject TEXT,
        rejections_json TEXT
    );

    CREATE TABLE sync_rows (
        table_name TEXT NOT NULL,
        row_id TEXT NOT NULL,
        server_version INTEGER NOT NULL,
        deleted INTEGER NOT NULL,
        data_json TEXT NOT NULL,
        clocks_json TEXT NOT NULL,
        committed_ms INTEGER NOT NULL,
        first_version INTEGER NOT NULL,
        left_json TEXT,
        PRIMARY KEY (table_name, row_id)
    );

    CREATE INDEX idx_sync_rows_version ON sync_rows(server_version);
    CREATE INDEX idx_sync_rows_tombstones ON sync_rows(committed_ms) WHERE deleted = 1;";

/// Schema 1 → 2: adds the authority identity, compaction state, and commit times. Rows that
/// predate the migration count as committed at migration time, so tombstone retention starts
/// counting from the upgrade rather than purging them at the first compaction.
const MIGRATE_1_TO_2: &str = "
    ALTER TABLE sync_meta ADD COLUMN authority_id TEXT NOT NULL DEFAULT '';
    UPDATE sync_meta SET authority_id = lower(hex(randomblob(16)));
    ALTER TABLE sync_meta ADD COLUMN compacted_through INTEGER NOT NULL DEFAULT 0;
    ALTER TABLE sync_meta ADD COLUMN purge_floor_json TEXT;
    ALTER TABLE sync_rows ADD COLUMN committed_ms INTEGER NOT NULL DEFAULT 0;
    UPDATE sync_rows SET committed_ms = CAST(unixepoch('subsec') * 1000 AS INTEGER);
    CREATE INDEX idx_sync_rows_tombstones ON sync_rows(committed_ms) WHERE deleted = 1;";

/// Schema 2 → 3: client ownership, stored rejections, and row visibility history. Every filtered
/// view starts from an empty base after the migration, so a row can only be held by a replica that
/// received it at its current version or later.
const MIGRATE_2_TO_3: &str = "
    ALTER TABLE client_watermarks ADD COLUMN subject TEXT;
    ALTER TABLE client_watermarks ADD COLUMN rejections_json TEXT;
    ALTER TABLE sync_rows ADD COLUMN first_version INTEGER NOT NULL DEFAULT 0;
    UPDATE sync_rows SET first_version = server_version;
    ALTER TABLE sync_rows ADD COLUMN left_json TEXT;";

fn init_schema(conn: &mut Connection) -> Result<(), SyncError> {
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;")?;
    let tx = conn.transaction()?;
    let found: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    match found {
        SCHEMA_VERSION => {}
        1 | 2 => {
            if found == 1 {
                tx.execute_batch(MIGRATE_1_TO_2)?;
            }
            tx.execute_batch(MIGRATE_2_TO_3)?;
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        0 => {
            let has_tables: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name IN
                     ('sync_meta', 'client_watermarks', 'sync_rows'))",
                [],
                |r| r.get(0),
            )?;
            if has_tables {
                // Pre-versioned layout (row-level `hlc_packed`); its clocks cannot be upgraded to
                // field-level clocks without inventing history.
                return Err(SyncError::UnsupportedSchema {
                    found,
                    expected: SCHEMA_VERSION,
                });
            }
            tx.execute_batch(CREATE_SCHEMA)?;
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        _ => {
            return Err(SyncError::UnsupportedSchema {
                found,
                expected: SCHEMA_VERSION,
            });
        }
    }
    tx.commit()?;
    Ok(())
}

/// Stored JSON that fails to parse is authority corruption, not a client error.
fn parse_stored<T: serde::de::DeserializeOwned>(
    table: &str,
    row_id: &str,
    json: &str,
) -> Result<T, SyncError> {
    serde_json::from_str(json)
        .map_err(|err| SyncError::CorruptRow(format!("{table}/{row_id}: {err}")))
}

fn parse_departures(
    table: &str,
    row_id: &str,
    json: Option<&str>,
) -> Result<Departures, SyncError> {
    json.map_or_else(
        || Ok(Departures::default()),
        |json| parse_stored(table, row_id, json),
    )
}

fn read_client(tx: &Transaction<'_>, client_id: &str) -> Result<Client, SyncError> {
    let stored: Option<(i64, Option<String>, Option<String>)> = tx
        .query_row(
            "SELECT last_mutation_id, subject, rejections_json FROM client_watermarks
             WHERE client_id = ?1",
            params![client_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let Some((watermark, subject, rejections)) = stored else {
        return Ok(Client::default());
    };
    let rejections = rejections
        .map(|json| parse_stored("client_watermarks", client_id, &json))
        .transpose()?;
    Ok(Client {
        watermark: watermark as u64,
        subject,
        rejections: rejections.unwrap_or_default(),
    })
}

fn write_client(tx: &Transaction<'_>, client_id: &str, client: &Client) -> Result<(), SyncError> {
    let kept = client
        .rejections
        .len()
        .saturating_sub(MAX_STORED_REJECTIONS);
    let rejections = match &client.rejections[kept..] {
        [] => None,
        rejections => Some(serde_json::to_string(rejections)?),
    };
    tx.execute(
        "INSERT INTO client_watermarks (client_id, last_mutation_id, subject, rejections_json)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT(client_id) DO UPDATE SET
             last_mutation_id = excluded.last_mutation_id,
             subject = excluded.subject,
             rejections_json = excluded.rejections_json",
        params![
            client_id,
            client.watermark as i64,
            client.subject,
            rejections
        ],
    )?;
    Ok(())
}

fn read_version(tx: &Transaction<'_>) -> Result<u64, SyncError> {
    let v: i64 = tx.query_row(
        "SELECT server_version FROM sync_meta WHERE id = 1",
        [],
        |r| r.get(0),
    )?;
    Ok(v as u64)
}

/// `(compacted_through, purge_floor)`.
fn read_compaction(tx: &Transaction<'_>) -> Result<(u64, Option<Hlc>), SyncError> {
    let (horizon, floor_json): (i64, Option<String>) = tx.query_row(
        "SELECT compacted_through, purge_floor_json FROM sync_meta WHERE id = 1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    let floor = floor_json
        .map(|json| parse_stored("sync_meta", "purge_floor", &json))
        .transpose()?;
    Ok((horizon as u64, floor))
}

fn read_row(
    tx: &Transaction<'_>,
    table: &str,
    row_id: &str,
) -> Result<Option<StoredRow>, SyncError> {
    let stored: Option<(String, String, i64, Option<String>)> = tx
        .query_row(
            "SELECT data_json, clocks_json, first_version, left_json FROM sync_rows
             WHERE table_name = ?1 AND row_id = ?2",
            params![table, row_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let Some((data_json, clocks_json, first_version, left_json)) = stored else {
        return Ok(None);
    };
    let Value::Object(data) = parse_stored(table, row_id, &data_json)? else {
        return Err(SyncError::CorruptRow(format!(
            "{table}/{row_id} data is not an object"
        )));
    };
    Ok(Some(StoredRow {
        state: RowState {
            data,
            clocks: parse_stored(table, row_id, &clocks_json)?,
        },
        first_version: Some(first_version as u64),
        left: parse_departures(table, row_id, left_json.as_deref())?,
    }))
}

fn write_row(
    tx: &Transaction<'_>,
    m: &MutationEnvelope,
    server_version: u64,
    committed_ms: u64,
    row: &StoredRow,
) -> Result<(), SyncError> {
    let left = (!row.left.is_empty())
        .then(|| serde_json::to_string(&row.left))
        .transpose()?;
    tx.execute(
        "INSERT INTO sync_rows
             (table_name, row_id, server_version, deleted, data_json, clocks_json, committed_ms,
              first_version, left_json)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(table_name, row_id) DO UPDATE SET
             server_version = excluded.server_version,
             deleted = excluded.deleted,
             data_json = excluded.data_json,
             clocks_json = excluded.clocks_json,
             committed_ms = excluded.committed_ms,
             left_json = excluded.left_json",
        params![
            m.table,
            m.row_id,
            server_version as i64,
            i64::from(row.state.is_deleted()),
            serde_json::to_string(&row.state.data)?,
            serde_json::to_string(&row.state.clocks)?,
            i64::try_from(committed_ms).unwrap_or(i64::MAX),
            row.first_version.unwrap_or(server_version) as i64,
            left,
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const NOW: u64 = 1_000_000;

    fn engine() -> SqliteAuthorityEngine {
        SqliteAuthorityEngine::open_in_memory(1, 60_000).expect("open")
    }

    fn mutation(
        client: &str,
        id: u64,
        row: &str,
        hlc: Hlc,
        patch: Option<Value>,
    ) -> MutationEnvelope {
        MutationEnvelope {
            client_id: client.to_owned(),
            mutation_id: id,
            table: "tasks".to_owned(),
            row_id: row.to_owned(),
            hlc,
            patch,
        }
    }

    fn row_of(engine: &SqliteAuthorityEngine, row_id: &str) -> Option<DeltaRecord> {
        engine
            .pull_since(0)
            .expect("pull")
            .into_iter()
            .find(|d| d.row_id == row_id)
    }

    fn count(engine: &SqliteAuthorityEngine, sql: &str) -> i64 {
        engine.conn.query_row(sql, [], |r| r.get(0)).expect("count")
    }

    #[test]
    fn hlc_maintains_monotonicity_and_rejects_excessive_drift() {
        let c0 = Hlc::new(1_000, 0, 1);
        let c1 = c0.tick_local(1_000);
        assert_eq!(c1.logical, 1);
        assert!(c1 > c0);

        let remote = Hlc::new(1_050, 4, 2);
        let merged = c1.observe_remote(&remote, 1_010, 5_000).expect("merge");
        assert_eq!(merged.wall_ms, 1_050);
        assert_eq!(merged.logical, 5);

        let runaway = Hlc::new(20_000, 0, 2);
        assert!(matches!(
            merged.observe_remote(&runaway, 1_050, 5_000),
            Err(SyncError::ClockDriftExceeded { .. })
        ));

        assert!(
            Hlc::new(0, 0, 1)
                .observe_remote(&Hlc::new(0, 0, 2), u64::MAX, 10)
                .is_ok()
        );
    }

    #[test]
    fn full_logical_counter_carries_into_the_next_millisecond() {
        let full = Hlc::new(50, u16::MAX, 1);
        assert_eq!(full.tick_local(50), Hlc::new(51, 0, 1));
        assert_eq!(full.tick_local(7), Hlc::new(51, 0, 1));
        assert_eq!(full.tick_local(60), Hlc::new(60, 0, 1));

        let behind = Hlc::new(10, 3, 2);
        let next = behind.observe_remote(&full, 20, 100).expect("within drift");
        assert_eq!(next, Hlc::new(51, 0, 2));
        assert!(next > full && next > behind);
    }

    /// One client may hold a clock at the drift bound with a full counter. It must not stop
    /// anyone else from writing.
    #[test]
    fn a_full_counter_from_one_client_does_not_block_the_others() {
        let mut engine = engine();
        let ahead = Hlc::new(NOW + 60_000, u16::MAX, 9);
        engine
            .apply_push(
                "a",
                &[mutation("a", 1, "t-1", ahead, Some(json!({"v": 1})))],
                NOW,
            )
            .expect("within drift");
        for id in 1..=3 {
            let write = mutation("b", id, "t-2", Hlc::new(NOW, 0, 2), Some(json!({"v": id})));
            engine.apply_push("b", &[write], NOW).expect("honest push");
        }
        assert_eq!(engine.client_watermark("b").expect("watermark"), 3);
    }

    #[test]
    fn binary_frame_codec_round_trips_and_rejects_corruption() {
        let frame = SyncFrame::Presence {
            state: PresenceState {
                room: "board-1".to_owned(),
                client_id: "c-alpha".to_owned(),
                cursor_x: 320,
                cursor_y: 180,
                selection_id: Some("card-9".to_owned()),
                left: false,
            },
        };
        let bytes = frame.encode().expect("encode");
        assert_eq!(SyncFrame::decode(&bytes).expect("decode"), frame);

        let mut wrong_tag = bytes.clone();
        wrong_tag[3] = 1;
        assert!(matches!(
            SyncFrame::decode(&wrong_tag),
            Err(SyncError::InvalidFrame("frame tag mismatch"))
        ));
        assert!(matches!(
            SyncFrame::decode(&bytes[..bytes.len() - 1]),
            Err(SyncError::InvalidFrame("payload length mismatch"))
        ));
    }

    #[test]
    fn wire_payload_uses_camel_case_shared_with_typescript() {
        let frame = SyncFrame::Push {
            client_id: "c1".to_owned(),
            mutations: vec![mutation(
                "c1",
                1,
                "t-1",
                Hlc::new(5, 1, 9),
                Some(json!({"done": true})),
            )],
            authority_id: None,
        };
        let value = serde_json::to_value(&frame).expect("json");
        assert_eq!(
            value,
            json!({
                "kind": "push",
                "clientId": "c1",
                "mutations": [{
                    "clientId": "c1",
                    "mutationId": 1,
                    "table": "tasks",
                    "rowId": "t-1",
                    "hlc": {"wallMs": 5, "logical": 1, "nodeId": 9},
                    "patch": {"done": true}
                }],
                "authorityId": null
            })
        );
        let pull = serde_json::to_value(SyncFrame::PullDelta {
            server_version: 3,
            last_mutation_id: 2,
            records: vec![],
            has_more: false,
            authority_id: "a1".to_owned(),
            compacted_through: 1,
            view_id: String::new(),
            clock: AuthorityClock {
                now_ms: 7,
                max_drift_ms: 5,
            },
        })
        .expect("json");
        assert_eq!(
            pull,
            json!({
                "kind": "pullDelta", "serverVersion": 3, "lastMutationId": 2, "records": [],
                "hasMore": false, "authorityId": "a1", "compactedThrough": 1,
                "viewId": "", "clock": {"nowMs": 7, "maxDriftMs": 5}
            })
        );
    }

    #[test]
    fn identical_batch_replayed_ten_times_applies_exactly_once() {
        let mut engine = engine();
        let batch = vec![
            mutation(
                "client-a",
                1,
                "t-1",
                Hlc::new(NOW, 0, 10),
                Some(json!({"title": "Ship sync", "done": false})),
            ),
            mutation(
                "client-a",
                2,
                "t-2",
                Hlc::new(NOW, 1, 10),
                Some(json!({"title": "Review"})),
            ),
        ];

        let first = engine.apply_push("client-a", &batch, NOW).expect("push");
        assert_eq!(first.applied_count, 2);
        assert_eq!(first.deduplicated_count, 0);

        for _ in 0..10 {
            let retry = engine
                .apply_push("client-a", &batch, NOW + 5)
                .expect("retry");
            assert_eq!(retry.applied_count, 0);
            assert_eq!(retry.deduplicated_count, batch.len() as u32);
            assert_eq!(retry.server_version, first.server_version);
            assert_eq!(retry.last_mutation_id, 2);
        }
        assert_eq!(engine.current_version().expect("version"), 2);
        assert_eq!(engine.pull_since(0).expect("pull").len(), 2);
    }

    #[test]
    fn stale_upsert_never_resurrects_a_tombstone() {
        let mut engine = engine();
        engine
            .apply_push(
                "a",
                &[mutation(
                    "a",
                    1,
                    "t-1",
                    Hlc::new(NOW, 0, 1),
                    Some(json!({"title": "x"})),
                )],
                NOW,
            )
            .expect("create");
        engine
            .apply_push(
                "a",
                &[mutation("a", 2, "t-1", Hlc::new(NOW + 10, 0, 1), None)],
                NOW,
            )
            .expect("delete");
        let deleted = row_of(&engine, "t-1").expect("row");
        assert!(deleted.deleted);
        assert_eq!(deleted.data, json!({}));
        let version_after_delete = engine.current_version().expect("version");

        // Client B edited the row before the delete happened (older HLC) and only now reconnects.
        let receipt = engine
            .apply_push(
                "b",
                &[mutation(
                    "b",
                    1,
                    "t-1",
                    Hlc::new(NOW + 5, 0, 2),
                    Some(json!({"done": true})),
                )],
                NOW,
            )
            .expect("stale upsert");
        assert_eq!(receipt.applied_count, 1);
        assert_eq!(receipt.last_mutation_id, 1);
        assert_eq!(receipt.server_version, version_after_delete);
        let still_deleted = row_of(&engine, "t-1").expect("row");
        assert!(still_deleted.deleted);
        assert_eq!(still_deleted.data, json!({}));

        // A write after the delete resurrects the row with only the post-delete fields.
        engine
            .apply_push(
                "b",
                &[mutation(
                    "b",
                    2,
                    "t-1",
                    Hlc::new(NOW + 20, 0, 2),
                    Some(json!({"title": "reborn"})),
                )],
                NOW,
            )
            .expect("resurrect");
        let reborn = row_of(&engine, "t-1").expect("row");
        assert!(!reborn.deleted);
        assert_eq!(reborn.data, json!({"title": "reborn"}));
        assert_eq!(reborn.hlc, Hlc::new(NOW + 20, 0, 2));
    }

    #[test]
    fn delete_keeps_fields_written_after_it() {
        let mut engine = engine();
        engine
            .apply_push(
                "a",
                &[mutation(
                    "a",
                    1,
                    "t-1",
                    Hlc::new(NOW + 30, 0, 1),
                    Some(json!({"done": true})),
                )],
                NOW,
            )
            .expect("newer write first");
        engine
            .apply_push(
                "b",
                &[mutation("b", 1, "t-1", Hlc::new(NOW + 10, 0, 2), None)],
                NOW,
            )
            .expect("older delete");
        let row = row_of(&engine, "t-1").expect("row");
        assert!(!row.deleted);
        assert_eq!(row.data, json!({"done": true}));
    }

    #[test]
    fn last_write_wins_per_field_not_per_row() {
        let mut engine = engine();
        engine
            .apply_push(
                "a",
                &[mutation(
                    "a",
                    1,
                    "t-1",
                    Hlc::new(NOW + 20, 0, 1),
                    Some(json!({"title": "newer title"})),
                )],
                NOW,
            )
            .expect("newer title");
        engine
            .apply_push(
                "b",
                &[mutation(
                    "b",
                    1,
                    "t-1",
                    Hlc::new(NOW + 10, 0, 2),
                    Some(json!({"title": "older title", "done": true})),
                )],
                NOW,
            )
            .expect("older patch with another field");
        let row = row_of(&engine, "t-1").expect("row");
        assert_eq!(row.data, json!({"title": "newer title", "done": true}));
        assert_eq!(row.hlc, Hlc::new(NOW + 20, 0, 1));
    }

    #[test]
    fn equal_wall_and_logical_ties_break_on_node_id_in_any_arrival_order() {
        let low = |id| {
            mutation(
                "a",
                id,
                "t-1",
                Hlc::new(NOW, 0, 1),
                Some(json!({"v": "low"})),
            )
        };
        let high = |id| {
            mutation(
                "b",
                id,
                "t-1",
                Hlc::new(NOW, 0, 2),
                Some(json!({"v": "high"})),
            )
        };

        let mut forward = engine();
        forward.apply_push("a", &[low(1)], NOW).expect("a");
        forward.apply_push("b", &[high(1)], NOW).expect("b");

        let mut reverse = engine();
        reverse.apply_push("b", &[high(1)], NOW).expect("b");
        reverse.apply_push("a", &[low(1)], NOW).expect("a");

        assert_eq!(
            row_of(&forward, "t-1").expect("row").data,
            json!({"v": "high"})
        );
        assert_eq!(
            row_of(&reverse, "t-1").expect("row").data,
            json!({"v": "high"})
        );
    }

    #[test]
    fn mutation_gap_rejects_whole_batch_without_side_effects() {
        let mut engine = engine();
        let m = |id, row: &str| {
            mutation(
                "a",
                id,
                row,
                Hlc::new(NOW, id as u16, 1),
                Some(json!({"n": id})),
            )
        };
        engine.apply_push("a", &[m(1, "r1")], NOW).expect("first");

        let gap = engine.apply_push("a", &[m(2, "r2"), m(4, "r4")], NOW);
        assert!(matches!(
            gap,
            Err(SyncError::MutationGap {
                expected: 3,
                received: 4,
                ..
            })
        ));
        assert_eq!(engine.client_watermark("a").expect("mark"), 1);
        assert_eq!(engine.current_version().expect("version"), 1);
        assert!(row_of(&engine, "r2").is_none());

        let reordered = engine.apply_push("a", &[m(3, "r3"), m(2, "r2")], NOW);
        assert!(matches!(
            reordered,
            Err(SyncError::MutationGap {
                expected: 2,
                received: 3,
                ..
            })
        ));

        // Retry overlap plus contiguous continuation is accepted.
        let ok = engine
            .apply_push("a", &[m(1, "r1"), m(2, "r2"), m(3, "r3")], NOW)
            .expect("contiguous");
        assert_eq!(ok.deduplicated_count, 1);
        assert_eq!(ok.applied_count, 2);
        assert_eq!(ok.last_mutation_id, 3);
    }

    #[test]
    fn push_validation_rejects_foreign_client_ids_and_zero_mutation_ids() {
        let mut engine = engine();
        let foreign = mutation("b", 1, "t-1", Hlc::new(NOW, 0, 1), Some(json!({"x": 1})));
        assert!(matches!(
            engine.apply_push("a", &[foreign], NOW),
            Err(SyncError::InvalidPush(_))
        ));
        assert!(matches!(
            engine.apply_push("", &[], NOW),
            Err(SyncError::InvalidPush(_))
        ));
        let zero = mutation("a", 0, "t-1", Hlc::new(NOW, 0, 1), Some(json!({})));
        assert!(matches!(
            engine.apply_push("a", &[zero], NOW),
            Err(SyncError::InvalidPush(_))
        ));
        assert_eq!(count(&engine, "SELECT COUNT(*) FROM sync_rows"), 0);
    }

    #[test]
    fn corrupt_stored_rows_surface_as_corrupt_row() {
        let mut engine = engine();
        engine
            .apply_push(
                "a",
                &[mutation(
                    "a",
                    1,
                    "t-1",
                    Hlc::new(NOW, 0, 1),
                    Some(json!({"x": 1})),
                )],
                NOW,
            )
            .expect("push");
        engine
            .conn
            .execute("UPDATE sync_rows SET clocks_json = '{oops'", [])
            .expect("corrupt");
        assert!(matches!(
            engine.pull_since(0),
            Err(SyncError::CorruptRow(_))
        ));
        assert!(matches!(
            engine.apply_push(
                "a",
                &[mutation(
                    "a",
                    2,
                    "t-1",
                    Hlc::new(NOW, 1, 1),
                    Some(json!({"x": 2}))
                )],
                NOW,
            ),
            Err(SyncError::CorruptRow(_))
        ));
    }

    #[test]
    fn oversized_pushes_are_refused_before_touching_storage() {
        let mut engine = engine().with_limits(PushLimits {
            max_mutations: 3,
            max_identifier_bytes: 8,
            ..PushLimits::default()
        });
        let batch: Vec<_> = (1..=4)
            .map(|id| mutation("c1", id, "r1", Hlc::new(NOW, 0, 2), Some(json!({"a": 1}))))
            .collect();
        for (client, batch) in [("c1", &batch[..]), ("client-id-too-long", &[])] {
            let err = engine.apply_push(client, batch, NOW).expect_err("limit");
            assert_eq!(err.code(), "limit_exceeded", "{err}");
        }
        assert_eq!(engine.client_watermark("c1").expect("mark"), 0);
    }

    /// An acknowledged push must not disappear in a power failure.
    #[test]
    fn commits_are_synced_to_disk_unless_asked_otherwise() {
        let mode = |engine: &SqliteAuthorityEngine| -> i64 {
            engine
                .conn
                .pragma_query_value(None, "synchronous", |r| r.get(0))
                .expect("pragma")
        };
        let dir = tempfile::tempdir().expect("tempdir");
        let open =
            || SqliteAuthorityEngine::open(dir.path().join("a.db"), 1, 60_000).expect("open");
        assert_eq!(mode(&open()), 2, "FULL");
        let relaxed = open().with_durability(Durability::Normal).expect("pragma");
        assert_eq!(mode(&relaxed), 1, "NORMAL");
    }

    #[test]
    fn pages_end_early_once_they_hold_enough_bytes() {
        let mut engine = engine().with_page_bytes(1_000);
        let sizes = [300, 300, 300, 5_000, 10, 10];
        let push: Vec<_> = (1..)
            .zip(sizes)
            .map(|(id, size)| {
                let patch = json!({"v": "x".repeat(size)});
                mutation(
                    "c1",
                    id,
                    &format!("r{id}"),
                    Hlc::new(NOW, 0, 1),
                    Some(patch),
                )
            })
            .collect();
        engine.apply_push("c1", &push, NOW).expect("push");
        let (mut since, mut pages) = (0, Vec::new());
        loop {
            let page = engine.pull("c1", since, 100, NOW).expect("page");
            pages.push(page.records.len());
            since = page.server_version;
            if !page.has_more {
                break;
            }
        }
        // A row larger than a page still gets one of its own.
        assert_eq!(pages, [2, 1, 1, 2]);
        assert_eq!(since, 6);
    }

    /// Failing the push would leave the mutation at the head of the client's queue for good.
    #[test]
    fn a_mutation_the_authority_cannot_store_is_consumed_and_reported() {
        let mut engine = engine().with_limits(PushLimits {
            max_mutations: 10,
            max_fields_per_patch: 2,
            max_identifier_bytes: 8,
            max_value_bytes: 4,
        });
        let hlc = Hlc::new(NOW, 0, 2);
        let write = |id, patch| mutation("c1", id, "r1", hlc.clone(), Some(patch));
        let long_row = "r".repeat(5_000);
        let push = [
            write(1, json!({"a": 1, "b": 2, "c": 3})),
            write(2, json!({"field-name-too-long": 1})),
            write(3, json!({"a": "\u{e9}\u{e9}\u{e9}"})),
            write(4, json!({"a": {"deep": 1}})),
            write(5, json!(7)),
            mutation("c1", 6, &long_row, hlc.clone(), None),
            mutation("c1", 7, "", hlc.clone(), None),
            // Exactly at every limit; strings count bytes, not characters.
            write(8, json!({"name1234": "\u{e9}\u{e9}", "b": null})),
        ];
        let receipt = engine.apply_push("c1", &push, NOW).expect("push");
        assert_eq!((receipt.applied_count, receipt.last_mutation_id), (1, 8));
        let refused: Vec<_> = receipt.rejections.iter().map(|r| r.mutation_id).collect();
        assert_eq!(refused, [1, 2, 3, 4, 5, 6, 7]);
        assert_eq!(
            receipt.rejections[2].reason,
            "invalid mutation: field `a` is longer than 4 bytes"
        );
        assert!(receipt.rejections[5].row_id.len() <= 512, "bounded copy");
        assert_eq!(engine.pull_since(0).expect("rows").len(), 1);

        let retry = engine.apply_push("c1", &push, NOW).expect("retry");
        assert_eq!(retry.rejections, receipt.rejections);
        assert_eq!(retry.server_version, 1);
    }

    #[test]
    fn paged_pull_walks_every_row_once_and_holds_the_watermark_to_the_last_page() {
        let mut engine = engine();
        let batch: Vec<_> = (1..=7)
            .map(|id| {
                mutation(
                    "c1",
                    id,
                    &format!("r{id}"),
                    Hlc::new(NOW, id as u16, 2),
                    Some(json!({"n": id})),
                )
            })
            .collect();
        engine.apply_push("c1", &batch, NOW).expect("push");
        // Rewriting r2 moves it to the newest version, leaving version 2 unused.
        engine
            .apply_push(
                "c1",
                &[mutation(
                    "c1",
                    8,
                    "r2",
                    Hlc::new(NOW, 9, 2),
                    Some(json!({"n": 20})),
                )],
                NOW,
            )
            .expect("rewrite");
        assert_eq!(engine.current_version().expect("version"), 8);

        let mut since = 0;
        let mut seen = Vec::new();
        let mut pages = Vec::new();
        loop {
            let page = engine.pull("c1", since, 3, NOW).expect("page");
            assert!(page.records.len() <= 3);
            assert!(page.server_version > since || !page.has_more);
            seen.extend(page.records.iter().map(|r| r.row_id.clone()));
            pages.push((page.server_version, page.has_more, page.last_mutation_id));
            since = page.server_version;
            if !page.has_more {
                break;
            }
        }
        assert_eq!(seen, ["r1", "r3", "r4", "r5", "r6", "r7", "r2"]);
        assert_eq!(pages, [(4, true, 8), (7, true, 8), (8, false, 8)]);
        assert_eq!(pages.last().map(|p| p.0), Some(8));

        let caught_up = engine.pull("c1", 8, 3, NOW).expect("caught up");
        assert_eq!(
            caught_up,
            PullPage {
                server_version: 8,
                last_mutation_id: 8,
                records: vec![],
                has_more: false,
                authority_id: engine.authority_id().to_owned(),
                compacted_through: 0,
                view_id: String::new(),
                clock: AuthorityClock {
                    now_ms: NOW,
                    max_drift_ms: 60_000,
                },
            }
        );
        let exact = engine.pull("c1", 5, 3, NOW).expect("exact fit");
        assert_eq!(exact.records.len(), 3);
        assert!(!exact.has_more, "a page that ends at the head is complete");

        let ahead = engine.pull("c1", 9, 3, NOW).expect_err("ahead");
        assert_eq!(ahead.code(), "version_ahead");
    }

    #[test]
    fn checkpoint_folds_the_wal_into_the_database_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("authority.db");
        let mut engine = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("open");
        engine
            .apply_push(
                "c1",
                &[mutation(
                    "c1",
                    1,
                    "r1",
                    Hlc::new(NOW, 0, 2),
                    Some(json!({"a": 1})),
                )],
                NOW,
            )
            .expect("push");
        let wal = dir.path().join("authority.db-wal");
        assert!(std::fs::metadata(&wal).expect("wal").len() > 0);
        engine.checkpoint().expect("checkpoint");
        assert_eq!(std::fs::metadata(&wal).expect("wal").len(), 0);
        drop(engine);
        let reopened = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("reopen");
        assert_eq!(reopened.current_version().expect("version"), 1);
    }

    #[test]
    fn empty_batch_has_no_side_effects() {
        let mut engine = engine();
        let receipt = engine.apply_push("ghost", &[], NOW).expect("empty");
        assert_eq!(receipt.applied_count, 0);
        assert_eq!(receipt.server_version, 0);
        assert_eq!(count(&engine, "SELECT COUNT(*) FROM client_watermarks"), 0);
    }

    #[test]
    fn drift_mid_batch_rolls_back_rows_watermark_and_clock() {
        let mut engine = engine();
        let batch = [
            mutation(
                "a",
                1,
                "t-1",
                Hlc::new(NOW, 0, 1),
                Some(json!({"ok": true})),
            ),
            mutation(
                "a",
                2,
                "t-2",
                Hlc::new(NOW + 10 * 60_000, 0, 1),
                Some(json!({"rogue": true})),
            ),
        ];
        assert!(matches!(
            engine.apply_push("a", &batch, NOW),
            Err(SyncError::ClockDriftExceeded { .. })
        ));
        assert_eq!(engine.client_watermark("a").expect("mark"), 0);
        assert_eq!(engine.current_version().expect("version"), 0);
        assert_eq!(engine.clock, Hlc::new(0, 0, 1));
        assert_eq!(count(&engine, "SELECT COUNT(*) FROM sync_rows"), 0);
    }

    /// Deterministic xorshift PRNG so convergence fixtures need no extra dependency.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    fn interleaved_edits(
        seed: u64,
        total: usize,
    ) -> (Vec<MutationEnvelope>, Vec<MutationEnvelope>) {
        let mut rng = Rng(seed);
        let (mut a, mut b) = (Vec::new(), Vec::new());
        for i in 0..total {
            let to_a = rng.below(2) == 0;
            let (client, node, list) = if to_a {
                ("a", 1, &mut a)
            } else {
                ("b", 2, &mut b)
            };
            let row = format!("r{}", rng.below(12));
            // Coarse wall clock forces many equal-wall collisions resolved by logical/node.
            let hlc = Hlc::new(NOW + (i as u64 / 3), rng.below(3) as u16, node);
            let patch = if rng.below(6) == 0 {
                None
            } else {
                let field = ["title", "done", "rank"][rng.below(3) as usize];
                Some(json!({ field: i, "by": client }))
            };
            let id = list.len() as u64 + 1;
            list.push(mutation(client, id, &row, hlc, patch));
        }
        (a, b)
    }

    fn converged_rows(engine: &SqliteAuthorityEngine) -> Vec<(String, bool, Value, Hlc)> {
        let mut rows: Vec<_> = engine
            .pull_since(0)
            .expect("pull")
            .into_iter()
            .map(|d| (d.row_id, d.deleted, d.data, d.hlc))
            .collect();
        rows.sort_by(|x, y| x.0.cmp(&y.0));
        rows
    }

    #[test]
    fn five_hundred_interleaved_edits_converge_regardless_of_push_order() {
        for seed in [0x9E37_79B9_7F4A_7C15, 42, 7_777_777] {
            let (a, b) = interleaved_edits(seed, 500);

            let mut a_first = engine();
            a_first.apply_push("a", &a, NOW).expect("a");
            a_first.apply_push("b", &b, NOW).expect("b");

            let mut b_first = engine();
            b_first.apply_push("b", &b, NOW).expect("b");
            b_first.apply_push("a", &a, NOW).expect("a");

            // Small batches interleaved, with retried overlaps.
            let mut chunked = engine();
            let (mut ia, mut ib) = (0, 0);
            let mut rng = Rng(seed ^ 0xABCD);
            while ia < a.len() || ib < b.len() {
                let take = 1 + rng.below(25) as usize;
                if (rng.below(2) == 0 && ia < a.len()) || ib >= b.len() {
                    let end = (ia + take).min(a.len());
                    chunked
                        .apply_push("a", &a[ia.saturating_sub(2)..end], NOW)
                        .expect("a chunk");
                    ia = end;
                } else {
                    let end = (ib + take).min(b.len());
                    chunked
                        .apply_push("b", &b[ib.saturating_sub(2)..end], NOW)
                        .expect("b chunk");
                    ib = end;
                }
            }

            let expected = converged_rows(&a_first);
            assert!(expected.len() >= 10, "fixture should touch most rows");
            assert!(
                expected.iter().any(|r| r.1),
                "fixture should leave tombstones"
            );
            assert_eq!(converged_rows(&b_first), expected, "seed {seed}");
            assert_eq!(converged_rows(&chunked), expected, "seed {seed}");
        }
    }

    #[test]
    fn file_database_persists_and_refuses_legacy_or_future_schemas() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("authority.db");
        {
            let mut engine = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("open");
            engine
                .apply_push(
                    "a",
                    &[mutation(
                        "a",
                        1,
                        "t-1",
                        Hlc::new(NOW, 0, 1),
                        Some(json!({"x": 1})),
                    )],
                    NOW,
                )
                .expect("push");
        }
        let reopened = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("reopen");
        assert_eq!(reopened.client_watermark("a").expect("mark"), 1);
        assert_eq!(row_of(&reopened, "t-1").expect("row").data, json!({"x": 1}));
        drop(reopened);

        let legacy = dir.path().join("legacy.db");
        Connection::open(&legacy)
            .expect("legacy")
            .execute_batch(
                "CREATE TABLE sync_rows (table_name TEXT, row_id TEXT, server_version INTEGER,
                     hlc_packed INTEGER, deleted INTEGER, data_json TEXT)",
            )
            .expect("legacy schema");
        assert!(matches!(
            SqliteAuthorityEngine::open(&legacy, 1, 60_000),
            Err(SyncError::UnsupportedSchema { found: 0, .. })
        ));

        let future = dir.path().join("future.db");
        Connection::open(&future)
            .expect("future")
            .pragma_update(None, "user_version", 99)
            .expect("bump");
        assert!(matches!(
            SqliteAuthorityEngine::open(&future, 1, 60_000),
            Err(SyncError::UnsupportedSchema { found: 99, .. })
        ));
    }

    fn tombstone_count(engine: &SqliteAuthorityEngine) -> i64 {
        count(engine, "SELECT COUNT(*) FROM sync_rows WHERE deleted = 1")
    }

    #[test]
    fn authority_identity_survives_reopen_and_guards_pushes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("authority.db");
        let id = SqliteAuthorityEngine::open(&path, 1, 60_000)
            .expect("open")
            .authority_id()
            .to_owned();
        assert_eq!(id.len(), 32);
        let reopened = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("reopen");
        assert_eq!(reopened.authority_id(), id);
        let other =
            SqliteAuthorityEngine::open(dir.path().join("other.db"), 1, 60_000).expect("other");
        assert_ne!(
            other.authority_id(),
            id,
            "every database gets its own identity"
        );

        assert!(reopened.verify_authority(None).is_ok());
        assert!(reopened.verify_authority(Some(&id)).is_ok());
        let err = reopened
            .verify_authority(Some(other.authority_id()))
            .expect_err("foreign authority");
        assert_eq!(err.code(), "authority_mismatch");

        let page = reopened.pull("c1", 0, 10, NOW).expect("pull");
        assert_eq!(
            (page.authority_id.as_str(), page.compacted_through),
            (id.as_str(), 0)
        );

        // A restored backup takes a new identity, which also survives reopening.
        drop(reopened);
        let mut restored = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("restored");
        let rotated = restored.rotate_authority_id().expect("rotate").to_owned();
        assert_ne!(rotated, id);
        assert_eq!(rotated.len(), 32);
        assert_eq!(
            restored
                .verify_authority(Some(&id))
                .expect_err("old identity")
                .code(),
            "authority_mismatch"
        );
        drop(restored);
        let again = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("reopen rotated");
        assert_eq!(again.authority_id(), rotated);
    }

    #[test]
    fn schema_one_databases_migrate_in_place() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("v1.db");
        {
            let conn = Connection::open(&path).expect("v1");
            conn.execute_batch(
                "CREATE TABLE sync_meta (id INTEGER PRIMARY KEY CHECK (id = 1),
                     server_version INTEGER NOT NULL);
                 INSERT INTO sync_meta (id, server_version) VALUES (1, 2);
                 CREATE TABLE client_watermarks (client_id TEXT PRIMARY KEY,
                     last_mutation_id INTEGER NOT NULL);
                 INSERT INTO client_watermarks VALUES ('a', 2);
                 CREATE TABLE sync_rows (table_name TEXT NOT NULL, row_id TEXT NOT NULL,
                     server_version INTEGER NOT NULL, deleted INTEGER NOT NULL,
                     data_json TEXT NOT NULL, clocks_json TEXT NOT NULL,
                     PRIMARY KEY (table_name, row_id));
                 CREATE INDEX idx_sync_rows_version ON sync_rows(server_version);
                 INSERT INTO sync_rows VALUES ('tasks', 'live', 1, 0, '{\"x\":1}',
                     '{\"fields\":{\"x\":{\"wallMs\":5,\"logical\":0,\"nodeId\":1}},\"upserted\":{\"wallMs\":5,\"logical\":0,\"nodeId\":1}}');
                 INSERT INTO sync_rows VALUES ('tasks', 'gone', 2, 1, '{}',
                     '{\"tombstone\":{\"wallMs\":6,\"logical\":0,\"nodeId\":1}}');
                 PRAGMA user_version = 1;",
            )
            .expect("v1 schema");
        }
        let mut engine = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("migrate");
        assert_eq!(engine.authority_id().len(), 32);
        assert_eq!(engine.current_version().expect("version"), 2);
        assert_eq!(engine.client_watermark("a").expect("mark"), 2);
        assert_eq!(row_of(&engine, "live").expect("live").data, json!({"x": 1}));
        assert!(row_of(&engine, "gone").expect("tombstone").deleted);
        let user_version: i64 = engine
            .conn
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .expect("user_version");
        assert_eq!(user_version, SCHEMA_VERSION);

        // Migrated rows count as committed at migration time, not at the epoch.
        let purged = engine.compact_tombstones(NOW).expect("compact");
        assert_eq!(purged.purged, 0);
        let id = engine.authority_id().to_owned();
        drop(engine);
        let reopened = SqliteAuthorityEngine::open(&path, 1, 60_000).expect("reopen");
        assert_eq!(reopened.authority_id(), id, "migration runs once");
    }

    #[test]
    fn compaction_purges_old_tombstones_behind_a_horizon_and_floor() {
        let mut engine = engine();
        let upsert = |id: u64, row: &str, wall: u64| {
            mutation("c1", id, row, Hlc::new(wall, 0, 2), Some(json!({"v": id})))
        };
        let delete =
            |id: u64, row: &str, wall: u64| mutation("c1", id, row, Hlc::new(wall, 0, 2), None);
        // Committed at t=1000: rows a, b, c; a and b deleted.
        engine
            .apply_push(
                "c1",
                &[
                    upsert(1, "a", 900),
                    upsert(2, "b", 900),
                    upsert(3, "c", 900),
                ],
                1_000,
            )
            .expect("seed");
        engine
            .apply_push("c1", &[delete(4, "a", 950), delete(5, "b", 960)], 1_000)
            .expect("old deletes");
        // Committed at t=5000: row d created and deleted.
        engine
            .apply_push("c1", &[upsert(6, "d", 4_900), delete(7, "d", 4_950)], 5_000)
            .expect("recent delete");
        assert_eq!(engine.current_version().expect("version"), 7);
        assert_eq!(tombstone_count(&engine), 3);

        let compaction = engine.compact_tombstones(2_000).expect("compact");
        assert_eq!(
            compaction,
            Compaction {
                purged: 2,
                compacted_through: 5,
                purge_floor: Some(Hlc::new(960, 0, 2)),
            }
        );
        assert_eq!(tombstone_count(&engine), 1, "the recent tombstone stays");
        assert!(row_of(&engine, "a").is_none());
        assert_eq!(row_of(&engine, "c").expect("live").data, json!({"v": 3}));
        assert_eq!(
            engine.current_version().expect("version"),
            7,
            "versions never move"
        );
        assert_eq!(engine.compacted_through().expect("horizon"), 5);
        let page = engine.pull("c2", 0, 10, NOW).expect("full pull");
        assert_eq!(page.compacted_through, 5);
        assert_eq!(
            page.records
                .iter()
                .map(|r| r.row_id.as_str())
                .collect::<Vec<_>>(),
            ["c", "d"]
        );

        // A write older than the floor to a purged (or never seen) row is a write the delete
        // already beat: it changes nothing, not even the version.
        let stale = engine
            .apply_push(
                "c2",
                &[mutation(
                    "c2",
                    1,
                    "a",
                    Hlc::new(955, 0, 3),
                    Some(json!({"v": 0})),
                )],
                6_000,
            )
            .expect("stale write");
        assert_eq!((stale.applied_count, stale.server_version), (1, 7));
        assert!(row_of(&engine, "a").is_none(), "purged row stays deleted");
        let stale_new = engine
            .apply_push(
                "c2",
                &[mutation(
                    "c2",
                    2,
                    "z",
                    Hlc::new(100, 0, 3),
                    Some(json!({"v": 0})),
                )],
                6_000,
            )
            .expect("stale creation");
        assert_eq!(stale_new.server_version, 7);
        assert!(row_of(&engine, "z").is_none());

        // A write newer than the floor recreates the row as usual.
        let fresh = engine
            .apply_push(
                "c2",
                &[mutation(
                    "c2",
                    3,
                    "a",
                    Hlc::new(5_500, 0, 3),
                    Some(json!({"v": 9})),
                )],
                6_000,
            )
            .expect("fresh write");
        assert_eq!(fresh.server_version, 8);
        let recreated = row_of(&engine, "a").expect("recreated");
        assert_eq!(
            (recreated.deleted, recreated.data),
            (false, json!({"v": 9}))
        );

        // Compacting again moves the horizon forward and never lowers the floor.
        let again = engine.compact_tombstones(10_000).expect("compact again");
        assert_eq!(
            again,
            Compaction {
                purged: 1,
                compacted_through: 7,
                purge_floor: Some(Hlc::new(4_950, 0, 2)),
            }
        );
        let idle = engine.compact_tombstones(10_000).expect("nothing left");
        assert_eq!((idle.purged, idle.compacted_through), (0, 7));
    }
}
