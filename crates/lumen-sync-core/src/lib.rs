use std::cmp::Ordering;
use std::path::Path;

use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

pub const FRAME_MAGIC: [u8; 2] = *b"LS";
pub const FRAME_VERSION: u8 = 1;

#[derive(Debug, Error)]
pub enum SyncError {
    #[error("clock drift exceeded maximum ({drift_ms} ms > {max_drift_ms} ms)")]
    ClockDriftExceeded { drift_ms: u64, max_drift_ms: u64 },
    #[error("logical counter overflow on HLC tick")]
    LogicalOverflow,
    #[error("invalid binary frame: {0}")]
    InvalidFrame(&'static str),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
}

/// Hybrid Logical Clock combining 48-bit physical UTC milliseconds, 16-bit logical counter, and node ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

    pub const fn pack_u64(&self) -> u64 {
        (self.wall_ms << 16) | (self.logical as u64)
    }

    pub fn tick_local(&self, physical_now_ms: u64) -> Result<Self, SyncError> {
        if physical_now_ms > self.wall_ms {
            Ok(Self {
                wall_ms: physical_now_ms,
                logical: 0,
                node_id: self.node_id,
            })
        } else {
            let next_logical = self
                .logical
                .checked_add(1)
                .ok_or(SyncError::LogicalOverflow)?;
            Ok(Self {
                wall_ms: self.wall_ms,
                logical: next_logical,
                node_id: self.node_id,
            })
        }
    }

    pub fn observe_remote(
        &self,
        remote: &Self,
        physical_now_ms: u64,
        max_drift_ms: u64,
    ) -> Result<Self, SyncError> {
        if remote.wall_ms > physical_now_ms + max_drift_ms {
            return Err(SyncError::ClockDriftExceeded {
                drift_ms: remote.wall_ms - physical_now_ms,
                max_drift_ms,
            });
        }
        let next_wall = physical_now_ms.max(self.wall_ms).max(remote.wall_ms);
        let next_logical = if next_wall == self.wall_ms && next_wall == remote.wall_ms {
            self.logical
                .max(remote.logical)
                .checked_add(1)
                .ok_or(SyncError::LogicalOverflow)?
        } else if next_wall == self.wall_ms {
            self.logical
                .checked_add(1)
                .ok_or(SyncError::LogicalOverflow)?
        } else if next_wall == remote.wall_ms {
            remote
                .logical
                .checked_add(1)
                .ok_or(SyncError::LogicalOverflow)?
        } else {
            0
        };
        Ok(Self {
            wall_ms: next_wall,
            logical: next_logical,
            node_id: self.node_id,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MutationEnvelope {
    pub client_id: String,
    pub mutation_id: u64,
    pub table: String,
    pub row_id: String,
    pub hlc: Hlc,
    /// `None` deletes the row (tombstone); `Some(object)` upserts fields.
    pub patch: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeltaRecord {
    pub server_version: u64,
    pub table: String,
    pub row_id: String,
    pub hlc_packed: u64,
    pub deleted: bool,
    pub data: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PushReceipt {
    pub server_version: u64,
    pub last_mutation_id: u64,
    pub applied_count: u32,
    pub deduplicated_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PresenceState {
    pub room: String,
    pub client_id: String,
    pub cursor_x: i32,
    pub cursor_y: i32,
    pub selection_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SyncFrame {
    Push {
        mutations: Vec<MutationEnvelope>,
    },
    PushAck {
        receipt: PushReceipt,
    },
    PullRequest {
        since_version: u64,
        client_id: String,
    },
    PullDelta {
        server_version: u64,
        last_mutation_id: u64,
        records: Vec<DeltaRecord>,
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
}

impl SyncFrame {
    const fn tag(&self) -> u8 {
        match self {
            Self::Push { .. } => 1,
            Self::PushAck { .. } => 2,
            Self::PullRequest { .. } => 3,
            Self::PullDelta { .. } => 4,
            Self::Presence { .. } => 5,
            Self::Ping { .. } => 6,
            Self::Pong { .. } => 7,
        }
    }

    /// Encodes frame with `LS` magic, protocol version, frame tag, big-endian u32 length, and payload.
    pub fn encode(&self) -> Result<Vec<u8>, SyncError> {
        let body = serde_json::to_vec(self)?;
        let len =
            u32::try_from(body.len()).map_err(|_| SyncError::InvalidFrame("payload > 4GiB"))?;
        let mut buf = Vec::with_capacity(8 + body.len());
        buf.extend_from_slice(&FRAME_MAGIC);
        buf.push(FRAME_VERSION);
        buf.push(self.tag());
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&body);
        Ok(buf)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, SyncError> {
        if bytes.len() < 8 {
            return Err(SyncError::InvalidFrame("frame shorter than 8-byte header"));
        }
        if bytes[0..2] != FRAME_MAGIC {
            return Err(SyncError::InvalidFrame("magic mismatch"));
        }
        if bytes[2] != FRAME_VERSION {
            return Err(SyncError::InvalidFrame("unsupported frame version"));
        }
        let expected_len = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
        if bytes.len() != 8 + expected_len {
            return Err(SyncError::InvalidFrame("payload length mismatch"));
        }
        let decoded: Self = serde_json::from_slice(&bytes[8..])?;
        if decoded.tag() != bytes[3] {
            return Err(SyncError::InvalidFrame("frame tag mismatch"));
        }
        Ok(decoded)
    }
}

pub struct SqliteAuthorityEngine {
    conn: Connection,
    clock: Hlc,
    max_drift_ms: u64,
}

impl SqliteAuthorityEngine {
    pub fn open(
        path: impl AsRef<Path>,
        node_id: u32,
        max_drift_ms: u64,
    ) -> Result<Self, SyncError> {
        let conn = Connection::open(path)?;
        let engine = Self {
            conn,
            clock: Hlc::new(0, 0, node_id),
            max_drift_ms,
        };
        engine.init_schema()?;
        Ok(engine)
    }

    pub fn open_in_memory(node_id: u32, max_drift_ms: u64) -> Result<Self, SyncError> {
        let conn = Connection::open_in_memory()?;
        let engine = Self {
            conn,
            clock: Hlc::new(0, 0, node_id),
            max_drift_ms,
        };
        engine.init_schema()?;
        Ok(engine)
    }

    fn init_schema(&self) -> Result<(), SyncError> {
        self.conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;

             CREATE TABLE IF NOT EXISTS sync_meta (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 server_version INTEGER NOT NULL
             );
             INSERT OR IGNORE INTO sync_meta (id, server_version) VALUES (1, 0);

             CREATE TABLE IF NOT EXISTS client_watermarks (
                 client_id TEXT PRIMARY KEY,
                 last_mutation_id INTEGER NOT NULL
             );

             CREATE TABLE IF NOT EXISTS sync_rows (
                 table_name TEXT NOT NULL,
                 row_id TEXT NOT NULL,
                 server_version INTEGER NOT NULL,
                 hlc_packed INTEGER NOT NULL,
                 deleted INTEGER NOT NULL DEFAULT 0,
                 data_json TEXT NOT NULL,
                 PRIMARY KEY (table_name, row_id)
             );

             CREATE INDEX IF NOT EXISTS idx_sync_rows_version ON sync_rows(server_version);",
        )?;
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

    /// Applies a batch of client mutations atomically, enforcing monotonic per-client idempotency
    /// and field-level HLC Last-Write-Wins merging.
    pub fn apply_push(
        &mut self,
        client_id: &str,
        mutations: &[MutationEnvelope],
        physical_now_ms: u64,
    ) -> Result<PushReceipt, SyncError> {
        let tx = self.conn.transaction()?;
        let mut last_seen: u64 = tx
            .query_row(
                "SELECT last_mutation_id FROM client_watermarks WHERE client_id = ?1",
                params![client_id],
                |r| r.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or(0) as u64;

        let mut server_version: u64 = tx.query_row(
            "SELECT server_version FROM sync_meta WHERE id = 1",
            [],
            |r| r.get::<_, i64>(0),
        )? as u64;

        let mut applied_count = 0_u32;
        let mut deduplicated_count = 0_u32;

        for m in mutations {
            if m.mutation_id <= last_seen {
                deduplicated_count += 1;
                continue;
            }
            self.clock = self
                .clock
                .observe_remote(&m.hlc, physical_now_ms, self.max_drift_ms)?;
            let incoming_packed = m.hlc.pack_u64();

            let existing: Option<(i64, String)> = tx
                .query_row(
                    "SELECT hlc_packed, data_json FROM sync_rows WHERE table_name = ?1 AND row_id = ?2",
                    params![m.table, m.row_id],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .optional()?;

            server_version += 1;

            let (deleted, merged_json, winning_hlc) = match (&m.patch, existing) {
                (None, Some((prev_hlc, prev_data))) if (prev_hlc as u64) > incoming_packed => {
                    (0, prev_data, prev_hlc as u64)
                }
                (None, _) => (1, "{}".to_owned(), incoming_packed),
                (Some(patch_val), Some((prev_hlc, prev_data))) => {
                    let mut base: Value = serde_json::from_str(&prev_data)?;
                    if incoming_packed >= (prev_hlc as u64) {
                        merge_json_objects(&mut base, patch_val);
                        (0, serde_json::to_string(&base)?, incoming_packed)
                    } else {
                        (0, prev_data, prev_hlc as u64)
                    }
                }
                (Some(patch_val), None) => (0, serde_json::to_string(patch_val)?, incoming_packed),
            };

            tx.execute(
                "INSERT INTO sync_rows (table_name, row_id, server_version, hlc_packed, deleted, data_json)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(table_name, row_id) DO UPDATE SET
                     server_version = excluded.server_version,
                     hlc_packed = excluded.hlc_packed,
                     deleted = excluded.deleted,
                     data_json = excluded.data_json",
                params![
                    m.table,
                    m.row_id,
                    server_version as i64,
                    winning_hlc as i64,
                    deleted,
                    merged_json,
                ],
            )?;

            last_seen = m.mutation_id;
            applied_count += 1;
        }

        tx.execute(
            "INSERT INTO client_watermarks (client_id, last_mutation_id) VALUES (?1, ?2)
             ON CONFLICT(client_id) DO UPDATE SET last_mutation_id = excluded.last_mutation_id",
            params![client_id, last_seen as i64],
        )?;
        tx.execute(
            "UPDATE sync_meta SET server_version = ?1 WHERE id = 1",
            params![server_version as i64],
        )?;
        tx.commit()?;

        Ok(PushReceipt {
            server_version,
            last_mutation_id: last_seen,
            applied_count,
            deduplicated_count,
        })
    }

    pub fn pull_since(&self, since_version: u64) -> Result<Vec<DeltaRecord>, SyncError> {
        let mut stmt = self.conn.prepare(
            "SELECT server_version, table_name, row_id, hlc_packed, deleted, data_json
             FROM sync_rows
             WHERE server_version > ?1
             ORDER BY server_version ASC",
        )?;
        let rows = stmt.query_map(params![since_version as i64], |r| {
            let json_str: String = r.get(5)?;
            Ok((
                r.get::<_, i64>(0)? as u64,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)? as u64,
                r.get::<_, i32>(4)? != 0,
                json_str,
            ))
        })?;

        let mut out = Vec::new();
        for row in rows {
            let (server_version, table, row_id, hlc_packed, deleted, json_str) = row?;
            out.push(DeltaRecord {
                server_version,
                table,
                row_id,
                hlc_packed,
                deleted,
                data: serde_json::from_str(&json_str)?,
            });
        }
        Ok(out)
    }
}

fn merge_json_objects(base: &mut Value, patch: &Value) {
    if let (Value::Object(base_map), Value::Object(patch_map)) = (&mut *base, patch) {
        for (k, v) in patch_map {
            base_map.insert(k.clone(), v.clone());
        }
    } else {
        *base = patch.clone();
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn hlc_maintains_monotonicity_and_rejects_excessive_drift() {
        let c0 = Hlc::new(1_000, 0, 1);
        let c1 = c0.tick_local(1_000).expect("same ms logical increment");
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
    }

    #[test]
    fn binary_frame_codec_round_trips() {
        let frame = SyncFrame::Presence {
            state: PresenceState {
                room: "board-1".to_owned(),
                client_id: "c-alpha".to_owned(),
                cursor_x: 320,
                cursor_y: 180,
                selection_id: Some("card-9".to_owned()),
            },
        };
        let bytes = frame.encode().expect("encode");
        let decoded = SyncFrame::decode(&bytes).expect("decode");
        assert_eq!(decoded, frame);
    }

    #[test]
    fn authority_engine_deduplicates_retries_and_converges_deltas() {
        let mut engine = SqliteAuthorityEngine::open_in_memory(1, 60_000).expect("open");
        let batch = vec![MutationEnvelope {
            client_id: "client-a".to_owned(),
            mutation_id: 1,
            table: "tasks".to_owned(),
            row_id: "t-1".to_owned(),
            hlc: Hlc::new(10_000, 0, 10),
            patch: Some(json!({"title": "Ship sync", "done": false})),
        }];

        let r1 = engine
            .apply_push("client-a", &batch, 10_005)
            .expect("push 1");
        assert_eq!(r1.applied_count, 1);
        assert_eq!(r1.deduplicated_count, 0);

        // Retrying the exact same batch must be idempotent.
        let r2 = engine
            .apply_push("client-a", &batch, 10_010)
            .expect("push retry");
        assert_eq!(r2.applied_count, 0);
        assert_eq!(r2.deduplicated_count, 1);
        assert_eq!(r2.server_version, r1.server_version);

        // Client B updates `done` with a newer HLC.
        engine
            .apply_push(
                "client-b",
                &[MutationEnvelope {
                    client_id: "client-b".to_owned(),
                    mutation_id: 1,
                    table: "tasks".to_owned(),
                    row_id: "t-1".to_owned(),
                    hlc: Hlc::new(10_020, 0, 11),
                    patch: Some(json!({"done": true})),
                }],
                10_025,
            )
            .expect("push b");

        let deltas = engine.pull_since(0).expect("pull");
        assert_eq!(deltas.len(), 1);
        assert_eq!(deltas[0].data, json!({"title": "Ship sync", "done": true}));
    }
}
