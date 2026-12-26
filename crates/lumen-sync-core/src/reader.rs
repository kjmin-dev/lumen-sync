//! The pull path: which rows a page reads, and who gets them.

use std::path::Path;
use std::sync::Arc;

use rusqlite::{Connection, OpenFlags, Row, params};
use serde_json::{Map, Value};

use crate::policy::{Candidate, Departures, Policy, Principal, View, Visibility};
use crate::shape::Shape;
use crate::{
    AuthorityClock, DeltaRecord, PullPage, PushLimits, RowClocks, RowState, SqliteAuthorityEngine,
    SyncError, parse_departures, parse_stored, read_client, read_compaction, read_version,
};

/// Rough size of a record on the wire besides its names and data.
const ROW_OVERHEAD_BYTES: usize = 128;

/// Pages of rows one pull may scan while none of them is visible to the replica.
const MAX_HIDDEN_SCANS: usize = 16;

/// A read-only connection to an authority's database, from [`SqliteAuthorityEngine::reader`]. It
/// answers pulls exactly as the engine does.
pub struct AuthorityReader {
    conn: Connection,
    limits: PushLimits,
    page_bytes: usize,
    max_drift_ms: u64,
    authority_id: String,
    policy: Option<Arc<dyn Policy>>,
}

impl AuthorityReader {
    pub(crate) fn open(
        path: impl AsRef<Path>,
        engine: &SqliteAuthorityEngine,
    ) -> Result<Self, SyncError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        Ok(Self {
            conn: Connection::open_with_flags(path, flags)?,
            limits: engine.limits,
            page_bytes: engine.page_bytes,
            max_drift_ms: engine.max_drift_ms,
            authority_id: engine.authority_id.clone(),
            policy: engine.policy.clone(),
        })
    }

    /// See [`SqliteAuthorityEngine::pull_as`].
    pub fn pull_as(
        &self,
        principal: &Principal,
        client_id: &str,
        since_version: u64,
        shape: Option<&Shape>,
        limit: usize,
        physical_now_ms: u64,
    ) -> Result<PullPage, SyncError> {
        let source = Source {
            conn: &self.conn,
            limits: &self.limits,
            page_bytes: self.page_bytes,
            max_drift_ms: self.max_drift_ms,
            authority_id: &self.authority_id,
            policy: self.policy.as_deref(),
        };
        source.pull(&PullQuery {
            principal,
            client_id,
            since_version,
            shape,
            limit,
            physical_now_ms,
        })
    }
}

pub(crate) struct PullQuery<'a> {
    pub principal: &'a Principal,
    pub client_id: &'a str,
    pub since_version: u64,
    pub shape: Option<&'a Shape>,
    pub limit: usize,
    pub physical_now_ms: u64,
}

/// What a page is read from: a connection and the authority's settings.
pub(crate) struct Source<'a> {
    pub conn: &'a Connection,
    pub limits: &'a PushLimits,
    pub page_bytes: usize,
    pub max_drift_ms: u64,
    pub authority_id: &'a str,
    pub policy: Option<&'a dyn Policy>,
}

impl Source<'_> {
    pub(crate) fn pull(&self, query: &PullQuery<'_>) -> Result<PullPage, SyncError> {
        let since_version = query.since_version;
        if let Some(shape) = query.shape {
            shape.validate(self.limits)?;
        }
        let view = View::new(self.policy, query.principal, query.shape)?;
        let view_id = view.id()?;

        let tx = self.conn.unchecked_transaction()?;
        let current = read_version(&tx)?;
        if since_version > current {
            return Err(SyncError::VersionAhead {
                since_version,
                server_version: current,
            });
        }
        let client = read_client(&tx, query.client_id)?;
        client.check_owner(query.principal, query.client_id)?;
        let (compacted_through, _) = read_compaction(&tx)?;
        // A replica that starts from nothing holds no rows, so it needs no tombstones at all.
        let unseen_after = if since_version == 0 {
            0
        } else {
            let tracked_from: i64 = tx
                .prepare_cached("SELECT tracked_from FROM sync_meta WHERE id = 1")?
                .query_row([], |r| r.get(0))?;
            since_version.max(tracked_from as u64)
        };
        let mut scan = Scan {
            after: since_version,
            unseen_after,
            tables: query.shape.map(Shape::tables),
            max_rows: query.limit.max(1),
            max_bytes: self.page_bytes,
        };
        let mut has_more = true;
        let mut records = Vec::new();
        for _ in 0..MAX_HIDDEN_SCANS {
            let found = scan.run(&tx)?;
            has_more = found.has_more;
            scan.after = match found.rows.last() {
                Some(last) if has_more => last.record.server_version,
                _ => current,
            };
            for row in found.rows {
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
            server_version: scan.after,
            last_mutation_id: client.watermark,
            records,
            has_more,
            authority_id: self.authority_id.to_owned(),
            compacted_through,
            view_id,
            clock: AuthorityClock {
                now_ms: query.physical_now_ms,
                max_drift_ms: self.max_drift_ms,
            },
        })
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

/// Every row changed after `since_version`.
pub(crate) fn all_since(
    conn: &Connection,
    since_version: u64,
) -> Result<Vec<DeltaRecord>, SyncError> {
    let everything = Scan {
        after: since_version,
        unseen_after: i64::MAX as u64,
        tables: None,
        max_rows: usize::MAX,
        max_bytes: usize::MAX,
    };
    let found = everything.run(conn)?;
    Ok(found.rows.into_iter().map(|row| row.record).collect())
}

/// One pass over the rows in version order.
struct Scan<'a> {
    after: u64,
    /// Tombstones of rows created after this version are skipped: the replica cannot hold them.
    unseen_after: u64,
    /// The only tables worth reading; `None` for all.
    tables: Option<Vec<&'a str>>,
    max_rows: usize,
    max_bytes: usize,
}

struct Found {
    rows: Vec<ScannedRow>,
    /// Rows after the last one were left out.
    has_more: bool,
}

const COLUMNS: &str = "SELECT server_version, table_name, row_id, deleted, data_json, clocks_json,
        first_version, left_json
     FROM sync_rows";
const UNSEEN: &str = "NOT (deleted = 1 AND first_version > ?2)";

impl Scan<'_> {
    /// Up to `max_rows` rows and about `max_bytes`, but always at least one if there is any.
    fn run(&self, conn: &Connection) -> Result<Found, SyncError> {
        let after = self.after as i64;
        let unseen_after = i64::try_from(self.unseen_after).unwrap_or(i64::MAX);
        let Some(tables) = &self.tables else {
            let sql =
                format!("{COLUMNS} WHERE server_version > ?1 AND {UNSEEN} ORDER BY server_version");
            let mut stmt = conn.prepare_cached(&sql)?;
            let rows = stmt.query_map(params![after, unseen_after], StoredColumns::read)?;
            return self.collect(rows);
        };
        // One index range per table, merged by version: rows of other tables are never read.
        let sql = format!(
            "{COLUMNS} WHERE table_name = ?3 AND server_version > ?1 AND {UNSEEN}
             ORDER BY server_version"
        );
        let mut stmts = tables
            .iter()
            .map(|_| conn.prepare_cached(&sql))
            .collect::<Result<Vec<_>, _>>()?;
        let mut sources = Vec::with_capacity(tables.len());
        for (stmt, table) in stmts.iter_mut().zip(tables) {
            let rows = stmt.query_map(params![after, unseen_after, table], StoredColumns::read)?;
            sources.push(rows.peekable());
        }
        self.collect(std::iter::from_fn(|| {
            let next = sources
                .iter_mut()
                .filter_map(|rows| {
                    // An error comes first, so it is reported instead of skipped.
                    let version = match rows.peek()? {
                        Ok(row) => row.server_version,
                        Err(_) => 0,
                    };
                    Some((version, rows))
                })
                .min_by_key(|(version, _)| *version);
            next?.1.next()
        }))
    }

    fn collect(
        &self,
        rows: impl Iterator<Item = rusqlite::Result<StoredColumns>>,
    ) -> Result<Found, SyncError> {
        let mut out = Vec::new();
        let mut bytes = 0_usize;
        for row in rows {
            let row = row?;
            bytes += row.table.len() + row.row_id.len() + row.data_json.len() + ROW_OVERHEAD_BYTES;
            if !out.is_empty() && (out.len() >= self.max_rows || bytes > self.max_bytes) {
                return Ok(Found {
                    rows: out,
                    has_more: true,
                });
            }
            out.push(row.parse()?);
        }
        Ok(Found {
            rows: out,
            has_more: false,
        })
    }
}

/// The columns of one row, not yet parsed.
struct StoredColumns {
    server_version: u64,
    table: String,
    row_id: String,
    deleted: bool,
    data_json: String,
    clocks_json: String,
    first_version: u64,
    left_json: Option<String>,
}

impl StoredColumns {
    fn read(row: &Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            server_version: row.get::<_, i64>(0)? as u64,
            table: row.get(1)?,
            row_id: row.get(2)?,
            deleted: row.get::<_, i64>(3)? != 0,
            data_json: row.get(4)?,
            clocks_json: row.get(5)?,
            first_version: row.get::<_, i64>(6)? as u64,
            left_json: row.get(7)?,
        })
    }

    fn parse(self) -> Result<ScannedRow, SyncError> {
        let Self { table, row_id, .. } = self;
        let clocks: RowClocks = parse_stored(&table, &row_id, &self.clocks_json)?;
        let state = RowState {
            data: Map::new(),
            clocks,
        };
        let hlc = state
            .row_hlc()
            .cloned()
            .ok_or_else(|| SyncError::CorruptRow(format!("{table}/{row_id} has no clock")))?;
        let data = parse_stored(&table, &row_id, &self.data_json)?;
        let left = parse_departures(&table, &row_id, self.left_json.as_deref())?;
        Ok(ScannedRow {
            record: DeltaRecord {
                server_version: self.server_version,
                table,
                row_id,
                hlc,
                deleted: self.deleted,
                data,
            },
            first_version: self.first_version,
            left,
        })
    }
}
