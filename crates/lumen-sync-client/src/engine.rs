//! The replica state machine of `docs/design.md` §6, with the same rules as `SyncEngine` in
//! `@lumen-sync/core`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use lumen_sync_core::{
    AuthorityClock, DeltaRecord, Hlc, MutationEnvelope, PullPage, PushLimits, Shape, SyncError,
};
use serde_json::{Map, Value};

/// Fields of one row. Values are JSON scalars.
pub type Fields = Map<String, Value>;

/// One projected row. Immutable and shared: an unchanged row keeps its `Arc` across snapshots.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    id: Arc<str>,
    fields: Arc<Fields>,
}

impl Row {
    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn get(&self, field: &str) -> Option<&Value> {
        self.fields.get(field)
    }

    pub fn fields(&self) -> &Fields {
        &self.fields
    }
}

/// A table snapshot sorted by row id. The same `Arc` is returned until the table's visible
/// content changes, so `Arc::ptr_eq` tells a view whether it has to render again.
pub type Rows = Arc<[Arc<Row>]>;

/// Largest mutation as JSON. The authority does not read requests above its `--max-body-bytes`
/// (default 4 MiB), so it could never refuse a larger one by itself.
pub const MAX_MUTATION_BYTES: usize = 1024 * 1024;

type Table = BTreeMap<Arc<str>, Arc<Fields>>;
type Tables = BTreeMap<String, Table>;

/// Why the replica is rebuilding its base from version 0 (`docs/design.md` §6).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResyncReason {
    /// It fell behind the authority's tombstone horizon. Mutation ids stay valid.
    Compacted,
    /// It is talking to a different or restored authority. Pushes stop until the rebuild
    /// completes and pending mutations are renumbered after the new authority's watermark.
    Authority,
    /// Its shape or its read permissions changed. Mutation ids stay valid.
    View,
}

/// Result of [`SyncEngine::rebase`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RebaseOutcome {
    Applied,
    /// The page was discarded and the base must be rebuilt: pull again from
    /// [`SyncEngine::pull_cursor`] on a fresh session, because pages already in flight answer the
    /// old cursor.
    Resync,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncStatus {
    pub client_id: Arc<str>,
    pub online: bool,
    pub server_version: u64,
    pub pending_count: usize,
    pub last_rebase_lag_ms: u64,
    /// Set while the base is being rebuilt from version 0.
    pub resyncing: Option<ResyncReason>,
}

#[derive(Debug)]
struct Resync {
    reason: ResyncReason,
    staging: Tables,
    cursor: u64,
    authority_id: Option<String>,
    view_id: Option<String>,
    horizon: u64,
}

/// Local-first replica: an authoritative base written only by [`rebase`](Self::rebase), and an
/// ordered queue of optimistic mutations replayed over it.
///
/// The queue lives in memory, and an engine numbers its mutations from 1, so every engine needs a
/// `client_id` the authority has not seen ([`SyncEngine::with_random_identity`]).
#[derive(Debug)]
pub struct SyncEngine {
    client_id: Arc<str>,
    limits: PushLimits,
    clock: Hlc,
    /// How far the host clock runs ahead of the authority, when that is too far to ignore.
    skew_ms: u64,
    base: Tables,
    projected: Tables,
    pending: Vec<MutationEnvelope>,
    next_mutation_id: u64,
    acked_mutation_id: u64,
    server_version: u64,
    authority: Option<String>,
    compacted_through: u64,
    shape: Option<Shape>,
    view_id: String,
    subscription_epoch: u64,
    resync: Option<Resync>,
    epoch: u64,
    online: bool,
    last_rebase_lag_ms: u64,
    snapshots: HashMap<String, Rows>,
    dirty: BTreeSet<String>,
}

impl SyncEngine {
    /// `node_id` must differ between replicas: it breaks ties between equal clocks.
    pub fn new(client_id: impl Into<Arc<str>>, node_id: u32) -> Result<Self, SyncError> {
        let client_id = client_id.into();
        let max = PushLimits::default().max_identifier_bytes;
        if client_id.len() > max {
            return Err(SyncError::LimitExceeded(format!(
                "client_id is longer than {max} bytes"
            )));
        }
        if client_id.is_empty() {
            return Err(SyncError::InvalidPush(
                "client_id must not be empty".to_owned(),
            ));
        }
        Ok(Self {
            client_id,
            limits: PushLimits::default(),
            clock: Hlc::new(0, 0, node_id),
            skew_ms: 0,
            base: Tables::new(),
            projected: Tables::new(),
            pending: Vec::new(),
            next_mutation_id: 1,
            acked_mutation_id: 0,
            server_version: 0,
            authority: None,
            compacted_through: 0,
            shape: None,
            view_id: String::new(),
            subscription_epoch: 0,
            resync: None,
            epoch: 0,
            online: true,
            last_rebase_lag_ms: 0,
            snapshots: HashMap::new(),
            dirty: BTreeSet::new(),
        })
    }

    /// Replaces the default limits, for an authority that was given others.
    pub const fn with_limits(mut self, limits: PushLimits) -> Self {
        self.limits = limits;
        self
    }

    /// An engine with a random 128-bit client id and a random node id.
    pub fn with_random_identity() -> Result<Self, SyncError> {
        let (mut id, mut node) = ([0_u8; 16], [0_u8; 4]);
        getrandom::fill(&mut id)
            .and_then(|()| getrandom::fill(&mut node))
            .map_err(|err| SyncError::InvalidPush(format!("no system randomness: {err}")))?;
        let client_id = format!("{:032x}", u128::from_be_bytes(id));
        let node_id = u32::from_be_bytes(node);
        Self::new(client_id, node_id)
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Authority the committed base belongs to; `None` until the first complete pull.
    pub fn authority_id(&self) -> Option<&str> {
        self.authority.as_deref()
    }

    /// Incremented whenever pending mutations are renumbered (after an `Authority` resync).
    pub const fn mutation_epoch(&self) -> u64 {
        self.epoch
    }

    /// The rows this replica subscribes to; `None` for all it may read.
    pub const fn shape(&self) -> Option<&Shape> {
        self.shape.as_ref()
    }

    /// Incremented by every [`set_shape`](Self::set_shape) that changed the shape.
    pub const fn subscription_epoch(&self) -> u64 {
        self.subscription_epoch
    }

    /// Subscribes to other rows. The base is rebuilt from version 0, and queries show the old
    /// rows until it is complete. Pending mutations are kept, inside the shape or not.
    pub fn set_shape(&mut self, shape: Option<Shape>) {
        if shape == self.shape {
            return;
        }
        self.shape = shape;
        self.subscription_epoch += 1;
        // A replica that never pulled has nothing to rebuild.
        if self.server_version != 0 || self.resync.is_some() {
            self.begin_resync(ResyncReason::View);
        }
    }

    /// Version the next pull must start from: 0 at the start of a resync.
    pub fn pull_cursor(&self) -> u64 {
        self.resync
            .as_ref()
            .map_or(self.server_version, |r| r.cursor)
    }

    pub fn status(&self) -> SyncStatus {
        SyncStatus {
            client_id: Arc::clone(&self.client_id),
            online: self.online,
            server_version: self.server_version,
            pending_count: self.pending.len(),
            last_rebase_lag_ms: self.last_rebase_lag_ms,
            resyncing: self.resync.as_ref().map(|r| r.reason),
        }
    }

    pub const fn is_online(&self) -> bool {
        self.online
    }

    /// `false` partitions the replica: a [`Session`](crate::Session) drops its socket until it is
    /// online again, while local writes keep queueing.
    pub const fn set_online(&mut self, online: bool) {
        self.online = online;
    }

    pub fn resyncing(&self) -> Option<ResyncReason> {
        self.resync.as_ref().map(|r| r.reason)
    }

    /// Starts rebuilding the base from version 0. The committed base stays visible until the last
    /// page of the rebuild arrives.
    pub fn begin_resync(&mut self, reason: ResyncReason) {
        // An authority resync already in progress must still end by renumbering the queue.
        let reason = match self.resyncing() {
            Some(ResyncReason::Authority) => ResyncReason::Authority,
            _ => reason,
        };
        self.resync = Some(Resync {
            reason,
            staging: Tables::new(),
            cursor: 0,
            authority_id: None,
            view_id: None,
            horizon: 0,
        });
    }

    /// Writes `patch` to the row (`None` deletes it) and queues it for the authority.
    ///
    /// Refused here, changing nothing, when the authority would refuse it
    /// ([`MutationEnvelope::violation`]) or could not even receive it ([`MAX_MUTATION_BYTES`]).
    pub fn mutate(
        &mut self,
        table: &str,
        row_id: &str,
        patch: Option<Fields>,
        now_ms: u64,
    ) -> Result<MutationEnvelope, SyncError> {
        let clock = self.clock.tick_local(now_ms.saturating_sub(self.skew_ms));
        let mutation = MutationEnvelope {
            client_id: self.client_id.to_string(),
            mutation_id: self.next_mutation_id,
            table: table.to_owned(),
            row_id: row_id.to_owned(),
            hlc: clock.clone(),
            patch: patch.map(Value::Object),
        };
        if let Some(violation) = mutation.violation(&self.limits) {
            return Err(SyncError::InvalidPush(violation));
        }
        if mutation_bytes(&mutation) > MAX_MUTATION_BYTES {
            return Err(SyncError::LimitExceeded(format!(
                "the mutation is longer than {MAX_MUTATION_BYTES} bytes as JSON"
            )));
        }
        self.clock = clock;
        self.next_mutation_id += 1;
        apply_patch(&mut self.projected, &mutation);
        self.dirty.insert(table.to_owned());
        self.pending.push(mutation.clone());
        Ok(mutation)
    }

    pub fn pending(&self) -> &[MutationEnvelope] {
        &self.pending
    }

    /// Pending mutations that may be sent now: nothing while an `Authority` resync is
    /// renumbering them.
    pub fn pushable(&self) -> &[MutationEnvelope] {
        if self.resyncing() == Some(ResyncReason::Authority) {
            return &[];
        }
        &self.pending
    }

    /// Applies one authoritative page: records newer than the base in ascending version order,
    /// then, on a complete page only, retires mutations up to `last_mutation_id`, and finally
    /// replays what is still pending. An error leaves the base and the queue unchanged.
    ///
    /// The page must answer a request made from the current [`pull_cursor`](Self::pull_cursor).
    pub fn rebase(&mut self, page: PullPage, now_ms: u64) -> Result<RebaseOutcome, SyncError> {
        self.correct_clock(page.clock, now_ms);
        let now_ms = now_ms.saturating_sub(self.skew_ms);
        if self.resync.is_some() {
            return self.rebase_resync(page, now_ms);
        }
        let fresh = fresh_records(page.records, page.server_version, self.server_version)?;
        if self
            .authority
            .as_ref()
            .is_some_and(|id| *id != page.authority_id)
        {
            self.begin_resync(ResyncReason::Authority);
            return Ok(RebaseOutcome::Resync);
        }
        if self.server_version != 0 && self.view_id != page.view_id {
            self.begin_resync(ResyncReason::View);
            return Ok(RebaseOutcome::Resync);
        }
        // A page whose `since` is behind the horizon may lack purged deletes, unless the replica
        // already saw that horizon (its whole base was read after the purge).
        let horizon = page.compacted_through;
        if self.server_version != 0
            && self.server_version < horizon
            && self.compacted_through < horizon
        {
            self.begin_resync(ResyncReason::Compacted);
            return Ok(RebaseOutcome::Resync);
        }

        let clock = observe_all(&self.clock, &fresh, now_ms)?;
        self.clock = clock;
        // Tables this page can change: the ones it writes, and the ones whose optimistic layer
        // may lose mutations. All others keep their projection and snapshots.
        let mut touched: BTreeSet<String> = fresh.iter().map(|r| r.table.clone()).collect();
        if !page.has_more {
            touched.extend(self.pending.iter().map(|m| m.table.clone()));
        }
        for record in fresh {
            set_record(&mut self.base, record);
        }
        self.authority = Some(page.authority_id);
        self.view_id = page.view_id;
        self.compacted_through = self.compacted_through.max(horizon);
        if !page.has_more {
            self.acknowledge(page.last_mutation_id, now_ms);
        }
        self.server_version = self.server_version.max(page.server_version);
        self.reproject(touched);
        Ok(RebaseOutcome::Applied)
    }

    /// Sorted projected rows of `table`; see [`Rows`] for the identity guarantee.
    pub fn query(&mut self, table: &str) -> Rows {
        let cached = self.snapshots.get(table);
        if let Some(rows) = cached
            && !self.dirty.contains(table)
        {
            return Arc::clone(rows);
        }
        let next = snapshot(self.projected.get(table), cached);
        self.snapshots.insert(table.to_owned(), Arc::clone(&next));
        self.dirty.remove(table);
        next
    }

    fn rebase_resync(&mut self, page: PullPage, now_ms: u64) -> Result<RebaseOutcome, SyncError> {
        let Some(resync) = &mut self.resync else {
            return Err(SyncError::InvalidFrame("no resync in progress"));
        };
        let fresh = fresh_records(page.records, page.server_version, resync.cursor)?;
        // Pages of one rebuild must come from one authority. When the replica was rebuilding for
        // another reason, that is the one its mutation ids belong to: a replaced authority needs
        // them renumbered.
        let rebuilding = resync.authority_id.as_ref();
        let expected = match resync.reason {
            ResyncReason::Authority => rebuilding,
            ResyncReason::Compacted | ResyncReason::View => rebuilding.or(self.authority.as_ref()),
        };
        if expected.is_some_and(|id| *id != page.authority_id) {
            self.begin_resync(ResyncReason::Authority);
            return Ok(RebaseOutcome::Resync);
        }
        if resync
            .view_id
            .as_ref()
            .is_some_and(|id| *id != page.view_id)
        {
            let reason = resync.reason;
            self.begin_resync(reason);
            return Ok(RebaseOutcome::Resync);
        }
        let horizon = page.compacted_through;
        if resync.cursor != 0 && resync.cursor < horizon && resync.horizon < horizon {
            // Compacted again while rebuilding: rows read so far may have lost their deletes.
            let reason = resync.reason;
            self.begin_resync(reason);
            return Ok(RebaseOutcome::Resync);
        }
        self.clock = observe_all(&self.clock, &fresh, now_ms)?;
        resync.authority_id = Some(page.authority_id);
        resync.view_id = Some(page.view_id);
        resync.horizon = resync.horizon.max(horizon);
        for record in fresh {
            set_record(&mut resync.staging, record);
        }
        resync.cursor = resync.cursor.max(page.server_version);
        if page.has_more {
            return Ok(RebaseOutcome::Applied);
        }

        // Complete: swap the rebuilt base in at once, so queries never show a partial base.
        let Some(done) = self.resync.take() else {
            return Err(SyncError::InvalidFrame("no resync in progress"));
        };
        let touched: BTreeSet<String> = self
            .base
            .keys()
            .chain(done.staging.keys())
            .chain(self.pending.iter().map(|m| &m.table))
            .cloned()
            .collect();
        self.base = done.staging;
        self.server_version = done.cursor;
        self.authority = done.authority_id;
        self.view_id = done.view_id.unwrap_or_default();
        self.compacted_through = done.horizon;
        match done.reason {
            ResyncReason::Authority => {
                // The new authority knows nothing of the old ids: renumber after its watermark
                // for this client. Re-sent mutations keep their clocks, so any that did land
                // there apply as no-ops.
                let mut id = page.last_mutation_id;
                self.acked_mutation_id = id;
                for mutation in &mut self.pending {
                    id += 1;
                    mutation.mutation_id = id;
                }
                self.next_mutation_id = id + 1;
                self.epoch += 1;
            }
            ResyncReason::Compacted | ResyncReason::View => {
                self.acknowledge(page.last_mutation_id, now_ms);
            }
        }
        self.reproject(touched);
        Ok(RebaseOutcome::Applied)
    }

    /// How far this host's clock runs ahead of the authority's, in milliseconds. 0 while the
    /// difference is small enough for the authority to accept its writes.
    pub const fn clock_skew_ms(&self) -> u64 {
        self.skew_ms
    }

    /// Follows the authority's time when the host clock runs too far ahead, and restamps queued
    /// mutations that the authority would refuse for it.
    ///
    /// They, and the clock, move back to the newest time the authority accepts. Everything it ever
    /// accepted from this replica is older than that, so the order of writes never changes.
    fn correct_clock(&mut self, authority: AuthorityClock, now_ms: u64) {
        let AuthorityClock {
            now_ms: authority_ms,
            max_drift_ms,
        } = authority;
        // Network delay looks like a fast clock, so what the authority tolerates is left alone.
        let ahead = now_ms.saturating_sub(authority_ms);
        self.skew_ms = if ahead > max_drift_ms / 2 { ahead } else { 0 };
        let ceiling = authority_ms.saturating_add(max_drift_ms);
        if self.clock.wall_ms <= ceiling {
            return;
        }
        self.clock = Hlc::new(ceiling, 0, self.clock.node_id);
        for mutation in &mut self.pending {
            if mutation.hlc.wall_ms >= ceiling {
                self.clock = self.clock.tick_local(0);
                mutation.hlc = self.clock.clone();
            }
        }
    }

    /// Retires pending mutations up to the authority's watermark for this client.
    fn acknowledge(&mut self, last_mutation_id: u64, now_ms: u64) {
        self.acked_mutation_id = self.acked_mutation_id.max(last_mutation_id);
        let acked = self.acked_mutation_id;
        // Ids the authority acknowledged but this replica never issued (a reused client id) must
        // not be issued again: they would be discarded as retries.
        self.next_mutation_id = self.next_mutation_id.max(acked + 1);
        if let Some(oldest) = self.pending.first().filter(|m| m.mutation_id <= acked) {
            self.last_rebase_lag_ms = now_ms.saturating_sub(oldest.hlc.wall_ms);
        }
        self.pending.retain(|m| m.mutation_id > acked);
    }

    /// Rebuilds the projection of `tables`: base rows with the pending queue replayed on top.
    fn reproject(&mut self, tables: BTreeSet<String>) {
        for table in &tables {
            match self.base.get(table) {
                Some(rows) => self.projected.insert(table.clone(), rows.clone()),
                None => self.projected.remove(table),
            };
        }
        for mutation in &self.pending {
            if tables.contains(&mutation.table) {
                apply_patch(&mut self.projected, mutation);
            }
        }
        self.dirty.extend(tables);
    }
}

/// JSON size of a mutation, as a push frame carries it.
pub(crate) fn mutation_bytes(mutation: &MutationEnvelope) -> usize {
    serde_json::to_vec(mutation).map_or(usize::MAX, |json| json.len())
}

/// Records after `since`, in ascending version order.
fn fresh_records(
    records: Vec<DeltaRecord>,
    page_version: u64,
    since: u64,
) -> Result<Vec<DeltaRecord>, SyncError> {
    if records.iter().any(|r| r.server_version > page_version) {
        return Err(SyncError::InvalidFrame(
            "record version beyond its page's version",
        ));
    }
    if records
        .iter()
        .any(|r| !r.deleted && !matches!(r.data, Value::Object(_)))
    {
        return Err(SyncError::InvalidFrame("record data is not an object"));
    }
    let mut fresh: Vec<DeltaRecord> = records
        .into_iter()
        .filter(|r| r.server_version > since)
        .collect();
    fresh.sort_by_key(|r| r.server_version);
    Ok(fresh)
}

/// Advances the replica clock past every record without a drift bound: the authority already
/// enforced it, and a replica whose own clock lags must still accept committed state.
fn observe_all(clock: &Hlc, records: &[DeltaRecord], now_ms: u64) -> Result<Hlc, SyncError> {
    records.iter().try_fold(clock.clone(), |clock, record| {
        clock.observe_remote(&record.hlc, now_ms, u64::MAX)
    })
}

fn set_record(tables: &mut Tables, record: DeltaRecord) {
    let rows = tables.entry(record.table).or_default();
    match record.data {
        Value::Object(fields) if !record.deleted => {
            rows.insert(record.row_id.into(), Arc::new(fields));
        }
        _ => {
            rows.remove(record.row_id.as_str());
        }
    }
}

fn apply_patch(tables: &mut Tables, mutation: &MutationEnvelope) {
    let rows = tables.entry(mutation.table.clone()).or_default();
    let Some(Value::Object(patch)) = &mutation.patch else {
        rows.remove(mutation.row_id.as_str());
        return;
    };
    let fields = rows.entry(mutation.row_id.as_str().into()).or_default();
    let fields = Arc::make_mut(fields);
    for (name, value) in patch {
        fields.insert(name.clone(), value.clone());
    }
}

/// Builds a snapshot that reuses unchanged rows of `prev`, or `prev` itself when nothing changed.
fn snapshot(rows: Option<&Table>, prev: Option<&Rows>) -> Rows {
    let old = prev.map_or(&[][..], |p| p);
    let empty = Table::new();
    let rows = rows.unwrap_or(&empty);
    let mut unchanged = prev.is_some() && old.len() == rows.len();
    let mut next = Vec::with_capacity(rows.len());
    for (index, (id, fields)) in rows.iter().enumerate() {
        // Both sides are sorted by id.
        let reused = old
            .binary_search_by(|row| row.id.cmp(id))
            .ok()
            .map(|at| &old[at])
            .filter(|row| Arc::ptr_eq(&row.fields, fields) || row.fields == *fields);
        let row = reused.map_or_else(
            || {
                Arc::new(Row {
                    id: Arc::clone(id),
                    fields: Arc::clone(fields),
                })
            },
            Arc::clone,
        );
        unchanged = unchanged && old.get(index).is_some_and(|o| Arc::ptr_eq(o, &row));
        next.push(row);
    }
    match prev {
        Some(prev) if unchanged => Arc::clone(prev),
        _ => next.into(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const AUTHORITY: &str = "authority-1";

    fn engine() -> SyncEngine {
        SyncEngine::new("c-test", 1).expect("engine")
    }

    fn fields(value: Value) -> Fields {
        match value {
            Value::Object(fields) => fields,
            other => panic!("not an object: {other}"),
        }
    }

    fn record(version: u64, table: &str, row_id: &str, data: Option<Value>) -> DeltaRecord {
        DeltaRecord {
            server_version: version,
            table: table.to_owned(),
            row_id: row_id.to_owned(),
            hlc: Hlc::new(1_000 + version, 0, 9),
            deleted: data.is_none(),
            data: data.unwrap_or_else(|| json!({})),
        }
    }

    fn page(version: u64, last_mutation_id: u64, records: Vec<DeltaRecord>) -> PullPage {
        PullPage {
            server_version: version,
            last_mutation_id,
            records,
            has_more: false,
            authority_id: AUTHORITY.to_owned(),
            compacted_through: 0,
            view_id: String::new(),
            clock: AuthorityClock {
                now_ms: 0,
                max_drift_ms: u64::MAX,
            },
        }
    }

    fn view(engine: &mut SyncEngine, table: &str) -> Value {
        engine
            .query(table)
            .iter()
            .map(|row| {
                let mut fields = row.fields().clone();
                fields.insert("id".to_owned(), json!(row.id()));
                Value::Object(fields)
            })
            .collect()
    }

    #[test]
    fn a_fast_clock_is_corrected_and_its_queue_restamped_in_order() {
        const HOUR: u64 = 3_600_000;
        let authority_now = 10_000_000;
        let clock = AuthorityClock {
            now_ms: authority_now,
            max_drift_ms: 60_000,
        };
        let mut engine = engine();
        for n in 0..3 {
            let patch = fields(json!({ "n": n }));
            engine
                .mutate("tasks", "a", Some(patch), authority_now + HOUR + n)
                .expect("mutate");
        }
        let answer = PullPage {
            clock,
            ..page(1, 0, vec![])
        };
        engine
            .rebase(answer.clone(), authority_now + HOUR)
            .expect("page");
        assert_eq!(engine.clock_skew_ms(), HOUR);
        let ceiling = authority_now + 60_000;
        let stamps: Vec<_> = engine.pending().iter().map(|m| m.hlc.clone()).collect();
        assert_eq!(stamps, [1, 2, 3].map(|n| Hlc::new(ceiling, n, 1)));

        // Later writes follow the authority's time, behind the restamped ones.
        let mut write = |at| {
            let patch = fields(json!({ "n": 9 }));
            let mutation = engine.mutate("tasks", "a", Some(patch), at);
            mutation.expect("mutate").hlc
        };
        assert_eq!(write(authority_now + HOUR + 5), Hlc::new(ceiling, 4, 1));
        let later = authority_now + HOUR + 70_000;
        assert_eq!(write(later), Hlc::new(authority_now + 70_000, 0, 1));

        // What the authority tolerates, network delay included, is left alone.
        engine.rebase(answer, authority_now + 30_000).expect("page");
        assert_eq!(engine.clock_skew_ms(), 0);
    }

    #[test]
    fn keeps_an_unacknowledged_mutation_over_the_authoritative_base() {
        let mut e = engine();
        e.mutate(
            "tasks",
            "t1",
            Some(fields(json!({"title": "Draft", "done": false}))),
            1_000,
        )
        .expect("m1");
        e.mutate("tasks", "t1", Some(fields(json!({"done": true}))), 1_001)
            .expect("m2");

        let normalized = json!({"title": "DRAFT", "done": false});
        let outcome = e
            .rebase(
                page(1, 1, vec![record(1, "tasks", "t1", Some(normalized))]),
                2_000,
            )
            .expect("rebase");
        assert_eq!(outcome, RebaseOutcome::Applied);
        assert_eq!(e.status().pending_count, 1);
        assert_eq!(e.status().last_rebase_lag_ms, 1_000);
        assert_eq!(
            view(&mut e, "tasks"),
            json!([{"id": "t1", "title": "DRAFT", "done": true}])
        );
    }

    #[test]
    fn partial_pages_retire_nothing_and_stale_pages_change_nothing() {
        let mut e = engine();
        e.mutate("tasks", "t1", Some(fields(json!({"n": 1}))), 1_000)
            .expect("mutate");
        let mut partial = page(1, 1, vec![record(1, "other", "o1", Some(json!({"n": 0})))]);
        partial.has_more = true;
        e.rebase(partial, 2_000).expect("partial");
        assert_eq!(e.status().pending_count, 1);

        e.rebase(
            page(3, 1, vec![record(3, "tasks", "t1", Some(json!({"n": 1})))]),
            2_000,
        )
        .expect("complete");
        assert_eq!(e.status().pending_count, 0);
        e.rebase(
            page(2, 0, vec![record(2, "tasks", "t1", Some(json!({"n": 9})))]),
            2_000,
        )
        .expect("stale");
        assert_eq!(view(&mut e, "tasks"), json!([{"id": "t1", "n": 1}]));
        assert_eq!(e.status().server_version, 3);
    }

    #[test]
    fn snapshots_keep_their_identity_until_visible_content_changes() {
        let mut e = engine();
        e.mutate("tasks", "t1", Some(fields(json!({"n": 1}))), 1_000)
            .expect("t1");
        e.mutate("tasks", "t2", Some(fields(json!({"n": 2}))), 1_001)
            .expect("t2");
        let first = e.query("tasks");
        let empty = e.query("labels");
        assert!(Arc::ptr_eq(&empty, &e.query("labels")));

        e.mutate("labels", "l1", Some(fields(json!({"n": 1}))), 1_002)
            .expect("l1");
        assert!(Arc::ptr_eq(&first, &e.query("tasks")));
        // The authority confirms what is already projected.
        let confirmed = vec![
            record(1, "tasks", "t1", Some(json!({"n": 1}))),
            record(2, "tasks", "t2", Some(json!({"n": 2}))),
            record(3, "labels", "l1", Some(json!({"n": 1}))),
        ];
        e.rebase(page(3, 3, confirmed), 2_000).expect("rebase");
        assert!(Arc::ptr_eq(&first, &e.query("tasks")));

        e.mutate("tasks", "t2", Some(fields(json!({"n": 3}))), 2_001)
            .expect("change");
        let second = e.query("tasks");
        assert!(!Arc::ptr_eq(&first, &second));
        assert!(
            Arc::ptr_eq(&first[0], &second[0]),
            "the unchanged row is shared"
        );
    }

    #[test]
    fn local_clocks_order_after_observed_authority_state() {
        let mut e = engine();
        let mut ahead = record(1, "tasks", "t1", Some(json!({"n": 1})));
        ahead.hlc = Hlc::new(900_000_000, 7, 9);
        e.rebase(page(1, 0, vec![ahead.clone()]), 1_000)
            .expect("rebase");
        let local = e
            .mutate("tasks", "t1", Some(fields(json!({"n": 2}))), 1_001)
            .expect("mutate");
        assert!(local.hlc > ahead.hlc);
    }

    #[test]
    fn a_new_authority_rebuilds_the_base_and_renumbers_the_queue() {
        let mut e = engine();
        e.mutate("tasks", "t1", Some(fields(json!({"n": 1}))), 1_000)
            .expect("t1");
        e.rebase(
            page(5, 1, vec![record(5, "tasks", "t1", Some(json!({"n": 1})))]),
            1_100,
        )
        .expect("old authority");
        let offline = e
            .mutate("tasks", "t2", Some(fields(json!({"n": 2}))), 1_200)
            .expect("t2");
        assert_eq!(offline.mutation_id, 2);

        let from_new = |version, last, records| PullPage {
            authority_id: "authority-2".to_owned(),
            ..page(version, last, records)
        };
        let outcome = e
            .rebase(from_new(9, 0, vec![]), 1_300)
            .expect("new authority");
        assert_eq!(outcome, RebaseOutcome::Resync);
        assert_eq!((e.pull_cursor(), e.pushable().len()), (0, 0));

        let mut first = from_new(1, 0, vec![record(1, "tasks", "x", Some(json!({"n": 0})))]);
        first.has_more = true;
        e.rebase(first, 1_400).expect("page 1");
        assert_eq!(e.pull_cursor(), 1);
        let old_view = json!([{"id": "t1", "n": 1}, {"id": "t2", "n": 2}]);
        assert_eq!(view(&mut e, "tasks"), old_view, "old base until complete");

        e.rebase(from_new(2, 0, vec![]), 1_500).expect("page 2");
        assert_eq!(
            view(&mut e, "tasks"),
            json!([{"id": "t2", "n": 2}, {"id": "x", "n": 0}])
        );
        assert_eq!(e.mutation_epoch(), 1);
        assert_eq!(e.pushable()[0].mutation_id, 1);
        assert_eq!(e.pushable()[0].hlc, offline.hlc);
    }

    #[test]
    fn a_passed_compaction_horizon_rebuilds_but_keeps_mutation_ids() {
        let mut e = engine();
        e.rebase(
            page(
                3,
                0,
                vec![record(3, "tasks", "gone", Some(json!({"n": 1})))],
            ),
            1_000,
        )
        .expect("seed");
        e.mutate("tasks", "t2", Some(fields(json!({"n": 2}))), 1_100)
            .expect("mutate");
        let compacted = |version, last| PullPage {
            compacted_through: 7,
            ..page(version, last, vec![])
        };
        assert_eq!(
            e.rebase(compacted(8, 0), 1_200).expect("horizon"),
            RebaseOutcome::Resync
        );
        assert_eq!(e.resyncing(), Some(ResyncReason::Compacted));
        assert_eq!(e.pushable().len(), 1, "pushes continue");
        e.rebase(compacted(8, 0), 1_300).expect("complete");
        assert_eq!(view(&mut e, "tasks"), json!([{"id": "t2", "n": 2}]));
        assert_eq!(e.mutation_epoch(), 0);
        // The replica now knows the horizon, so the same one does not restart it.
        assert_eq!(
            e.rebase(compacted(8, 1), 1_400).expect("again"),
            RebaseOutcome::Applied
        );
    }

    #[test]
    fn a_changed_view_rebuilds_the_base_and_keeps_the_queue() {
        let mut e = engine();
        let seed = vec![record(3, "tasks", "old", Some(json!({"n": 1})))];
        e.rebase(page(3, 0, seed), 1_000).expect("seed");
        e.mutate("tasks", "mine", Some(fields(json!({"n": 2}))), 1_100)
            .expect("mutate");
        let shape = Shape { tables: vec![] };
        e.set_shape(Some(shape.clone()));
        e.set_shape(Some(shape));
        assert_eq!(e.subscription_epoch(), 1);
        assert_eq!(e.resyncing(), Some(ResyncReason::View));
        assert_eq!((e.pull_cursor(), e.pushable().len()), (0, 1));

        let selected = |version, records| PullPage {
            view_id: "shaped".to_owned(),
            ..page(version, 0, records)
        };
        let new = vec![record(3, "tasks", "new", Some(json!({"n": 3})))];
        e.rebase(selected(4, new), 1_200).expect("rebuild");
        assert_eq!(
            view(&mut e, "tasks"),
            json!([{"id": "mine", "n": 2}, {"id": "new", "n": 3}])
        );
        assert_eq!(e.mutation_epoch(), 0);

        // The authority's side can change it too, as a policy does with new permissions.
        let outcome = e.rebase(page(5, 0, vec![]), 1_300).expect("other view");
        assert_eq!(outcome, RebaseOutcome::Resync);
    }

    #[test]
    fn an_authority_replaced_during_a_rebuild_renumbers_the_queue() {
        let mut e = engine();
        e.rebase(page(3, 4, vec![]), 1_000).expect("seed");
        e.mutate("tasks", "t", Some(fields(json!({"n": 1}))), 1_100)
            .expect("mutate");
        assert_eq!(e.pending()[0].mutation_id, 5);
        e.set_shape(Some(Shape { tables: vec![] }));
        let from_new = || PullPage {
            authority_id: "authority-2".to_owned(),
            ..page(1, 0, vec![])
        };
        assert_eq!(
            e.rebase(from_new(), 1_200).expect("page"),
            RebaseOutcome::Resync
        );
        assert_eq!(e.resyncing(), Some(ResyncReason::Authority));
        e.rebase(from_new(), 1_300).expect("rebuild");
        assert_eq!(e.pushable()[0].mutation_id, 1);
    }

    #[test]
    fn refuses_what_the_authority_would_reject_without_changing_state() {
        let mut e = engine();
        assert!(SyncEngine::new("", 1).is_err());
        assert!(e.mutate("", "t1", None, 1).is_err());
        assert!(
            e.mutate("tasks", "t1", Some(fields(json!({"tags": ["a"]}))), 1)
                .is_err()
        );
        let bad = page(1, 0, vec![record(2, "tasks", "t1", Some(json!({"n": 1})))]);
        assert!(e.rebase(bad, 1).is_err());
        assert_eq!(e.status().pending_count, 0);
        assert_eq!(e.authority_id(), None);
        assert!(e.query("tasks").is_empty());
    }

    #[test]
    fn random_identities_differ() {
        let a = SyncEngine::with_random_identity().expect("a");
        let b = SyncEngine::with_random_identity().expect("b");
        assert_eq!(a.client_id().len(), 32);
        assert_ne!(a.client_id(), b.client_id());
    }
}
