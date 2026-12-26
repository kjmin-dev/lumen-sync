import type { DurableObjectStorage } from '@cloudflare/workers-types';
import {
  type AuthoritativeDelta,
  type AuthorityClock,
  compareHlc,
  type HlcTimestamp,
  type MutationRejection,
  type PendingMutation,
  type PullBundle,
  type PushReceipt,
  type Shape,
} from '@lumen-sync/core';
import { DEFAULT_EDGE_CONFIG, DEFAULT_PUSH_LIMITS, type PushLimits } from './config.js';
import { EdgeAuthorityError } from './errors.js';
import {
  absentRowState,
  applyDelete,
  applyUpsert,
  contentViolation,
  generateAuthorityId,
  isRowDeleted,
  observeRemoteHlc,
  parseRowClocks,
  parseRowData,
  parseStoredHlc,
  rowHlc,
  type RowState,
  serializeRowClocks,
  utf8ByteLength,
  validatePush,
  visibleFields,
} from './lww.js';
import {
  ANONYMOUS,
  audienceOf,
  checkOwner,
  type ClientState,
  decide,
  type Departures,
  MAX_HIDDEN_SCANS,
  parseClient,
  parseDepartures,
  type Principal,
  recordDeparture,
  rejectionOf,
  serializeDepartures,
  serializeRejections,
  type SyncPolicy,
  validateShape,
  View,
} from './policy.js';

/** Schema version stored in `sync_meta.schema_version` (DO SQLite forbids `PRAGMA user_version`). */
export const SCHEMA_VERSION = 3;

/**
 * Schema 2 → 3: client ownership, stored rejections, and row visibility history. Every filtered
 * view starts from an empty base after the migration, so a row can only be held by a replica that
 * received it at its current version or later.
 */
export const MIGRATE_2_TO_3 = [
  'ALTER TABLE client_watermarks ADD COLUMN subject TEXT',
  'ALTER TABLE client_watermarks ADD COLUMN rejections_json TEXT',
  'ALTER TABLE sync_rows ADD COLUMN first_version INTEGER NOT NULL DEFAULT 0',
  'UPDATE sync_rows SET first_version = server_version',
  'ALTER TABLE sync_rows ADD COLUMN left_json TEXT',
] as const;

/**
 * Per-WebSocket state persisted in Cloudflare's WebSocket attachment (`serializeAttachment`) so
 * sessions survive Durable Object hibernation without keeping heap maps.
 */
export interface WsSessionAttachment {
  sessionId: string;
  clientId: string | null;
  cursor: number | null;
  deliveredMark: number | null;
  rooms: string[];
  /** Established at the upgrade, for the whole session. */
  principal: Principal;
  /** The rows the replica subscribed to. */
  shape: Shape | null;
}

export interface CompactionResult {
  readonly purged: number;
  readonly compactedThrough: number;
  readonly purgeFloor: HlcTimestamp | null;
}

export type SqlValue = string | number | null | ArrayBuffer;
export type SqlRow = Record<string, SqlValue>;

/**
 * Minimal synchronous SQLite storage contract satisfied by Cloudflare Durable Object SQLite
 * (`storage.sql` + `storage.transactionSync`) as well as local test adapters.
 */
export interface SyncSqlStorage {
  exec<T extends SqlRow>(query: string, ...bindings: unknown[]): T[];
  /** Like `exec` for a SELECT, reading rows only as they are taken. */
  iterate<T extends SqlRow>(query: string, ...bindings: unknown[]): Iterable<T>;
  transactionSync<T>(fn: () => T): T;
}

/** Wraps Cloudflare `DurableObjectStorage` (SQLite backend) as a `SyncSqlStorage`. */
export function fromDurableObjectStorage(storage: DurableObjectStorage): SyncSqlStorage {
  return {
    exec<T extends SqlRow>(query: string, ...bindings: unknown[]): T[] {
      return storage.sql.exec<T>(query, ...bindings).toArray();
    },
    iterate<T extends SqlRow>(query: string, ...bindings: unknown[]): Iterable<T> {
      return storage.sql.exec<T>(query, ...bindings);
    },
    transactionSync<T>(fn: () => T): T {
      return storage.transactionSync(fn);
    },
  };
}

export interface SqliteAuthorityOptions {
  readonly nodeId?: number;
  readonly maxDriftMs?: number;
  readonly limits?: PushLimits;
  readonly maxPullBytes?: number;
  /** Mutator hooks and read authorization; without one every caller may write and read all. */
  readonly policy?: SyncPolicy | null;
}

interface MetaRow extends SqlRow {
  schema_version: number;
  server_version: number;
  authority_id: string;
  compacted_through: number;
  purge_floor_json: string | null;
}

interface TableNameRow extends SqlRow {
  name: string;
}

interface WatermarkRow extends SqlRow {
  last_mutation_id: number;
  subject: string | null;
  rejections_json: string | null;
}

/** A row as the authority stores it. */
export interface StoredRowState {
  readonly state: RowState;
  /** Version that created the row; `null` before its first write. */
  readonly firstVersion: number | null;
  left: Departures;
}

interface StoredSyncRow extends SqlRow {
  data_json: string;
  clocks_json: string;
  first_version: number;
  left_json: string | null;
}

export interface PullQueryRow extends SqlRow {
  server_version: number;
  table_name: string;
  row_id: string;
  deleted: number;
  data_json: string;
  clocks_json: string;
  first_version: number;
  left_json: string | null;
}

interface TombstoneRow extends SqlRow {
  table_name: string;
  row_id: string;
  server_version: number;
  clocks_json: string;
}

const SCHEMA_STATEMENTS = [
  `CREATE TABLE sync_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    schema_version INTEGER NOT NULL,
    server_version INTEGER NOT NULL,
    authority_id TEXT NOT NULL,
    compacted_through INTEGER NOT NULL DEFAULT 0,
    purge_floor_json TEXT
  )`,
  `CREATE TABLE client_watermarks (
    client_id TEXT PRIMARY KEY,
    last_mutation_id INTEGER NOT NULL,
    subject TEXT,
    rejections_json TEXT
  )`,
  `CREATE TABLE sync_rows (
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
  )`,
  `CREATE INDEX idx_sync_rows_version ON sync_rows(server_version)`,
  `CREATE INDEX idx_sync_rows_tombstones ON sync_rows(committed_ms) WHERE deleted = 1`,
] as const;

export const PULL_ROWS = `SELECT server_version, table_name, row_id, deleted, data_json, clocks_json,
    first_version, left_json
  FROM sync_rows
  WHERE server_version > ?
  ORDER BY server_version ASC
  LIMIT ?`;

export const SELECT_CLIENT =
  'SELECT last_mutation_id, subject, rejections_json FROM client_watermarks WHERE client_id = ?';

export const UPSERT_CLIENT = `INSERT INTO client_watermarks
    (client_id, last_mutation_id, subject, rejections_json) VALUES (?, ?, ?, ?)
  ON CONFLICT(client_id) DO UPDATE SET
    last_mutation_id = excluded.last_mutation_id,
    subject = excluded.subject,
    rejections_json = excluded.rejections_json`;

export function clientBindings(
  clientId: string,
  client: ClientState,
): [string, number, string | null, string | null] {
  return [clientId, client.watermark, client.subject, serializeRejections(client.rejections)];
}

/** Rough size of a record on the wire besides its names and data. */
const ROW_OVERHEAD_BYTES = 128;

/**
 * The first `maxRows` of `rows`, cut short once they hold `maxBytes`. Always at least one row, so
 * every page makes progress.
 */
export function cutPage(
  rows: Iterable<PullQueryRow>,
  maxRows: number,
  maxBytes: number,
): { readonly rows: PullQueryRow[]; readonly hasMore: boolean } {
  const page: PullQueryRow[] = [];
  let bytes = 0;
  for (const row of rows) {
    const { table_name: table, row_id: rowId, data_json: data } = row;
    bytes +=
      utf8ByteLength(table) + utf8ByteLength(rowId) + utf8ByteLength(data) + ROW_OVERHEAD_BYTES;
    if (page.length > 0 && (page.length >= maxRows || bytes > maxBytes)) {
      return { rows: page, hasMore: true };
    }
    page.push(row);
  }
  return { rows: page, hasMore: false };
}

/** Stored rows as `view` presents them to a replica that has everything up to `sinceVersion`. */
export function visibleRecords(
  view: View,
  rows: readonly PullQueryRow[],
  sinceVersion: number,
): AuthoritativeDelta[] {
  const records: AuthoritativeDelta[] = [];
  for (const row of rows) {
    const table = String(row.table_name);
    const rowId = String(row.row_id);
    const hlc = rowHlc({ data: {}, clocks: parseRowClocks(table, rowId, String(row.clocks_json)) });
    if (!hlc) {
      throw new EdgeAuthorityError(500, 'corrupt_row', `${table}/${rowId} has no clock`);
    }
    const deleted = Number(row.deleted) !== 0;
    const fields = parseRowData(table, rowId, String(row.data_json));
    const visibility = view.judge(
      {
        table,
        rowId,
        deleted,
        fields,
        firstVersion: Number(row.first_version),
        left: parseDepartures(row.left_json),
      },
      sinceVersion,
    );
    if (visibility === 'hidden') continue;
    records.push({
      serverVersion: Number(row.server_version),
      table,
      rowId,
      hlc,
      deleted: visibility === 'removed',
      data: visibility === 'removed' ? {} : fields,
    });
  }
  return records;
}

/**
 * Checks the mutation, runs the policy, and, unless either refuses it, merges the mutation into `row`. `version` is the one the
 * row takes if it changes.
 */
export function applyMutation(
  policy: SyncPolicy | null,
  limits: PushLimits,
  principal: Principal,
  m: PendingMutation,
  row: StoredRowState,
  version: number,
): { readonly changed: boolean; readonly rejection: MutationRejection | null } {
  const { table, rowId } = m;
  const { state } = row;
  const violation = contentViolation(m, limits);
  if (violation !== null) {
    return { changed: false, rejection: rejectionOf(m, `invalid mutation: ${violation}`) };
  }
  const decision = decide(policy, principal, {
    table,
    rowId,
    patch: m.patch,
    current: visibleFields(state),
  });
  if (decision.action === 'reject') {
    return { changed: false, rejection: rejectionOf(m, decision.reason) };
  }
  const patch = decision.action === 'rewrite' ? decision.patch : m.patch;
  const before = audienceOf(policy, table, rowId, visibleFields(state));
  const changed = patch === null ? applyDelete(state, m.hlc) : applyUpsert(state, patch, m.hlc);
  if (changed) {
    const after = audienceOf(policy, table, rowId, visibleFields(state));
    row.left = recordDeparture(row.left, before, after, version);
  }
  return { changed, rejection: null };
}

/**
 * Synchronous SQLite authority engine matching `lumen_sync_core::SqliteAuthorityEngine`. Runs
 * inside a Cloudflare Durable Object's SQLite storage (or any `SyncSqlStorage` adapter).
 */
export class SqliteAuthority {
  /** Whether `storage` holds an authority already. Reads only: an empty storage stays empty. */
  static exists(storage: SyncSqlStorage): boolean {
    const found = storage.exec<TableNameRow>(
      "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'sync_meta'",
    );
    return found.length > 0;
  }

  private readonly storage: SyncSqlStorage;
  private readonly maxDriftMs: number;
  private readonly limits: PushLimits;
  private readonly maxPullBytes: number;
  private readonly policy: SyncPolicy | null;
  private clock: HlcTimestamp;
  private cachedAuthorityId: string;

  constructor(storage: SyncSqlStorage, options: SqliteAuthorityOptions = {}) {
    this.storage = storage;
    const nodeId = options.nodeId ?? 1;
    this.maxDriftMs = options.maxDriftMs ?? 60_000;
    this.limits = options.limits ?? DEFAULT_PUSH_LIMITS;
    this.maxPullBytes = options.maxPullBytes ?? DEFAULT_EDGE_CONFIG.maxPullBytes;
    this.policy = options.policy ?? null;
    this.clock = { wallMs: 0, logical: 0, nodeId };
    this.cachedAuthorityId = this.initSchema();
  }

  authorityId(): string {
    return this.cachedAuthorityId;
  }

  currentVersion(): number {
    const row = this.readMeta();
    return Number(row.server_version);
  }

  compactedThrough(): number {
    const row = this.readMeta();
    return Number(row.compacted_through);
  }

  clientWatermark(clientId: string): number {
    return this.readClient(clientId).watermark;
  }

  hasTombstones(): boolean {
    const rows = this.storage.exec<SqlRow>(
      'SELECT 1 AS present FROM sync_rows WHERE deleted = 1 LIMIT 1',
    );
    return rows.length > 0;
  }

  rotateAuthorityId(): string {
    const nextId = generateAuthorityId();
    this.storage.transactionSync(() => {
      this.storage.exec('UPDATE sync_meta SET authority_id = ? WHERE id = 1', nextId);
    });
    this.cachedAuthorityId = nextId;
    return nextId;
  }

  verifyAuthority(expected: string | null): void {
    if (expected !== null && expected !== this.cachedAuthorityId) {
      throw new EdgeAuthorityError(
        409,
        'authority_mismatch',
        `push addressed to authority \`${expected}\`, but this is authority \`${this.cachedAuthorityId}\`; the replica must resynchronize`,
      );
    }
  }

  /**
   * Applies a batch of client mutations atomically inside `transactionSync`, enforcing contiguous
   * per-client watermarks, bounded HLC drift, and field-level LWW with delete tombstones.
   * Any error rolls back all row, watermark, version, and authority clock changes.
   *
   * A mutation the policy rejects is consumed: it changes no row but advances the watermark, so
   * the replica retires it and the mutations queued behind it go through. The first identified
   * principal to push for a client id owns it from then on.
   */
  applyPush(
    clientId: string,
    mutations: readonly PendingMutation[],
    authorityId: string | null,
    physicalNowMs = Date.now(),
    principal: Principal = ANONYMOUS,
  ): PushReceipt {
    this.verifyAuthority(authorityId);
    validatePush(clientId, mutations, this.limits);

    const outcome = this.storage.transactionSync(() => {
      const meta = this.readMeta();
      const initialVersion = Number(meta.server_version);
      const client = this.readClient(clientId);
      checkOwner(client, principal, clientId);
      const claimed = client.subject === null && principal.subject !== null;
      client.subject = principal.subject;
      const initialWatermark = client.watermark;
      const purgeFloor =
        meta.purge_floor_json !== null
          ? parseStoredHlc('sync_meta', 'purge_floor', meta.purge_floor_json)
          : null;

      const rejections: MutationRejection[] = [];
      let serverVersion = initialVersion;
      let nextClock = this.clock;
      let appliedCount = 0;
      let deduplicatedCount = 0;

      for (const m of mutations) {
        if (m.mutationId <= client.watermark) {
          deduplicatedCount += 1;
          if (m.mutationId <= initialWatermark) {
            const earlier = client.rejections.find((r) => r.mutationId === m.mutationId);
            if (earlier) rejections.push(earlier);
          }
          continue;
        }
        if (m.mutationId !== client.watermark + 1) {
          throw new EdgeAuthorityError(
            422,
            'mutation_gap',
            `mutation gap for client \`${clientId}\`: expected mutation_id ${client.watermark + 1}, received ${m.mutationId}`,
          );
        }
        nextClock = observeRemoteHlc(nextClock, m.hlc, physicalNowMs, this.maxDriftMs);

        client.watermark = m.mutationId;

        const row = this.readRow(m.table, m.rowId) ?? {
          state: absentRowState(purgeFloor),
          firstVersion: null,
          left: {},
        };
        const merged = applyMutation(
          this.policy,
          this.limits,
          principal,
          m,
          row,
          serverVersion + 1,
        );
        if (merged.rejection) {
          client.rejections.push(merged.rejection);
          rejections.push(merged.rejection);
          continue;
        }
        if (merged.changed) {
          serverVersion += 1;
          this.writeRow(m.table, m.rowId, serverVersion, physicalNowMs, row);
        }
        appliedCount += 1;
      }

      if (client.watermark !== initialWatermark || claimed) {
        this.storage.exec(UPSERT_CLIENT, ...clientBindings(clientId, client));
      }
      if (serverVersion !== initialVersion) {
        this.storage.exec('UPDATE sync_meta SET server_version = ? WHERE id = 1', serverVersion);
      }

      return {
        receipt: {
          serverVersion,
          lastMutationId: client.watermark,
          appliedCount,
          deduplicatedCount,
          rejections,
        },
        nextClock,
      };
    });

    this.clock = outcome.nextClock;
    return outcome.receipt;
  }

  /**
   * Reads one consistent page of at most `limit` rows and about `maxPullBytes` changed after `sinceVersion`. Only rows
   * `principal` may read and `shape` selects are included; a row that stopped being one of them
   * is included as deleted, without data. A page can be partial and hold no records when
   * everything it scanned was hidden.
   */
  pull(
    clientId: string,
    sinceVersion: number,
    limit: number,
    shape: Shape | null = null,
    principal: Principal = ANONYMOUS,
    physicalNowMs = Date.now(),
  ): PullBundle & { readonly clock: AuthorityClock } {
    validateShape(shape, this.limits);
    const view = new View(this.policy, principal, shape);
    return this.storage.transactionSync(() => {
      const meta = this.readMeta();
      const current = Number(meta.server_version);
      if (sinceVersion > current) {
        throw new EdgeAuthorityError(
          409,
          'version_ahead',
          `pull since version ${sinceVersion} is ahead of the authority (server_version ${current}); the replica belongs to a different or reset authority`,
        );
      }
      const client = this.readClient(clientId);
      checkOwner(client, principal, clientId);
      const compactedThrough = Number(meta.compacted_through);
      const pageLimit = Math.max(1, limit);

      let serverVersion = sinceVersion;
      let hasMore = true;
      const records: AuthoritativeDelta[] = [];
      for (let scan = 0; scan < MAX_HIDDEN_SCANS && hasMore && records.length === 0; scan += 1) {
        const stored = this.storage.iterate<PullQueryRow>(PULL_ROWS, serverVersion, pageLimit + 1);
        const page = cutPage(stored, pageLimit, this.maxPullBytes);
        ({ hasMore } = page);
        const last = page.rows.at(-1);
        serverVersion = hasMore && last ? Number(last.server_version) : current;
        records.push(...visibleRecords(view, page.rows, sinceVersion));
      }

      return {
        serverVersion,
        lastMutationId: client.watermark,
        records,
        hasMore,
        authorityId: String(meta.authority_id),
        compactedThrough,
        viewId: view.id,
        clock: { nowMs: physicalNowMs, maxDriftMs: this.maxDriftMs },
      };
    });
  }

  /**
   * Purges tombstones committed before `committedBeforeMs` and raises `compacted_through` and the
   * purge floor atomically inside one transaction.
   */
  compactTombstones(committedBeforeMs: number): CompactionResult {
    return this.storage.transactionSync(() => {
      const meta = this.readMeta();
      let horizon = Number(meta.compacted_through);
      let floor =
        meta.purge_floor_json !== null
          ? parseStoredHlc('sync_meta', 'purge_floor', meta.purge_floor_json)
          : null;

      const tombstones = this.storage.exec<TombstoneRow>(
        `SELECT table_name, row_id, server_version, clocks_json
         FROM sync_rows
         WHERE deleted = 1 AND committed_ms < ?`,
        committedBeforeMs,
      );

      let purged = 0;
      for (const row of tombstones) {
        const table = String(row.table_name);
        const rowId = String(row.row_id);
        const clocks = parseRowClocks(table, rowId, String(row.clocks_json));
        const hlc = rowHlc({ data: {}, clocks });
        if (hlc && (!floor || compareHlc(hlc, floor) > 0)) {
          floor = hlc;
        }
        horizon = Math.max(horizon, Number(row.server_version));
        purged += 1;
      }

      if (purged > 0) {
        this.storage.exec(
          'DELETE FROM sync_rows WHERE deleted = 1 AND committed_ms < ?',
          committedBeforeMs,
        );
        this.storage.exec(
          'UPDATE sync_meta SET compacted_through = ?, purge_floor_json = ? WHERE id = 1',
          horizon,
          floor ? JSON.stringify(floor) : null,
        );
      }

      return { purged, compactedThrough: horizon, purgeFloor: floor };
    });
  }

  private initSchema(): string {
    return this.storage.transactionSync(() => {
      const existing = this.storage.exec<TableNameRow>(
        `SELECT name FROM sqlite_master
         WHERE type = 'table' AND name IN ('sync_meta', 'client_watermarks', 'sync_rows')`,
      );
      const names = new Set(existing.map((r) => String(r.name)));
      if (!names.has('sync_meta')) {
        if (names.size > 0) {
          throw new EdgeAuthorityError(
            500,
            'unsupported_schema',
            `unsupported authority schema version 0 (expected ${SCHEMA_VERSION})`,
          );
        }
        for (const stmt of SCHEMA_STATEMENTS) {
          this.storage.exec(stmt);
        }
        const authorityId = generateAuthorityId();
        this.storage.exec(
          `INSERT INTO sync_meta
             (id, schema_version, server_version, authority_id, compacted_through, purge_floor_json)
           VALUES (1, ?, 0, ?, 0, NULL)`,
          SCHEMA_VERSION,
          authorityId,
        );
        return authorityId;
      }
      const meta = this.readMeta();
      const found = Number(meta.schema_version);
      if (found === 2) {
        for (const stmt of MIGRATE_2_TO_3) this.storage.exec(stmt);
        this.storage.exec('UPDATE sync_meta SET schema_version = ? WHERE id = 1', SCHEMA_VERSION);
      } else if (found !== SCHEMA_VERSION) {
        throw new EdgeAuthorityError(
          500,
          'unsupported_schema',
          `unsupported authority schema version ${found} (expected ${SCHEMA_VERSION})`,
        );
      }
      return String(meta.authority_id);
    });
  }

  private readMeta(): MetaRow {
    const rows = this.storage.exec<MetaRow>(
      `SELECT schema_version, server_version, authority_id, compacted_through, purge_floor_json
       FROM sync_meta WHERE id = 1`,
    );
    const meta = rows[0];
    if (!meta) {
      throw new EdgeAuthorityError(500, 'storage', 'sync_meta row is missing');
    }
    return meta;
  }

  private readClient(clientId: string): ClientState {
    return parseClient(this.storage.exec<WatermarkRow>(SELECT_CLIENT, clientId)[0]);
  }

  private readRow(table: string, rowId: string): StoredRowState | null {
    const rows = this.storage.exec<StoredSyncRow>(
      `SELECT data_json, clocks_json, first_version, left_json
       FROM sync_rows WHERE table_name = ? AND row_id = ?`,
      table,
      rowId,
    );
    const row = rows[0];
    if (!row) return null;
    return {
      state: {
        data: parseRowData(table, rowId, String(row.data_json)),
        clocks: parseRowClocks(table, rowId, String(row.clocks_json)),
      },
      firstVersion: Number(row.first_version),
      left: parseDepartures(row.left_json),
    };
  }

  private writeRow(
    table: string,
    rowId: string,
    serverVersion: number,
    committedMs: number,
    row: StoredRowState,
  ): void {
    this.storage.exec(
      `INSERT INTO sync_rows
         (table_name, row_id, server_version, deleted, data_json, clocks_json, committed_ms,
          first_version, left_json)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(table_name, row_id) DO UPDATE SET
         server_version = excluded.server_version,
         deleted = excluded.deleted,
         data_json = excluded.data_json,
         clocks_json = excluded.clocks_json,
         committed_ms = excluded.committed_ms,
         left_json = excluded.left_json`,
      table,
      rowId,
      serverVersion,
      isRowDeleted(row.state) ? 1 : 0,
      JSON.stringify(row.state.data),
      serializeRowClocks(row.state.clocks),
      committedMs,
      row.firstVersion ?? serverVersion,
      serializeDepartures(row.left),
    );
  }
}
