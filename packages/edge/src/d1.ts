import type { D1Database, D1PreparedStatement } from '@cloudflare/workers-types';
import {
  type AuthoritativeDelta,
  compareHlc,
  type HlcTimestamp,
  type PendingMutation,
  type PullBundle,
  type PushReceipt,
  type SyncTransport,
} from '@lumen-sync/core';
import { type CompactionResult, SCHEMA_VERSION } from './authority.js';
import { DEFAULT_PUSH_LIMITS, type PushLimits } from './config.js';
import { EdgeAuthorityError } from './errors.js';
import {
  absentRowState,
  applyDelete,
  applyUpsert,
  generateAuthorityId,
  isRowDeleted,
  observeRemoteHlc,
  parseRowClocks,
  parseRowData,
  parseStoredHlc,
  rowHlc,
  type RowState,
  serializeRowClocks,
  validatePush,
} from './lww.js';

/** Max `(table_name, row_id)` pairs per SELECT statement (90 params, under D1's 100-param limit). */
const READ_KEYS_PER_STMT = 45;
/** Max rows per multi-row UPSERT statement (70 params, under D1's 100-param limit). */
const WRITE_ROWS_PER_STMT = 10;
/** Bounded retries when concurrent Worker isolates race on `sync_meta.commit_seq`. */
const MAX_CAS_ATTEMPTS = 16;

export interface D1AuthorityOptions {
  readonly nodeId?: number;
  readonly maxDriftMs?: number;
  readonly maxPullRecords?: number;
  readonly limits?: PushLimits;
}

interface D1MetaRow {
  schema_version: number;
  server_version: number;
  authority_id: string;
  compacted_through: number;
  purge_floor_json: string | null;
  commit_seq: number;
}

interface D1WatermarkRow {
  last_mutation_id: number;
}

interface D1StoredRow {
  table_name: string;
  row_id: string;
  data_json: string;
  clocks_json: string;
}

interface D1PullRow {
  server_version: number;
  table_name: string;
  row_id: string;
  deleted: number;
  data_json: string;
  clocks_json: string;
}

interface D1TombstoneRow {
  table_name: string;
  row_id: string;
  server_version: number;
  clocks_json: string;
}

interface PendingWrite {
  readonly table: string;
  readonly rowId: string;
  readonly serverVersion: number;
  readonly committedMs: number;
  readonly row: RowState;
}

function rowKey(table: string, rowId: string): string {
  return `${table}\0${rowId}`;
}

function isCasConflict(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  const msg = error.message;
  return msg.includes('NOT NULL constraint failed') && msg.includes('commit_seq');
}

function groupByChunk<T>(items: readonly T[], size: number): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    out.push(items.slice(i, i + size));
  }
  return out;
}

/**
 * Stateless Cloudflare D1 authority host implementing `SyncTransport`.
 *
 * D1 does not expose interactive transactions across JS awaits; instead, `db.batch()` executes
 * all statements in one atomic SQLite transaction. `D1Authority` achieves strictly serializable
 * commits across concurrent Worker isolates using:
 *
 * 1. A single `db.batch()` read snapshot (`sync_meta`, `client_watermarks`, and touched rows).
 * 2. In-memory validation, HLC drift enforcement, and field-level LWW computation.
 * 3. A single atomic `db.batch()` write guarded by a NOT NULL compare-and-swap on
 *    `sync_meta.commit_seq` (`CASE WHEN commit_seq = ? THEN ? ELSE NULL END`). Any concurrent
 *    commit triggers a constraint rollback of the entire batch and a clean retry.
 */
export class D1Authority implements SyncTransport {
  private readonly db: D1Database;
  private readonly maxDriftMs: number;
  private readonly maxPullRecords: number;
  private readonly limits: PushLimits;
  private clock: HlcTimestamp;
  private schemaReady = false;

  constructor(db: D1Database, options: D1AuthorityOptions = {}) {
    this.db = db;
    const nodeId = options.nodeId ?? 1;
    this.maxDriftMs = options.maxDriftMs ?? 60_000;
    this.maxPullRecords = Math.max(1, options.maxPullRecords ?? 1_000);
    this.limits = options.limits ?? DEFAULT_PUSH_LIMITS;
    this.clock = { wallMs: 0, logical: 0, nodeId };
  }

  async ensureSchema(): Promise<void> {
    if (this.schemaReady) return;
    const initialAuthorityId = generateAuthorityId();
    await this.db.batch([
      this.db.prepare(
        `CREATE TABLE IF NOT EXISTS sync_meta (
          id INTEGER PRIMARY KEY CHECK (id = 1),
          schema_version INTEGER NOT NULL,
          server_version INTEGER NOT NULL,
          authority_id TEXT NOT NULL,
          compacted_through INTEGER NOT NULL DEFAULT 0,
          purge_floor_json TEXT,
          commit_seq INTEGER NOT NULL DEFAULT 0
        )`,
      ),
      this.db
        .prepare(
          `INSERT OR IGNORE INTO sync_meta
             (id, schema_version, server_version, authority_id, compacted_through, purge_floor_json, commit_seq)
           VALUES (1, ?, 0, ?, 0, NULL, 0)`,
        )
        .bind(SCHEMA_VERSION, initialAuthorityId),
      this.db.prepare(
        `CREATE TABLE IF NOT EXISTS client_watermarks (
          client_id TEXT PRIMARY KEY,
          last_mutation_id INTEGER NOT NULL
        )`,
      ),
      this.db.prepare(
        `CREATE TABLE IF NOT EXISTS sync_rows (
          table_name TEXT NOT NULL,
          row_id TEXT NOT NULL,
          server_version INTEGER NOT NULL,
          deleted INTEGER NOT NULL,
          data_json TEXT NOT NULL,
          clocks_json TEXT NOT NULL,
          committed_ms INTEGER NOT NULL,
          PRIMARY KEY (table_name, row_id)
        )`,
      ),
      this.db.prepare(
        'CREATE INDEX IF NOT EXISTS idx_sync_rows_version ON sync_rows(server_version)',
      ),
      this.db.prepare(
        'CREATE INDEX IF NOT EXISTS idx_sync_rows_tombstones ON sync_rows(committed_ms) WHERE deleted = 1',
      ),
    ]);
    const meta = await this.readMeta();
    if (Number(meta.schema_version) !== SCHEMA_VERSION) {
      throw new EdgeAuthorityError(
        500,
        'unsupported_schema',
        `unsupported authority schema version ${meta.schema_version} (expected ${SCHEMA_VERSION})`,
      );
    }
    this.schemaReady = true;
  }

  async authorityId(): Promise<string> {
    await this.ensureSchema();
    const meta = await this.readMeta();
    return String(meta.authority_id);
  }

  async currentVersion(): Promise<number> {
    await this.ensureSchema();
    const meta = await this.readMeta();
    return Number(meta.server_version);
  }

  async compactedThrough(): Promise<number> {
    await this.ensureSchema();
    const meta = await this.readMeta();
    return Number(meta.compacted_through);
  }

  async rotateAuthorityId(): Promise<string> {
    await this.ensureSchema();
    const nextId = generateAuthorityId();
    const attempt = async (tries: number): Promise<string> => {
      const meta = await this.readMeta();
      const seq = Number(meta.commit_seq);
      try {
        await this.db.batch([
          this.db
            .prepare(
              `UPDATE sync_meta
               SET commit_seq = CASE WHEN commit_seq = ? THEN ? ELSE NULL END,
                   authority_id = ?
               WHERE id = 1`,
            )
            .bind(seq, seq + 1, nextId),
        ]);
        return nextId;
      } catch (error: unknown) {
        if (isCasConflict(error) && tries + 1 < MAX_CAS_ATTEMPTS) {
          return attempt(tries + 1);
        }
        throw error;
      }
    };
    return attempt(0);
  }

  async push(
    clientId: string,
    mutations: readonly PendingMutation[],
    authorityId: string | null,
    physicalNowMs = Date.now(),
  ): Promise<PushReceipt> {
    await this.ensureSchema();
    validatePush(clientId, mutations, this.limits);

    const uniqueKeys = new Map<string, readonly [string, string]>();
    for (const m of mutations) {
      const key = rowKey(m.table, m.rowId);
      if (!uniqueKeys.has(key)) uniqueKeys.set(key, [m.table, m.rowId]);
    }
    const keyList = [...uniqueKeys.values()];

    const attempt = async (tries: number): Promise<PushReceipt> => {
      // 1. Single-batch snapshot read of meta, watermark, and touched rows.
      const readStmts: D1PreparedStatement[] = [
        this.db.prepare(
          `SELECT schema_version, server_version, authority_id, compacted_through, purge_floor_json, commit_seq
           FROM sync_meta WHERE id = 1`,
        ),
        this.db
          .prepare('SELECT last_mutation_id FROM client_watermarks WHERE client_id = ?')
          .bind(clientId),
      ];
      for (const chunk of groupByChunk(keyList, READ_KEYS_PER_STMT)) {
        const where = chunk.map(() => '(table_name = ? AND row_id = ?)').join(' OR ');
        const params: string[] = [];
        for (const [table, rowId] of chunk) {
          params.push(table, rowId);
        }
        readStmts.push(
          this.db
            .prepare(
              `SELECT table_name, row_id, data_json, clocks_json FROM sync_rows WHERE ${where}`,
            )
            .bind(...params),
        );
      }

      const readResults = await this.db.batch(readStmts);
      const meta = (readResults[0]?.results as D1MetaRow[] | undefined)?.[0];
      if (!meta) {
        throw new EdgeAuthorityError(500, 'storage', 'sync_meta row is missing');
      }
      const actualAuthorityId = String(meta.authority_id);
      if (authorityId !== null && authorityId !== actualAuthorityId) {
        throw new EdgeAuthorityError(
          409,
          'authority_mismatch',
          `push addressed to authority \`${authorityId}\`, but this is authority \`${actualAuthorityId}\`; the replica must resynchronize`,
        );
      }

      const watermarkRow = (readResults[1]?.results as D1WatermarkRow[] | undefined)?.[0];
      const initialWatermark = watermarkRow ? Number(watermarkRow.last_mutation_id) : 0;
      const initialVersion = Number(meta.server_version);
      const initialSeq = Number(meta.commit_seq);
      const purgeFloor =
        meta.purge_floor_json !== null
          ? parseStoredHlc('sync_meta', 'purge_floor', meta.purge_floor_json)
          : null;

      const rows = new Map<string, RowState>();
      for (let i = 2; i < readResults.length; i += 1) {
        const batchRows = (readResults[i]?.results as D1StoredRow[] | undefined) ?? [];
        for (const r of batchRows) {
          const table = String(r.table_name);
          const rowId = String(r.row_id);
          rows.set(rowKey(table, rowId), {
            data: parseRowData(table, rowId, String(r.data_json)),
            clocks: parseRowClocks(table, rowId, String(r.clocks_json)),
          });
        }
      }

      // 2. Deterministic in-memory merge & validation.
      let lastSeen = initialWatermark;
      let serverVersion = initialVersion;
      let nextClock = this.clock;
      let appliedCount = 0;
      let deduplicatedCount = 0;
      const dirty = new Map<string, PendingWrite>();

      for (const m of mutations) {
        if (m.mutationId <= lastSeen) {
          deduplicatedCount += 1;
          continue;
        }
        if (m.mutationId !== lastSeen + 1) {
          throw new EdgeAuthorityError(
            422,
            'mutation_gap',
            `mutation gap for client \`${clientId}\`: expected mutation_id ${lastSeen + 1}, received ${m.mutationId}`,
          );
        }
        nextClock = observeRemoteHlc(nextClock, m.hlc, physicalNowMs, this.maxDriftMs);

        const key = rowKey(m.table, m.rowId);
        let state = rows.get(key);
        if (!state) {
          state = absentRowState(purgeFloor);
          rows.set(key, state);
        }
        const changed =
          m.patch === null ? applyDelete(state, m.hlc) : applyUpsert(state, m.patch, m.hlc);
        if (changed) {
          serverVersion += 1;
          dirty.set(key, {
            table: m.table,
            rowId: m.rowId,
            serverVersion,
            committedMs: physicalNowMs,
            row: state,
          });
        }
        lastSeen = m.mutationId;
        appliedCount += 1;
      }

      const receipt: PushReceipt = {
        serverVersion,
        lastMutationId: lastSeen,
        appliedCount,
        deduplicatedCount,
      };
      if (lastSeen === initialWatermark && serverVersion === initialVersion) {
        this.clock = nextClock;
        return receipt;
      }

      // 3. Atomic CAS write batch.
      const writeStmts: D1PreparedStatement[] = [
        this.db
          .prepare(
            `UPDATE sync_meta
             SET commit_seq = CASE WHEN commit_seq = ? THEN ? ELSE NULL END,
                 server_version = ?
             WHERE id = 1`,
          )
          .bind(initialSeq, initialSeq + 1, serverVersion),
      ];
      if (lastSeen !== initialWatermark) {
        writeStmts.push(
          this.db
            .prepare(
              `INSERT INTO client_watermarks (client_id, last_mutation_id) VALUES (?, ?)
               ON CONFLICT(client_id) DO UPDATE SET last_mutation_id = excluded.last_mutation_id`,
            )
            .bind(clientId, lastSeen),
        );
      }
      for (const chunk of groupByChunk([...dirty.values()], WRITE_ROWS_PER_STMT)) {
        const placeholders = chunk.map(() => '(?, ?, ?, ?, ?, ?, ?)').join(', ');
        const params: unknown[] = [];
        for (const item of chunk) {
          params.push(
            item.table,
            item.rowId,
            item.serverVersion,
            isRowDeleted(item.row) ? 1 : 0,
            JSON.stringify(item.row.data),
            serializeRowClocks(item.row.clocks),
            item.committedMs,
          );
        }
        writeStmts.push(
          this.db
            .prepare(
              `INSERT INTO sync_rows
                 (table_name, row_id, server_version, deleted, data_json, clocks_json, committed_ms)
               VALUES ${placeholders}
               ON CONFLICT(table_name, row_id) DO UPDATE SET
                 server_version = excluded.server_version,
                 deleted = excluded.deleted,
                 data_json = excluded.data_json,
                 clocks_json = excluded.clocks_json,
                 committed_ms = excluded.committed_ms`,
            )
            .bind(...params),
        );
      }

      try {
        await this.db.batch(writeStmts);
      } catch (error: unknown) {
        if (isCasConflict(error) && tries + 1 < MAX_CAS_ATTEMPTS) {
          return attempt(tries + 1);
        }
        throw error;
      }
      this.clock = nextClock;
      return receipt;
    };

    return attempt(0);
  }

  async pull(
    clientId: string,
    sinceVersion: number,
    limit = this.maxPullRecords,
  ): Promise<PullBundle> {
    await this.ensureSchema();
    const pageLimit = Math.max(1, limit);
    const results = await this.db.batch([
      this.db.prepare(
        `SELECT schema_version, server_version, authority_id, compacted_through, purge_floor_json, commit_seq
         FROM sync_meta WHERE id = 1`,
      ),
      this.db
        .prepare('SELECT last_mutation_id FROM client_watermarks WHERE client_id = ?')
        .bind(clientId),
      this.db
        .prepare(
          `SELECT server_version, table_name, row_id, deleted, data_json, clocks_json
           FROM sync_rows
           WHERE server_version > ?
           ORDER BY server_version ASC
           LIMIT ?`,
        )
        .bind(sinceVersion, pageLimit + 1),
    ]);

    const meta = (results[0]?.results as D1MetaRow[] | undefined)?.[0];
    if (!meta) {
      throw new EdgeAuthorityError(500, 'storage', 'sync_meta row is missing');
    }
    const current = Number(meta.server_version);
    if (sinceVersion > current) {
      throw new EdgeAuthorityError(
        409,
        'version_ahead',
        `pull since version ${sinceVersion} is ahead of the authority (server_version ${current}); the replica belongs to a different or reset authority`,
      );
    }
    const watermarkRow = (results[1]?.results as D1WatermarkRow[] | undefined)?.[0];
    const lastMutationId = watermarkRow ? Number(watermarkRow.last_mutation_id) : 0;
    const rows = (results[2]?.results as D1PullRow[] | undefined) ?? [];

    const hasMore = rows.length > pageLimit;
    const sliced = hasMore ? rows.slice(0, pageLimit) : rows;
    const records: AuthoritativeDelta[] = sliced.map((row) => {
      const table = String(row.table_name);
      const rowId = String(row.row_id);
      const clocks = parseRowClocks(table, rowId, String(row.clocks_json));
      const hlc = rowHlc({ data: {}, clocks });
      if (!hlc) {
        throw new EdgeAuthorityError(500, 'corrupt_row', `${table}/${rowId} has no clock`);
      }
      return {
        serverVersion: Number(row.server_version),
        table,
        rowId,
        hlc,
        deleted: Number(row.deleted) !== 0,
        data: parseRowData(table, rowId, String(row.data_json)),
      };
    });

    const lastRecord = records.at(-1);
    return {
      serverVersion: hasMore && lastRecord ? lastRecord.serverVersion : current,
      lastMutationId,
      records,
      hasMore,
      authorityId: String(meta.authority_id),
      compactedThrough: Number(meta.compacted_through),
    };
  }

  async compactTombstones(committedBeforeMs: number): Promise<CompactionResult> {
    await this.ensureSchema();
    const attempt = async (tries: number): Promise<CompactionResult> => {
      const results = await this.db.batch([
        this.db.prepare(
          `SELECT schema_version, server_version, authority_id, compacted_through, purge_floor_json, commit_seq
           FROM sync_meta WHERE id = 1`,
        ),
        this.db
          .prepare(
            `SELECT table_name, row_id, server_version, clocks_json
             FROM sync_rows
             WHERE deleted = 1 AND committed_ms < ?`,
          )
          .bind(committedBeforeMs),
      ]);
      const meta = (results[0]?.results as D1MetaRow[] | undefined)?.[0];
      if (!meta) {
        throw new EdgeAuthorityError(500, 'storage', 'sync_meta row is missing');
      }
      const seq = Number(meta.commit_seq);
      let horizon = Number(meta.compacted_through);
      let floor =
        meta.purge_floor_json !== null
          ? parseStoredHlc('sync_meta', 'purge_floor', meta.purge_floor_json)
          : null;
      const tombstones = (results[1]?.results as D1TombstoneRow[] | undefined) ?? [];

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

      if (purged === 0) {
        return { purged: 0, compactedThrough: horizon, purgeFloor: floor };
      }

      try {
        await this.db.batch([
          this.db
            .prepare(
              `UPDATE sync_meta
               SET commit_seq = CASE WHEN commit_seq = ? THEN ? ELSE NULL END,
                   compacted_through = ?,
                   purge_floor_json = ?
               WHERE id = 1`,
            )
            .bind(seq, seq + 1, horizon, floor ? JSON.stringify(floor) : null),
          this.db
            .prepare('DELETE FROM sync_rows WHERE deleted = 1 AND committed_ms < ?')
            .bind(committedBeforeMs),
        ]);
        return { purged, compactedThrough: horizon, purgeFloor: floor };
      } catch (error: unknown) {
        if (isCasConflict(error) && tries + 1 < MAX_CAS_ATTEMPTS) {
          return attempt(tries + 1);
        }
        throw error;
      }
    };
    return attempt(0);
  }

  private async readMeta(): Promise<D1MetaRow> {
    const meta = await this.db
      .prepare(
        `SELECT schema_version, server_version, authority_id, compacted_through, purge_floor_json, commit_seq
         FROM sync_meta WHERE id = 1`,
      )
      .first<D1MetaRow>();
    if (!meta) {
      throw new EdgeAuthorityError(500, 'storage', 'sync_meta row is missing');
    }
    return meta;
  }
}
