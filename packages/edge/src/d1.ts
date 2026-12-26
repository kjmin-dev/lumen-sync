import type { D1Database, D1PreparedStatement } from '@cloudflare/workers-types';
import {
  type AuthorityClock,
  compareHlc,
  type HlcTimestamp,
  type MutationRejection,
  type PendingMutation,
  type PullBundle,
  type PushReceipt,
  type Shape,
  type SyncTransport,
} from '@lumen-sync/core';
import {
  applyMutation,
  clientBindings,
  type CompactionResult,
  cutPage,
  migrationFrom,
  pullQuery,
  type PullQueryRow,
  SCHEMA_VERSION,
  SELECT_CLIENT,
  type StoredRowState,
  UPSERT_CLIENT,
  visibleRecords,
} from './authority.js';
import { DEFAULT_EDGE_CONFIG, DEFAULT_PUSH_LIMITS, type PushLimits } from './config.js';
import { EdgeAuthorityError } from './errors.js';
import {
  absentRowState,
  generateAuthorityId,
  isRowDeleted,
  observeRemoteHlc,
  parseRowClocks,
  parseRowData,
  parseStoredHlc,
  rowHlc,
  serializeRowClocks,
  validatePush,
} from './lww.js';
import {
  ANONYMOUS,
  checkOwner,
  parseClient,
  parseDepartures,
  type Principal,
  serializeDepartures,
  type StoredClientRow,
  type SyncPolicy,
  validateShape,
  View,
} from './policy.js';

/** Max `(table_name, row_id)` pairs per SELECT statement (90 params, under D1's 100-param limit). */
const READ_KEYS_PER_STMT = 45;
/** Max rows per multi-row UPSERT statement (90 params, under D1's 100-param limit). */
const WRITE_ROWS_PER_STMT = 10;
/** Bounded retries when concurrent Worker isolates race on `sync_meta.commit_seq`. */
const MAX_CAS_ATTEMPTS = 16;
/** Ceiling of the random wait before such a retry; it starts at 10 ms and doubles. */
const MAX_CAS_WAIT_MS = 250;

const SELECT_META = `SELECT schema_version, server_version, authority_id, compacted_through,
    purge_floor_json, commit_seq
  FROM sync_meta WHERE id = 1`;

export interface D1AuthorityOptions {
  readonly nodeId?: number;
  readonly maxDriftMs?: number;
  readonly maxPullRecords?: number;
  readonly maxPullBytes?: number;
  readonly limits?: PushLimits;
  /** Mutator hooks and read authorization; without one every caller may write and read all. */
  readonly policy?: SyncPolicy | null;
}

interface D1MetaRow {
  schema_version: number;
  server_version: number;
  authority_id: string;
  compacted_through: number;
  purge_floor_json: string | null;
  commit_seq: number;
}

interface D1StoredRow {
  table_name: string;
  row_id: string;
  data_json: string;
  clocks_json: string;
  first_version: number;
  left_json: string | null;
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
  readonly row: StoredRowState;
}

function rowKey(table: string, rowId: string): string {
  return `${table}\0${rowId}`;
}

function isCasConflict(error: unknown): boolean {
  if (!(error instanceof Error)) return false;
  const msg = error.message;
  return msg.includes('NOT NULL constraint failed') && msg.includes('commit_seq');
}

/** The database is empty, or on another schema than this code. */
class SchemaMismatch extends Error {
  override readonly name = 'SchemaMismatch';
}

function isSchemaMissing(error: unknown): boolean {
  if (error instanceof SchemaMismatch) return true;
  return error instanceof Error && /no such (table|column)/.test(error.message);
}

function currentMeta(rows: unknown[] | undefined): D1MetaRow {
  const meta = (rows as D1MetaRow[] | undefined)?.[0];
  if (!meta || Number(meta.schema_version) !== SCHEMA_VERSION) {
    throw new SchemaMismatch('sync_meta is missing or on another schema version');
  }
  return meta;
}

/** Runs `attempt` until it wins the compare-and-swap on `commit_seq`. */
async function retryCas<T>(attempt: () => Promise<T>, tries = 1): Promise<T> {
  try {
    return await attempt();
  } catch (error: unknown) {
    if (!isCasConflict(error)) throw error;
    if (tries >= MAX_CAS_ATTEMPTS) {
      throw new EdgeAuthorityError(
        503,
        'contention',
        `another commit came first ${MAX_CAS_ATTEMPTS} times in a row; try again`,
      );
    }
  }
  // Losers that retried at once would meet again, and all but one lose again.
  const ceiling = Math.min(10 * 2 ** (tries - 1), MAX_CAS_WAIT_MS);
  await new Promise((resolve) => {
    setTimeout(resolve, Math.random() * ceiling);
  });
  return retryCas(attempt, tries + 1);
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
 *
 * Workers usually create an instance per request, so nothing is prepared up front: a request
 * assumes the current schema, and creates or migrates it only when the database says otherwise.
 */
export class D1Authority implements SyncTransport {
  private readonly db: D1Database;
  private readonly maxDriftMs: number;
  private readonly maxPullRecords: number;
  private readonly maxPullBytes: number;
  private readonly limits: PushLimits;
  private readonly policy: SyncPolicy | null;
  private clock: HlcTimestamp;

  constructor(db: D1Database, options: D1AuthorityOptions = {}) {
    this.db = db;
    const nodeId = options.nodeId ?? 1;
    this.maxDriftMs = options.maxDriftMs ?? 60_000;
    this.maxPullRecords = Math.max(1, options.maxPullRecords ?? 1_000);
    this.maxPullBytes = options.maxPullBytes ?? DEFAULT_EDGE_CONFIG.maxPullBytes;
    this.limits = options.limits ?? DEFAULT_PUSH_LIMITS;
    this.policy = options.policy ?? null;
    this.clock = { wallMs: 0, logical: 0, nodeId };
  }

  async ensureSchema(): Promise<void> {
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
          commit_seq INTEGER NOT NULL DEFAULT 0,
          tracked_from INTEGER NOT NULL DEFAULT 0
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
          last_mutation_id INTEGER NOT NULL,
          subject TEXT,
          rejections_json TEXT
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
          first_version INTEGER NOT NULL,
          left_json TEXT,
          PRIMARY KEY (table_name, row_id)
        )`,
      ),
      this.db.prepare(
        'CREATE INDEX IF NOT EXISTS idx_sync_rows_version ON sync_rows(server_version)',
      ),
      this.db.prepare(
        'CREATE INDEX IF NOT EXISTS idx_sync_rows_table ON sync_rows(table_name, server_version)',
      ),
      this.db.prepare(
        'CREATE INDEX IF NOT EXISTS idx_sync_rows_tombstones ON sync_rows(committed_ms) WHERE deleted = 1',
      ),
    ]);
    let meta = await this.readMeta();
    const found = Number(meta.schema_version);
    const migration = migrationFrom(found);
    if (migration) {
      await this.migrate(found, migration);
      meta = await this.readMeta();
    }
    if (Number(meta.schema_version) !== SCHEMA_VERSION) {
      throw new EdgeAuthorityError(
        500,
        'unsupported_schema',
        `unsupported authority schema version ${meta.schema_version} (expected ${SCHEMA_VERSION})`,
      );
    }
  }

  /** Runs `op`, and once more after creating or migrating the schema if that was missing. */
  private async withSchema<T>(op: () => Promise<T>): Promise<T> {
    try {
      return await op();
    } catch (error: unknown) {
      if (!isSchemaMissing(error)) throw error;
    }
    await this.ensureSchema();
    return op();
  }

  /** Several isolates may race to migrate: the guard lets one batch through, whole. */
  private async migrate(found: number, migration: readonly string[]): Promise<void> {
    try {
      await this.db.batch([
        this.db
          .prepare(
            `UPDATE sync_meta
             SET commit_seq = CASE WHEN schema_version = ? THEN commit_seq + 1 ELSE NULL END,
                 schema_version = ?
             WHERE id = 1`,
          )
          .bind(found, SCHEMA_VERSION),
        ...migration.map((stmt) => this.db.prepare(stmt)),
      ]);
    } catch (error: unknown) {
      if (!isCasConflict(error)) throw error;
    }
  }

  async authorityId(): Promise<string> {
    return String((await this.meta()).authority_id);
  }

  async currentVersion(): Promise<number> {
    return Number((await this.meta()).server_version);
  }

  async compactedThrough(): Promise<number> {
    return Number((await this.meta()).compacted_through);
  }

  async rotateAuthorityId(): Promise<string> {
    const nextId = generateAuthorityId();
    const rotate = async (): Promise<string> => {
      const seq = Number((await this.meta()).commit_seq);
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
    };
    return retryCas(rotate);
  }

  async push(
    clientId: string,
    mutations: readonly PendingMutation[],
    authorityId: string | null,
    physicalNowMs = Date.now(),
    principal: Principal = ANONYMOUS,
  ): Promise<PushReceipt> {
    validatePush(clientId, mutations, this.limits);

    const uniqueKeys = new Map<string, readonly [string, string]>();
    for (const m of mutations) {
      const key = rowKey(m.table, m.rowId);
      if (!uniqueKeys.has(key)) uniqueKeys.set(key, [m.table, m.rowId]);
    }
    const keyList = [...uniqueKeys.values()];

    const commit = async (): Promise<PushReceipt> => {
      // 1. Single-batch snapshot read of meta, watermark, and touched rows.
      const readStmts: D1PreparedStatement[] = [
        this.db.prepare(SELECT_META),
        this.db.prepare(SELECT_CLIENT).bind(clientId),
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
              `SELECT table_name, row_id, data_json, clocks_json, first_version, left_json
               FROM sync_rows WHERE ${where}`,
            )
            .bind(...params),
        );
      }

      const readResults = await this.db.batch(readStmts);
      const meta = currentMeta(readResults[0]?.results);
      const actualAuthorityId = String(meta.authority_id);
      if (authorityId !== null && authorityId !== actualAuthorityId) {
        throw new EdgeAuthorityError(
          409,
          'authority_mismatch',
          `push addressed to authority \`${authorityId}\`, but this is authority \`${actualAuthorityId}\`; the replica must resynchronize`,
        );
      }

      const client = parseClient((readResults[1]?.results as StoredClientRow[] | undefined)?.[0]);
      checkOwner(client, principal, clientId);
      const claimed = client.subject === null && principal.subject !== null;
      client.subject = principal.subject;
      const initialWatermark = client.watermark;
      const initialVersion = Number(meta.server_version);
      const initialSeq = Number(meta.commit_seq);
      const purgeFloor =
        meta.purge_floor_json !== null
          ? parseStoredHlc('sync_meta', 'purge_floor', meta.purge_floor_json)
          : null;

      const rows = new Map<string, StoredRowState>();
      for (let i = 2; i < readResults.length; i += 1) {
        const batchRows = (readResults[i]?.results as D1StoredRow[] | undefined) ?? [];
        for (const r of batchRows) {
          const table = String(r.table_name);
          const rowId = String(r.row_id);
          rows.set(rowKey(table, rowId), {
            state: {
              data: parseRowData(table, rowId, String(r.data_json)),
              clocks: parseRowClocks(table, rowId, String(r.clocks_json)),
            },
            firstVersion: Number(r.first_version),
            left: parseDepartures(r.left_json),
          });
        }
      }

      // 2. Deterministic in-memory merge & validation.
      const rejections: MutationRejection[] = [];
      let serverVersion = initialVersion;
      let nextClock = this.clock;
      let appliedCount = 0;
      let deduplicatedCount = 0;
      const dirty = new Map<string, PendingWrite>();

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

        const key = rowKey(m.table, m.rowId);
        const row = rows.get(key) ?? {
          state: absentRowState(purgeFloor),
          firstVersion: null,
          left: {},
        };
        const outcome = applyMutation(
          this.policy,
          this.limits,
          principal,
          m,
          row,
          serverVersion + 1,
        );
        if (outcome.rejection) {
          client.rejections.push(outcome.rejection);
          rejections.push(outcome.rejection);
          continue;
        }
        if (outcome.changed) {
          serverVersion += 1;
          const created = { ...row, firstVersion: row.firstVersion ?? serverVersion };
          rows.set(key, created);
          dirty.set(key, {
            table: m.table,
            rowId: m.rowId,
            serverVersion,
            committedMs: physicalNowMs,
            row: created,
          });
        }
        appliedCount += 1;
      }

      const receipt: PushReceipt = {
        serverVersion,
        lastMutationId: client.watermark,
        appliedCount,
        deduplicatedCount,
        rejections,
      };
      const clientChanged = client.watermark !== initialWatermark || claimed;
      if (!clientChanged && serverVersion === initialVersion) {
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
      if (clientChanged) {
        writeStmts.push(this.db.prepare(UPSERT_CLIENT).bind(...clientBindings(clientId, client)));
      }
      for (const chunk of groupByChunk([...dirty.values()], WRITE_ROWS_PER_STMT)) {
        const placeholders = chunk.map(() => '(?, ?, ?, ?, ?, ?, ?, ?, ?)').join(', ');
        const params: unknown[] = [];
        for (const item of chunk) {
          params.push(
            item.table,
            item.rowId,
            item.serverVersion,
            isRowDeleted(item.row.state) ? 1 : 0,
            JSON.stringify(item.row.state.data),
            serializeRowClocks(item.row.state.clocks),
            item.committedMs,
            item.row.firstVersion ?? item.serverVersion,
            serializeDepartures(item.row.left),
          );
        }
        writeStmts.push(
          this.db
            .prepare(
              `INSERT INTO sync_rows
                 (table_name, row_id, server_version, deleted, data_json, clocks_json, committed_ms,
                  first_version, left_json)
               VALUES ${placeholders}
               ON CONFLICT(table_name, row_id) DO UPDATE SET
                 server_version = excluded.server_version,
                 deleted = excluded.deleted,
                 data_json = excluded.data_json,
                 clocks_json = excluded.clocks_json,
                 committed_ms = excluded.committed_ms,
                 left_json = excluded.left_json`,
            )
            .bind(...params),
        );
      }

      await this.db.batch(writeStmts);
      this.clock = nextClock;
      return receipt;
    };

    return this.withSchema(() => retryCas(commit));
  }

  async pull(
    clientId: string,
    sinceVersion: number,
    shape: Shape | null = null,
    principal: Principal = ANONYMOUS,
    limit = this.maxPullRecords,
    physicalNowMs = Date.now(),
  ): Promise<PullBundle & { readonly clock: AuthorityClock }> {
    validateShape(shape, this.limits);
    const view = new View(this.policy, principal, shape);
    const pageLimit = Math.max(1, limit);
    const query = pullQuery(sinceVersion, sinceVersion, shape, pageLimit + 1);
    const { results, meta } = await this.withSchema(async () => {
      const read = await this.db.batch([
        this.db.prepare(SELECT_META),
        this.db.prepare(SELECT_CLIENT).bind(clientId),
        this.db.prepare(query.sql).bind(...query.params),
      ]);
      return { results: read, meta: currentMeta(read[0]?.results) };
    });
    const current = Number(meta.server_version);
    if (sinceVersion > current) {
      throw new EdgeAuthorityError(
        409,
        'version_ahead',
        `pull since version ${sinceVersion} is ahead of the authority (server_version ${current}); the replica belongs to a different or reset authority`,
      );
    }
    const client = parseClient((results[1]?.results as StoredClientRow[] | undefined)?.[0]);
    checkOwner(client, principal, clientId);
    const rows = (results[2]?.results as PullQueryRow[] | undefined) ?? [];
    const { rows: page, hasMore } = cutPage(rows, pageLimit, this.maxPullBytes);
    const last = page.at(-1);
    // One scan per call: a page of hidden rows comes back empty and partial, and the replica
    // pulls on from its version.
    return {
      serverVersion: hasMore && last ? Number(last.server_version) : current,
      lastMutationId: client.watermark,
      records: visibleRecords(view, page, sinceVersion),
      hasMore,
      authorityId: String(meta.authority_id),
      compactedThrough: Number(meta.compacted_through),
      viewId: view.id,
      clock: { nowMs: physicalNowMs, maxDriftMs: this.maxDriftMs },
    };
  }

  async compactTombstones(committedBeforeMs: number): Promise<CompactionResult> {
    const compact = async (): Promise<CompactionResult> => {
      const results = await this.db.batch([
        this.db.prepare(SELECT_META),
        this.db
          .prepare(
            `SELECT table_name, row_id, server_version, clocks_json
             FROM sync_rows
             WHERE deleted = 1 AND committed_ms < ?`,
          )
          .bind(committedBeforeMs),
      ]);
      const meta = currentMeta(results[0]?.results);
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
    };
    return this.withSchema(() => retryCas(compact));
  }

  private meta(): Promise<D1MetaRow> {
    return this.withSchema(async () => {
      const { results } = await this.db.prepare(SELECT_META).all();
      return currentMeta(results);
    });
  }

  private async readMeta(): Promise<D1MetaRow> {
    const meta = await this.db.prepare(SELECT_META).first<D1MetaRow>();
    if (!meta) {
      throw new EdgeAuthorityError(500, 'storage', 'sync_meta row is missing');
    }
    return meta;
  }
}
