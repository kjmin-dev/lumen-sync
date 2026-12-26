import {
  parseShape,
  type PendingMutation,
  type ReplicaChange,
  type ReplicaMeta,
  type ReplicaState,
  type RowFields,
  type Shape,
  type StoredRow,
} from '@lumen-sync/core';
import type { Database, PreparedStatement, SqlValue } from '@sqlite.org/sqlite-wasm';

/**
 * `PRAGMA user_version` of a replica database. Version 1 is migrated in place; other versions are
 * refused, never reinterpreted.
 */
export const REPLICA_SCHEMA_VERSION = 2;

const SCHEMA = `
  CREATE TABLE replica_meta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    client_id TEXT NOT NULL,
    authority_id TEXT,
    server_version INTEGER NOT NULL,
    compacted_through INTEGER NOT NULL,
    acked_mutation_id INTEGER NOT NULL,
    next_mutation_id INTEGER NOT NULL,
    clock_wall_ms INTEGER NOT NULL,
    clock_logical INTEGER NOT NULL,
    node_id INTEGER NOT NULL,
    shape_json TEXT,
    view_id TEXT NOT NULL
  );
  CREATE TABLE replica_rows (
    table_name TEXT NOT NULL,
    row_id TEXT NOT NULL,
    data_json TEXT NOT NULL,
    PRIMARY KEY (table_name, row_id)
  ) WITHOUT ROWID;
  CREATE TABLE replica_pending (
    mutation_id INTEGER PRIMARY KEY,
    mutation_json TEXT NOT NULL
  );`;

/** Version 1 replicas synced every row, which is the unfiltered view. */
const MIGRATE_1_TO_2 = `
  ALTER TABLE replica_meta ADD COLUMN shape_json TEXT;
  ALTER TABLE replica_meta ADD COLUMN view_id TEXT NOT NULL DEFAULT '';`;

/** A stored replica that cannot be read back: wrong schema or corrupt contents. */
export class ReplicaCorruptError extends Error {
  override readonly name = 'ReplicaCorruptError';
}

function int(value: SqlValue, what: string): number {
  const n = typeof value === 'bigint' ? Number(value) : value;
  if (typeof n !== 'number' || !Number.isSafeInteger(n) || n < 0) {
    throw new ReplicaCorruptError(`${what} is not a non-negative integer`);
  }
  return n;
}

function text(value: SqlValue, what: string): string {
  if (typeof value !== 'string') throw new ReplicaCorruptError(`${what} is not text`);
  return value;
}

function parse(json: SqlValue, what: string): unknown {
  try {
    return JSON.parse(text(json, what));
  } catch (cause) {
    throw new ReplicaCorruptError(`${what} is not valid JSON`, { cause });
  }
}

function storedShape(json: SqlValue): Shape | null {
  if (json === null) return null;
  try {
    return parseShape(parse(json, 'shape'));
  } catch (cause) {
    throw new ReplicaCorruptError('shape is not valid', { cause });
  }
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * One replica's SQLite database: `ReplicaStore` semantics (`applyReplicaChanges` in
 * `@lumen-sync/core`) over three tables. Every `write` is one transaction, so a crash leaves the
 * state before or after the whole batch. Used by the OPFS worker; any `oo1` database works,
 * which is how the tests run it in Node.
 */
export class ReplicaDatabase {
  private readonly db: Database;
  private readonly statements: PreparedStatement[] = [];
  private readonly upsertRow: PreparedStatement;
  private readonly deleteRow: PreparedStatement;
  private readonly insertPending: PreparedStatement;
  private readonly retirePending: PreparedStatement;
  private readonly writeMeta: PreparedStatement;

  constructor(db: Database) {
    this.db = db;
    this.migrate();
    const prepare = (sql: string) => {
      const statement = db.prepare(sql);
      this.statements.push(statement);
      return statement;
    };
    this.upsertRow = prepare(
      `INSERT INTO replica_rows (table_name, row_id, data_json) VALUES (?, ?, ?)
       ON CONFLICT (table_name, row_id) DO UPDATE SET data_json = excluded.data_json`,
    );
    this.deleteRow = prepare('DELETE FROM replica_rows WHERE table_name = ? AND row_id = ?');
    this.insertPending = prepare(
      'INSERT OR REPLACE INTO replica_pending (mutation_id, mutation_json) VALUES (?, ?)',
    );
    this.retirePending = prepare('DELETE FROM replica_pending WHERE mutation_id <= ?');
    this.writeMeta = prepare(
      `INSERT OR REPLACE INTO replica_meta (id, client_id, authority_id, server_version,
         compacted_through, acked_mutation_id, next_mutation_id, clock_wall_ms, clock_logical,
         node_id, shape_json, view_id)
       VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    );
  }

  load(): ReplicaState | null {
    const [meta] = this.db.selectArrays(
      `SELECT client_id, authority_id, server_version, compacted_through, acked_mutation_id,
         next_mutation_id, clock_wall_ms, clock_logical, node_id, shape_json, view_id
       FROM replica_meta WHERE id = 1`,
    );
    if (!meta) return null;
    const [clientId, authorityId, serverVersion, horizon, acked, next, wall, logical, node] = meta;
    const [shape, viewId] = meta.slice(9);
    if (authorityId !== null && typeof authorityId !== 'string') {
      throw new ReplicaCorruptError('authority_id is not text');
    }
    const rows: StoredRow[] = this.db
      .selectArrays('SELECT table_name, row_id, data_json FROM replica_rows')
      .map(([table, rowId, data]) => {
        const fields = parse(data ?? null, `row ${String(table)}/${String(rowId)}`);
        if (!isRecord(fields)) throw new ReplicaCorruptError('row data is not an object');
        return {
          table: text(table ?? null, 'table_name'),
          rowId: text(rowId ?? null, 'row_id'),
          // Written by `write` from `RowFields`; only the shape is checked here.
          data: fields as RowFields,
        };
      });
    const pending = this.db
      .selectArrays('SELECT mutation_json FROM replica_pending ORDER BY mutation_id')
      .map(([json]) => {
        const mutation = parse(json ?? null, 'pending mutation');
        if (!isRecord(mutation) || typeof mutation['mutationId'] !== 'number') {
          throw new ReplicaCorruptError('pending mutation has no mutationId');
        }
        return mutation as unknown as PendingMutation;
      });
    return {
      clientId: text(clientId ?? null, 'client_id'),
      authorityId: authorityId ?? null,
      serverVersion: int(serverVersion ?? null, 'server_version'),
      compactedThrough: int(horizon ?? null, 'compacted_through'),
      ackedMutationId: int(acked ?? null, 'acked_mutation_id'),
      nextMutationId: int(next ?? null, 'next_mutation_id'),
      clock: {
        wallMs: int(wall ?? null, 'clock_wall_ms'),
        logical: int(logical ?? null, 'clock_logical'),
        nodeId: int(node ?? null, 'node_id'),
      },
      shape: storedShape(shape ?? null),
      viewId: text(viewId ?? null, 'view_id'),
      rows,
      pending,
    };
  }

  /** Applies `changes` in one transaction; on any error nothing is written. */
  write(changes: readonly ReplicaChange[]): void {
    if (changes.length === 0) return;
    this.db.transaction(() => {
      let clientId = this.storedClientId();
      let meta: ReplicaMeta | null = null;
      for (const change of changes) {
        switch (change.kind) {
          case 'replace': {
            const { state } = change;
            this.db.exec('DELETE FROM replica_rows; DELETE FROM replica_pending;');
            for (const row of state.rows) this.putRow(row);
            for (const m of state.pending) this.putPending(m);
            ({ clientId } = state);
            meta = state;
            break;
          }
          case 'mutate':
            if (clientId === null) throw new Error('mutate before the replica state was saved');
            this.putPending(change.mutation);
            ({ meta } = change);
            break;
          case 'rebase':
            if (clientId === null) throw new Error('rebase before the replica state was saved');
            for (const row of change.upserts) this.putRow(row);
            for (const key of change.deletes) {
              this.deleteRow.bind([key.table, key.rowId]).stepReset();
            }
            this.retirePending.bind([change.retiredThrough]).stepReset();
            ({ meta } = change);
            break;
          default:
            throw new Error('unknown replica change');
        }
      }
      // Only the newest meta matters: write it once per batch.
      if (meta !== null && clientId !== null) this.putMeta(clientId, meta);
    });
  }

  close(): void {
    for (const statement of this.statements.splice(0)) statement.finalize();
    this.db.close();
  }

  private migrate(): void {
    const [[version] = []] = this.db.selectArrays('PRAGMA user_version');
    if (version === REPLICA_SCHEMA_VERSION) return;
    if (version !== 0 && version !== 1) {
      throw new ReplicaCorruptError(
        `replica schema ${String(version)} is not supported (expected ${REPLICA_SCHEMA_VERSION})`,
      );
    }
    this.db.transaction(() => {
      this.db.exec(version === 1 ? MIGRATE_1_TO_2 : SCHEMA);
      this.db.exec(`PRAGMA user_version = ${REPLICA_SCHEMA_VERSION}`);
    });
  }

  private storedClientId(): string | null {
    const [[clientId] = []] = this.db.selectArrays(
      'SELECT client_id FROM replica_meta WHERE id = 1',
    );
    return typeof clientId === 'string' ? clientId : null;
  }

  private putRow(row: StoredRow): void {
    this.upsertRow.bind([row.table, row.rowId, JSON.stringify(row.data)]).stepReset();
  }

  private putPending(mutation: PendingMutation): void {
    this.insertPending.bind([mutation.mutationId, JSON.stringify(mutation)]).stepReset();
  }

  private putMeta(clientId: string, meta: ReplicaMeta): void {
    this.writeMeta
      .bind([
        clientId,
        meta.authorityId,
        meta.serverVersion,
        meta.compactedThrough,
        meta.ackedMutationId,
        meta.nextMutationId,
        meta.clock.wallMs,
        meta.clock.logical,
        meta.clock.nodeId,
        meta.shape === null ? null : JSON.stringify(meta.shape),
        meta.viewId,
      ])
      .stepReset();
  }
}
