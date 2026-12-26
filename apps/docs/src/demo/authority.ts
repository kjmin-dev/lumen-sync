import init from '@sqlite.org/sqlite-wasm';
import {
  SqliteAuthority,
  type SqlRow,
  type SyncSqlStorage,
} from '../../../../packages/edge/src/authority.js';

export interface AuthorityRow {
  readonly id: string;
  readonly version: number;
  readonly data: Readonly<Record<string, unknown>>;
}

/** The authority of `@lumen-sync/edge` on a SQLite database in this page's memory. */
export async function openAuthority(): Promise<{
  authority: SqliteAuthority;
  rows: () => AuthorityRow[];
}> {
  const { oo1 } = await init();
  const db = new oo1.DB(':memory:');
  let inTransaction = false;
  function exec<T extends SqlRow>(sql: string, ...bindings: unknown[]): T[] {
    return db.exec({
      sql,
      bind: bindings as (string | number | null)[],
      rowMode: 'object',
      returnValue: 'resultRows',
    }) as unknown as T[];
  }
  const storage: SyncSqlStorage = {
    exec,
    iterate: exec,
    transactionSync(run) {
      if (inTransaction) return run();
      inTransaction = true;
      try {
        return db.transaction(run);
      } finally {
        inTransaction = false;
      }
    },
  };
  return {
    authority: new SqliteAuthority(storage),
    rows: () =>
      exec<{ row_id: string; server_version: number; data_json: string }>(
        'SELECT row_id, server_version, data_json FROM sync_rows WHERE deleted = 0 ORDER BY row_id',
      ).map((row) => ({
        id: row.row_id,
        version: row.server_version,
        data: JSON.parse(row.data_json) as Record<string, unknown>,
      })),
  };
}
