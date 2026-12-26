import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import type { SqlRow, SyncSqlStorage } from '../src/authority.js';

/** Adapts Node 26's built-in `node:sqlite` `DatabaseSync` to `SyncSqlStorage`. */
export function createNodeSqlStorage(): { storage: SyncSqlStorage; db: DatabaseSync } {
  const db = new DatabaseSync(':memory:');
  let inTx = false;
  const storage: SyncSqlStorage = {
    exec<T extends SqlRow>(query: string, ...bindings: unknown[]): T[] {
      const stmt = db.prepare(query);
      const params = bindings as SQLInputValue[];
      const trimmed = query.trimStart().toUpperCase();
      if (trimmed.startsWith('SELECT')) {
        return stmt.all(...params) as unknown as T[];
      }
      stmt.run(...params);
      return [];
    },
    iterate<T extends SqlRow>(query: string, ...bindings: unknown[]): Iterable<T> {
      const params = bindings as SQLInputValue[];
      return db.prepare(query).iterate(...params) as unknown as Iterable<T>;
    },
    transactionSync<T>(fn: () => T): T {
      if (inTx) return fn();
      inTx = true;
      db.exec('BEGIN IMMEDIATE');
      try {
        const result = fn();
        db.exec('COMMIT');
        return result;
      } catch (error: unknown) {
        db.exec('ROLLBACK');
        throw error;
      } finally {
        inTx = false;
      }
    },
  };
  return { storage, db };
}
