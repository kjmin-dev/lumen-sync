import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  HttpSyncTransport,
  type MutationRejection,
  type Shape,
  SyncEngine,
  syncOnce,
  WebSocketSyncClient,
} from '../src/index.js';
import { until, wsUrlOf } from './harness.js';

export interface PolicyHost {
  /** Whether the host serves `GET /v1/ws`. */
  readonly webSocket: boolean;
  /**
   * Starts an empty authority with the policy of
   * `crates/lumen-sync-server/examples/policy_server.rs`, small pull pages included.
   */
  readonly start: () => Promise<{ readonly url: string; readonly stop: () => Promise<void> }>;
}

const OPEN_TASKS: Shape = {
  tables: [{ table: 'tasks', where: [{ field: 'done', op: 'eq', value: false }] }],
};

function tokenOf(user: string, team: string): string {
  return `${user}.${team}.demo-secret`;
}

/**
 * The ROADMAP milestone 6 gate, run identically on every host: unauthorized mutations roll back
 * on the replica that made them, without holding up what is queued behind them, and nobody
 * receives rows they may not read.
 */
export function registerPolicySuite(hostName: string, host: PolicyHost): void {
  describe(`policies and shapes on ${hostName}`, () => {
    let sequence = 0;
    let url = '';
    let stop: (() => Promise<void>) | null = null;
    const clients: WebSocketSyncClient[] = [];

    beforeAll(async () => {
      ({ url, stop } = await host.start());
    });
    afterAll(async () => {
      for (const client of clients) client.stop();
      await stop?.();
    });

    /** A replica of `user`, with row ids and rejections of its own. */
    function member(user: string, team: string) {
      sequence += 1;
      const engine = new SyncEngine(`${user}-${process.pid}-${sequence}-${Date.now()}`, sequence);
      const rejected: MutationRejection[] = [];
      engine.onRejected((rejection) => rejected.push(rejection));
      const token = tokenOf(user, team);
      const http = new HttpSyncTransport(url, { headers: { authorization: `Bearer ${token}` } });
      return {
        engine,
        rejected,
        http,
        sync: () => syncOnce(engine, http),
        live: () => {
          const client = new WebSocketSyncClient(engine, {
            url: wsUrlOf(url),
            token,
            initialBackoffMs: 5,
            maxBackoffMs: 50,
          });
          clients.push(client);
          client.start();
          return client;
        },
        ids: (prefix: string) =>
          engine
            .queryTable('tasks')
            .map((row) => row.id)
            .filter((id) => id.startsWith(prefix)),
        row: (id: string) => engine.queryTable('tasks').find((row) => row.id === id),
      };
    }

    it('rolls back unauthorized mutations and applies the writes queued behind them', async () => {
      const ann = member('ann', 'blue');
      const ben = member('ben', 'blue');
      ann.engine.mutate('tasks', 'q-shared', { title: 'by Ann', done: false });
      await ann.sync();
      await ben.sync();

      ben.engine.mutate('tasks', 'q-1', { title: 'before', done: false });
      ben.engine.mutate('tasks', 'q-shared', null); // not the author
      ben.engine.mutate('tasks', 'q-shared', { team: 'red' }); // immutable
      ben.engine.mutate('labels', 'l-1', { name: 'nope' }); // read-only table
      ben.engine.mutate('tasks', 'q-2', { title: 'behind', done: false });
      ben.engine.mutate('tasks', 'q-1', { title: 'after' });
      // Optimistically, all of it happened.
      expect(ben.engine.queryTable('labels')).toHaveLength(1);

      const round = await ben.sync();
      expect(round.receipt).toMatchObject({ appliedCount: 3, lastMutationId: 6 });
      expect(ben.rejected.map((r) => [r.mutationId, r.reason])).toEqual([
        [2, 'only the author may delete a task'],
        [3, 'team and author cannot be changed'],
        [4, 'table `labels` is read-only'],
      ]);
      expect(ben.engine.getStatus().pendingCount).toBe(0);
      expect(ben.engine.queryTable('labels')).toEqual([]);
      const mine = { team: 'blue', author: 'ben', done: false };
      const expected = [
        { ...mine, id: 'q-1', title: 'after' },
        { ...mine, id: 'q-2', title: 'behind' },
        { id: 'q-shared', title: 'by Ann', done: false, team: 'blue', author: 'ann' },
      ];
      expect(ben.engine.queryTable('tasks').filter((r) => r.id.startsWith('q-'))).toEqual(expected);
      await ann.sync();
      expect(ann.engine.queryTable('tasks').filter((r) => r.id.startsWith('q-'))).toEqual(expected);

      // The queue is healthy afterwards.
      ben.engine.mutate('tasks', 'q-2', { done: true });
      await ben.sync();
      expect(ben.row('q-2')).toMatchObject({ done: true });
    });

    it('never sends rows of other teams, and withdraws the ones that stop being public', async () => {
      const ann = member('ann', 'blue');
      const rob = member('rob', 'red');
      for (let i = 0; i < 12; i += 1) ann.engine.mutate('tasks', `v-secret-${i}`, { n: i });
      ann.engine.mutate('tasks', 'v-notice', { title: 'open day', public: true });
      await ann.sync();
      await rob.sync();
      expect(rob.ids('v-')).toEqual(['v-notice']);

      const since = rob.engine.pullCursor();
      ann.engine.mutate('tasks', 'v-notice', { public: false });
      ann.engine.mutate('tasks', 'v-secret-0', null);
      await ann.sync();
      const page = await rob.http.pull(rob.engine.clientId, since);
      expect(page.records.map((r) => [r.rowId, r.deleted, r.data])).toEqual([
        ['v-notice', true, {}],
      ]);
      await rob.sync();
      expect(rob.ids('v-')).toEqual([]);
      expect(ann.ids('v-secret-')).toHaveLength(11);

      rob.engine.mutate('tasks', 'v-notice', { title: 'defaced' });
      await rob.sync();
      expect(rob.rejected.map((r) => r.reason)).toEqual(['the task belongs to another team']);
      await ann.sync();
      expect(ann.row('v-notice')).toMatchObject({ title: 'open day' });
    });

    it('rejects unknown callers and foreign client ids', async () => {
      const ann = member('ann', 'blue');
      ann.engine.mutate('tasks', 'c-1', { title: 'x' });
      await ann.sync();
      await expect(new HttpSyncTransport(url).pull('c', 0)).rejects.toMatchObject({ status: 401 });
      const rob = member('rob', 'red');
      await expect(rob.http.pull(ann.engine.clientId, 0)).rejects.toMatchObject({
        status: 403,
        code: 'client_forbidden',
      });
    });

    it('rebuilds a replica whose permissions changed', async () => {
      const kim = member('kim', 'blue');
      kim.engine.mutate('tasks', 'm-blue', { title: 'blue' });
      await kim.sync();
      const rob = member('rob', 'red');
      rob.engine.mutate('tasks', 'm-red', { title: 'red' });
      await rob.sync();
      expect(kim.ids('m-')).toEqual(['m-blue']);

      // The same person and replica, after moving to the other team.
      const token = tokenOf('kim', 'red');
      const moved = new HttpSyncTransport(url, { headers: { authorization: `Bearer ${token}` } });
      const round = await syncOnce(kim.engine, moved);
      expect(round.resyncs).toBe(1);
      expect(kim.ids('m-')).toEqual(['m-red']);
    });

    it('syncs a shape, follows rows in and out of it, and switches shapes', async () => {
      const ann = member('ann', 'blue');
      for (let i = 0; i < 14; i += 1) {
        ann.engine.mutate('tasks', `s-${String(i).padStart(2, '0')}`, { done: i % 2 === 0 });
      }
      await ann.sync();
      const ben = member('ben', 'blue');
      ben.engine.setShape(OPEN_TASKS);
      await ben.sync();
      expect(ben.ids('s-')).toEqual(['s-01', 's-03', 's-05', 's-07', 's-09', 's-11', 's-13']);

      ann.engine.mutate('tasks', 's-01', { done: true });
      ann.engine.mutate('tasks', 's-00', { done: false });
      ann.engine.mutate('tasks', 's-03', null);
      await ann.sync();
      const round = await ben.sync();
      expect(round.resyncs).toBe(0);
      expect(ben.ids('s-')).toEqual(['s-00', 's-05', 's-07', 's-09', 's-11', 's-13']);

      ben.engine.setShape(null);
      await ben.sync();
      await ann.sync();
      expect(ben.ids('s-')).toEqual(ann.ids('s-'));
      expect(ben.ids('s-')).toHaveLength(13);
    });

    it.runIf(host.webSocket)('does all of it over live sessions', async () => {
      const ann = member('ann', 'blue');
      const ben = member('ben', 'blue');
      const rob = member('rob', 'red');
      ben.engine.setShape(OPEN_TASKS);
      const socket = ann.live();
      ben.live();
      rob.live();
      ann.engine.mutate('tasks', 'w-1', { done: false });
      await until(() => ben.ids('w-').length === 1, 'the task to reach the team');

      ben.engine.mutate('tasks', 'w-1', null);
      ben.engine.mutate('tasks', 'w-2', { done: false });
      expect(ben.ids('w-')).toEqual(['w-2']);
      await until(() => ben.engine.getStatus().pendingCount === 0, 'the queue to drain');
      expect(ben.rejected.map((r) => r.rowId)).toEqual(['w-1']);
      expect(ben.ids('w-')).toEqual(['w-1', 'w-2']);

      ann.engine.mutate('tasks', 'w-1', { done: true });
      await until(() => ben.ids('w-').length === 1, 'the task to leave the shape');
      ben.engine.setShape(null);
      await until(() => ben.ids('w-').length === 2, 'the new shape');

      // Rejections survive a drop: whatever is resent reports them again.
      socket.reconnect();
      ann.engine.mutate('labels', 'w-l', { name: 'no' });
      ann.engine.mutate('tasks', 'w-3', { done: false, public: true });
      await until(() => ann.engine.getStatus().pendingCount === 0, 'the resent queue to drain');
      expect(ann.rejected.map((r) => r.rowId)).toEqual(['w-l']);
      expect(ann.engine.queryTable('labels')).toEqual([]);
      await until(() => rob.ids('w-').length === 1, 'the public task');
      expect(rob.ids('w-')).toEqual(['w-3']);
    });
  });
}
