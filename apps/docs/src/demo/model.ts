import { SyncEngine, syncOnce, type SyncTransport } from '@lumen-sync/core';
import { type AuthorityRow, openAuthority } from './authority.js';

export const TABLE = 'tasks';
const PAGE = 1_000;

export interface Device {
  readonly engine: SyncEngine;
  /** Connects or disconnects this device. Reconnecting syncs. */
  setOnline(online: boolean): void;
}

export interface DemoModel {
  readonly devices: readonly [Device, Device];
  /** What the authority has stored. */
  stored(): AuthorityRow[];
  /** Calls `listener` after each change of a device or of the authority. */
  subscribe(listener: () => void): void;
  /** Resolves once no device is syncing. */
  settled(): Promise<void>;
}

/**
 * Two replicas and an authority in one page. They are the published ones; only the network
 * between them is replaced, by function calls that take `latencyMs`.
 */
export async function createModel(latencyMs: number): Promise<DemoModel> {
  const { authority, rows } = await openAuthority();
  const listeners = new Set<() => void>();
  const syncs: (() => void)[] = [];
  let running = 0;
  let idle: (() => void)[] = [];
  const notify = () => {
    for (const listener of listeners) listener();
  };

  function createDevice(nodeId: number): Device {
    const engine = new SyncEngine(`demo-${crypto.randomUUID()}`, nodeId);
    const reach = async () => {
      await new Promise((resolve) => {
        setTimeout(resolve, latencyMs);
      });
      if (!engine.getStatus().online) throw new Error('offline');
    };
    const transport: SyncTransport = {
      async push(clientId, mutations, authorityId) {
        await reach();
        const receipt = authority.applyPush(clientId, mutations, authorityId);
        notify();
        for (const sync of syncs) sync();
        return receipt;
      },
      async pull(clientId, sinceVersion, shape) {
        await reach();
        return authority.pull(clientId, sinceVersion, PAGE, shape);
      },
    };

    let syncing = false;
    let again = false;
    async function round(): Promise<void> {
      again = false;
      // A round that the device went offline in is repeated when it is back.
      await syncOnce(engine, transport).catch((error: unknown) => {
        if (engine.getStatus().online) throw error;
      });
      if (again && engine.getStatus().online) await round();
    }
    const sync = () => {
      again = true;
      if (syncing || !engine.getStatus().online) return;
      syncing = true;
      running += 1;
      void round().finally(() => {
        syncing = false;
        running -= 1;
        if (again && engine.getStatus().online) sync();
        if (running > 0) return;
        for (const resolve of idle) resolve();
        idle = [];
      });
    };
    syncs.push(sync);

    let unsent = 0;
    engine.subscribe(() => {
      const { pendingCount } = engine.getStatus();
      if (pendingCount > unsent) sync();
      unsent = pendingCount;
      notify();
    });
    return {
      engine,
      setOnline(online) {
        engine.setOnline(online);
        if (online) sync();
      },
    };
  }

  return {
    devices: [createDevice(1), createDevice(2)],
    stored: rows,
    subscribe: (listener) => void listeners.add(listener),
    settled: () =>
      running === 0
        ? Promise.resolve()
        : new Promise((resolve) => {
            idle.push(resolve);
          }),
  };
}
