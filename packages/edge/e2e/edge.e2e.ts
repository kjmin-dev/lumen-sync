import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll } from 'vitest';
import { E2E_PULL_PAGE } from '../../core/e2e/authority.setup.js';
import { registerConvergenceSuite } from '../../core/e2e/convergence.suite.js';
import { registerPolicySuite } from '../../core/e2e/policy.suite.js';
import { registerResyncSuite } from '../../core/e2e/resync.suite.js';
import { registerWebSocketSuite } from '../../core/e2e/websocket.suite.js';
import { type RunningEdgeHost, startEdgeMiniflare } from '../test/bundle.js';

const EDGE_AUTH_TOKEN = 'edge-e2e-token-0123456789abcdef';

let openDo: RunningEdgeHost;
let securedDo: RunningEdgeHost;
let openD1: RunningEdgeHost;

beforeAll(async () => {
  [openDo, securedDo, openD1] = await Promise.all([
    startEdgeMiniflare({
      bindings: { LUMEN_SYNC_MAX_PULL_RECORDS: String(E2E_PULL_PAGE) },
    }),
    startEdgeMiniflare({
      bindings: {
        LUMEN_SYNC_MAX_PULL_RECORDS: String(E2E_PULL_PAGE),
        LUMEN_SYNC_AUTH_TOKEN: EDGE_AUTH_TOKEN,
      },
    }),
    startEdgeMiniflare({
      durableObject: false,
      d1: true,
      bindings: { LUMEN_SYNC_MAX_PULL_RECORDS: String(E2E_PULL_PAGE) },
    }),
  ]);
});

afterAll(async () => {
  await Promise.all([openDo?.stop(), securedDo?.stop(), openD1?.stop()]);
});

registerConvergenceSuite('@lumen-sync/edge (Durable Object SQLite)', () => openDo.url);
registerConvergenceSuite('@lumen-sync/edge (D1)', () => openD1.url);

registerWebSocketSuite('@lumen-sync/edge (Durable Object SQLite)', () => ({
  authorityUrl: openDo.url,
  securedAuthorityUrl: securedDo.url,
  authToken: EDGE_AUTH_TOKEN,
}));

registerResyncSuite('@lumen-sync/edge (Durable Object SQLite)', async (options) => {
  const bindings: Record<string, string> = {};
  if (options?.maxPullRecords !== undefined) {
    bindings['LUMEN_SYNC_MAX_PULL_RECORDS'] = String(options.maxPullRecords);
  }
  if (options?.tombstoneRetentionMs !== undefined) {
    bindings['LUMEN_SYNC_TOMBSTONE_RETENTION_MS'] = String(options.tombstoneRetentionMs);
  }
  if (options?.compactionIntervalMs !== undefined) {
    bindings['LUMEN_SYNC_COMPACTION_INTERVAL_MS'] = String(options.compactionIntervalMs);
  }
  const host = await startEdgeMiniflare({ bindings });
  return {
    url: host.url,
    stop: () => host.stop(),
  };
});

const policyWorker = fileURLToPath(new URL('./fixture/policy-worker.ts', import.meta.url));

registerPolicySuite('@lumen-sync/edge (Durable Object SQLite)', {
  webSocket: true,
  start: () =>
    startEdgeMiniflare({
      entryPoint: policyWorker,
      bindings: { LUMEN_SYNC_MAX_PULL_RECORDS: '5' },
    }),
});
registerPolicySuite('@lumen-sync/edge (D1)', {
  webSocket: false,
  start: () =>
    startEdgeMiniflare({
      entryPoint: policyWorker,
      durableObject: false,
      d1: true,
      bindings: { LUMEN_SYNC_MAX_PULL_RECORDS: '5' },
    }),
});
