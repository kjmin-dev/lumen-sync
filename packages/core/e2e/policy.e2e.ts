import { spawnPolicyServer, stopAuthority } from './harness.js';
import { registerPolicySuite } from './policy.suite.js';

registerPolicySuite('lumen-sync-server', {
  webSocket: true,
  start: async () => {
    const server = await spawnPolicyServer();
    return { url: server.url, stop: () => stopAuthority(server, 'SIGINT') };
  },
});
