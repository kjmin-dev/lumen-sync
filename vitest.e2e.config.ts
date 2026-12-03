import { defineConfig } from 'vitest/config';

/**
 * Cross-language end-to-end suite: TypeScript replicas against a real `lumen-sync-server`
 * process. Run with `mise run check:e2e` (builds the server first).
 */
export default defineConfig({
  test: {
    include: ['packages/*/e2e/**/*.e2e.ts'],
    globalSetup: ['packages/core/e2e/authority.setup.ts'],
    testTimeout: 30_000,
    // Suites share one authority; running them one at a time keeps version assertions and the
    // latency gate free of cross-suite load.
    fileParallelism: false,
    hookTimeout: 60_000,
  },
});
