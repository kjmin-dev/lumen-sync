import { defineConfig } from 'vitest/config';

/** Machine-dependent timing gates from `docs/design.md` §6. Run with `mise run bench`. */
export default defineConfig({
  test: {
    include: ['packages/*/bench/**/*.gate.ts'],
    testTimeout: 60_000,
  },
});
