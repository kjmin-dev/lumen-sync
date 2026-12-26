import { configDefaults, defineConfig } from 'vitest/config';

/** Solid and Svelte need their own compilers and client builds, so each is a separate project. */
export default defineConfig({
  test: {
    projects: [
      {
        test: {
          name: 'packages',
          include: ['packages/*/test/**/*.test.{ts,tsx}', 'apps/docs/test/*.test.ts'],
          exclude: [...configDefaults.exclude, 'packages/{solid,svelte}/**'],
          // `packages/edge` talks to a `workerd` process, which a busy machine can slow well past
          // the default 5 s. No unit test asserts a duration.
          testTimeout: 30_000,
        },
      },
      'packages/solid',
      'packages/svelte',
    ],
  },
});
