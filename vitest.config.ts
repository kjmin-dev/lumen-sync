import { configDefaults, defineConfig } from 'vitest/config';

/** Solid and Svelte need their own compilers and client builds, so each is a separate project. */
export default defineConfig({
  test: {
    projects: [
      {
        test: {
          name: 'packages',
          include: ['packages/*/test/**/*.test.{ts,tsx}'],
          exclude: [...configDefaults.exclude, 'packages/{solid,svelte}/**'],
        },
      },
      'packages/solid',
      'packages/svelte',
    ],
  },
});
