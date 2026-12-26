import { svelte } from '@sveltejs/vite-plugin-svelte';
import { defineConfig } from 'vitest/config';

/** Compiles `.svelte` probes and resolves Svelte's client runtime instead of the server one. */
export default defineConfig({
  plugins: [svelte({ configFile: false })],
  resolve: { conditions: ['browser'] },
  test: {
    name: 'svelte',
    environment: 'happy-dom',
    include: ['test/**/*.test.ts'],
  },
});
