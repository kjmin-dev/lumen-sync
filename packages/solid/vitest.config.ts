import solid from '@solidjs/vite-plugin';
import { defineConfig } from 'vitest/config';

/** Compiles JSX with Solid's compiler and resolves its client build instead of the server one. */
export default defineConfig({
  plugins: [solid()],
  resolve: { conditions: ['browser'] },
  test: {
    name: 'solid',
    environment: 'happy-dom',
    include: ['test/**/*.test.tsx'],
    server: { deps: { inline: [/solid-js/, /@solidjs/] } },
  },
});
