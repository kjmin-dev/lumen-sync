import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

/** `lumen-sync-server` address; override with `LUMEN_SYNC_SERVER=http://host:port pnpm dev:console`. */
const authority = process.env['LUMEN_SYNC_SERVER'] ?? 'http://127.0.0.1:4480';

/**
 * `/v1` carries both `POST /v1/sync` and the `GET /v1/ws` upgrade. The `Host` header is passed
 * through unchanged (no `changeOrigin`), so the authority sees a same-origin request and needs no
 * `--cors-origin` for the dev console.
 */
const proxy = {
  '/v1': { target: authority, ws: true },
  '/healthz': authority,
};

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: { proxy },
  preview: { proxy },
  // `main.tsx` awaits the replicas at the top level.
  build: { target: 'es2024' },
  // sqlite-wasm fetches `sqlite3.wasm` next to its own module, which pre-bundling would break.
  optimizeDeps: { exclude: ['@sqlite.org/sqlite-wasm'] },
  // The OPFS worker imports modules.
  worker: { format: 'es' },
});
