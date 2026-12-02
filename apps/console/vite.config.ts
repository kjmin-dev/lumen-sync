import tailwindcss from '@tailwindcss/vite';
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

/** `lumen-sync-server` address; override with `LUMEN_SYNC_SERVER=http://host:port pnpm dev:console`. */
const authority = process.env['LUMEN_SYNC_SERVER'] ?? 'http://127.0.0.1:4480';

export default defineConfig({
  plugins: [react(), tailwindcss()],
  server: {
    proxy: {
      '/v1': authority,
      '/healthz': authority,
    },
  },
  preview: {
    proxy: {
      '/v1': authority,
      '/healthz': authority,
    },
  },
});
