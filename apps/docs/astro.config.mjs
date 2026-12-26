import { fileURLToPath } from 'node:url';
import starlight from '@astrojs/starlight';
import { defineConfig } from 'astro/config';
import starlightLlmsTxt from 'starlight-llms-txt';
import { GUIDES } from './scripts/generate.mjs';

// The public address. Canonical links, the sitemap, and llms.txt are built from it, so a
// deployment sets DOCS_SITE. Without it they point at the local preview server.
const site = process.env['DOCS_SITE'] || 'http://localhost:4321';

export default defineConfig({
  site,
  trailingSlash: 'always',
  prefetch: { prefetchAll: true, defaultStrategy: 'hover' },
  integrations: [
    starlight({
      title: 'Lumen Sync',
      description:
        'Local-first sync for web and native apps: instant writes that work offline, merged by one authority on SQLite or Cloudflare.',
      favicon: '/favicon.svg',
      logo: { src: './src/assets/logo.svg', alt: '' },
      social: [
        { icon: 'github', label: 'GitHub', href: 'https://github.com/kjmin-dev/lumen-sync' },
      ],
      customCss: ['./src/styles/site.css'],
      expressiveCode: { shiki: { langAlias: { caddyfile: 'txt' } } },
      plugins: [
        starlightLlmsTxt({
          projectName: 'Lumen Sync',
          description:
            'Lumen Sync keeps a copy of the data in every client. Writes apply at once, work offline, and are merged field by field by an authority: the Rust server lumen-sync-server on SQLite, or @lumen-sync/edge on Cloudflare. @lumen-sync/core is the TypeScript client, with bindings for React, Solid, Vue, and Svelte. The packages are in alpha.',
          optionalLinks: Object.entries(GUIDES).map(([slug, description]) => ({
            label: `${slug}.md`,
            url: new URL(`/${slug}.md`, site).href,
            description,
          })),
          promote: ['index*', 'getting-started*', 'api*'],
          customSelectors: { all: ['lumen-demo', '.demo-caption'] },
        }),
      ],
      sidebar: [
        {
          label: 'Guides',
          items: ['getting-started', 'authorization', 'operations'],
        },
        { label: 'Reference', items: ['api', { slug: 'design', label: 'Design' }] },
        {
          label: 'Project',
          items: [
            { label: 'Releases', link: 'https://github.com/kjmin-dev/lumen-sync/releases' },
            {
              label: 'Report a problem',
              link: 'https://github.com/kjmin-dev/lumen-sync/issues',
            },
          ],
        },
      ],
    }),
  ],
  vite: {
    resolve: {
      alias: {
        '@lumen-sync/core': fileURLToPath(
          new URL('../../packages/core/src/index.ts', import.meta.url),
        ),
      },
    },
    // sqlite-wasm fetches `sqlite3.wasm` next to its own module, which pre-bundling would break.
    optimizeDeps: { exclude: ['@sqlite.org/sqlite-wasm'] },
  },
});
