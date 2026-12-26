# Documentation site

An [Astro Starlight](https://starlight.astro.build) site made from the guides in [`docs`](../../docs).

```sh
pnpm dev:docs         # http://localhost:4321
mise run check:site   # build it, then check its links and files
```

- `scripts/generate.mjs` turns the guides into pages. Edit the guides, not the pages, which git ignores. A new guide needs an entry in `GUIDES` there and in the sidebar in `astro.config.mjs`.
- `src/content/docs/index.mdx` is the landing page. Its demo in `src/demo` runs `SyncEngine` and `SqliteAuthority` from this repository in the browser. Only the network between them is simulated, so the site needs no server.
- `llms.txt`, `llms-full.txt`, and a Markdown copy of each guide, such as `/api.md`, are for coding agents.

## Deploying

The **Docs** workflow puts the site on Cloudflare Workers, at the address in `wrangler.jsonc`. It needs to be set up once:

1. In Cloudflare, create an API token from the template _Edit Cloudflare Workers_. Limit it to the account and to the zone of the address.
2. On GitHub, create the environment `cloudflare`, allow it for the branch `main` only, and give it the secrets `CLOUDFLARE_API_TOKEN` and `CLOUDFLARE_ACCOUNT_ID`.
3. Run the workflow: `gh workflow run docs.yml`.
4. To deploy every change of `main` from then on: `gh variable set DOCS_DEPLOY --body true`.

The address also appears in `.github/workflows/docs.yml`. Change both together.
