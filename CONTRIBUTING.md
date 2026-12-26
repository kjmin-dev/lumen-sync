# Contributing to Lumen Sync

## Prerequisites

Install [mise](https://mise.jdx.dev), then install the pinned toolchains:

```sh
mise trust
mise install
```

## Verification before submitting a pull request

Run the full check suite enforced by CI:

```sh
mise run fmt
mise run check
```

A change that users of an npm package can notice needs a changeset, `pnpm changeset` ([docs/releasing.md](docs/releasing.md)).

Read [AGENTS.md](AGENTS.md) and [docs/design.md](docs/design.md) before modifying HLC ordering, watermark transactions, or `SyncFrame` wire tags.

After an intentional `SyncFrame` wire change, regenerate the shared byte fixtures and commit them with the Rust and TypeScript codec changes:

```sh
LUMEN_SYNC_BLESS=1 cargo test -p lumen-sync-core --test wire_fixtures
```
