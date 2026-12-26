# Releasing

Seven npm packages and the `lumen-sync-server` binaries share one version. The Rust crates have it too, but are not published to crates.io.

| Where           | What                                                                                 |
| --------------- | ------------------------------------------------------------------------------------ |
| npm             | `@lumen-sync/core`, `edge`, `opfs`, `react`, `solid`, `svelte`, and `vue`            |
| GitHub releases | `lumen-sync-server` for Linux (x86-64, Arm) and macOS (Apple silicon), and checksums |

## Making a release

1. Pull requests that change a package add a changeset: `pnpm changeset` asks for the bump and a changelog line.
2. On a branch, `pnpm version-packages` turns the changesets into a version and changelogs, for npm and Cargo alike. Open a pull request with the result.
3. Merging it starts the **Release** workflow. It compares `main` with npm and GitHub, publishes the missing packages, builds the server, and creates the tag and the GitHub release with the changelogs as notes.

The workflow does nothing while changesets are waiting. After a failure, run it again by hand (`gh workflow run release.yml`): it skips what is already published.

`pnpm release:check` packs every package and looks for what would break for its users: missing files, source maps without sources, unresolved `workspace:` ranges, and packages that Node cannot import. CI runs it on every pull request.

### Prereleases

The packages are in Changesets' prerelease mode, so versions look like `0.1.0-alpha.0`. `pnpm changeset pre exit` before `version-packages` makes the next version a stable one. Until npm has a stable version, prereleases get the dist-tag `latest`; after that, `next`.

## Setting up npm

CI stores no npm token. It uses [trusted publishing](https://docs.npmjs.com/trusted-publishers): npm accepts a short-lived identity from this repository's `release.yml`. Tokens that skip two-factor authentication [stop publishing on 28 February 2027](https://blog.github.com/changelog/2026-12-14-npm-ending-bypass-2fa-direct-publishing-feb-28-2027-whats-next-ga/); trusted publishing is not affected.

npm can only trust a workflow for a package that exists, so the first version is published by hand:

1. On npm, create the organization `lumen-sync` (free for public packages) and turn on two-factor authentication.
2. On an up-to-date `main`:

   ```sh
   npm login
   mise run check:js
   pnpm release:publish
   gh workflow run release.yml # the tag, the server binaries, and the GitHub release
   ```

Before the second version:

1. On GitHub, create the environment `npm` with yourself as required reviewer, limited to `main`. Without it, everything merged to `main` is published unasked.
2. In the settings of each package on npm, add a trusted publisher: GitHub Actions, `kjmin-dev`, `lumen-sync`, `release.yml`, environment `npm`. Allow `npm publish`; by default only staged publishing is allowed. npm drops the entry if nothing is published with it **within two days**, so do this right before a release.
3. Set the repository variable that turns publishing on: `gh variable set NPM_PUBLISH --body true`.
4. After that release, set each package's publishing access to _Require two-factor authentication and disallow tokens_.
