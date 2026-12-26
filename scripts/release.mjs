// Release tooling, described in docs/releasing.md.
//
//   node scripts/release.mjs check                 validate what npm would receive (after a build)
//   node scripts/release.mjs plan                  what a release would publish and tag
//   node scripts/release.mjs publish [--dry-run]   publish the versions npm does not have
//   node scripts/release.mjs notes                 release notes, from the changelogs
//   node scripts/release.mjs sync-cargo            give the Rust crates the packages' version

import { execFileSync, spawnSync } from 'node:child_process';
import {
  appendFileSync,
  existsSync,
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, posix, resolve } from 'node:path';

const root = resolve(import.meta.dirname, '..');
const REGISTRY = 'https://registry.npmjs.org';
const DOCS = ['package.json', 'README.md', 'LICENSE', 'CHANGELOG.md'];

const readJson = (path) => JSON.parse(readFileSync(path, 'utf8'));

/** Publishable packages, each after the ones it depends on. */
function readPackages() {
  const all = [];
  for (const dir of readdirSync(join(root, 'packages'))) {
    const path = join(root, 'packages', dir);
    if (!existsSync(join(path, 'package.json'))) continue;
    const manifest = readJson(join(path, 'package.json'));
    if (manifest.private !== true) all.push({ dir, path, manifest });
  }
  const ordered = new Set();
  const visit = (entry) => {
    for (const name of Object.keys(entry.manifest.dependencies ?? {})) {
      const dependency = all.find((other) => other.manifest.name === name);
      if (dependency && !ordered.has(dependency)) visit(dependency);
    }
    ordered.add(entry);
  };
  for (const entry of all) visit(entry);
  return [...ordered];
}

const packages = readPackages();
const { version } = packages[0].manifest;

/** Changesets that no version includes yet. While in prerelease mode, used ones stay around. */
function pendingChangesets() {
  const pre = join(root, '.changeset/pre.json');
  const used = new Set(existsSync(pre) ? readJson(pre).changesets : []);
  return readdirSync(join(root, '.changeset'))
    .filter((file) => file.endsWith('.md') && file !== 'README.md')
    .map((file) => file.slice(0, -'.md'.length))
    .filter((name) => !used.has(name));
}

/** Packs a package as it is published, with `workspace:` ranges resolved. */
function pack({ path }, destination) {
  const args = ['pack', '--pack-destination', destination, '--json'];
  const result = JSON.parse(execFileSync('pnpm', args, { cwd: path, encoding: 'utf8' }));
  return resolve(destination, (Array.isArray(result) ? result[0] : result).filename);
}

function withScratch(run) {
  const scratch = mkdtempSync(join(tmpdir(), 'lumen-sync-release-'));
  try {
    return run(scratch);
  } finally {
    rmSync(scratch, { recursive: true, force: true });
  }
}

function exportTargets(value) {
  if (typeof value === 'string') return [value];
  return Object.values(value ?? {}).flatMap(exportTargets);
}

/** Resolves the module that only exists inside Workers, so that Node can load the edge package. */
const WORKERS_STUB = `import { registerHooks } from 'node:module';
registerHooks({
  resolve: (name, context, next) =>
    name === 'cloudflare:workers'
      ? { url: 'data:text/javascript,export class DurableObject {}', shortCircuit: true }
      : next(name, context),
});`;

/** Why Node cannot import the package by its name, or `null`. */
function importError({ path, manifest }) {
  const script = `await import(${JSON.stringify(manifest.name)})`;
  const hooks = `data:text/javascript,${encodeURIComponent(WORKERS_STUB)}`;
  const args = ['--import', hooks, '--input-type=module', '--eval', script];
  const { status, stderr } = spawnSync(process.execPath, args, { cwd: path, encoding: 'utf8' });
  return status === 0 ? null : stderr.trim();
}

/** Source maps whose sources are not in the package. */
function brokenSourceMaps(directory, files) {
  return files
    .filter((file) => file.endsWith('.map'))
    .flatMap((file) =>
      readJson(join(directory, file)).sources.map((source) => ({
        file,
        source: posix.normalize(posix.join(posix.dirname(file), source)),
      })),
    )
    .filter(({ source }) => !files.includes(source));
}

function checkPackage(entry, scratch) {
  const { dir, manifest } = entry;
  const problems = [];
  if (manifest.version !== version) problems.push(`version is not ${version}, like the others`);
  if (manifest.license !== 'MIT') problems.push('license is not MIT');
  if (manifest.repository?.directory !== `packages/${dir}`) {
    problems.push(`repository.directory is not packages/${dir}`);
  }
  if (manifest.publishConfig?.access !== 'public') problems.push('publishConfig.access is missing');

  const unpacked = join(scratch, dir);
  const tarball = pack(entry, unpacked);
  execFileSync('tar', ['-xzf', tarball, '-C', unpacked]);
  const content = join(unpacked, 'package');
  const files = readdirSync(content, { recursive: true, withFileTypes: true })
    .filter((file) => file.isFile())
    .map((file) => posix.relative(content, posix.join(file.parentPath, file.name)));

  for (const file of DOCS) {
    if (!files.includes(file)) problems.push(`${file} is not in the package`);
  }
  const stray = files.filter((file) => !DOCS.includes(file) && !/^(dist|src)\//.test(file));
  if (stray.length > 0) problems.push(`unexpected files: ${stray.join(', ')}`);
  for (const target of new Set([
    manifest.main,
    manifest.types,
    ...exportTargets(manifest.exports),
  ])) {
    if (!files.includes(posix.normalize(target))) problems.push(`${target} is not in the package`);
  }
  for (const { file, source } of brokenSourceMaps(content, files)) {
    problems.push(`${file} points at ${source}, which is not in the package`);
  }
  const packed = readJson(join(content, 'package.json'));
  const ranges = Object.entries({ ...packed.dependencies, ...packed.peerDependencies });
  for (const [name, range] of ranges) {
    if (/^(workspace|catalog):/.test(range)) problems.push(`${name}@${range} is not resolved`);
  }
  const unloadable = importError(entry);
  if (unloadable) problems.push(`Node cannot import it: ${unloadable}`);
  if (problems.length === 0) console.log(`ok ${manifest.name}@${version} (${files.length} files)`);
  return problems.map((problem) => `${manifest.name}: ${problem}`);
}

function cargoVersion() {
  const manifest = readFileSync(join(root, 'Cargo.toml'), 'utf8');
  return /^\[workspace\.package\]\nversion = "([^"]+)"/m.exec(manifest)?.[1];
}

function check() {
  const problems = withScratch((scratch) =>
    packages.flatMap((entry) => checkPackage(entry, scratch)),
  );
  if (cargoVersion() !== version) {
    problems.push(`Cargo.toml is at ${cargoVersion()}, not ${version}: run sync-cargo`);
  }
  for (const problem of problems) console.error(`error: ${problem}`);
  if (problems.length > 0) process.exitCode = 1;
}

/** What npm knows about a package; `null` if it does not have it. */
async function registryEntry(name) {
  const response = await fetch(`${REGISTRY}/${name.replace('/', '%2F')}`, {
    headers: { accept: 'application/vnd.npm.install-v1+json' },
  });
  if (response.status === 404) return null;
  if (!response.ok) throw new Error(`npm answered ${response.status} for ${name}`);
  return response.json();
}

function isTagged() {
  const args = ['ls-remote', '--tags', 'origin', `refs/tags/v${version}`];
  return execFileSync('git', args, { cwd: root, encoding: 'utf8' }).trim() !== '';
}

async function readPlan() {
  const entries = await Promise.all(packages.map(({ manifest }) => registryEntry(manifest.name)));
  const missing = packages.filter((_, i) => !entries[i]?.versions[version]);
  const stable = entries.some((entry) => entry && !entry['dist-tags'].latest.includes('-'));
  const changesets = pendingChangesets();
  return {
    missing,
    changesets,
    /** Pending changesets mean that the version in the manifests is not the final one. */
    final: changesets.length === 0,
    // Until there is a stable version, a plain `npm install` should find the newest prerelease.
    distTag: version.includes('-') && stable ? 'next' : 'latest',
  };
}

async function plan() {
  const { missing, changesets, final, distTag } = await readPlan();
  const tagged = isTagged();
  console.log(`version ${version} (dist-tag ${distTag})`);
  for (const { manifest } of missing) console.log(`  not on npm: ${manifest.name}`);
  if (!tagged) console.log(`  not on GitHub: v${version}`);
  if (!final) console.log(`  waiting for pnpm version-packages: ${changesets.join(', ')}`);
  const { GITHUB_OUTPUT, GITHUB_ACTIONS, NPM_PUBLISH } = process.env;
  const incomplete = final && missing.length > 0;
  if (GITHUB_ACTIONS && incomplete && NPM_PUBLISH !== 'true') {
    console.log(`::notice::${version} is not on npm, and publishing is off: docs/releasing.md`);
  }
  if (GITHUB_OUTPUT) {
    const output = { version, publish: incomplete, release: final && !tagged };
    const lines = Object.entries(output).map(([key, value]) => `${key}=${value}\n`);
    appendFileSync(GITHUB_OUTPUT, lines.join(''));
  }
}

async function publish(dryRun) {
  const { missing, changesets, final, distTag } = await readPlan();
  if (!final) throw new Error(`run pnpm version-packages first: ${changesets.join(', ')}`);
  withScratch((scratch) => {
    // Dependencies go first, so no published package ever points at a missing version.
    for (const entry of missing) {
      const args = ['publish', pack(entry, scratch), '--access', 'public', '--tag', distTag];
      if (process.env.ACTIONS_ID_TOKEN_REQUEST_URL) args.push('--provenance');
      if (dryRun) args.push('--dry-run');
      execFileSync('npm', args, { cwd: root, stdio: 'inherit' });
    }
  });
  if (missing.length === 0) console.log(`npm has every package at ${version}`);
}

function notes() {
  for (const { path, manifest } of packages) {
    const file = join(path, 'CHANGELOG.md');
    const sections = existsSync(file) ? readFileSync(file, 'utf8').split(/^## /m) : [];
    const section = sections.find((text) => text.startsWith(`${version}\n`));
    const body = section?.slice(version.length).trim();
    if (body) console.log(`## ${manifest.name}\n\n${body}\n`);
  }
}

function syncCargo() {
  const file = join(root, 'Cargo.toml');
  const manifest = readFileSync(file, 'utf8');
  const pattern = /^(\[workspace\.package\]\nversion = )"[^"]+"/m;
  writeFileSync(file, manifest.replace(pattern, `$1"${version}"`));
  execFileSync('cargo', ['update', '--workspace', '--quiet'], { cwd: root, stdio: 'inherit' });
}

const [command, ...options] = process.argv.slice(2);
const commands = {
  check,
  plan,
  publish: () => publish(options.includes('--dry-run')),
  notes,
  'sync-cargo': syncCargo,
};
if (!Object.hasOwn(commands, command ?? '')) {
  console.error(`usage: node scripts/release.mjs ${Object.keys(commands).join(' | ')}`);
  process.exit(2);
}
await commands[command]();
