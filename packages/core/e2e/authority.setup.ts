import { type ChildProcess, spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import type { TestProject } from 'vitest/node';

declare module 'vitest' {
  export interface ProvidedContext {
    /** Open authority. Small pull pages so suites exercise pagination. */
    authorityUrl: string;
    /** Authority started with `--auth-token`. */
    securedAuthorityUrl: string;
    authToken: string;
  }
}

/** Pull page size of the e2e authorities, small enough that suites exercise pagination. */
export const E2E_PULL_PAGE = 50;
const AUTH_TOKEN = 'e2e-token-0123456789abcdef';

const defaultBinary = fileURLToPath(
  new URL('../../../target/debug/lumen-sync-server', import.meta.url),
);

async function spawnAuthority(
  binary: string,
  extraArgs: readonly string[],
): Promise<{ readonly url: string; readonly child: ChildProcess }> {
  const child = spawn(
    binary,
    [
      '--db',
      ':memory:',
      '--listen',
      '127.0.0.1:0',
      '--max-pull-records',
      String(E2E_PULL_PAGE),
      ...extraArgs,
    ],
    { stdio: ['ignore', 'pipe', 'inherit'], env: { ...process.env, RUST_LOG: 'warn' } },
  );
  const url = await new Promise<string>((resolve, reject) => {
    let buffered = '';
    const timer = setTimeout(() => reject(new Error('lumen-sync-server did not start')), 15_000);
    child.once('exit', (code) => reject(new Error(`lumen-sync-server exited early (${code})`)));
    child.stdout?.setEncoding('utf8');
    child.stdout?.on('data', (chunk: string) => {
      buffered += chunk;
      const match = /listening on (http:\/\/\S+)/.exec(buffered);
      if (match?.[1]) {
        clearTimeout(timer);
        resolve(match[1]);
      }
    });
  });
  return { url, child };
}

async function stop(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null) return;
  const exited = new Promise<number | null>((resolve) => child.once('exit', resolve));
  child.kill('SIGTERM');
  const code = await exited;
  if (code !== 0) throw new Error(`lumen-sync-server exited with ${code} after SIGTERM`);
}

/** Spawns `lumen-sync-server` instances on free ports and shares their URLs with every suite. */
export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  const binary = process.env['LUMEN_SYNC_SERVER_BIN'] ?? defaultBinary;
  if (!existsSync(binary)) {
    throw new Error(`${binary} not found; run \`cargo build -p lumen-sync-server\` first`);
  }
  const [open, secured] = await Promise.all([
    spawnAuthority(binary, []),
    spawnAuthority(binary, ['--auth-token', AUTH_TOKEN]),
  ]);
  project.provide('authorityUrl', open.url);
  project.provide('securedAuthorityUrl', secured.url);
  project.provide('authToken', AUTH_TOKEN);

  // Both servers must shut down cleanly on SIGTERM (graceful drain + WAL checkpoint).
  return async () => {
    await Promise.all([stop(open.child), stop(secured.child)]);
  };
}
