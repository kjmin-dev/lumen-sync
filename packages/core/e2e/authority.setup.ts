import { type ChildProcess, spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import type { TestProject } from 'vitest/node';

declare module 'vitest' {
  export interface ProvidedContext {
    authorityUrl: string;
  }
}

const defaultBinary = fileURLToPath(
  new URL('../../../target/debug/lumen-sync-server', import.meta.url),
);

/** Spawns `lumen-sync-server` on a free port and shares its base URL with every e2e file. */
export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  const binary = process.env['LUMEN_SYNC_SERVER_BIN'] ?? defaultBinary;
  if (!existsSync(binary)) {
    throw new Error(`${binary} not found; run \`cargo build -p lumen-sync-server\` first`);
  }
  const child: ChildProcess = spawn(binary, ['--db', ':memory:', '--listen', '127.0.0.1:0'], {
    stdio: ['ignore', 'pipe', 'inherit'],
  });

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
  project.provide('authorityUrl', url);

  return async () => {
    if (child.exitCode !== null) return;
    const exited = new Promise((resolve) => child.once('exit', resolve));
    child.kill('SIGTERM');
    await exited;
  };
}
