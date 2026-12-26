import { type ChildProcess, spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import { connect, createServer, type Server, type Socket } from 'node:net';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

/** Shared helpers for the end-to-end suites: authority processes, a TCP proxy, and polling. */

const defaultBinary = fileURLToPath(
  new URL('../../../target/debug/lumen-sync-server', import.meta.url),
);

export interface Authority {
  readonly url: string;
  readonly child: ChildProcess;
}

export function authorityBinary(): string {
  const binary = process.env['LUMEN_SYNC_SERVER_BIN'] ?? defaultBinary;
  if (!existsSync(binary)) {
    throw new Error(`${binary} not found; run \`cargo build -p lumen-sync-server\` first`);
  }
  return binary;
}

/** Starts `lumen-sync-server` on a free port with an in-memory database. */
export function spawnAuthority(args: readonly string[]): Promise<Authority> {
  return spawnServer(authorityBinary(), ['--db', ':memory:', '--listen', '127.0.0.1:0', ...args]);
}

/** Starts `crates/lumen-sync-server/examples/policy_server.rs` on a free port. */
export function spawnPolicyServer(): Promise<Authority> {
  const binary = join(dirname(authorityBinary()), 'examples', 'policy_server');
  if (!existsSync(binary)) {
    throw new Error(
      `${binary} not found; run \`cargo build -p lumen-sync-server --example policy_server\` first`,
    );
  }
  return spawnServer(binary, ['127.0.0.1:0']);
}

async function spawnServer(binary: string, args: readonly string[]): Promise<Authority> {
  const child = spawn(binary, args, {
    stdio: ['ignore', 'pipe', 'inherit'],
    env: { ...process.env, RUST_LOG: 'warn' },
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
  return { url, child };
}

/** Signals the server and requires a clean exit (graceful drain + WAL checkpoint). */
export async function stopAuthority(
  authority: Authority,
  signal: 'SIGTERM' | 'SIGINT' = 'SIGTERM',
): Promise<void> {
  const { child } = authority;
  if (child.exitCode !== null) return;
  const exited = new Promise<number | null>((resolve) => child.once('exit', resolve));
  child.kill(signal);
  const code = await exited;
  if (code !== 0) throw new Error(`lumen-sync-server exited with ${code} after ${signal}`);
}

export interface Proxy {
  readonly url: string;
  /** Resets every live connection, as a flaky network would. Returns how many it cut. */
  readonly resetAll: () => number;
  /** Sends new connections to another authority (existing ones keep their target). */
  readonly retarget: (target: string) => void;
  readonly close: () => Promise<void>;
}

/** TCP proxy in front of an authority. */
export async function startProxy(target: string): Promise<Proxy> {
  let upstream = new URL(target);
  const sockets = new Set<Socket>();
  const server: Server = createServer((inbound) => {
    const outbound = connect(Number(upstream.port), upstream.hostname);
    sockets.add(inbound);
    sockets.add(outbound);
    const cleanup = () => {
      inbound.destroy();
      outbound.destroy();
      sockets.delete(inbound);
      sockets.delete(outbound);
    };
    for (const socket of [inbound, outbound]) {
      socket.on('error', cleanup);
      socket.on('close', cleanup);
    }
    inbound.pipe(outbound);
    outbound.pipe(inbound);
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('proxy has no port');
  return {
    url: `http://127.0.0.1:${address.port}`,
    resetAll: () => {
      const count = sockets.size;
      for (const socket of sockets) socket.resetAndDestroy();
      sockets.clear();
      return count;
    },
    retarget: (next) => {
      upstream = new URL(next);
    },
    close: () =>
      new Promise<void>((resolve) => {
        for (const socket of sockets) socket.destroy();
        server.close(() => resolve());
      }),
  };
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** Resolves once `predicate` holds, polling every few milliseconds. */
export async function until(
  predicate: () => boolean,
  what: string,
  timeoutMs = 15_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  const poll = async (): Promise<void> => {
    if (predicate()) return;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(2);
    return poll();
  };
  return poll();
}

export function wsUrlOf(base: string): string {
  return `${base.replace(/^http/, 'ws')}/v1/ws`;
}
