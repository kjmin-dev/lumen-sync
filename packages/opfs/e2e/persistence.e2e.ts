import { fileURLToPath } from 'node:url';
import { HttpSyncTransport, SyncEngine, syncOnce } from '@lumen-sync/core';
import { type Browser, type BrowserContext, chromium, type Page } from 'playwright';
import { createServer, type ViteDevServer } from 'vite';
import { afterAll, beforeAll, describe, expect, inject, it } from 'vitest';
import type setup from '../../core/e2e/authority.setup.js';
import type { Lumen } from './fixture/main.js';

declare global {
  var lumen: Lumen;
}

// `authorityUrl` comes from the shared global setup.
type _ProvidedBy = typeof setup;

const ROWS = 5_000;
/** Generous for shared CI runners; measured times are logged. */
const HYDRATE_BUDGET_MS = 1_500;

let vite: ViteDevServer;
let browser: Browser;
let origin: string;

beforeAll(async () => {
  const authority = inject('authorityUrl');
  vite = await createServer({
    configFile: false,
    root: fileURLToPath(new URL('fixture/', import.meta.url)),
    logLevel: 'error',
    server: {
      host: '127.0.0.1',
      port: 0,
      // Same-origin for the authority: the `Host` header passes through unchanged.
      proxy: { '/v1': { target: authority, ws: true } },
      fs: { allow: [fileURLToPath(new URL('../../../', import.meta.url))] },
    },
    // sqlite-wasm loads `sqlite3.wasm` relative to its own module.
    optimizeDeps: { exclude: ['@sqlite.org/sqlite-wasm'] },
    worker: { format: 'es' },
  });
  await vite.listen();
  origin = vite.resolvedUrls?.local[0] ?? '';
  browser = await chromium.launch();
});

afterAll(async () => {
  await browser?.close();
  await vite?.close();
});

async function openTab(context: BrowserContext): Promise<Page> {
  const page = await context.newPage();
  const errors: string[] = [];
  page.on('pageerror', (error) => errors.push(error.message));
  await page.goto(origin);
  await page.waitForFunction(() => 'lumen' in globalThis);
  expect(errors).toEqual([]);
  return page;
}

async function authorityVersion(): Promise<number> {
  const response = await fetch(`${inject('authorityUrl')}/healthz`);
  const body: unknown = await response.json();
  if (typeof body !== 'object' || body === null || !('serverVersion' in body)) {
    throw new Error('unexpected /healthz body');
  }
  return Number(body.serverVersion);
}

describe('OPFS replica persistence in Chromium', () => {
  it('survives closing the tab offline, hydrates at once, and syncs cleanly on reconnect', async () => {
    const name = `m3-${Date.now()}`;
    const context = await browser.newContext();
    const versionBefore = await authorityVersion();

    // Tab 1: a new replica writes 5,000 rows while offline, then the tab is closed without
    // closing the replica (as a user closing the tab would).
    const first = await openTab(context);
    const created = await first.evaluate((n) => lumen.open(n), name);
    expect(created).toMatchObject({ restored: false, rows: 0, pending: 0 });
    const wrote = await first.evaluate((n) => lumen.mutateMany(n, 'offline'), ROWS);
    const written = await first.evaluate(() => lumen.snapshot());
    expect(written).toMatchObject({ rows: ROWS, pending: ROWS, pushable: ROWS, sessions: 0 });
    await first.close();

    // Tab 2, still offline: the replica is back, queryable before any network round trip.
    const second = await openTab(context);
    const reopened = await second.evaluate((n) => lumen.open(n), name);
    expect(reopened).toMatchObject({
      restored: true,
      clientId: created.clientId,
      rows: ROWS,
      digest: written.digest,
      pending: ROWS,
      pushable: ROWS,
      serverVersion: 0,
      sessions: 0,
      connection: 'offline',
    });
    expect(await authorityVersion()).toBe(versionBefore);
    expect(reopened.hydrateMs).toBeLessThan(HYDRATE_BUDGET_MS);

    // Reconnect: everything is pushed once, retired by a complete page, and saved.
    const synced = await second.evaluate(() => lumen.sync());
    expect(synced).toMatchObject({ rows: ROWS, pending: 0, digest: written.digest });
    expect(synced.authorityId).toMatch(/^[0-9a-f]{32}$/);
    expect(await authorityVersion()).toBe(versionBefore + ROWS);
    const rows = await second.evaluate(() => lumen.rows());

    // A fresh replica sees exactly what the browser replica shows.
    const observer = new SyncEngine(`observer-${name}`, 9);
    await syncOnce(observer, new HttpSyncTransport(inject('authorityUrl')));
    expect(observer.queryTable('items').filter((r) => r.id.startsWith('offline-'))).toEqual(rows);
    await second.evaluate(() => lumen.close());
    await second.close();

    // Tab 3: the synced state was saved too; reconnecting pushes nothing.
    const third = await openTab(context);
    const resumed = await third.evaluate((n) => lumen.open(n), name);
    expect(resumed).toMatchObject({
      restored: true,
      pending: 0,
      serverVersion: synced.serverVersion,
      authorityId: synced.authorityId,
      digest: written.digest,
    });
    const again = await third.evaluate(() => lumen.sync());
    expect(again).toMatchObject({ pending: 0, digest: written.digest });
    expect(await authorityVersion()).toBe(versionBefore + ROWS);
    await third.close();
    await context.close();

    console.info(
      `OPFS: ${ROWS} offline writes in ${wrote.mutateMs.toFixed(0)} ms + flush ${wrote.flushMs.toFixed(0)} ms; ` +
        `hydrate after reopen ${reopened.hydrateMs.toFixed(0)} ms; reconnect sync ${synced.syncMs.toFixed(0)} ms`,
    );
  });

  it('lets one tab at a time open a replica', async () => {
    const name = `lock-${Date.now()}`;
    const context = await browser.newContext();
    const holder = await openTab(context);
    await holder.evaluate((n) => lumen.open(n), name);
    const other = await openTab(context);
    expect(await other.evaluate((n) => lumen.tryOpen(n, 200), name)).toBe('replica_locked');
    await holder.close();
    expect(await other.evaluate((n) => lumen.tryOpen(n, 2_000), name)).toBe('opened');
    await context.close();
  });
});
