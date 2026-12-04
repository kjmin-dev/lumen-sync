import type { TestProject } from 'vitest/node';
import { authorityBinary, spawnAuthority, stopAuthority } from './harness.js';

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

/** Spawns `lumen-sync-server` instances on free ports and shares their URLs with every suite. */
export default async function setup(project: TestProject): Promise<() => Promise<void>> {
  authorityBinary();
  const page = ['--max-pull-records', String(E2E_PULL_PAGE)];
  const [open, secured] = await Promise.all([
    spawnAuthority(page),
    spawnAuthority([...page, '--auth-token', AUTH_TOKEN]),
  ]);
  project.provide('authorityUrl', open.url);
  project.provide('securedAuthorityUrl', secured.url);
  project.provide('authToken', AUTH_TOKEN);

  // Both servers must shut down cleanly on SIGTERM (graceful drain + WAL checkpoint).
  return async () => {
    await Promise.all([stopAuthority(open), stopAuthority(secured)]);
  };
}
