import { spawnAuthority, stopAuthority } from './harness.js';
import { registerResyncSuite } from './resync.suite.js';

registerResyncSuite('lumen-sync-server', async (options) => {
  const args: string[] = [];
  if (options?.maxPullRecords !== undefined) {
    args.push('--max-pull-records', String(options.maxPullRecords));
  }
  if (options?.tombstoneRetentionMs !== undefined) {
    args.push('--tombstone-retention-ms', String(options.tombstoneRetentionMs));
  }
  if (options?.compactionIntervalMs !== undefined) {
    args.push('--compaction-interval-ms', String(options.compactionIntervalMs));
  }
  const started = await spawnAuthority(args);
  return {
    url: started.url,
    stop: () => stopAuthority(started),
  };
});
