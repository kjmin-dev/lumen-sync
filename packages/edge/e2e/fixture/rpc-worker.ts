import { SyncEngine, syncOnce } from '@lumen-sync/core';
import { EdgeSyncCoordinator } from '../../src/index.js';

export { EdgeSyncCoordinator };

interface Env {
  readonly SYNC_COORDINATOR: DurableObjectNamespace<EdgeSyncCoordinator>;
}

/** Writes and reads as another Worker would, with the coordinator's stub as the transport. */
export default {
  async fetch(_request, env) {
    const stub = env.SYNC_COORDINATOR.getByName('rpc');
    const writer = new SyncEngine('writer', 1);
    writer.mutate('t', 'x', { v: 1 });
    await syncOnce(writer, stub);
    // The next round meets another authority, and has to recognize the refusal by its code.
    const authorityId = await stub.rotateAuthorityId();
    writer.mutate('t', 'y', { v: 2 });
    const { resyncs } = await syncOnce(writer, stub);
    // Writes only: an empty shape loads no rows.
    const sender = new SyncEngine('sender', 3);
    sender.setShape({ tables: [] });
    sender.mutate('t', 'z', { v: 3 });
    await syncOnce(sender, stub);
    const reader = new SyncEngine('reader', 2);
    await syncOnce(reader, stub);
    return Response.json({
      resyncs,
      followed: writer.authorityId === authorityId,
      pending: writer.getStatus().pendingCount,
      sent: [sender.getStatus().pendingCount, sender.queryTable('t').length],
      rows: reader.queryTable('t'),
    });
  },
} satisfies ExportedHandler<Env>;
