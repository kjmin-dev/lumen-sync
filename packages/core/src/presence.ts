export interface PeerPresence {
  readonly clientId: string;
  readonly cursorX: number;
  readonly cursorY: number;
  readonly selectionId: string | null;
  readonly updatedAtMs: number;
}

export class PresenceRoom {
  private readonly ttlMs: number;
  private readonly peers = new Map<string, PeerPresence>();

  constructor(ttlMs = 15_000) {
    this.ttlMs = ttlMs;
  }

  upsert(presence: PeerPresence): void {
    this.peers.set(presence.clientId, presence);
  }

  activePeers(nowMs: number): readonly PeerPresence[] {
    const result: PeerPresence[] = [];
    for (const [id, peer] of this.peers.entries()) {
      if (nowMs - peer.updatedAtMs <= this.ttlMs) {
        result.push(peer);
      } else {
        this.peers.delete(id);
      }
    }
    return result;
  }
}
