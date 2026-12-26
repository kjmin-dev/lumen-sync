export interface PeerPresence {
  readonly room: string;
  readonly clientId: string;
  readonly cursorX: number;
  readonly cursorY: number;
  readonly selectionId: string | null;
  readonly updatedAtMs: number;
}

/** Peers by room: one that joined several rooms has a cursor of its own in each. */
export class PresenceRoom {
  private readonly ttlMs: number;
  private readonly rooms = new Map<string, Map<string, PeerPresence>>();

  constructor(ttlMs = 15_000) {
    this.ttlMs = ttlMs;
  }

  upsert(presence: PeerPresence): void {
    let peers = this.rooms.get(presence.room);
    if (!peers) {
      peers = new Map();
      this.rooms.set(presence.room, peers);
    }
    peers.set(presence.clientId, presence);
  }

  /** Forgets one peer of `room`, or everyone in it. */
  remove(room: string, clientId?: string): void {
    if (clientId === undefined) this.rooms.delete(room);
    else this.rooms.get(room)?.delete(clientId);
  }

  /** Peers seen within the TTL, in `room` or in every room (one entry per room and client). */
  activePeers(nowMs: number, room?: string): readonly PeerPresence[] {
    const result: PeerPresence[] = [];
    for (const [name, peers] of this.rooms) {
      if (room !== undefined && name !== room) continue;
      for (const [id, peer] of peers) {
        if (nowMs - peer.updatedAtMs <= this.ttlMs) result.push(peer);
        else peers.delete(id);
      }
      if (peers.size === 0) this.rooms.delete(name);
    }
    return result;
  }
}
