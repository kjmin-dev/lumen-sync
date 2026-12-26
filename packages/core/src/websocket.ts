import type { RebaseOutcome, SyncEngine } from './engine.js';
import { checkIdentifier, DEFAULT_MUTATION_LIMITS, pushBatches } from './limits.js';
import { type PeerPresence, PresenceRoom } from './presence.js';
import { AUTHORITY_RESET_CODES, DEFAULT_PUSH_BATCH, DEFAULT_PUSH_BYTES } from './transport.js';
import { decodeFrame, encodeFrame, type PresenceState, type SyncFrame } from './wire.js';

/** Subprotocol the authority expects; it echoes it back on upgrade. */
export const WS_PROTOCOL = 'lumen-sync.v1';
/** Subprotocol prefix that carries the bearer token, since browsers cannot set headers here. */
export const WS_BEARER_PREFIX = 'lumen-sync.bearer.';

const OPEN = 1;

/** Protocol error, unsupported data, policy violation, message too big: resending will not help. */
const REFUSAL_CLOSE_CODES: ReadonlySet<number> = new Set([1002, 1003, 1008, 1009]);

/** A cursor coordinate as the wire carries it: a 32-bit integer. */
function coordinate(value: number): number {
  if (!Number.isFinite(value)) throw new RangeError('presence coordinates must be finite');
  return Math.min(0x7fff_ffff, Math.max(-0x8000_0000, Math.round(value)));
}

/** Events the client listens to, typed as in the DOM's `WebSocketEventMap`. */
export interface WebSocketEvents {
  readonly open: Event;
  readonly error: Event;
  readonly message: MessageEvent;
  readonly close: CloseEvent;
}

/** The part of the WHATWG `WebSocket` the client uses (browsers, Node 22+, Deno, Bun). */
export interface WebSocketLike {
  binaryType: 'blob' | 'arraybuffer';
  readonly readyState: number;
  addEventListener<K extends keyof WebSocketEvents>(
    type: K,
    listener: (event: WebSocketEvents[K]) => void,
  ): void;
  send(data: Uint8Array<ArrayBuffer>): void;
  close(code?: number, reason?: string): void;
}

export type WebSocketFactory = (url: string, protocols: string[]) => WebSocketLike;

/**
 * - `connecting`: handshake in progress.
 * - `open`: subscribed; deltas and presence stream in, pending writes stream out.
 * - `backoff`: waiting to reconnect after a drop.
 * - `offline`: the engine is partitioned (`setOnline(false)`); no socket is held.
 * - `failed`: the authority kept demanding resyncs (`maxResyncs` in a row without completing
 *   one); call `stop()` and investigate `lastError`.
 * - `stopped`: `stop()` was called or `start()` was never called.
 */
export type ConnectionState = 'connecting' | 'open' | 'backoff' | 'offline' | 'failed' | 'stopped';

export interface WebSocketSyncSnapshot {
  readonly connection: ConnectionState;
  /**
   * Consecutive failed attempts; reset by the first complete page of a session, or after a refusal
   * by the first `pong`.
   */
  readonly attempt: number;
  /** Sessions opened so far. */
  readonly sessions: number;
  readonly lastError: { readonly code: string; readonly message: string } | null;
  /** Round trip of the last `ping`/`pong`. */
  readonly rttMs: number | null;
  /** When the last `pong` arrived, so every sample is observable even if `rttMs` repeats. */
  readonly rttAtMs: number | null;
  /** Bumped on every peer presence frame, so snapshot subscribers re-read `presence`. */
  readonly presenceRevision: number;
}

export interface WebSocketSyncOptions {
  /** `ws(s)://host[:port]/v1/ws`. */
  readonly url: string;
  /** Bearer token for an authority started with `--auth-token`. */
  readonly token?: string;
  /** Defaults to `new globalThis.WebSocket(url, protocols)`. */
  readonly createSocket?: WebSocketFactory;
  /** First reconnect delay; doubles per failed attempt up to `maxBackoffMs`. */
  readonly initialBackoffMs?: number;
  readonly maxBackoffMs?: number;
  /** `ping` interval. The authority closes sessions idle for 60 s by default. */
  readonly heartbeatMs?: number;
  /** Drop and reconnect when nothing arrived for this long (half-open sockets). */
  readonly heartbeatTimeoutMs?: number;
  readonly maxPushBatch?: number;
  readonly maxPushBytes?: number;
  /** Rooms this replica may join. The authority allows 16 per session by default. */
  readonly maxPresenceRooms?: number;
  /** Consecutive resyncs started without one completing before the client gives up. */
  readonly maxResyncs?: number;
  readonly presenceTtlMs?: number;
  /** Jitter source in `[0, 1)`. */
  readonly random?: () => number;
  readonly now?: () => number;
}

function defaultSocket(url: string, protocols: string[]): WebSocketLike {
  return new globalThis.WebSocket(url, protocols);
}

/**
 * Keeps a `SyncEngine` subscribed to the authority over one multiplexed WebSocket
 * (`GET /v1/ws`): local writes are pushed at the end of the turn that made them, authoritative deltas are
 * rebased as soon as any replica commits, and `presence` frames are shared with the other
 * sessions in a room.
 *
 * Delivery is at-least-once with exactly-once effect: on every (re)connect the client
 * resubscribes from the engine's `pullCursor()` and resends every pushable mutation; the
 * authority deduplicates the ones it already committed. Pending mutations are retired only by
 * complete `pullDelta` pages, never by `pushAck`, so a dropped socket can lose nothing.
 *
 * When a page or an error shows that the base must be rebuilt (a new or restored authority, or
 * a compaction horizon the replica is behind), the client starts the engine's resync and opens a
 * fresh session from version 0, since pages already in flight answer the old cursor.
 */
export class WebSocketSyncClient {
  readonly presence: PresenceRoom;
  private readonly engine: SyncEngine;
  private readonly url: string;
  private readonly protocols: string[];
  private readonly createSocket: WebSocketFactory;
  private readonly initialBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly heartbeatMs: number;
  private readonly heartbeatTimeoutMs: number;
  private readonly maxPushBatch: number;
  private readonly maxPushBytes: number;
  private readonly maxPresenceRooms: number;
  private readonly maxResyncs: number;
  private readonly random: () => number;
  private readonly now: () => number;

  private started = false;
  private flushScheduled = false;
  private socket: WebSocketLike | null = null;
  /** Highest mutation id sent on the current socket, under numbering `sentEpoch`. */
  private sentThrough = 0;
  private sentEpoch = 0;
  /** `subscriptionEpoch` the current socket subscribed with. */
  private subscribedEpoch = 0;
  /** Cursor that the next page of the current socket continues from. */
  private pageCursor = 0;
  /** The authority refused something this client sent, and no session has outlived it yet. */
  private refused = false;
  /** Resyncs started since the last complete page. */
  private resyncStreak = 0;
  private lastInboundMs = 0;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private unsubscribeEngine: (() => void) | null = null;
  /** Latest presence per room, resent after reconnects and on every heartbeat. */
  private readonly ownPresence = new Map<string, PresenceState>();
  private snapshot: WebSocketSyncSnapshot = {
    connection: 'stopped',
    attempt: 0,
    sessions: 0,
    lastError: null,
    rttMs: null,
    rttAtMs: null,
    presenceRevision: 0,
  };
  private readonly listeners = new Set<() => void>();

  constructor(engine: SyncEngine, options: WebSocketSyncOptions) {
    this.engine = engine;
    this.url = options.url;
    this.protocols = [WS_PROTOCOL];
    if (options.token !== undefined) this.protocols.push(`${WS_BEARER_PREFIX}${options.token}`);
    this.createSocket = options.createSocket ?? defaultSocket;
    this.initialBackoffMs = options.initialBackoffMs ?? 250;
    this.maxBackoffMs = options.maxBackoffMs ?? 10_000;
    this.heartbeatMs = options.heartbeatMs ?? 10_000;
    this.heartbeatTimeoutMs = options.heartbeatTimeoutMs ?? this.heartbeatMs * 2.5;
    this.maxPushBatch = options.maxPushBatch ?? DEFAULT_PUSH_BATCH;
    this.maxPushBytes = options.maxPushBytes ?? DEFAULT_PUSH_BYTES;
    this.maxPresenceRooms = options.maxPresenceRooms ?? 16;
    this.maxResyncs = options.maxResyncs ?? 3;
    this.random = options.random ?? Math.random;
    this.now = options.now ?? Date.now;
    this.presence = new PresenceRoom(options.presenceTtlMs);
  }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  getSnapshot = (): WebSocketSyncSnapshot => this.snapshot;

  start(): void {
    if (this.started) return;
    this.started = true;
    this.update({ connection: 'offline', lastError: null });
    this.unsubscribeEngine = this.engine.subscribe(this.onEngineChange);
    this.onEngineChange();
  }

  stop(): void {
    if (!this.started) return;
    this.started = false;
    this.unsubscribeEngine?.();
    this.unsubscribeEngine = null;
    this.clearReconnect();
    this.closeSocket(1000, 'client stopped');
    this.update({ connection: 'stopped' });
  }

  /**
   * Peers seen within the presence TTL, in `room` or in every joined room. A peer in several
   * rooms has one entry in each.
   */
  activePeers(room?: string): readonly PeerPresence[] {
    return this.presence.activePeers(this.now(), room);
  }

  /** Drops the current socket as a network failure would; the client reconnects with backoff. */
  reconnect(): void {
    if (this.socket) this.dropSocket('reconnect requested');
  }

  /**
   * Publishes this replica's cursor in `room` (joining it) and keeps it alive on every
   * heartbeat. Returns `false` when not connected; the state is still sent once connected.
   * Coordinates are rounded. Throws on a state the authority would refuse: it is sent again on
   * every session, so it would end each of them.
   */
  sendPresence(state: Omit<PresenceState, 'clientId' | 'left'>): boolean {
    checkIdentifier('room', state.room, DEFAULT_MUTATION_LIMITS);
    if (state.selectionId !== null && state.selectionId !== '') {
      checkIdentifier('selectionId', state.selectionId, DEFAULT_MUTATION_LIMITS);
    }
    if (!this.ownPresence.has(state.room) && this.ownPresence.size >= this.maxPresenceRooms) {
      throw new RangeError(`a replica may join at most ${this.maxPresenceRooms} presence rooms`);
    }
    const full: PresenceState = {
      room: state.room,
      clientId: this.engine.clientId,
      cursorX: coordinate(state.cursorX),
      cursorY: coordinate(state.cursorY),
      selectionId: state.selectionId,
      left: false,
    };
    this.ownPresence.set(state.room, full);
    return this.send({ kind: 'presence', state: full });
  }

  /** Leaves a presence room. Its peers are told at once. */
  leaveRoom(room: string): void {
    const state = this.ownPresence.get(room);
    if (state) {
      this.ownPresence.delete(room);
      this.send({ kind: 'presence', state: { ...state, left: true } });
    }
    this.presence.remove(room);
    this.update({ presenceRevision: this.snapshot.presenceRevision + 1 });
  }

  private readonly onEngineChange = (): void => {
    if (!this.started || this.snapshot.connection === 'failed') return;
    if (!this.engine.getStatus().online) {
      this.clearReconnect();
      this.closeSocket(1000, 'partitioned');
      if (this.snapshot.connection !== 'offline') this.update({ connection: 'offline' });
      return;
    }
    if (!this.socket && !this.reconnectTimer) {
      this.connect();
      return;
    }
    if (this.socket && this.subscribedEpoch !== this.engine.subscriptionEpoch) {
      // Pages in flight answer the old shape, so the new one gets a session of its own.
      this.closeSocket(1000, 'shape changed');
      this.connect();
      return;
    }
    this.scheduleFlush();
  };

  /**
   * Pushes at the end of the current turn, so writes made together share a frame, and with it one
   * transaction on the authority and one page to every peer.
   */
  private scheduleFlush(): void {
    if (this.flushScheduled || this.engine.getStatus().pendingCount === 0) return;
    this.flushScheduled = true;
    queueMicrotask(() => {
      this.flushScheduled = false;
      if (this.started) this.flushPending();
    });
  }

  private connect(): void {
    this.update({ connection: 'connecting' });
    let ws: WebSocketLike;
    try {
      ws = this.createSocket(this.url, this.protocols);
    } catch (error: unknown) {
      this.recordError('connect_failed', error instanceof Error ? error.message : String(error));
      this.scheduleReconnect();
      return;
    }
    ws.binaryType = 'arraybuffer';
    this.socket = ws;
    this.sentThrough = 0;
    this.sentEpoch = this.engine.mutationEpoch;
    this.subscribedEpoch = this.engine.subscriptionEpoch;
    // Events from a socket this client already replaced are ignored by identity.
    ws.addEventListener('open', () => {
      if (this.socket !== ws) return;
      this.lastInboundMs = this.now();
      this.update({ connection: 'open', sessions: this.snapshot.sessions + 1 });
      this.requestPage();
      for (const state of this.ownPresence.values()) this.send({ kind: 'presence', state });
      this.flushPending();
      this.startHeartbeat();
    });
    ws.addEventListener('message', (event) => {
      if (this.socket === ws) this.onMessage(event.data);
    });
    // An `error` event is always followed by `close`, which handles the failure.
    ws.addEventListener('close', (event) => {
      if (this.socket !== ws) return;
      this.socket = null;
      this.stopHeartbeat();
      if (event.code !== 1000 && event.code !== 1005) {
        this.recordError('socket_closed', `closed with ${event.code} ${event.reason}`.trim());
      }
      if (REFUSAL_CLOSE_CODES.has(event.code)) this.refused = true;
      this.scheduleReconnect();
    });
  }

  private onMessage(data: unknown): void {
    this.lastInboundMs = this.now();
    if (!(data instanceof ArrayBuffer)) {
      this.recordError('invalid_frame', 'expected a binary frame');
      this.dropSocket('invalid frame');
      return;
    }
    let frame: SyncFrame;
    try {
      frame = decodeFrame(new Uint8Array(data));
    } catch (error: unknown) {
      this.recordError('invalid_frame', error instanceof Error ? error.message : String(error));
      this.dropSocket('invalid frame');
      return;
    }
    switch (frame.kind) {
      case 'pullDelta': {
        let outcome: RebaseOutcome;
        try {
          outcome = this.engine.rebase(
            {
              serverVersion: frame.serverVersion,
              lastMutationId: frame.lastMutationId,
              records: frame.records,
              hasMore: frame.hasMore,
              authorityId: frame.authorityId,
              compactedThrough: frame.compactedThrough,
              viewId: frame.viewId,
              clock: frame.clock,
              sinceVersion: this.pageCursor,
            },
            this.now(),
          );
        } catch (error: unknown) {
          // Later pages build on this one, so the session must not go on without it.
          this.recordError('invalid_frame', error instanceof Error ? error.message : String(error));
          this.dropSocket('invalid page');
          return;
        }
        if (outcome === 'resync') {
          this.restartForResync(`resync (${this.engine.getStatus().resyncing ?? 'base'})`);
          return;
        }
        if (outcome === 'stale') {
          // Something else (an HTTP round) restarted the replica's pull: subscribe from there.
          this.closeSocket(1000, 'stale page');
          this.connect();
          return;
        }
        this.pageCursor = frame.serverVersion;
        if (frame.hasMore) this.requestPage();
        else if (this.engine.getStatus().resyncing === null) {
          this.resyncStreak = 0;
          // Pages arrive before the authority answers what was sent, so after a refusal they do
          // not show that this session gets any further than the last one.
          if (this.snapshot.attempt !== 0 && !this.refused) this.update({ attempt: 0 });
          // A completed authority resync renumbered the queue: send it now.
          this.flushPending();
        }
        return;
      }
      case 'presence':
        this.onPeer(frame.state);
        this.update({ presenceRevision: this.snapshot.presenceRevision + 1 });
        return;
      case 'pong':
        // Frames are answered in order: everything sent before this ping was accepted.
        this.refused = false;
        this.update({
          attempt: 0,
          rttMs: Math.max(0, this.now() - frame.sentAtMs),
          rttAtMs: this.now(),
        });
        return;
      case 'pushAck':
        this.engine.reportRejections(frame.receipt.rejections);
        return;
      case 'error':
        this.recordError(frame.code, frame.message);
        if (AUTHORITY_RESET_CODES.has(frame.code)) {
          this.engine.beginResync('authority');
          this.restartForResync(frame.code);
        } else {
          // Pushes already in flight after a rejected one would only hit `mutation_gap`; a new
          // session resends every pending mutation from the acknowledged watermark.
          this.refused = true;
          this.dropSocket(frame.code);
        }
        return;
      default:
        this.recordError('unexpected_frame', `authority sent ${frame.kind}`);
        this.dropSocket('unexpected frame');
    }
  }

  private onPeer({ left, ...peer }: PresenceState): void {
    if (left) this.presence.remove(peer.room, peer.clientId);
    else this.presence.upsert({ ...peer, updatedAtMs: this.now() });
  }

  /** Subscribes, or continues a catch-up: the authority sends one partial page per request. */
  private requestPage(): void {
    this.pageCursor = this.engine.pullCursor();
    this.send({
      kind: 'pullRequest',
      clientId: this.engine.clientId,
      sinceVersion: this.pageCursor,
      shape: this.engine.shape,
    });
  }

  private flushPending(): void {
    if (this.socket?.readyState !== OPEN) return;
    if (this.sentEpoch !== this.engine.mutationEpoch) {
      this.sentEpoch = this.engine.mutationEpoch;
      this.sentThrough = 0;
    }
    const unsent = this.engine.pushableMutations().filter((m) => m.mutationId > this.sentThrough);
    const { clientId, authorityId } = this.engine;
    for (const mutations of pushBatches(unsent, this.maxPushBatch, this.maxPushBytes)) {
      if (!this.send({ kind: 'push', clientId, mutations, authorityId })) return;
      this.sentThrough = mutations.at(-1)?.mutationId ?? this.sentThrough;
    }
  }

  /**
   * Replaces the session right away (no backoff): the next one subscribes from the engine's
   * resync cursor. Gives up after `maxResyncs` resyncs in a row that never completed.
   */
  private restartForResync(reason: string): void {
    this.resyncStreak += 1;
    if (this.resyncStreak > this.maxResyncs) {
      this.recordError('resync_loop', `${this.resyncStreak} resyncs without completing one`);
      this.fail();
      return;
    }
    this.closeSocket(4001, reason);
    this.clearReconnect();
    if (this.started && this.engine.getStatus().online) this.connect();
    else this.scheduleReconnect();
  }

  private send(frame: SyncFrame): boolean {
    const ws = this.socket;
    if (ws?.readyState !== OPEN) return false;
    try {
      ws.send(encodeFrame(frame));
      return true;
    } catch {
      this.dropSocket('send failed');
      return false;
    }
  }

  private startHeartbeat(): void {
    this.stopHeartbeat();
    this.heartbeatTimer = setInterval(() => {
      if (this.now() - this.lastInboundMs > this.heartbeatTimeoutMs) {
        this.recordError('heartbeat_timeout', `nothing received for ${this.heartbeatTimeoutMs} ms`);
        this.dropSocket('heartbeat timeout');
        return;
      }
      this.send({ kind: 'ping', sentAtMs: this.now() });
      for (const state of this.ownPresence.values()) this.send({ kind: 'presence', state });
    }, this.heartbeatMs);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer !== null) clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = null;
  }

  /** Closes the socket as failed and schedules a reconnect. */
  private dropSocket(reason: string): void {
    this.closeSocket(4000, reason);
    this.scheduleReconnect();
  }

  private closeSocket(code: number, reason: string): void {
    const ws = this.socket;
    this.socket = null;
    this.stopHeartbeat();
    if (!ws) return;
    try {
      ws.close(code, reason);
    } catch {
      // Already closing.
    }
  }

  private scheduleReconnect(): void {
    if (!this.started || this.reconnectTimer || this.snapshot.connection === 'failed') return;
    if (!this.engine.getStatus().online) {
      this.update({ connection: 'offline' });
      return;
    }
    const attempt = this.snapshot.attempt + 1;
    const ceiling = Math.min(this.maxBackoffMs, this.initialBackoffMs * 2 ** (attempt - 1));
    // "Equal jitter": half fixed, half random, so a fleet does not reconnect in lockstep.
    const delay = ceiling / 2 + (this.random() * ceiling) / 2;
    this.update({ connection: 'backoff', attempt });
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (this.started && this.engine.getStatus().online && !this.socket) this.connect();
    }, delay);
  }

  private clearReconnect(): void {
    if (this.reconnectTimer !== null) clearTimeout(this.reconnectTimer);
    this.reconnectTimer = null;
  }

  private fail(): void {
    this.clearReconnect();
    this.closeSocket(1000, 'unrecoverable');
    this.update({ connection: 'failed' });
  }

  private recordError(code: string, message: string): void {
    this.update({ lastError: { code, message } });
  }

  private update(patch: Partial<WebSocketSyncSnapshot>): void {
    this.snapshot = { ...this.snapshot, ...patch };
    this.emit();
  }

  private emit(): void {
    for (const listener of this.listeners) listener();
  }
}
