import { DurableObject } from 'cloudflare:workers';
import {
  decodeFrame,
  encodeFrame,
  type PendingMutation,
  type PresenceState,
  type PullBundle,
  parseShape,
  type PushReceipt,
  type Shape,
  type SyncFrame,
  type SyncTransport,
  WS_PROTOCOL,
} from '@lumen-sync/core';
import {
  type CompactionResult,
  fromDurableObjectStorage,
  type SharedPages,
  SqliteAuthority,
  type WsSessionAttachment,
} from './authority.js';
import {
  applyCorsHeaders,
  authorized,
  corsAllowOrigin,
  type EdgeConfig,
  type EdgeEnv,
  guardOrigin,
  handlePreflight,
  offeredProtocols,
  readBinaryRequestBody,
  resolveConfig,
  unauthorizedError,
} from './config.js';
import {
  binaryResponse,
  EdgeAuthorityError,
  jsonResponse,
  toEdgeError,
  toErrorResponse,
  unexpectedFrameError,
} from './errors.js';
import { validatePresence } from './lww.js';
import { ANONYMOUS, type Principal, type SyncPolicy, validateShape } from './policy.js';

export type { WsSessionAttachment };

function readPrincipal(value: unknown): Principal {
  if (typeof value !== 'object' || value === null) return ANONYMOUS;
  const { subject, claims } = value as Partial<Principal>;
  return { subject: typeof subject === 'string' ? subject : null, claims: claims ?? {} };
}

function readAttachment(ws: WebSocket): WsSessionAttachment {
  const raw: unknown = ws.deserializeAttachment();
  if (typeof raw === 'object' && raw !== null) {
    const rec = raw as Record<string, unknown>;
    const sessionId = typeof rec['sessionId'] === 'string' ? rec['sessionId'] : crypto.randomUUID();
    const clientId = typeof rec['clientId'] === 'string' ? rec['clientId'] : null;
    const cursor = typeof rec['cursor'] === 'number' ? rec['cursor'] : null;
    const deliveredMark = typeof rec['deliveredMark'] === 'number' ? rec['deliveredMark'] : null;
    const rooms = Array.isArray(rec['rooms'])
      ? rec['rooms'].filter((r): r is string => typeof r === 'string')
      : [];
    const shape = typeof rec['shape'] === 'string' ? parseShape(JSON.parse(rec['shape'])) : null;
    const principal = readPrincipal(rec['principal']);
    return { sessionId, clientId, cursor, deliveredMark, rooms, principal, shape };
  }
  return {
    sessionId: crypto.randomUUID(),
    clientId: null,
    cursor: null,
    deliveredMark: null,
    rooms: [],
    principal: ANONYMOUS,
    shape: null,
  };
}

/**
 * The shape is kept as JSON: a list of fractions takes more than twice its JSON size as a
 * structured clone, which would put a shape within `MAX_SHAPE_BYTES` over the attachment limit.
 */
function saveAttachment(ws: WebSocket, state: WsSessionAttachment): void {
  const shape = state.shape === null ? null : JSON.stringify(state.shape);
  ws.serializeAttachment({ ...state, shape });
}

/** `serializeAttachment` throws when shape, rooms, and identity exceed its 16 KiB together. */
function attachmentError(error: unknown): EdgeAuthorityError {
  if (error instanceof EdgeAuthorityError) return error;
  return new EdgeAuthorityError(413, 'limit_exceeded', 'the session state is too large to keep');
}

function safeSend(ws: WebSocket, bytes: Uint8Array<ArrayBuffer>): boolean {
  try {
    ws.send(bytes);
    return true;
  } catch {
    return false;
  }
}

function safeClose(ws: WebSocket, code: number, reason: string): void {
  try {
    if (
      code === 1000 ||
      (code >= 1001 && code <= 1015 && code !== 1005 && code !== 1006) ||
      (code >= 3000 && code <= 4999)
    ) {
      ws.close(code, reason);
    } else {
      ws.close(1000, reason);
    }
  } catch {
    // Already closed or closing.
  }
}

/**
 * Cloudflare Durable Object authority host for Lumen Sync.
 *
 * Persists authoritative rows, per-client idempotency watermarks, and compaction metadata in
 * Durable Object SQLite (`ctx.storage.sql`) and serves `GET /healthz`, `POST /v1/sync`, and
 * hibernation-safe `GET /v1/ws` sessions with identical wire and conflict semantics to
 * `lumen-sync-server`. Also implements `SyncTransport` (`push` / `pull`) as Durable Object RPC.
 */
export class EdgeSyncCoordinator extends DurableObject<EdgeEnv> implements SyncTransport {
  private readonly config: EdgeConfig;
  private authorityInstance: SqliteAuthority | null = null;

  constructor(ctx: DurableObjectState, env: EdgeEnv) {
    super(ctx, env);
    // Keep constructor lightweight: it runs on every wake from hibernation.
    this.config = resolveConfig(env);
  }

  /**
   * Mutator hooks and row-level authorization (`docs/design.md` §8). Override in a subclass; the
   * default lets every caller write and read everything.
   */
  protected policy(): SyncPolicy | null {
    return null;
  }

  /**
   * Establishes who a request speaks for; `null` answers 401. Override in a subclass and verify a
   * signed token: `bearerToken(request.headers)` reads it from the header or the WebSocket
   * subprotocol. The default checks `LUMEN_SYNC_AUTH_TOKEN` and treats every caller as anonymous.
   * A WebSocket session keeps the identity it was opened with until it closes.
   */
  protected authenticate(request: Request): Principal | null | Promise<Principal | null> {
    return authorized(request.headers, this.config) ? ANONYMOUS : null;
  }

  private getAuthority(): SqliteAuthority {
    if (this.authorityInstance === null) {
      this.authorityInstance = new SqliteAuthority(fromDurableObjectStorage(this.ctx.storage), {
        nodeId: this.config.nodeId,
        maxDriftMs: this.config.maxDriftMs,
        limits: this.config.limits,
        maxPullBytes: this.config.maxPullBytes,
        policy: this.policy(),
      });
    }
    return this.authorityInstance;
  }

  /** Direct RPC `push` matching `SyncTransport`. The caller vouches for `principal`. */
  async push(
    clientId: string,
    mutations: readonly PendingMutation[],
    authorityId: string | null,
    principal: Principal = ANONYMOUS,
  ): Promise<PushReceipt> {
    const authority = this.getAuthority();
    const versionBefore = authority.currentVersion();
    const receipt = authority.applyPush(clientId, mutations, authorityId, Date.now(), principal);
    if (receipt.serverVersion > versionBefore) {
      this.broadcastDeltas(null);
    }
    await this.maybeScheduleCompaction();
    return receipt;
  }

  /** Direct RPC `pull` matching `SyncTransport`. The caller vouches for `principal`. */
  pull(
    clientId: string,
    sinceVersion: number,
    shape: Shape | null = null,
    principal: Principal = ANONYMOUS,
  ): Promise<PullBundle> {
    const { maxPullRecords } = this.config;
    const page = this.getAuthority().pull(clientId, sinceVersion, maxPullRecords, shape, principal);
    // Stored fields are in objects without a prototype, which RPC refuses to serialize.
    const records = page.records.map((record) => ({ ...record, data: { ...record.data } }));
    return Promise.resolve({ ...page, records });
  }

  /** Purges tombstones committed before `committedBeforeMs` (defaults to `Date.now() - retention`). */
  compactTombstones(committedBeforeMs?: number): Promise<CompactionResult> {
    const authority = this.getAuthority();
    const cutoff = committedBeforeMs ?? Date.now() - (this.config.tombstoneRetentionMs ?? 0);
    return Promise.resolve(authority.compactTombstones(cutoff));
  }

  /** Assigns a fresh 32-hex-char authority id (e.g. after restoring a DO backup/PITR bookmark). */
  rotateAuthorityId(): Promise<string> {
    return Promise.resolve(this.getAuthority().rotateAuthorityId());
  }

  currentVersion(): Promise<number> {
    return Promise.resolve(this.getAuthority().currentVersion());
  }

  authorityId(): Promise<string> {
    return Promise.resolve(this.getAuthority().authorityId());
  }

  override async fetch(request: Request): Promise<Response> {
    const corsOrigin = corsAllowOrigin(request.headers, this.config);
    let response: Response;
    try {
      response = await this.route(request);
    } catch (error: unknown) {
      response = toErrorResponse(toEdgeError(error));
    }
    return applyCorsHeaders(response, corsOrigin);
  }

  override async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    if (typeof message === 'string') {
      const err = new EdgeAuthorityError(400, 'invalid_frame', 'send binary LS frames');
      this.rejectAndClose(ws, err, 1003);
      return;
    }
    const bytes = new Uint8Array(message);
    if (bytes.byteLength > this.config.maxBodyBytes) {
      safeClose(ws, 1009, 'message too large');
      return;
    }
    let frame: SyncFrame;
    try {
      frame = decodeFrame(bytes);
    } catch (error: unknown) {
      this.rejectAndClose(ws, toEdgeError(error), 1002);
      return;
    }

    const state = readAttachment(ws);
    switch (frame.kind) {
      case 'pullRequest': {
        if (!this.bindClient(ws, state, frame.clientId, 'invalid_push')) return;
        state.cursor = frame.sinceVersion;
        state.shape = frame.shape;
        try {
          validateShape(frame.shape, this.config.limits);
          saveAttachment(ws, state);
        } catch (error: unknown) {
          this.reject(ws, attachmentError(error));
          return;
        }
        this.streamDeltas(ws, state, true);
        return;
      }
      case 'push': {
        if (!this.bindClient(ws, state, frame.clientId, 'invalid_push')) return;
        const authority = this.getAuthority();
        const versionBefore = authority.currentVersion();
        try {
          const receipt = authority.applyPush(
            frame.clientId,
            frame.mutations,
            frame.authorityId,
            Date.now(),
            state.principal,
          );
          if (!safeSend(ws, encodeFrame({ kind: 'pushAck', receipt }))) return;
          // Stream to the pusher immediately even if its writes lost every LWW comparison, so its
          // updated watermark still retires pending mutations.
          this.streamDeltas(ws, state, false);
          if (receipt.serverVersion > versionBefore) {
            this.broadcastDeltas(ws);
          }
          await this.maybeScheduleCompaction();
        } catch (error: unknown) {
          this.reject(ws, toEdgeError(error));
        }
        return;
      }
      case 'presence': {
        if (!this.bindClient(ws, state, frame.state.clientId, 'invalid_presence')) return;
        try {
          validatePresence(frame.state, this.config.limits.maxIdentifierBytes);
        } catch (error: unknown) {
          this.reject(ws, toEdgeError(error));
          return;
        }
        if (frame.state.left) {
          if (!state.rooms.includes(frame.state.room)) return;
          state.rooms = state.rooms.filter((room) => room !== frame.state.room);
          saveAttachment(ws, state);
          this.announceDeparture(state, frame.state.room);
          return;
        }
        if (
          !state.rooms.includes(frame.state.room) &&
          state.rooms.length >= this.config.maxRoomsPerSession
        ) {
          this.reject(
            ws,
            new EdgeAuthorityError(
              413,
              'limit_exceeded',
              `a session may join at most ${this.config.maxRoomsPerSession} presence rooms`,
            ),
          );
          return;
        }
        if (!state.rooms.includes(frame.state.room)) {
          state.rooms = [...state.rooms, frame.state.room];
          try {
            saveAttachment(ws, state);
          } catch (error: unknown) {
            this.reject(ws, attachmentError(error));
            return;
          }
        }
        this.relayPresence(state.sessionId, frame.state);
        return;
      }
      case 'ping': {
        safeSend(ws, encodeFrame({ kind: 'pong', sentAtMs: frame.sentAtMs }));
        return;
      }
      case 'pushAck':
      case 'pullDelta':
      case 'pong':
      case 'error': {
        this.reject(ws, unexpectedFrameError(frame.kind));
      }
    }
  }

  override webSocketClose(ws: WebSocket, code: number, reason: string): void {
    this.leaveRooms(ws);
    safeClose(ws, code, reason);
  }

  override webSocketError(ws: WebSocket): void {
    this.leaveRooms(ws);
    safeClose(ws, 1011, 'websocket error');
  }

  override async alarm(): Promise<void> {
    if (this.config.tombstoneRetentionMs === null) return;
    const authority = this.getAuthority();
    authority.compactTombstones(Date.now() - this.config.tombstoneRetentionMs);
    await this.maybeScheduleCompaction();
  }

  private async route(request: Request): Promise<Response> {
    const url = new URL(request.url);
    const { pathname } = url;
    const method = request.method.toUpperCase();

    if (method === 'GET' && pathname === '/healthz') {
      // Open to anyone, and the coordinator's name often comes from the URL. Only authenticated
      // requests may create an authority, or strangers could fill the account with them.
      if (!SqliteAuthority.exists(fromDurableObjectStorage(this.ctx.storage))) {
        return jsonResponse(200, { ok: true, serverVersion: 0, authorityId: null });
      }
      const authority = this.getAuthority();
      return jsonResponse(200, {
        ok: true,
        serverVersion: authority.currentVersion(),
        authorityId: authority.authorityId(),
      });
    }

    if (method === 'OPTIONS' && (pathname === '/v1/sync' || pathname === '/v1/ws')) {
      return handlePreflight(request, this.config);
    }

    if (pathname === '/v1/sync' || pathname === '/v1/ws') {
      guardOrigin(request, this.config);
      const principal = await this.authenticate(request);
      if (principal === null) throw unauthorizedError();
      if (method === 'POST' && pathname === '/v1/sync') {
        return this.handleHttpSync(request, principal);
      }
      if (method === 'GET' && pathname === '/v1/ws') {
        return this.handleWebSocketUpgrade(request, principal);
      }
      throw new EdgeAuthorityError(405, 'method_not_allowed', 'use POST /v1/sync or GET /v1/ws');
    }

    throw new EdgeAuthorityError(404, 'not_found', 'no such route');
  }

  private async handleHttpSync(request: Request, principal: Principal): Promise<Response> {
    const bytes = await readBinaryRequestBody(request, this.config.maxBodyBytes);
    const frame = decodeFrame(bytes);
    const reply = await this.exchangeHttpFrame(frame, principal);
    return binaryResponse(encodeFrame(reply), request.headers);
  }

  private async exchangeHttpFrame(frame: SyncFrame, principal: Principal): Promise<SyncFrame> {
    const authority = this.getAuthority();
    switch (frame.kind) {
      case 'push': {
        const versionBefore = authority.currentVersion();
        const receipt = authority.applyPush(
          frame.clientId,
          frame.mutations,
          frame.authorityId,
          Date.now(),
          principal,
        );
        if (receipt.serverVersion > versionBefore) {
          this.broadcastDeltas(null);
        }
        await this.maybeScheduleCompaction();
        return { kind: 'pushAck', receipt };
      }
      case 'pullRequest': {
        const page = authority.pull(
          frame.clientId,
          frame.sinceVersion,
          this.config.maxPullRecords,
          frame.shape,
          principal,
        );
        return {
          kind: 'pullDelta',
          serverVersion: page.serverVersion,
          lastMutationId: page.lastMutationId,
          records: page.records,
          hasMore: page.hasMore ?? false,
          authorityId: page.authorityId ?? authority.authorityId(),
          compactedThrough: page.compactedThrough ?? 0,
          viewId: page.viewId ?? '',
          clock: page.clock,
        };
      }
      case 'ping':
        return { kind: 'pong', sentAtMs: frame.sentAtMs };
      case 'presence': {
        validatePresence(frame.state, this.config.limits.maxIdentifierBytes);
        this.relayPresence(null, frame.state);
        return { kind: 'presence', state: frame.state };
      }
      case 'pushAck':
      case 'pullDelta':
      case 'pong':
      case 'error':
        throw unexpectedFrameError(frame.kind);
    }
  }

  private handleWebSocketUpgrade(request: Request, principal: Principal): Response {
    const upgrade = request.headers.get('upgrade');
    if (!upgrade || upgrade.toLowerCase() !== 'websocket') {
      throw new EdgeAuthorityError(400, 'not_websocket', 'expected a WebSocket upgrade');
    }
    const wsVersion = request.headers.get('sec-websocket-version');
    if (wsVersion !== null && wsVersion !== '13') {
      throw new EdgeAuthorityError(
        426,
        'unsupported_websocket_version',
        'only WebSocket version 13 is supported',
      );
    }
    const protocols = offeredProtocols(request.headers);
    const echoProtocol = protocols.length > 0;
    if (echoProtocol && !protocols.includes(WS_PROTOCOL)) {
      throw new EdgeAuthorityError(
        400,
        'unsupported_subprotocol',
        `offer the \`${WS_PROTOCOL}\` subprotocol`,
      );
    }
    if (this.ctx.getWebSockets().length >= this.config.maxConnections) {
      throw new EdgeAuthorityError(503, 'limit_exceeded', 'connection limit reached');
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];
    this.ctx.acceptWebSocket(server);
    saveAttachment(server, {
      sessionId: crypto.randomUUID(),
      clientId: null,
      cursor: null,
      deliveredMark: null,
      rooms: [],
      principal,
      shape: null,
    });

    const headers = new Headers();
    if (echoProtocol) {
      headers.set('sec-websocket-protocol', WS_PROTOCOL);
    }
    return new Response(null, { status: 101, webSocket: client, headers });
  }

  private bindClient(
    ws: WebSocket,
    state: WsSessionAttachment,
    clientId: string,
    emptyCode: 'invalid_push' | 'invalid_presence',
  ): boolean {
    if (state.clientId !== null) {
      if (state.clientId === clientId) return true;
      this.rejectAndClose(
        ws,
        new EdgeAuthorityError(
          422,
          'session_bound',
          `this session speaks for client \`${state.clientId}\`, not \`${clientId}\``,
        ),
        1008,
      );
      return false;
    }
    if (clientId.length === 0) {
      this.rejectAndClose(
        ws,
        new EdgeAuthorityError(422, emptyCode, 'client_id must not be empty'),
        1008,
      );
      return false;
    }
    state.clientId = clientId;
    saveAttachment(ws, state);
    return true;
  }

  /**
   * Sends the page past `state.cursor` on `ws`. With `force`, it is sent even if nothing changed
   * (answering an explicit `pullRequest`).
   *
   * After a partial page the session waits for the replica to request the next one. Durable Object
   * sockets report no backpressure: sending a long catch-up at once would buffer all of it in the
   * coordinator's 128 MiB, and hold up every other session meanwhile.
   */
  private streamDeltas(
    ws: WebSocket,
    state: WsSessionAttachment,
    force: boolean,
    shared: SharedPages | null = null,
  ): void {
    if (state.clientId === null || state.cursor === null) return;
    const authority = this.getAuthority();
    let page: ReturnType<SqliteAuthority['pull']>;
    try {
      page = authority.pull(
        state.clientId,
        state.cursor,
        this.config.maxPullRecords,
        state.shape,
        state.principal,
        Date.now(),
        shared,
      );
    } catch (error: unknown) {
      state.cursor = null;
      saveAttachment(ws, state);
      this.reject(ws, toEdgeError(error));
      return;
    }

    const hasMore = page.hasMore ?? false;
    const news = page.records.length > 0 || hasMore || state.deliveredMark !== page.lastMutationId;
    if (news || force) {
      const frame: SyncFrame = {
        kind: 'pullDelta',
        serverVersion: page.serverVersion,
        lastMutationId: page.lastMutationId,
        records: page.records,
        hasMore,
        authorityId: page.authorityId ?? authority.authorityId(),
        compactedThrough: page.compactedThrough ?? 0,
        viewId: page.viewId ?? '',
        clock: page.clock,
      };
      if (!safeSend(ws, encodeFrame(frame))) return;
      if (!hasMore) state.deliveredMark = page.lastMutationId;
    } else if (page.serverVersion === state.cursor) {
      return;
    }
    // When nothing visible changed, the next commit need not scan these rows again; the replica
    // catches up on the version with its next page.
    state.cursor = hasMore ? null : page.serverVersion;
    saveAttachment(ws, state);
  }

  private broadcastDeltas(exclude: WebSocket | null): void {
    // Peers that are caught up and see the same rows get the same page, so it is read once.
    const shared: SharedPages = new Map();
    for (const peer of this.ctx.getWebSockets()) {
      if (peer === exclude) continue;
      const peerState = readAttachment(peer);
      if (peerState.clientId !== null && peerState.cursor !== null) {
        this.streamDeltas(peer, peerState, false, shared);
      }
    }
  }

  private leaveRooms(ws: WebSocket): void {
    const state = readAttachment(ws);
    const { rooms } = state;
    if (rooms.length === 0) return;
    // A socket can report an error and then its close: only the first one announces.
    saveAttachment(ws, { ...state, rooms: [] });
    for (const room of rooms) this.announceDeparture(state, room);
  }

  /**
   * Tells the others in `room` that the session's client is gone, unless it is still there through
   * another session: after a reconnect, the old one can end long after the new one joined.
   */
  private announceDeparture({ sessionId, clientId }: WsSessionAttachment, room: string): void {
    if (clientId === null) return;
    const stillThere = this.ctx.getWebSockets().some((peer) => {
      const other = readAttachment(peer);
      return (
        other.sessionId !== sessionId && other.clientId === clientId && other.rooms.includes(room)
      );
    });
    if (stillThere) return;
    const gone = { room, clientId, cursorX: 0, cursorY: 0, selectionId: null, left: true };
    this.relayPresence(sessionId, gone);
  }

  private relayPresence(fromSessionId: string | null, presence: PresenceState): void {
    const encoded = encodeFrame({ kind: 'presence', state: presence });
    for (const peer of this.ctx.getWebSockets()) {
      const peerState = readAttachment(peer);
      if (fromSessionId !== null && peerState.sessionId === fromSessionId) continue;
      if (!peerState.rooms.includes(presence.room)) continue;
      safeSend(peer, encoded);
    }
  }

  private reject(ws: WebSocket, err: EdgeAuthorityError): void {
    if (!safeSend(ws, encodeFrame(err.toErrorFrame()))) return;
    if (!err.isClientError()) {
      safeClose(ws, 1011, 'authority error');
    }
  }

  private rejectAndClose(ws: WebSocket, err: EdgeAuthorityError, code: number): void {
    safeSend(ws, encodeFrame(err.toErrorFrame()));
    safeClose(ws, code, 'protocol violation');
  }

  /**
   * Sets the alarm for when the oldest tombstone expires, and at least a compaction interval from
   * now. Waking any earlier would find nothing to purge.
   */
  private async maybeScheduleCompaction(): Promise<void> {
    const { tombstoneRetentionMs, compactionIntervalMs } = this.config;
    if (tombstoneRetentionMs === null) return;
    const oldest = this.getAuthority().oldestTombstoneMs();
    if (oldest === null) return;
    // Compaction purges what was committed before its cutoff, hence the extra millisecond.
    const expiry = oldest + tombstoneRetentionMs + 1;
    const due = Math.max(Date.now() + compactionIntervalMs, expiry);
    const existing = await this.ctx.storage.getAlarm();
    // A later alarm was set under a longer retention.
    if (existing === null || existing > due) await this.ctx.storage.setAlarm(due);
  }
}
