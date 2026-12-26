export {
  type AuthorityClock,
  compareHlc,
  hlcAfter,
  HlcClock,
  type HlcTimestamp,
  MAX_HLC_LOGICAL,
} from './hlc.js';
export {
  type AuthoritativeDelta,
  type ChangeSink,
  type FieldValue,
  type PendingMutation,
  type PullBundle,
  type RebaseOutcome,
  type ReplicaChange,
  type ReplicaMeta,
  type ReplicaState,
  type ResyncReason,
  type Row,
  type RowFields,
  type RowKey,
  type StoredRow,
  SyncEngine,
  type SyncStatus,
} from './engine.js';
export {
  applyReplicaChanges,
  MemoryReplicaStore,
  type OpenReplicaOptions,
  PersistedReplica,
  type ReplicaStore,
} from './persistence.js';
export { DEFAULT_MUTATION_LIMITS, type MutationLimits } from './limits.js';
export { type PeerPresence, PresenceRoom } from './presence.js';
export {
  type Shape,
  type ShapeCondition,
  shapeMatches,
  type ShapeOp,
  type TableShape,
} from './shape.js';
export {
  decodeFrame,
  encodeFrame,
  FRAME_HEADER_LEN,
  FRAME_MAGIC,
  FRAME_TAGS,
  FRAME_VERSION,
  FrameDecodeError,
  type MutationRejection,
  parseShape,
  type PresenceState,
  type PushReceipt,
  type SyncFrame,
  type SyncFrameKind,
} from './wire.js';
export {
  AUTHORITY_RESET_CODES,
  DEFAULT_PUSH_BATCH,
  DEFAULT_PUSH_BYTES,
  type EdgeSyncCoordinator,
  type FetchLike,
  HttpSyncTransport,
  type HttpSyncTransportOptions,
  SyncHttpError,
  type SyncOnceOptions,
  type SyncRoundResult,
  syncOnce,
  type SyncTransport,
} from './transport.js';
export {
  type ConnectionState,
  type WebSocketEvents,
  type WebSocketFactory,
  type WebSocketLike,
  WebSocketSyncClient,
  type WebSocketSyncOptions,
  type WebSocketSyncSnapshot,
  WS_BEARER_PREFIX,
  WS_PROTOCOL,
} from './websocket.js';
