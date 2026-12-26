export interface HlcTimestamp {
  readonly wallMs: number;
  readonly logical: number;
  readonly nodeId: number;
}

/** Upper bound of the 16-bit logical counter, matching the Rust `Hlc::logical: u16`. */
export const MAX_HLC_LOGICAL = 0xffff;

/**
 * The authority's physical clock when it answered, and how far ahead of it a mutation may be. See
 * `SyncEngine.clockSkewMs`.
 */
export interface AuthorityClock {
  readonly nowMs: number;
  readonly maxDriftMs: number;
}

/** Total order over `(wallMs, logical, nodeId)`, identical to the authority's `Ord for Hlc`. */
export function compareHlc(a: HlcTimestamp, b: HlcTimestamp): number {
  if (a.wallMs !== b.wallMs) return a.wallMs - b.wallMs;
  if (a.logical !== b.logical) return a.logical - b.logical;
  return a.nodeId - b.nodeId;
}

/**
 * `nodeId`'s first clock after both `latest` and `physicalNowMs`, like the authority's `Hlc`. A
 * full logical counter carries into the next millisecond. Failing instead would let one accepted
 * clock with a full counter, up to the drift bound ahead, stop every replica that observed it.
 */
export function hlcAfter(
  latest: HlcTimestamp,
  physicalNowMs: number,
  nodeId: number,
): HlcTimestamp {
  // Clocks travel as whole milliseconds; `performance`-based sources have fractions.
  const now = Math.floor(physicalNowMs);
  if (Number.isSafeInteger(now) && now > latest.wallMs) return { wallMs: now, logical: 0, nodeId };
  if (latest.logical < MAX_HLC_LOGICAL) {
    return { wallMs: latest.wallMs, logical: latest.logical + 1, nodeId };
  }
  return { wallMs: latest.wallMs + 1, logical: 0, nodeId };
}

export class HlcClock {
  private current: HlcTimestamp;
  private readonly maxDriftMs: number;

  /** `initialLogical` restores a persisted clock, so it never repeats a timestamp it issued. */
  constructor(nodeId: number, initialWallMs = 0, maxDriftMs = 60_000, initialLogical = 0) {
    this.current = { wallMs: initialWallMs, logical: initialLogical, nodeId };
    this.maxDriftMs = maxDriftMs;
  }

  tick(physicalNowMs: number): HlcTimestamp {
    this.current = hlcAfter(this.current, physicalNowMs, this.current.nodeId);
    return this.current;
  }

  /** Merges an untrusted peer clock, rejecting it when it runs ahead of `physicalNowMs + maxDriftMs`. */
  observe(remote: HlcTimestamp, physicalNowMs: number): HlcTimestamp {
    if (remote.wallMs > physicalNowMs + this.maxDriftMs) {
      throw new RangeError(
        `Remote HLC drift (${remote.wallMs - physicalNowMs}ms) exceeds maxDriftMs (${this.maxDriftMs}ms)`,
      );
    }
    return this.merge(remote, physicalNowMs);
  }

  /**
   * Merges a clock that the authority already accepted. The authority enforced the drift bound
   * against its own physical clock, so a replica whose clock lags must still advance past it
   * instead of refusing committed state.
   */
  observeAuthoritative(remote: HlcTimestamp, physicalNowMs: number): HlcTimestamp {
    return this.merge(remote, physicalNowMs);
  }

  snapshot(): HlcTimestamp {
    return this.current;
  }

  /** Moves back to `wallMs`. Only for clocks whose timestamps no authority accepted. */
  rewind(wallMs: number): void {
    this.current = { wallMs, logical: 0, nodeId: this.current.nodeId };
  }

  private merge(remote: HlcTimestamp, physicalNowMs: number): HlcTimestamp {
    const latest = compareHlc(this.current, remote) >= 0 ? this.current : remote;
    this.current = hlcAfter(latest, physicalNowMs, this.current.nodeId);
    return this.current;
  }
}
