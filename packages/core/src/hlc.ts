export interface HlcTimestamp {
  readonly wallMs: number;
  readonly logical: number;
  readonly nodeId: number;
}

/** Upper bound of the 16-bit logical counter, matching the Rust `Hlc::logical: u16`. */
export const MAX_HLC_LOGICAL = 0xffff;

/** Total order over `(wallMs, logical, nodeId)`, identical to the authority's `Ord for Hlc`. */
export function compareHlc(a: HlcTimestamp, b: HlcTimestamp): number {
  if (a.wallMs !== b.wallMs) return a.wallMs - b.wallMs;
  if (a.logical !== b.logical) return a.logical - b.logical;
  return a.nodeId - b.nodeId;
}

function nextLogical(logical: number): number {
  const next = logical + 1;
  if (next > MAX_HLC_LOGICAL) {
    throw new RangeError('HLC logical counter overflow');
  }
  return next;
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
    if (physicalNowMs > this.current.wallMs) {
      this.current = { wallMs: physicalNowMs, logical: 0, nodeId: this.current.nodeId };
    } else {
      this.current = {
        wallMs: this.current.wallMs,
        logical: nextLogical(this.current.logical),
        nodeId: this.current.nodeId,
      };
    }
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

  private merge(remote: HlcTimestamp, physicalNowMs: number): HlcTimestamp {
    const nextWall = Math.max(physicalNowMs, this.current.wallMs, remote.wallMs);
    let logical = 0;
    if (nextWall === this.current.wallMs && nextWall === remote.wallMs) {
      logical = nextLogical(Math.max(this.current.logical, remote.logical));
    } else if (nextWall === this.current.wallMs) {
      logical = nextLogical(this.current.logical);
    } else if (nextWall === remote.wallMs) {
      logical = nextLogical(remote.logical);
    }
    this.current = { wallMs: nextWall, logical, nodeId: this.current.nodeId };
    return this.current;
  }
}
