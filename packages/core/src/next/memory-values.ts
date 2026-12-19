/** Page-safe byte sizing and admission diagnostics; no governor state or scheduling. */

import { markMinnowError, type MinnowError } from "../minnow-error.js";
export const OBJECT_OVERHEAD_BYTES = 64;
/** Bytes a BigInt occupies in V8 (header plus 64-bit digits). */
export function bigintBytes(value: bigint): number {
  const magnitude = value < 0n ? -value : value;
  return 16 + 8 * Math.max(1, Math.ceil(magnitude.toString(16).length / 16));
}

/** Bytes of a JS string kept on the collation fallback (two bytes per code unit plus header). */
export function stringBytes(value: string): number {
  return 24 + 2 * value.length;
}

/**
 * A non-spillable input or a fixed minimum cannot fit the owner's normal capacity, or (`reason`)
 * another cause: a read refused memory, or memory held beside it.
 *
 * `overCap` tells the two apart, and crosses the worker port with `bytes` and `capacity`:
 * - `true`: the request needs a minimum above the cap (`bytes` > `capacity`, a measured capacity,
 *   no other reason given). The same request fails the same way however long the caller waits:
 *   `classifyError` reports it as not retryable, and an owner that cannot start for it fails at
 *   once instead of retrying.
 * - `false`: memory was refused under pressure (other work held it, or nothing was measured, a
 *   `capacity` of 0): retryable once memory is free.
 */
export class MemoryAdmissionError extends RangeError implements MinnowError {
  static {
    markMinnowError(this);
  }
  readonly code = "MINNOW_MEMORY_ADMISSION";
  /** PostgreSQL's out_of_memory resource error (Appendix A). */
  readonly sqlState = "53200";
  /** Whether the request needs a minimum above the cap (deterministic), not transient pressure. */
  readonly overCap: boolean;
  constructor(
    readonly label: string,
    readonly bytes: number,
    readonly capacity: number,
    /** Why, when it is not a minimum above the cap (a read refused memory, memory held beside). */
    reason?: string,
  ) {
    // The in-process `cause` keeps the figures as data for callers that inspect it; the wire
    // (owner/errors.ts `toWireError`) drops a non-Error cause, and `bytes`/`capacity` cross as is.
    super(
      `${label} ${reason ?? "needs a minimum above the cap: plan smaller batches"} (${String(bytes)} bytes, ${String(capacity)} available)`,
      { cause: Object.freeze({ requestedBytes: bytes, admittedBytes: capacity }) },
    );
    this.name = "MemoryAdmissionError";
    this.overCap = reason === undefined && capacity > 0 && bytes > capacity;
  }
}
