/** Page-safe byte sizing and admission diagnostics; no governor state or scheduling. */

import { markMinnowError, type MinnowError } from "../minnow-error.js";
export const OBJECT_OVERHEAD_BYTES = 64;
/** Bytes a BigInt occupies in V8 (header plus 64-bit digits). */
export function bigintBytes(value: bigint): number {
  const magnitude = value < 0n ? -value : value;
  if (magnitude <= 0xffff_ffff_ffff_ffffn) return 24;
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
 * `overCap` tells deterministic refusals from transient ones, and crosses the worker port with
 * `bytes` and `capacity`:
 * - `true`: the same request fails the same way however long the caller waits, on an otherwise
 *   idle database too. Its minimum is above the cap (`bytes` > `capacity`, a measured capacity,
 *   no other reason given), or it cannot fit beside what its own statement keeps or the memory
 *   held for good (`deterministicAdmissionError`: the governor's refusals with those causes).
 *   `classifyError` reports it as not retryable, and an owner that cannot start for it fails at
 *   once instead of retrying.
 * - `false`: memory was refused under pressure (other waiting statements or other work held it,
 *   or nothing was measured, a `capacity` of 0): retryable once memory is free.
 */
export class MemoryAdmissionError extends RangeError implements MinnowError {
  static {
    markMinnowError(this);
  }
  readonly code = "MINNOW_MEMORY_ADMISSION";
  /** PostgreSQL's out_of_memory resource error (Appendix A). */
  readonly sqlState = "53200";
  /** Whether the refusal is deterministic (a minimum above the cap, or one that cannot fit beside
   * what its statement keeps or the memory held for good), not transient pressure. */
  readonly overCap: boolean;
  constructor(
    readonly label: string,
    readonly bytes: number,
    readonly capacity: number,
    /** Why, when it is not a minimum above the cap (a read refused memory, memory held beside). */
    reason?: string,
  ) {
    // Whole bytes, also where they were estimated: what is missing rounded up, what is there down.
    [bytes, capacity] = [Math.ceil(bytes), Math.floor(capacity)];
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

/**
 * A refusal with a `reason` that still fails the same way on every retry (`overCap` true): the
 * request cannot fit beside what its own statement keeps, or beside the memory held for good (the
 * governor's refusals with those causes). Its minimum may be within the cap, so the constructor
 * alone would call it transient; the published constructor signature stays as it is.
 */
export function deterministicAdmissionError(
  label: string,
  bytes: number,
  capacity: number,
  reason?: string,
): MemoryAdmissionError {
  const error = new MemoryAdmissionError(label, bytes, capacity, reason);
  (error as { overCap: boolean }).overCap = true;
  return error;
}
