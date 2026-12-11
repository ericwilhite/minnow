/**
 * One huge window partition under a 64 MiB grant, for each frame class (ruling on review
 * B7-p2d): ROWS frames and running aggregates; RANGE / GROUPS frames (peers plus the frame
 * extent); whole-partition frames (two passes, the count first). The partition streams
 * (window-stream.ts): memory is bounded by the frame, not by the partition's 10 M rows. A
 * checking sink compares every row with values computed on the fly, so the test holds no rows.
 *
 * Shared by window-large-rows, -range and -whole.test.ts, one frame class per file so parallel
 * runners can run them side by side; each case is the one the single file ran.
 */
import { expect } from "vitest";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { Batch, FlatVector, Vector } from "../vector/vector.js";
import type { Operator, PushResult } from "./pipeline.js";
import type { SortColumn } from "./sort-keys.js";
import { WindowOperator, windowMinimumBytes, type WindowSpec } from "./window.js";

export const ROWS = Number(process.env.WINDOW_LARGE_ROWS ?? 10_000_000);
export const GRANT = 64 << 20;
export const asc = (column: number): SortColumn => ({
  column,
  direction: "asc",
  nulls: "last",
  collation: null,
});

/** A zero-allocation sink that inspects each output batch directly on its typed arrays. */
export class BatchCheck implements Operator {
  rows = 0;
  finished = false;
  constructor(readonly checkBatch: (batch: Batch, startRow: number) => void) {}
  push(batch: Batch): PushResult {
    const count = batch.selection === null ? batch.length : batch.selection.count;
    this.checkBatch(batch, this.rows);
    this.rows += count;
    return "ready";
  }
  ready(): Promise<void> {
    return Promise.resolve();
  }
  finish(): void {
    this.finished = true;
  }
  abort(): void {
    this.finished = false;
  }
}

/** True when `row` is non-null in `validity`. */
export function isValid(validity: Uint32Array | null, row: number): boolean {
  return validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
}

/** Returns `vector` as a `FlatVector` when flat, or null so callers can fall back to `rowsOf`. */
export function asFlat(vector: Vector | undefined): FlatVector | null {
  return vector?.form === "flat" ? vector : null;
}

/** Reads an `int64` flat column slot as a JS number when it fits exact safe integer range. */
export function int64NumberAt(
  values:
    | { readonly repr: "safe"; readonly values: Float64Array }
    | { readonly repr: "int64"; readonly values: BigInt64Array },
  slot: number,
): number {
  if (values.repr === "safe") return values.values[slot] ?? Number.NaN;
  const v = values.values[slot] ?? 0n;
  return v >= -9_007_199_254_740_991n && v <= 9_007_199_254_740_991n ? Number(v) : Number.NaN;
}

/** Feeds `ROWS` rows built directly into typed batches in the same shuffled block order as `run`. */
export async function runBatches(
  spec: WindowSpec,
  makeBatch: (at: number, length: number) => Batch,
  sink: Operator & { readonly finished: boolean; readonly rows: number },
) {
  const minimum = windowMinimumBytes(spec.types, spec.functions.length);
  const governor = new Governor(GRANT);
  const spill = new MemorySpillService();
  const grant = await governor.admit({ label: "window", minimumBytes: minimum, spillable: true });
  const op = new WindowOperator(spec, { grant, spill, queryId: 9 }, sink);
  // Rows arrive shuffled in blocks, so the sort really sorts (and spills).
  const block = 2048;
  const blocks = Math.ceil(ROWS / block);
  for (let b = 0; b < blocks; b++) {
    const at = ((b * 7919) % blocks) * block;
    const length = Math.min(ROWS, at + block) - at;
    if (op.push(makeBatch(at, length)) === "blocked") await op.ready();
  }
  await op.finish();
  await op.closed;
  expect(sink.finished).toBe(true);
  expect(sink.rows).toBe(ROWS);
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
  return op.profile;
}

export const x = (i: number) => (i % 1000) / 8;
