/** Stable LSD on normalized fixed-width columns. Scratch is owned/charged by the caller. */
import type { Slice } from "./slices.js";
import type { RadixScratch } from "./sort-keys.js";

const LSD_STEP_ROWS = 4096;
const LSD_PREFIX_STEP = 8192;

export function* lsdSortIds(
  columns: readonly Uint32Array[],
  ids: Int32Array,
  temporary: Int32Array,
  n: number,
  slice: Slice,
  radix: RadixScratch,
  profile?: { passes: number },
  adopt?: (sorted: Int32Array, temporary: Int32Array) => void,
): Generator<void, void, void> {
  for (let at = 0; at < n; at += LSD_STEP_ROWS) {
    fillIdentity(ids, at, Math.min(n, at + LSD_STEP_ROWS));
    if (slice.due()) yield;
  }
  let source = ids;
  let target = temporary;
  const counts = radix.counts;
  for (let w = columns.length - 1; w >= 0; w--) {
    const values = columns[w];
    if (values === undefined) throw new Error("Missing normalized column");
    let diff = 0;
    const first = values[0] ?? 0;
    for (let at = 0; at < n; at += LSD_STEP_ROWS) {
      diff |= difference(values, first, Math.max(1, at), Math.min(n, at + LSD_STEP_ROWS));
      if (slice.due()) yield;
    }
    for (const shift of [0, 16]) {
      if (((diff >>> shift) & 65535) === 0) continue;
      if (profile !== undefined) profile.passes++;
      counts.fill(0);
      for (let at = 0; at < n; at += LSD_STEP_ROWS) {
        histogram(values, source, counts, shift, at, Math.min(n, at + LSD_STEP_ROWS));
        if (slice.due()) yield;
      }
      let sum = 0;
      for (let d = 0; d < 65536; d += LSD_PREFIX_STEP) {
        sum = prefixSum(counts, d, d + LSD_PREFIX_STEP, sum);
        if (slice.due()) yield;
      }
      for (let at = 0; at < n; at += LSD_STEP_ROWS) {
        scatter(values, source, target, counts, shift, at, Math.min(n, at + LSD_STEP_ROWS));
        if (slice.due()) yield;
      }
      [source, target] = [target, source];
    }
  }
  if (adopt !== undefined) adopt(source, target);
  else if (source !== ids)
    for (let at = 0; at < n; at += LSD_STEP_ROWS) {
      ids.set(source.subarray(at, Math.min(n, at + LSD_STEP_ROWS)), at);
      if (slice.due()) yield;
    }
}

// Hot kernels are synchronous and bounded; the owning generator checks the task clock between
// calls. No kernel state survives independently of the operator-owned arrays.
function fillIdentity(ids: Int32Array, from: number, to: number): void {
  for (let i = from; i < to; i++) ids[i] = i;
}
function difference(values: Uint32Array, first: number, from: number, to: number): number {
  let diff = 0;
  for (let i = from; i < to; i++) diff |= (values[i] ?? 0) ^ first;
  return diff;
}
function histogram(
  values: Uint32Array,
  source: Int32Array,
  counts: Int32Array,
  shift: number,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const digit = ((values[source[i] ?? 0] ?? 0) >>> shift) & 65535;
    counts[digit + 1] = (counts[digit + 1] ?? 0) + 1;
  }
}
function prefixSum(counts: Int32Array, from: number, to: number, sum: number): number {
  for (let d = from; d < to; d++) {
    sum += counts[d + 1] ?? 0;
    counts[d + 1] = sum;
  }
  return sum;
}
function scatter(
  values: Uint32Array,
  source: Int32Array,
  target: Int32Array,
  counts: Int32Array,
  shift: number,
  from: number,
  to: number,
): void {
  for (let i = from; i < to; i++) {
    const id = source[i] ?? 0;
    const digit = ((values[id] ?? 0) >>> shift) & 65535;
    const pos = counts[digit] ?? 0;
    target[pos] = id;
    counts[digit] = pos + 1;
  }
}
