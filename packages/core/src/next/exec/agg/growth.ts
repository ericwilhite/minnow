/** Allocation-only upper bounds for the next hash batch. These do not apply transitions. */
import { bigintBytes } from "../../memory/governor.js";
import type { Selection, Vector } from "../../vector/vector.js";

/** Sum of all new buffers in a sequence of geometric resizes is <2x its final buffer.
 * Existing buffers remain in the caller's current allocation. The bound therefore covers
 * geometric old/new overlaps within a batch. Arbitrary exact byte-arena jumps can
 * leave that series: the allocation guard then reports the actual pair peak, and
 * the hybrid owner retires tentative key admission before any transition/retry.
 */
export function arrayGrowth(length: number, needed: number, bytes: number, double = false): number {
  if (needed <= length) return 0;
  let capacity = Math.max(1, length);
  while (capacity < needed) capacity *= !double && capacity >= 1 << 16 ? 4 : 2;
  return 2 * capacity * bytes;
}

/** Logical source payload, including unused dictionary entries. Used as an upper bound for
 * deduplicated key/distinct storage, never as an NDV estimate. Constants need only one copied key.
 * A flat vector counts only its selected rows.
 */
export function payloadBytes(vector: Vector, selection?: Selection | null): number {
  const flat =
    vector.form === "dictionary"
      ? vector.dictionary
      : vector.form === "constant"
        ? vector.value
        : vector;
  const data = flat.data,
    rows = vector.form === "flat" && selection ? selection.count : flat.length;
  switch (data.layout) {
    case "varlen":
      if (vector.form === "flat" && selection && selection.count < flat.length) {
        let bytes = 0;
        for (let k = 0; k < selection.count; k++) {
          const row = selection.rows[k] ?? 0;
          bytes += (data.offsets[row + 1] ?? 0) - (data.offsets[row] ?? 0);
        }
        return bytes;
      }
      return (data.offsets[flat.length] ?? 0) - (data.offsets[0] ?? 0);
    case "fixed16":
      return 16 * rows;
    case "decimal": {
      const c = data.coefficients;
      if (c.repr !== "wide") return 16 * rows;
      let bytes = 0;
      for (let i = 0; i < flat.length; i++) bytes += bigintBytes(c.values[i] ?? 0n);
      return bytes;
    }
    case "interval":
      return 16 * rows;
    default:
      return 8 * rows;
  }
}

/**
 * Upper bound on bytes copied into a per-group store (`GroupValues`) by one batch of `rows` active
 * rows across at most `groups` groups.
 *
 * Unlike `payloadBytes` (which counts each dictionary entry or constant once for deduplicated key
 * tables), per-group accumulators (`MIN`/`MAX`, `SINGLE_VALUE`) copy values into each group.
 * - Constant: at most `min(rows, groups)` groups copy the value once (same-length overwrites are
 *   in place).
 * - Dictionary: sum of active non-null rows' lengths, capped by `groups * maxEntry` when each
 *   group writes at most once (`onePerGroup`) or `groups * dictTotal` for byte-ordered `MIN`/`MAX`
 *   (where each group moves strictly monotonically and equal-length ties overwrite in place).
 * - Fixed16: at most `16 * min(rows, groups)` (later writes overwrite 16 bytes in place).
 */
export function copiedPayloadBytes(
  vector: Vector,
  rows: number,
  groups: number,
  selection?: Selection | null,
  onePerGroup = false,
): number {
  const count = selection ? selection.count : rows;
  if (count <= 0 || groups <= 0) return 0;
  const touched = Math.min(count, groups);
  if (vector.form === "constant") {
    const v = vector.value.validity;
    if (v !== null && ((v[0] ?? 0) & 1) === 0) return 0;
    const data = vector.value.data;
    switch (data.layout) {
      case "varlen":
        return touched * ((data.offsets[1] ?? 0) - (data.offsets[0] ?? 0));
      case "fixed16":
        return touched * 16;
      case "decimal":
        return data.coefficients.repr === "wide"
          ? touched * bigintBytes(data.coefficients.values[0] ?? 0n)
          : 0;
      default:
        return 0;
    }
  }
  if (vector.form === "dictionary") {
    const flat = vector.dictionary;
    const data = flat.data;
    if (data.layout === "fixed16") return touched * 16;
    if (
      data.layout !== "varlen" &&
      (data.layout !== "decimal" || data.coefficients.repr !== "wide")
    )
      return 0;
    const codes = vector.codes;
    const validity = vector.validity;
    const dictValidity = flat.validity;
    const active = selection?.rows ?? null;
    if (data.layout === "varlen") {
      const offsets = data.offsets;
      const dictTotal = (offsets[flat.length] ?? 0) - (offsets[0] ?? 0);
      let sum = 0;
      let maxEntry = 0;
      for (let k = 0; k < count; k++) {
        const row = active === null ? k : (active[k] ?? 0);
        if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
        const code = codes[row] ?? 0;
        if (dictValidity !== null && ((dictValidity[code >>> 5] ?? 0) & (1 << (code & 31))) === 0)
          continue;
        const len = (offsets[code + 1] ?? 0) - (offsets[code] ?? 0);
        sum += len;
        if (len > maxEntry) maxEntry = len;
      }
      return Math.min(sum, onePerGroup ? groups * maxEntry : groups * dictTotal);
    }
    if (data.coefficients.repr === "wide") {
      const values = data.coefficients.values;
      let sum = 0;
      let maxEntry = 0;
      for (let k = 0; k < count; k++) {
        const row = active === null ? k : (active[k] ?? 0);
        if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
        const code = codes[row] ?? 0;
        if (dictValidity !== null && ((dictValidity[code >>> 5] ?? 0) & (1 << (code & 31))) === 0)
          continue;
        const len = bigintBytes(values[code] ?? 0n);
        sum += len;
        if (len > maxEntry) maxEntry = len;
      }
      return onePerGroup ? Math.min(sum, groups * maxEntry) : sum;
    }
    return 0;
  }
  const data = vector.data;
  if (data.layout === "fixed16") return touched * 16;
  const validity = vector.validity;
  const active = selection?.rows ?? null;
  if (data.layout === "varlen") {
    if (active === null && validity === null && count >= vector.length) {
      return (data.offsets[vector.length] ?? 0) - (data.offsets[0] ?? 0);
    }
    const offsets = data.offsets;
    let sum = 0;
    for (let k = 0; k < count; k++) {
      const row = active === null ? k : (active[k] ?? 0);
      if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
      sum += (offsets[row + 1] ?? 0) - (offsets[row] ?? 0);
    }
    return sum;
  }
  if (data.layout === "decimal" && data.coefficients.repr === "wide") {
    const values = data.coefficients.values;
    let sum = 0;
    for (let k = 0; k < count; k++) {
      const row = active === null ? k : (active[k] ?? 0);
      if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
      sum += bigintBytes(values[row] ?? 0n);
    }
    return sum;
  }
  return 0;
}
