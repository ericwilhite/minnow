import { runSliced, Slice } from "./slices.js";
/**
 * The window operator against an oracle with PostgreSQL's window semantics: the reference
 * interpreter's `windowRows` (testing/ir-reference.ts, itself checked
 * against PostgreSQL), ported to rows here. Peers make the order of equal-key rows free, so the
 * oracle runs on the operator's own output order after checking that order is sorted; every
 * function value must then match exactly (float sums add in frame order on both sides).
 * window-pglite.test.ts holds the operator to PostgreSQL itself. Generated specs cover every
 * function, ROWS / RANGE / GROUPS with offsets, every EXCLUDE, NULL keys, resident and spilled
 * (tight grants spill the sort and big partitions), with and without backpressure.
 */
import { afterAll, describe, expect, it, vi } from "vitest";
import {
  createReach,
  WINDOW_PACKING_REACH,
  WINDOW_PEERS_REACH,
  WINDOW_RING_GROWTH_CASES,
} from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor, type Grant } from "../memory/governor.js";
import { bigintBytes, MemoryAdmissionError } from "../memory-values.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import type { Batch, Vector } from "../vector/vector.js";
import {
  ANYNUM,
  ArraySource,
  BIG,
  CollectSink,
  ResolvedBlockSink,
  DBL,
  INT,
  TEXT,
  batchesOf,
  rowsOf,
  vectorOf,
  type Row,
  type Value,
} from "./join-fixtures.js";
import { ColumnStore } from "./column-store.js";
import { drive, type Operator } from "./pipeline.js";
import type { SortColumn } from "./sort-keys.js";
import type { Frame, FrameBound, Peers } from "./window-frames.js";
import { KeptCharge } from "./spill-pool.js";
import { WindowOwner } from "./window-owner.js";
import { GroupedRows, GroupedTopK, groupedTopKSortable } from "./window-sort.js";
import { SortOperator } from "./sort.js";
import { streamable } from "./window-stream.js";
import {
  STREAM_ROWS,
  validateWindowSpec,
  WindowOperator,
  windowMinimumBytes,
  windowRetainingMinimumBytes,
  type WindowFunctionSpec,
  type WindowSpec,
} from "./window.js";

vi.setConfig({ testTimeout: process.env.CI === undefined ? 180_000 : 300_000 });

const SEEDS = seedsFor("next-window", [0x3d1, 0xb7_3, 0x77]);
// Columns: p (partition, NULLs), k (order, ties, NULLs), x (float, NULLs), y (int64), t (text),
// o (small int: offsets, buckets), id (unique).
export const TYPES: PhysicalType[] = [INT, INT, DBL, BIG, TEXT, INT, INT];
const [P, K, X, Y, T, O, ID] = [0, 1, 2, 3, 4, 5, 6];

export function generateRows(random: () => number, n: number, parts: number, keys = 20): Row[] {
  return Array.from({ length: n }, (_, i): Row => [
    random() < 0.05 ? null : Math.floor(random() * parts),
    random() < 0.08 ? null : Math.floor(random() * keys),
    random() < 0.1 ? null : Math.round(random() * 1e4) / 64,
    random() < 0.05 ? null : BigInt(Math.floor(random() * 2e6) - 1e6),
    random() < 0.1 ? null : `t${String(Math.floor(random() * 50))}`,
    random() < 0.1 ? null : Math.floor(random() * 3),
    i,
  ]);
}

// --- the oracle (ported from ir-reference.ts windowRows) ----------------------------------

function compareKey(a: Value, b: Value, key: SortColumn): number {
  if (a === null || b === null) {
    if (a === null && b === null) return 0;
    return (a === null) === (key.nulls === "first") ? -1 : 1;
  }
  const order = a < b ? -1 : a > b ? 1 : 0;
  return key.direction === "desc" ? -order : order;
}

function sameKeys(a: Row, b: Row, keys: readonly SortColumn[]): boolean {
  return keys.every((key) => compareKey(a[key.column] ?? null, b[key.column] ?? null, key) === 0);
}

function isBetter(v: Exclude<Value, null>, best: Exclude<Value, null>, isMax: boolean): boolean {
  if (typeof v === "number" && typeof best === "number") {
    if (Number.isNaN(v)) return isMax ? true : Number.isNaN(best);
    if (Number.isNaN(best)) return !isMax;
    return isMax ? v > best : v < best;
  }
  return isMax ? v > best : v < best;
}

/** Coefficient of PostgreSQL NUMERIC's rounded integer quotient (the fixture sink omits scale). */
function averageCoefficient(sum: bigint, count: number): bigint {
  const d = BigInt(count);
  let a = sum < 0n ? -sum : sum;
  let b = d;
  let scale = 16;
  for (; a >= 10000n; a /= 10000n) scale -= 4;
  for (; b >= 10000n; b /= 10000n) scale += 4;
  if (a <= b) scale += 4;
  const numerator = sum * 10n ** BigInt(Math.max(0, scale));
  return (numerator + (sum < 0n ? -(d / 2n) : d / 2n)) / d;
}

/** Expected function values for one partition's rows, in their (sorted) order. */
export function oracle(spec: WindowSpec, rows: readonly Row[]): Value[][] {
  const n = rows.length;
  const fnCount = spec.functions.length;
  const out: Value[][] = Array.from({ length: n }, () => new Array<Value>(fnCount));
  if (n === 0) return out;

  const ordered = spec.orderBy.length > 0;
  const peerStart = new Int32Array(n);
  const peerEnd = new Int32Array(n);
  const groupOf = new Int32Array(n);
  const groupStarts: number[] = [];
  const groupEnds: number[] = [];
  if (!ordered) {
    peerStart.fill(0);
    peerEnd.fill(n - 1);
    groupOf.fill(0);
    groupStarts.push(0);
    groupEnds.push(n - 1);
  } else {
    let g = 0;
    let i = 0;
    while (i < n) {
      let e = i;
      while (e + 1 < n && sameKeys(rows[e] ?? [], rows[e + 1] ?? [], spec.orderBy)) e++;
      for (let k = i; k <= e; k++) {
        peerStart[k] = i;
        peerEnd[k] = e;
        groupOf[k] = g;
      }
      groupStarts.push(i);
      groupEnds.push(e);
      g++;
      i = e + 1;
    }
  }

  const first = spec.orderBy[0];
  const descending = first?.direction === "desc";
  const nullsFirst = first?.nulls === "first";
  const sortCol = first?.column;
  let hasNaNSortKey = false;
  if (sortCol !== undefined) {
    for (let i = 0; i < n; i++) {
      const v = rows[i]?.[sortCol];
      if (typeof v === "number" && Number.isNaN(v)) {
        hasNaNSortKey = true;
        break;
      }
    }
  }

  const position = (frame: Frame, bound: FrameBound, index: number, end: boolean): number => {
    switch (bound.kind) {
      case "unbounded-preceding":
        return 0;
      case "unbounded-following":
        return n - 1;
      case "current-row":
        return frame.unit === "rows"
          ? index
          : end
            ? (peerEnd[index] ?? index)
            : (peerStart[index] ?? index);
    }
    const amount = bound.offset ?? 0;
    const sign = bound.kind === "preceding" ? -1 : 1;
    if (frame.unit === "rows") return index + sign * amount;
    if (frame.unit === "groups") {
      const group = (groupOf[index] ?? 0) + sign * amount;
      if (group < 0) return end ? -1 : 0;
      if (group >= groupStarts.length) return end ? n - 1 : n;
      return end ? (groupEnds[group] ?? 0) : (groupStarts[group] ?? 0);
    }
    // RANGE with an offset. PostgreSQL (checked with PGlite; the reference interpreter differs
    // here): for a non-NULL row, NULL keys sort below every value with NULLS FIRST and above
    // every value with NULLS LAST; a NULL row's offset bounds are its peers'.
    const own = sortCol === undefined ? null : (rows[index]?.[sortCol] ?? null);
    if (own === null) return end ? (peerEnd[index] ?? index) : (peerStart[index] ?? index);
    const step = (descending ? -sign : sign) * amount;
    // An int8 key compares exactly (bigints: PostgreSQL's in_range for int8), others as
    // numbers.
    const exact = typeof own === "bigint";
    const target = exact ? 0 : Number(own) + step;
    const targetBig = exact ? own + BigInt(step) : 0n;
    const inside = (rowIndex: number): boolean => {
      const key = sortCol === undefined ? null : (rows[rowIndex]?.[sortCol] ?? null);
      // In sort order: a NULL is before every value (NULLS FIRST) or after (NULLS LAST).
      const c =
        key === null
          ? nullsFirst !== descending
            ? -1
            : 1
          : exact
            ? (key as bigint) < targetBig
              ? -1
              : (key as bigint) > targetBig
                ? 1
                : 0
            : Number(key) < target
              ? -1
              : Number(key) > target
                ? 1
                : 0;
      const before = descending ? c > 0 : c < 0;
      const after = descending ? c < 0 : c > 0;
      return end ? !after : !before;
    };
    if (hasNaNSortKey) {
      if (end) {
        for (let c = n - 1; c >= 0; c--) if (inside(c)) return c;
        return -1;
      }
      for (let c = 0; c < n; c++) if (inside(c)) return c;
      return n;
    }
    if (end) {
      let lo = 0;
      let hi = n - 1;
      let ans = -1;
      while (lo <= hi) {
        const mid = (lo + hi) >>> 1;
        if (inside(mid)) {
          ans = mid;
          lo = mid + 1;
        } else {
          hi = mid - 1;
        }
      }
      return ans;
    }
    let lo = 0;
    let hi = n - 1;
    let ans = n;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (inside(mid)) {
        ans = mid;
        hi = mid - 1;
      } else {
        lo = mid + 1;
      }
    }
    return ans;
  };

  // Up to 3 inclusive non-empty sub-ranges [lo0,hi0], [lo1,hi1], [lo2,hi2] for a row's frame.
  const segLo = new Int32Array(3);
  const segHi = new Int32Array(3);
  const frameSegments = (frame: Frame | null, index: number): number => {
    const pS = peerStart[index] ?? index;
    const pE = peerEnd[index] ?? index;
    if (frame === null) {
      segLo[0] = 0;
      segHi[0] = ordered ? pE : n - 1;
      return 1;
    }
    const start = Math.max(0, position(frame, frame.start, index, false));
    const end = Math.min(n - 1, position(frame, frame.end, index, true));
    if (start > end) return 0;
    let count = 0;
    switch (frame.exclude) {
      case "no-others":
        segLo[0] = start;
        segHi[0] = end;
        return 1;
      case "current-row": {
        const leftHi = Math.min(end, index - 1);
        if (start <= leftHi) {
          segLo[count] = start;
          segHi[count] = leftHi;
          count++;
        }
        const rightLo = Math.max(start, index + 1);
        if (rightLo <= end) {
          segLo[count] = rightLo;
          segHi[count] = end;
          count++;
        }
        return count;
      }
      case "group": {
        const leftHi = Math.min(end, pS - 1);
        if (start <= leftHi) {
          segLo[count] = start;
          segHi[count] = leftHi;
          count++;
        }
        const rightLo = Math.max(start, pE + 1);
        if (rightLo <= end) {
          segLo[count] = rightLo;
          segHi[count] = end;
          count++;
        }
        return count;
      }
      case "ties": {
        const leftHi = Math.min(end, pS - 1);
        if (start <= leftHi) {
          segLo[count] = start;
          segHi[count] = leftHi;
          count++;
        }
        if (start <= index && index <= end) {
          segLo[count] = index;
          segHi[count] = index;
          count++;
        }
        const rightLo = Math.max(start, pE + 1);
        if (rightLo <= end) {
          segLo[count] = rightLo;
          segHi[count] = end;
          count++;
        }
        return count;
      }
    }
  };

  const amountOf = (call: WindowFunctionSpec, row: Row): Value => {
    const amount = call.amount;
    if (amount === undefined || amount === null) return null;
    return typeof amount === "number" ? amount : (row[amount.column] ?? null);
  };

  for (let f = 0; f < fnCount; f++) {
    const call = spec.functions[f];
    if (call === undefined) continue;
    const argCol = call.arg;
    const arg = (target: number): Value =>
      argCol === null ? true : (rows[target]?.[argCol] ?? null);
    const setOut = (rowIndex: number, val: Value) => {
      const target = out[rowIndex];
      if (target !== undefined) target[f] = val;
    };

    switch (call.fn) {
      case "row_number":
        for (let i = 0; i < n; i++) setOut(i, BigInt(i + 1));
        continue;
      case "rank":
        for (let i = 0; i < n; i++) setOut(i, BigInt((peerStart[i] ?? i) + 1));
        continue;
      case "dense_rank":
        for (let i = 0; i < n; i++) setOut(i, BigInt((groupOf[i] ?? 0) + 1));
        continue;
      case "percent_rank":
        for (let i = 0; i < n; i++) setOut(i, n <= 1 ? 0 : (peerStart[i] ?? i) / (n - 1));
        continue;
      case "cume_dist":
        for (let i = 0; i < n; i++) setOut(i, ((peerEnd[i] ?? i) + 1) / n);
        continue;
      case "ntile":
        for (let i = 0; i < n; i++) {
          const buckets = amountOf(call, rows[i] ?? []);
          if (buckets === null) {
            setOut(i, null);
            continue;
          }
          const count = Number(buckets);
          const size = Math.floor(n / count);
          const larger = n % count;
          const boundary = larger * (size + 1);
          setOut(
            i,
            i < boundary
              ? Math.floor(i / (size + 1)) + 1
              : larger + Math.floor((i - boundary) / Math.max(size, 1)) + 1,
          );
        }
        continue;
      case "lag":
      case "lead": {
        const fb =
          call.fallback === undefined || call.fallback === null ? null : fallbackValue(call);
        const isLag = call.fn === "lag";
        for (let i = 0; i < n; i++) {
          const offset =
            call.amount === undefined || call.amount === null ? 1 : amountOf(call, rows[i] ?? []);
          if (offset === null) {
            setOut(i, null);
            continue;
          }
          const target = isLag ? i - Number(offset) : i + Number(offset);
          setOut(i, target >= 0 && target < n ? arg(target) : fb);
        }
        continue;
      }
      case "first_value":
        for (let i = 0; i < n; i++) {
          const segs = frameSegments(call.frame, i);
          setOut(i, segs === 0 ? null : arg(segLo[0] ?? 0));
        }
        continue;
      case "last_value":
        for (let i = 0; i < n; i++) {
          const segs = frameSegments(call.frame, i);
          setOut(i, segs === 0 ? null : arg(segHi[segs - 1] ?? 0));
        }
        continue;
      case "nth_value":
        for (let i = 0; i < n; i++) {
          const nthVal = amountOf(call, rows[i] ?? []);
          if (nthVal === null) {
            setOut(i, null);
            continue;
          }
          const nth = Number(nthVal);
          if (nth <= 0) {
            setOut(i, null);
            continue;
          }
          const segs = frameSegments(call.frame, i);
          let rem = nth - 1;
          let found: Value = null;
          for (let s = 0; s < segs; s++) {
            const lo = segLo[s] ?? 0;
            const hi = segHi[s] ?? 0;
            const len = hi - lo + 1;
            if (rem < len) {
              found = arg(lo + rem);
              break;
            }
            rem -= len;
          }
          setOut(i, found);
        }
        continue;
      case "count_star":
        for (let i = 0; i < n; i++) {
          const segs = frameSegments(call.frame, i);
          let total = 0;
          for (let s = 0; s < segs; s++) total += (segHi[s] ?? 0) - (segLo[s] ?? 0) + 1;
          setOut(i, BigInt(total));
        }
        continue;
      case "count": {
        const nonNull = new Int32Array(n + 1);
        for (let i = 0; i < n; i++) nonNull[i + 1] = (nonNull[i] ?? 0) + (arg(i) !== null ? 1 : 0);
        for (let i = 0; i < n; i++) {
          const segs = frameSegments(call.frame, i);
          let total = 0;
          for (let s = 0; s < segs; s++)
            total += (nonNull[(segHi[s] ?? 0) + 1] ?? 0) - (nonNull[segLo[s] ?? 0] ?? 0);
          setOut(i, BigInt(total));
        }
        continue;
      }
      case "min":
      case "max": {
        const isMax = call.fn === "max";
        const frame = call.frame;
        const isPrefix =
          frame === null ||
          (frame.start.kind === "unbounded-preceding" && frame.exclude === "no-others");
        const isSuffix =
          frame !== null &&
          frame.end.kind === "unbounded-following" &&
          frame.exclude === "no-others";
        if (isPrefix) {
          const prefixBest: Value[] = new Array<Value>(n);
          let best: Exclude<Value, null> | null = null;
          for (let i = 0; i < n; i++) {
            const v = arg(i);
            if (v !== null) best = best === null || isBetter(v, best, isMax) ? v : best;
            prefixBest[i] = best;
          }
          for (let i = 0; i < n; i++) {
            const segs = frameSegments(frame, i);
            setOut(i, segs === 0 ? null : (prefixBest[segHi[0] ?? 0] ?? null));
          }
        } else if (isSuffix) {
          const suffixBest: Value[] = new Array<Value>(n);
          let best: Exclude<Value, null> | null = null;
          for (let i = n - 1; i >= 0; i--) {
            const v = arg(i);
            // Backward fold: earlier rows win ties (matching left-to-right -0 vs +0).
            if (v !== null) best = best === null || !isBetter(best, v, isMax) ? v : best;
            suffixBest[i] = best;
          }
          for (let i = 0; i < n; i++) {
            const segs = frameSegments(frame, i);
            setOut(i, segs === 0 ? null : (suffixBest[segLo[0] ?? 0] ?? null));
          }
        } else {
          for (let i = 0; i < n; i++) {
            const segs = frameSegments(frame, i);
            let best: Exclude<Value, null> | null = null;
            for (let s = 0; s < segs; s++) {
              const lo = segLo[s] ?? 0;
              const hi = segHi[s] ?? 0;
              for (let c = lo; c <= hi; c++) {
                const v = arg(c);
                if (v !== null) best = best === null || isBetter(v, best, isMax) ? v : best;
              }
            }
            setOut(i, best);
          }
        }
        continue;
      }
      case "sum":
      case "avg": {
        const isSum = call.fn === "sum";
        const frame = call.frame;
        let firstKind: "none" | "bigint" | "number" = "none";
        for (let i = 0; i < n; i++) {
          const v = arg(i);
          if (v !== null) {
            firstKind = typeof v === "bigint" || call.type.kind === "decimal" ? "bigint" : "number";
            break;
          }
        }
        if (firstKind === "none") {
          for (let i = 0; i < n; i++) setOut(i, null);
          continue;
        }
        const nonNull = new Int32Array(n + 1);
        if (firstKind === "bigint") {
          const prefixBig: bigint[] = new Array<bigint>(n + 1);
          prefixBig[0] = 0n;
          for (let i = 0; i < n; i++) {
            const v = arg(i);
            const prevCount = nonNull[i] ?? 0;
            const prevSum = prefixBig[i] ?? 0n;
            if (v !== null) {
              nonNull[i + 1] = prevCount + 1;
              prefixBig[i + 1] = prevSum + BigInt(v);
            } else {
              nonNull[i + 1] = prevCount;
              prefixBig[i + 1] = prevSum;
            }
          }
          for (let i = 0; i < n; i++) {
            const segs = frameSegments(frame, i);
            let cnt = 0;
            let sum = 0n;
            for (let s = 0; s < segs; s++) {
              const lo = segLo[s] ?? 0;
              const hi1 = (segHi[s] ?? 0) + 1;
              cnt += (nonNull[hi1] ?? 0) - (nonNull[lo] ?? 0);
              sum += (prefixBig[hi1] ?? 0n) - (prefixBig[lo] ?? 0n);
            }
            setOut(i, cnt === 0 ? null : isSum ? sum : averageCoefficient(sum, cnt));
          }
        } else {
          const isPrefix =
            frame === null ||
            (frame.start.kind === "unbounded-preceding" && frame.exclude === "no-others");
          const asInt64 = isSum && call.type.kind === "int64";
          if (isPrefix) {
            const prefixNum = new Float64Array(n + 1);
            let acc = 0;
            for (let i = 0; i < n; i++) {
              const v = arg(i);
              const prevCount = nonNull[i] ?? 0;
              if (v !== null) {
                nonNull[i + 1] = prevCount + 1;
                acc += Number(v);
              } else {
                nonNull[i + 1] = prevCount;
              }
              prefixNum[i + 1] = acc;
            }
            for (let i = 0; i < n; i++) {
              const segs = frameSegments(frame, i);
              if (segs === 0) {
                setOut(i, null);
                continue;
              }
              const hi1 = (segHi[0] ?? 0) + 1;
              const cnt = nonNull[hi1] ?? 0;
              if (cnt === 0) {
                setOut(i, null);
                continue;
              }
              const sum = prefixNum[hi1] ?? 0;
              setOut(i, isSum ? (asInt64 ? BigInt(sum) : sum) : sum / cnt);
            }
          } else {
            for (let i = 0; i < n; i++) {
              const segs = frameSegments(frame, i);
              let cnt = 0;
              let sum = 0;
              for (let s = 0; s < segs; s++) {
                const lo = segLo[s] ?? 0;
                const hi = segHi[s] ?? 0;
                for (let c = lo; c <= hi; c++) {
                  const v = arg(c);
                  if (v !== null) {
                    cnt++;
                    sum += Number(v);
                  }
                }
              }
              setOut(i, cnt === 0 ? null : isSum ? (asInt64 ? BigInt(sum) : sum) : sum / cnt);
            }
          }
        }
        continue;
      }
    }
  }
  return out;
}

function fallbackValue(call: WindowFunctionSpec): Value {
  const vector = call.fallback;
  if (vector?.form !== "flat") return null;
  const data = vector.data;
  if (data.layout === "varlen")
    return new TextDecoder().decode(
      data.bytes.subarray(data.offsets[0] ?? 0, data.offsets[1] ?? 0),
    );
  if (data.layout === "f64" || data.layout === "i32") return data.values[0] ?? null;
  if (data.layout === "int64")
    return data.values.repr === "safe"
      ? BigInt(data.values.values[0] ?? 0)
      : (data.values.values[0] ?? 0n);
  return null;
}

// --- the operator -------------------------------------------------------------------------

/** A grant-local observer has no shared method to restore after an abandoned body. */
function observeGrant(grant: Grant, observed?: number[]): Grant {
  if (observed === undefined) return grant;
  return new Proxy(grant, {
    get(target, key) {
      if (key === "allocate")
        return (bytes: number) => {
          observed.push(bytes);
          return target.allocate(bytes);
        };
      const value: unknown = Reflect.get(target, key, target);
      return typeof value === "function"
        ? (value as (...args: unknown[]) => unknown).bind(target)
        : value;
    },
  });
}

let windows = 0;
/** What this grant's window takes out of the room it keeps, which the grant does not see. */
function observeKept(grant: Grant, observed?: number[]): { mockRestore(): void } | null {
  if (observed === undefined) return null;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its own receiver.
  const allocate = KeptCharge.prototype.allocate;
  return vi.spyOn(KeptCharge.prototype, "allocate").mockImplementation(function (
    this: KeptCharge,
    bytes,
  ) {
    if (this.grant.label === grant.label) observed.push(bytes);
    return allocate.call(this, bytes);
  });
}

export async function runWindow(
  spec: WindowSpec,
  rows: readonly Row[],
  options: {
    slack?: number;
    blockEvery?: number;
    batchRows?: number;
    dictionary?: boolean;
    int64?: "safe" | "int64";
    allocations?: number[];
    sink?: CollectSink;
    stopped?: () => boolean;
  } = {},
) {
  const minimum = windowMinimumBytes(spec.types, spec.functions.length);
  const cap =
    options.slack === undefined
      ? 512 << 20
      : Math.max(
          minimum + options.slack + (1 << 20),
          Math.ceil(((minimum + options.slack) * 8) / 7),
        );
  const governor = new Governor(cap);
  const spill = new MemorySpillService();
  const label = `window ${String(++windows)}`;
  const grant = await governor.admit({ label, minimumBytes: minimum, spillable: true });
  // Observe only this history's grant. An abandoned body cannot capture another test's
  // allocations or restore over its observer (unlike a shared Charge.prototype spy).
  const ownedGrant = observeGrant(grant, options.allocations);
  const kept = observeKept(ownedGrant, options.allocations);
  const sink = options.sink ?? new CollectSink(options.blockEvery ?? 0);
  const op = new WindowOperator(
    spec,
    {
      grant: ownedGrant,
      spill,
      queryId: 6,
      ...(options.stopped === undefined ? {} : { stopped: options.stopped }),
    },
    sink,
  );
  try {
    await drive(
      new ArraySource(
        batchesOf(spec.types, rows, {
          batchRows: options.batchRows ?? 2048,
          dictionary: options.dictionary ?? false,
          ...(options.int64 === undefined ? {} : { int64: options.int64 }),
        }),
      ),
      op,
    );
    await op.closed;
  } finally {
    kept?.mockRestore();
  }
  expect(sink.finished).toBe(true);
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
  return { rows: sink.rows, profile: op.profile, pushes: sink.pushes };
}

/** Output ⊆ input once each, sorted by (partition, order), and every value the oracle's. */
export function checkWindow(spec: WindowSpec, input: readonly Row[], output: readonly Row[]): void {
  const width = spec.types.length;
  expect(output.length).toBe(input.length);
  const ids = new Set(output.map((row) => row[ID]));
  expect(ids.size).toBe(input.length);
  const partKeys: SortColumn[] = spec.partitionBy.map((column) => ({
    column,
    direction: "asc",
    nulls: "last",
    collation: null,
  }));
  const keys = [...partKeys, ...spec.orderBy];
  // Partitions are contiguous runs; within one, rows are in ORDER BY order.
  const seen = new Set<string>();
  let start = 0;
  for (let i = 1; i <= output.length; i++) {
    const prev = output[i - 1] ?? [];
    const row = output[i];
    if (row !== undefined) {
      let order = 0;
      for (const key of keys) {
        order = compareKey(prev[key.column] ?? null, row[key.column] ?? null, key);
        if (order !== 0) break;
      }
      if (order > 0) expect(order).toBeLessThanOrEqual(0);
      if (sameKeys(prev, row, partKeys)) continue;
    }
    const partition = output.slice(start, i);
    const name = JSON.stringify(spec.partitionBy.map((c) => String(partition[0]?.[c] ?? null)));
    if (seen.has(name)) expect(seen.has(name)).toBe(false);
    seen.add(name);
    const expected = oracle(spec, partition);
    const fnCount = spec.functions.length;
    for (let j = 0; j < partition.length; j++) {
      const r = partition[j] ?? [];
      const want = expected[j] ?? [];
      for (let f = 0; f < fnCount; f++) {
        const value = r[width + f];
        const w = want[f] ?? null;
        if (Object.is(value, w)) continue;
        const call = spec.functions[f];
        const label = `${call?.fn ?? "?"} row ${String(j)} of partition ${name} (frame ${JSON.stringify(call?.frame)})`;
        if (
          process.env.WINDOW_DEBUG === "1" &&
          !(
            value === w ||
            (typeof value === "number" && typeof w === "number" && Number.isNaN(w))
          ) &&
          JSON.stringify(String(value)) !== JSON.stringify(String(w))
        )
          process.stderr.write(
            `MISMATCH ${label} actual ${String(value)} expected ${String(w)} row ${JSON.stringify(partition[j]?.map(String))} neighbours ${JSON.stringify(partition.slice(Math.max(0, j - 3), j + 4).map((x) => [x[K], x[T]].map(String)))}\n`,
          );
        if (typeof value === "number" && typeof w === "number" && Number.isNaN(w))
          expect(Number.isNaN(value), label).toBe(true);
        else expect(value, label).toEqual(w);
      }
    }
    start = i;
  }
}

// --- generated specs ------------------------------------------------------------------------

const KINDS = [
  "unbounded-preceding",
  "preceding",
  "current-row",
  "following",
  "unbounded-following",
] as const;

function randomFrame(random: () => number, rangeOk: boolean): Frame | null {
  if (random() < 0.2) return null;
  const units = rangeOk ? (["rows", "range", "groups"] as const) : (["rows", "groups"] as const);
  const unit = units[Math.floor(random() * units.length)] ?? "rows";
  let a = Math.floor(random() * 4);
  let b = 1 + Math.floor(random() * 4);
  if (a > b) [a, b] = [b, a];
  const bound = (index: number): FrameBound => {
    const kind = KINDS[index] ?? "current-row";
    return {
      kind,
      offset: kind === "preceding" || kind === "following" ? Math.floor(random() * 4) : null,
    };
  };
  const excludes = ["no-others", "current-row", "group", "ties"] as const;
  return {
    unit,
    start: bound(a),
    end: bound(b),
    exclude: excludes[Math.floor(random() * excludes.length)] ?? "no-others",
  };
}

function columnOfBatch(batch: Batch, column: number): Vector {
  const vector = batch.columns[column];
  if (vector === undefined) throw new RangeError("Missing column");
  return vector;
}

const TEXT_FALLBACK = vectorOf(TEXT, ["dflt"]);

function randomCall(random: () => number, rangeOk: boolean): WindowFunctionSpec {
  const pick = <T>(items: readonly T[]): T => items[Math.floor(random() * items.length)] as T;
  const fn = pick([
    "row_number",
    "rank",
    "dense_rank",
    "percent_rank",
    "cume_dist",
    "ntile",
    "lag",
    "lead",
    "first_value",
    "last_value",
    "nth_value",
    "count",
    "count_star",
    "sum",
    "avg",
    "min",
    "max",
  ]);
  const frame = randomFrame(random, rangeOk);
  switch (fn) {
    case "row_number":
    case "rank":
    case "dense_rank":
      return { fn, arg: null, frame: null, type: BIG };
    case "percent_rank":
    case "cume_dist":
      return { fn, arg: null, frame: null, type: DBL };
    case "ntile":
      return {
        fn,
        arg: null,
        amount: random() < 0.5 ? 1 + Math.floor(random() * 5) : null,
        frame: null,
        type: INT,
      };
    case "lag":
    case "lead": {
      const text = random() < 0.5;
      return {
        fn,
        arg: text ? T : Y,
        amount:
          random() < 0.3 ? { column: O } : random() < 0.5 ? null : Math.floor(random() * 4) - 1,
        fallback: text && random() < 0.5 ? TEXT_FALLBACK : null,
        frame: null,
        type: text ? TEXT : BIG,
      };
    }
    case "first_value":
    case "last_value":
      return { fn, arg: random() < 0.5 ? T : X, frame, type: random() < 0.5 ? TEXT : DBL };
    case "nth_value":
      return {
        fn,
        arg: T,
        amount: 1 + Math.floor(random() * 3),
        frame,
        type: TEXT,
      };
    case "count_star":
      return { fn, arg: null, frame, type: BIG };
    case "count":
      return { fn, arg: pick([X, Y, T]), frame, type: BIG };
  }
  const arg = pick([X, Y, K]);
  const argType = arg === X ? DBL : arg === Y ? BIG : INT;
  const type: PhysicalType =
    fn === "avg"
      ? arg === X
        ? DBL
        : ANYNUM
      : fn === "sum"
        ? argType === INT
          ? BIG
          : argType === BIG
            ? { kind: "decimal", precision: null, scale: 0 }
            : DBL
        : argType;
  return { fn, arg, frame, type };
}

function fixTypes(call: WindowFunctionSpec): WindowFunctionSpec {
  // Value functions return their argument's type.
  if (call.fn === "first_value" || call.fn === "last_value")
    return { ...call, type: call.arg === T ? TEXT : DBL };
  return call;
}

function randomSpec(random: () => number): WindowSpec {
  const partitionBy = random() < 0.8 ? [P] : [];
  const rangeOnly = random() < 0.4;
  const direction = random() < 0.5 ? "asc" : "desc";
  const nulls = random() < 0.5 ? "first" : "last";
  const orderBy: SortColumn[] =
    random() < 0.1
      ? []
      : rangeOnly
        ? [{ column: K, direction, nulls, collation: null }]
        : [
            { column: K, direction, nulls, collation: null },
            ...(random() < 0.5
              ? [{ column: ID, direction: "asc" as const, nulls: "last" as const, collation: null }]
              : []),
          ];
  const rangeOk = orderBy.length === 1;
  const count = 1 + Math.floor(random() * 4);
  const functions = Array.from({ length: count }, () => fixTypes(randomCall(random, rangeOk)));
  // Without ORDER BY, only frames that need no order are meaningful; RANGE offsets need one key.
  return { types: TYPES, partitionBy, orderBy, functions };
}

describe("window: generated against the oracle", () => {
  for (const seed of SEEDS)
    for (const tight of [false, true])
      it(`seed ${String(seed)}${tight ? ", spilled" : ""}`, async () => {
        const random = mulberry32(seed + (tight ? 101 : 0));
        let spilled = 0;
        for (let round = 0; round < (tight ? 6 : 24); round++) {
          let spec = randomSpec(random);
          // A partition too large for the grant streams: only streamable calls (column-valued
          // amounts and the like hold a whole partition, window-stream.ts).
          if (tight) {
            const base = spec;
            const functions = base.functions.filter((call) => streamable(base, call) === null);
            if (functions.length === 0) continue;
            // Streams past 1,024 rows (the oracle is quadratic per partition: at least eight).
            spec = { ...base, partitionBy: [P], functions, streamRows: 1024 };
          }
          const parts = tight
            ? 16 + Math.floor(random() * 32)
            : random() < 0.2
              ? 1
              : 1 + Math.floor(random() * 40);
          // Tight: many keys, so peer groups (and the frames built on them) stay small while the
          // sort spills and large partitions stream; memory is bounded by the frame.
          const rows = generateRows(
            random,
            tight ? 24_000 : 1 + Math.floor(random() * 3000),
            parts,
            tight ? 5000 : 20,
          );
          if (process.env.WINDOW_DEBUG === "1")
            process.stderr.write(
              `ROUND ${String(round)} rows ${String(rows.length)} ${JSON.stringify(spec.functions.map((f) => [f.fn, f.arg, f.amount, f.frame]))} part ${JSON.stringify(spec.partitionBy)} order ${JSON.stringify(spec.orderBy)}\n`,
            );
          const result = await runWindow(spec, rows, {
            // The minimum grant: the sort spills, and a partition too large to hold streams.
            ...(tight ? { slack: 0 } : {}),
            blockEvery: random() < 0.3 ? 2 : 0,
            batchRows: 1 + Math.floor(random() * 2048),
          });
          const checkStart = performance.now();
          checkWindow(spec, rows, result.rows);
          if (process.env.WINDOW_DEBUG === "1")
            process.stderr.write(
              `TIMING round ${String(round)} check ${(performance.now() - checkStart).toFixed(0)} ms\n`,
            );
          spilled +=
            result.profile.sort.runs +
            result.profile.spilledPartitions +
            result.profile.streamedPartitions;
        }
        if (tight) expect(spilled).toBeGreaterThan(0);
      }, 120_000);
});

const RANKS = new Set(["row_number", "rank", "dense_rank", "percent_rank", "cume_dist", "ntile"]);

/**
 * Whether a row's frame needs the end of its own peer group: the group is then read, and held,
 * before its first row goes out, and a grant smaller than the group may refuse it (53200).
 */
function needsPeers({ frame, fn }: WindowFunctionSpec): boolean {
  if (frame === null)
    return fn === "cume_dist" || !(RANKS.has(fn) || fn === "lag" || fn === "lead");
  const peers = (bound: FrameBound): boolean =>
    bound.kind === "current-row" || bound.kind === "following" || bound.offset === 0;
  return (
    (frame.unit !== "rows" && (peers(frame.end) || frame.start.kind === "following")) ||
    (frame.end.kind === "unbounded-following" &&
      (frame.exclude === "group" || frame.exclude === "ties"))
  );
}

/** The operator's rows, or null where it refused a peer group that some frame needs whole. */
async function runLargePeers(
  spec: WindowSpec,
  rows: readonly Row[],
  options: Parameters<typeof runWindow>[2],
): Promise<Awaited<ReturnType<typeof runWindow>> | null> {
  try {
    return await runWindow(spec, rows, options);
  } catch (error) {
    if (!(error instanceof MemoryAdmissionError) || !spec.functions.some(needsPeers)) throw error;
    // Transient: the statement fits once others release their memory.
    expect(error.sqlState).toBe("53200");
    expect(error.overCap).toBe(false);
    return null;
  }
}

const ahead = (offset: number): FrameBound => ({ kind: "following", offset });
const behind = (offset: number): FrameBound => ({ kind: "preceding", offset });
const UNBOUNDED: FrameBound = { kind: "unbounded-preceding", offset: null };

describe("window: streamed frames hold the rows they need, not the partition", () => {
  for (const seed of seedsFor("next-window-peers", [0x4c1, 0x4c2]))
    it(`seed ${String(seed)}`, async () => {
      const random = mulberry32(seed);
      const reach = createReach<string>("large window peers", WINDOW_PEERS_REACH);
      for (let round = 0; round < 108; round++) {
        reach.beginHistory();
        // Every unit with every exclusion, over three kinds of frame and of data.
        const unit = (["rows", "groups", "range"] as const)[round % 3] ?? "rows";
        const excludes = ["no-others", "current-row", "group", "ties"] as const;
        const exclude = excludes[Math.floor(round / 3) % 4] ?? "no-others";
        const kind = (["before", "past", "any"] as const)[Math.floor(round / 12) % 3];
        // One peer group of most rows: alone, before small ones, or before a large one and small
        // ones (the ring then moves on while the second is read). Or small groups only.
        const large = kind === "before" || (kind === "any" && random() < 0.7);
        const layout = Math.floor(round / 36);
        const ordered = !large || layout > 0 || unit === "range" || random() < 0.5;
        const base: WindowSpec = {
          types: TYPES,
          partitionBy: [P],
          orderBy: ordered
            ? [
                {
                  column: K,
                  direction: random() < 0.5 ? "asc" : "desc",
                  nulls: random() < 0.5 ? "first" : "last",
                  collation: null,
                },
              ]
            : [],
          functions: [],
        };
        const { start, end } = randomFrame(random, ordered) ?? { start: UNBOUNDED, end: behind(2) };
        // An end before the row's peers; a ROWS end can reach past the row as well.
        const ends = unit === "rows" ? [behind(1), behind(0), ahead(1)] : [behind(1), behind(2)];
        // Totals from the partition's start: past the row, only the exclusion needs the row
        // before it.
        const whole = kind === "before" && layout === 0;
        const near = (whole ? ends.at(-1) : ends[Math.floor(random() * ends.length)]) ?? behind(1);
        const frame: Frame =
          kind === "before"
            ? { unit, start: whole || random() < 0.5 ? UNBOUNDED : behind(3), end: near, exclude }
            : kind === "past"
              ? // This start is unknown whenever the next rows are read.
                { unit, start: ahead(3), end: ahead(1), exclude }
              : { unit, start, end, exclude };
        const count: WindowFunctionSpec = { fn: "count_star", arg: null, frame, type: BIG };
        // Four functions: a ring of 17,000 rows is then larger than the grant.
        const functions = [ID, O, K, X].map((arg): WindowFunctionSpec => {
          if (whole) return { fn: arg === X ? "count" : "sum", arg, frame, type: BIG };
          const call = fixTypes(randomCall(random, ordered));
          // A default frame can need the peers, and the round would then only test a refusal.
          const own = call.frame === null && !(kind === "before" && needsPeers(call));
          const framed = own ? call : { ...call, frame };
          // Excluding a row of a large group adds the group again for each of its rows.
          const slow =
            frame.exclude !== "no-others" &&
            needsPeers(count) &&
            ["sum", "avg", "min", "max"].includes(call.fn);
          // cume_dist needs the whole group whatever the frame.
          return slow || call.fn === "cume_dist" || streamable(base, framed) !== null
            ? count
            : framed;
        });
        const spec = { ...base, functions, streamRows: 1024 };
        const { direction, nulls } = base.orderBy[0] ?? {};
        const small = layout > 0 ? 300 : 0;
        const first = layout === 2 ? 13_000 : 17_000;
        const key = (i: number): number | null => {
          const group = !large ? Math.floor(i / 4) : i < first ? 0 : i < 17_000 ? 1 : 2 + (i % 20);
          if (group === 21 && nulls === "last") return null;
          return direction === "desc" ? -group : group;
        };
        const rows = generateRows(random, 17_000 + small, 1).map((row, i): Row => [
          0,
          key(i),
          ...row.slice(2),
        ]);
        const options = { slack: 0, batchRows: 1 + Math.floor(random() * 2048) };
        const result = large
          ? await runLargePeers(spec, rows, options)
          : await runWindow(spec, rows, options);
        if (result === null) {
          reach.reach("refused");
          continue;
        }
        expect(result.profile.streamedPartitions).toBe(1);
        checkWindow(spec, rows, result.rows);
        if (kind === "past") reach.reach(`${unit}, start past the end`);
        if (!large || needsPeers(count)) continue;
        reach.reach(`${unit}, ${exclude}`);
        if (unit === "rows" && whole) reach.reach(`from the start, ${exclude}`);
        if (layout > 0)
          reach.reach(`${unit}, ${layout === 1 ? "later groups" : "a large second group"}`);
      }
      reach.assertReached();
    }, 600_000);
});

describe("window: the grouped sort against the oracle (window-sort.ts)", () => {
  // Partition keys of every grouped kind (int, text — plain or dictionary — int64) or none;
  // ORDER BY keys of ints, floats (NaN-free, NULLs) and int64 (negative), either direction and
  // NULL placement; both paths on the same rows, and a grant tight enough to move the rows to
  // the sort operator part way (the fallback).
  const parts = [[], [P], [T], [Y]] as const;
  const orderKeys = [K, X, Y, ID] as const;
  for (const seed of seedsFor("next-window-grouped", [0x6a1, 0x2b7]))
    it(`seed ${String(seed)}`, async () => {
      const random = mulberry32(seed);
      let grouped = 0;
      let fallbacks = 0;
      for (let round = 0; round < 18; round++) {
        const partitionBy = [...(parts[Math.floor(random() * parts.length)] ?? [])];
        const orderBy: SortColumn[] = Array.from(
          { length: random() < 0.15 ? 0 : 1 + Math.floor(random() * 2) },
          (): SortColumn => ({
            column: orderKeys[Math.floor(random() * orderKeys.length)] ?? K,
            direction: random() < 0.5 ? "asc" : "desc",
            nulls: random() < 0.5 ? "first" : "last",
            collation: null,
          }),
        );
        const single = orderBy.length === 1 ? orderBy[0]?.column : undefined;
        const rangeOk = single === K || single === X;
        const functions = Array.from({ length: 1 + Math.floor(random() * 3) }, () =>
          fixTypes(randomCall(random, rangeOk)),
        );
        const tight = round % 6 === 5;
        const base: WindowSpec = { types: TYPES, partitionBy, orderBy, functions };
        const spec: WindowSpec = tight
          ? {
              ...base,
              functions: functions.filter((call) => streamable(base, call) === null),
              streamRows: 1024,
            }
          : base;
        if (spec.functions.length === 0) continue;
        const rows = generateRows(
          random,
          tight ? 24_000 : 1 + Math.floor(random() * 3000),
          tight ? 24 : 1 + Math.floor(random() * 40),
          tight ? 5000 : 20,
        );
        const options = {
          ...(tight ? { slack: 0 } : {}),
          blockEvery: random() < 0.3 ? 2 : 0,
          batchRows: 1 + Math.floor(random() * 2048),
          dictionary: random() < 0.5,
        };
        // Without ORDER BY a partition is one peer group.
        const result =
          tight && orderBy.length === 0
            ? await runLargePeers(spec, rows, options)
            : await runWindow(spec, rows, options);
        if (result === null) continue;
        checkWindow(spec, rows, result.rows);
        grouped += result.profile.groupedRows > 0 ? 1 : 0;
        fallbacks += result.profile.groupedFallbacks;
        // The sort operator's path gives the same rows (as sets: order among peers is free).
        if (!tight) {
          const sorted = await runWindow({ ...spec, sortPath: "sort" }, rows, options);
          expect(sorted.profile.groupedRows).toBe(0);
          // Peer-order-dependent functions (row_number, first_value, …) may differ among
          // peers: compare only when the order is total (ID is a key).
          if (orderBy.some((k) => k.column === ID)) {
            const key = (row: readonly unknown[]) =>
              JSON.stringify(row, (_, v: unknown) => (typeof v === "bigint" ? `${String(v)}n` : v));
            const theirs = new Map(sorted.rows.map((row) => [row[ID], row]));
            for (const row of result.rows) {
              const id = row[ID];
              const other = theirs.get(id);
              let same = other?.length === row.length;
              if (same && other !== undefined) {
                for (let c = 0; c < row.length; c++)
                  if (!Object.is(row[c], other[c])) {
                    same = false;
                    break;
                  }
              }
              if (!same)
                expect(key(row), `id ${String(id)}`).toBe(
                  other === undefined ? undefined : key(other),
                );
            }
          }
        }
      }
      const replaying = (process.env.MINNOW_SEED ?? "").trim() !== "";
      expect(grouped).toBeGreaterThan(replaying ? 0 : 10);
      void fallbacks;
    }, 600_000);

  it("rows the grant refuses move to the sort operator part way (the fallback)", async () => {
    const random = mulberry32(0x5f1);
    const rows = generateRows(random, 60_000, 30, 5000);
    const spec: WindowSpec = {
      types: TYPES,
      partitionBy: [T],
      orderBy: [
        { column: K, direction: "desc", nulls: "first", collation: null },
        { column: ID, direction: "asc", nulls: "last", collation: null },
      ],
      functions: [
        { fn: "row_number", arg: null, frame: null, type: BIG },
        { fn: "lag", arg: X, frame: null, type: DBL },
        {
          fn: "sum",
          arg: X,
          frame: {
            unit: "rows",
            start: { kind: "preceding", offset: 3 },
            end: { kind: "current-row", offset: null },
            exclude: "no-others",
          },
          type: DBL,
        },
      ],
      streamRows: 1024,
    };
    for (const dictionary of [false, true]) {
      const result = await runWindow(spec, rows, { slack: 0, dictionary, batchRows: 700 });
      expect(result.profile.groupedFallbacks).toBe(1);
      expect(result.profile.sort.rowsIn).toBe(60_000);
      checkWindow(spec, rows, result.rows);
    }
  }, 120_000);

  it("int64 keys past 2^53 order exactly in their two normalized words (BigInt64Array)", async () => {
    // Values one apart around ±2^53 and ±2^62 (a double cannot tell them apart), as ORDER BY
    // keys both ways and as partition keys.
    const values = [0n, 1n, 2n, 3n, 5n].flatMap((d) => [
      TWO53 + d,
      TWO53 - d,
      -TWO53 - d,
      (1n << 62n) + d,
      -(1n << 62n) - d,
    ]);
    const rows = values.flatMap((y, i) => [0, 1].map((p): Row => [p, 0, 0, y, null, 0, 2 * i + p]));
    for (const direction of ["asc", "desc"] as const)
      for (const partitionBy of [[P], [Y]]) {
        const spec: WindowSpec = {
          types: TYPES,
          partitionBy,
          orderBy: [{ column: Y, direction, nulls: "last", collation: null }],
          functions: [
            { fn: "row_number", arg: null, frame: null, type: BIG },
            { fn: "rank", arg: null, frame: null, type: BIG },
          ],
        };
        const result = await runWindow(spec, rows, { int64: "int64", batchRows: 7 });
        expect(result.profile.groupedRows).toBe(rows.length);
        checkWindow(spec, rows, result.rows);
      }
  });

  it("a partition column a function reads is stored and gathered (first_value, count of it)", async () => {
    const random = mulberry32(0x91);
    const rows = generateRows(random, 2000, 7);
    const spec: WindowSpec = {
      types: TYPES,
      partitionBy: [T],
      orderBy: [{ column: ID, direction: "desc", nulls: "last", collation: null }],
      functions: [
        { fn: "first_value", arg: T, frame: null, type: TEXT },
        { fn: "count", arg: T, frame: null, type: BIG },
        { fn: "lag", arg: T, frame: null, type: TEXT },
      ],
    };
    for (const dictionary of [false, true]) {
      const result = await runWindow(spec, rows, { dictionary, batchRows: 300 });
      expect(result.profile.groupedRows).toBe(2000);
      checkWindow(spec, rows, result.rows);
    }
  });
});

// --- exact int64, wide floats, long offsets --------------------------------------------

const TWO53 = 9007199254740992n;
const BIG_VALUES = [
  TWO53 - 1n,
  TWO53,
  TWO53 + 1n,
  TWO53 + 3n,
  -TWO53 - 1n,
  -TWO53 - 5n,
  (1n << 62n) + 7n,
  -(1n << 62n) - 9n,
  12n,
  -40n,
];
const WIDE_FLOATS = [0.1, -0.3, 1e20, -1e20, 4503599627370495.5, 9007199254740991, 7.25, -2.5];

/**
 * Rows whose int64 column y holds values past ±2^53 (sent as BigInt64Array) and whose float x
 * has fractions next to magnitudes past 2^53, so running counts and sums cross it.
 */
function wideRows(random: () => number, n: number, parts: number): Row[] {
  const pick = <V>(items: readonly V[]): V => items[Math.floor(random() * items.length)] as V;
  return Array.from({ length: n }, (_, i): Row => [
    random() < 0.05 ? null : Math.floor(random() * parts),
    random() < 0.08 ? null : Math.floor(random() * 20),
    random() < 0.1 ? null : random() < 0.6 ? pick(WIDE_FLOATS) : Math.round(random() * 1e4) / 64,
    random() < 0.08 ? null : pick(BIG_VALUES) + BigInt(Math.floor(random() * 3)),
    random() < 0.1 ? null : `t${String(Math.floor(random() * 50))}`,
    random() < 0.1 ? null : Math.floor(random() * 3),
    i,
  ]);
}

const EXACT_STATES = [
  "int64 past 2^53 as BigInt64Array",
  "MIN/MAX over int64 past 2^53",
  "RANGE offsets over int64 keys past 2^53",
  "COUNT over floats crossing 2^53",
  "SUM over floats crossing 2^53",
  "lag/lead looking back past the 4,096-row head",
  "lag/lead looking ahead past the 4,096-row head",
  "grouped sort over int64 keys past 2^53",
] as const;

describe("window: partitions of mixed sizes against the oracle", () => {
  // Small partitions share output batches (`#packed`): the rows and their order stay the oracle's,
  // and the batches a consumer takes follow the rows, not the partitions.
  const reach = createReach("next-window-packing", WINDOW_PACKING_REACH);
  afterAll(() => {
    reach.assertReached();
  });
  /** Partition sizes around the batch and the gathering bounds, in partition order. */
  const sizesOf = (random: () => number, large: boolean): number[] => {
    const sizes: number[] = [];
    const one = !large && random() < 0.4;
    for (let left = 1500 + Math.floor(random() * 3500); left > 0;) {
      const pick = random();
      const size = one
        ? 1
        : large && pick < 0.02
          ? 200 + Math.floor(random() * 2200)
          : 1 + Math.floor(random() * (pick < 0.7 ? 3 : 40));
      sizes.push(size);
      left -= size;
    }
    if (large) sizes[Math.floor(random() * sizes.length)] = 257 + Math.floor(random() * 2000);
    return sizes;
  };
  for (const seed of seedsFor("next-window-packing", [0x9c1, 0x9c2, 0x9c3]))
    it(`seed ${String(seed)}`, async () => {
      const random = mulberry32(seed);
      for (let round = 0; round < 16; round++) {
        const large = round % 2 === 1;
        const tight = round % 4 === 2;
        const sizes = sizesOf(random, large);
        const values = generateRows(
          random,
          sizes.reduce((sum, size) => sum + size, 0),
          1,
        );
        const rows: Row[] = [];
        for (const [part, size] of sizes.entries())
          for (let k = 0; k < size; k++) {
            const row = [...(values[rows.length] ?? [])];
            // The last partition's key is NULL.
            row[P] = part === sizes.length - 1 ? null : part;
            rows.push(row);
          }
        for (let i = rows.length - 1; i > 0; i--) {
          const j = Math.floor(random() * (i + 1));
          [rows[i], rows[j]] = [rows[j] ?? [], rows[i] ?? []];
        }
        const lazy = round % 8 === 7;
        // A default that is only a column is gathered like any other value.
        const plain = lazy && round % 16 === 7;
        // Partitions past 256 rows stream in some rounds, between gathered small ones.
        const streams = large && !lazy && random() < 0.5;
        const drawn = { ...randomSpec(random), partitionBy: [P] };
        const base: WindowSpec = streams
          ? {
              ...drawn,
              functions: drawn.functions.filter((call) => streamable(drawn, call) === null),
              streamRows: 256,
            }
          : drawn;
        if (base.functions.length === 0) continue;
        const blockEvery = random() < 0.4 ? 1 + Math.floor(random() * 3) : 0;
        const sink = new CollectSink(blockEvery);
        const defaults: Array<[Value | undefined, number]> = [];
        const functions: readonly WindowFunctionSpec[] = lazy
          ? [
              ...base.functions,
              {
                fn: "lag",
                arg: Y,
                frame: null,
                type: BIG,
                // It may be volatile: evaluated once the rows before its own were delivered.
                defaultValue: (batch) => {
                  const own = rowsOf(batch)[0]?.[ID];
                  defaults.push([own, sink.rows.length]);
                  return columnOfBatch(batch, Y);
                },
                ...(plain ? { plainDefault: true as const } : {}),
              },
            ]
          : base.functions;
        const sorted = random() < 0.4;
        const spec: WindowSpec = { ...base, functions, ...(sorted ? { sortPath: "sort" } : {}) };
        const result = await runWindow(spec, rows, {
          sink,
          batchRows: 1 + Math.floor(random() * 2048),
          dictionary: random() < 0.5,
          ...(tight ? { slack: 0 } : {}),
        });
        // The oracle has no lazy default: a lag past the partition's start is the row's own value.
        const width = spec.types.length;
        const f = spec.functions.length - 1;
        if (lazy) {
          let previous: Row | undefined;
          for (const row of result.rows) {
            const first = previous === undefined || previous[P] !== row[P];
            expect(row[width + f]).toBe(first ? row[Y] : previous?.[Y]);
            previous = row;
          }
          checkWindow(
            base,
            rows,
            result.rows.map((row) => row.slice(0, width + f)),
          );
          if (!plain) {
            expect(defaults).toHaveLength(sizes.length);
            for (const [id, delivered] of defaults) expect(result.rows[delivered]?.[ID]).toBe(id);
          }
        } else checkWindow(spec, rows, result.rows);

        reach.beginHistory();
        if (sizes.every((size) => size === 1)) reach.reach("one row per partition");
        reach.reach(large ? "small and large partitions" : "small partitions only");
        reach.reach(
          result.profile.groupedRows > 0
            ? "rows from the grouped sort"
            : "rows from the sort operator",
        );
        if (tight) reach.reach("the grant at its minimum");
        if (blockEvery > 0) reach.reach("a blocked consumer");
        if (lazy) reach.reach(plain ? "a column default" : "a lazy default");
        if (result.profile.streamedPartitions > 0) reach.reach("a streamed partition");
        // A batch ramps 1 -> 4 -> 16 -> 64 -> 256 -> 1,024 -> 2,048 rows (at most 6 extra pushes),
        // then holds 2,048 rows (or fewer of wide text). A large partition goes down by itself.
        const alone = sizes.filter((size) => size > 256).length;
        if ((!lazy || plain) && !streams)
          expect(
            result.pushes,
            `${String(rows.length)} rows in ${String(sizes.length)} partitions`,
          ).toBeLessThanOrEqual(2 * Math.ceil(rows.length / 2048) + 3 * alone + 7);
      }
    }, 120_000);

  it("evaluates few partitions before a small LIMIT stops", async () => {
    for (const [partSize, limit, maxPartitions] of [
      [1, 5, 5],
      [2, 5, 3],
      [20, 5, 1],
      [200, 5, 1],
      [2, 100, 180],
    ] as const) {
      for (const sortPath of ["grouped", "sort"] as const) {
        reach.beginHistory();
        const total = 4096;
        const rows: Row[] = Array.from({ length: total }, (_, id) => [
          Math.floor(id / partSize),
          id,
          (id % 17) / 2,
          BigInt(id % 11),
          `s${String(id % 7)}`,
          1,
          id,
        ]);
        const spec: WindowSpec = {
          types: TYPES,
          partitionBy: [P],
          orderBy: [{ column: K, direction: "asc", nulls: "last", collation: null }],
          functions: [
            { fn: "sum", arg: X, frame: null, type: DBL },
            { fn: "count", arg: X, frame: null, type: BIG },
            { fn: "min", arg: Y, frame: null, type: BIG },
            { fn: "max", arg: Y, frame: null, type: BIG },
          ],
          sortPath,
        };
        const sink = new CollectSink(0);
        const stopped = () => sink.rows.length >= limit;
        const result = await runWindow(spec, rows, { sink, stopped });
        expect(sink.rows.length).toBeGreaterThanOrEqual(limit);
        expect(
          result.profile.partitions,
          `partSize=${String(partSize)} limit=${String(limit)} path=${sortPath}`,
        ).toBeLessThanOrEqual(maxPartitions);
        reach.reach("small limit stops early");
      }
    }
  });

  // The rows small partitions left gathered are the first memory a large one gets back, then its
  // own rows, then the progress loan: however little there is, it completes. Its calls have no
  // streamed form, so its per-row arrays and its exact results, an object a row, are all charged.
  for (const seed of seedsFor("next-window-packing-memory", [0x9d1, 0x9d2, 0x9d3]))
    it(`a large partition after small ones completes in a tight grant (seed ${String(seed)})`, async () => {
      const random = mulberry32(seed);
      const texts = Array.from({ length: 6 }, (_, c) => String(c).repeat(200));
      // p, order and id, offset, amount, text.
      const types = [INT, INT, INT, ANYNUM, ...texts.map(() => TEXT)];
      // `batchesOf` gives a NUMERIC without a scale one by its place in the batch; a sum has the
      // largest of its frame's, and the rows compare by coefficient.
      const scaleAt = (i: number): number => (i % 2048) % 3;
      for (let round = 0; round < 12; round++) {
        // One row each, and enough text to fill a gathered batch: up to 256 KiB for each column.
        const small = 1100 + Math.floor(random() * 300);
        // On both sides of where the arrays alone need the loan; then of at most one batch, which
        // gives the gathered rows up only when it is refused memory.
        const large =
          round < 6
            ? 13_000 + Math.floor(((round + random()) * 10_000) / 6)
            : 257 + Math.floor(random() * 1792);
        const amounts = Array.from({ length: small + large }, () =>
          BigInt(Math.floor(random() * 1e6)),
        );
        const rows = amounts.map((amount, i): Row => [
          i < small ? i : small,
          i,
          i % 3,
          amount,
          ...(i < small ? texts : texts.map(() => "z")),
        ]);
        const back = 1 + Math.floor(random() * 4);
        const spec: WindowSpec = {
          types,
          partitionBy: [0],
          orderBy: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
          functions: [
            { fn: "lag", arg: 1, amount: { column: 2 }, frame: null, type: INT },
            {
              fn: "sum",
              arg: 3,
              frame: {
                unit: "rows",
                start: { kind: "preceding", offset: back },
                end: { kind: "current-row", offset: null },
                exclude: random() < 0.5 ? "no-others" : "ties",
              },
              type: ANYNUM,
            },
          ],
        };
        expect(spec.functions.some((call) => streamable(spec, call) !== null)).toBe(true);
        const expected = amounts.map((_, i) => {
          const first = i < small ? i : small;
          const frame: number[] = [];
          for (let k = Math.max(first, i - back); k <= i; k++) frame.push(k);
          const scale = Math.max(...frame.map(scaleAt));
          const sum = frame.reduce(
            (total, k) => total + (amounts[k] ?? 0n) * 10n ** BigInt(scale - scaleAt(k)),
            0n,
          );
          return [i, i - (i % 3) >= first ? i - (i % 3) : null, String(sum)];
        });
        // From the minimum on, where the arrays or the results do not fit beside other rows.
        for (const slack of [0, Math.floor(random() * 40 * large)]) {
          const { rows: found, profile } = await runWindow(spec, rows, { slack });
          expect(
            found.map((row) => [row[1], row[types.length], String(row[types.length + 1])]),
            `${String(small)} small partitions, ${String(large)} rows, slack ${String(slack)}`,
          ).toEqual(expected);
          if (profile.loans + profile.spilledBytes === 0) continue;
          reach.beginHistory();
          reach.reach("a large partition short of memory after small ones");
        }
      }
    }, 120_000);

  // The gathered output goes first when a partition's exact results are refused: what a partition
  // can hold alone it can hold after small ones, with no loan and no spilled row. Twenty-four sums
  // make the results the largest request, so there are widths of text at which the rows and the
  // per-row arrays fit beside the gathered output and the results do not.
  it("gathered rows make room for the results of the next partition", async () => {
    const random = mulberry32(0x9e1);
    const texts = Array.from({ length: 12 }, (_, c) => String(c).repeat(200));
    const types = [INT, INT, ANYNUM, ...texts.map(() => TEXT)];
    const small = 609;
    const large = 1936;
    const amounts = Array.from({ length: small + large }, () => BigInt(Math.floor(random() * 1e6)));
    const spec: WindowSpec = {
      types,
      partitionBy: [0],
      orderBy: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      functions: [
        // Has no streamed form, so the partition cannot leave its results to a stream.
        { fn: "lag", arg: 1, amount: { column: 1 }, frame: null, type: INT },
        ...Array.from({ length: 24 }, (_, f) => ({
          fn: "sum" as const,
          arg: 2,
          frame: {
            unit: "rows" as const,
            start: { kind: "preceding" as const, offset: 1 + f },
            end: { kind: "current-row" as const, offset: null },
            exclude: "no-others" as const,
          },
          type: ANYNUM,
        })),
      ],
    };
    expect(spec.functions.some((call) => streamable(spec, call) !== null)).toBe(true);
    for (let width = 130; width <= 154; width += 4) {
      const wide = "z".repeat(width);
      const rows = amounts.map((amount, i): Row => [
        Math.min(i, small),
        i,
        amount,
        ...(i < small ? texts : texts.map(() => wide)),
      ]);
      const alone = await runWindow(spec, rows.slice(small), { slack: 0 });
      expect([alone.profile.loans, alone.profile.spilledBytes]).toEqual([0, 0]);
      const after = await runWindow(spec, rows, { slack: 0 });
      const message = `text of ${String(width)} bytes`;
      expect([after.profile.loans, after.profile.spilledBytes], message).toEqual([0, 0]);
      expect(after.rows).toHaveLength(rows.length);
      // `batchesOf` gives each amount a scale by its place in the batch, so the two runs compare
      // by the columns that do not depend on it; the sums are checked against the oracle above.
      const lagged = (found: readonly Row[]): Row[] =>
        found.map((row) => [row[1] ?? null, row[types.length] ?? null]);
      expect(lagged(after.rows.slice(small)), message).toEqual(lagged(alone.rows));
    }
  }, 60_000);
});

describe("window: exact int64, wide floats and long offsets against the oracle", () => {
  const reach = createReach(
    "next-window-exact",
    (["resident", "streamed"] as const).flatMap((path) =>
      EXACT_STATES.map((state) => `${path}: ${state}` as const),
    ),
  );
  afterAll(() => {
    reach.assertReached();
  });
  const frames: Array<Frame | null> = [
    null,
    {
      unit: "rows",
      start: { kind: "unbounded-preceding", offset: null },
      end: { kind: "current-row", offset: null },
      exclude: "no-others",
    },
    {
      unit: "rows",
      start: { kind: "preceding", offset: 3 },
      end: { kind: "current-row", offset: null },
      exclude: "no-others",
    },
    {
      unit: "rows",
      start: { kind: "current-row", offset: null },
      end: { kind: "following", offset: 2 },
      exclude: "no-others",
    },
  ];
  const DECIMAL: PhysicalType = { kind: "decimal", precision: null, scale: 0 };
  for (const seed of seedsFor("next-window-exact", [0x5e1, 0x2a7]))
    for (const streamed of [false, true])
      it(`seed ${String(seed)}${streamed ? ", streamed" : ""}`, async () => {
        const random = mulberry32(seed + (streamed ? 31 : 0));
        const path = streamed ? "streamed" : "resident";
        for (let round = 0; round < 14; round++) {
          const pick = <V>(items: readonly V[]): V =>
            items[Math.floor(random() * items.length)] as V;
          const long = round % 4 === 3;
          const range = !long && random() < 0.3;
          const direction = random() < 0.5 ? "asc" : "desc";
          const nulls = random() < 0.5 ? "first" : "last";
          const orderBy: SortColumn[] = range
            ? [{ column: Y, direction, nulls, collation: null }]
            : long
              ? [{ column: ID, direction: "asc", nulls: "last", collation: null }]
              : pick([
                  [
                    { column: Y, direction, nulls, collation: null },
                    { column: ID, direction: "asc", nulls: "last", collation: null },
                  ],
                  [
                    { column: K, direction, nulls, collation: null },
                    { column: ID, direction: "asc", nulls: "last", collation: null },
                  ],
                ] as SortColumn[][]);
          let functions: WindowFunctionSpec[];
          if (long) {
            // Offsets past the 4,096-row head cache, either sign, both functions.
            functions = Array.from({ length: 2 }, (): WindowFunctionSpec => ({
              fn: pick(["lag", "lead"]),
              arg: pick([Y, ID]),
              amount: pick([-5000, -4500, 4500, 5000, -1, 1]),
              frame: null,
              type: BIG,
            }));
            functions = functions.map((call) => ({ ...call, type: call.arg === Y ? BIG : INT }));
          } else if (range) {
            const frame: Frame = {
              unit: "range",
              start: pick([
                { kind: "preceding", offset: pick([0, 1, 3]) },
                { kind: "unbounded-preceding", offset: null },
              ] as FrameBound[]),
              end: pick([
                { kind: "following", offset: pick([0, 2]) },
                { kind: "current-row", offset: null },
              ] as FrameBound[]),
              exclude: "no-others",
            };
            functions = [
              { fn: "count_star", arg: null, frame, type: BIG },
              { fn: pick(["min", "max"]), arg: Y, frame, type: BIG },
              { fn: "sum", arg: Y, frame, type: DECIMAL },
            ];
          } else {
            const frame = pick(frames);
            functions = [
              { fn: "count", arg: X, frame, type: BIG },
              { fn: "sum", arg: X, frame, type: DBL },
              { fn: pick(["min", "max"]), arg: Y, frame, type: BIG },
              { fn: pick(["count", "sum", "avg"]), arg: Y, frame, type: BIG },
            ].map((call) =>
              call.fn === "sum" && call.arg === Y
                ? { ...call, type: DECIMAL }
                : call.fn === "avg"
                  ? { ...call, type: ANYNUM }
                  : call,
            );
          }
          const base: WindowSpec = {
            types: TYPES,
            partitionBy: long ? pick([[], [P]]) : random() < 0.5 ? [P] : [Y],
            orderBy,
            functions,
          };
          const spec: WindowSpec = streamed
            ? {
                ...base,
                partitionBy: long ? base.partitionBy : [P],
                functions: functions.filter((call) => streamable(base, call) === null),
                streamRows: 64,
              }
            : base;
          if (spec.functions.length === 0) continue;
          const n = long ? 9500 + Math.floor(random() * 1500) : 200 + Math.floor(random() * 1800);
          const rows = wideRows(random, n, long ? 2 : 1 + Math.floor(random() * 6));
          const result = await runWindow(spec, rows, {
            int64: "int64",
            batchRows: 1 + Math.floor(random() * 2048),
            blockEvery: random() < 0.3 ? 2 : 0,
          });
          checkWindow(spec, rows, result.rows);
          // Reach: what this history exercised.
          reach.beginHistory();
          const wideY = rows.some((row) => {
            const y = row[Y];
            return typeof y === "bigint" && (y > TWO53 - 1n || y < 1n - TWO53);
          });
          const uses = (fn: string, arg: number) =>
            spec.functions.some((call) => call.fn === fn && call.arg === arg);
          const usesY =
            spec.functions.some((call) => call.arg === Y) ||
            spec.orderBy.some((key) => key.column === Y);
          if (wideY && usesY) reach.reach(`${path}: int64 past 2^53 as BigInt64Array`);
          if (wideY && (uses("min", Y) || uses("max", Y)))
            reach.reach(`${path}: MIN/MAX over int64 past 2^53`);
          if (wideY && range && spec.functions.some((call) => call.frame?.unit === "range"))
            reach.reach(`${path}: RANGE offsets over int64 keys past 2^53`);
          const wideX = rows.some((row) => Math.abs(Number(row[X] ?? 0)) >= 1e16);
          if (wideX && uses("count", X)) reach.reach(`${path}: COUNT over floats crossing 2^53`);
          if (wideX && uses("sum", X)) reach.reach(`${path}: SUM over floats crossing 2^53`);
          const sizes = new Map<string, number>();
          for (const row of rows) {
            const key = spec.partitionBy.length > 0 ? String(row[P]) : "";
            sizes.set(key, (sizes.get(key) ?? 0) + 1);
          }
          const largest = Math.max(...sizes.values());
          for (const call of spec.functions) {
            if (call.fn !== "lag" && call.fn !== "lead") continue;
            const k = typeof call.amount === "number" ? call.amount : 1;
            const back = call.fn === "lag" ? k > 0 : k < 0;
            if (Math.abs(k) > 4096 && largest > 4096 + Math.abs(k))
              reach.reach(
                `${path}: lag/lead looking ${back ? "back" : "ahead"} past the 4,096-row head`,
              );
          }
          if (
            wideY &&
            result.profile.groupedRows > 0 &&
            spec.orderBy.some((key) => key.column === Y)
          )
            reach.reach(`${path}: grouped sort over int64 keys past 2^53`);
        }
      }, 600_000);
});

describe("window: growth charges the overlap (governor rule 4)", () => {
  // A growing array is charged in full while the old one is still live, then the old charge is
  // freed: the charge calls must include each new size whole (not its difference).
  async function allocations(
    spec: WindowSpec,
    rows: readonly Row[],
    check = true,
  ): Promise<number[]> {
    const sizes: number[] = [];
    const result = await runWindow(spec, rows, { allocations: sizes });
    if (check) checkWindow(spec, rows, result.rows);
    else expect(result.rows.length).toBe(rows.length);
    return sizes;
  }
  it("an abandoned allocation observer cannot capture or retire a later history", async () => {
    const governor = new Governor(8 << 20);
    const first = await governor.admit({ label: "old", minimumBytes: 1024, spillable: true });
    const second = await governor.admit({ label: "next", minimumBytes: 1024, spillable: true });
    const a: number[] = [],
      b: number[] = [];
    const old = observeGrant(first, a),
      next = observeGrant(second, b);
    try {
      expect(old.allocate(17)).toBe(true);
      expect(next.allocate(23)).toBe(true);
      // The abandoned observer is still alive after the later history starts.
      expect(old.allocate(19)).toBe(true);
      expect(a).toEqual([17, 19]);
      expect(b).toEqual([23]);
      old.close();
      expect(next.allocate(29)).toBe(true);
      expect(b).toEqual([23, 29]);
    } finally {
      first.close();
      second.close();
    }
    expect(governor.usedBytes).toBe(0);
  });

  const sum = (offset: number): WindowFunctionSpec => ({
    fn: "sum",
    arg: X,
    frame: {
      unit: "rows",
      start: { kind: "preceding", offset },
      end: { kind: "current-row", offset: null },
      exclude: "no-others",
    },
    type: DBL,
  });

  for (const { rows: count, state } of WINDOW_RING_GROWTH_CASES)
    it(`a streamed partition's ring (${String(count)} rows)`, async () => {
      // Keep the original seed, 30k-row history and 20k lookback. A singleton frame still
      // retains the ring's rows but avoids re-adding 20,001 floats per output under V8 coverage.
      const rows = generateRows(mulberry32(0x77), count, 1).map((row): Row => [0, ...row.slice(1)]);
      const reach = createReach(`ring ${String(count)}`, [state]);
      reach.beginHistory();
      const call = sum(20_000);
      const spec: WindowSpec = {
        types: TYPES,
        partitionBy: [P],
        orderBy: [{ column: ID, direction: "asc", nulls: "last", collation: null }],
        functions: [
          {
            ...call,
            frame: {
              unit: "rows",
              start: { kind: "preceding", offset: 20_000 },
              exclude: "no-others",
              end: { kind: "preceding", offset: 20_000 },
            },
          },
        ],
        streamRows: 64,
      };
      const perRow = Float64Array.BYTES_PER_ELEMENT + 9 + 1 * (8 + 1 + 8 + 8 + 8);
      const sizes = await allocations(spec, rows);
      expect(sizes).toContain(16_384 * perRow);
      if (count > 16_384) expect(sizes).toContain(32_768 * perRow);
      else expect(sizes).not.toContain(32_768 * perRow);
      reach.reach(state);
      reach.assertReached();
    }, 120_000);

  it("a resident partition's scratch", async () => {
    // Partitions of 3,000 then 10,000 rows: the scratch grows from 3,000 to 10,000 rows.
    const rows = [
      ...Array.from({ length: 3000 }, (_, i): Row => [0, i, i / 8, BigInt(i), null, 1, i]),
      ...Array.from({ length: 10_000 }, (_, i): Row => [1, i, i / 8, BigInt(i), null, 1, 3000 + i]),
    ];
    const spec: WindowSpec = {
      types: TYPES,
      partitionBy: [P],
      orderBy: [{ column: ID, direction: "asc", nulls: "last", collation: null }],
      functions: [sum(3)],
    };
    // Scratch.bytes(capacity, functions 1, arguments 1).
    const scratch = (capacity: number) => capacity * (20 + 8 + 23 + 9 + 12) + 12;
    const sizes = await allocations(spec, rows);
    expect(sizes).toContain(scratch(3000));
    expect(sizes).toContain(scratch(10_000));
  }, 120_000);

  it("drops resident peer buffers before spilling after a numeric result charge refusal", async () => {
    const governor = new Governor(64 << 20);
    const grant = await governor.admit({
      label: "resident numeric fallback",
      minimumBytes: windowMinimumBytes([INT, ANYNUM]),
      spillable: true,
    });
    const buffers: ArrayBufferLike[] = [];
    // eslint-disable-next-line @typescript-eslint/unbound-method -- The wrapper invokes release with its original receiver.
    const release = WindowOwner.prototype.release;
    WindowOwner.prototype.release = function (this: WindowOwner<object | bigint>) {
      const payload = this.value;
      if (payload !== null && typeof payload !== "bigint" && "peers" in payload) {
        const { peers } = payload as { peers: Peers };
        const { start, end, group, groupStart, groupEnd } = peers;
        for (const column of [start, end, group, groupStart, groupEnd]) buffers.push(column.buffer);
      }
      release.call(this);
    };
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its own receiver.
    const allocate = KeptCharge.prototype.allocate;
    let refused = false;
    const allocation = vi.spyOn(KeptCharge.prototype, "allocate").mockImplementation(function (
      this: KeptCharge,
      bytes,
    ) {
      if (this.grant.label === grant.label && !refused && bytes === 64 + bigintBytes(7n)) {
        refused = true;
        return false;
      }
      return allocate.call(this, bytes);
    });
    let retained: number | undefined;
    const spill = new MemorySpillService();
    const create = spill.create.bind(spill);
    const file = vi.spyOn(spill, "create").mockImplementation((queryId) => {
      if (refused && retained === undefined) {
        expect(buffers).toHaveLength(5);
        retained = buffers.reduce((bytes, buffer) => bytes + buffer.byteLength, 0);
      }
      return create(queryId);
    });
    try {
      const sink = new CollectSink();
      const spec: WindowSpec = {
        types: [INT, ANYNUM],
        partitionBy: [],
        orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
        functions: [{ fn: "sum", arg: 1, frame: null, type: ANYNUM }],
      };
      const window = new WindowOperator(spec, { grant, spill, queryId: 1 }, sink);
      await drive(
        new ArraySource(
          batchesOf(spec.types, [
            [0, 7n],
            [1, 3n],
          ]),
        ),
        window,
      );
      await window.closed;
      expect(refused).toBe(true);
      expect(window.profile.streamedPartitions).toBe(1);
      expect(window.profile.rowsOut).toBe(2);
      expect(retained).toBe(0);
    } finally {
      file.mockRestore();
      allocation.mockRestore();
      WindowOwner.prototype.release = release;
    }
  });
});

describe("window: wide NUMERIC results end with their borrow", () => {
  /** Rows (i, value) with plain-array coefficients, past what `batchesOf` encodes. */
  const wideBatch = (first: number, values: readonly bigint[]): Batch => ({
    length: values.length,
    selection: null,
    columns: [
      vectorOf(
        INT,
        values.map((_, i) => first + i),
      ),
      {
        form: "flat",
        type: ANYNUM,
        length: values.length,
        validity: null,
        data: {
          layout: "decimal",
          scale: 0,
          scales: null,
          specials: null,
          coefficients: { repr: "wide", values: values.slice() },
        },
      },
    ],
  });
  // 128 values of 10^37 sum past int128, so the running SUM emits wide bigint coefficients. A
  // downstream operator that keeps the vector must not keep them past the window's close.
  for (const streamed of [false, true])
    it(`${streamed ? "streamed" : "resident"} output`, async () => {
      const governor = new Governor(64 << 20);
      const spec: WindowSpec = {
        types: [INT, ANYNUM],
        partitionBy: [],
        orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
        functions: [{ fn: "sum", arg: 1, frame: null, type: ANYNUM }],
        ...(streamed ? { streamRows: 1 } : {}),
      };
      const grant = await governor.admit({
        label: "wide numeric output",
        minimumBytes: windowMinimumBytes(spec.types),
        spillable: true,
      });
      const kept: bigint[][] = [];
      const sink: Operator = {
        push: (batch) => {
          const result = batch.columns.at(-1);
          if (
            result?.form === "flat" &&
            result.data.layout === "decimal" &&
            result.data.coefficients.repr === "wide"
          )
            kept.push(result.data.coefficients.values);
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };
      const window = new WindowOperator(
        spec,
        { grant, spill: new MemorySpillService(), queryId: 1 },
        sink,
      );
      const rows = Array.from({ length: 128 }, (_, i) => [i, 10n ** 37n]);
      await drive(new ArraySource(batchesOf(spec.types, rows)), window);
      await window.closed;
      expect(window.profile.streamedPartitions > 0).toBe(streamed);
      expect(kept.length, "wide coefficients were emitted").toBeGreaterThan(0);
      expect(kept.map((values) => values.length)).toEqual(kept.map(() => 0));
      expect(governor.usedBytes).toBe(0);
    });

  // failed: a resident partition whose downstream fails after taking its first batch.
  for (const route of ["resident", "spilled", "streamed", "failed"] as const)
    it(`${route} input rows`, async () => {
      const spilled = route === "spilled";
      // The partition's input rows reach the sink as the held store's own chunks and, once
      // spilled (the held store refuses one append), as decoded spill pages. Their 10^40
      // coefficients, and first_value's gathered copies, are plain arrays.
      const governor = new Governor(64 << 20);
      const spec: WindowSpec = {
        types: [INT, ANYNUM],
        partitionBy: [],
        orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
        functions: [
          { fn: "sum", arg: 1, frame: null, type: ANYNUM },
          { fn: "first_value", arg: 1, frame: null, type: ANYNUM },
          // A lazy default sends the last row from a segment copy (not streamable).
          ...(route === "streamed"
            ? []
            : [
                {
                  fn: "lead" as const,
                  arg: 1,
                  amount: 1,
                  frame: null,
                  type: ANYNUM,
                  defaultValue: (batch: Batch) => {
                    const value = batch.columns[1];
                    if (value === undefined) throw new RangeError("No default column");
                    return value;
                  },
                },
              ]),
        ],
        sortPath: "sort",
        ...(route === "streamed" ? { streamRows: 1 } : {}),
      };
      const grant = await governor.admit({
        label: "wide numeric input",
        minimumBytes: windowMinimumBytes(spec.types, spec.functions.length),
        spillable: true,
      });
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Forward the receiver.
      const append = ColumnStore.prototype.append;
      let refused = !spilled;
      const appending = vi.spyOn(ColumnStore.prototype, "append").mockImplementation(function (
        this: ColumnStore,
        ...args
      ) {
        if (!refused && this.types.length === 2 && this.rows >= 2048) {
          refused = true;
          return 0;
        }
        return append.apply(this, args);
      });
      const kept: Array<{ column: number; values: bigint[] }> = [];
      const sink: Operator = {
        push: (batch) => {
          batch.columns.forEach((vector, column) => {
            if (
              vector.form === "flat" &&
              vector.data.layout === "decimal" &&
              vector.data.coefficients.repr === "wide"
            )
              kept.push({ column, values: vector.data.coefficients.values });
          });
          return route === "failed" ? "blocked" : "ready";
        },
        ready: () =>
          route === "failed" ? Promise.reject(new Error("downstream failed")) : Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };
      const window = new WindowOperator(
        spec,
        { grant, spill: new MemorySpillService(), queryId: 1 },
        sink,
      );
      try {
        const batches = [0, 2048].map((first) =>
          wideBatch(first, Array<bigint>(first === 0 ? 2048 : 100).fill(10n ** 40n)),
        );
        const driving = drive(new ArraySource(batches), window);
        if (route === "failed") await expect(driving).rejects.toThrow("downstream failed");
        else await driving;
        await window.closed.catch(() => undefined);
      } finally {
        appending.mockRestore();
      }
      expect(window.profile.spilledPartitions).toBe(
        route === "spilled" || route === "streamed" ? 1 : 0,
      );
      expect(window.profile.streamedPartitions).toBe(route === "streamed" ? 1 : 0);
      for (const column of route === "spilled" || route === "resident" ? [1, 2, 3, 4] : [1, 2, 3])
        expect(
          kept.some((entry) => entry.column === column),
          `column ${String(column)} lent wide coefficients`,
        ).toBe(true);
      expect(
        kept.filter((entry) => entry.values.length > 0).map((entry) => entry.column),
        "columns whose coefficients outlive the close",
      ).toEqual([]);
      expect(governor.usedBytes).toBe(0);
    });

  it("an overflowing streamed SUM sends whole columns", async () => {
    // streamRows 1: the second row's SUM overflows NUMERIC after first_value gathered it. The
    // batch sent before the error must cut every column to its rows.
    const governor = new Governor(64 << 20);
    const spec: WindowSpec = {
      types: [INT, ANYNUM],
      partitionBy: [],
      orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
      functions: [
        { fn: "first_value", arg: 0, frame: null, type: INT },
        { fn: "sum", arg: 1, frame: null, type: ANYNUM },
      ],
      streamRows: 1,
    };
    const grant = await governor.admit({
      label: "numeric overflow",
      minimumBytes: windowMinimumBytes(spec.types, spec.functions.length),
      spillable: true,
    });
    const lengths: number[][] = [];
    const sink: Operator = {
      push: (batch) => {
        lengths.push([batch.length, ...batch.columns.map((column) => column.length)]);
        return "ready";
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const window = new WindowOperator(
      spec,
      { grant, spill: new MemorySpillService(), queryId: 1 },
      sink,
    );
    const huge = 9n * 10n ** 131071n;
    await expect(drive(new ArraySource([wideBatch(0, [huge, huge])]), window)).rejects.toThrow(
      /overflows numeric/u,
    );
    await window.closed;
    expect(window.profile.streamedPartitions).toBe(1);
    expect(lengths).toEqual([[1, 1, 1, 1, 1]]);
    expect(governor.usedBytes).toBe(0);
  });
});

describe("window: streamed partitions against the oracle", () => {
  // `streamRows` 64: nearly every partition streams (window-stream.ts), through its frames.
  for (const seed of SEEDS)
    it(`seed ${String(seed)}, streamed`, async () => {
      const random = mulberry32(seed + 202);
      let streamed = 0;
      for (let round = 0; round < 24; round++) {
        const base = randomSpec(random);
        const functions = base.functions.filter((call) => streamable(base, call) === null);
        if (functions.length === 0) continue;
        const spec: WindowSpec = { ...base, functions, streamRows: 64 };
        const parts = random() < 0.3 ? 1 : 1 + Math.floor(random() * 8);
        const rows = generateRows(random, 1 + Math.floor(random() * 3000), parts);
        if (process.env.WINDOW_DEBUG === "1")
          process.stderr.write(
            `STREAM ROUND ${String(round)} rows ${String(rows.length)} ${JSON.stringify(spec.functions.map((f) => [f.fn, f.arg, f.amount, f.frame]))} part ${JSON.stringify(spec.partitionBy)} order ${JSON.stringify(spec.orderBy)}\n`,
          );
        const result = await runWindow(spec, rows, {
          blockEvery: random() < 0.3 ? 2 : 0,
          batchRows: 1 + Math.floor(random() * 2048),
        });
        checkWindow(spec, rows, result.rows);
        streamed += result.profile.streamedPartitions;
      }
      expect(streamed).toBeGreaterThan(0);
    }, 120_000);
});

describe("window: errors with PostgreSQL's SQLSTATE", () => {
  const rows = generateRows(mulberry32(5), 50, 3);
  const cases: Array<[string, WindowFunctionSpec, string]> = [
    [
      "a negative frame offset",
      {
        fn: "sum",
        arg: X,
        frame: {
          unit: "rows",
          start: { kind: "preceding", offset: -1 },
          end: { kind: "current-row", offset: null },
          exclude: "no-others",
        },
        type: DBL,
      },
      "22013",
    ],
    [
      "a NULL frame offset",
      {
        fn: "sum",
        arg: X,
        frame: {
          unit: "rows",
          start: { kind: "preceding", offset: null },
          end: { kind: "current-row", offset: null },
          exclude: "no-others",
        },
        type: DBL,
      },
      "22004",
    ],
    ["ntile(0)", { fn: "ntile", arg: null, amount: 0, frame: null, type: INT }, "22014"],
    ["nth_value(t, 0)", { fn: "nth_value", arg: T, amount: 0, frame: null, type: TEXT }, "22016"],
  ];
  for (const [name, call, code] of cases)
    it(`${name}: ${code}`, async () => {
      const spec: WindowSpec = {
        types: TYPES,
        partitionBy: [P],
        orderBy: [{ column: K, direction: "asc", nulls: "last", collation: null }],
        functions: [call],
      };
      await expect(runWindow(spec, rows)).rejects.toMatchObject({ code });
    });
});

describe("window: slices and the abort signal", () => {
  const spec = (streamRows?: number): WindowSpec => ({
    types: TYPES,
    partitionBy: [P],
    orderBy: [
      { column: K, direction: "asc", nulls: "last", collation: null },
      { column: ID, direction: "asc", nulls: "last", collation: null },
    ],
    functions: [
      { fn: "row_number", arg: null, frame: null, type: BIG },
      {
        fn: "sum",
        arg: X,
        frame: {
          unit: "rows",
          start: { kind: "preceding", offset: 9 },
          end: { kind: "current-row", offset: null },
          exclude: "no-others",
        },
        type: DBL,
      },
      { fn: "lag", arg: T, frame: null, type: TEXT },
    ],
    ...(streamRows === undefined ? {} : { streamRows }),
  });
  it("rejects a resident threshold beyond the row cap", () => {
    expect(() => validateWindowSpec(spec(STREAM_ROWS))).not.toThrow();
    for (const threshold of [STREAM_ROWS + 1, Number.NaN])
      expect(() => validateWindowSpec(spec(threshold))).toThrow(/Window streamRows/u);
  });

  async function operator(s: WindowSpec, sink: Operator, signal?: AbortSignal) {
    const minimum = windowMinimumBytes(s.types, s.functions.length);
    const governor = new Governor(512 << 20);
    const spill = new MemorySpillService();
    const grant = await governor.admit({ label: "window", minimumBytes: minimum, spillable: true });
    const op = new WindowOperator(
      s,
      { grant, spill, queryId: 8, ...(signal ? { signal } : {}) },
      sink,
    );
    return { op, grant, governor, spill };
  }
  async function pushAll(op: Operator, rows: readonly Row[]) {
    for (const batch of batchesOf(TYPES, rows)) if (op.push(batch) === "blocked") await op.ready();
  }
  for (const path of ["grouped", "sort"] as const)
    for (const streamed of [false, true])
      it(`a zero-delay timer runs before finish completes (${streamed ? "streamed" : "resident"}, ${path})`, async () => {
        const sink = new CollectSink();
        const { op } = await operator(
          { ...spec(streamed ? 1024 : undefined), sortPath: path },
          sink,
        );
        await pushAll(op, generateRows(mulberry32(3), 150_000, 3));
        let serviced = false;
        const timer = setTimeout(() => {
          serviced = true;
        }, 0);
        await op.finish();
        clearTimeout(timer);
        expect(serviced).toBe(true);
        expect(sink.rows).toHaveLength(150_000);
        expect(op.profile.streamedPartitions > 0).toBe(streamed);
        expect(op.profile.groupedRows).toBe(path === "grouped" ? 150_000 : 0);
      }, 120_000);

  for (const path of ["grouped", "sort"] as const)
    it(`a zero-delay timer runs before finish completes, downstream blocked with a resolved ready (${path})`, async () => {
      const sink = new ResolvedBlockSink();
      const { op } = await operator({ ...spec(), sortPath: path }, sink);
      await pushAll(op, generateRows(mulberry32(7), 150_000, 3));
      let serviced = false;
      const timer = setTimeout(() => {
        serviced = true;
      }, 0);
      await op.finish();
      clearTimeout(timer);
      expect(serviced).toBe(true);
      expect(sink.rows).toBe(150_000);
    }, 120_000);

  for (const path of ["grouped", "sort"] as const)
    it(`an abort before finish rejects and releases everything (${path})`, async () => {
      const controller = new AbortController();
      const sink = new CollectSink();
      const { op, governor, spill } = await operator(
        { ...spec(), sortPath: path },
        sink,
        controller.signal,
      );
      await pushAll(op, generateRows(mulberry32(4), 5000, 3));
      controller.abort(new Error("cancel requested"));
      await expect(Promise.resolve().then(() => op.finish())).rejects.toThrow("cancel requested");
      expect(sink.rows).toHaveLength(0);
      await op.closed;
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    });

  it("an abort while the grouped sort runs rejects and releases everything", async () => {
    const controller = new AbortController();
    const sink = new CollectSink();
    const { op, governor, spill } = await operator(spec(), sink, controller.signal);
    await pushAll(op, generateRows(mulberry32(6), 200_000, 3));
    setTimeout(() => {
      controller.abort(new Error("cancelled mid-sort"));
    }, 0);
    await expect(Promise.resolve().then(() => op.finish())).rejects.toThrow("cancelled mid-sort");
    await op.closed;
    expect(sink.rows.length).toBeLessThan(200_000);
    expect(governor.usedBytes).toBe(0);
    expect(spill.bytesInUse).toBe(0);
  }, 60_000);

  it("emission checks the signal after downstream backpressure", async () => {
    const controller = new AbortController();
    let pushes = 0;
    const sink: Operator = {
      push: () => {
        pushes++;
        controller.abort(new Error("cancelled while blocked"));
        return "blocked";
      },
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const { op, governor } = await operator(spec(), sink, controller.signal);
    await pushAll(op, generateRows(mulberry32(5), 6000, 1));
    await expect(Promise.resolve().then(() => op.finish())).rejects.toThrow(
      "cancelled while blocked",
    );
    expect(pushes).toBe(1);
    await op.closed;
    expect(governor.usedBytes).toBe(0);
  });

  it.each(
    (["resident output", "streamed output", "spill read"] as const).flatMap((mode) =>
      seedsFor("next-window-decimal-sql", [0xb7d0, 0xb7d1]).flatMap((seed) =>
        [false, true].map((checkpointable) => [mode, seed, checkpointable] as const),
      ),
    ),
  )(
    "abort waits for the borrower (%s, seed %i, checkpointable %s)",
    async (mode, seed, checkpointable) => {
      let entered!: () => void;
      let release!: () => void;
      const borrowed = new Promise<void>((resolve) => {
        entered = resolve;
      });
      const ready = new Promise<void>((resolve) => {
        release = resolve;
      });
      const streamed = mode !== "resident output";
      const reading = mode === "spill read";
      let pushes = 0;
      const buffers: ArrayBufferLike[] = [];
      const sink: Operator = {
        push: (batch) => {
          pushes++;
          const result = batch.columns.at(-1);
          if (
            result?.form === "flat" &&
            result.data.layout === "decimal" &&
            result.data.coefficients.repr === "safe" &&
            result.validity !== null &&
            result.data.scales !== null &&
            result.data.specials !== null
          )
            buffers.push(
              result.validity.buffer,
              result.data.scales.buffer,
              result.data.specials.buffer,
              result.data.coefficients.values.buffer,
            );
          entered();
          return "blocked";
        },
        ready: () => ready,
        finish: () => undefined,
        abort: () => undefined,
      };
      const base = spec(streamed ? 1 : undefined);
      const borrowedSpec: WindowSpec = reading
        ? base
        : {
            ...base,
            types: [...base.types, ANYNUM],
            functions: [
              ...base.functions,
              { fn: "sum", arg: base.types.length, frame: null, type: ANYNUM },
            ],
          };
      const { op, grant, governor, spill } = await operator(
        { ...borrowedSpec, sortPath: "grouped", checkpointable },
        sink,
      );
      if (reading) {
        const create = spill.create.bind(spill);
        spill.create = async (id) => {
          const file = await create(id);
          const read = file.read.bind(file);
          file.read = async (ref) => {
            entered();
            await ready;
            return read(ref);
          };
          return file;
        };
      }
      const rows = generateRows(mulberry32(seed), 6000, 1);
      for (const batch of batchesOf(
        borrowedSpec.types,
        reading ? rows : rows.map((row) => [...row, 37]),
      ))
        if (op.push(batch) === "blocked") await op.ready();
      // Observe the actual flag allocation from the grouped sort's owner, not a copy.
      let flags: ArrayBufferLike | undefined;
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Forward the receiver.
      const sort = GroupedRows.prototype.sortJob;
      const sorted = vi.spyOn(GroupedRows.prototype, "sortJob").mockImplementation(function* (
        this: GroupedRows,
        slice,
      ) {
        const order = yield* sort.call(this, slice);
        flags = order?.breaks.buffer;
        return order;
      });
      const finishing = Promise.resolve().then(() => op.finish());
      void finishing.catch(() => undefined);
      const reason = new Error("cancel while borrowed");
      try {
        await Promise.race([borrowed, finishing]);
        expect(pushes).toBe(reading ? 0 : 1);
        expect(op.profile.streamedPartitions > 0).toBe(streamed);
        const allocated = grant.allocated;
        expect(allocated).toBeGreaterThan(0);
        expect(flags?.byteLength).toBe(rows.length);
        expect(buffers).toHaveLength(reading ? 0 : 4);
        const byteLengths = buffers.map((buffer) => buffer.byteLength);
        for (const bytes of byteLengths) expect(bytes).toBeGreaterThan(0);
        expect(allocated).toBeGreaterThanOrEqual(byteLengths.reduce((a, b) => a + b, 0));
        op.abort(reason);
        const closed = op.closed;
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(flags?.byteLength, "grouped flags stay live until the group job settles").toBe(
          rows.length,
        );
        expect(grant.allocated, "borrowed bytes stay charged").toBe(allocated);
        expect(buffers.map((buffer) => buffer.byteLength)).toEqual(byteLengths);
        release();
        await expect(finishing).rejects.toBe(reason);
        await closed;
        expect(flags?.byteLength).toBe(0);
        expect(buffers.every((buffer) => buffer.byteLength === 0)).toBe(true);
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      } finally {
        release();
        await finishing.catch(() => undefined);
        sorted.mockRestore();
      }
      expect(pushes).toBe(reading ? 0 : 1);
    },
  );

  // No abort or error path may refund or detach a buffer that the grouped fallback, the sort or the
  // grouped job still uses.
  it.each(
    // A checkpointable fallback needs room for its ordinal sort, which this grant gave away.
    [
      ["finish", false],
      ["push", false],
      ["direct", false],
      ["direct", true],
    ] as const,
  )(
    "an abort from inside a spill keeps the grant open until it settles (%s, checkpointable %s)",
    async (route, checkpointable) => {
      // A full grant that cannot grow refuses the grouped sort's arrays (finish, push) or makes
      // the sort spill a pushed batch (direct); the first spill file creation aborts the window
      // and is held open.
      const types = [INT, ANYNUM];
      const governor = new Governor(64 << 20);
      const grant = await governor.admit({
        label: "window",
        minimumBytes: (checkpointable ? windowRetainingMinimumBytes : windowMinimumBytes)(types),
        spillable: false,
      });
      const spill = new MemorySpillService();
      const op = new WindowOperator(
        {
          types,
          partitionBy: [],
          orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
          functions: [{ fn: "sum", arg: 1, frame: null, type: ANYNUM }],
          checkpointable,
          ...(route === "direct" ? { sortPath: "sort" as const } : {}),
        },
        { grant, spill, queryId: 1 },
        new CollectSink(),
      );
      const [batch] = batchesOf(
        types,
        Array.from({ length: 2048 }, (_, i): Row => [i, BigInt(i)]),
      );
      if (batch === undefined) throw new RangeError("No batch");
      if (route !== "direct") expect(op.push(batch)).toBe("ready");
      grant.release(grant.held - grant.allocated);
      let release!: () => void;
      const blocked = new Promise<void>((resolve) => {
        release = resolve;
      });
      let enter!: () => void;
      const entered = new Promise<void>((resolve) => {
        enter = resolve;
      });
      const create = spill.create.bind(spill);
      const reason = new Error("cancelled in spill create");
      spill.create = async (...args) => {
        op.abort(reason);
        enter();
        await blocked;
        return create(...args);
      };
      const work = Promise.resolve().then(async () => {
        if (route === "finish") return op.finish();
        for (let i = 0; i < 64; i++) if (op.push(batch) === "blocked") return op.ready();
      });
      try {
        await Promise.race([
          entered,
          work.then(() => {
            throw new Error("the fallback never spilled");
          }),
        ]);
        expect(governor.isOpen(grant), "the grant stays open while the fallback runs").toBe(true);
      } finally {
        release();
        await work.catch(() => undefined);
        await op.closed.catch(() => undefined);
      }
      expect(governor.isOpen(grant)).toBe(false);
      expect(governor.usedBytes).toBe(0);
    },
  );
  it.each(
    (["finish", "push"] as const).flatMap((route) =>
      [false, true].flatMap((checkpointable) =>
        (["after", "inside"] as const).map((when) => [route, checkpointable, when] as const),
      ),
    ),
  )(
    "abort during the grouped fallback frees nothing still in use (%s, checkpointable %s, abort %s the sort push)",
    async (route, checkpointable, when) => {
      const events: string[] = [];
      let release!: () => void;
      const ready = new Promise<void>((resolve) => {
        release = resolve;
      });
      let entered!: () => void;
      const pushed = new Promise<void>((resolve) => {
        entered = resolve;
      });
      let onSortPush: () => void = () => undefined;
      let releases = 0;
      let batches = 0;
      let ordinals: ArrayBufferLike | undefined;
      const push = vi.spyOn(SortOperator.prototype, "push").mockImplementationOnce((batch) => {
        const last = batch.columns.at(-1);
        if (checkpointable && last?.form === "flat" && last.data.layout === "int64")
          ordinals = last.data.values.values.buffer;
        onSortPush();
        entered();
        return "blocked";
      });
      const sortReady = vi
        .spyOn(SortOperator.prototype, "ready")
        .mockImplementationOnce(() => ready);
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Forward the receiver.
      const close = GroupedRows.prototype.close;
      const closing = vi.spyOn(GroupedRows.prototype, "close").mockImplementation(function (
        this: GroupedRows,
      ) {
        events.push("grouped closed");
        close.call(this);
      });
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Forward the receiver.
      const add = GroupedRows.prototype.add;
      let adds = 0;
      const adding = vi.spyOn(GroupedRows.prototype, "add").mockImplementation(function (
        this: GroupedRows,
        batch,
      ) {
        return route === "push" && ++adds === 3 ? false : add.call(this, batch);
      });
      const sorting = vi
        .spyOn(GroupedRows.prototype, "sortJob")
        // eslint-disable-next-line require-yield -- The refused sort yields nothing.
        .mockImplementation(function* () {
          return null;
        });
      const { op, grant, governor } = await operator(
        { ...spec(), sortPath: "grouped", checkpointable },
        new CollectSink(),
      );
      const closeGrant = grant.close.bind(grant);
      vi.spyOn(grant, "close").mockImplementation(() => {
        events.push(
          `grant closed${ordinals === undefined ? "" : ` ${String(ordinals.byteLength)}`}`,
        );
        closeGrant();
      });
      const reason = new Error("cancel during fallback");
      if (when === "inside") onSortPush = () => op.abort(reason);
      let finishing: Promise<void> = Promise.resolve();
      try {
        for (const batch of batchesOf(TYPES, generateRows(mulberry32(11), 6000, 3)))
          if (
            op.push(batch, ++batches === 3 ? { release: () => releases++ } : undefined) ===
            "blocked"
          ) {
            if (route === "push") {
              finishing = op.ready();
              break;
            }
            await op.ready();
          }
        if (route === "finish") finishing = Promise.resolve().then(() => op.finish());
        void finishing.catch(() => undefined);
        await pushed;
        if (when === "after") op.abort(reason);
        const closed = op.closed;
        void closed.catch(() => undefined);
        for (let i = 0; i < 3; i++) await new Promise<void>((resolve) => setImmediate(resolve));
        expect(events, "nothing is freed while the fallback's push is pending").toEqual([]);
        if (checkpointable) expect(ordinals?.byteLength).toBe(8 * 2048);
        release();
        await finishing.catch(() => undefined);
        await closed.catch(() => undefined);
        expect(events[0], "the fallback's rows close before the grant").toBe("grouped closed");
        expect(events.at(-1)).toBe(checkpointable ? "grant closed 0" : "grant closed");
        // The batch whose refusal started the fallback never reached the sort.
        if (route === "push") expect(releases, "the refused batch's credit returns once").toBe(1);
        expect(governor.usedBytes).toBe(0);
      } finally {
        // A failed case must not leave its fallback running into the next one.
        release();
        await finishing.catch(() => undefined);
        await op.closed.catch(() => undefined);
        push.mockRestore();
        sortReady.mockRestore();
        closing.mockRestore();
        adding.mockRestore();
        sorting.mockRestore();
      }
    },
  );

  it.each([false, true])(
    "abort after a restore keeps the ordinals a blocked sort still borrows (finish after abort %s)",
    async (finishing) => {
      // A restored operator numbers each batch with explicit ordinals. 1,024 rows of 1 KiB text
      // block the sort between parts of the batch, so it still borrows the batch (and ordinals)
      // when the abort arrives.
      const types = [INT, ANYNUM, TEXT];
      const restored: WindowSpec = {
        types,
        partitionBy: [],
        orderBy: [{ column: 0, direction: "asc", nulls: "last", collation: null }],
        functions: [{ fn: "sum", arg: 1, frame: null, type: ANYNUM }],
        sortPath: "grouped",
        checkpointable: true,
      };
      const minimum = windowRetainingMinimumBytes(types, 1);
      const governor = new Governor(64 << 20);
      const spill = new MemorySpillService();
      const first = new WindowOperator(
        restored,
        {
          grant: await governor.admit({ label: "first", minimumBytes: minimum, spillable: true }),
          spill,
          queryId: 1,
        },
        new CollectSink(),
      );
      for (const batch of batchesOf(
        types,
        Array.from({ length: 10 }, (_, i): Row => [i, 1n, ""]),
      ))
        first.push(batch);
      const saved = await first.checkpoint();
      first.abort(new Error("handoff"));
      await first.closed;

      let armed = false;
      let ordinals: ArrayBufferLike | undefined;
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Forward the receiver.
      const sortPush = SortOperator.prototype.push;
      const pushing = vi.spyOn(SortOperator.prototype, "push").mockImplementation(function (
        this: SortOperator,
        batch,
        transfer,
      ) {
        const last = batch.columns.at(-1);
        if (armed && last?.form === "flat" && last.data.layout === "int64")
          ordinals = last.data.values.values.buffer;
        return sortPush.call(this, batch, transfer);
      });
      const op = new WindowOperator(
        restored,
        {
          grant: await governor.admit({
            label: "second",
            minimumBytes: minimum + (8 << 20),
            spillable: true,
          }),
          spill,
          queryId: 2,
        },
        new CollectSink(),
      );
      try {
        await op.restore(saved);
        armed = true;
        const rows = Array.from({ length: 1024 }, (_, i): Row => [i, BigInt(i), "q".repeat(1024)]);
        let releases = 0;
        let ordinalBytesAtRelease: number | undefined;
        const [batch] = batchesOf(types, rows);
        if (batch === undefined) throw new RangeError("No batch");
        expect(
          op.push(batch, {
            release: () => {
              releases++;
              ordinalBytesAtRelease = ordinals?.byteLength;
            },
          }),
        ).toBe("blocked");
        const ready = op.ready().catch(() => undefined);
        const bytes = ordinals?.byteLength;
        expect(bytes).toBeGreaterThan(0);
        const reason = new Error("cancel during spill");
        op.abort(reason);
        if (finishing) {
          expect(() => op.finish()).toThrow(reason);
          expect(ordinals?.byteLength, "finish after abort keeps the borrowed ordinals").toBe(
            bytes,
          );
        }
        await op.closed;
        expect(releases, "closed waits for the sort to return the batch").toBe(1);
        await ready;
        expect(ordinalBytesAtRelease, "the ordinals stay until then").toBe(8 * 2048);
        expect(ordinals?.byteLength).toBe(0);
        expect(governor.usedBytes).toBe(0);
      } finally {
        pushing.mockRestore();
      }
    },
  );

  it.each([false, true])(
    "an abort between the fallback and its deferred push returns the refused batch's credit (checkpointable %s)",
    async (checkpointable) => {
      // The fallback finishes; an abort from another microtask lands before the refused batch
      // reaches the sort, which then throws without taking the batch.
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Forward the receiver.
      const add = GroupedRows.prototype.add;
      let adds = 0;
      const adding = vi.spyOn(GroupedRows.prototype, "add").mockImplementation(function (
        this: GroupedRows,
        batch,
      ) {
        return ++adds === 3 ? false : add.call(this, batch);
      });
      const { op, governor } = await operator(
        { ...spec(), sortPath: "grouped", checkpointable },
        new CollectSink(),
      );
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Forward the receiver.
      const close = GroupedRows.prototype.close;
      const closing = vi.spyOn(GroupedRows.prototype, "close").mockImplementation(function (
        this: GroupedRows,
      ) {
        queueMicrotask(() => {
          op.abort(new Error("cancel"));
        });
        close.call(this);
      });
      let releases = 0;
      let batches = 0;
      try {
        for (const batch of batchesOf(TYPES, generateRows(mulberry32(19), 6000, 3)))
          if (
            op.push(batch, ++batches === 3 ? { release: () => releases++ } : undefined) ===
            "blocked"
          ) {
            await op.ready().catch(() => undefined);
            break;
          }
        await op.closed.catch(() => undefined);
        expect(batches).toBe(3);
        expect(releases, "the refused batch's credit returns once").toBe(1);
        expect(governor.usedBytes).toBe(0);
      } finally {
        adding.mockRestore();
        closing.mockRestore();
      }
    },
  );

  it.each(["finish", "push"] as const)(
    "an abort before the queued fallback starts moves no rows (%s)",
    async (route) => {
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Forward the receiver.
      const add = GroupedRows.prototype.add;
      let adds = 0;
      const adding = vi.spyOn(GroupedRows.prototype, "add").mockImplementation(function (
        this: GroupedRows,
        batch,
      ) {
        return route === "push" && ++adds === 3 ? false : add.call(this, batch);
      });
      const sorting = vi
        .spyOn(GroupedRows.prototype, "sortJob")
        // eslint-disable-next-line require-yield -- The refused sort yields nothing.
        .mockImplementation(function* () {
          return null;
        });
      const pushing = vi.spyOn(SortOperator.prototype, "push");
      const { op, governor } = await operator(
        { ...spec(), sortPath: "grouped" },
        new CollectSink(),
      );
      const reason = new Error("cancelled");
      let work: Promise<void> | undefined;
      try {
        for (const batch of batchesOf(TYPES, generateRows(mulberry32(17), 6000, 3)))
          if (op.push(batch) === "blocked") {
            work = op.ready();
            break;
          }
        if (route === "finish") work = Promise.resolve(op.finish());
        op.abort(reason);
        await work?.catch(() => undefined);
        await op.closed.catch(() => undefined);
        expect(work).toBeDefined();
        expect(pushing).not.toHaveBeenCalled();
        expect(governor.usedBytes).toBe(0);
      } finally {
        adding.mockRestore();
        sorting.mockRestore();
        pushing.mockRestore();
      }
    },
  );

  it.each([
    ["ready rejects", false],
    ["ready rejects", true],
    ["push throws", false],
    ["push throws", true],
    ["finish after abort", true],
  ] as const)(
    "a grouped job that fails closes its rows before the grant (%s, checkpointable %s)",
    async (mode, checkpointable) => {
      const events: string[] = [];
      let flags: ArrayBufferLike | undefined;
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Forward the receiver.
      const sort = GroupedRows.prototype.sortJob;
      const sorting = vi.spyOn(GroupedRows.prototype, "sortJob").mockImplementation(function* (
        this: GroupedRows,
        slice,
      ) {
        const order = yield* sort.call(this, slice);
        flags = order?.breaks.buffer;
        return order;
      });
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Forward the receiver.
      const close = GroupedRows.prototype.close;
      const closing = vi.spyOn(GroupedRows.prototype, "close").mockImplementation(function (
        this: GroupedRows,
      ) {
        events.push("grouped closed");
        close.call(this);
      });
      const failure = new Error("downstream failed");
      const sink: Operator = {
        push: () => {
          if (mode === "push throws") throw failure;
          return "blocked";
        },
        ready: () => Promise.reject(failure),
        finish: () => undefined,
        abort: () => undefined,
      };
      const { op, grant, governor } = await operator(
        { ...spec(), sortPath: "grouped", checkpointable },
        sink,
      );
      const closeGrant = grant.close.bind(grant);
      vi.spyOn(grant, "close").mockImplementation(() => {
        events.push(`grant closed ${String(flags?.byteLength ?? 0)}`);
        closeGrant();
      });
      try {
        await pushAll(op, generateRows(mulberry32(13), 6000, 3));
        if (mode === "finish after abort") op.abort(new Error("cancelled"));
        await Promise.resolve()
          .then(() => op.finish())
          .catch(() => undefined);
        await op.closed.catch(() => undefined);
        expect(events.indexOf("grouped closed"), "rows close before the grant").toBe(0);
        expect(events.filter((event) => event.startsWith("grant closed"))).toEqual([
          "grant closed 0",
        ]);
        expect(governor.usedBytes).toBe(0);
      } finally {
        sorting.mockRestore();
        closing.mockRestore();
      }
    },
  );

  it("closes the evaluator grant when finish-time grouped ranking falls back to GroupTopKOperator (kills q2-fallback-keeps-evaluator-open)", async () => {
    const sink = new CollectSink();
    const topKSpec: WindowSpec = {
      types: TYPES,
      partitionBy: [P],
      orderBy: [
        { column: K, direction: "asc", nulls: "last", collation: null },
        { column: ID, direction: "asc", nulls: "last", collation: null },
      ],
      functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
      topK: 1050,
    };
    const { op, governor } = await operator(topKSpec, sink);
    // eslint-disable-next-line require-yield -- simulates grant refusal of sort arrays during finish()
    const sorting = vi.spyOn(GroupedRows.prototype, "sortJob").mockImplementation(function* () {
      return null;
    });
    try {
      await pushAll(op, generateRows(mulberry32(17), 3000, 4));
      await op.finish();
      // Without external abort(), finish() itself must have closed the evaluator and released its grant.
      expect(governor.usedBytes).toBe(0);
    } finally {
      sorting.mockRestore();
    }
  });
});

describe("window: a streamed partition across ring slides", () => {
  it("frames that look back keep their rows when the ring slides (ROWS 1 PRECEDING, lag)", async () => {
    // One 8,000-row partition, totally ordered: the stream's ring (1,024 rows at first) slides
    // several times while rows that frames still read must stay.
    const orderBy: SortColumn[] = [
      { column: K, direction: "asc", nulls: "last", collation: null },
      { column: ID, direction: "asc", nulls: "last", collation: null },
    ];
    const spec: WindowSpec = {
      types: TYPES,
      partitionBy: [],
      orderBy,
      functions: [
        {
          fn: "count",
          arg: T,
          frame: {
            unit: "rows",
            start: { kind: "preceding", offset: 1 },
            end: { kind: "current-row", offset: null },
            exclude: "no-others",
          },
          type: BIG,
        },
        {
          fn: "sum",
          arg: X,
          frame: {
            unit: "rows",
            start: { kind: "preceding", offset: 3 },
            end: { kind: "preceding", offset: 1 },
            exclude: "no-others",
          },
          type: DBL,
        },
        { fn: "lag", arg: T, amount: 2, frame: null, type: TEXT },
      ],
      streamRows: 64,
    };
    const rows = generateRows(mulberry32(11), 8000, 1, 5000);
    const result = await runWindow(spec, rows, { batchRows: 333 });
    expect(result.profile.streamedPartitions).toBe(1);
    checkWindow(spec, rows, result.rows);
  }, 120_000);

  it("orders >64 int32 partitions identically to sort path across sign extremes, NULLs, and sorted/unsorted arrivals", async () => {
    const spec: WindowSpec = {
      types: TYPES,
      partitionBy: [P],
      orderBy: [{ column: K, direction: "asc", nulls: "last", collation: null }],
      functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
    };
    const extremes: Array<number | null> = [
      -2147483648,
      -100000,
      -257,
      -256,
      -1,
      0,
      1,
      255,
      256,
      100000,
      2147483647,
      null,
    ];
    for (const mode of ["unsorted", "sorted"] as const) {
      const rows: Row[] = [];
      let id = 0;
      const keys: Array<number | null> = [...extremes];
      for (let i = 0; i < 120; i++)
        keys.push(mode === "sorted" ? i * 7 - 400 : ((i * 7919) % 500) - 250);
      if (mode === "sorted") {
        keys.sort((a, b) => (a === null ? 1 : b === null ? -1 : a - b));
      }
      for (const p of keys) {
        rows.push([p, (id * 17) % 13, 1.5, 1n, "a", 1, id++]);
        rows.push([p, (id * 29) % 13, 2.5, 2n, "b", 1, id++]);
      }
      const grouped = await runWindow({ ...spec, sortPath: "grouped" }, rows);
      const sorted = await runWindow({ ...spec, sortPath: "sort" }, rows);
      expect(grouped.rows).toEqual(sorted.rows);
      checkWindow(spec, rows, grouped.rows);
    }
  });

  it("keeps dense_rank <= k linear in comparisons with heavy ties, eviction, and compaction (C8)", async () => {
    const types: PhysicalType[] = [INT, INT, INT];
    const n = 20_000;
    const rows: Row[] = Array.from({ length: n }, (_, i) => [1, i % 5, i]);
    const governor = new Governor(64 << 20);
    const grant = governor.tryAdmit({
      label: "dense-rank-linear",
      minimumBytes: 16 << 20,
      spillable: false,
    });
    if (grant === null) throw new Error("expected grant");
    const topK = new GroupedTopK(
      types,
      [],
      [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      10,
      "dense_rank",
      new KeptCharge(grant),
      true,
    );
    try {
      for (const batch of batchesOf(types, rows, { batchRows: 1024 })) {
        expect(topK.add(batch)).toBe(true);
      }
      // Binary search over <= k buckets: at most ceil(log2(5)) = 3 comparisons per row (vs O(N^2)).
      expect(topK.denseComparisons).toBeLessThanOrEqual(n * 4);
      const plan = topK.planEmit();
      if (plan === null) throw new Error("expected plan");
      expect(plan.totalOut).toBe(n);
      // Verify dense_rank values 1..5 in sorted order (4,000 rows per distinct key).
      for (let i = 0; i < n; i++) {
        expect(plan.ranks[i]).toBe(Math.floor(i / 4000) + 1);
      }
    } finally {
      topK.close();
      grant.close();
    }

    // Eviction + compaction + multi-partition parity against the window oracle (k = 3 over 8 values),
    // both resident and under a tight grant that triggers denseUndo rollback + fallback.
    const evictRows: Row[] = Array.from({ length: 12_000 }, (_, i) => [
      i % 4,
      (i * 37) % 8,
      1.0,
      1n,
      "t",
      1,
      i,
    ]);
    const spec: WindowSpec = {
      types: TYPES,
      partitionBy: [P],
      orderBy: [{ column: K, direction: "asc", nulls: "last", collation: null }],
      functions: [{ fn: "dense_rank", arg: null, frame: null, type: BIG }],
      topK: 3,
    };
    const grouped = await runWindow({ ...spec, sortPath: "grouped" }, evictRows);
    const sorted = await runWindow({ ...spec, sortPath: "sort" }, evictRows);
    const tight = await runWindow({ ...spec, sortPath: "grouped" }, evictRows, {
      slack: 256 * 1024,
    });
    // `topK: 3` cuts grouped rows to `dense_rank <= 3`; `sort` emits all rows (SQL filters <= 3).
    const keyOfRow = (r: Row) => `${String(r[0])}:${String(r[1])}:${String(r[6])}:${String(r[7])}`;
    const expectedTop3 = sorted.rows
      .filter((r) => Number(r[7]) <= 3)
      .map(keyOfRow)
      .sort();
    expect(grouped.rows.map(keyOfRow).sort()).toEqual(expectedTop3);
    expect(
      tight.rows
        .filter((r) => Number(r[7]) <= 3)
        .map(keyOfRow)
        .sort(),
    ).toEqual(expectedTop3);
  });

  it("charges flat dense_rank peer links, amortizes compaction, and slices compactJob cooperatively (E-2)", async () => {
    const types: PhysicalType[] = [INT, INT, INT];
    const governor = new Governor(64 << 20);
    const grant = governor.tryAdmit({
      label: "dense-flat-peers",
      minimumBytes: 32 << 20,
      spillable: false,
    });
    if (grant === null) throw new Error("expected grant");
    const topK = new GroupedTopK(
      types,
      [0],
      [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      100,
      "dense_rank",
      new KeptCharge(grant),
      true,
    );
    try {
      // 1. Arriving group by group in descending key order (145 rows/group across 400 groups =
      //    58,000 rows, k = 100): 40,000 live rows and 18,000 evicted (>= 16,384, but
      //    evicted * 2 < liveRows). Amortized trigger stays false.
      const rows: Row[] = Array.from({ length: 58_000 }, (_, i) => [
        Math.floor(i / 145),
        1_000_000 - i,
        i,
      ]);
      for (const batch of batchesOf(types, rows, { batchRows: 2048 })) {
        expect(topK.add(batch)).toBe(true);
      }
      // Buffered mode (k = 100 > 16) holds up to bufCap pending tail rows per group until flush/planEmit.
      expect(topK.liveRows).toBeGreaterThanOrEqual(40_000);
      expect(topK.liveRows).toBeLessThanOrEqual(40_500);
      expect(topK.needsCompaction()).toBe(false);
      // Peer link arrays (12 bytes/row across capacity >= 58,000) are charged inside chargedBytes.
      expect(topK.chargedBytes).toBeGreaterThanOrEqual(58_000 * (12 + 12 + 9));

      // 2. Cooperative compactJob yields multiple times under a 0 ms slice budget and preserves
      //    exact live rows and ranks.
      const beforePlan = topK.planEmit();
      expect(topK.liveRows).toBe(40_000);
      expect(topK.evicted).toBe(18_000);
      if (beforePlan === null) throw new Error("expected beforePlan");
      const beforePairs: string[] = [];
      for (let i = 0; i < beforePlan.totalOut; i++) {
        const id = beforePlan.ids[i] ?? 0;
        const c = id >>> topK.store.chunkShift;
        const r = id & topK.store.chunkMask;
        const idCol = topK.store.chunk(2, c);
        const val = idCol.data.layout === "i32" ? idCol.data.values[r] : -1;
        beforePairs.push(`${String(val)}:${String(beforePlan.ranks[i])}`);
      }

      const gen = topK.compactJob(new Slice(0));
      let yields = 0;
      let compacted = false;
      for (;;) {
        const step = gen.next();
        if (step.done) {
          compacted = step.value;
          break;
        }
        yields++;
      }
      expect(compacted).toBe(true);
      expect(yields).toBeGreaterThanOrEqual(4);
      expect(topK.evicted).toBe(0);
      expect(topK.liveRows).toBe(40_000);
      expect(topK.compactions).toBe(1);

      const afterPlan = topK.planEmit();
      if (afterPlan === null) throw new Error("expected afterPlan");
      expect(afterPlan.totalOut).toBe(40_000);
      const afterPairs: string[] = [];
      for (let i = 0; i < afterPlan.totalOut; i++) {
        const id = afterPlan.ids[i] ?? 0;
        const c = id >>> topK.store.chunkShift;
        const r = id & topK.store.chunkMask;
        const idCol = topK.store.chunk(2, c);
        const val = idCol.data.layout === "i32" ? idCol.data.values[r] : -1;
        afterPairs.push(`${String(val)}:${String(afterPlan.ranks[i])}`);
      }
      expect(afterPairs).toEqual(beforePairs);
    } finally {
      topK.close();
      expect(topK.chargedBytes).toBe(0);
      grant.close();
    }
  });

  it("keeps wide and undeclared NUMERIC keys in GroupedTopK for small k while handing off large decExact sets (E-3, H2)", async () => {
    const order = [
      { column: 1, direction: "asc" as const, nulls: "last" as const, collation: null },
    ];
    expect(
      groupedTopKSortable([INT, { kind: "decimal", precision: 12, scale: 2 }], [0], order),
    ).toBe(true);
    expect(
      groupedTopKSortable([INT, { kind: "decimal", precision: null, scale: null }], [0], order),
    ).toBe(true);
    expect(
      groupedTopKSortable([INT, { kind: "decimal", precision: null, scale: 2 }], [0], order),
    ).toBe(true);
    expect(
      groupedTopKSortable([INT, { kind: "decimal", precision: 18, scale: 4 }], [0], order),
    ).toBe(true);

    // Small k (k = 10, 1,000 groups): stays resident in GroupedTopK even with wide decExact values.
    const wideTypes: PhysicalType[] = [INT, { kind: "decimal", precision: 18, scale: 4 }, INT];
    const gov = new Governor(64 << 20);
    const grant = await gov.admit({ label: "h2-dec", minimumBytes: 48 << 20, spillable: false });
    try {
      const mkWideBatch = (start: number, count: number, groups: number): Batch => {
        const g = new Int32Array(count);
        const id = new Int32Array(count);
        const coeff: bigint[] = [];
        for (let i = 0; i < count; i++) {
          const idx = start + i;
          g[i] = idx % groups;
          id[i] = idx;
          // Values past 2^53 force wide bigint representation -> decExact Map entries.
          coeff.push(10_000_000_000_000_000n + BigInt((idx * 48271) % 1_000_003));
        }
        return {
          length: count,
          selection: null,
          columns: [
            {
              form: "flat",
              type: INT,
              length: count,
              validity: null,
              data: { layout: "i32", values: g },
            },
            {
              form: "flat",
              type: { kind: "decimal", precision: 18, scale: 4 },
              length: count,
              validity: null,
              data: {
                layout: "decimal",
                scale: 4,
                scales: null,
                specials: null,
                coefficients: { repr: "wide", values: coeff },
              },
            },
            {
              form: "flat",
              type: INT,
              length: count,
              validity: null,
              data: { layout: "i32", values: id },
            },
          ],
        };
      };

      const smallK = new GroupedTopK(
        wideTypes,
        [0],
        order,
        10,
        "row_number",
        new KeptCharge(grant),
      );
      try {
        for (let off = 0; off < 16_384; off += 2048)
          expect(smallK.add(mkWideBatch(off, 2048, 1000))).toBe(true);
        expect(smallK.shouldFallbackToSpillSort(56 << 20, 400_000)).toBe(false);
      } finally {
        smallK.close();
      }

      // Large k with high retention (k = 1000, 4,200 groups, 300k rows): hands off early to avoid large decExact Map.
      const largeK = new GroupedTopK(
        wideTypes,
        [0],
        order,
        1000,
        "dense_rank",
        new KeptCharge(grant),
      );
      try {
        for (let off = 0; off < 10_240; off += 2048)
          expect(largeK.add(mkWideBatch(off, 2048, 4200))).toBe(true);
        expect(largeK.shouldFallbackToSpillSort(56 << 20, 300_000)).toBe(true);
      } finally {
        largeK.close();
      }
    } finally {
      grant.close();
    }
  });

  it("rolls back dense_rank state cleanly at every allocation refusal point against a model (E-4)", () => {
    const denseModel = (
      rows: readonly Row[],
      k: number,
      orderBy: ReadonlyArray<{ column: number; direction: "asc" | "desc" }>,
    ) => {
      const byPart = new Map<number, Row[]>();
      for (const row of rows) {
        const p = Number(row[0]);
        let list = byPart.get(p);
        if (list === undefined) {
          list = [];
          byPart.set(p, list);
        }
        list.push(row);
      }
      const cmpRow = (a: Row, b: Row): number => {
        for (const o of orderBy) {
          const av = a[o.column];
          const bv = b[o.column];
          if (av === null || bv === null) {
            if (av === bv) continue;
            return av === null ? 1 : -1;
          }
          if (Number(av) !== Number(bv)) {
            const cmp = Number(av) < Number(bv) ? -1 : 1;
            return o.direction === "desc" ? -cmp : cmp;
          }
        }
        return 0;
      };
      const out: string[] = [];
      for (const p of [...byPart.keys()].sort((a, b) => a - b)) {
        const list = byPart.get(p) ?? [];
        list.sort((a, b) => cmpRow(a, b) || Number(a[3]) - Number(b[3]));
        let rank = 0;
        let prev: Row | null = null;
        for (const row of list) {
          if (prev === null || cmpRow(prev, row) !== 0) rank++;
          if (rank > k) break;
          out.push(`${String(p)}:${String(row[3])}:${String(rank)}`);
          prev = row;
        }
      }
      return out.sort();
    };

    const readTopK = (topK: GroupedTopK): string[] => {
      const plan = topK.planEmit();
      if (plan === null) throw new Error("expected planEmit after rollback");
      const out: string[] = [];
      for (let i = 0; i < plan.totalOut; i++) {
        const id = plan.ids[i] ?? 0;
        const c = id >>> topK.store.chunkShift;
        const r = id & topK.store.chunkMask;
        const pCol = topK.store.chunk(0, c);
        const idCol = topK.store.chunk(3, c);
        const p = pCol.data.layout === "i32" ? pCol.data.values[r] : -1;
        const rowId = idCol.data.layout === "i32" ? idCol.data.values[r] : -1;
        out.push(`${String(p)}:${String(rowId)}:${String(plan.ranks[i])}`);
      }
      return out.sort();
    };

    const runScenario = (
      types: readonly PhysicalType[],
      orderBy: ReadonlyArray<{
        column: number;
        direction: "asc" | "desc";
        nulls: "first" | "last";
        collation: null;
      }>,
      k: number,
      seedRows: readonly Row[],
      failRows: readonly Row[],
      probeRows: readonly Row[],
    ): number => {
      // First pass: count how many allocations happen during `failRows`.
      let allocsBefore: number;
      let allocsTotal = 0;
      {
        const charge = {
          allocate: () => {
            allocsTotal++;
            return true;
          },
          free: () => undefined,
        };
        const topK = new GroupedTopK(types, [0], orderBy, k, "dense_rank", charge, true);
        try {
          for (const b of batchesOf(types, seedRows, { batchRows: 64 }))
            expect(topK.add(b)).toBe(true);
          allocsBefore = allocsTotal;
          for (const b of batchesOf(types, failRows, { batchRows: failRows.length })) {
            expect(topK.add(b)).toBe(true);
          }
        } finally {
          topK.close();
        }
      }
      expect(allocsTotal).toBeGreaterThan(allocsBefore);

      const expectedBefore = denseModel(seedRows, k, orderBy);
      const expectedAfterProbe = denseModel([...seedRows, ...probeRows], k, orderBy);
      let rollbacksVerified = 0;

      // Refuse each allocation inside `failRows` one by one and verify full rollback parity.
      for (let failAt = allocsBefore + 1; failAt <= allocsTotal; failAt++) {
        let calls = 0;
        let held = 0;
        let armRefusal = true;
        const charge = {
          allocate: (bytes: number): boolean => {
            calls++;
            if (armRefusal && calls >= failAt) return false;
            held += bytes;
            return true;
          },
          free: (bytes: number): void => {
            held -= bytes;
          },
        };
        const topK = new GroupedTopK(types, [0], orderBy, k, "dense_rank", charge, true);
        try {
          for (const b of batchesOf(types, seedRows, { batchRows: 64 })) {
            expect(topK.add(b)).toBe(true);
          }
          const evictedBefore = topK.evicted;
          const liveBefore = topK.liveRows;
          const [failBatch] = batchesOf(types, failRows, { batchRows: failRows.length });
          if (failBatch === undefined) throw new Error("missing failBatch");
          expect(topK.add(failBatch)).toBe(false);
          armRefusal = false;
          rollbacksVerified++;

          // Immediate post-rollback invariants: evicted count, live rows, and planEmit match pre-batch model.
          expect(topK.evicted).toBe(evictedBefore);
          expect(topK.liveRows).toBe(liveBefore);
          expect(readTopK(topK)).toEqual(expectedBefore);

          // Follow-up probe batch tests threshold restoration (full[g] and threshI32/threshHi/Lo).
          for (const b of batchesOf(types, probeRows, { batchRows: 64 })) {
            expect(topK.add(b)).toBe(true);
          }
          expect(readTopK(topK)).toEqual(expectedAfterProbe);
          // Compaction after rollback + probe must also preserve exact model output.
          expect(topK.compact()).toBe(true);
          expect(readTopK(topK)).toEqual(expectedAfterProbe);
        } finally {
          topK.close();
          expect(held).toBe(0);
          expect(topK.chargedBytes).toBe(0);
        }
      }
      return rollbacksVerified;
    };

    const bigText = "x".repeat(70_000);
    const smallText = "a";
    const singleKeyTypes: PhysicalType[] = [INT, INT, TEXT, INT];
    const singleOrder = [
      { column: 1, direction: "asc" as const, nulls: "last" as const, collation: null },
    ];

    // Deterministic stress scenario hitting all 3 undo kinds (tie, insert, evict) + forward-vs-reverse
    // ordering + threshold restoration (both tightened full partition and newly filled partition).
    const seedRows: Row[] = [
      // Partition 0: full (k=3) with distinct values 20, 40, 60 (including a tie at 40 and 60).
      [0, 60, smallText, 1],
      [0, 40, smallText, 2],
      [0, 20, smallText, 3],
      [0, 40, smallText, 4],
      [0, 60, smallText, 5],
      // Partition 1: NOT full yet (only 2 distinct values: 30, 50).
      [1, 50, smallText, 6],
      [1, 30, smallText, 7],
    ];
    // failRows mutates both partitions heavily before store.append hits a new varlen chunk via bigText.
    const failRows: Row[] = [
      [0, 60, smallText, 10], // tie on tail (kind 0)
      [0, 40, smallText, 11], // tie in middle (kind 0)
      [0, 10, smallText, 12], // insert at 0 (kind 1) + evict 60 (kind 2)
      [0, 5, smallText, 13], // insert at 0 (kind 1) + evict 40 (kind 2) -> kills forward undo!
      [0, 10, smallText, 14], // tie on newly inserted 10 (kind 0)
      [1, 10, smallText, 15], // fills partition 1 to k=3 (sets full[1]=2, thresh=50)
      [1, 1, bigText, 16], // tightens partition 1 to thresh=30 + forces varlen chunk allocation!
    ];
    // probeRows tests values between rolled-back tighter thresholds and true pre-batch thresholds:
    // - partition 0 true threshold is 60 (not 20): 50 MUST be accepted and evict 60!
    // - partition 1 was NOT full (only 2 distinct): 90 MUST be accepted as 3rd distinct value!
    const probeRows: Row[] = [
      [0, 50, smallText, 20],
      [0, 55, smallText, 21],
      [1, 90, smallText, 22],
      [1, 45, smallText, 23],
    ];

    // Path 1: fastI32Dense (single flat non-null int32 key).
    expect(
      runScenario(singleKeyTypes, singleOrder, 3, seedRows, failRows, probeRows),
    ).toBeGreaterThanOrEqual(1);

    // Path 2: general useDensePeers (two-key ORDER BY).
    const multiOrder = [
      { column: 1, direction: "asc" as const, nulls: "last" as const, collation: null },
      { column: 3, direction: "desc" as const, nulls: "last" as const, collation: null },
    ];
    expect(
      runScenario(singleKeyTypes, multiOrder, 3, seedRows, failRows, probeRows),
    ).toBeGreaterThanOrEqual(1);

    // Randomized fuzz scenarios driven by seedsFor (replays via MINNOW_SEED).
    for (const seed of seedsFor("next-window-dense-undo-fuzz", [0xd401, 0xd402])) {
      let state = seed >>> 0;
      const nextInt = (max: number) => {
        state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
        return state % max;
      };
      const k = 2 + nextInt(3);
      const groups = 2 + nextInt(3);
      const rSeed: Row[] = [];
      const rFail: Row[] = [];
      const rProbe: Row[] = [];
      let id = 1;
      for (let i = 0; i < 24; i++) rSeed.push([nextInt(groups), nextInt(12) * 5, smallText, id++]);
      for (let i = 0; i < 16; i++) {
        rFail.push([
          nextInt(groups),
          i === 15 ? 0 : nextInt(12) * 5,
          i === 15 ? bigText : smallText,
          id++,
        ]);
      }
      for (let i = 0; i < 12; i++) rProbe.push([nextInt(groups), nextInt(12) * 5, smallText, id++]);
      expect(
        runScenario(singleKeyTypes, singleOrder, k, rSeed, rFail, rProbe),
      ).toBeGreaterThanOrEqual(1);
    }
  });

  it("keeps small-k partitions in GroupedTopK and switches narrow-row large-k accurately to GroupedRows (E-5)", async () => {
    const types: PhysicalType[] = [INT, INT, INT];
    const governor = new Governor(64 << 20);
    const grant = governor.tryAdmit({
      label: "e5-switch-check",
      minimumBytes: 16 << 20,
      spillable: false,
    });
    if (grant === null) throw new Error("expected grant");
    // 1. Small k (k = 2) with 10,000 groups of 5 rows (40% kept): stays in GroupedTopK.
    //    High retention (k = 8, 40,000 groups of 10 rows -> 80% kept, H3): switches to GroupedRows.
    const smallK = new GroupedTopK(
      types,
      [0],
      [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      2,
      "row_number",
      new KeptCharge(grant),
      true,
    );
    try {
      const sample: Row[] = Array.from({ length: 24_000 }, (_, i) => [
        i % 10_000,
        (i * 37) % 1000,
        i,
      ]);
      for (const b of batchesOf(types, sample, { batchRows: 2048 }))
        expect(smallK.add(b)).toBe(true);
      expect(smallK.shouldSwitchToGroupedRows(64 << 20, 50_000)).toBe(false);
    } finally {
      smallK.close();
    }

    const highRetK8 = new GroupedTopK(
      types,
      [0],
      [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      8,
      "rank",
      new KeptCharge(grant),
      true,
    );
    try {
      const sample: Row[] = Array.from({ length: 12_000 }, (_, i) => [
        i % 10_000,
        (i * 37) % 1000,
        i,
      ]);
      for (const b of batchesOf(types, sample, { batchRows: 2048 }))
        expect(highRetK8.add(b)).toBe(true);
      expect(highRetK8.shouldSwitchToGroupedRows(64 << 20, 100_000)).toBe(true);
    } finally {
      highRetK8.close();
    }

    // 2. Narrow INT rows with large k (k = 1000), 4,200 groups, estimatedRows = 1_000_000, room = 64 MB:
    //    exact GroupedRows footprint (~57 MB) fits inside 64 MB, so shouldSwitchToGroupedRows is true.
    const largeK = new GroupedTopK(
      types,
      [0],
      [{ column: 1, direction: "asc", nulls: "last", collation: null }],
      1000,
      "row_number",
      new KeptCharge(grant),
      true,
    );
    try {
      const sample: Row[] = Array.from({ length: 4096 }, (_, i) => [
        (i * 7919) % 4200,
        (i * 48271) % 1_000_003,
        i,
      ]);
      for (const b of batchesOf(types, sample, { batchRows: 2048 }))
        expect(largeK.add(b)).toBe(true);
      expect(largeK.shouldSwitchToGroupedRows(64_000_000, 1_000_000)).toBe(true);
      // At a tight 32 MB room where 57 MB does not fit, must NOT switch to GroupedRows.
      expect(largeK.shouldSwitchToGroupedRows(32_000_000, 1_000_000)).toBe(false);
    } finally {
      largeK.close();
      grant.close();
    }

    // 3. Direct-push fast path in Evaluator matches oracle for many small 5-row partitions ordered by TEXT.
    const txRows: Row[] = Array.from({ length: 2000 }, (_, i) => [
      i % 400,
      i,
      1.0,
      1n,
      "key-" + String((i * 48271) % 997).padStart(3, "0"),
      1,
      i,
    ]);
    const txSpec: WindowSpec = {
      types: TYPES,
      partitionBy: [P],
      orderBy: [{ column: T, direction: "asc", nulls: "last", collation: null }],
      functions: [{ fn: "rank", arg: null, frame: null, type: BIG }],
    };
    const txRes = await runWindow(txSpec, txRows, { batchRows: 256 });
    checkWindow(txSpec, txRows, txRes.rows);
  });

  it("hands off from GroupedTopK only on real memory evidence, never on rows that fit (E-1)", async () => {
    const types: PhysicalType[] = [INT, INT, INT];
    const governor = new Governor(64 << 20);
    const grant = governor.tryAdmit({
      label: "topk-early-fallback",
      minimumBytes: 16 << 20,
      spillable: false,
    });
    if (grant === null) throw new Error("expected grant");
    const topK = new GroupedTopK(
      types,
      [0],
      [
        { column: 1, direction: "asc", nulls: "last", collation: null },
        { column: 2, direction: "asc", nulls: "last", collation: null },
      ],
      1000,
      "row_number",
      new KeptCharge(grant),
      true,
    );
    try {
      // Load 20,000 rows across 4,200 groups (k = 1000, ~1.2 MiB charged).
      const sample: Row[] = Array.from({ length: 20_000 }, (_, i) => [
        (i * 7919) % 4200,
        (i * 48271) % 1_000_003,
        i,
      ]);
      for (const batch of batchesOf(types, sample, { batchRows: 2048 })) {
        expect(topK.add(batch)).toBe(true);
      }
      expect(topK.chargedBytes).toBeGreaterThan(500_000);

      // 1. rowsIn === estimatedRows (last batch of a table that fits): must NOT hand over.
      expect(topK.shouldFallbackToSpillSort(4 << 20, 20_000)).toBe(false);
      // 2. No estimate (e.g. WHERE filter below window) with input that fits: must NOT hand over.
      expect(topK.shouldFallbackToSpillSort(4 << 20, undefined)).toBe(false);
      // 3. Estimate too low (rowsIn > estimatedRows): must NOT hand over blindly.
      expect(topK.shouldFallbackToSpillSort(4 << 20, 10_000)).toBe(false);
      // 4. Estimate wildly too high on a small input with ample room (held < minEvidence): must NOT hand over.
      expect(topK.shouldFallbackToSpillSort(56 << 20, 1_000_000)).toBe(false);
      // 5. Real memory pressure: held >= 20% of tight 4 MiB room AND projected growth for 200k rows
      //    clearly exceeds 4 MiB -> hands over early.
      expect(topK.shouldFallbackToSpillSort(4 << 20, 200_000)).toBe(true);
      // 6. Same rows with ample room (256 MiB): stays resident.
      expect(topK.shouldFallbackToSpillSort(256 << 20, 200_000)).toBe(false);
    } finally {
      topK.close();
      grant.close();
    }

    // End-to-end WindowOperator tests with 12,000 rows across 2,000 groups, k = 1000.
    const rows: Row[] = Array.from({ length: 12_000 }, (_, i) => [
      i % 2000,
      (i * 104729) % 1_000_003,
      1.0,
      1n,
      "payload-row-" + String(i),
      1,
      i,
    ]);
    const baseSpec: WindowSpec = {
      types: TYPES,
      partitionBy: [P],
      orderBy: [
        { column: K, direction: "asc", nulls: "last", collation: null },
        { column: ID, direction: "asc", nulls: "last", collation: null },
      ],
      functions: [{ fn: "rank", arg: null, frame: null, type: BIG }],
      topK: 1000,
      roomBytes: 56 << 20,
    };

    // Resident GroupedTopK/GroupedRows sets `profile.groupedRows === rows.length`; handing off
    // to GroupTopKOperator/SortOperator leaves `profile.groupedRows === 0`.
    // (a) rowsIn === estimatedRows on input that fits: stays resident.
    const exactEst = await runWindow({ ...baseSpec, estimatedRows: rows.length }, rows, {
      batchRows: 2048,
    });
    checkWindow(baseSpec, rows, exactEst.rows);
    expect(exactEst.profile.groupedRows).toBe(rows.length);

    // (b) No estimate (WHERE below window) on input that fits: stays resident in GroupedTopK.
    const noEst = await runWindow(baseSpec, rows, {
      batchRows: 2048,
    });
    checkWindow(baseSpec, rows, noEst.rows);
    expect(noEst.profile.groupedRows).toBe(rows.length);

    // (c) Estimate too low (5,000 vs 12,000 actual) that still fits: stays resident.
    const lowEst = await runWindow({ ...baseSpec, estimatedRows: 5_000 }, rows, {
      batchRows: 2048,
    });
    checkWindow(baseSpec, rows, lowEst.rows);
    expect(lowEst.profile.groupedRows).toBe(rows.length);

    // (d) Estimate too high (1,000,000 vs 12,000 actual) under 56 MiB room: held stays below
    //     evidence threshold, so it stays resident instead of needlessly handing over.
    const highEst = await runWindow({ ...baseSpec, estimatedRows: 1_000_000 }, rows, {
      batchRows: 2048,
    });
    checkWindow(baseSpec, rows, highEst.rows);
    expect(highEst.profile.groupedRows).toBe(rows.length);

    // (e) Tight room (4 MiB) where held reaches >= 20% and 1,000,000 projected rows clearly
    //     exceed roomBytes: hands off early to GroupTopKOperator.
    const tightHandover = await runWindow(
      { ...baseSpec, estimatedRows: 1_000_000, roomBytes: 4 << 20 },
      rows,
      { batchRows: 2048 },
    );
    checkWindow(baseSpec, rows, tightHandover.rows);
    expect(tightHandover.profile.groupedRows).toBe(0);
    expect(tightHandover.profile.sort.rowsIn).toBe(rows.length);
  });

  it("bounds small-k reversed compactions (L1), cleans up aborted compaction and planEmit slices (L2, M2), and charges per-group overhead (L3)", async () => {
    const types: PhysicalType[] = [INT, INT, INT];
    const orderBy: SortColumn[] = [{ column: 1, direction: "asc", nulls: "last", collation: null }];
    const mkBatch = (
      start: number,
      count: number,
      gFn: (i: number) => number,
      vFn: (i: number) => number,
    ): Batch => {
      const g = new Int32Array(count);
      const v = new Int32Array(count);
      const id = new Int32Array(count);
      for (let i = 0; i < count; i++) {
        const idx = start + i;
        g[i] = gFn(idx);
        v[i] = vFn(idx);
        id[i] = idx;
      }
      return {
        length: count,
        selection: null,
        columns: [
          {
            form: "flat",
            type: INT,
            length: count,
            validity: null,
            data: { layout: "i32", values: g },
          },
          {
            form: "flat",
            type: INT,
            length: count,
            validity: null,
            data: { layout: "i32", values: v },
          },
          {
            form: "flat",
            type: INT,
            length: count,
            validity: null,
            data: { layout: "i32", values: id },
          },
        ],
      };
    };

    // L1: reversed input with small k (k = 5, 1 group, 200k rows) must not compact on every batch.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({ label: "l1", minimumBytes: 48 << 20, spillable: false });
      const topK = new GroupedTopK(types, [0], orderBy, 5, "row_number", grant);
      try {
        for (let off = 0; off < 200_000; off += 2048) {
          expect(
            topK.add(
              mkBatch(
                off,
                Math.min(2048, 200_000 - off),
                () => 0,
                (i) => 500_000 - i,
              ),
            ),
          ).toBe(true);
          if (topK.needsCompaction()) expect(topK.compact()).toBe(true);
        }
        // Floor is 20,480 evicted rows -> at most ~10 compactions over 200k rows (never ~70+).
        expect(topK.compactions).toBeGreaterThanOrEqual(5);
        expect(topK.compactions).toBeLessThanOrEqual(12);
      } finally {
        topK.close();
        grant.close();
      }
    }

    // L3: per-group state charging covers JS array and partition-table overhead at high group counts.
    {
      const groups = 50_000;
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({ label: "l3", minimumBytes: 48 << 20, spillable: false });
      const topK = new GroupedTopK(types, [0], orderBy, 4, "dense_rank", grant);
      try {
        for (let off = 0; off < 100_000; off += 2048) {
          expect(
            topK.add(
              mkBatch(
                off,
                Math.min(2048, 100_000 - off),
                (i) => i % groups,
                (i) => (i * 48271) % 1_000_003,
              ),
            ),
          ).toBe(true);
        }
        // 50,000 groups round groupCap to 65,536; at 136 B/group plus store + keys + PartitionMap
        // total charged memory must reflect actual V8 heap (>= 14 MiB, not <= 11 MiB undercharge).
        expect(topK.chargedBytes).toBeGreaterThanOrEqual(14 << 20);
      } finally {
        topK.close();
        grant.close();
      }
    }

    // M2: planEmitJob yields cooperatively across partition sort and emission fill, produces
    // identical output to sync planEmit, and frees temporary sort scratch + uncommitted plan
    // arrays immediately when aborted mid-slice.
    {
      const groups = 25_000;
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({ label: "m2", minimumBytes: 48 << 20, spillable: false });
      const topK = new GroupedTopK(types, [0], orderBy, 4, "dense_rank", grant);
      try {
        for (let off = 0; off < 50_000; off += 2048) {
          expect(
            topK.add(
              mkBatch(
                off,
                Math.min(2048, 50_000 - off),
                (i) => i % groups,
                (i) => (i * 48271) % 1_000_003,
              ),
            ),
          ).toBe(true);
        }
        const beforePlan = topK.chargedBytes;
        const gen = topK.planEmitJob(new Slice(0));
        let yields = 0;
        let plan = null;
        for (;;) {
          const step = gen.next();
          if (step.done) {
            plan = step.value;
            break;
          }
          yields++;
        }
        expect(yields).toBeGreaterThanOrEqual(5);
        if (plan === null) throw new Error("planEmitJob returned null");
        const afterPlan = topK.chargedBytes;
        const slicedIds = Array.from(plan.ids);
        const slicedRanks = Array.from(plan.ranks);
        const slicedStarts = Array.from(plan.starts);
        const slicedGroups = Array.from(plan.groupOf);
        const syncPlan = topK.planEmit();
        if (syncPlan === null) throw new Error("planEmit returned null");
        expect(slicedIds).toEqual(Array.from(syncPlan.ids));
        expect(slicedRanks).toEqual(Array.from(syncPlan.ranks));
        expect(slicedStarts).toEqual(Array.from(syncPlan.starts));
        expect(slicedGroups).toEqual(Array.from(syncPlan.groupOf));

        // Abort mid-way through runSliced(planEmitJob): generator finally must run and restore
        // chargedBytes cleanly (no leaked temp sort buffer or uncommitted plan arrays).
        let ticks = 0;
        await expect(
          runSliced(topK.planEmitJob(new Slice(0)), new Slice(0), () => {
            if (++ticks === 2) throw new Error("aborted planEmit");
          }),
        ).rejects.toThrow("aborted planEmit");
        expect(topK.chargedBytes).toBe(afterPlan);
        expect(beforePlan).toBeLessThan(afterPlan);
      } finally {
        topK.close();
        grant.close();
      }
    }

    // L2: aborting WindowOperator mid-compaction must close compactJob via finally so zero
    // compaction bytes remain charged on topK or the grant after op.closed.
    {
      const compactDesc = Object.getOwnPropertyDescriptor(GroupedTopK.prototype, "compactJob");
      const origCompactJob = compactDesc?.value as
        ((this: GroupedTopK, slice: Slice) => Generator<void, boolean, undefined>) | undefined;
      if (!origCompactJob) throw new Error("missing GroupedTopK.prototype.compactJob");
      let capturedTopK: GroupedTopK | null = null;
      let step = 0;
      const ac = new AbortController();
      const setCaptured = (tk: GroupedTopK): void => {
        capturedTopK = tk;
      };
      vi.spyOn(GroupedTopK.prototype, "compactJob").mockImplementation(function (
        this: GroupedTopK,
      ) {
        setCaptured(this);
        const inner = origCompactJob.call(this, new Slice(0));
        const origNext = inner.next.bind(inner);
        inner.next = () => {
          if (++step === 2) ac.abort(new Error("stop compact"));
          return origNext();
        };
        return inner;
      });
      try {
        const gov = new Governor(256 << 20);
        const grant = await gov.admit({
          label: "l2",
          minimumBytes: windowMinimumBytes(types),
          spillable: true,
        });
        const sink = {
          push: () => "ready" as const,
          ready: () => Promise.resolve(),
          finish: () => undefined,
          abort: () => undefined,
        };
        const op = new WindowOperator(
          {
            topK: 16,
            types,
            partitionBy: [0],
            orderBy,
            functions: [{ fn: "dense_rank", arg: null, frame: null, type: BIG }],
            roomBytes: 256 << 20,
          },
          { grant, spill: new MemorySpillService(), queryId: 1, signal: ac.signal },
          sink,
        );
        let caught: unknown = null;
        try {
          for (let off = 0; off < 60_000; off += 2048) {
            const b = mkBatch(
              off,
              2048,
              (i) => i % 200,
              (i) => -((i / 2) | 0),
            );
            if (op.push(b) === "blocked") await op.ready();
          }
          await op.finish();
        } catch (e) {
          caught = e;
          op.abort(e);
        }
        await op.closed.catch(() => undefined);
        expect(caught).toBeTruthy();
        expect(capturedTopK).not.toBeNull();
        expect(grant.allocated).toBe(0);
        expect((capturedTopK as GroupedTopK | null)?.chargedBytes).toBe(0);
        grant.close();
        expect(gov.usedBytes).toBe(0);
      } finally {
        vi.restoreAllMocks();
      }
    }
  });

  it("kills remaining window top-K mutants: post-compaction peerTail/peerCount, handover 1.15x, decExact compaction/refusal/NaN growth, compact-retry transfer, and extended refusal fuzz (M1)", async () => {
    const types: PhysicalType[] = [INT, INT, INT];
    const ascOrder: SortColumn[] = [
      { column: 1, direction: "asc", nulls: "last", collation: null },
    ];
    const mkIntBatch = (rows: ReadonlyArray<[number, number, number]>): Batch => {
      const n = rows.length;
      const g = new Int32Array(n);
      const v = new Int32Array(n);
      const id = new Int32Array(n);
      for (let i = 0; i < n; i++) {
        const r = rows[i];
        if (!r) throw new Error("missing row");
        g[i] = r[0];
        v[i] = r[1];
        id[i] = r[2];
      }
      return {
        length: n,
        selection: null,
        columns: [
          {
            form: "flat",
            type: INT,
            length: n,
            validity: null,
            data: { layout: "i32", values: g },
          },
          {
            form: "flat",
            type: INT,
            length: n,
            validity: null,
            data: { layout: "i32", values: v },
          },
          {
            form: "flat",
            type: INT,
            length: n,
            validity: null,
            data: { layout: "i32", values: id },
          },
        ],
      };
    };
    const readIntPlan = (tk: GroupedTopK): string[] => {
      const p = tk.planEmit();
      if (p === null) throw new Error("planEmit null");
      const out: string[] = [];
      for (let i = 0; i < p.totalOut; i++) {
        const idx = p.ids[i] ?? 0;
        const c = idx >>> tk.store.chunkShift;
        const r = idx & tk.store.chunkMask;
        const gv =
          (tk.store.chunk(0, c).data as { layout: "i32"; values: Int32Array }).values[r] ?? 0;
        const iv =
          (tk.store.chunk(2, c).data as { layout: "i32"; values: Int32Array }).values[r] ?? 0;
        out.push(`${String(gv)}:${String(iv)}:${String(p.ranks[i])}`);
      }
      return out.sort();
    };
    const modelDenseInt = (rows: ReadonlyArray<[number, number, number]>, k: number): string[] => {
      const byG = new Map<number, Array<[number, number, number]>>();
      for (const r of rows) {
        let l = byG.get(r[0]);
        if (!l) byG.set(r[0], (l = []));
        l.push(r);
      }
      const out: string[] = [];
      for (const [g, l] of byG) {
        l.sort((a, b) => a[1] - b[1] || a[2] - b[2]);
        let rk = 0;
        let prev = NaN;
        for (const r of l) {
          if (r[1] !== prev) {
            rk++;
            prev = r[1];
          }
          if (rk > k) break;
          out.push(`${String(g)}:${String(r[2])}:${String(rk)}`);
        }
      }
      return out.sort();
    };

    // 1. Kills `wrong peerTail after compaction` & `wrong peerCount after compaction`:
    //    Insert ties across multiple ranks, trigger eviction + compaction, then insert MORE ties
    //    to surviving peer groups (tests peerTail) AND better keys that evict surviving multi-peer
    //    groups (tests peerCount -> liveRows & subsequent compaction).
    for (const k of [4, 20]) {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "m1-peers",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const tk = new GroupedTopK(types, [0], ascOrder, k, "dense_rank", grant);
      try {
        const all: Array<[number, number, number]> = [];
        let id = 1;
        // Phase A: create multi-peer groups (each value appears 5 times), then push worse & better
        // keys so evictions happen before compaction.
        const phaseA: Array<[number, number, number]> = [];
        for (let g = 0; g < 3; g++) {
          for (let v = 100; v >= 100 - k - 5; v--) {
            for (let rep = 0; rep < 5; rep++) phaseA.push([g, v, id++]);
          }
        }
        all.push(...phaseA);
        for (let off = 0; off < phaseA.length; off += 256) {
          expect(tk.add(mkIntBatch(phaseA.slice(off, off + 256)))).toBe(true);
        }
        expect(tk.compact()).toBe(true);
        expect(tk.evicted).toBe(0);

        // Phase B: append new ties to EVERY surviving peer group (if peerTail wasn't updated at
        // compaction, new ties overwrite peerNext[newRep] and silently drop 4 of 5 existing peers!).
        const phaseB: Array<[number, number, number]> = [];
        for (let g = 0; g < 3; g++) {
          for (let v = 100 - k - 5; v <= 100 - 4; v++) {
            phaseB.push([g, v, id++]);
            phaseB.push([g, v, id++]);
          }
        }
        all.push(...phaseB);
        expect(tk.add(mkIntBatch(phaseB))).toBe(true);
        expect(readIntPlan(tk)).toEqual(modelDenseInt(all, k));
        expect(tk.liveRows).toBe(modelDenseInt(all, k).length);

        // Phase C: insert strictly better keys to evict surviving multi-peer groups (if peerCount
        // wasn't preserved at compaction, liveRows drifts and compact() produces wrong output!).
        const phaseC: Array<[number, number, number]> = [];
        for (let g = 0; g < 3; g++) {
          for (let v = 1; v <= 3; v++) phaseC.push([g, v, id++]);
        }
        all.push(...phaseC);
        expect(tk.add(mkIntBatch(phaseC))).toBe(true);
        expect(tk.compact()).toBe(true);
        const want = modelDenseInt(all, k);
        expect(tk.liveRows).toBe(want.length);
        expect(readIntPlan(tk)).toEqual(want);
      } finally {
        tk.close();
        grant.close();
      }
    }

    // 2. Kills `handover threshold 1.15x -> 4x`: when projected total is ~1.8x roomBytes
    //    (above 1.15x, well below 4x), shouldFallbackToSpillSort MUST return true.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "m1-handover",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const tk = new GroupedTopK(types, [0], ascOrder, 1000, "row_number", grant);
      try {
        const rows: Array<[number, number, number]> = Array.from({ length: 16_384 }, (_, i) => [
          i % 1000,
          (i * 48271) % 1_000_003,
          i,
        ]);
        for (let off = 0; off < rows.length; off += 2048) {
          expect(tk.add(mkIntBatch(rows.slice(off, off + 2048)))).toBe(true);
        }
        // Choose roomBytes where held >= 20% room AND projected total for 100k rows (~6 MB) is ~1.8x room.
        const room = 3_500_000;
        expect(tk.chargedBytes).toBeGreaterThanOrEqual(Math.floor(room * 0.2));
        expect(tk.shouldFallbackToSpillSort(room, 100_000)).toBe(true);
      } finally {
        tk.close();
        grant.close();
      }
    }

    // 3. Kills `decExact charge not freed at compaction`, `later key refusal leaks earlier key
    //    decExact charge`, and `stored NaN lost when key arrays grow`.
    {
      const decType: PhysicalType = { kind: "decimal", precision: null, scale: null };
      const twoDecTypes: PhysicalType[] = [INT, decType, decType, INT];
      const twoDecOrder: SortColumn[] = [
        { column: 1, direction: "asc", nulls: "last", collation: null },
        { column: 2, direction: "asc", nulls: "last", collation: null },
      ];
      const mkDecBatch = (
        entries: ReadonlyArray<{ g: number; k1: bigint | "NaN"; k2: bigint | "NaN"; id: number }>,
      ): Batch => {
        const n = entries.length;
        const g = new Int32Array(n);
        const id = new Int32Array(n);
        const mkDecCol = (pick: (e: (typeof entries)[number]) => bigint | "NaN"): Vector => {
          const specials = new Uint8Array(n);
          const scales = new Uint16Array(n);
          const coeffs: bigint[] = [];
          for (let i = 0; i < n; i++) {
            const entry = entries[i];
            if (!entry) throw new Error("missing entry");
            const v = pick(entry);
            if (v === "NaN") {
              specials[i] = 1;
              coeffs.push(0n);
            } else {
              coeffs.push(v);
            }
          }
          return {
            form: "flat",
            type: decType,
            length: n,
            validity: null,
            data: {
              layout: "decimal",
              scale: null,
              scales,
              specials,
              coefficients: { repr: "wide", values: coeffs },
            },
          };
        };
        for (let i = 0; i < n; i++) {
          const entry = entries[i];
          if (!entry) throw new Error("missing entry");
          g[i] = entry.g;
          id[i] = entry.id;
        }
        return {
          length: n,
          selection: null,
          columns: [
            {
              form: "flat",
              type: INT,
              length: n,
              validity: null,
              data: { layout: "i32", values: g },
            },
            mkDecCol((e) => e.k1),
            mkDecCol((e) => e.k2),
            {
              form: "flat",
              type: INT,
              length: n,
              validity: null,
              data: { layout: "i32", values: id },
            },
          ],
        };
      };

      // (3a) decExact freed at compaction:
      {
        let held = 0;
        const charge = {
          allocate: (b: number) => {
            held += b;
            return true;
          },
          free: (b: number) => {
            held -= b;
          },
        };
        const tk = new GroupedTopK(twoDecTypes, [0], twoDecOrder, 2, "row_number", charge);
        try {
          // Insert 200 descending huge wide decimals (evicting 198 decExact entries per key!).
          const entries = Array.from({ length: 200 }, (_, i) => ({
            g: 0,
            k1: 10n ** 60n * BigInt(500 - i),
            k2: 10n ** 60n * BigInt(500 - i),
            id: i + 1,
          }));
          expect(tk.add(mkDecBatch(entries))).toBe(true);
          const beforeCompact = held;
          expect(tk.compact()).toBe(true);
          // Must have freed at least the ~396 evicted wide-decimal Map entries (> 25 KB).
          expect(beforeCompact - held).toBeGreaterThan(25_000);
        } finally {
          tk.close();
        }
        expect(held).toBe(0);
      }

      // (3b) Refusing key 1's decExact allocation frees key 0's decExact charge (no leak):
      {
        let held = 0;
        let exactAllocs = 0;
        let failSecondExact = false;
        const charge = {
          allocate: (b: number) => {
            if (failSecondExact && b < 256) {
              exactAllocs++;
              if (exactAllocs === 2) return false;
            }
            held += b;
            return true;
          },
          free: (b: number) => {
            held -= b;
          },
        };
        const tk = new GroupedTopK(twoDecTypes, [0], twoDecOrder, 4, "row_number", charge);
        try {
          // Warm key/group arrays so next batch hits only decExact allocations in #storeTuple.
          expect(tk.add(mkDecBatch([{ g: 0, k1: 10n ** 40n, k2: 10n ** 40n, id: 1 }]))).toBe(true);
          const before = held;
          failSecondExact = true;
          expect(tk.add(mkDecBatch([{ g: 0, k1: 10n ** 39n, k2: 10n ** 39n, id: 2 }]))).toBe(false);
          expect(held).toBe(before);
        } finally {
          tk.close();
        }
        expect(held).toBe(0);
      }

      // (3c) Stored NaN survives #reserveKeys array growth past 1,024 rows:
      {
        const gov = new Governor(64 << 20);
        const grant = await gov.admit({
          label: "m1-nan-grow",
          minimumBytes: 32 << 20,
          spillable: false,
        });
        const descOrder: SortColumn[] = [
          { column: 1, direction: "desc", nulls: "last", collation: null },
          { column: 2, direction: "asc", nulls: "last", collation: null },
        ];
        const tk = new GroupedTopK(twoDecTypes, [0], descOrder, 2, "rank", grant);
        try {
          // Group 0 gets a NaN in batch 1 (DESC -> NaN is rank 1, highest possible value!).
          expect(
            tk.add(
              mkDecBatch([
                { g: 0, k1: "NaN", k2: 1n, id: 9999 },
                { g: 0, k1: 5n, k2: 1n, id: 9998 },
              ]),
            ),
          ).toBe(true);
          // Push 1,200 rows across other groups to force #reserveKeys growth (1,024 -> 2,048).
          const grow = Array.from({ length: 1200 }, (_, i) => ({
            g: 1 + (i % 600),
            k1: BigInt(i),
            k2: 1n,
            id: i + 1,
          }));
          expect(tk.add(mkDecBatch(grow))).toBe(true);
          // Now push a large finite value into group 0: NaN (id 9999) MUST still outrank 999999!
          expect(tk.add(mkDecBatch([{ g: 0, k1: 999_999n, k2: 1n, id: 9997 }]))).toBe(true);
          const plan = tk.planEmit();
          if (plan === null) throw new Error("planEmit null");
          const g0Start = plan.starts[0] ?? 0;
          const g0End = plan.starts[1] ?? 0;
          const g0Ids: number[] = [];
          for (let i = g0Start; i < g0End; i++) {
            const idx = plan.ids[i] ?? 0;
            const c = idx >>> tk.store.chunkShift;
            const r = idx & tk.store.chunkMask;
            g0Ids.push(
              (tk.store.chunk(3, c).data as { layout: "i32"; values: Int32Array }).values[r] ?? 0,
            );
          }
          expect(g0Ids).toEqual([9999, 9997]);
        } finally {
          tk.close();
          grant.close();
        }
      }
    }

    // 4. Kills `batch transfer not released after compact-and-retry`:
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "m1-transfer",
        minimumBytes: windowMinimumBytes(types),
        spillable: true,
      });
      const sink = {
        push: () => "ready" as const,
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };
      const op = new WindowOperator(
        {
          topK: 4,
          types,
          partitionBy: [0],
          orderBy: ascOrder,
          functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
          roomBytes: 32 << 20,
        },
        { grant, spill: new MemorySpillService(), queryId: 1 },
        sink,
      );
      const addDesc = Object.getOwnPropertyDescriptor(GroupedTopK.prototype, "add");
      const origAdd = addDesc?.value as ((this: GroupedTopK, b: Batch) => boolean) | undefined;
      if (!origAdd) throw new Error("missing GroupedTopK.prototype.add");
      let refusedOnce = false;
      const spy = vi.spyOn(GroupedTopK.prototype, "add").mockImplementation(function (
        this: GroupedTopK,
        batch: Batch,
      ) {
        if (!refusedOnce && this.evicted > 0) {
          refusedOnce = true;
          return false;
        }
        return origAdd.call(this, batch);
      });
      try {
        // Batch 1 creates evicted rows (> k = 4 in group 0).
        const b1 = mkIntBatch(Array.from({ length: 20 }, (_, i) => [0, 100 - i, i + 1]));
        if (op.push(b1) === "blocked") await op.ready();
        // Batch 2 hits simulated refusal -> compact -> retry add succeeds -> MUST release transfer!
        const release = vi.fn();
        const b2 = mkIntBatch([[0, 1, 99]]);
        if (op.push(b2, { release }) === "blocked") await op.ready();
        expect(refusedOnce).toBe(true);
        expect(release).toHaveBeenCalledTimes(1);
        await op.finish();
        await op.closed;
      } finally {
        spy.mockRestore();
        grant.close();
      }
    }

    // 5. Extended E-4 refusal fuzzer across row_number, rank, dense_rank, FLOAT64 / BIGINT /
    //    undeclared NUMERIC with NaN & NULL. Small k only, all inline: `window-topk-refusal.test.ts`
    //    refuses allocations in the buffered path (k > 256).
    for (const seed of seedsFor("next-window-topk-refusal-extended", [0xe401, 0xe402])) {
      const rng = mulberry32(seed);
      const pick = <T>(arr: readonly T[]): T => {
        const item = arr[Math.floor(rng() * arr.length)];
        if (item === undefined) throw new Error("empty pick");
        return item;
      };
      for (const ranking of ["row_number", "rank", "dense_rank"] as const) {
        for (const k of [3, 20]) {
          const decType: PhysicalType = { kind: "decimal", precision: null, scale: null };
          const fTypes: PhysicalType[] = [INT, decType, DBL, TEXT, INT];
          const ord: SortColumn[] =
            ranking === "row_number"
              ? [
                  {
                    column: 1,
                    direction: pick(["asc", "desc"]),
                    nulls: pick(["first", "last"]),
                    collation: null,
                  },
                  { column: 4, direction: "asc", nulls: "last", collation: null },
                ]
              : [
                  {
                    column: 1,
                    direction: pick(["asc", "desc"]),
                    nulls: pick(["first", "last"]),
                    collation: null,
                  },
                  {
                    column: 2,
                    direction: pick(["asc", "desc"]),
                    nulls: pick(["first", "last"]),
                    collation: null,
                  },
                ];
          interface FRow {
            g: number;
            dec: { nan: boolean; c: bigint; s: number } | null;
            dbl: number | null;
            txt: string;
            id: number;
          }
          const mkFRow = (id: number, big: boolean): FRow => {
            const q = rng();
            const dec =
              q < 0.1
                ? null
                : q < 0.25
                  ? { nan: true, c: 0n, s: 0 }
                  : {
                      nan: false,
                      c: BigInt(Math.floor(rng() * 15) - 7) * (q < 0.5 ? 10n ** 18n : 1n),
                      s: Math.floor(rng() * 3),
                    };
            const dq = rng();
            const dbl =
              dq < 0.1 ? null : dq < 0.2 ? NaN : dq < 0.3 ? -0 : Math.floor(rng() * 8) - 4;
            return { g: Math.floor(rng() * 3), dec, dbl, txt: big ? "z".repeat(40_000) : "a", id };
          };
          const toBatch = (list: readonly FRow[]): Batch => {
            const n = list.length;
            const g = new Int32Array(n);
            const id = new Int32Array(n);
            const decVal = new Uint32Array((n + 31) >>> 5);
            const scales = new Uint16Array(n);
            const specials = new Uint8Array(n);
            const coeffs: bigint[] = [];
            const dblVal = new Uint32Array((n + 31) >>> 5);
            const dbls = new Float64Array(n);
            for (let i = 0; i < n; i++) {
              const r = list[i];
              if (!r) throw new Error("missing fuzz row");
              g[i] = r.g;
              id[i] = r.id;
              if (r.dec !== null) {
                decVal[i >>> 5] = (decVal[i >>> 5] ?? 0) | (1 << (i & 31));
                scales[i] = r.dec.s;
                specials[i] = r.dec.nan ? 1 : 0;
                coeffs.push(r.dec.c);
              } else {
                coeffs.push(0n);
              }
              if (r.dbl !== null) {
                dblVal[i >>> 5] = (dblVal[i >>> 5] ?? 0) | (1 << (i & 31));
                dbls[i] = r.dbl;
              }
            }
            const txtVec = vectorOf(
              TEXT,
              list.map((r) => r.txt),
            );
            return {
              length: n,
              selection: null,
              columns: [
                {
                  form: "flat",
                  type: INT,
                  length: n,
                  validity: null,
                  data: { layout: "i32", values: g },
                },
                {
                  form: "flat",
                  type: decType,
                  length: n,
                  validity: decVal,
                  data: {
                    layout: "decimal",
                    scale: null,
                    scales,
                    specials,
                    coefficients: { repr: "wide", values: coeffs },
                  },
                },
                {
                  form: "flat",
                  type: DBL,
                  length: n,
                  validity: dblVal,
                  data: { layout: "f64", values: dbls },
                },
                txtVec,
                {
                  form: "flat",
                  type: INT,
                  length: n,
                  validity: null,
                  data: { layout: "i32", values: id },
                },
              ],
            };
          };
          const cmpFRow = (a: FRow, b: FRow): number => {
            for (const o of ord) {
              if (o.column === 4) {
                if (a.id !== b.id) return a.id < b.id ? -1 : 1;
                continue;
              }
              if (o.column === 1) {
                if (a.dec === null || b.dec === null) {
                  if (a.dec === b.dec) continue;
                  return (a.dec === null) === (o.nulls === "first") ? -1 : 1;
                }
                let c = (a.dec.nan ? 1 : 0) - (b.dec.nan ? 1 : 0);
                if (c === 0 && !a.dec.nan) {
                  const s = Math.max(a.dec.s, b.dec.s);
                  const av = a.dec.c * 10n ** BigInt(s - a.dec.s);
                  const bv = b.dec.c * 10n ** BigInt(s - b.dec.s);
                  c = av < bv ? -1 : av > bv ? 1 : 0;
                }
                if (c !== 0) return o.direction === "desc" ? -c : c;
              } else {
                if (a.dbl === null || b.dbl === null) {
                  if (a.dbl === b.dbl) continue;
                  return (a.dbl === null) === (o.nulls === "first") ? -1 : 1;
                }
                const an = Number.isNaN(a.dbl);
                const bn = Number.isNaN(b.dbl);
                let c = (an ? 1 : 0) - (bn ? 1 : 0);
                if (c === 0 && !an) c = a.dbl < b.dbl ? -1 : a.dbl > b.dbl ? 1 : 0;
                if (c !== 0) return o.direction === "desc" ? -c : c;
              }
            }
            return 0;
          };
          const modelF = (rows: readonly FRow[]): string[] => {
            const byG = new Map<number, FRow[]>();
            for (const r of rows) {
              let l = byG.get(r.g);
              if (!l) byG.set(r.g, (l = []));
              l.push(r);
            }
            const out: string[] = [];
            for (const [g, l] of byG) {
              l.sort((a, b) => cmpFRow(a, b) || a.id - b.id);
              let rk = 0;
              let dr = 0;
              for (let i = 0; i < l.length; i++) {
                const cur = l[i];
                if (!cur) throw new Error("missing row");
                const prev = i > 0 ? l[i - 1] : undefined;
                if (prev === undefined || cmpFRow(prev, cur) !== 0) {
                  dr++;
                  rk = i + 1;
                }
                const val = ranking === "row_number" ? i + 1 : ranking === "rank" ? rk : dr;
                if (val > k) break;
                out.push(`${String(g)}:${String(cur.id)}:${String(val)}`);
              }
            }
            return out.sort();
          };
          const readF = (tk: GroupedTopK): string[] => {
            const p = tk.planEmit();
            if (p === null) throw new Error("planEmit null");
            const out: string[] = [];
            for (let i = 0; i < p.totalOut; i++) {
              const idx = p.ids[i] ?? 0;
              const c = idx >>> tk.store.chunkShift;
              const r = idx & tk.store.chunkMask;
              const gv =
                (tk.store.chunk(0, c).data as { layout: "i32"; values: Int32Array }).values[r] ?? 0;
              const iv =
                (tk.store.chunk(4, c).data as { layout: "i32"; values: Int32Array }).values[r] ?? 0;
              out.push(`${String(gv)}:${String(iv)}:${String(p.ranks[i])}`);
            }
            return out.sort();
          };

          const seedList = Array.from({ length: 45 }, (_, i) => mkFRow(i + 1, false));
          const failList = Array.from({ length: 20 }, (_, i) => mkFRow(100 + i, i === 19));
          const probeList = Array.from({ length: 20 }, (_, i) => mkFRow(200 + i, false));
          const wantBefore = modelF(seedList);
          const wantAfter = modelF([...seedList, ...probeList]);
          // Refuse at 3 distinct points inside failList (early decExact, mid decExact, store.append).
          for (const refuseOffset of [1, 5, 12]) {
            let allocs = 0;
            let held = 0;
            let arm = false;
            let failAt = 0;
            const charge = {
              allocate: (b: number) => {
                allocs++;
                if (arm && allocs >= failAt) return false;
                held += b;
                return true;
              },
              free: (b: number) => {
                held -= b;
              },
            };
            const tk = new GroupedTopK(fTypes, [0], ord, k, ranking, charge, true);
            try {
              expect(tk.add(toBatch(seedList))).toBe(true);
              failAt = allocs + refuseOffset;
              arm = true;
              const ok = tk.add(toBatch(failList));
              arm = false;
              if (!ok) {
                expect(readF(tk)).toEqual(wantBefore);
                expect(tk.add(toBatch(probeList))).toBe(true);
                expect(readF(tk)).toEqual(wantAfter);
                expect(tk.compact()).toBe(true);
                expect(readF(tk)).toEqual(wantAfter);
              }
            } finally {
              tk.close();
            }
            expect(held).toBe(0);
            expect(tk.chargedBytes).toBe(0);
          }
        }
      }
    }
  });

  it("cooperatively slices buffered flushes, liveRowIdsByChunkJob, O(1) plateau eviction, and decExact map reuse (Item 2)", async () => {
    const intTypes: PhysicalType[] = [INT, INT, INT];
    const ascOrder: SortColumn[] = [
      { column: 1, direction: "asc", nulls: "last", collation: null },
    ];
    const mkIntBatch = (
      offset: number,
      len: number,
      gFn: (i: number) => number,
      vFn: (i: number) => number,
    ): Batch => {
      const g = new Int32Array(len);
      const v = new Int32Array(len);
      const id = new Int32Array(len);
      for (let i = 0; i < len; i++) {
        const idx = offset + i;
        g[i] = gFn(idx);
        v[i] = vFn(idx);
        id[i] = idx;
      }
      return {
        length: len,
        selection: null,
        columns: [
          {
            form: "flat",
            type: INT,
            length: len,
            validity: null,
            data: { layout: "i32", values: g },
          },
          {
            form: "flat",
            type: INT,
            length: len,
            validity: null,
            data: { layout: "i32", values: v },
          },
          {
            form: "flat",
            type: INT,
            length: len,
            validity: null,
            data: { layout: "i32", values: id },
          },
        ],
      };
    };

    // 1. Wide NUMERIC: many groups hitting flush threshold in one batch queue excess groups
    //    for cooperative `flushPendingJob(slice)` yielding, and `#reserveKeys` preserves all
    //    exact/special values across growth without copying the exact Map.
    {
      const decTypes: PhysicalType[] = [
        INT,
        { kind: "decimal", precision: null, scale: null },
        INT,
      ];
      const gov = new Governor(128 << 20);
      const grant = await gov.admit({
        label: "item2-dec",
        minimumBytes: 64 << 20,
        spillable: false,
      });
      const topK = new GroupedTopK(decTypes, [0], ascOrder, 300, "row_number", grant);
      try {
        const groups = 6;
        const rows = 2048;
        const g = new Int32Array(rows);
        const id = new Int32Array(rows);
        const coeffs = new Array<bigint>(rows);
        const scales = new Uint16Array(rows);
        const specials = new Uint8Array(rows);
        for (let i = 0; i < rows; i++) {
          g[i] = i % groups;
          id[i] = i;
          if (i % 503 === 0) {
            coeffs[i] = 0n;
            scales[i] = 0;
            specials[i] = 1; // NaN
          } else {
            coeffs[i] = BigInt(100_000 - i) * 100_000_000_000_000_000n;
            scales[i] = 2;
            specials[i] = 0;
          }
        }
        const batch: Batch = {
          length: rows,
          selection: null,
          columns: [
            {
              form: "flat",
              type: INT,
              length: rows,
              validity: null,
              data: { layout: "i32", values: g },
            },
            {
              form: "flat",
              type: { kind: "decimal", precision: null, scale: null },
              length: rows,
              validity: null,
              data: {
                layout: "decimal",
                scale: null,
                scales,
                specials,
                coefficients: { repr: "wide", values: coeffs },
              },
            },
            {
              form: "flat",
              type: INT,
              length: rows,
              validity: null,
              data: { layout: "i32", values: id },
            },
          ],
        };
        // Add 2 batches (>1024 -> 2048 -> 4096 triggers `#reserveKeys` growth with decExact).
        expect(topK.add(batch)).toBe(true);
        expect(topK.hasPendingFlushes).toBe(true);
        const gen = topK.flushPendingJob(new Slice(0));
        let yields = 0;
        for (;;) {
          const step = gen.next();
          if (step.done) break;
          yields++;
        }
        expect(yields).toBeGreaterThanOrEqual(4);
        expect(topK.hasPendingFlushes).toBe(false);
        expect(topK.add(batch)).toBe(true);
        // Aborting mid-flushPendingJob preserves remaining queued groups so planEmit stays exact.
        let ticks = 0;
        await expect(
          runSliced(topK.flushPendingJob(new Slice(0)), new Slice(0), () => {
            if (++ticks === 2) throw new Error("abort flush");
          }),
        ).rejects.toThrow("abort flush");
        expect(topK.hasPendingFlushes).toBe(true);
        const plan = topK.planEmit();
        if (plan === null) throw new Error("planEmit null");
        expect(plan.totalOut).toBe(groups * 300);
      } finally {
        topK.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 2. Falling rank() <= 300 tie plateaus (buffered) and rank() <= 20 (inline O(k) plateau):
    //    40,000 tied rows of 2 evicted cleanly when 2,048 rows of 1 arrive.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "item2-plateau",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const topK = new GroupedTopK(intTypes, [], ascOrder, 300, "rank", grant);
      const inlineTopK = new GroupedTopK(intTypes, [], ascOrder, 20, "rank", grant);
      try {
        for (let off = 0; off < 40_000; off += 2048) {
          const b = mkIntBatch(
            off,
            Math.min(2048, 40_000 - off),
            () => 0,
            () => 2,
          );
          expect(topK.add(b)).toBe(true);
          expect(inlineTopK.add(b)).toBe(true);
        }
        expect(topK.liveRows).toBe(40_000);
        expect(inlineTopK.liveRows).toBe(40_000);
        const dropBatch = mkIntBatch(
          40_000,
          2048,
          () => 0,
          () => 1,
        );
        expect(topK.add(dropBatch)).toBe(true);
        expect(topK.hasPendingFlushes).toBe(true);
        const gen = topK.flushPendingJob(new Slice(0));
        while (!gen.next().done) {
          // drain cooperatively
        }
        expect(topK.liveRows).toBe(2048);
        expect(topK.evicted).toBe(40_000);
        const plan = topK.planEmit();
        if (plan === null) throw new Error("planEmit null");
        expect(plan.totalOut).toBe(2048);
        for (let i = 0; i < plan.totalOut; i++) expect(plan.ranks[i]).toBe(1);

        expect(inlineTopK.add(dropBatch)).toBe(true);
        expect(inlineTopK.liveRows).toBe(2048);
        expect(inlineTopK.evicted).toBe(40_000);
        const inlinePlan = inlineTopK.planEmit();
        if (inlinePlan === null) throw new Error("inlinePlan null");
        expect(inlinePlan.totalOut).toBe(2048);
        for (let i = 0; i < inlinePlan.totalOut; i++) expect(inlinePlan.ranks[i]).toBe(1);
      } finally {
        topK.close();
        inlineTopK.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 3. Cooperative `liveRowIdsByChunkJob` yields under Slice(0) and matches `liveRowIdsByChunk`.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "item2-liveids",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const topK = new GroupedTopK(intTypes, [0], ascOrder, 4, "row_number", grant);
      try {
        for (let off = 0; off < 40_000; off += 2048) {
          expect(
            topK.add(
              mkIntBatch(
                off,
                Math.min(2048, 40_000 - off),
                (i) => i % 10_000,
                (i) => (i * 48271) % 1_000_003,
              ),
            ),
          ).toBe(true);
        }
        const gen = topK.liveRowIdsByChunkJob(new Slice(0));
        let yields = 0;
        let sliced = null;
        for (;;) {
          const step = gen.next();
          if (step.done) {
            sliced = step.value;
            break;
          }
          yields++;
        }
        expect(yields).toBeGreaterThanOrEqual(4);
        const sync = topK.liveRowIdsByChunk();
        expect(Array.from(sliced.ids)).toEqual(Array.from(sync.ids));
        expect(Array.from(sliced.gids)).toEqual(Array.from(sync.gids));
        expect(Array.from(sliced.offsets)).toEqual(Array.from(sync.offsets));
      } finally {
        topK.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }
  });

  it("accounts for GroupedRows sort arrays, returns to GroupedTopK on finish sort refusal, and charges liveRowIds lists (Item 3)", async () => {
    const types: PhysicalType[] = [INT, INT, TEXT];
    const ascOrder: SortColumn[] = [
      { column: 1, direction: "asc", nulls: "last", collation: null },
    ];
    const mkTextBatch = (
      offset: number,
      len: number,
      gFn: (i: number) => number,
      vFn: (i: number) => number,
    ): Batch => {
      const g = new Int32Array(len);
      const v = new Int32Array(len);
      const enc = new TextEncoder();
      const parts: Uint8Array[] = [];
      let totalBytes = 0;
      for (let i = 0; i < len; i++) {
        const idx = offset + i;
        g[i] = gFn(idx);
        v[i] = vFn(idx);
        const b = enc.encode(`w${String(idx)}`);
        parts.push(b);
        totalBytes += b.length;
      }
      const bytes = new Uint8Array(totalBytes);
      const offsets = new Int32Array(len + 1);
      let pos = 0;
      for (let i = 0; i < len; i++) {
        offsets[i] = pos;
        const p = parts[i];
        if (p) {
          bytes.set(p, pos);
          pos += p.length;
        }
      }
      offsets[len] = pos;
      return {
        length: len,
        selection: null,
        columns: [
          {
            form: "flat",
            type: INT,
            length: len,
            validity: null,
            data: { layout: "i32", values: g },
          },
          {
            form: "flat",
            type: INT,
            length: len,
            validity: null,
            data: { layout: "i32", values: v },
          },
          {
            form: "flat",
            type: TEXT,
            length: len,
            validity: null,
            data: { layout: "varlen", offsets, bytes },
          },
        ],
      };
    };

    // 1. `shouldSwitchToGroupedRows` includes `GroupedRows.sortBytes()` + `#heldArrays`:
    //    for 200k reversed rows with text payload at an 18 MiB room budget, `GroupedRows` peak
    //    (~14.4 MiB) exceeds 72% of 18 MiB (~13.0 MiB), so it must NOT switch into a sort that
    //    would fail at finish(). With 64 MiB room it switches cleanly.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "item3-cost",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const topK = new GroupedTopK(types, [0], ascOrder, 100, "row_number", grant);
      try {
        for (let off = 0; off < 8_192; off += 2048) {
          expect(
            topK.add(
              mkTextBatch(
                off,
                2048,
                (i) => i % 500,
                (i) => 1_000_000 - i,
              ),
            ),
          ).toBe(true);
        }
        expect(topK.shouldSwitchToGroupedRows(15 << 20, 200_000)).toBe(false);
        expect(topK.shouldSwitchToGroupedRows(64 << 20, 200_000)).toBe(true);
      } finally {
        topK.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 2. When `GroupedRows.sortJob()` is refused at `finish()` and `groups * k * 4 <= rows * 3`,
    //    `WindowOperator.finish()` returns to `GroupedTopK` and emits exact rows with zero spill
    //    and zero full-sort fallback rows.
    {
      const intTypes: PhysicalType[] = [INT, INT, INT];
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "item3-finish-return",
        minimumBytes: windowMinimumBytes(intTypes),
        spillable: true,
      });
      const out: Array<[number, number, number]> = [];
      const sink: Operator = {
        push: (batch) => {
          const c0 = batch.columns[0];
          const c1 = batch.columns[1];
          const c3 = batch.columns[3];
          if (c0?.form !== "flat" || c1?.form !== "flat" || c3?.form !== "flat") {
            throw new Error("expected flat output vectors");
          }
          const gv = (c0.data as { layout: "i32"; values: Int32Array }).values;
          const kv = (c1.data as { layout: "i32"; values: Int32Array }).values;
          const rv = (
            c3.data as {
              layout: "int64";
              values:
                { repr: "safe"; values: Float64Array } | { repr: "int64"; values: BigInt64Array };
            }
          ).values;
          const n = batch.selection?.count ?? batch.length;
          for (let i = 0; i < n; i++) {
            const row = batch.selection ? (batch.selection.rows[i] ?? 0) : i;
            const r = rv.repr === "safe" ? (rv.values[row] ?? 0) : Number(rv.values[row] ?? 0n);
            out.push([gv[row] ?? 0, kv[row] ?? 0, r]);
          }
          return "ready";
        },
        ready: () => Promise.resolve(),
        finish: () => undefined,
        abort: () => undefined,
      };
      // Force GroupedRows to switch on reversed k=20, then refuse GroupedRows.sortJob() at finish().
      const sortSpy = vi
        .spyOn(GroupedRows.prototype, "sortJob")
        // eslint-disable-next-line require-yield -- simulates grant refusal of sort arrays at finish()
        .mockImplementation(function* () {
          return null;
        });
      try {
        const op = new WindowOperator(
          {
            topK: 20,
            types: intTypes,
            partitionBy: [0],
            orderBy: ascOrder,
            functions: [{ fn: "row_number", arg: null, frame: null, type: BIG }],
            roomBytes: 64 << 20,
            estimatedRows: 40_000,
          },
          {
            grant,
            spill: new MemorySpillService(),
            queryId: 1,
            signal: new AbortController().signal,
          },
          sink,
        );
        for (let off = 0; off < 40_000; off += 2048) {
          const len = Math.min(2048, 40_000 - off);
          const g = new Int32Array(len);
          const k = new Int32Array(len);
          const id = new Int32Array(len);
          for (let i = 0; i < len; i++) {
            const idx = off + i;
            g[i] = idx % 100;
            k[i] = 100_000 - idx;
            id[i] = idx;
          }
          const b: Batch = {
            length: len,
            selection: null,
            columns: [
              {
                form: "flat",
                type: INT,
                length: len,
                validity: null,
                data: { layout: "i32", values: g },
              },
              {
                form: "flat",
                type: INT,
                length: len,
                validity: null,
                data: { layout: "i32", values: k },
              },
              {
                form: "flat",
                type: INT,
                length: len,
                validity: null,
                data: { layout: "i32", values: id },
              },
            ],
          };
          if (op.push(b) === "blocked") await op.ready();
        }
        await op.finish();
        await op.closed;
        expect(sortSpy).toHaveBeenCalledTimes(1);
        expect(out.length).toBe(100 * 20);
        expect(op.profile.spilledBytes).toBe(0);
        expect(op.profile.groupedFallbacks).toBe(0);
      } finally {
        sortSpy.mockRestore();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 3. `liveRowIdsByChunkJob(slice, true)` charges its temporary `ids`/`gids`/`offsets` arrays
    //    on `topK.chargedBytes` and releases them cleanly via `release()` and on abort.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "item3-charge-ids",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const topK = new GroupedTopK(types, [0], ascOrder, 20, "row_number", grant);
      try {
        for (let off = 0; off < 25_000; off += 2048) {
          expect(
            topK.add(
              mkTextBatch(
                off,
                Math.min(2048, 25_000 - off),
                (i) => i % 1_000,
                (i) => (i * 48271) % 1_000_003,
              ),
            ),
          ).toBe(true);
        }
        const before = topK.chargedBytes;
        const lists = await runSliced(
          topK.liveRowIdsByChunkJob(new Slice(0), true),
          new Slice(0),
          () => undefined,
        );
        expect(topK.chargedBytes).toBeGreaterThan(before);
        lists.release();
        expect(topK.chargedBytes).toBe(before);

        // Aborting mid-scatter releases the list charge in `finally`.
        let ticks = 0;
        await expect(
          runSliced(topK.liveRowIdsByChunkJob(new Slice(0), true), new Slice(0), () => {
            if (++ticks === 2) throw new Error("abort liveRowIds");
          }),
        ).rejects.toThrow("abort liveRowIds");
        expect(topK.chargedBytes).toBe(before);
      } finally {
        topK.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }
  });

  it("tightens buffered thresholds mid-batch, detects rising-then-falling past 32k, and kills speed/yield mutants (Items 4-8)", async () => {
    const intTypes: PhysicalType[] = [INT, INT, INT];
    const ascOrder: SortColumn[] = [
      { column: 1, direction: "asc", nulls: "last", collation: null },
    ];
    const mkIntBatch = (
      offset: number,
      len: number,
      gFn: (i: number) => number,
      vFn: (i: number) => number,
    ): Batch => {
      const g = new Int32Array(len);
      const v = new Int32Array(len);
      const id = new Int32Array(len);
      for (let i = 0; i < len; i++) {
        const idx = offset + i;
        g[i] = gFn(idx);
        v[i] = vFn(idx);
        id[i] = idx;
      }
      return {
        length: len,
        selection: null,
        columns: [
          {
            form: "flat",
            type: INT,
            length: len,
            validity: null,
            data: { layout: "i32", values: g },
          },
          {
            form: "flat",
            type: INT,
            length: len,
            validity: null,
            data: { layout: "i32", values: v },
          },
          {
            form: "flat",
            type: INT,
            length: len,
            validity: null,
            data: { layout: "i32", values: id },
          },
        ],
      };
    };

    // 1. Item 4: single-group buffered batch (k=300) tightens threshold mid-batch and rejects
    //    most of the 2,048 rows before storing them, with exact atomic rollback on refusal.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "item4-grouped",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const topK = new GroupedTopK(intTypes, [0], ascOrder, 300, "row_number", grant);
      try {
        expect(
          topK.add(
            mkIntBatch(
              0,
              2048,
              () => 0,
              (i) => (i * 48271) % 1_000_003,
            ),
          ),
        ).toBe(true);
        // Without mid-batch `#tightenBatchThreshold`, all 2,048 rows would be stored (rejected === 0).
        expect(topK.rejected).toBeGreaterThanOrEqual(800);
        expect(topK.liveRows).toBe(300);
      } finally {
        topK.close();
        grant.close();
      }

      // Refusal after `#tightenBatchThreshold` updated `gs.thresh*` must roll back cleanly.
      let allocs = 0;
      let held = 0;
      let failAfter = Number.POSITIVE_INFINITY;
      const charge = {
        allocate: (b: number) => {
          allocs++;
          if (allocs > failAfter) return false;
          held += b;
          return true;
        },
        free: (b: number) => {
          held -= b;
        },
      };
      const tk = new GroupedTopK(intTypes, [0], ascOrder, 300, "row_number", charge);
      try {
        // Seed 40 rows (group not yet full); next 2,048-row batch tightens threshold at row 300,
        // then fails store.append when the next chunk allocation is refused.
        expect(
          tk.add(
            mkIntBatch(
              0,
              40,
              () => 0,
              (i) => 10_000 + i,
            ),
          ),
        ).toBe(true);
        failAfter = allocs; // fail on next store allocation (or reserveKeys growth)
        const refused = tk.add(
          mkIntBatch(
            100,
            2048,
            () => 0,
            (i) => (i * 48271) % 1_000_003,
          ),
        );
        expect(refused).toBe(false);
        expect(tk.rowsIn).toBe(40);
        expect(tk.liveRows).toBe(40);
        failAfter = Number.POSITIVE_INFINITY;
        // Adding a larger value > 10_040 must NOT be falsely rejected by a stale rolled-back threshold.
        expect(
          tk.add(
            mkIntBatch(
              3000,
              40,
              () => 0,
              (i) => 20_000 + i,
            ),
          ),
        ).toBe(true);
        expect(tk.liveRows).toBe(80);
      } finally {
        tk.close();
      }
      expect(held).toBe(0);
    }

    // 2. Item 5 + Item 8 mutant 1 (arrival-order sample removed / 32k gate restored):
    //    rising for first 40,000 rows then falling for 10,000 rows across 500 groups (k=100,
    //    dense_rank, 0 evictions) must stay false during rising and flip to true after falling.
    {
      const gov = new Governor(128 << 20);
      const grant = await gov.admit({
        label: "item5-risefall",
        minimumBytes: 64 << 20,
        spillable: false,
      });
      const riseFall = new GroupedTopK(intTypes, [0], ascOrder, 100, "dense_rank", grant);
      const shuffled = new GroupedTopK(intTypes, [0], ascOrder, 100, "dense_rank", grant);
      try {
        for (let off = 0; off < 40_000; off += 2048) {
          const len = Math.min(2048, 40_000 - off);
          expect(
            riseFall.add(
              mkIntBatch(
                off,
                len,
                (i) => i % 500,
                (i) => i,
              ),
            ),
          ).toBe(true);
          expect(
            shuffled.add(
              mkIntBatch(
                off,
                len,
                (i) => i % 500,
                (i) => (i * 48271) % 1_000_003,
              ),
            ),
          ).toBe(true);
        }
        expect(riseFall.shouldSwitchToGroupedRows(64 << 20, 200_000)).toBe(false);
        for (let off = 40_000; off < 49_152; off += 2048) {
          const len = Math.min(2048, 49_152 - off);
          expect(
            riseFall.add(
              mkIntBatch(
                off,
                len,
                (i) => i % 500,
                (i) => 1_000_000 - i,
              ),
            ),
          ).toBe(true);
          expect(
            shuffled.add(
              mkIntBatch(
                off,
                len,
                (i) => i % 500,
                (i) => (i * 48271) % 1_000_003,
              ),
            ),
          ).toBe(true);
        }
        expect(riseFall.evicted).toBe(0);
        expect(riseFall.shouldSwitchToGroupedRows(64 << 20, 200_000)).toBe(true);
        expect(shuffled.shouldSwitchToGroupedRows(64 << 20, 200_000)).toBe(false);
      } finally {
        riseFall.close();
        shuffled.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 3. Item 6 & 7: 20,000 groups with k=1 out of 100k estimated rows stays in GroupedTopK
    //    (no hallucinated 4x group multiplier).
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "item7-lateral-groups",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const tk = new GroupedTopK(intTypes, [0], ascOrder, 1, "row_number", grant);
      try {
        for (let off = 0; off < 20_000; off += 2048) {
          expect(
            tk.add(
              mkIntBatch(
                off,
                Math.min(2048, 20_000 - off),
                (i) => i,
                (i) => (i * 48271) % 1_000_003,
              ),
            ),
          ).toBe(true);
        }
        expect(tk.shouldSwitchToGroupedRows(64 << 20, 100_000)).toBe(false);
      } finally {
        tk.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 4. Item 8 mutant 2 (per-group buffer cap `65_536 / groups` removed):
    //    with 8,192 groups and k=300, `effectiveBufCap` drops from 64 to 8, so adding 10 better
    //    rows to a full group flushes and evicts immediately (whereas uncapped 64 evicts 0).
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "item8-bufcap",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const tk = new GroupedTopK(intTypes, [0], ascOrder, 300, "row_number", grant);
      try {
        for (let off = 0; off < 8_192; off += 2048) {
          expect(
            tk.add(
              mkIntBatch(
                off,
                2048,
                (i) => i,
                (i) => 10_000 + i,
              ),
            ),
          ).toBe(true);
        }
        expect(
          tk.add(
            mkIntBatch(
              10_000,
              299,
              () => 0,
              (i) => 10_000 + i,
            ),
          ),
        ).toBe(true);
        expect(tk.evicted).toBe(0);
        // Add 10 better rows to group 0: 10 >= effectiveBufCap (8) -> flushes and evicts 10.
        expect(
          tk.add(
            mkIntBatch(
              20_000,
              10,
              () => 0,
              (i) => i,
            ),
          ),
        ).toBe(true);
        expect(tk.evicted).toBe(10);
      } finally {
        tk.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 5. Item 8 mutant 3 (rank flush limit `sLen >>> 2` removed):
    //    with 2,000 tied rows in rank() <= 300 (`sLen = 2,000 > 2*300`, `limit = 500`),
    //    300 better rows (`>= k = 300`, so a premature flush would evict all 2,000 tied rows)
    //    must stay deferred (`300 < 500`), then 250 more trigger flush and evict all 2,000 rows.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "item8-rank-limit",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const tk = new GroupedTopK(intTypes, [], ascOrder, 300, "rank", grant);
      try {
        expect(
          tk.add(
            mkIntBatch(
              0,
              2_000,
              () => 0,
              () => 5,
            ),
          ),
        ).toBe(true);
        expect(tk.liveRows).toBe(2_000);
        expect(
          tk.add(
            mkIntBatch(
              2_000,
              300,
              () => 0,
              () => 4,
            ),
          ),
        ).toBe(true);
        expect(tk.evicted).toBe(0);
        expect(tk.hasPendingFlushes).toBe(false);
        expect(
          tk.add(
            mkIntBatch(
              3_000,
              250,
              () => 0,
              () => 4,
            ),
          ),
        ).toBe(true);
        if (tk.hasPendingFlushes) {
          const gen = tk.flushPendingJob(new Slice(Number.POSITIVE_INFINITY));
          while (!gen.next().done) {
            // drain deferred flush
          }
        }
        expect(tk.evicted).toBe(2_000);
        expect(tk.liveRows).toBe(550);
      } finally {
        tk.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 6. Item 8 mutant 4 (`#flushAllPendingJob(slice)` yield removed):
    //    30 wide-NUMERIC groups with 90 partial rows each (< k=300, so unflushed during `add`)
    //    must yield >= 15 times inside `planEmitJob(new Slice(0))` via `#flushAllPendingJob`.
    {
      const decTypes: PhysicalType[] = [
        INT,
        { kind: "decimal", precision: null, scale: null },
        INT,
      ];
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "item8-flush-yield",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const tk = new GroupedTopK(decTypes, [0], ascOrder, 300, "row_number", grant);
      try {
        const groups = 30;
        const rows = 90 * groups;
        for (let off = 0; off < rows; off += 2048) {
          const len = Math.min(2048, rows - off);
          const g = new Int32Array(len);
          const id = new Int32Array(len);
          const coeffs = new Array<bigint>(len);
          const scales = new Uint16Array(len);
          const specials = new Uint8Array(len);
          for (let i = 0; i < len; i++) {
            const idx = off + i;
            g[i] = idx % groups;
            id[i] = idx;
            coeffs[i] = BigInt(100_000 - idx) * 100_000_000_000_000_000n;
            scales[i] = 2;
          }
          expect(
            tk.add({
              length: len,
              selection: null,
              columns: [
                {
                  form: "flat",
                  type: INT,
                  length: len,
                  validity: null,
                  data: { layout: "i32", values: g },
                },
                {
                  form: "flat",
                  type: { kind: "decimal", precision: null, scale: null },
                  length: len,
                  validity: null,
                  data: {
                    layout: "decimal",
                    scale: null,
                    scales,
                    specials,
                    coefficients: { repr: "wide", values: coeffs },
                  },
                },
                {
                  form: "flat",
                  type: INT,
                  length: len,
                  validity: null,
                  data: { layout: "i32", values: id },
                },
              ],
            }),
          ).toBe(true);
        }
        const gen = tk.planEmitJob(new Slice(0));
        let yields = 0;
        let plan = null;
        for (;;) {
          const step = gen.next();
          if (step.done) {
            plan = step.value;
            break;
          }
          yields++;
        }
        expect(yields).toBeGreaterThanOrEqual(15);
        expect(plan?.totalOut).toBe(rows);
      } finally {
        tk.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 7. Fix B: `dense_rank` stays on the inline peer-link path even for `k > 256` (no buffered
    //    flushes), switches early on multi-group random large `k` when inline shifts project above
    //    a flat radix sort, and stays bounded on rising input where shifts are zero.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "fix-b-dense-inline-shifts",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const randDense = new GroupedTopK(intTypes, [0], ascOrder, 1_000, "dense_rank", grant);
      const riseDense = new GroupedTopK(intTypes, [0], ascOrder, 1_000, "dense_rank", grant);
      try {
        let randSwitched = false;
        let riseSwitched = false;
        for (let off = 0; off < 16_384; off += 2048) {
          expect(
            randDense.add(
              mkIntBatch(
                off,
                2048,
                (i) => i % 10,
                (i) => (i * 48271) % 1_000_003,
              ),
            ),
          ).toBe(true);
          expect(
            riseDense.add(
              mkIntBatch(
                off,
                2048,
                (i) => i % 10,
                (i) => i,
              ),
            ),
          ).toBe(true);
          expect(randDense.hasPendingFlushes).toBe(false);
          if (randDense.shouldSwitchToGroupedRows(64 << 20, 200_000)) randSwitched = true;
          if (riseDense.shouldSwitchToGroupedRows(64 << 20, 200_000)) riseSwitched = true;
        }
        expect(randSwitched).toBe(true);
        expect(riseSwitched).toBe(false);
      } finally {
        randDense.close();
        riseDense.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 8. Fix C: sequential grouped arrival (`g = i / 1000`) with high retention (`k = 500`)
    //    switches early once groups grow past `k`, while selective `k = 100` stays bounded.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "fix-c-grouped-retention",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const highKeep = new GroupedTopK(intTypes, [0], ascOrder, 500, "row_number", grant);
      const lowKeep = new GroupedTopK(intTypes, [0], ascOrder, 100, "row_number", grant);
      try {
        let highSwitchedAt = -1;
        let lowSwitched = false;
        for (let off = 0; off < 16_384; off += 2048) {
          const batch = mkIntBatch(
            off,
            2048,
            (i) => Math.floor(i / 1_000),
            (i) => (i * 48271) % 1_000_003,
          );
          expect(highKeep.add(batch)).toBe(true);
          expect(lowKeep.add(batch)).toBe(true);
          if (highSwitchedAt < 0 && highKeep.shouldSwitchToGroupedRows(64 << 20, 200_000)) {
            highSwitchedAt = highKeep.rowsIn;
          }
          if (lowKeep.shouldSwitchToGroupedRows(64 << 20, 200_000)) lowSwitched = true;
        }
        expect(highSwitchedAt).toBeGreaterThan(0);
        expect(highSwitchedAt).toBeLessThanOrEqual(8_192);
        expect(lowSwitched).toBe(false);
      } finally {
        highKeep.close();
        lowKeep.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 9. Arrival-order anti-sorted sampling: a negative-drift LCG (`i % 100`, `(i*48271)%1000003`)
    //    wraps every ~6 rows (~83% downward) and must NOT false-trigger the falling switch at k=17
    //    or k=100, while strictly falling input at k=100 still switches early.
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "fix-c-sawtooth-vs-falling",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const lcg17 = new GroupedTopK(intTypes, [0], ascOrder, 17, "row_number", grant);
      const lcg100 = new GroupedTopK(intTypes, [0], ascOrder, 100, "row_number", grant);
      const falling100 = new GroupedTopK(intTypes, [0], ascOrder, 100, "row_number", grant);
      try {
        let lcg17Switched = false;
        let lcg100Switched = false;
        let fallingSwitched = false;
        for (let off = 0; off < 16_384; off += 2048) {
          const lcgBatch = mkIntBatch(
            off,
            2048,
            (i) => i % 100,
            (i) => (i * 48271) % 1_000_003,
          );
          const fallBatch = mkIntBatch(
            off,
            2048,
            (i) => i % 100,
            (i) => 1_000_000 - i,
          );
          expect(lcg17.add(lcgBatch)).toBe(true);
          expect(lcg100.add(lcgBatch)).toBe(true);
          expect(falling100.add(fallBatch)).toBe(true);
          if (lcg17.shouldSwitchToGroupedRows(64 << 20, 200_000)) lcg17Switched = true;
          if (lcg100.shouldSwitchToGroupedRows(64 << 20, 200_000)) lcg100Switched = true;
          if (falling100.shouldSwitchToGroupedRows(64 << 20, 200_000)) fallingSwitched = true;
        }
        expect(lcg17Switched).toBe(false);
        expect(lcg100Switched).toBe(false);
        expect(fallingSwitched).toBe(true);
      } finally {
        lcg17.close();
        lcg100.close();
        falling100.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }

    // 10. Mostly-rejected stream whose rare accepted rows strictly improve must stay in
    //     GroupedTopK (kills `recentRejected * 4 < recentRows` guard removal).
    {
      const gov = new Governor(64 << 20);
      const grant = await gov.admit({
        label: "fix-c-reject-guard",
        minimumBytes: 32 << 20,
        spillable: false,
      });
      const sparseImprove = new GroupedTopK(intTypes, [0], ascOrder, 32, "row_number", grant);
      try {
        // Fill 32 groups with keys 50_000..50_031, then send 80% worse keys (> 50_031, rejected)
        // interleaved with 20% strictly improving keys (49_999 down to 0).
        expect(
          sparseImprove.add(
            mkIntBatch(
              0,
              1_024,
              (i) => i % 32,
              (i) => 50_000 + Math.floor(i / 32),
            ),
          ),
        ).toBe(true);
        for (let off = 1_024; off < 8_192; off += 2048) {
          expect(
            sparseImprove.add(
              mkIntBatch(
                off,
                Math.min(2048, 8_192 - off),
                (i) => i % 32,
                (i) => (Math.floor(i / 32) % 5 === 0 ? 49_999 - i : 100_000 + i),
              ),
            ),
          ).toBe(true);
        }
        expect(sparseImprove.shouldSwitchToGroupedRows(64 << 20, 200_000)).toBe(false);
      } finally {
        sparseImprove.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }
  });
});
