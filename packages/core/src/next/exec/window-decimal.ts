/** Exact NUMERIC frame summaries. Only the final frame, not its partial sums, is a SQL value. */
import { bigintBytes } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import { setInt128 } from "../vector/int128.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { FlatVector } from "../vector/vector.js";
import type { DecimalResult } from "./kernels/decimal-div.js";
import { numericDivide } from "./kernels/decimal-div.js";
import { checkNumericRange, coefficientAt, pow10, scaleAt, specialAt } from "./kernels/numeric.js";
import type { Slice, SlicedJob } from "./slices.js";
import { WindowOwner, type WindowPage } from "./window-owner.js";

export type DecimalWindowKind = "sum" | "avg" | "min" | "max";

export function isDecimalWindow(fn: string, argKind: string | undefined): fn is DecimalWindowKind {
  return argKind === "decimal" && (fn === "sum" || fn === "avg" || fn === "min" || fn === "max");
}

/** A numeric sum uses the maximum scale of the surviving finite values, even if they cancel. */
interface Total extends DecimalResult {
  readonly finite: number;
}

type DecimalSummary = DecimalResult | Total | null;

function decimalWindowInput(
  kind: DecimalWindowKind,
  vector: FlatVector,
  row: number,
): DecimalSummary {
  if (vector.validity !== null && ((vector.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0)
    return null;
  const data = vector.data;
  if (data.layout !== "decimal") throw new TypeError("A decimal window needs a numeric argument");
  const special = specialAt(data, row);
  const coefficient = special === 0 ? coefficientAt(data, row) : 0n;
  const scale = special === 0 ? scaleAt(data, row) : 0;
  return kind === "min" || kind === "max"
    ? { coefficient, scale, special }
    : { coefficient, scale, special, finite: special === 0 ? 1 : 0 };
}

/** PostgreSQL orders numeric specials as −Infinity < finite < +Infinity < NaN. */
const specialOrder = [0, 2, 1, -1];

/** Merge two consecutive slices in frame order. Equal extrema keep the later value's scale. */
function mergeDecimalWindow(
  kind: DecimalWindowKind,
  left: DecimalSummary,
  right: DecimalSummary,
): DecimalSummary {
  if (left === null) return right;
  if (right === null) return left;
  const scale = Math.max(left.scale, right.scale);
  if (kind === "min" || kind === "max") {
    const x =
      left.special !== 0 || right.special !== 0
        ? (specialOrder[left.special] ?? 0)
        : align(left, scale);
    const y =
      left.special !== 0 || right.special !== 0
        ? (specialOrder[right.special] ?? 0)
        : align(right, scale);
    return (kind === "min" ? x < y : x > y) ? left : right;
  }
  const a = left as Total;
  const b = right as Total;
  const special =
    a.special === 0 || a.special === b.special ? b.special : b.special === 0 ? a.special : 1;
  return {
    coefficient: special === 0 ? align(a, scale) + align(b, scale) : 0n,
    scale,
    special,
    finite: a.finite + b.finite,
  };
}

function align(value: DecimalResult, scale: number): bigint {
  return value.scale === scale || value.coefficient === 0n
    ? value.coefficient
    : value.coefficient * pow10(scale - value.scale);
}

function finishDecimalWindow(
  kind: DecimalWindowKind,
  summary: DecimalSummary,
): DecimalResult | null {
  if (summary?.special !== 0) return summary;
  // numeric_avg materializes its finite numerator as NUMERIC before numeric_div.
  if (
    (kind === "sum" || kind === "avg") &&
    BigInt.asIntN(128, summary.coefficient) !== summary.coefficient
  )
    checkNumericRange(summary.coefficient, summary.scale);
  if (kind === "avg") {
    const result = numericDivide(
      0,
      summary.coefficient,
      summary.scale,
      0,
      BigInt((summary as Total).finite),
      0,
    );
    if (BigInt.asIntN(128, result.coefficient) !== result.coefficient)
      checkNumericRange(result.coefficient, result.scale);
    return result;
  }
  return summary;
}

/** Resident input is kept for the partition; streamed input exposes only its owner. */
export type DecimalChunk =
  | { readonly start: number; readonly vector: FlatVector }
  | { readonly start: number; readonly page: WindowPage; readonly column: number };

function decimalChunkVector(source: DecimalChunk): FlatVector {
  if ("vector" in source) return source.vector;
  const vector = source.page.columns[source.column];
  if (vector === undefined) throw new RangeError("Missing numeric window argument");
  return vector;
}

const LEAF_ROWS = 16;
const CACHE_BYTES = 32 * 1024;
const UPPER_NODES = 128;
const SCALE_ENTRY_BYTES = 64;

/** Add entering values and subtract leaving values. The scale multiset tracks the frame, not the
 * running coefficient: cancellation or removal of its last high-scale value can shrink it. */
class MovingTotal {
  readonly #scales = new Map<number, WindowOwner<{ count: number }>>();
  readonly #specials = [0, 0, 0, 0];
  readonly #coefficient: WindowOwner<bigint>;
  #scale = 0;
  #finite = 0;
  constructor(readonly charge: ByteCharge) {
    this.#coefficient = new WindowOwner(0n, charge, 0);
  }

  change(value: DecimalResult, direction: 1 | -1): boolean {
    const special = value.special;
    if (special !== 0) {
      this.#specials[special] = (this.#specials[special] ?? 0) + direction;
      return true;
    }
    const entry = this.#scales.get(value.scale);
    const held = entry?.value;
    if (held == null) {
      if (!this.charge.allocate(SCALE_ENTRY_BYTES)) return false;
      this.#scales.set(
        value.scale,
        new WindowOwner({ count: direction }, this.charge, SCALE_ENTRY_BYTES),
      );
    } else if ((held.count += direction) === 0) {
      this.#scales.delete(value.scale);
      entry?.release();
    }
    this.#finite += direction;
    const scale = Math.max(this.#scale, value.scale);
    const coefficient = this.#coefficient.value ?? 0n;
    const left =
      this.#scale === scale || coefficient === 0n
        ? coefficient
        : coefficient * pow10(scale - this.#scale);
    const right = align(value, scale);
    if (!this.#replace(direction === 1 ? left + right : left - right)) return false;
    this.#scale = scale;
    return true;
  }

  result(): Total | null {
    const pos = (this.#specials[2] ?? 0) > 0;
    const neg = (this.#specials[3] ?? 0) > 0;
    if ((this.#specials[1] ?? 0) > 0 || (pos && neg))
      return { special: 1, coefficient: 0n, scale: 0, finite: 0 };
    if (pos || neg) return { special: pos ? 2 : 3, coefficient: 0n, scale: 0, finite: 0 };
    if (this.#finite === 0) return null;
    if (!this.#scales.has(this.#scale)) {
      let scale = 0;
      for (const present of this.#scales.keys()) scale = Math.max(scale, present);
      // The division is exact: all remaining terms are integral at `scale`.
      this.#replace((this.#coefficient.value ?? 0n) / pow10(this.#scale - scale));
      this.#scale = scale;
    }
    return {
      special: 0,
      coefficient: this.#coefficient.value ?? 0n,
      scale: this.#scale,
      finite: this.#finite,
    };
  }

  #replace(coefficient: bigint): boolean {
    const bytes = coefficient === 0n ? 0 : bigintBytes(coefficient);
    const delta = bytes - this.#coefficient.byteLength;
    if (delta > 0 && !this.charge.allocate(delta)) return false;
    this.#coefficient.replaceScalar(coefficient, bytes);
    return true;
  }

  close(): void {
    for (const entry of this.#scales.values()) entry.release();
    this.#scales.clear();
    this.#coefficient.release();
  }
}

/**
 * A bounded memo of aligned intervals. Adjacent frames share the interior summaries; only the
 * edges cut through a leaf. A streamed source rereads a cold leaf from spill instead of keeping
 * every row spanned by a suffix or an exclusion. Combining disjoint intervals also gets the
 * surviving scale and specials without trying to subtract them from a global maximum or flag.
 */
export class DecimalFrame {
  // Keep large summaries separate: scanning a cold half of the partition must not evict
  // the other half's root on every row. The lower cache follows the moving endpoints.
  readonly #cache = [
    new Map<number, WindowOwner<{ summary: DecimalSummary; bytes: number }>>(),
    new Map<number, WindowOwner<{ summary: DecimalSummary; bytes: number }>>(),
  ] as const;
  readonly #bytes: [number, number] = [0, 0];
  readonly #size: number;
  #moving: MovingTotal | null;
  readonly #previous = [0, 0, 0, 0, 0, 0];
  #previousCount = 0;
  constructor(
    readonly kind: DecimalWindowKind,
    readonly rows: number,
    readonly charge: ByteCharge,
    readonly slice: Slice,
    readonly chunk: (at: number) => SlicedJob<DecimalChunk> | DecimalChunk,
  ) {
    this.#size = 2 ** Math.ceil(Math.log2(Math.max(1, rows)));
    this.#moving = kind === "sum" || kind === "avg" ? new MovingTotal(charge) : null;
  }

  close(): void {
    this.#moving?.close();
    this.#moving = null;
    for (const level of [0, 1] as const) {
      for (const entry of this.#cache[level].values()) entry.release();
      this.#cache[level].clear();
      this.#bytes[level] = 0;
    }
  }

  *evaluate(ranges: ArrayLike<number>, count: number): SlicedJob<DecimalResult | null> {
    if (this.#moving !== null) {
      const kept = yield* this.#transition(this.#previous, this.#previousCount, ranges, count, -1);
      if (
        kept &&
        (yield* this.#transition(ranges, count, this.#previous, this.#previousCount, 1))
      ) {
        for (let i = 0; i < 2 * count; i++) this.#previous[i] = ranges[i] ?? 0;
        this.#previousCount = count;
        return finishDecimalWindow(this.kind, this.#moving.result());
      }
      // The scale multiset may not fit a tight grant. The bounded summary reader needs no
      // partition-sized state; cache entries it cannot afford are simply not retained.
      this.#moving.close();
      this.#moving = null;
    }
    let total: DecimalSummary = null;
    for (let i = 0; i < count; i++) {
      const from = ranges[2 * i] ?? 0;
      const to = Math.min(this.rows, (ranges[2 * i + 1] ?? -1) + 1);
      if (from < to)
        total = mergeDecimalWindow(
          this.kind,
          total,
          yield* this.#visit(1, 0, this.#size, from, to),
        );
    }
    return finishDecimalWindow(this.kind, total);
  }

  /** Applies only `ranges − skip`, where both lists are ordered, disjoint frame fragments. */
  *#transition(
    ranges: ArrayLike<number>,
    count: number,
    skip: ArrayLike<number>,
    skipCount: number,
    direction: 1 | -1,
  ): SlicedJob<boolean> {
    for (let i = 0; i < count; i++) {
      let row = ranges[2 * i] ?? 0;
      const end = Math.min(this.rows, (ranges[2 * i + 1] ?? -1) + 1);
      for (let j = 0; j <= skipCount && row < end; j++) {
        const stop = j === skipCount ? end : Math.min(end, skip[2 * j] ?? 0);
        while (row < stop) {
          const chunk = this.chunk(row);
          const source = "start" in chunk ? chunk : yield* chunk;
          row = this.#applyChunk(source, row, Math.min(stop, row + 128), direction);
          if (row < 0) return false;
          if (this.slice.due()) yield;
        }
        if (j < skipCount) row = Math.max(row, (skip[2 * j + 1] ?? -1) + 1);
      }
    }
    return true;
  }

  // A streamed page's view never leaves this synchronous call or crosses a yield.
  #applyChunk(source: DecimalChunk, row: number, end: number, direction: 1 | -1): number {
    const vector = decimalChunkVector(source);
    const start = source.start;
    const stop = Math.min(end, start + vector.length);
    for (; row < stop; row++) {
      const value = decimalWindowInput(this.kind, vector, row - start);
      if (value !== null && !this.#moving?.change(value, direction)) return -1;
    }
    return row;
  }

  *#visit(
    node: number,
    left: number,
    right: number,
    from: number,
    to: number,
  ): SlicedJob<DecimalSummary> {
    const whole = from <= left && Math.min(this.rows, right) <= to;
    const level = node < UPPER_NODES ? 0 : 1;
    if (whole) {
      const cache = this.#cache[level];
      const cached = cache.get(node);
      if (cached !== undefined) {
        cache.delete(node);
        cache.set(node, cached);
        return cached.value?.summary ?? null;
      }
    }
    let summary: DecimalSummary = null;
    if (right - left <= LEAF_ROWS) {
      const end = Math.min(right, to);
      for (let row = Math.max(left, from); row < end;) {
        const chunk = this.chunk(row);
        const source = "start" in chunk ? chunk : yield* chunk;
        const stop = Math.min(
          end,
          source.start + ("vector" in source ? source.vector.length : source.page.rows),
        );
        summary = this.#summarizeChunk(source, row, stop, summary);
        row = stop;
        if (this.slice.due()) yield;
      }
    } else {
      const mid = (left + right) / 2;
      if (from < mid) summary = yield* this.#visit(2 * node, left, mid, from, to);
      if (to > mid)
        summary = mergeDecimalWindow(
          this.kind,
          summary,
          yield* this.#visit(2 * node + 1, mid, right, from, to),
        );
    }
    if (whole) this.#remember(level, node, summary);
    return summary;
  }

  #summarizeChunk(
    source: DecimalChunk,
    row: number,
    stop: number,
    summary: DecimalSummary,
  ): DecimalSummary {
    const vector = decimalChunkVector(source);
    const start = source.start;
    for (; row < stop; row++)
      summary = mergeDecimalWindow(
        this.kind,
        summary,
        decimalWindowInput(this.kind, vector, row - start),
      );
    return summary;
  }

  #remember(level: 0 | 1, node: number, summary: DecimalSummary): void {
    const bytes = 144 + (summary === null ? 0 : bigintBytes(summary.coefficient));
    if (bytes > CACHE_BYTES) return;
    const cache = this.#cache[level];
    while (this.#bytes[level] + bytes > CACHE_BYTES) {
      const oldest = cache.entries().next().value;
      if (oldest === undefined) break;
      cache.delete(oldest[0]);
      this.#bytes[level] -= oldest[1].value?.bytes ?? 0;
      oldest[1].release();
    }
    if (this.charge.allocate(bytes)) {
      cache.set(node, new WindowOwner({ bytes, summary }, this.charge, bytes));
      this.#bytes[level] += bytes;
    }
  }
}

/** Register a result vector's buffers through downstream backpressure. Use the smallest exact tier. */
export function decimalWindowVector(
  owner: Pick<WindowOwner<object>, "own" | "ownArray">,
  type: PhysicalType,
  values: ReadonlyArray<DecimalResult | null>,
  length: number,
  at = 0,
): FlatVector {
  const validity = new Uint32Array((length + 31) >>> 5);
  const scales = new Uint16Array(length);
  const specials = new Uint8Array(length);
  const big = new Array<bigint>(length).fill(0n);
  let tier = 0;
  for (let row = 0; row < length; row++) {
    const value = values[at + row];
    if (value == null) continue;
    validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    scales[row] = value.scale;
    specials[row] = value.special;
    const c = (big[row] = value.coefficient);
    if (c > 9007199254740991n || c < -9007199254740991n)
      tier = Math.max(tier, BigInt.asIntN(64, c) === c ? 1 : BigInt.asIntN(128, c) === c ? 2 : 3);
  }
  const coefficients =
    tier === 0
      ? { repr: "safe" as const, values: Float64Array.from(big, Number) }
      : tier === 1
        ? { repr: "int64" as const, values: BigInt64Array.from(big) }
        : tier === 2
          ? { repr: "int128" as const, limbs: new Uint32Array(4 * length) }
          : { repr: "wide" as const, values: big };
  owner.own(validity, scales, specials);
  if (coefficients.repr === "int128") {
    for (let i = 0; i < length; i++) setInt128(coefficients.limbs, i, big[i] ?? 0n);
    owner.own(coefficients.limbs);
  } else if (coefficients.repr === "wide") owner.ownArray(coefficients.values);
  else owner.own(coefficients.values);
  return {
    type,
    form: "flat",
    length,
    validity,
    data: { layout: "decimal", scale: null, scales, specials, coefficients },
  };
}
