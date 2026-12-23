/**
 * Range joins: a sorted index over a hash join's build rows, for ON conditions that bound a build
 * value by a probe value (`o.at >= d.day AND o.at < d.day + INTERVAL '1 day'`).
 *
 * A hash join compares every probe row with every build row of its key: every row at all when the
 * condition has no equality. The index sorts each key's rows by one build operand, so a binary
 * search finds a probe row's candidates and the work follows the matches, not the pairs.
 *
 * ## Shape
 * `ir/join-range.ts` picks the sort key, a build operand, and its bounds. A key bounded on both
 * sides leaves one run of rows between them. A key bounded on one side only may take a second
 * operand (`day <= at AND day + 1 > at`, the build side holding both ends): the running extreme of
 * that operand over the sorted rows bounds the run's other end.
 *
 * ## Correctness
 * The index only narrows: it may offer rows the condition refuses, never miss one it accepts.
 * `locate` says whether a batch's runs are exactly the condition; when not, the join evaluates the
 * whole residual over the pairs. Values compare as doubles. A value that does not convert exactly
 * (a wide integer or NUMERIC, NaN, an infinity) makes its comparisons non-strict and the runs
 * inexact: rounding to double keeps order, so nothing is missed. NULL matches nothing.
 *
 * An operand that fails (an overflow, a lazy subquery) stops the index, not the query: PostgreSQL
 * may never evaluate it, so the pair-by-pair residual decides.
 */
import type { ScalarExpr } from "../ir/ir.js";
import { joinRangeShape, operandColumns, type RangeCmp } from "../ir/join-range.js";
import { decimalToFloat, safeDecimalToFloat } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import {
  BATCH_ROWS,
  coefficientAt,
  scaleAt,
  type Batch,
  type Selection,
  type Vector,
  type VectorData,
} from "../vector/vector.js";
import { flatOf, validAt } from "./kernels/vectors.js";
import { SLICE_ROWS, type Slice, type SlicedJob } from "./slices.js";

/** One side's operand, evaluated over a batch of that side's columns. */
export type RangeOperand = (
  column: (index: number) => Vector,
  length: number,
  selection: Selection | null,
) => Vector;

interface RangeBound {
  /** `build cmp probe`. */
  readonly cmp: RangeCmp;
  readonly probe: RangeOperand;
}

export interface JoinRange {
  /** The sort key, over the build columns. */
  readonly key: RangeOperand;
  readonly bounds: readonly RangeBound[];
  /** A bound on another build operand, when the key is bounded on one side only. */
  readonly other: (RangeBound & { readonly build: RangeOperand }) | null;
  /** These bounds are every conjunct of the condition. */
  readonly whole: boolean;
  /** Only the pairs at one end of the key matter (`JoinRel.nearest`, ir.ts), or null: all do. */
  readonly nearest: NearestRows | null;
}

export interface NearestRows {
  readonly end: "lowest" | "highest";
  readonly rows: number;
}

/** One side's `expr`, over probe ++ build columns, as an operand over that side's own columns. */
export function compileOperand(
  expr: ScalarExpr,
  left: number,
  compile: (expr: ScalarExpr) => {
    evaluate(batch: Batch, selection: Selection | null): Vector;
  },
): RangeOperand {
  const compiled = compile(expr);
  const indexes = operandColumns(expr);
  const columns: Vector[] = [];
  return (column, length, selection) => {
    for (const index of indexes) columns[index] = column(index < left ? index : index - left);
    return compiled.evaluate({ length, columns, selection }, selection);
  };
}

/** The range form of a join condition over probe ++ build columns, its operands compiled, or null. */
export function joinRangeOf(
  condition: ScalarExpr,
  left: number,
  compile: (expr: ScalarExpr) => {
    evaluate(batch: Batch, selection: Selection | null): Vector;
  },
  nearest: NearestRows | null = null,
): JoinRange | null {
  const shape = joinRangeShape(condition, left);
  if (shape === null) return null;
  const operand = (expr: ScalarExpr): RangeOperand => compileOperand(expr, left, compile);
  const { other } = shape;
  return {
    key: operand(shape.key),
    bounds: shape.bounds.map(({ cmp, probe }) => ({ cmp, probe: operand(probe) })),
    other:
      other === null
        ? null
        : { cmp: other.cmp, probe: operand(other.probe), build: operand(other.build) },
    whole: shape.whole,
    nearest,
  };
}

const MOST_EXACT = Number.MAX_SAFE_INTEGER;
/** Every decimal of at most 15 significant digits is a different double, in the same order. */
const EXACT_DIGITS = 1e15;
const EXACT_BIG = 10n ** 15n;
/** Set by `numberAt` when the double does not stand for exactly the value. */
const ROUNDED = { value: false };

/** A decimal's double from a safe coefficient. */
function numberOfDecimal(c: number, scale: number): number {
  if (Math.abs(c) >= EXACT_DIGITS || scale > 22) ROUNDED.value = true;
  return safeDecimalToFloat(c, scale);
}

/** Slot `s` as a double: order is kept, and `ROUNDED` says when two values might share one. */
function numberAt(data: VectorData, s: number): number {
  switch (data.layout) {
    case "i32":
      return data.values[s] ?? 0;
    case "f32":
    case "f64": {
      const value = data.values[s] ?? 0;
      if (Number.isFinite(value)) return value + 0;
      ROUNDED.value = true;
      // NaN sorts above every number: it takes infinity's place there.
      return value === -Infinity ? -Infinity : Infinity;
    }
    case "int64": {
      if (data.values.repr === "safe") return (data.values.values[s] ?? 0) + 0;
      const value = Number(data.values.values[s] ?? 0n);
      if (Math.abs(value) > MOST_EXACT) ROUNDED.value = true;
      return value;
    }
    case "decimal": {
      const special = data.specials?.[s] ?? 0;
      if (special !== 0) {
        ROUNDED.value = true;
        return special === 3 ? -Infinity : Infinity;
      }
      const scale = scaleAt(data, s);
      if (data.coefficients.repr === "safe")
        return numberOfDecimal(data.coefficients.values[s] ?? 0, scale);
      const c = coefficientAt(data, s);
      if (c < EXACT_BIG && c > -EXACT_BIG) return numberOfDecimal(Number(c), scale);
      ROUNDED.value = true;
      return decimalToFloat(c, scale);
    }
    default:
      throw new TypeError(`A range join cannot order ${data.layout} values`);
  }
}

/**
 * Writes `count` values of `vector` (rows `rows[k]`, or `k`) at `out[at + k]`, NaN for NULL.
 * True when some value was rounded.
 */
export function decode(
  vector: Vector,
  rows: ArrayLike<number> | null,
  count: number,
  out: Float64Array,
  at: number,
): boolean {
  ROUNDED.value = false;
  const flat = flatOf(vector);
  const data = flat.data;
  if (vector.form === "flat" && rows === null) {
    const values =
      data.layout === "i32"
        ? data.values
        : data.layout === "int64" && data.values.repr === "safe"
          ? data.values.values
          : null;
    if (values !== null) {
      for (let k = 0; k < count; k++) out[at + k] = (values[k] ?? 0) + 0;
      if (vector.validity !== null)
        for (let k = 0; k < count; k++) if (!validAt(vector.validity, k)) out[at + k] = NaN;
      return false;
    }
  }
  const outer = vector.form === "dictionary" ? vector.validity : null;
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] ?? 0);
    const s =
      vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] ?? 0);
    out[at + k] = validAt(outer, row) && validAt(flat.validity, s) ? numberAt(data, s) : NaN;
  }
  return ROUNDED.value;
}

/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */

/** First position in `[lo, hi)` of ascending `values` holding `x` or more (`above`: more). */
function ascending(
  values: Float64Array,
  lo: number,
  hi: number,
  x: number,
  above: boolean,
): number {
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    const value = values[mid] as number;
    if (above ? value <= x : value < x) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/** First position in `[lo, hi)` of descending `values` holding less than `x` (`orEqual`: or `x`). */
function descending(
  values: Float64Array,
  lo: number,
  hi: number,
  x: number,
  orEqual: boolean,
): number {
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    const value = values[mid] as number;
    if (orEqual ? value > x : value >= x) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

const DIGIT_BITS = 11;
const DIGITS = 1 << DIGIT_BITS;
/** (word, shift) of each 11-bit digit of a double, least significant first (little-endian). */
const PASSES: ReadonlyArray<readonly [number, number]> = [
  [0, 0],
  [0, 11],
  [0, 22],
  [1, 0],
  [1, 11],
  [1, 22],
];

/**
 * Sorts `values` (no NaN, no −0) ascending with their `rows`, stably, by radix. Returns the pair
 * of arrays that holds the result: the inputs or the spare pair.
 */
function* sortPairs(
  values: Float64Array<ArrayBuffer>,
  rows: Int32Array<ArrayBuffer>,
  spareValues: Float64Array<ArrayBuffer>,
  spareRows: Int32Array<ArrayBuffer>,
  slice: Slice,
): SlicedJob<readonly [Float64Array<ArrayBuffer>, Int32Array<ArrayBuffer>]> {
  const n = values.length;
  let sorted = true;
  for (let i = 1; i < n && sorted; i++) sorted = (values[i - 1] as number) <= (values[i] as number);
  if (sorted) return [values, rows];
  // Bits that sort as unsigned words: flip the sign of a positive, everything of a negative.
  const flip = (words: Uint32Array, from: number, to: number, back: boolean): void => {
    for (let i = from; i < to; i++) {
      const high = words[2 * i + 1] as number;
      const negative = back ? high >>> 31 === 0 : high >>> 31 === 1;
      words[2 * i] = negative ? ~(words[2 * i] as number) : (words[2 * i] as number);
      words[2 * i + 1] = negative ? ~high : high ^ 0x8000_0000;
    }
  };
  let words = new Uint32Array(values.buffer, values.byteOffset, 2 * n);
  const counts = PASSES.map(() => new Int32Array(DIGITS));
  for (let from = 0; from < n; from += SLICE_ROWS) {
    const to = Math.min(n, from + SLICE_ROWS);
    flip(words, from, to, false);
    PASSES.forEach(([word, shift], p) => {
      const count = counts[p] as Int32Array;
      for (let i = from; i < to; i++) {
        const digit = ((words[2 * i + word] as number) >>> shift) & (DIGITS - 1);
        count[digit] = (count[digit] as number) + 1;
      }
    });
    if (slice.due()) yield;
  }
  let source = values;
  let ids = rows;
  let target = spareValues;
  let targetIds = spareRows;
  let targetWords = new Uint32Array(target.buffer, target.byteOffset, 2 * n);
  for (const [p, [word, shift]] of PASSES.entries()) {
    const count = counts[p] as Int32Array;
    const only = ((words[word] as number) >>> shift) & (DIGITS - 1);
    if (count[only] === n) continue;
    let sum = 0;
    for (let d = 0; d < DIGITS; d++) {
      const size = count[d] as number;
      count[d] = sum;
      sum += size;
    }
    for (let from = 0; from < n; from += SLICE_ROWS) {
      const to = Math.min(n, from + SLICE_ROWS);
      for (let i = from; i < to; i++) {
        const digit = ((words[2 * i + word] as number) >>> shift) & (DIGITS - 1);
        const slot = count[digit] as number;
        count[digit] = slot + 1;
        targetWords[2 * slot] = words[2 * i] as number;
        targetWords[2 * slot + 1] = words[2 * i + 1] as number;
        targetIds[slot] = ids[i] as number;
      }
      if (slice.due()) yield;
    }
    [source, target] = [target, source];
    [ids, targetIds] = [targetIds, ids];
    [words, targetWords] = [targetWords, words];
  }
  for (let from = 0; from < n; from += SLICE_ROWS) {
    flip(words, from, Math.min(n, from + SLICE_ROWS), true);
    if (slice.due()) yield;
  }
  return [source, ids];
}

/** The build rows an index reads: a chained join table over a column store. */
export interface RangeBuild {
  readonly rows: number;
  /** Next row of the same key + 1, or 0. */
  readonly next: Int32Array;
  readonly chunkRows: number;
  readonly chunkCount: number;
  chunkVector(column: number, chunk: number): Vector;
}

/** Test observation of index builds and searches; null in production. */
let observer: ((event: "built" | "exact" | "narrowed", range: JoinRange) => void) | null = null;

/** Test-only: reports each index built and each batch searched, until reset with null. */
export function observeRangeJoins(next: typeof observer): void {
  observer = next;
}

/** Bytes of the two run arrays and the operand scratch `locate` writes. */
const LOCATE_BYTES = BATCH_ROWS * (4 + 4 + 8);

/**
 * The sorted index of one join table. `rows[from[k] … to[k])` are the candidates of probe key `k`
 * after `locate`.
 */
export class RangeIndex {
  /** Build rows, each key's run sorted by the key operand. */
  readonly rows: Int32Array;
  readonly from = new Int32Array(BATCH_ROWS);
  readonly to = new Int32Array(BATCH_ROWS);
  readonly #operand = new Float64Array(BATCH_ROWS);
  /** The run `run` put in build order, and a bit per build row to do so. */
  readonly #ordered: Int32Array | null;
  readonly #marks: Int32Array | null;

  private constructor(
    readonly range: JoinRange,
    /** `start[h] … start[h + 1]`: the run of the key whose chain begins at build row `h`. */
    readonly start: Int32Array,
    readonly values: Float64Array,
    rows: Int32Array,
    /** The running extreme of the other operand (negated for an upper bound on it). */
    readonly extreme: Float64Array | null,
    readonly keyRounded: boolean,
    readonly otherRounded: boolean,
    /** The extreme is the operand itself: a run's other end is exact. */
    readonly monotone: boolean,
    readonly bytes: number,
    oldestFirst: boolean,
  ) {
    this.rows = rows;
    this.#ordered = oldestFirst ? new Int32Array(rows.length) : null;
    this.#marks = oldestFirst ? new Int32Array((start.length + 31) >>> 5) : null;
  }

  /**
   * The build rows of key `k`'s run where the join visits them: `at` is where they start in `rows`.
   * With `oldestFirst` they are in build order, and stay until the next call.
   */
  run(k: number): { readonly rows: Int32Array; readonly at: number } {
    const lo = this.from[k] as number;
    const size = (this.to[k] as number) - lo;
    const ordered = this.#ordered;
    const marks = this.#marks;
    if (ordered === null || marks === null || size < 2) return { rows: this.rows, at: lo };
    if (8 * size < marks.length) {
      ordered.set(this.rows.subarray(lo, lo + size));
      ordered.subarray(0, size).sort();
      return { rows: ordered, at: 0 };
    }
    for (let i = lo; i < lo + size; i++) {
      const row = this.rows[i] as number;
      marks[row >>> 5] = (marks[row >>> 5] as number) | (1 << (row & 31));
    }
    for (let word = 0, n = 0; n < size; word++) {
      let bits = marks[word] as number;
      marks[word] = 0;
      for (; bits !== 0; bits &= bits - 1) ordered[n++] = 32 * word + 31 - Math.clz32(bits & -bits);
    }
    return { rows: ordered, at: 0 };
  }

  /**
   * Builds the index in slices; null when the charge refuses its bytes. The caller frees `bytes`.
   * With `oldestFirst` a run's rows are visited in build order (`run`).
   */
  static *buildJob(
    range: JoinRange,
    build: RangeBuild,
    charge: ByteCharge,
    slice: Slice,
    oldestFirst = false,
  ): SlicedJob<RangeIndex | null> {
    const { rows, next } = build;
    const extremeBytes = range.other === null ? 0 : 8 * rows;
    const orderBytes = oldestFirst ? 4 * rows + 4 * ((rows + 32) >>> 5) : 0;
    const kept = LOCATE_BYTES + 4 * (rows + 1) + 12 * rows + extremeBytes + orderBytes;
    // Operands by row, the radix's spare pair, each row's chain and a cursor per chain.
    const working = 8 * rows + extremeBytes + 12 * rows + 8 * rows;
    if (!charge.allocate(kept + working)) return null;
    let held = kept + working;
    try {
      const key = new Float64Array(rows);
      const other = range.other === null ? null : new Float64Array(rows);
      let keyRounded = false;
      let otherRounded = false;
      for (let chunk = 0; chunk < build.chunkCount; chunk++) {
        const at = chunk * build.chunkRows;
        const count = Math.min(build.chunkRows, rows - at);
        const column = (c: number): Vector => build.chunkVector(c, chunk);
        if (decode(range.key(column, count, null), null, count, key, at)) keyRounded = true;
        if (range.other !== null && other !== null) {
          if (decode(range.other.build(column, count, null), null, count, other, at))
            otherRounded = true;
          // A NULL operand matches nothing.
          for (let i = at; i < at + count; i++)
            if ((other[i] as number) !== (other[i] as number)) key[i] = NaN;
        }
        if (slice.due()) yield;
      }
      let values = new Float64Array(rows);
      let ids = new Int32Array(rows);
      let n = 0;
      for (let row = 0; row < rows; row++) {
        const value = key[row] as number;
        values[n] = value;
        ids[n] = row;
        n += value === value ? 1 : 0;
      }
      if (slice.due()) yield;
      values = values.subarray(0, n);
      ids = ids.subarray(0, n);
      const spare = new Float64Array(n);
      const spareIds = new Int32Array(n);
      [values, ids] = yield* sortPairs(values, ids, spare, spareIds, slice);
      // Each row's chain (its first row), then each chain's run of the sorted rows.
      const start = new Int32Array(rows + 1);
      const chainOf = new Int32Array(rows).fill(-1);
      for (let row = 0; row < rows; row++) {
        const link = next[row] as number;
        if (link !== 0) chainOf[link - 1] = -2;
      }
      if (slice.due()) yield;
      const cursor = new Int32Array(rows);
      let chains = 0;
      let at = 0;
      for (let row = 0, work = 0; row < rows; row++) {
        start[row] = at;
        if (chainOf[row] !== -1) continue;
        chains++;
        cursor[row] = at;
        for (let link = row + 1; link !== 0; link = next[link - 1] as number) {
          chainOf[link - 1] = row;
          const value = key[link - 1] as number;
          at += value === value ? 1 : 0;
          if ((++work & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
        }
      }
      start[rows] = at;
      if (at !== n) return null;
      if (chains > 1) {
        const sortedValues = values === spare ? new Float64Array(n) : spare;
        const sortedIds = ids === spareIds ? new Int32Array(n) : spareIds;
        for (let i = 0; i < n; i++) {
          const row = ids[i] as number;
          const chain = chainOf[row] as number;
          const slot = cursor[chain] as number;
          cursor[chain] = slot + 1;
          sortedValues[slot] = values[i] as number;
          sortedIds[slot] = row;
          if ((i & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
        }
        values = sortedValues;
        ids = sortedIds;
      }
      let extreme: Float64Array | null = null;
      let monotone = true;
      if (range.other !== null && other !== null) {
        extreme = new Float64Array(n);
        const sign = upperOnly(range.other.cmp) ? -1 : 1;
        // Runs of an upper-bounded key begin at the chain's start: the extreme runs forward.
        const forward = upperOnly((range.bounds[0] as RangeBound).cmp);
        for (let i = 0; i < n; i++) {
          const slot = forward ? i : n - 1 - i;
          const row = ids[slot] as number;
          const value = sign * (other[row] as number);
          const chain = chainOf[row] as number;
          const first = forward
            ? slot === (start[chain] as number)
            : slot === (start[chain + 1] as number) - 1;
          const before = first ? -Infinity : (extreme[forward ? slot - 1 : slot + 1] as number);
          if (before > value) monotone = false;
          extreme[slot] = before > value ? before : value;
          if ((i & (SLICE_ROWS - 1)) === 0 && slice.due()) yield;
        }
      }
      held -= kept;
      observer?.("built", range);
      return new RangeIndex(
        range,
        start,
        values,
        ids,
        extreme,
        keyRounded,
        otherRounded,
        monotone,
        kept,
        oldestFirst,
      );
    } finally {
      charge.free(held);
    }
  }

  /**
   * Finds the run of each probe key `k` from `first` to `count`: `heads[k]` is its first build
   * row + 1, or 0. True when the runs hold exactly the pairs the condition accepts.
   */
  locate(
    batch: Batch,
    selection: Selection | null,
    heads: Int32Array,
    first: number,
    count: number,
  ): boolean {
    const { start, values, extreme, from, to } = this;
    const operand = this.#operand;
    const rows = selection === null ? null : selection.rows;
    const column = (c: number): Vector => batch.columns[c] as Vector;
    const read = (probe: RangeOperand): boolean =>
      decode(probe(column, batch.length, selection), rows, count, operand, 0);
    let exact = this.range.whole && this.monotone;
    for (let k = first; k < count; k++) {
      const head = heads[k] as number;
      from[k] = head === 0 ? 0 : (start[head - 1] as number);
      to[k] = head === 0 ? 0 : (start[head] as number);
    }
    for (const { cmp, probe } of this.range.bounds) {
      const rounded = read(probe) || this.keyRounded;
      if (rounded) exact = false;
      const lower = cmp === ">" || cmp === ">=" || cmp === "=";
      const upper = cmp === "<" || cmp === "<=" || cmp === "=";
      const above = cmp === ">" && !rounded;
      const through = cmp !== "<" || rounded;
      for (let k = first; k < count; k++) {
        const lo = from[k] as number;
        const hi = to[k] as number;
        if (lo >= hi) continue;
        const x = operand[k] as number;
        if (x !== x) {
          to[k] = lo;
          continue;
        }
        const begin = lower ? ascending(values, lo, hi, x, above) : lo;
        from[k] = begin;
        if (upper) to[k] = ascending(values, begin, hi, x, through);
      }
    }
    const other = this.range.other;
    if (other !== null && extreme !== null) {
      const rounded = read(other.probe) || this.otherRounded;
      if (rounded) exact = false;
      const sign = upperOnly(other.cmp) ? -1 : 1;
      const strict = (other.cmp === "<" || other.cmp === ">") && !rounded;
      const forward = upperOnly((this.range.bounds[0] as RangeBound).cmp);
      // An equality keeps its lower side here; the residual checks the rest.
      if (other.cmp === "=") exact = false;
      for (let k = first; k < count; k++) {
        const lo = from[k] as number;
        const hi = to[k] as number;
        if (lo >= hi) continue;
        const x = sign * (operand[k] as number);
        if (x !== x) to[k] = lo;
        else if (forward) from[k] = ascending(extreme, lo, hi, x, strict);
        else to[k] = descending(extreme, lo, hi, x, strict);
      }
    }
    // Only an exact run's ends are the condition's: the residual may refuse a narrowed run's.
    if (exact && this.range.nearest !== null) this.#keepEnds(this.range.nearest, first, count);
    observer?.(exact ? "exact" : "narrowed", this.range);
    return exact;
  }

  /** Cuts each run to the rows at one end, and those that tie with the last of them. */
  #keepEnds({ end, rows }: NearestRows, first: number, count: number): void {
    const { values, from, to } = this;
    for (let k = first; k < count; k++) {
      const lo = from[k] as number;
      const hi = to[k] as number;
      if (hi - lo <= rows) continue;
      if (end === "lowest") {
        let cut = lo + rows;
        while (cut < hi && (values[cut] as number) === (values[cut - 1] as number)) cut++;
        to[k] = cut;
      } else {
        let cut = hi - rows;
        while (cut > lo && (values[cut - 1] as number) === (values[cut] as number)) cut--;
        from[k] = cut;
      }
    }
  }
}

function upperOnly(cmp: RangeCmp): boolean {
  return cmp === "<" || cmp === "<=";
}
/* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
