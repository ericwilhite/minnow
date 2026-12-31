/**
 * Aggregate accumulators: struct-of-arrays state indexed by group id (no object per group).
 *
 * ## Contract (`Accumulator`)
 * - `grow(groups)` makes room for groups 0 … groups − 1 (new groups start empty), charged first.
 * - `update(vector, gids, rows, count, scalar)` adds the active rows `rows[0 … count)` of `vector`
 *   (null for COUNT(*)) to groups `gids[row]`; `scalar` means every group id is 0 (no GROUP BY),
 *   which enables dense batch loops. NULL inputs are ignored, as SQL aggregates do.
 * - `emit(from, count)` returns the results of groups [from, from + count) as a new flat vector of
 *   the aggregate's result type: NULL for SUM/AVG/MIN/MAX/BOOL_* over no value, 0 for COUNT.
 *
 * ## Exactness
 * - Integer and NUMERIC sums keep an f64 part within ±2^52 per group plus a 128-bit limb carry
 *   (limbs.ts): every addition is exact, and the per-row check is a predictable branch taken only
 *   when the f64 part would leave its range. A carry overflow moves ±2^128 into an exact BigInt
 *   offset for the group (`ExactSums`), so sums of any size are exact like PostgreSQL's; BigInts
 *   appear only at those overflows, for inputs already wider than 128 bits, at emit per group,
 *   and for a NUMERIC alignment past 128 bits.
 * - The fused scalar NUMERIC SUM: when the input's stored-coefficient precision is ≤ 12
 *   (declared precision plus any negative-scale expansion; |coefficient| < 10^12, so one batch
 *   of 2,048 values sums below 2^51 exactly) and the batch is in the safe
 *   tier with one scale, a batch is summed with four independent accumulators and no per-row
 *   check, then folded into the state once.
 * - NUMERIC SUM's display scale is the largest input scale of the group (PostgreSQL); a group that
 *   meets a larger scale is rescaled once. NaN absorbs; +∞ and −∞ together give NaN.
 * - Float sums are IEEE sums in input order (PostgreSQL's float8pl / float4pl, REAL rounded after
 *   each addition), starting from −0 so SUM(−0) is −0; an infinite sum of two finite operands is
 *   22003, row by row as float8pl checks it (a later ±∞ in the same group does not hide it).
 * - MIN / MAX: a tie takes the newer value, as PostgreSQL's transition functions do, so the
 *   result's display (1.5 or 1.50, 0 or −0) matches.
 * - AVG of integers and NUMERIC is NUMERIC: exact sum / count with PostgreSQL's division scale.
 *   AVG of floats is float64.
 */
import type { PhysicalType } from "../../types.js";
import { layoutOf } from "../../types.js";
import {
  groupAggregateCoefficient,
  type GroupAggregateRecord,
} from "../../page/group-aggregate.js";
import { MAX_SAFE as IMPORTED_MAX_SAFE } from "../../vector/int64.js";
import { enumRank, enumRankOrNone } from "../../keys/key-encoding.js";
import { compareBytes } from "../../vector/varlen.js";
import type { ByteCharge } from "../../vector/varlen.js";
import {
  BATCH_ROWS as IMPORTED_BATCH_ROWS,
  type FlatVector,
  type Int64Values,
  type Selection,
  type Validity,
  type Vector,
} from "../../vector/vector.js";
import { CardinalityError, NumericOutOfRangeError, UnsupportedPlanError } from "../errors.js";
import type { VarianceFn } from "../../ir/ir.js";
import { integerAverages, numericDivide } from "../kernels/decimal-div.js";
import { notALabel } from "../kernels/enum.js";
import {
  SCRATCH,
  addTo,
  compare as compareLimbs,
  fitsInt64,
  int64Words,
  scaleUp,
  setInt64,
  setBigInt,
  setNumber,
  storeInt64,
  toBigInt,
} from "../kernels/limbs.js";
import {
  POW10,
  checkNumericRange,
  coefficientAt,
  scaleAt,
  specialAt,
  type DecimalData,
} from "../kernels/numeric.js";
import { IDENTITY as IMPORTED_IDENTITY, flatOf } from "../kernels/vectors.js";
import { float8Variance } from "../window-float.js";
import { Charged, grownCapacity } from "./groups.js";
import { bigintBytes } from "../../memory/governor.js";
import { GroupValues } from "./values.js";
import { arrayGrowth, copiedPayloadBytes } from "./growth.js";
import type { StateRow, StateReader } from "./state-row.js";
import type { RankColumn } from "./group-top-n.js";

import {
  PageEncoding as IMPORTED_PageEncoding,
  type PageEntry,
  type EncodedPageCheck,
  type EncodedPageKernel,
} from "../../page/consume.js";
import { ValueTag as IMPORTED_ValueTag } from "../../page/format.js";

const MAX_SAFE = IMPORTED_MAX_SAFE;
const BATCH_ROWS = IMPORTED_BATCH_ROWS;
const IDENTITY = IMPORTED_IDENTITY;
const PageEncoding = IMPORTED_PageEncoding;
const ValueTag = IMPORTED_ValueTag;
import { countPageRows } from "./page-count.js";
import {
  sumDec64For8Page,
  sumDec64For16Page,
  sumDec64For32Page,
  sumDeltaDec64Page,
} from "./page-decimal.js";
import { sumPlainF64Page, sumConstantF64Page } from "./page-float.js";
import {
  sumScaledF640Page,
  sumScaledF648Page,
  sumScaledF6416Page,
  sumScaledF6432Page,
} from "./page-scaled.js";
import {
  sumI32PlainPage,
  sumI328Page,
  sumI3216Page,
  sumI3232Page,
  sumDeltaI320Page,
  sumDeltaI328Page,
  sumDeltaI3216Page,
  sumDeltaI3232Page,
} from "./page-int32.js";

export interface Accumulator {
  readonly type: PhysicalType;
  /** Metadata-only eligibility; no transition or allocation. The returned prebuilt callback
   * borrows one validated page synchronously for at most BATCH_ROWS demanded positions and
   * updates already-admitted scalar state. A larger selection window retains those steps.
   * A supplied pageCheck must also succeed before any argument transitions.
   * Missing support keeps the complete unconsumed logical step on the decoded route.
   */
  pageKernel?(type: PhysicalType, entry: PageEntry): EncodedPageKernel<Accumulator> | null;
  /** Optional raw-header eligibility, checked for the entire step before transition. */
  readonly pageCheck?: EncodedPageCheck;
  /** COUNT(*) only: transition by selected row count, without reading a value. */
  addPageRows?(count: number): void;
  /** COUNT(x) scalar count-only transition (e.g. page kernel or ScalarByteDistinct). */
  addNonNullPageRows?(count: number): void;
  /** Preflight a validated MAGS1 group summary before any transition occurs. */
  acceptsGroupSummary?(record: GroupAggregateRecord): boolean;
  /** Fold a validated MAGS1 group summary into scalar group 0. */
  addGroupSummary?(record: GroupAggregateRecord): void;
  grow(groups: number): void;
  /** New buffer/variable-state allocation peak before the next batch. */
  growthBytes?(
    groups: number,
    vector: Vector | null,
    rows: number,
    selection?: Selection | null,
    tight?: boolean,
  ): number;
  update(
    vector: Vector | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void;
  emit(from: number, count: number): FlatVector;
  /** Emits selected group ids in one batch (used by GroupTopN winner emission). */
  emitAt?(ids: Int32Array): FlatVector;
  /** Direct read-only ranking view for zero-allocation GroupTopN. */
  rankColumn?(): RankColumn | null;
  /** An upper bound of the bytes `emit(from, count)` allocates (charged before emitting). */
  outputBytes(from: number, count: number): number;
  /**
   * Accumulators whose emit does expensive work per group (AVG over NUMERIC: an exact division
   * each) prepare it under a deadline: returns how many groups from `from` (≤ `count`) are ready,
   * at least one. `emit(from, k)` for k up to that is then cheap.
   */
  prepare?(from: number, count: number, expired: () => boolean): number;
  close(): void;
  /** Exact fields only; restore targets a fresh slot before any continuation rows. */
  save?(group: number, row: StateRow): void;
  restore?(group: number, row: StateReader): void;
  /**
   * One state serving a SUM and an AVG of the same argument (aggregate.ts shares it): the sum
   * (`average` false) or the average, as a vector of `type`. Exact sums only (NUMERIC, integers);
   * float SUM and AVG differ in their identity (−0 / 0) and overflow rules, so they never share.
   */
  emitAs?(average: boolean, type: PhysicalType, from: number, count: number): FlatVector;
  /**
   * The fused scalar pass (aggregate.ts): this batch's values as one Float64Array when it can be
   * summed exactly in one loop with other columns (dense rows, no NULL, the state's one scale,
   * |value| < 2^53 / 2,048), else null. A non-null result commits the batch to `addFused`.
   */
  fusedValues?(vector: Vector, rows: Uint16Array, count: number): Float64Array | null;
  /** Adds `count` values whose exact total is `total` (after `fusedValues`). */
  addFused?(total: number, count: number): void;
  /** Internal PG transition diagnostics; AVG only. */
  floatTransition?(group: number): readonly [number, number, number];
}

/** The f64 part of an exact sum stays within ±LIMIT so every addition of a value ≤ LIMIT is exact. */
const LIMIT = 2 ** 52;

/** How a batch's rows map to the values' flat slots. */
interface Reader {
  readonly flat: FlatVector;
  /** 1 flat, 0 constant. */
  readonly stride: number;
  /** Dictionary codes, or null. */
  readonly codes: Int32Array | null;
  readonly validity: Validity | null;
  /** A constant NULL: the batch adds nothing. */
  readonly empty: boolean;
}

function readerOf(vector: Vector): Reader {
  if (vector.form === "constant") {
    const validity = vector.value.validity;
    const empty = validity !== null && ((validity[0] ?? 0) & 1) === 0;
    return { flat: vector.value, stride: 0, codes: null, validity: null, empty };
  }
  return {
    flat: flatOf(vector),
    stride: 1,
    codes: vector.form === "dictionary" ? vector.codes : null,
    validity: vector.validity,
    empty: false,
  };
}

function slotAt(reader: Reader, row: number): number {
  return reader.codes !== null ? (reader.codes[row] ?? 0) : row * reader.stride;
}

/**
 * Row-indexed f64 scratch: one batch's number values converted by `rowValues`. Module-level and
 * used only within one synchronous `update` (16 KiB, not charged per operator): never live
 * across a suspension point.
 */
const ROW_VALUES = new Float64Array(BATCH_ROWS);

/**
 * The batch's number values (int32, float32, float64, safe int64 or safe decimal coefficients)
 * as one Float64Array indexed by row: the vector's own array when it is flat f64, else converted
 * into `ROW_VALUES` (exactly: every source fits f64). Keeps the accumulator loops monomorphic —
 * one loop that reads Int32Array and Float64Array elements runs several times slower.
 */
function rowValues(
  values: Float64Array | Float32Array | Int32Array,
  reader: Reader,
  length: number,
): Float64Array {
  if (reader.codes === null && reader.stride === 1) {
    if (values instanceof Float64Array) return values;
    ROW_VALUES.set(values.subarray(0, length));
    return ROW_VALUES;
  }
  if (reader.codes === null) ROW_VALUES.fill(values[0] ?? 0, 0, length);
  else {
    const codes = reader.codes;
    for (let r = 0; r < length; r++) ROW_VALUES[r] = values[codes[r] ?? 0] ?? 0;
  }
  return ROW_VALUES;
}

function validAt(validity: Validity | null, row: number): boolean {
  return validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
}

/** Uniform scale of a decimal batch: `data.scale`, slot 0 for a constant, or a shared per-slot scale. */
function batchUniformScale(
  reader: Reader,
  data: DecimalData,
  rows: Uint16Array,
  count: number,
): number | null {
  if (data.scale !== null) return data.scale;
  if (reader.stride === 0) return data.scales?.[0] ?? 0;
  const scales = data.scales;
  if (scales === null || reader.codes !== null || count === 0) return null;
  const validity = reader.validity;
  if (validity === null) {
    if (rows === IDENTITY) {
      const s0 = scales[0] ?? 0;
      for (let i = 1; i < count; i++) {
        if (scales[i] !== s0) return null;
      }
      return s0;
    }
    const s0 = scales[rows[0] ?? 0] ?? 0;
    for (let k = 1; k < count; k++) {
      if (scales[rows[k] ?? 0] !== s0) return null;
    }
    return s0;
  }
  let s0 = -1;
  for (let k = 0; k < count; k++) {
    const i = rows === IDENTITY ? k : (rows[k] ?? 0);
    if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) continue;
    const s = scales[i] ?? 0;
    if (s0 < 0) s0 = s;
    else if (s !== s0) return null;
  }
  return s0 < 0 ? null : s0;
}

/** Validity of `present[from … from + count)` (1: has a value); null when every one has. */
/** Bytes of a validity bitmap for `count` slots. */
const validityBytes = (count: number): number => 4 * ((count + 31) >>> 5);

function validityFrom(present: Uint8Array, from: number, count: number): Validity | null {
  if (count === 0) return null;
  if (!present.subarray(from, from + count).includes(0)) return null;
  const validity = new Uint32Array((count + 31) >>> 5);
  for (let k = 0; k < count; k++)
    if (present[from + k] !== 0) validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
  return validity;
}

function validityFromCounts(counts: Float64Array, from: number, count: number): Validity | null {
  let any = false;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  for (let k = 0; k < count; k++) {
    if ((counts[from + k] as number) <= 0) {
      any = true;
      break;
    }
  }
  if (!any) return null;
  const validity = new Uint32Array((count + 31) >>> 5);
  for (let k = 0; k < count; k++)
    if ((counts[from + k] as number) > 0)
      validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return validity;
}

// ---------------------------------------------------------------------------------------------
// COUNT(*), COUNT(x)

class CountAccumulator implements Accumulator {
  // Ordinary int64/decimal/interval decoding rechecks demanded safe-f64 slots unless the
  // header proves the bound. COUNT cannot bypass that corruption law by reading only bits.
  static readonly #checkPage: EncodedPageCheck = (view) =>
    view.allNull || !view.safe || view.boundSafe;
  readonly pageCheck: EncodedPageCheck = CountAccumulator.#checkPage;
  static readonly #page: EncodedPageKernel<Accumulator> = (
    state,
    view,
    entry,
    _type,
    _dictionary,
    rows,
    from,
    to,
  ) => {
    const count = state as CountAccumulator;
    count.#counts[0] =
      (count.#counts[0] ?? 0) + countPageRows(view, entry.firstRow, rows, from, to);
    return undefined;
  };
  pageKernel(_type: PhysicalType, entry: PageEntry): EncodedPageKernel<Accumulator> | null {
    // Do not change the existing out-of-line payload demand in this first piece.
    return this.star || entry.largeRegion !== undefined ? null : CountAccumulator.#page;
  }
  addNonNullPageRows(count: number): void {
    this.#counts[0] = (this.#counts[0] ?? 0) + count;
  }
  addPageRows(count: number): void {
    if (!this.star) throw new TypeError("Only COUNT(*) accepts a row count");
    this.#counts[0] = (this.#counts[0] ?? 0) + count;
  }
  acceptsGroupSummary(): boolean {
    return !this.star;
  }
  addGroupSummary(record: GroupAggregateRecord): void {
    if (this.star) throw new TypeError("COUNT(*) uses row count, not column summary");
    this.#counts[0] = (this.#counts[0] ?? 0) + record.nonNullCount;
  }
  save(group: number, row: StateRow): void {
    row.number(this.#counts[group] ?? 0);
  }
  restore(group: number, row: StateReader): void {
    this.grow(group + 1);
    this.#counts[group] = row.number();
  }

  growthBytes(groups: number): number {
    return arrayGrowth(this.#counts.length, groups, 8);
  }

  readonly #memory: Charged;
  #counts: Float64Array = new Float64Array(0);
  constructor(
    readonly type: PhysicalType,
    readonly star: boolean,
    charge: ByteCharge,
  ) {
    this.#memory = new Charged(charge);
  }
  grow(groups: number): void {
    if (groups > this.#counts.length)
      this.#counts = this.#memory.float64(this.#counts, grownCapacity(this.#counts.length, groups));
  }
  update(
    vector: Vector | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    const counts = this.#counts;
    const reader = vector === null ? null : readerOf(vector);
    if (reader?.empty === true) return;
    const validity = reader === null ? null : reader.validity;
    if (validity === null) {
      if (scalar) counts[0] = (counts[0] ?? 0) + count;
      else if (rows === IDENTITY) {
        /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
        let i = 0;
        const limit = count - 3;
        for (; i < limit; i += 4) {
          const g0 = gids[i] as number;
          counts[g0] = (counts[g0] as number) + 1;
          const g1 = gids[i + 1] as number;
          counts[g1] = (counts[g1] as number) + 1;
          const g2 = gids[i + 2] as number;
          counts[g2] = (counts[g2] as number) + 1;
          const g3 = gids[i + 3] as number;
          counts[g3] = (counts[g3] as number) + 1;
        }
        for (; i < count; i++) {
          const g = gids[i] as number;
          counts[g] = (counts[g] as number) + 1;
        }
        /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
      } else {
        for (let k = 0; k < count; k++) {
          const g = gids[rows[k] ?? 0] ?? 0;
          counts[g] = (counts[g] ?? 0) + 1;
        }
      }
      return;
    }
    if (scalar) {
      let n = 0;
      if (rows === IDENTITY) {
        for (let i = 0; i < count; i++) n += ((validity[i >>> 5] ?? 0) >>> (i & 31)) & 1;
      } else {
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          n += ((validity[i >>> 5] ?? 0) >>> (i & 31)) & 1;
        }
      }
      counts[0] = (counts[0] ?? 0) + n;
      return;
    }
    if (rows === IDENTITY) {
      for (let i = 0; i < count; i++) {
        const g = gids[i] ?? 0;
        counts[g] = (counts[g] ?? 0) + (((validity[i >>> 5] ?? 0) >>> (i & 31)) & 1);
      }
    } else {
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const g = gids[i] ?? 0;
        counts[g] = (counts[g] ?? 0) + (((validity[i >>> 5] ?? 0) >>> (i & 31)) & 1);
      }
    }
  }
  /** Borrow COUNT(*) state only for a synchronous, independent float SUM update. */
  updateWithSum(
    sum: FloatSumAccumulator,
    vector: Vector,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    return this.star && sum.updateCounted(this.#counts, vector, gids, rows, count);
  }
  /** Borrow COUNT(*) state for a synchronous COUNT(*) + SUM(float8) + certified safe AVG(float8). */
  updateWithSumAndSafeAvg(
    sum: FloatSumAccumulator,
    avg: FloatSumAccumulator,
    sumVector: Vector,
    avgVector: Vector,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    return (
      this.star &&
      sum.updateCountedWithSafeAvg(this.#counts, avg, sumVector, avgVector, gids, rows, count)
    );
  }
  /** Borrow COUNT(*) state for a synchronous, independent int32 SUM update. */
  updateWithIntSum(
    sum: IntegerSumAccumulator,
    vector: Vector,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    return this.star && sum.updateCounted(this.#counts, vector, gids, rows, count);
  }
  /** Fused COUNT(*) + COUNT(col) over one grouped batch. */
  updateWithCount(
    other: CountAccumulator,
    vector: Vector,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    if (!this.star || other.star || this === other) return false;
    const reader = readerOf(vector);
    const countsA = this.#counts;
    const countsB = other.#counts;
    if (reader.empty) {
      if (rows === IDENTITY) {
        for (let i = 0; i < count; i++) {
          const g = gids[i] ?? 0;
          countsA[g] = (countsA[g] ?? 0) + 1;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const g = gids[rows[k] ?? 0] ?? 0;
          countsA[g] = (countsA[g] ?? 0) + 1;
        }
      }
      return true;
    }
    const validity = reader.validity;
    if (validity === null) {
      if (rows === IDENTITY) {
        for (let i = 0; i < count; i++) {
          const g = gids[i] ?? 0;
          countsA[g] = (countsA[g] ?? 0) + 1;
          countsB[g] = (countsB[g] ?? 0) + 1;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const g = gids[rows[k] ?? 0] ?? 0;
          countsA[g] = (countsA[g] ?? 0) + 1;
          countsB[g] = (countsB[g] ?? 0) + 1;
        }
      }
      return true;
    }
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (rows === IDENTITY) {
      for (let i = 0; i < count; i++) {
        const g = gids[i] as number;
        countsA[g] = (countsA[g] as number) + 1;
        countsB[g] = (countsB[g] as number) + (((validity[i >>> 5] as number) >>> (i & 31)) & 1);
      }
    } else {
      for (let k = 0; k < count; k++) {
        const i = rows[k] as number;
        const g = gids[i] as number;
        countsA[g] = (countsA[g] as number) + 1;
        countsB[g] = (countsB[g] as number) + (((validity[i >>> 5] as number) >>> (i & 31)) & 1);
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    return true;
  }
  /** Counts as plain numbers (AVG reads them). Borrowed: a growth replaces the array. */
  get counts(): Float64Array {
    return this.#counts;
  }
  outputBytes(_from: number, count: number): number {
    return 8 * count;
  }
  emit(from: number, count: number): FlatVector {
    return {
      form: "flat",
      type: this.type,
      length: count,
      validity: null,
      data: {
        layout: "int64",
        values: { repr: "safe", values: this.#counts.slice(from, from + count) },
      },
    };
  }
  emitAt(ids: Int32Array): FlatVector {
    const count = ids.length;
    const out = new Float64Array(count);
    const counts = this.#counts;
    for (let k = 0; k < count; k++) out[k] = counts[ids[k] ?? 0] ?? 0;
    return {
      form: "flat",
      type: this.type,
      length: count,
      validity: null,
      data: { layout: "int64", values: { repr: "safe", values: out } },
    };
  }
  rankColumn(): RankColumn {
    return { kind: "count", values: this.#counts };
  }
  close(): void {
    this.#memory.close();
  }
}

// ---------------------------------------------------------------------------------------------
// Exact integer sums (SUM(int2/int4/int8), the sum inside AVG of integers)

const TWO128 = 1n << 128n;
/** A slot of a JS array of BigInts (the pointer), charged per group of a dense offset array. */
const SLOT_BYTES = 8;

/**
 * Per-group exact sum: an f64 part within ±LIMIT, plus a 128-bit limb carry, plus an exact BigInt
 * offset for whatever does not fit 128 bits (its array is made for the first such group, and each
 * offset charges its own size). A carry addition that overflows leaves the wrapped value in the carry
 * and moves ±2^128 into the offset (both operands had that sign), so the offset is touched once per
 * overflow, never per row; only inputs already past 128 bits add to it directly.
 */
class ExactSums {
  save(group: number, row: StateRow): void {
    row.float64(this.sums, group);
    row.number(this.has[group] ?? 0);
    for (let i = 0; i < 4; i++) row.number(this.carry[4 * group + i] ?? 0);
    row.integer(this.wide?.[group] ?? 0n);
  }
  restore(group: number, row: StateReader): void {
    this.grow(group + 1);
    row.float64(this.sums, group);
    this.has[group] = row.number();
    let carried = false;
    for (let i = 0; i < 4; i++) {
      const word = row.number();
      this.carry[4 * group + i] = word;
      if (word !== 0) carried = true;
    }
    if (carried) this.carried++;
    this.#seeCarry(group);
    this.bound = Math.max(this.bound, Math.abs(this.sums[group] ?? 0));
    const wide = row.integer();
    if (wide !== 0n) this.#setOffset(group, wide);
  }

  growthBytes(groups: number): number {
    return arrayGrowth(this.sums.length, groups, this.wide === null ? 25 : 41);
  }

  readonly #memory: Charged;
  sums: Float64Array = new Float64Array(0);
  carry: Uint32Array = new Uint32Array(0);
  /** 1 once the group has a value. */
  has: Uint8Array = new Uint8Array(0);
  /**
   * An upper bound of every |sums[g]| (each stays within ±LIMIT). `addFlat32` skips its per-row
   * check while a batch cannot push a part past LIMIT from it; every other writer raises it.
   */
  bound = 0;
  /** Groups whose carry is nonzero (so emit can pick the safe tier quickly). */
  carried = 0;
  /** The top word of the largest |carry| so far, as `magnitude` reads it. */
  #top = 0;
  /** The offsets past 128 bits, or null while every total fits the carry. */
  wide: bigint[] | null = null;
  /** Per group: the `bigintBytes` charged for its offset (0 while it is 0n). */
  #wideBytes: Float64Array = new Float64Array(0);
  constructor(charge: ByteCharge) {
    this.#memory = new Charged(charge);
  }
  grow(groups: number): void {
    if (groups <= this.sums.length) return;
    const before = this.sums.length;
    const capacity = grownCapacity(this.sums.length, groups);
    this.sums = this.#memory.float64(this.sums, capacity);
    this.carry = this.#memory.uint32(this.carry, 4 * capacity);
    this.has = this.#memory.uint8(this.has, capacity);
    if (this.wide !== null) {
      this.#wideBytes = this.#memory.float64(this.#wideBytes, capacity);
      this.#memory.take(SLOT_BYTES * (capacity - before));
      this.wide.length = capacity;
      this.wide.fill(0n, before);
    }
  }
  #offsets(): bigint[] {
    if (this.wide === null) {
      this.#wideBytes = this.#memory.float64(this.#wideBytes, this.sums.length);
      this.#memory.take(SLOT_BYTES * this.sums.length);
      this.wide = new Array<bigint>(this.sums.length).fill(0n);
    }
    return this.wide;
  }
  /**
   * Stores group g's new offset, charging its size change first (the governor's `bigintBytes`
   * per retained BigInt): a refused charge throws before anything changes.
   */
  #setOffset(g: number, value: bigint): void {
    const offsets = this.#offsets();
    const bytes = value === 0n ? 0 : bigintBytes(value);
    const before = this.#wideBytes[g] ?? 0;
    if (bytes > before) this.#memory.take(bytes - before);
    else if (bytes < before) this.#memory.give(before - bytes);
    this.#wideBytes[g] = bytes;
    offsets[g] = value;
  }
  /**
   * Bytes of the BigInts a `wide` output of groups [from, from + count) holds: once any of them is
   * past 128 bits, every value of the batch is a BigInt (its offset's size plus the carry's
   * 128 bits, or a small one) and an array slot.
   */
  wideOutputBytes(from: number, count: number): number {
    if (this.wide === null) return 0;
    let bytes = 0;
    let any = false;
    for (let k = 0; k < count; k++) {
      const offset = this.#wideBytes[from + k] ?? 0;
      if (offset > 0) any = true;
      bytes += (offset > 0 ? offset + 16 : 32) + SLOT_BYTES;
    }
    return any ? bytes : 0;
  }

  /** Bytes the offset of group g holds (its BigInt's `bigintBytes`; 0 when none). */
  offsetBytes(g: number): number {
    return this.#wideBytes[g] ?? 0;
  }
  /** carry[g] += t[at] (128-bit), exact: an overflow moves ±2^128 into the offset. */
  addCarry(g: number, t: Uint32Array, at: number): void {
    if (!addTo(this.carry, g, this.carry, g, t, at, false)) {
      const offset = this.wide?.[g] ?? 0n;
      this.#setOffset(g, offset + ((t[at * 4 + 3] ?? 0) >>> 31 === 1 ? -TWO128 : TWO128));
    }
    this.carried += 1;
    this.#seeCarry(g);
  }
  #seeCarry(g: number): void {
    const word = (this.carry[4 * g + 3] ?? 0) | 0,
      size = word < 0 ? ~word : word;
    if (size > this.#top) this.#top = size;
  }
  /** No |total| of a group is past this while no offset exists. */
  get magnitude(): number {
    return LIMIT + (this.carried === 0 ? 0 : (this.#top + 1) * 2 ** 96);
  }
  /** What the offset arrays take when the first offset is made, for `groups` groups. */
  offsetArrayBytes(groups: number): number {
    if (this.wide !== null) return 0;
    const { length } = this.sums;
    return (8 + SLOT_BYTES) * (groups <= length ? length : grownCapacity(length, groups));
  }
  /** Adds an exact value of any size (an input past 128 bits) to group g. */
  addBig(g: number, value: bigint): void {
    this.#setOffset(g, (this.wide?.[g] ?? 0n) + value);
  }
  /** Adds an exact BigInt to group g, placing 128-bit values in carry without creating `wide`. */
  addBigInt(g: number, value: bigint): void {
    if (value === 0n) return;
    if (setBigInt(SCRATCH, 0, value)) this.addCarry(g, SCRATCH, 0);
    else this.addBig(g, value);
  }
  /** Moves `value` (exact, any magnitude up to 2^63) into group g's carry. */
  spill(g: number, value: number): void {
    setNumber(SCRATCH, 0, value);
    this.addCarry(g, SCRATCH, 0);
  }
  /** Adds the int64 at `index` of `words` (int64Words) to group g's carry. */
  spillWords(g: number, words: Uint32Array, index: number): void {
    setInt64(SCRATCH, 0, words, index);
    this.addCarry(g, SCRATCH, 0);
  }
  /** Adds a number value (exact integer, |v| ≤ 2^53) to group g. */
  add(g: number, v: number): void {
    if (v > LIMIT || v < -LIMIT) {
      this.spill(g, v);
      return;
    }
    const s = (this.sums[g] ?? 0) + v;
    let stored = s;
    if (s > LIMIT || s < -LIMIT) {
      this.spill(g, this.sums[g] ?? 0);
      stored = v;
    }
    this.sums[g] = stored;
    const size = stored < 0 ? -stored : stored;
    if (size > this.bound) this.bound = size;
  }
  /** Tightens `bound` to the largest |part| (O(groups): about once per 2^21 int32 rows). */
  rescan(): void {
    let bound = 0;
    for (const v of this.sums) {
      const size = v < 0 ? -v : v;
      if (size > bound) bound = size;
    }
    this.bound = bound;
  }
  /**
   * Group g's sum into limb slot `to` of `t` when it fits 128 bits; false when it does not (read
   * it with `big`).
   */
  total(g: number, t: Uint32Array, to: number): boolean {
    if (this.wide !== null && this.wide[g] !== 0n) return false;
    setNumber(t, to, this.sums[g] ?? 0);
    return this.carried === 0 || addTo(t, to, t, to, this.carry, g, false);
  }
  /** Group g's exact sum (per group, at emit or rescale: never per row). */
  big(g: number): bigint {
    return (
      BigInt(this.sums[g] ?? 0) +
      (this.carried > 0 ? toBigInt(this.carry, g) : 0n) +
      (this.wide?.[g] ?? 0n)
    );
  }
  /** Replaces group g's sum, which has no offset, with limb slot `at` of `t`. */
  setLimbs(g: number, t: Uint32Array, at: number): void {
    this.sums[g] = 0;
    this.carry.set(t.subarray(4 * at, 4 * at + 4), 4 * g);
    this.carried += 1;
    this.#seeCarry(g);
  }
  /** Replaces group g's sum with `value` (exact, any size). */
  set(g: number, value: bigint): void {
    this.sums[g] = 0;
    if (setBigInt(this.carry, g, value)) {
      if (this.wide !== null) this.#setOffset(g, 0n);
    } else {
      // The low 128 bits (two's complement) in the carry, the rest in the offset.
      const low = BigInt.asIntN(128, value);
      setBigInt(this.carry, g, low);
      this.#setOffset(g, value - low);
    }
    this.carried += 1;
    this.#seeCarry(g);
  }
  close(): void {
    this.#memory.close();
    this.wide = null;
  }
}

/** Adds an integer vector's active rows to `sums` (int32 or int64, any representation). */
function addIntegers(
  sums: ExactSums,
  vector: Vector,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
  scalar: boolean,
): void {
  const reader = readerOf(vector);
  if (reader.empty) return;
  const data = reader.flat.data;
  const validity = reader.validity;
  const has = sums.has;
  if (data.layout === "int64" && data.values.repr === "int64") {
    const words = int64Words(data.values.values);
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!validAt(validity, i)) continue;
      const g = scalar ? 0 : (gids[i] ?? 0);
      has[g] = 1;
      sums.spillWords(g, words, slotAt(reader, i));
    }
    return;
  }
  if (!scalar && data.layout === "i32" && reader.codes === null && reader.stride === 1) {
    // Flat int32 (int2, int4): read the decoded Int32Array as it is, no float64 copy.
    addFlat32(sums, data.values, validity, gids, rows, count);
    return;
  }
  const values = rowValues(
    data.layout === "int64"
      ? (data.values as { values: Float64Array }).values
      : (data as { values: Int32Array }).values,
    reader,
    vector.length,
  );
  if (scalar && data.layout === "i32") {
    // int32: a batch sums below 2^42, exactly, with no per-row check.
    let s0 = -0; // −0: a double from the start (see exactSumIdentity)
    let s1 = -0;
    let n = 0;
    if (validity === null) {
      let k = 0;
      for (; k + 1 < count; k += 2) {
        s0 += values[rows[k] ?? 0] ?? 0;
        s1 += values[rows[k + 1] ?? 0] ?? 0;
      }
      if (k < count) s0 += values[rows[k] ?? 0] ?? 0;
      n = count;
    } else
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const bit = ((validity[i >>> 5] ?? 0) >>> (i & 31)) & 1;
        s0 += (values[i] ?? 0) * bit;
        n += bit;
      }
    if (n > 0) {
      has[0] = 1;
      sums.add(0, s0 + s1);
    }
    return;
  }
  if (!scalar) {
    addFlat(sums, values, validity, gids, rows, count);
    return;
  }
  for (let k = 0; k < count; k++) {
    const i = rows[k] ?? 0;
    if (!validAt(validity, i)) continue;
    has[0] = 1;
    sums.add(0, values[i] ?? 0);
  }
}

/**
 * Adds flat exact-integer values to their groups, inline: a sum whose f64 part stays within
 * ±LIMIT is exact (the exact result of a ±2^52 part plus a ±2^53 value is representable when it
 * lands within ±2^52, and rounding is monotonic), so only a sum that leaves it takes `add`.
 */
function addFlat(
  sums: ExactSums,
  values: Float64Array,
  validity: Validity | null,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): void {
  const parts = sums.sums;
  const has = sums.has;
  // Parts written here stay within ±LIMIT, which is all `bound` may then assume.
  sums.bound = LIMIT;
  if (validity === null)
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      const g = gids[i] ?? 0;
      const v = values[i] ?? 0;
      const total = (parts[g] ?? 0) + v;
      has[g] = 1;
      if (total > LIMIT || total < -LIMIT) sums.add(g, v);
      else parts[g] = total;
    }
  else
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) continue;
      const g = gids[i] ?? 0;
      const v = values[i] ?? 0;
      const total = (parts[g] ?? 0) + v;
      has[g] = 1;
      if (total > LIMIT || total < -LIMIT) sums.add(g, v);
      else parts[g] = total;
    }
}

/** What one batch of `count` int32 values can add to any one part: `count` × 2^31. */
const INT32_STEP = 2 ** 31;

/**
 * `addFlat` over int32 values read from their Int32Array (a separate function, so both loops
 * stay monomorphic): the same exact rule, a ±2^31 value added to a part within ±2^52.
 */
function addFlat32(
  sums: ExactSums,
  values: Int32Array,
  validity: Validity | null,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): void {
  const parts = sums.sums;
  const has = sums.has;
  // While every part stays within ±LIMIT whatever this batch adds (each row adds less than 2^31
  // to one part), the loop needs no per-row check and every sum stays exact.
  const step = INT32_STEP * count;
  if (sums.bound + step > LIMIT) sums.rescan();
  if (sums.bound + step <= LIMIT) {
    sums.bound += step;
    if (validity === null) {
      if (rows === IDENTITY) {
        for (let i = 0; i < count; i++) {
          const g = gids[i] ?? 0;
          parts[g] = (parts[g] ?? 0) + (values[i] ?? 0);
          has[g] = 1;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          const g = gids[i] ?? 0;
          parts[g] = (parts[g] ?? 0) + (values[i] ?? 0);
          has[g] = 1;
        }
      }
    } else if (rows === IDENTITY) {
      for (let i = 0; i < count; i++) {
        if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) continue;
        const g = gids[i] ?? 0;
        parts[g] = (parts[g] ?? 0) + (values[i] ?? 0);
        has[g] = 1;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) continue;
        const g = gids[i] ?? 0;
        parts[g] = (parts[g] ?? 0) + (values[i] ?? 0);
        has[g] = 1;
      }
    }
    return;
  }
  // Parts near LIMIT: the checked loop, spilling to the carry.
  sums.bound = LIMIT;
  for (let k = 0; k < count; k++) {
    const i = rows[k] ?? 0;
    if (validity !== null && ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) continue;
    const g = gids[i] ?? 0;
    const v = values[i] ?? 0;
    const total = (parts[g] ?? 0) + v;
    has[g] = 1;
    if (total > LIMIT || total < -LIMIT) sums.add(g, v);
    else parts[g] = total;
  }
}

class IntegerSumAccumulator implements Accumulator {
  static readonly #page: EncodedPageKernel<Accumulator> = (
    state,
    view,
    entry,
    _type,
    _dictionary,
    rows,
    from,
    to,
  ) => {
    if (view.allNull) return undefined;
    const sum = state as IntegerSumAccumulator;
    const count = countPageRows(view, entry.firstRow, rows, from, to);
    if (count === 0) return undefined;
    const total =
      view.kind === PageEncoding.constant
        ? (new Int32Array(view.bytes.buffer, view.bytes.byteOffset + view.start, 1)[0] ?? 0) * count
        : view.checkpoints !== null
          ? view.width === 0
            ? sumDeltaI320Page(view, rows, from, to, entry.firstRow)
            : view.width === 1
              ? sumDeltaI328Page(view, rows, from, to, entry.firstRow)
              : view.width === 2
                ? sumDeltaI3216Page(view, rows, from, to, entry.firstRow)
                : sumDeltaI3232Page(view, rows, from, to, entry.firstRow)
          : view.kind === PageEncoding.plain
            ? sumI32PlainPage(view, rows, from, to, entry.firstRow)
            : view.width === 1
              ? sumI328Page(view, rows, from, to, entry.firstRow)
              : view.width === 2
                ? sumI3216Page(view, rows, from, to, entry.firstRow)
                : sumI3232Page(view, rows, from, to, entry.firstRow);
    sum.#sums.add(0, total);
    sum.#sums.has[0] = 1;
    sum.#counts?.addNonNullPageRows(count);
    return undefined;
  };
  pageKernel(type: PhysicalType, entry: PageEntry): EncodedPageKernel<Accumulator> | null {
    const kind = entry.encoding & ~PageEncoding.gzip;
    return type.kind === "int32" &&
      (kind === PageEncoding.constant ||
        kind === PageEncoding.plain ||
        kind === PageEncoding.frameOfReference)
      ? IntegerSumAccumulator.#page
      : null;
  }
  acceptsGroupSummary(record: GroupAggregateRecord): boolean {
    return record.sum !== null;
  }
  addGroupSummary(record: GroupAggregateRecord): void {
    if (record.nonNullCount === 0) return;
    const sum = record.sum;
    if (sum === null) throw new Error("Integer group summary missing sum capability");
    this.#sums.addBigInt(0, groupAggregateCoefficient(sum.coefficientBytes));
    this.#sums.has[0] = 1;
    this.#counts?.addNonNullPageRows(record.nonNullCount);
  }
  save(group: number, row: StateRow): void {
    this.#sums.save(group, row);
    if (this.#counts) this.#counts.save(group, row);
  }
  restore(group: number, row: StateReader): void {
    this.grow(group + 1);
    this.#sums.restore(group, row);
    if (this.#counts) this.#counts.restore(group, row);
  }

  growthBytes(groups: number): number {
    return this.#sums.growthBytes(groups) + (this.#counts?.growthBytes(groups) ?? 0);
  }

  readonly #sums: ExactSums;
  readonly #counts: CountAccumulator | null;
  constructor(
    readonly type: PhysicalType,
    charge: ByteCharge,
    /** AVG: also count, and emit sum / count as NUMERIC. */
    readonly average: boolean,
  ) {
    this.#sums = new ExactSums(charge);
    this.#counts = average ? new CountAccumulator({ kind: "int64" }, false, charge) : null;
  }
  grow(groups: number): void {
    this.#sums.grow(groups);
    this.#counts?.grow(groups);
  }
  update(
    vector: Vector | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    if (vector === null) return;
    addIntegers(this.#sums, vector, gids, rows, count, scalar);
    this.#counts?.update(vector, gids, rows, count, scalar);
  }
  /** Fused COUNT(*) + plain SUM(int32) when the batch stays within the exact f64 safe bound. */
  updateCounted(
    counts: Float64Array,
    vector: Vector,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    if (
      this.average ||
      this.#counts !== null ||
      vector.form !== "flat" ||
      vector.data.layout !== "i32" ||
      vector.validity !== null
    )
      return false;
    const sums = this.#sums;
    const step = INT32_STEP * count;
    if (sums.bound + step > LIMIT) sums.rescan();
    if (sums.bound + step > LIMIT) return false;
    sums.bound += step;
    const parts = sums.sums;
    const has = sums.has;
    const values = vector.data.values;
    if (rows === IDENTITY) {
      for (let i = 0; i < count; i++) {
        const g = gids[i] ?? 0;
        counts[g] = (counts[g] ?? 0) + 1;
        parts[g] = (parts[g] ?? 0) + (values[i] ?? 0);
        has[g] = 1;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const g = gids[i] ?? 0;
        counts[g] = (counts[g] ?? 0) + 1;
        parts[g] = (parts[g] ?? 0) + (values[i] ?? 0);
        has[g] = 1;
      }
    }
    return true;
  }
  outputBytes(from: number, count: number): number {
    // f64 or int64 coefficients, 16 bytes of limbs, or (past 128 bits) a BigInt each; validity.
    return validityBytes(count) + count * 24 + this.#sums.wideOutputBytes(from, count);
  }
  emit(from: number, count: number): FlatVector {
    return this.emitAs(this.average, this.type, from, count);
  }
  emitAs(average: boolean, type: PhysicalType, from: number, count: number): FlatVector {
    const sums = this.#sums;
    const validity = validityFrom(sums.has, from, count);
    if (average) {
      if (this.#counts === null) throw new TypeError("AVG from a SUM-only state");
      return integerAverages(
        type,
        sums.sums,
        sums.carried === 0 && sums.wide === null ? null : (g) => sums.big(g),
        this.#counts.counts,
        sums.has,
        validity,
        from,
        count,
      );
    }
    // SUM(int2/int4) is int64; SUM(int8) is NUMERIC(·, 0) (exact past 2^63).
    const decimal = type.kind === "decimal";
    if (sums.carried === 0 && sums.wide === null) {
      const values = sums.sums.slice(from, from + count);
      return decimal
        ? {
            form: "flat",
            type: type,
            length: count,
            validity,
            data: {
              layout: "decimal",
              scale: 0,
              scales: null,
              coefficients: { repr: "safe", values },
              specials: null,
            },
          }
        : {
            form: "flat",
            type: type,
            length: count,
            validity,
            data: { layout: "int64", values: { repr: "safe", values } },
          };
    }
    const limbs = new Uint32Array(4 * count);
    let fits = true;
    let wide = false;
    for (let k = 0; k < count; k++) {
      if (!sums.total(from + k, limbs, k)) wide = true;
      else if (!fitsInt64(limbs, k)) fits = false;
    }
    if (!decimal && (wide || !fits)) throw new NumericOutOfRangeError("bigint out of range");
    if (wide)
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: {
          layout: "decimal",
          scale: 0,
          scales: null,
          coefficients: {
            repr: "wide",
            values: Array.from({ length: count }, (_, k) =>
              checkNumericRange(sums.big(from + k), 0),
            ),
          },
          specials: null,
        },
      };
    if (fits) {
      const big = new BigInt64Array(count);
      const words = int64Words(big);
      for (let k = 0; k < count; k++) storeInt64(limbs, k, words, k);
      const values: Int64Values = { repr: "int64", values: big };
      return decimal
        ? {
            form: "flat",
            type: type,
            length: count,
            validity,
            data: {
              layout: "decimal",
              scale: 0,
              scales: null,
              coefficients: values,
              specials: null,
            },
          }
        : {
            form: "flat",
            type: type,
            length: count,
            validity,
            data: { layout: "int64", values },
          };
    }
    return {
      form: "flat",
      type: type,
      length: count,
      validity,
      data: {
        layout: "decimal",
        scale: 0,
        scales: null,
        coefficients: { repr: "int128", limbs },
        specials: null,
      },
    };
  }
  close(): void {
    this.#sums.close();
    this.#counts?.close();
  }
}

// ---------------------------------------------------------------------------------------------
// Float sums and averages

/**
 * Σ values[0 … count) with four independent accumulators. Exact when the caller bounds the result
 * below 2^53 (the fused NUMERIC SUM: |c| < 10^12 and count ≤ 2,048). Standalone functions so each
 * loop compiles on its own (inside a large method V8 compiles it several times slower).
 */
function exactSumIdentity(values: Float64Array, count: number): number {
  // −0, not 0: a double from the start, so V8 keeps the accumulators unboxed (a small-integer
  // start costs ~3× here); −0 is also the additive identity, so no sum changes.
  let s0 = -0;
  let s1 = -0;
  let s2 = -0;
  let s3 = -0;
  let k = 0;
  for (; k + 3 < count; k += 4) {
    s0 += values[k] ?? 0;
    s1 += values[k + 1] ?? 0;
    s2 += values[k + 2] ?? 0;
    s3 += values[k + 3] ?? 0;
  }
  for (; k < count; k++) s0 += values[k] ?? 0;
  return s0 + s1 + (s2 + s3);
}

/** Σ values[rows[0 … count)], as `exactSumIdentity`. */
function exactSumRows(values: Float64Array, rows: Uint16Array, count: number): number {
  // −0, not 0: a double from the start, so V8 keeps the accumulators unboxed (a small-integer
  // start costs ~3× here); −0 is also the additive identity, so no sum changes.
  let s0 = -0;
  let s1 = -0;
  let s2 = -0;
  let s3 = -0;
  let k = 0;
  for (; k + 3 < count; k += 4) {
    s0 += values[rows[k] ?? 0] ?? 0;
    s1 += values[rows[k + 1] ?? 0] ?? 0;
    s2 += values[rows[k + 2] ?? 0] ?? 0;
    s3 += values[rows[k + 3] ?? 0] ?? 0;
  }
  for (; k < count; k++) s0 += values[rows[k] ?? 0] ?? 0;
  return s0 + s1 + (s2 + s3);
}

/** Σ of rows 0 … count − 1 of two to four columns in one loop, into out[at …]. */
function fused2(
  a: Float64Array,
  b: Float64Array,
  count: number,
  out: Float64Array,
  at: number,
): void {
  let sa = -0;
  let sb = -0;
  for (let k = 0; k < count; k++) {
    sa += a[k] ?? 0;
    sb += b[k] ?? 0;
  }
  out[at] = sa;
  out[at + 1] = sb;
}
function fused3(
  a: Float64Array,
  b: Float64Array,
  c: Float64Array,
  count: number,
  out: Float64Array,
  at: number,
): void {
  let sa = -0;
  let sb = -0;
  let sc = -0;
  for (let k = 0; k < count; k++) {
    sa += a[k] ?? 0;
    sb += b[k] ?? 0;
    sc += c[k] ?? 0;
  }
  out[at] = sa;
  out[at + 1] = sb;
  out[at + 2] = sc;
}
function fused4(
  a: Float64Array,
  b: Float64Array,
  c: Float64Array,
  d: Float64Array,
  count: number,
  out: Float64Array,
  at: number,
): void {
  let sa0 = -0,
    sa1 = -0;
  let sb0 = -0,
    sb1 = -0;
  let sc0 = -0,
    sc1 = -0;
  let sd0 = -0,
    sd1 = -0;
  let k = 0;
  for (; k + 1 < count; k += 2) {
    sa0 += a[k] ?? 0;
    sb0 += b[k] ?? 0;
    sc0 += c[k] ?? 0;
    sd0 += d[k] ?? 0;
    sa1 += a[k + 1] ?? 0;
    sb1 += b[k + 1] ?? 0;
    sc1 += c[k + 1] ?? 0;
    sd1 += d[k + 1] ?? 0;
  }
  if (k < count) {
    sa0 += a[k] ?? 0;
    sb0 += b[k] ?? 0;
    sc0 += c[k] ?? 0;
    sd0 += d[k] ?? 0;
  }
  out[at] = sa0 + sa1;
  out[at + 1] = sb0 + sb1;
  out[at + 2] = sc0 + sc1;
  out[at + 3] = sd0 + sd1;
}
function fused5(
  a: Float64Array,
  b: Float64Array,
  c: Float64Array,
  d: Float64Array,
  e: Float64Array,
  count: number,
  out: Float64Array,
  at: number,
): void {
  let sa0 = -0,
    sa1 = -0;
  let sb0 = -0,
    sb1 = -0;
  let sc0 = -0,
    sc1 = -0;
  let sd0 = -0,
    sd1 = -0;
  let se0 = -0,
    se1 = -0;
  let k = 0;
  for (; k + 1 < count; k += 2) {
    sa0 += a[k] ?? 0;
    sb0 += b[k] ?? 0;
    sc0 += c[k] ?? 0;
    sd0 += d[k] ?? 0;
    se0 += e[k] ?? 0;
    sa1 += a[k + 1] ?? 0;
    sb1 += b[k + 1] ?? 0;
    sc1 += c[k + 1] ?? 0;
    sd1 += d[k + 1] ?? 0;
    se1 += e[k + 1] ?? 0;
  }
  if (k < count) {
    sa0 += a[k] ?? 0;
    sb0 += b[k] ?? 0;
    sc0 += c[k] ?? 0;
    sd0 += d[k] ?? 0;
    se0 += e[k] ?? 0;
  }
  out[at] = sa0 + sa1;
  out[at + 1] = sb0 + sb1;
  out[at + 2] = sc0 + sc1;
  out[at + 3] = sd0 + sd1;
  out[at + 4] = se0 + se1;
}

const EMPTY_F64 = new Float64Array(0);

/**
 * The fused scalar pass: out[j] = Σ columns[j][0 … count) for j < n, reading up to five columns
 * per loop (one loop over several columns runs ~1.7× faster than one loop per column: their
 * additions are independent). Exact under `fusedValues`'s bound (each sum below 2^51).
 */
export function fusedSums(
  columns: readonly Float64Array[],
  n: number,
  count: number,
  out: Float64Array,
): void {
  let j = 0;
  const at = (c: number): Float64Array => columns[c] ?? EMPTY_F64;
  if (n === 5) {
    fused5(at(0), at(1), at(2), at(3), at(4), count, out, 0);
    return;
  }
  for (; j + 3 < n; j += 4) fused4(at(j), at(j + 1), at(j + 2), at(j + 3), count, out, j);
  if (n - j === 3) fused3(at(j), at(j + 1), at(j + 2), count, out, j);
  else if (n - j === 2) fused2(at(j), at(j + 1), count, out, j);
  else if (n - j === 1) out[j] = exactSumIdentity(at(j), count);
}

/** The valid rows counted by the last `exactSumValid`. */
let validCount = 0;

/** Σ of the valid values[rows[0 … count)], branch-free; their number goes to `validCount`. */
function exactSumValid(
  values: Float64Array,
  rows: Uint16Array,
  count: number,
  validity: Validity,
): number {
  let s0 = -0;
  let n = 0;
  for (let k = 0; k < count; k++) {
    const i = rows[k] ?? 0;
    const bit = ((validity[i >>> 5] ?? 0) >>> (i & 31)) & 1;
    s0 += (values[i] ?? 0) * bit;
    n += bit;
  }
  validCount = n;
  return s0;
}

/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
function sumDenseNoHas(
  sums: Float64Array,
  values: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): number {
  if (count === 0) return 0;
  let k = 0;
  if (rows === IDENTITY) {
    const end4 = count - 3;
    for (; k < end4; k += 4) {
      const g0 = gids[k] as number;
      const n0 = (sums[g0] as number) + (values[k] as number);
      if (n0 - n0 !== 0) return k;
      sums[g0] = n0;
      const g1 = gids[k + 1] as number;
      const n1 = (sums[g1] as number) + (values[k + 1] as number);
      if (n1 - n1 !== 0) return k + 1;
      sums[g1] = n1;
      const g2 = gids[k + 2] as number;
      const n2 = (sums[g2] as number) + (values[k + 2] as number);
      if (n2 - n2 !== 0) return k + 2;
      sums[g2] = n2;
      const g3 = gids[k + 3] as number;
      const n3 = (sums[g3] as number) + (values[k + 3] as number);
      if (n3 - n3 !== 0) return k + 3;
      sums[g3] = n3;
    }
    for (; k < count; k++) {
      const g = gids[k] as number;
      const next = (sums[g] as number) + (values[k] as number);
      if (next - next !== 0) return k;
      sums[g] = next;
    }
    return count;
  }
  const end4 = count - 3;
  for (; k < end4; k += 4) {
    const i0 = rows[k] as number;
    const g0 = gids[i0] as number;
    const n0 = (sums[g0] as number) + (values[i0] as number);
    if (n0 - n0 !== 0) return k;
    sums[g0] = n0;
    const i1 = rows[k + 1] as number;
    const g1 = gids[i1] as number;
    const n1 = (sums[g1] as number) + (values[i1] as number);
    if (n1 - n1 !== 0) return k + 1;
    sums[g1] = n1;
    const i2 = rows[k + 2] as number;
    const g2 = gids[i2] as number;
    const n2 = (sums[g2] as number) + (values[i2] as number);
    if (n2 - n2 !== 0) return k + 2;
    sums[g2] = n2;
    const i3 = rows[k + 3] as number;
    const g3 = gids[i3] as number;
    const n3 = (sums[g3] as number) + (values[i3] as number);
    if (n3 - n3 !== 0) return k + 3;
    sums[g3] = n3;
  }
  for (; k < count; k++) {
    const i = rows[k] as number;
    const g = gids[i] as number;
    const next = (sums[g] as number) + (values[i] as number);
    if (next - next !== 0) return k;
    sums[g] = next;
  }
  return count;
}

/** Float sums of grouped rows without NULLs until the first non-finite sum; returns that row. */
function sumDense(
  sums: Float64Array,
  has: Uint8Array,
  values: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): number {
  if (count === 0) return 0;
  let k = 0;
  if (rows === IDENTITY) {
    if (count >= 4 && gids[0] === gids[1] && gids[2] === gids[3]) {
      let prevG = gids[0] as number;
      let acc = (sums[prevG] as number) + (values[0] as number);
      if (acc - acc !== 0) return 0;
      has[prevG] = 1;
      for (k = 1; k < count; k++) {
        const g = gids[k] as number;
        if (g === prevG) {
          const next = acc + (values[k] as number);
          if (next - next !== 0) {
            sums[prevG] = acc;
            return k;
          }
          acc = next;
        } else {
          sums[prevG] = acc;
          prevG = g;
          const next = (sums[g] as number) + (values[k] as number);
          if (next - next !== 0) return k;
          acc = next;
          has[g] = 1;
        }
      }
      sums[prevG] = acc;
      return count;
    }
    const end4 = count - 3;
    for (; k < end4; k += 4) {
      const g0 = gids[k] as number;
      const n0 = (sums[g0] as number) + (values[k] as number);
      if (n0 - n0 !== 0) return k;
      sums[g0] = n0;
      has[g0] = 1;
      const g1 = gids[k + 1] as number;
      const n1 = (sums[g1] as number) + (values[k + 1] as number);
      if (n1 - n1 !== 0) return k + 1;
      sums[g1] = n1;
      has[g1] = 1;
      const g2 = gids[k + 2] as number;
      const n2 = (sums[g2] as number) + (values[k + 2] as number);
      if (n2 - n2 !== 0) return k + 2;
      sums[g2] = n2;
      has[g2] = 1;
      const g3 = gids[k + 3] as number;
      const n3 = (sums[g3] as number) + (values[k + 3] as number);
      if (n3 - n3 !== 0) return k + 3;
      sums[g3] = n3;
      has[g3] = 1;
    }
    for (; k < count; k++) {
      const g = gids[k] as number;
      const next = (sums[g] as number) + (values[k] as number);
      if (next - next !== 0) return k;
      sums[g] = next;
      has[g] = 1;
    }
    return count;
  }
  const end4 = count - 3;
  for (; k < end4; k += 4) {
    const i0 = rows[k] as number;
    const g0 = gids[i0] as number;
    const n0 = (sums[g0] as number) + (values[i0] as number);
    if (n0 - n0 !== 0) return k;
    sums[g0] = n0;
    has[g0] = 1;
    const i1 = rows[k + 1] as number;
    const g1 = gids[i1] as number;
    const n1 = (sums[g1] as number) + (values[i1] as number);
    if (n1 - n1 !== 0) return k + 1;
    sums[g1] = n1;
    has[g1] = 1;
    const i2 = rows[k + 2] as number;
    const g2 = gids[i2] as number;
    const n2 = (sums[g2] as number) + (values[i2] as number);
    if (n2 - n2 !== 0) return k + 2;
    sums[g2] = n2;
    has[g2] = 1;
    const i3 = rows[k + 3] as number;
    const g3 = gids[i3] as number;
    const n3 = (sums[g3] as number) + (values[i3] as number);
    if (n3 - n3 !== 0) return k + 3;
    sums[g3] = n3;
    has[g3] = 1;
  }
  for (; k < count; k++) {
    const i = rows[k] as number;
    const g = gids[i] as number;
    const next = (sums[g] as number) + (values[i] as number);
    if (next - next !== 0) return k;
    sums[g] = next;
    has[g] = 1;
  }
  return count;
}

/**
 * float8_accum over rows 0 … while every state stays finite (no NULLs, grouped): returns the first
 * row it did not take. A separate function so its loop compiles on its own.
 *
 * Do not skip Sxx using a per-batch bound: a later unsafe batch needs the exact previous
 * PostgreSQL transition state. Neither recomputing sum(x*x)-Sx*Sx/N nor merging partial
 * states preserves that operation order near overflow.
 * A future scan hint must bound the entire query's finite |x| by M and row count by N,
 * excluding NaN/Inf, and prove every ordered transition safe, including rounded sums,
 * tmp = x*n-Sx, tmp*tmp, its division by n*(n-1), and accumulated Sxx. Until such a
 * whole-query proof is available, keep PostgreSQL's Youngs-Cramer transitions intact.
 * One sufficient (deliberately loose) future certificate is N <= 2^26 and M <= 2^400.
 * With binary64 u=2^-53, (1+u)^N < 2: every ordered rounded Sx is bounded by
 * 2*n*2^400. Allowing a factor two at each multiply/subtract gives |tmp| <=
 * 8*N*2^400 <= 2^429; rounded tmp^2 <= 2^859. n*(n-1) is an exact integer
 * <= 2^52 and >= 2 for n>=2, so each rounded increment is <= 2^860 and the
 * accumulated Sxx <= 2*N*2^860 <= 2^887, far below binary64 overflow. Subnormal
 * rounding errors fit within these slack factors too. The hint must bound the AVG
 * argument after expressions, across the complete scan snapshot, not just one batch.
 */
function averageDense(
  sums: Float64Array,
  counts: Float64Array,
  squares: Float64Array,
  values: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): number {
  let k = 0;
  if (rows === IDENTITY) {
    for (; k < count; k++) {
      const g = gids[k] as number;
      const v = values[k] as number;
      const before = counts[g] as number;
      const n = before + 1;
      const sum = (sums[g] as number) + v;
      const t = v * n - sum;
      const sxx = before > 0 ? (squares[g] as number) + (t * t) / (n * before) : 0;
      if (sum - sum !== 0 || sxx - sxx !== 0) break;
      sums[g] = sum;
      counts[g] = n;
      squares[g] = sxx;
    }
    return k;
  }
  for (; k < count; k++) {
    const i = rows[k] as number;
    const g = gids[i] as number;
    const v = values[i] as number;
    const before = counts[g] as number;
    const n = before + 1;
    const sum = (sums[g] as number) + v;
    const t = v * n - sum;
    const sxx = before > 0 ? (squares[g] as number) + (t * t) / (n * before) : 0;
    if (sum - sum !== 0 || sxx - sxx !== 0) break;
    sums[g] = sum;
    counts[g] = n;
    squares[g] = sxx;
  }
  return k;
}

/** Certified safe AVG(float64) over non-null grouped rows: N <= 2^26 and |v| <= 1e120 (< 2^400). */
function averageDenseSafe(
  sums: Float64Array,
  counts: Float64Array,
  values: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): void {
  if (rows === IDENTITY) {
    for (let k = 0; k < count; k++) {
      const g = gids[k] as number;
      sums[g] = (sums[g] as number) + (values[k] as number);
      counts[g] = (counts[g] as number) + 1;
    }
    return;
  }
  for (let k = 0; k < count; k++) {
    const i = rows[k] as number;
    const g = gids[i] as number;
    sums[g] = (sums[g] as number) + (values[i] as number);
    counts[g] = (counts[g] as number) + 1;
  }
}

/** Fused COUNT(*) + SUM(x) + certified safe AVG(x) on the same non-null flat f64 column. */
function countedSumAvgSameDense(
  counts: Float64Array,
  sums: Float64Array,
  has: Uint8Array,
  avgSums: Float64Array,
  avgCounts: Float64Array,
  values: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): void {
  if (rows === IDENTITY) {
    for (let k = 0; k < count; k++) {
      const g = gids[k] as number;
      const v = values[k] as number;
      counts[g] = (counts[g] as number) + 1;
      sums[g] = (sums[g] as number) + v;
      has[g] = 1;
      avgSums[g] = (avgSums[g] as number) + v;
      avgCounts[g] = (avgCounts[g] as number) + 1;
    }
    return;
  }
  for (let k = 0; k < count; k++) {
    const i = rows[k] as number;
    const g = gids[i] as number;
    const v = values[i] as number;
    counts[g] = (counts[g] as number) + 1;
    sums[g] = (sums[g] as number) + v;
    has[g] = 1;
    avgSums[g] = (avgSums[g] as number) + v;
    avgCounts[g] = (avgCounts[g] as number) + 1;
  }
}

/** Fused COUNT(*) + SUM(x) + certified safe AVG(y) on two non-null flat f64 columns. */
function countedSumAvgDiffDense(
  counts: Float64Array,
  sums: Float64Array,
  has: Uint8Array,
  avgSums: Float64Array,
  avgCounts: Float64Array,
  sumValues: Float64Array,
  avgValues: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): number {
  let k = 0;
  if (rows === IDENTITY) {
    for (; k < count; k++) {
      const g = gids[k] as number;
      const next = (sums[g] as number) + (sumValues[k] as number);
      if (next - next !== 0) break;
      counts[g] = (counts[g] as number) + 1;
      sums[g] = next;
      has[g] = 1;
      avgSums[g] = (avgSums[g] as number) + (avgValues[k] as number);
      avgCounts[g] = (avgCounts[g] as number) + 1;
    }
    return k;
  }
  for (; k < count; k++) {
    const i = rows[k] as number;
    const g = gids[i] as number;
    const next = (sums[g] as number) + (sumValues[i] as number);
    if (next - next !== 0) break;
    counts[g] = (counts[g] as number) + 1;
    sums[g] = next;
    has[g] = 1;
    avgSums[g] = (avgSums[g] as number) + (avgValues[i] as number);
    avgCounts[g] = (avgCounts[g] as number) + 1;
  }
  return k;
}

/** Fused SUM(x) + certified safe AVG(x) on the same non-null flat f64 column. */
function sumAndSafeAvgSameDense(
  sums: Float64Array,
  has: Uint8Array,
  avgSums: Float64Array,
  avgCounts: Float64Array,
  values: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): void {
  if (rows === IDENTITY) {
    for (let k = 0; k < count; k++) {
      const g = gids[k] as number;
      const v = values[k] as number;
      sums[g] = (sums[g] as number) + v;
      has[g] = 1;
      avgSums[g] = (avgSums[g] as number) + v;
      avgCounts[g] = (avgCounts[g] as number) + 1;
    }
    return;
  }
  for (let k = 0; k < count; k++) {
    const i = rows[k] as number;
    const g = gids[i] as number;
    const v = values[i] as number;
    sums[g] = (sums[g] as number) + v;
    has[g] = 1;
    avgSums[g] = (avgSums[g] as number) + v;
    avgCounts[g] = (avgCounts[g] as number) + 1;
  }
}

/** Dense pair loops stop before committing either state at the first non-finite result. */
function countedSumDense(
  counts: Float64Array,
  sums: Float64Array,
  has: Uint8Array,
  values: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): number {
  let k = 0;
  if (rows === IDENTITY) {
    for (; k < count; k++) {
      const g = gids[k] as number;
      const next = (sums[g] as number) + (values[k] as number);
      if (next - next !== 0) break;
      counts[g] = (counts[g] as number) + 1;
      sums[g] = next;
      has[g] = 1;
    }
    return k;
  }
  for (; k < count; k++) {
    const i = rows[k] as number;
    const g = gids[i] as number;
    const next = (sums[g] as number) + (values[i] as number);
    if (next - next !== 0) break;
    counts[g] = (counts[g] as number) + 1;
    sums[g] = next;
    has[g] = 1;
  }
  return k;
}
function twoSumsDense(
  sums: Float64Array,
  has: Uint8Array,
  other: Float64Array,
  otherHas: Uint8Array,
  values: Float64Array,
  otherValues: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): number {
  let k = 0;
  if (rows === IDENTITY) {
    for (; k < count; k++) {
      const g = gids[k] as number;
      const a = (sums[g] as number) + (values[k] as number);
      const b = (other[g] as number) + (otherValues[k] as number);
      if (a - a !== 0 || b - b !== 0) break;
      sums[g] = a;
      has[g] = 1;
      other[g] = b;
      otherHas[g] = 1;
    }
    return k;
  }
  for (; k < count; k++) {
    const i = rows[k] as number;
    const g = gids[i] as number;
    const a = (sums[g] as number) + (values[i] as number);
    const b = (other[g] as number) + (otherValues[i] as number);
    if (a - a !== 0 || b - b !== 0) break;
    sums[g] = a;
    has[g] = 1;
    other[g] = b;
    otherHas[g] = 1;
  }
  return k;
}
/* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */

/**
 * Adjacent grouped COUNT(*)/SUM(float8) or SUM(float8)/SUM(float8) updates. Callers must
 * supply plain direct-column arguments with no FILTER/DISTINCT; eligibility is checked before
 * changing any state. NULL, encoded and float4 inputs keep the ordinary accumulator path.
 * Every SUM retains its own state: differing past NULL masks do not prevent a later dense batch
 * from qualifying. No AVG count/mask/Sxx state is shared; no input reference survives this call.
 */
export function updateGroupedPair(
  first: Accumulator,
  second: Accumulator,
  left: Vector | null,
  right: Vector | null,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): boolean {
  if (right === null) return false;
  if (first instanceof CountAccumulator && left === null) {
    if (second instanceof FloatSumAccumulator)
      return first.updateWithSum(second, right, gids, rows, count);
    if (second instanceof IntegerSumAccumulator)
      return first.updateWithIntSum(second, right, gids, rows, count);
    if (second instanceof CountAccumulator)
      return first.updateWithCount(second, right, gids, rows, count);
    return false;
  }
  if (
    first instanceof FloatSumAccumulator &&
    second instanceof FloatSumAccumulator &&
    left !== null
  ) {
    if (second.safeAverage) return first.updateWithSafeAvg(second, left, right, gids, rows, count);
    return first.updateTogether(second, left, right, gids, rows, count);
  }
  return false;
}

/**
 * Adjacent grouped COUNT(*) + SUM(float8) + certified safe AVG(float8) in one pass.
 * Independent state is preserved (SUM starts from -0, AVG from +0) with identical error order.
 */
export function updateGroupedTriple(
  first: Accumulator,
  second: Accumulator,
  third: Accumulator,
  left: Vector | null,
  middle: Vector | null,
  right: Vector | null,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): boolean {
  if (
    left !== null ||
    middle === null ||
    right === null ||
    !(first instanceof CountAccumulator) ||
    !(second instanceof FloatSumAccumulator) ||
    !(third instanceof FloatSumAccumulator) ||
    !third.safeAverage
  )
    return false;
  return first.updateWithSumAndSafeAvg(second, third, middle, right, gids, rows, count);
}

/** The state of a SUM whose total passed the type's range (`FloatSumAccumulator.overflowIsNull`). */
const OVERFLOWED = 2;

class FloatSumAccumulator implements Accumulator {
  // Existing dense/gather decode differs for a writer-unreachable -0 width0 base. Preserve
  // that route rather than choosing a new value sign in an execution-only optimization.
  static readonly #checkPage: EncodedPageCheck = (view) =>
    view.kind !== PageEncoding.scaledFloat || view.width !== 0 || !Object.is(view.baseNumber, -0);
  readonly pageCheck: EncodedPageCheck = FloatSumAccumulator.#checkPage;
  static readonly #page: EncodedPageKernel<Accumulator> = (
    state,
    view,
    entry,
    _type,
    _dictionary,
    rows,
    from,
    to,
  ) => {
    if (view.allNull) return undefined;
    const sum = state as FloatSumAccumulator;
    if (view.kind === PageEncoding.constant)
      sumConstantF64Page(
        sum.#sums,
        sum.#has,
        new Float64Array(view.bytes.buffer, view.bytes.byteOffset + view.start, 1)[0] ?? 0,
        view.validity,
        rows,
        from,
        to,
        entry.firstRow,
      );
    else if (view.kind === PageEncoding.plain)
      sumPlainF64Page(
        sum.#sums,
        sum.#has,
        view.plain as Float64Array,
        view.validity,
        rows,
        from,
        to,
        entry.firstRow,
      );
    else if (view.width === 0)
      sumScaledF640Page(sum.#sums, sum.#has, view, rows, from, to, entry.firstRow);
    else if (view.width === 1)
      sumScaledF648Page(sum.#sums, sum.#has, view, rows, from, to, entry.firstRow);
    else if (view.width === 2)
      sumScaledF6416Page(sum.#sums, sum.#has, view, rows, from, to, entry.firstRow);
    else sumScaledF6432Page(sum.#sums, sum.#has, view, rows, from, to, entry.firstRow);
    return undefined;
  };
  pageKernel(type: PhysicalType, entry: PageEntry): EncodedPageKernel<Accumulator> | null {
    const kind = entry.encoding & ~PageEncoding.gzip;
    return !this.average &&
      !this.overflowIsNull &&
      type.kind === "float64" &&
      (kind === PageEncoding.constant ||
        kind === PageEncoding.plain ||
        kind === PageEncoding.scaledFloat)
      ? FloatSumAccumulator.#page
      : null;
  }
  save(group: number, row: StateRow): void {
    row.float64(this.#sums, group);
    row.number(this.average ? (this.#counts[group] ?? 0) : (this.#has[group] ?? 0));
    if (this.average && !this.safeAverage) row.float64(this.#squares, group);
    else row.number(0);
  }
  restore(group: number, row: StateReader): void {
    this.grow(group + 1);
    row.float64(this.#sums, group);
    const count = row.number();
    this.#allHas = false;
    if (this.average) {
      this.#counts[group] = count;
      if (this.safeAverage) row.number();
      else row.float64(this.#squares, group);
    } else {
      this.#has[group] = count;
      row.number();
    }
  }

  growthBytes(groups: number): number {
    return arrayGrowth(this.#sums.length, groups, this.average ? (this.safeAverage ? 16 : 24) : 9);
  }

  readonly #memory: Charged;
  #sums: Float64Array = new Float64Array(0);
  /** AVG: the count per group. SUM keeps only `#has` (1 byte a group: it stays in cache). */
  #counts: Float64Array = new Float64Array(0);
  #has: Uint8Array = new Uint8Array(0);
  #activeGroups = 0;
  #allHas = false;
  /**
   * AVG only: the sum of squared deviations (float8_accum's Sxx, Youngs–Cramer). AVG does not
   * output it, but PostgreSQL raises 22003 when it overflows from finite inputs.
   * Omitted when `safeAverage` is proven by a whole-scan certificate (N <= 2^26, |v| <= 1e120).
   */
  #squares: Float64Array = new Float64Array(0);
  constructor(
    readonly type: PhysicalType,
    charge: ByteCharge,
    readonly average: boolean,
    readonly safeAverage = false,
    /**
     * An overflow makes the group NULL (ir.ts `AggregateCall.overflow`): `#has` is then
     * `OVERFLOWED` or the count is negative, and a total that is not finite keeps the fast loops
     * away from the group.
     */
    readonly overflowIsNull = false,
  ) {
    this.#memory = new Charged(charge);
  }
  grow(groups: number): void {
    if (groups > this.#activeGroups) {
      this.#activeGroups = groups;
      this.#allHas = false;
    }
    const before = this.#sums.length;
    if (groups <= before) return;
    let capacity: number;
    if (before === 0) {
      capacity = groups >= 64 ? 1 << (32 - Math.clz32(groups - 1)) : groups;
    } else if (before === 4096) {
      capacity = Math.max(groups, 16_384);
    } else {
      capacity = grownCapacity(before, groups);
    }
    this.#sums = this.#memory.float64(this.#sums, capacity);
    // SUM starts from −0, the additive identity (PostgreSQL's first value is the state, so
    // SUM(−0) is −0); AVG's sum starts from 0 (float8_accum's initial {0,0,0}).
    if (!this.average) this.#sums.fill(-0, before);
    if (this.average) {
      this.#counts = this.#memory.float64(this.#counts, capacity);
      if (!this.safeAverage) this.#squares = this.#memory.float64(this.#squares, capacity);
    } else this.#has = this.#memory.uint8(this.#has, capacity);
  }
  floatTransition(group: number): readonly [number, number, number] {
    return [this.#counts[group] ?? 0, this.#sums[group] ?? 0, this.#squares[group] ?? 0];
  }
  update(
    vector: Vector | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    if (vector === null) return;
    const reader = readerOf(vector);
    if (reader.empty) return;
    const values = rowValues(
      (reader.flat.data as { values: Float64Array | Float32Array }).values,
      reader,
      vector.length,
    );
    const validity = reader.validity;
    const sums = this.#sums;
    const has = this.#has;
    if (this.average) {
      this.#accumulate(values, validity, gids, rows, count, scalar);
      return;
    }
    // SUM(float4) adds in float4; SUM(float8) in float8.
    const float32 = this.type.kind === "float32";
    // Fast loops stop at the first non-finite sum (a predictable branch); the rest of the batch
    // takes the exact per-row rule.
    let k = 0;
    if (!float32 && validity === null) {
      if (scalar) {
        let sum = sums[0] ?? 0;
        for (; k < count; k++) {
          const next = sum + (values[rows[k] ?? 0] ?? 0);
          if (next - next !== 0) break;
          sum = next;
        }
        sums[0] = sum;
        if (k > 0) has[0] = 1;
      } else {
        if (!this.#allHas && this.#activeGroups > 0 && this.#activeGroups <= 64) {
          let all = true;
          for (let g = 0; g < this.#activeGroups; g++) {
            if (has[g] !== 1) {
              all = false;
              break;
            }
          }
          if (all) this.#allHas = true;
        }
        k = this.#allHas
          ? sumDenseNoHas(sums, values, gids, rows, count)
          : sumDense(sums, has, values, gids, rows, count);
      }
    }
    if (k < count) {
      this.#allHas = false;
      this.#exact(values, validity, gids, rows, k, count, scalar, float32);
    }
  }
  /** COUNT(*) plus SUM(float8), with independent state and the original row order. */
  updateCounted(
    counts: Float64Array,
    vector: Vector,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    if (
      this.average ||
      this.type.kind !== "float64" ||
      vector.form !== "flat" ||
      vector.data.layout !== "f64" ||
      vector.validity !== null
    )
      return false;
    const values = vector.data.values,
      sums = this.#sums,
      has = this.#has;
    const k = countedSumDense(counts, sums, has, values, gids, rows, count);
    // The ordinary COUNT runs before the whole SUM. Finish its suffix before SUM can throw.
    for (let j = k; j < count; j++) {
      const g = gids[rows[j] ?? 0] ?? 0;
      counts[g] = (counts[g] ?? 0) + 1;
    }
    if (k < count) this.#exact(values, null, gids, rows, k, count, false, false);
    return true;
  }

  /** Two plain SUM(float8)s. The first aggregate's errors still precede the second's. */
  updateTogether(
    other: FloatSumAccumulator,
    left: Vector,
    right: Vector,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    if (
      this === other ||
      this.average ||
      other.average ||
      this.type.kind !== "float64" ||
      other.type.kind !== "float64" ||
      left.form !== "flat" ||
      right.form !== "flat" ||
      left.data.layout !== "f64" ||
      right.data.layout !== "f64" ||
      left.validity !== null ||
      right.validity !== null
    )
      return false;
    const a = left.data.values,
      b = right.data.values;
    const k = twoSumsDense(this.#sums, this.#has, other.#sums, other.#has, a, b, gids, rows, count);
    if (k < count) {
      this.#exact(a, null, gids, rows, k, count, false, false);
      other.#exact(b, null, gids, rows, k, count, false, false);
    }
    return true;
  }

  /** COUNT(*) + SUM(float8) + certified safe AVG(float8) in one pass. */
  updateCountedWithSafeAvg(
    counts: Float64Array,
    avg: FloatSumAccumulator,
    sumVector: Vector,
    avgVector: Vector,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    if (
      this.average ||
      !avg.safeAverage ||
      this.type.kind !== "float64" ||
      avg.type.kind !== "float64" ||
      sumVector.form !== "flat" ||
      avgVector.form !== "flat" ||
      sumVector.data.layout !== "f64" ||
      avgVector.data.layout !== "f64" ||
      sumVector.validity !== null ||
      avgVector.validity !== null
    )
      return false;
    const sumValues = sumVector.data.values;
    const avgValues = avgVector.data.values;
    if (sumVector === avgVector) {
      countedSumAvgSameDense(
        counts,
        this.#sums,
        this.#has,
        avg.#sums,
        avg.#counts,
        sumValues,
        gids,
        rows,
        count,
      );
      return true;
    }
    const k = countedSumAvgDiffDense(
      counts,
      this.#sums,
      this.#has,
      avg.#sums,
      avg.#counts,
      sumValues,
      avgValues,
      gids,
      rows,
      count,
    );
    if (k < count) {
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      for (let j = k; j < count; j++) {
        const g = gids[rows[j] as number] as number;
        counts[g] = (counts[g] as number) + 1;
      }
      this.#exact(sumValues, null, gids, rows, k, count, false, false);
      for (let j = k; j < count; j++) {
        const i = rows[j] as number;
        const g = gids[i] as number;
        avg.#sums[g] = (avg.#sums[g] as number) + (avgValues[i] as number);
        avg.#counts[g] = (avg.#counts[g] as number) + 1;
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    }
    return true;
  }

  /** SUM(float8) + certified safe AVG(float8) on the same flat f64 column. */
  updateWithSafeAvg(
    avg: FloatSumAccumulator,
    left: Vector,
    right: Vector,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    if (
      this === avg ||
      this.average ||
      !avg.safeAverage ||
      left !== right ||
      this.type.kind !== "float64" ||
      avg.type.kind !== "float64" ||
      left.form !== "flat" ||
      left.data.layout !== "f64" ||
      left.validity !== null
    )
      return false;
    sumAndSafeAvgSameDense(
      this.#sums,
      this.#has,
      avg.#sums,
      avg.#counts,
      left.data.values,
      gids,
      rows,
      count,
    );
    return true;
  }

  /**
   * AVG(float4 / float8): PostgreSQL's float8_accum, in float8. N += 1, Sx += v, and from the
   * second value Sxx += (v·N − Sx)² / (N·(N − 1)); an infinite Sx or Sxx is 22003 when the old Sx
   * and v are finite, and otherwise makes Sxx NaN; a first value that is NaN or ±∞ makes Sxx NaN.
   */
  #accumulate(
    values: Float64Array,
    validity: Validity | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    const sums = this.#sums;
    const counts = this.#counts;
    if (this.safeAverage) {
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (validity === null) {
        if (scalar) {
          let sum = sums[0] as number;
          if (rows === IDENTITY) {
            for (let k = 0; k < count; k++) sum += values[k] as number;
          } else {
            for (let k = 0; k < count; k++) sum += values[rows[k] as number] as number;
          }
          sums[0] = sum;
          counts[0] = (counts[0] as number) + count;
        } else {
          averageDenseSafe(sums, counts, values, gids, rows, count);
        }
        return;
      }
      if (scalar) {
        let sum = sums[0] as number;
        let n = counts[0] as number;
        for (let k = 0; k < count; k++) {
          const i = rows[k] as number;
          if (((validity[i >>> 5] as number) & (1 << (i & 31))) === 0) continue;
          sum += values[i] as number;
          n += 1;
        }
        sums[0] = sum;
        counts[0] = n;
        return;
      }
      for (let k = 0; k < count; k++) {
        const i = rows[k] as number;
        if (((validity[i >>> 5] as number) & (1 << (i & 31))) === 0) continue;
        const g = gids[i] as number;
        sums[g] = (sums[g] as number) + (values[i] as number);
        counts[g] = (counts[g] as number) + 1;
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
      return;
    }
    const squares = this.#squares;
    // The common case, tight; it stops at the first non-finite state for the exact loop below.
    let k =
      !scalar && validity === null
        ? averageDense(sums, counts, squares, values, gids, rows, count)
        : 0;
    for (; k < count; k++) {
      const i = rows[k] ?? 0;
      if (validity !== null && ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) continue;
      const g = scalar ? 0 : (gids[i] ?? 0);
      const v = values[i] ?? 0;
      const before = counts[g] ?? 0;
      if (before < 0) continue;
      const n = before + 1;
      const old = sums[g] ?? 0;
      const sum = old + v;
      let sxx = squares[g] ?? 0;
      if (before > 0) {
        const t = v * n - sum;
        sxx += (t * t) / (n * before);
        // Rare (a non-finite state), so the branch predicts.
        if (sum - sum !== 0 || sxx - sxx !== 0) {
          if (sum === Infinity || sum === -Infinity || sxx === Infinity || sxx === -Infinity) {
            if (old !== Infinity && old !== -Infinity && v !== Infinity && v !== -Infinity) {
              if (!this.overflowIsNull)
                throw new NumericOutOfRangeError("value out of range: overflow");
              sums[g] = NaN;
              counts[g] = -1;
              continue;
            }
            sxx = NaN;
          }
        }
      } else if (v - v !== 0) sxx = NaN;
      sums[g] = sum;
      counts[g] = n;
      squares[g] = sxx;
    }
  }
  /**
   * Rows from … count − 1, one at a time with PostgreSQL's float8pl / float4pl rule: an infinite
   * sum of two finite operands is 22003; NaN and infinite inputs propagate.
   */
  #exact(
    values: Float64Array,
    validity: Validity | null,
    gids: Int32Array,
    rows: Uint16Array,
    from: number,
    count: number,
    scalar: boolean,
    float32: boolean,
  ): void {
    const sums = this.#sums;
    const has = this.#has;
    for (let k = from; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!validAt(validity, i)) continue;
      const g = scalar ? 0 : (gids[i] ?? 0);
      const old = sums[g] ?? 0;
      const v = values[i] ?? 0;
      const sum = float32 ? Math.fround(old + v) : old + v;
      if (
        (sum === Infinity || sum === -Infinity) &&
        old !== Infinity &&
        old !== -Infinity &&
        v !== Infinity &&
        v !== -Infinity
      ) {
        if (!this.overflowIsNull) throw new NumericOutOfRangeError("value out of range: overflow");
        has[g] = OVERFLOWED;
      }
      sums[g] = sum;
      if (has[g] !== OVERFLOWED) has[g] = 1;
    }
  }
  /** SUM: which of `count` groups have a total. */
  #present(from: number, count: number): Uint8Array {
    return this.#has
      .subarray(from, from + count)
      .map((state) => (state === OVERFLOWED ? 0 : state));
  }
  outputBytes(_from: number, count: number): number {
    return validityBytes(count) + 8 * count;
  }
  emit(from: number, count: number): FlatVector {
    const validity = this.average
      ? validityFromCounts(this.#counts, from, count)
      : this.overflowIsNull
        ? validityFrom(this.#present(from, count), 0, count)
        : validityFrom(this.#has, from, count);
    if (this.type.kind === "float32") {
      const out = Float32Array.from(this.#sums.subarray(from, from + count));
      return {
        form: "flat",
        type: this.type,
        length: count,
        validity,
        data: { layout: "f32", values: out },
      };
    }
    const out = this.#sums.slice(from, from + count);
    if (this.average) {
      const counts = this.#counts;
      for (let k = 0; k < count; k++) out[k] = (out[k] ?? 0) / (counts[from + k] ?? 1);
    }
    return {
      form: "flat",
      type: this.type,
      length: count,
      validity,
      data: { layout: "f64", values: out },
    };
  }
  emitAt(ids: Int32Array): FlatVector {
    const count = ids.length;
    const present = new Uint8Array(count);
    const out = new Float64Array(count);
    const sums = this.#sums;
    if (this.average) {
      const counts = this.#counts;
      for (let k = 0; k < count; k++) {
        const g = ids[k] ?? 0;
        const n = counts[g] ?? 0;
        present[k] = n > 0 ? 1 : 0;
        out[k] = (sums[g] ?? 0) / (n > 0 ? n : 1);
      }
    } else {
      const has = this.#has;
      for (let k = 0; k < count; k++) {
        const g = ids[k] ?? 0;
        present[k] = has[g] === OVERFLOWED ? 0 : (has[g] ?? 0);
        out[k] = sums[g] ?? -0;
      }
    }
    const validity = validityFrom(present, 0, count);
    if (this.type.kind === "float32") {
      return {
        form: "flat",
        type: this.type,
        length: count,
        validity,
        data: { layout: "f32", values: Float32Array.from(out) },
      };
    }
    return {
      form: "flat",
      type: this.type,
      length: count,
      validity,
      data: { layout: "f64", values: out },
    };
  }
  rankColumn(): RankColumn | null {
    if (this.average || this.type.kind !== "float64" || this.overflowIsNull) return null;
    return { kind: "f64", values: this.#sums, has: this.#has };
  }
  /** float8_accum's final for a variance or deviation of `group`, or null for too few values. */
  protected variance(group: number, fn: VarianceFn): number | null {
    return float8Variance(fn, Math.max(0, this.#counts[group] ?? 0), this.#squares[group] ?? 0);
  }
  close(): void {
    this.#memory.close();
  }
}

/**
 * VAR_* and STDDEV_* of REAL and DOUBLE PRECISION: AVG's float8_accum state (Youngs–Cramer),
 * with PostgreSQL's finals over its sum of squared deviations.
 */
class FloatVarianceAccumulator extends FloatSumAccumulator {
  constructor(
    type: PhysicalType,
    charge: ByteCharge,
    readonly fn: VarianceFn,
    overflowIsNull = false,
  ) {
    super(type, charge, true, false, overflowIsNull);
  }
  override emit(from: number, count: number): FlatVector {
    return this.#finals(count, (k) => from + k);
  }
  override emitAt(ids: Int32Array): FlatVector {
    return this.#finals(ids.length, (k) => ids[k] ?? 0);
  }
  #finals(count: number, group: (row: number) => number): FlatVector {
    const present = new Uint8Array(count);
    const values = new Float64Array(count);
    for (let k = 0; k < count; k++) {
      const value = this.variance(group(k), this.fn);
      if (value === null) continue;
      present[k] = 1;
      values[k] = value;
    }
    return {
      form: "flat",
      type: this.type,
      length: count,
      validity: validityFrom(present, 0, count),
      data: { layout: "f64", values },
    };
  }
}

// ---------------------------------------------------------------------------------------------
// NUMERIC sums and averages

const HAS = 1;
const NAN = 2;
const POS = 4;
const NEG = 8;
/** Scale of the whole state: not yet known, or not uniform. */
const SCALE_NONE = -2;
const SCALE_MIXED = -1;

/** Batch-local grouped NUMERIC folding: every integer partial is below 2^51. */
const FIXED_GROUPS = 1024;
const FIXED_COEFFICIENT = 1e12;

/** Coefficients under it, added up as numbers with their rounding, fit 128 bits with their sign. */
const CARRY_LIMIT = 2 ** 126;
/** PostgreSQL's largest NUMERIC has 147,455 digits: 61,229 bytes, and the count's bits. */
const LARGEST_SUM_BYTES = 64 * 1024;
/** What a coefficient grows by, at most, when its scale is raised by `digits`. */
const scaleBytes = (digits: number): number => 8 + Math.ceil(0.4153 * digits);

class DecimalSumAccumulator implements Accumulator {
  static readonly #checkPage: EncodedPageCheck = (view) =>
    view.allNull ||
    (view.tag === ValueTag.dec64 &&
      view.specials === null &&
      view.scales === null &&
      view.safe &&
      view.boundSafe);
  readonly pageCheck: EncodedPageCheck = DecimalSumAccumulator.#checkPage;
  static readonly #page: EncodedPageKernel<Accumulator> = (
    state,
    view,
    entry,
    _type,
    _dictionary,
    rows,
    from,
    to,
  ) => {
    if (view.allNull || from === to) return undefined;
    const sum = state as DecimalSumAccumulator;
    const scale = view.scale;
    if (view.kind === PageEncoding.constant) {
      const count = countPageRows(view, entry.firstRow, rows, from, to);
      if (count > 0) sum.#addPageSpan(scale, count, 0, view.baseNumber);
      return undefined;
    }
    if (view.checkpoints !== null) {
      const shift = sum.#preparePageScale(scale);
      if (shift === 0) {
        const count = sumDeltaDec64Page(view, rows, from, to, entry.firstRow, (part) =>
          sum.#sums.add(0, part),
        );
        if (count > 0) {
          sum.#flags[0] = (sum.#flags[0] ?? 0) | HAS;
          sum.#sums.has[0] = 1;
          sum.#counts[0] = (sum.#counts[0] ?? 0) + count;
        }
      } else {
        let total = 0n;
        const count = sumDeltaDec64Page(view, rows, from, to, entry.firstRow, (part) => {
          total += BigInt(part);
        });
        if (count > 0) {
          sum.#flags[0] = (sum.#flags[0] ?? 0) | HAS;
          sum.#sums.has[0] = 1;
          sum.#counts[0] = (sum.#counts[0] ?? 0) + count;
          sum.#sums.addBigInt(0, total * 10n ** BigInt(shift));
        }
      }
      return undefined;
    }
    const result =
      view.width === 1
        ? sumDec64For8Page(view, rows, from, to, entry.firstRow)
        : view.width === 2
          ? sumDec64For16Page(view, rows, from, to, entry.firstRow)
          : sumDec64For32Page(view, rows, from, to, entry.firstRow);
    if (result.count > 0) sum.#addPageSpan(scale, result.count, result.deltaSum, view.baseNumber);
    return undefined;
  };
  pageKernel(type: PhysicalType, entry: PageEntry): EncodedPageKernel<Accumulator> | null {
    const kind = entry.encoding & ~PageEncoding.gzip;
    return type.kind === "decimal" &&
      (kind === PageEncoding.constant || kind === PageEncoding.frameOfReference)
      ? DecimalSumAccumulator.#page
      : null;
  }
  acceptsGroupSummary(record: GroupAggregateRecord): boolean {
    return record.sum !== null && record.sum.resultScale - record.sum.coefficientScale <= 1000;
  }
  addGroupSummary(record: GroupAggregateRecord): void {
    if (record.nonNullCount === 0) return;
    const sum = record.sum;
    if (sum === null) throw new Error("Decimal group summary missing sum capability");
    let f = (this.#flags[0] ?? 0) | HAS;
    if (sum.nanCount > 0) f |= NAN;
    if (sum.positiveInfinityCount > 0) f |= POS;
    if (sum.negativeInfinityCount > 0) f |= NEG;
    this.#flags[0] = f;
    this.#counts[0] = (this.#counts[0] ?? 0) + record.nonNullCount;
    const specials = sum.nanCount + sum.positiveInfinityCount + sum.negativeInfinityCount;
    if (record.nonNullCount > specials) {
      const shift = this.#preparePageScale(sum.resultScale);
      const totalShift = shift + (sum.resultScale - sum.coefficientScale);
      const raw = groupAggregateCoefficient(sum.coefficientBytes);
      const aligned = totalShift === 0 ? raw : raw * 10n ** BigInt(totalShift);
      this.#sums.has[0] = 1;
      this.#sums.addBigInt(0, aligned);
    }
  }
  /** Aligns scalar group 0 to at least `scale` and returns the power-of-10 shift for incoming values. */
  #preparePageScale(scale: number): number {
    if (this.#scale === SCALE_NONE) {
      this.#scale = scale;
      return 0;
    }
    if (this.#scale === scale) return 0;
    if (this.#scale >= 0) {
      this.#setScale(0, this.#scale);
      this.#scale = SCALE_MIXED;
    }
    if ((this.#sums.has[0] ?? 0) === 0) {
      this.#setScale(0, scale);
      return 0;
    }
    const current = this.#scales[0] ?? 0;
    if (scale > current) {
      this.#rescale(0, scale);
      return 0;
    }
    return current - scale;
  }
  /** Folds `count` non-null dec64 values with exact sum `count * base + deltaSum` at `scale`. */
  #addPageSpan(scale: number, count: number, deltaSum: number, base: number): void {
    const shift = this.#preparePageScale(scale);
    this.#flags[0] = (this.#flags[0] ?? 0) | HAS;
    this.#sums.has[0] = 1;
    this.#counts[0] = (this.#counts[0] ?? 0) + count;
    if (shift === 0) {
      if (deltaSum !== 0) this.#sums.add(0, deltaSum);
      if (base !== 0) {
        const absBase = base < 0 ? -base : base;
        if (absBase * count <= LIMIT) this.#sums.add(0, base * count);
        else this.#sums.addBigInt(0, BigInt(base) * BigInt(count));
      }
      return;
    }
    const total = BigInt(base) * BigInt(count) + BigInt(deltaSum);
    this.#sums.addBigInt(0, total * 10n ** BigInt(shift));
  }
  save(group: number, row: StateRow): void {
    this.#sums.save(group, row);
    // Uniform batches keep scale in the shared fast-path field; the per-group array
    // is dormant until mixed scales arrive. Save the effective transition scale.
    row.number(this.#scale >= 0 ? this.#scale : (this.#scales[group] ?? 0));
    row.number(this.#flags[group] ?? 0);
    row.number(this.#counts[group] ?? 0);
  }
  restore(group: number, row: StateReader): void {
    this.grow(group + 1);
    this.#sums.restore(group, row);
    this.#setScale(group, row.number());
    this.#flags[group] = row.number();
    this.#counts[group] = row.number();
    this.#scale = SCALE_MIXED;
  }

  growthBytes(
    groups: number,
    vector: Vector | null,
    rows: number,
    selection?: Selection | null,
  ): number {
    return (
      this.#sums.growthBytes(groups) +
      arrayGrowth(this.#flags.length, groups, 11) +
      (grownCapacity(this.#flags.length, groups) <= FIXED_GROUPS && groups > this.#flags.length
        ? arrayGrowth(this.#partials.length, groups, 18)
        : 0) +
      this.#offsetGrowth(groups, vector, rows, selection)
    );
  }
  /**
   * What the sums past 128 bits may take after a batch. None are made while the batch's values,
   * aligned and added to the largest sum so far, stay within them. Past that a group takes at most
   * what its values take aligned, and what its sum gains when its own scale is raised.
   */
  #offsetGrowth(
    groups: number,
    vector: Vector | null,
    rows: number,
    selection?: Selection | null,
  ): number {
    const reader = vector === null ? null : readerOf(vector);
    if (reader?.empty === true || rows <= 0) return 0;
    const sums = this.#sums,
      touched = Math.min(rows, groups),
      most = touched * LARGEST_SUM_BYTES + sums.offsetArrayBytes(groups),
      declared = this.#precision === null ? Infinity : 10 ** this.#precision;
    // An argument that is computed later has only its type, and its values can be of any form.
    if (reader === null) return most;
    const data = reader.flat.data as DecimalData,
      coefficients = data.coefficients,
      active = selection?.rows ?? null;
    let least = data.scale ?? Infinity,
      scale = data.scale ?? 0;
    if (data.scale === null)
      for (let k = 0; k < rows; k++) {
        const i = active === null ? k : (active[k] ?? 0);
        if (!validAt(reader.validity, i)) continue;
        const slot = slotAt(reader, i);
        if (specialAt(data, slot) !== 0) continue;
        const s = scaleAt(data, slot);
        if (s < least) least = s;
        if (s > scale) scale = s;
      }
    if (least === Infinity) return 0;
    const to = Math.max(scale, this.#mostScale);
    if (coefficients.repr !== "wide" && sums.wide === null) {
      const largest = Math.min(
        coefficients.repr === "safe" ? 2 ** 53 : 2 ** (coefficients.repr === "int64" ? 63 : 127),
        declared,
      );
      if (this.#aligned(to) + rows * largest * 10 ** (to - least) < CARRY_LIMIT) return 0;
    }
    let bytes = 0;
    if (coefficients.repr !== "wide") bytes = rows * (16 + scaleBytes(to - least));
    else
      for (let k = 0; k < rows; k++) {
        const i = active === null ? k : (active[k] ?? 0);
        if (!validAt(reader.validity, i)) continue;
        const slot = slotAt(reader, i);
        bytes +=
          bigintBytes(coefficients.values[slot] ?? 0n) + scaleBytes(to - scaleAt(data, slot));
      }
    // A carry that overflows makes the least offset, and a sum of many values has two bytes more.
    const raised = scaleBytes(Math.max(0, to - this.#leastScale));
    return Math.min(
      most,
      bytes + touched * (bigintBytes(TWO128) + 16 + raised) + sums.offsetArrayBytes(groups),
    );
  }
  /** No |sum| is past this once every group has the scale `to`, while no offset exists. */
  #aligned(to: number): number {
    return this.#scale === SCALE_NONE
      ? 0
      : this.#sums.magnitude * 10 ** Math.max(0, to - this.#leastScale);
  }
  /** The scales of the groups so far, which one that all share is not in `#scales` for. */
  get #leastScale(): number {
    return this.#scale >= 0 ? this.#scale : this.#least;
  }
  get #mostScale(): number {
    return this.#scale >= 0 ? this.#scale : this.#most;
  }
  #setScale(g: number, scale: number): void {
    this.#scales[g] = scale;
    if (scale < this.#least) this.#least = scale;
    if (scale > this.#most) this.#most = scale;
  }

  readonly #memory: Charged;
  readonly #sums: ExactSums;
  #scales: Uint16Array = new Uint16Array(0);
  #flags: Uint8Array = new Uint8Array(0);
  #counts: Float64Array = new Float64Array(0);
  /** Scratch only: no transition fields, and never live across a suspension. */
  #partials: Float64Array = new Float64Array(0);
  #partialWords: Uint32Array = new Uint32Array(0);
  #batchCounts: Uint16Array = new Uint16Array(0);
  /** The scale every group with a value has, or SCALE_NONE / SCALE_MIXED. */
  #scale = SCALE_NONE;
  #least = Infinity;
  #most = 0;
  /** |coefficient| < 10^precision, accounting for a negative declared scale stored at scale 0. */
  readonly #precision: number | null;
  constructor(
    readonly type: PhysicalType,
    inputType: PhysicalType,
    charge: ByteCharge,
    readonly average: boolean,
  ) {
    this.#memory = new Charged(charge);
    this.#sums = new ExactSums(charge);
    this.#precision =
      inputType.kind === "decimal" && inputType.precision !== null
        ? inputType.precision + Math.max(0, -(inputType.scale ?? 0))
        : null;
  }
  grow(groups: number): void {
    this.#sums.grow(groups);
    if (groups <= this.#flags.length) return;
    const capacity = grownCapacity(this.#flags.length, groups);
    this.#scales = this.#memory.uint16(this.#scales, capacity);
    this.#flags = this.#memory.uint8(this.#flags, capacity);
    this.#counts = this.#memory.float64(this.#counts, capacity);
    if (capacity > 1 && capacity <= FIXED_GROUPS) {
      this.#partials = this.#memory.float64(this.#partials, capacity);
      this.#partialWords = this.#memory.uint32(this.#partialWords, 2 * capacity);
      this.#batchCounts = this.#memory.uint16(this.#batchCounts, capacity);
    }
  }
  update(
    vector: Vector | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    if (vector === null) return;
    const reader = readerOf(vector);
    if (reader.empty) return;
    const data = reader.flat.data as DecimalData;
    const uniform = data.specials === null ? batchUniformScale(reader, data, rows, count) : null;
    if (uniform !== null && (this.#scale === SCALE_NONE || this.#scale === uniform)) {
      if (this.#uniformBatch(reader, data, uniform, gids, rows, count, scalar)) return;
    }
    this.#rowByRow(reader, data, gids, rows, count, scalar);
  }
  /** Every row has the state's scale: add coefficients directly. False if it does not apply. */
  #uniformBatch(
    reader: Reader,
    data: DecimalData,
    scale: number,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): boolean {
    const coefficients = data.coefficients;
    if (coefficients.repr === "wide") return false;
    const sums = this.#sums;
    const flags = this.#flags;
    const counts = this.#counts;
    const validity = reader.validity;
    this.#scale = scale;
    if (coefficients.repr === "safe") {
      const values = coefficients.values;
      const precision = this.#precision;
      if (
        scalar &&
        reader.codes === null &&
        reader.stride === 1 &&
        precision !== null &&
        precision <= 12
      ) {
        // The fused SUM: |c| < 10^12, so a batch of ≤ 2,048 sums below 2^51 exactly.
        let n = count;
        let total: number;
        if (validity === null)
          total =
            rows === IDENTITY ? exactSumIdentity(values, count) : exactSumRows(values, rows, count);
        else {
          total = exactSumValid(values, rows, count, validity);
          n = validCount;
        }
        if (n > 0) {
          flags[0] = (flags[0] ?? 0) | HAS;
          sums.has[0] = 1;
          counts[0] = (counts[0] ?? 0) + n;
          sums.add(0, total);
        }
        return true;
      }
      if (!scalar && reader.codes === null && reader.stride === 1) {
        if (this.#groupBatch(values, validity, gids, rows, count)) return true;
        addFlat(sums, values, validity, gids, rows, count);
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          if (!validAt(validity, i)) continue;
          const g = gids[i] ?? 0;
          flags[g] = (flags[g] ?? 0) | HAS;
          counts[g] = (counts[g] ?? 0) + 1;
        }
        return true;
      }
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        if (!validAt(validity, i)) continue;
        const g = scalar ? 0 : (gids[i] ?? 0);
        flags[g] = (flags[g] ?? 0) | HAS;
        sums.has[g] = 1;
        counts[g] = (counts[g] ?? 0) + 1;
        sums.add(g, values[slotAt(reader, i)] ?? 0);
      }
      return true;
    }
    // int64 / int128 tiers: straight into the carry limbs.
    const words = coefficients.repr === "int64" ? int64Words(coefficients.values) : null;
    if (
      !scalar &&
      words !== null &&
      reader.codes === null &&
      reader.stride === 1 &&
      this.#groupWords(words, validity, gids, rows, count)
    )
      return true;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!validAt(validity, i)) continue;
      const g = scalar ? 0 : (gids[i] ?? 0);
      flags[g] = (flags[g] ?? 0) | HAS;
      sums.has[g] = 1;
      counts[g] = (counts[g] ?? 0) + 1;
      const slot = slotAt(reader, i);
      if (words !== null) sums.spillWords(g, words, slot);
      else if (coefficients.repr === "int128") sums.addCarry(g, coefficients.limbs, slot);
    }
    return true;
  }
  /**
   * Certify the actual active coefficients before committing any transition. With at most
   * BATCH_ROWS values and |c| < 10^12, every partial prefix is an exactly representable integer
   * below 2^51. NUMERIC addition is exact, so folding that partial into ExactSums once per group
   * preserves PostgreSQL's sum and display scale; no float transition is reassociated.
   * A failed certificate leaves only disposable scratch and falls back to the ordinary path.
   */
  #groupBatch(
    values: Float64Array,
    validity: Validity | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    const groups = this.#flags.length;
    if (groups > FIXED_GROUPS || this.#partials.length < groups || count > BATCH_ROWS) return false;
    const partials = this.#partials;
    const ns = this.#batchCounts;
    partials.fill(0, 0, groups);
    ns.fill(0, 0, groups);
    if (validity === null && rows === IDENTITY) {
      if (this.#precision !== null && this.#precision <= 12) {
        for (let i = 0; i < count; i++) {
          const g = gids[i] ?? 0;
          partials[g] = (partials[g] ?? 0) + (values[i] ?? 0);
          ns[g] = (ns[g] ?? 0) + 1;
        }
      } else {
        for (let i = 0; i < count; i++) {
          const v = values[i] ?? 0;
          if (!(Math.abs(v) < FIXED_COEFFICIENT)) return false;
          const g = gids[i] ?? 0;
          partials[g] = (partials[g] ?? 0) + v;
          ns[g] = (ns[g] ?? 0) + 1;
        }
      }
    } else if (validity === null) {
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const v = values[i] ?? 0;
        if (!(Math.abs(v) < FIXED_COEFFICIENT)) return false;
        const g = gids[i] ?? 0;
        partials[g] = (partials[g] ?? 0) + v;
        ns[g] = (ns[g] ?? 0) + 1;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        if (!validAt(validity, i)) continue;
        const v = values[i] ?? 0;
        if (!(Math.abs(v) < FIXED_COEFFICIENT)) return false;
        const g = gids[i] ?? 0;
        partials[g] = (partials[g] ?? 0) + v;
        ns[g] = (ns[g] ?? 0) + 1;
      }
    }
    const counts = this.#counts;
    for (let g = 0; g < groups; g++) if ((counts[g] ?? 0) > MAX_SAFE - (ns[g] ?? 0)) return false;
    const flags = this.#flags;
    const sums = this.#sums;
    const sumsHas = sums.has;
    for (let g = 0; g < groups; g++) {
      const n = ns[g] ?? 0;
      if (n === 0) continue;
      flags[g] = (flags[g] ?? 0) | HAS;
      sumsHas[g] = 1;
      counts[g] = (counts[g] ?? 0) + n;
      sums.add(g, partials[g] ?? 0);
    }
    return true;
  }
  /** Exact signed-int64 batch prefixes. No transition is committed until every prefix
   * and count fits. A signed overflow restarts the original batch on the exact carry path;
   * neither a wrapped partial nor a partially committed group can escape. The supported
   * little-endian limb layout is the same contract as kernels/limbs.ts.
   */
  #groupWords(
    words: Uint32Array,
    validity: Validity | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
  ): boolean {
    const groups = this.#flags.length;
    if (groups > FIXED_GROUPS || this.#partialWords.length < 2 * groups || count > BATCH_ROWS)
      return false;
    const partials = this.#partialWords,
      ns = this.#batchCounts;
    partials.fill(0);
    ns.fill(0);
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!validAt(validity, i)) continue;
      const g = gids[i] ?? 0,
        at = 2 * g;
      const oldHi = (partials[at + 1] ?? 0) | 0;
      const hi = (words[2 * i + 1] ?? 0) | 0;
      const lo = (partials[at] ?? 0) + (words[2 * i] ?? 0);
      const sumHi = (oldHi + hi + (lo >= 4294967296 ? 1 : 0)) | 0;
      if (((oldHi ^ sumHi) & (hi ^ sumHi)) < 0) return false;
      partials[at] = lo;
      partials[at + 1] = sumHi;
      ns[g] = (ns[g] ?? 0) + 1;
    }
    for (let g = 0; g < groups; g++)
      if ((this.#counts[g] ?? 0) > MAX_SAFE - (ns[g] ?? 0)) return false;
    for (let g = 0; g < groups; g++) {
      const n = ns[g] ?? 0;
      if (n === 0) continue;
      this.#flags[g] = (this.#flags[g] ?? 0) | HAS;
      this.#sums.has[g] = 1;
      this.#counts[g] = (this.#counts[g] ?? 0) + n;
      this.#sums.spillWords(g, partials, g);
    }
    return true;
  }
  /** Any scales, specials and tiers: align each value to its group's scale. */
  #rowByRow(
    reader: Reader,
    data: DecimalData,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    const sums = this.#sums;
    const flags = this.#flags;
    const counts = this.#counts;
    const scales = this.#scales;
    const validity = reader.validity;
    if (this.#scale >= 0) {
      // Groups so far share one scale; per-group scales start from it.
      for (let g = 0; g < this.#flags.length; g++) this.#setScale(g, this.#scale);
    }
    this.#scale = SCALE_MIXED;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!validAt(validity, i)) continue;
      const g = scalar ? 0 : (gids[i] ?? 0);
      const slot = slotAt(reader, i);
      counts[g] = (counts[g] ?? 0) + 1;
      const special = specialAt(data, slot);
      if (special !== 0) {
        flags[g] = (flags[g] ?? 0) | HAS | (special === 1 ? NAN : special === 2 ? POS : NEG);
        continue;
      }
      const s = scaleAt(data, slot);
      if ((sums.has[g] ?? 0) === 0) {
        this.#setScale(g, s);
        sums.has[g] = 1;
      } else if (s > (scales[g] ?? 0)) this.#rescale(g, s);
      flags[g] = (flags[g] ?? 0) | HAS;
      const shift = (scales[g] ?? 0) - s;
      const c = data.coefficients;
      if (c.repr === "safe" && shift <= 15) {
        const v = (c.values[slot] ?? 0) * (POW10[shift] ?? 1);
        if (v <= MAX_SAFE && v >= -MAX_SAFE) {
          sums.add(g, v);
          continue;
        }
      }
      // Exact: the coefficient as limbs, aligned, into the carry; past 128 bits as a BigInt.
      if (c.repr === "wide") {
        sums.addBig(g, (c.values[slot] ?? 0n) * 10n ** BigInt(shift));
        continue;
      }
      if (c.repr === "safe") setNumber(SCRATCH, 1, c.values[slot] ?? 0);
      else if (c.repr === "int64") setInt64(SCRATCH, 1, int64Words(c.values), slot);
      else SCRATCH.set(c.limbs.subarray(slot * 4, slot * 4 + 4), 4);
      if (scaleUp(SCRATCH, 1, shift)) sums.addCarry(g, SCRATCH, 1);
      else sums.addBig(g, coefficientAt(data, slot) * 10n ** BigInt(shift));
    }
  }
  /** Raises group g's scale to `scale`, multiplying its sum exactly. */
  #rescale(g: number, scale: number): void {
    const sums = this.#sums;
    const d = scale - (this.#scales[g] ?? 0);
    if (sums.total(g, SCRATCH, 2) && scaleUp(SCRATCH, 2, d)) sums.setLimbs(g, SCRATCH, 2);
    else sums.set(g, sums.big(g) * 10n ** BigInt(d));
    this.#setScale(g, scale);
  }
  outputBytes(from: number, count: number): number {
    // Scales, specials, presence and limbs per group; then the BigInts the output holds: every
    // AVG result (the sum's digits plus its division scale, at most ~20 more digits: 24 bytes),
    // or a SUM past 128 bits. Sizes come from what each group's state charged (`bigintBytes`).
    const fixed = validityBytes(count) + count * (16 + 2 + 1 + 1);
    if (!this.average) return fixed + this.#sums.wideOutputBytes(from, count);
    let bytes = fixed;
    for (let k = 0; k < count; k++)
      bytes += Math.max(this.#sums.offsetBytes(from + k), 48) + 24 + 8;
    return bytes;
  }
  fusedValues(vector: Vector, rows: Uint16Array, count: number): Float64Array | null {
    if (vector.form !== "flat" || vector.validity !== null || rows !== IDENTITY) return null;
    const data = vector.data as DecimalData;
    const precision = this.#precision;
    if (precision === null || precision > 12 || data.specials !== null) return null;
    let scale = data.scale;
    if (scale === null) {
      const scales = data.scales;
      if (scales === null || count === 0) return null;
      const s0 = scales[0] ?? 0;
      for (let i = 1; i < count; i++) {
        if (scales[i] !== s0) return null;
      }
      scale = s0;
    }
    if (this.#scale !== SCALE_NONE && this.#scale !== scale) return null;
    if (data.coefficients.repr !== "safe" || count > BATCH_ROWS) return null;
    this.#scale = scale;
    return data.coefficients.values;
  }
  addFused(total: number, count: number): void {
    if (count === 0) return;
    this.#flags[0] = (this.#flags[0] ?? 0) | HAS;
    this.#sums.has[0] = 1;
    this.#counts[0] = (this.#counts[0] ?? 0) + count;
    this.#sums.add(0, total);
  }
  emit(from: number, count: number): FlatVector {
    return this.emitAs(this.average, this.type, from, count);
  }
  emitAs(average: boolean, type: PhysicalType, from: number, count: number): FlatVector {
    const sums = this.#sums;
    const flags = this.#flags;
    const present = new Uint8Array(count);
    const specials = new Uint8Array(count);
    let anySpecial = false;
    for (let k = 0; k < count; k++) {
      const f = flags[from + k] ?? 0;
      present[k] = f & HAS ? 1 : 0;
      const special = f & NAN || (f & POS && f & NEG) ? 1 : f & POS ? 2 : f & NEG ? 3 : 0;
      specials[k] = special;
      if (special !== 0) anySpecial = true;
    }
    const validity = validityFrom(present, 0, count);
    const uniform = this.#scale >= 0 ? this.#scale : null;
    const scales = uniform === null ? this.#scales.slice(from, from + count) : null;
    if (average) return this.#average(type, from, count, validity, specials);
    let coefficients: DecimalData["coefficients"];
    if (sums.carried === 0 && sums.wide === null)
      coefficients = { repr: "safe", values: sums.sums.slice(from, from + count) };
    else {
      const limbs = new Uint32Array(4 * count);
      let fits = true;
      let wide = false;
      for (let k = 0; k < count; k++) {
        if (!sums.total(from + k, limbs, k)) wide = true;
        else if (!fitsInt64(limbs, k)) fits = false;
      }
      if (wide)
        coefficients = {
          repr: "wide",
          values: Array.from({ length: count }, (_, k) =>
            checkNumericRange(sums.big(from + k), uniform ?? this.#scales[from + k] ?? 0),
          ),
        };
      else if (fits) {
        const big = new BigInt64Array(count);
        const words = int64Words(big);
        for (let k = 0; k < count; k++) storeInt64(limbs, k, words, k);
        coefficients = { repr: "int64", values: big };
      } else coefficients = { repr: "int128", limbs };
    }
    return {
      form: "flat",
      type: type,
      length: count,
      validity,
      data: {
        layout: "decimal",
        scale: uniform,
        scales,
        coefficients,
        specials: anySpecial ? specials : null,
      },
    };
  }
  /** AVG(numeric): sum / count with PostgreSQL's division scale, per group. */
  /**
   * Computes AVG results of groups from `from` on into a cache, one group at a time, until
   * `count` are ready or `expired()` says the time slice is over (checked after every group whose
   * sum is past 128 bits, every 256 otherwise; at least one group per call). Returns how many
   * groups from `from` are ready: the operator emits those and resumes the rest after a yield.
   */
  prepare(from: number, count: number, expired: () => boolean): number {
    if (!this.average) return count;
    const cache = this.#prepared;
    if (cache.from !== from) this.#clearPrepared(from);
    const uniform = this.#scale >= 0 ? this.#scale : null;
    const sums = this.#sums;
    let since = 0;
    while (cache.coefficients.length < count) {
      const g = from + cache.coefficients.length;
      const f = this.#flags[g] ?? 0;
      let coefficient = 0n;
      let scale = 0;
      const special = f & NAN || f & POS || f & NEG;
      if (!special && (f & HAS) !== 0) {
        // Per group, once: BigInt here is O(groups), never O(rows). PostgreSQL range-checks the
        // sum itself before dividing (AVG(x, x) of the largest x is 22003, verified in PGlite).
        const sumScale = uniform ?? this.#scales[g] ?? 0;
        const sum = checkNumericRange(sums.big(g), sumScale);
        const outcome = numericDivide(0, sum, sumScale, 0, BigInt(this.#counts[g] ?? 1), 0);
        coefficient = checkNumericRange(outcome.coefficient, outcome.scale);
        scale = outcome.scale;
      }
      // Charged before it is kept (the governor's bigintBytes, plus its two array slots).
      const bytes = (coefficient === 0n ? 0 : bigintBytes(coefficient)) + 2 * SLOT_BYTES;
      this.#memory.take(bytes);
      cache.bytes += bytes;
      cache.coefficients.push(coefficient);
      cache.scales.push(scale);
      since += 1;
      if ((sums.offsetBytes(g) > 0 || since >= 256) && expired()) break;
      if (since >= 256) since = 0;
    }
    return cache.coefficients.length;
  }

  /**
   * AVG results prepared for groups `from …` (see `prepare`), and the bytes charged for them. The
   * operator prepares at most what its next output batch holds, and `#average` takes what that
   * batch holds. With several AVG columns the batch shrinks to the fewest any of them prepared
   * before the deadline, so the others keep the rest of theirs (less than one batch's worth
   * each, still charged) across the yield or backpressure that follows, for the next batch.
   * Close and abort clear it and return its charge.
   */
  readonly #prepared: { from: number; coefficients: bigint[]; scales: number[]; bytes: number } = {
    from: -1,
    coefficients: [],
    scales: [],
    bytes: 0,
  };

  /** Drops prepared results and their charge; the cache restarts at `from`. */
  #clearPrepared(from: number): void {
    const cache = this.#prepared;
    if (cache.bytes > 0) this.#memory.give(cache.bytes);
    cache.bytes = 0;
    cache.from = from;
    cache.coefficients.length = 0;
    cache.scales.length = 0;
  }

  #average(
    type: PhysicalType,
    from: number,
    count: number,
    validity: Validity | null,
    specials: Uint8Array,
  ): FlatVector {
    if (this.prepare(from, count, () => false) < count)
      throw new RangeError("AVG results were not prepared");
    const cache = this.#prepared;
    const coefficients = cache.coefficients.slice(0, count);
    const scales = Uint16Array.from(cache.scales.slice(0, count));
    // The output batch holds them now (charged as output): the cache and its charge go, and it
    // moves on to the groups after this batch.
    if (cache.coefficients.length === count) this.#clearPrepared(from + count);
    else {
      // A batch shorter than what was prepared keeps the rest for the next batch: with several
      // AVG columns, the batch shrinks to the fewest any of them prepared. Its charge is
      // re-derived from what stays.
      cache.coefficients.splice(0, count);
      cache.scales.splice(0, count);
      const kept = cache.coefficients.reduce(
        (n, c) => n + (c === 0n ? 0 : bigintBytes(c)) + 2 * SLOT_BYTES,
        0,
      );
      this.#memory.give(cache.bytes - kept);
      cache.bytes = kept;
      cache.from = from + count;
    }
    let anySpecial = false;
    for (let k = 0; k < count; k++) if (specials[k] !== 0) anySpecial = true;
    return {
      form: "flat",
      type: type,
      length: count,
      validity,
      data: {
        layout: "decimal",
        scale: null,
        scales,
        coefficients: { repr: "wide", values: coefficients },
        specials: anySpecial ? specials : null,
      },
    };
  }
  close(): void {
    this.#clearPrepared(-1);
    this.#memory.close();
    this.#sums.close();
  }
}

// ---------------------------------------------------------------------------------------------
// MIN / MAX

/** −1, 0, 1 for a − b, two signed 64-bit values as (high signed, low unsigned) words. */
function compareWords(ah: number, al: number, bh: number, bl: number): number {
  if (ah !== bh) return ah < bh ? -1 : 1;
  return al === bl ? 0 : al < bl ? -1 : 1;
}

const TWO32 = 4294967296;

/** The order MIN/MAX compare byte values in: an enum's labels as declared, anything else by byte. */
function orderBytes(
  type: PhysicalType,
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
): number {
  return type.kind === "enum"
    ? Math.sign(enumRank(type, a, aStart, aEnd) - enumRank(type, b, bStart, bEnd))
    : compareBytes(a, aStart, aEnd, b, bStart, bEnd);
}

/**
 * −1, 0, 1 for stored entry g against slot `slot` of `flat` (same type). NaN is greatest. int64
 * compares 32-bit words and NUMERIC aligns scales in 128-bit limbs: no BigInt per row, except for
 * a coefficient past 128 bits or an alignment that overflows 128 bits.
 */
function compareToStored(values: GroupValues, g: number, flat: FlatVector, slot: number): number {
  const data = flat.data;
  switch (data.layout) {
    case "bool":
    case "i32":
    case "f32":
    case "f64": {
      const a = values.number(g);
      const b = data.values[slot] ?? 0;
      if (a !== a) return b !== b ? 0 : 1;
      if (b !== b) return -1;
      return a < b ? -1 : a > b ? 1 : 0;
    }
    case "int64": {
      let bh: number;
      let bl: number;
      if (data.values.repr === "safe") {
        const v = data.values.values[slot] ?? 0;
        bh = Math.floor(v / TWO32);
        bl = v - bh * TWO32;
      } else {
        const words = int64Words(data.values.values);
        bl = words[slot * 2] ?? 0;
        bh = (words[slot * 2 + 1] ?? 0) | 0;
      }
      return compareWords(values.high(g), values.low(g), bh, bl);
    }
    case "decimal": {
      const rank = (special: number) =>
        special === 3 ? -1 : special === 0 ? 0 : special === 2 ? 1 : 2;
      const ra = rank(values.special(g));
      const rb = rank(specialAt(data, slot));
      if (ra !== rb || ra !== 0) return ra < rb ? -1 : ra > rb ? 1 : 0;
      const sa = values.scale(g);
      const sb = scaleAt(data, slot);
      const c = data.coefficients;
      if (sa === sb && values.isSafe(g) && c.repr === "safe") {
        const a = values.number(g);
        const b = c.values[slot] ?? 0;
        return a < b ? -1 : a > b ? 1 : 0;
      }
      if (!values.isHuge(g) && c.repr !== "wide") {
        values.loadCoefficient(g, SCRATCH, 6);
        if (c.repr === "safe") setNumber(SCRATCH, 7, c.values[slot] ?? 0);
        else if (c.repr === "int64") setInt64(SCRATCH, 7, int64Words(c.values), slot);
        else SCRATCH.set(c.limbs.subarray(slot * 4, slot * 4 + 4), 28);
        if (scaleUp(SCRATCH, 6, Math.max(0, sb - sa)) && scaleUp(SCRATCH, 7, Math.max(0, sa - sb)))
          return compareLimbs(SCRATCH, 6, SCRATCH, 7);
      }
      let a = values.big(g);
      let b = coefficientAt(data, slot);
      if (sa < sb) a *= 10n ** BigInt(sb - sa);
      else if (sb < sa) b *= 10n ** BigInt(sa - sb);
      return a < b ? -1 : a > b ? 1 : 0;
    }
    case "varlen":
      return orderBytes(
        flat.type,
        values.byteArena,
        values.start(g),
        values.end(g),
        data.bytes,
        data.offsets[slot] ?? 0,
        data.offsets[slot + 1] ?? 0,
      );
    case "fixed16":
      return compareBytes(
        values.byteArena,
        values.start(g),
        values.end(g),
        data.bytes,
        slot * 16,
        slot * 16 + 16,
      );
    case "interval":
      throw new UnsupportedPlanError("MIN/MAX over intervals", { construct: "aggregate" });
  }
}

/** Byte range `[start, end)` of dictionary entry `code` (varlen or fixed16 entries). */
function entryStart(flat: FlatVector, code: number): number {
  const data = flat.data;
  return data.layout === "varlen" ? (data.offsets[code] ?? 0) : code * 16;
}
function entryEnd(flat: FlatVector, code: number): number {
  const data = flat.data;
  return data.layout === "varlen" ? (data.offsets[code + 1] ?? 0) : code * 16 + 16;
}
function entryBytes(flat: FlatVector): Uint8Array {
  const data = flat.data;
  if (data.layout === "varlen" || data.layout === "fixed16") return data.bytes;
  throw new TypeError(`No entry bytes in a ${data.layout} dictionary`);
}

/**
 * A dictionary's entries ranked by value (`orderBytes`, the order MIN/MAX compare text, bytea,
 * uuid and enums in): `rank[code]`, equal entries sharing a rank, and `byRank[r]` one code of each.
 * Codes are first-seen order (page/dictionary.ts), never value order, so they are only ranked.
 */
interface Ranking {
  readonly dictionaryId: number;
  /**
   * The ranked entries, held weakly: the same immutable dictionary under another batch's id is
   * recognized without keeping a borrowed dictionary alive between batches (comparisons read the
   * current batch's own entries).
   */
  readonly flat: WeakRef<FlatVector>;
  /** −1: an enum's dictionary holds text that is no label, in rows a filter left out. */
  readonly rank: Int32Array;
  readonly byRank: Int32Array;
  readonly ranks: number;
  readonly unlabelled: boolean;
}

/** Whether one of the rows of `vector` has a value. */
function hasValue(vector: Vector, rows: Uint16Array, count: number): boolean {
  const { validity, empty } = readerOf(vector);
  if (empty || count === 0) return false;
  if (validity === null) return true;
  for (let k = 0; k < count; k++) if (validAt(validity, rows[k] ?? 0)) return true;
  return false;
}

const NO_BYTES = new Uint8Array(0);

/**
 * MIN / MAX over any comparable type: the best value per group in `GroupValues`, compared with
 * the stored one per row (`compareToStored`). Ties take the new value, as PostgreSQL's
 * float8smaller / numeric_larger… do (MIN(1.5, 1.50) is 1.50; MIN(0, −0) is −0).
 *
 * Text, bytea, uuid and enum batches whose dictionary is small for the batch (at most a quarter of its
 * rows) compare ranks instead of bytes: the dictionary is ranked by value once (`Ranking`), each
 * row compares its entry's rank with its group's best, and only a better row stores its bytes.
 * A group's best from another dictionary or a plain batch gets its position among this
 * dictionary's ranks by a binary search over values the first time this dictionary meets it
 * (`#position`, cached per group and invalidated by `#epoch`): 2r when it equals rank r, 2r − 1
 * between ranks r − 1 and r. So groups and dictionaries are only ever compared by value; equal
 * ranks are equal bytes, so a tie stores nothing new.
 */
class MinMaxAccumulator implements Accumulator {
  save(group: number, row: StateRow): void {
    row.number(this.#has[group] ?? 0);
    row.number(this.#numeric[group] ?? NaN);
    row.value(this.outputBytes(group, 1), () => this.emit(group, 1));
  }
  restore(group: number, row: StateReader): void {
    this.grow(group + 1);
    const has = row.number();
    const numeric = row.number();
    const value = row.value();
    if (this.#waiting && has === 0) return;
    this.#start();
    this.#has[group] = has;
    if (this.#numeric.length > group) this.#numeric[group] = numeric;
    this.#values.set(group, value, row.row);
    if (this.#positionEpoch.length > group) this.#positionEpoch[group] = 0;
    this.#decimalScaleState = 2;
  }

  growthBytes(
    groups: number,
    vector: Vector | null,
    rows: number,
    selection?: Selection | null,
    tight = false,
  ): number {
    if (this.#waiting && vector !== null && readerOf(vector).empty) return 0;
    const payload =
      vector === null ? 0 : copiedPayloadBytes(vector, rows, groups, selection, false);
    const dictionary = vector?.form === "dictionary" ? vector.dictionary.length : 0;
    return (
      arrayGrowth(this.#has.length, groups, this.#bytes ? 13 : 9) +
      (this.type.kind === "decimal" &&
      grownCapacity(this.#has.length, groups) <= FIXED_GROUPS &&
      groups > this.#has.length
        ? arrayGrowth(this.#winners.length, groups, 4)
        : 0) +
      this.#values.growthBytes(groups, payload, tight) +
      32 * dictionary +
      8 * BATCH_ROWS
    );
  }

  /** TEXT and the like: no value yet, so there are only `#groups` groups and no state of them. */
  #waiting: boolean;
  #groups = 0;
  readonly #values: GroupValues;
  readonly #memory: Charged;
  #has: Uint8Array = new Uint8Array(0);
  // Exact numeric winners; NaN marks a winner requiring the word comparator.
  #numeric: Float64Array = new Float64Array(0);
  /** Batch-local NUMERIC winner rows, charged before growth; never saved as state. */
  #winners: Int32Array = new Int32Array(0);
  /** Scale state for `#numeric` cache: 0 = unset, 1 = uniform `#decimalScale`, 2 = mixed/fallback. */
  #decimalScaleState: 0 | 1 | 2 = 0;
  /** Uniform safe decimal scale cached in `#numeric` (valid iff `#decimalScaleState === 1`). */
  #decimalScale = 0;
  /** Byte-compared layouts (varlen, fixed16): may take the ranked path. */
  readonly #bytes: boolean;
  #ranking: Ranking | null = null;
  #rankingBytes = 0;
  /** Per group: its best's position among `#ranking`'s ranks (see above), valid at `#epoch`. */
  #position: Float64Array = new Float64Array(0);
  #positionEpoch: Int32Array = new Int32Array(0);
  /** Bumped by 2 when positions go stale; `epoch` = seen in dict, `epoch + 1` = stored value from dict. */
  #epoch = 2;
  #touched: Int32Array = new Int32Array(0);
  #batchRow: Uint16Array = new Uint16Array(0);
  constructor(
    readonly type: PhysicalType,
    readonly max: boolean,
    charge: ByteCharge,
    readonly batchDictionary = false,
  ) {
    if (type.kind === "json" || type.kind === "array" || type.kind === "interval")
      throw new UnsupportedPlanError(`MIN/MAX over ${type.kind}`, { construct: "aggregate" });
    this.#values = new GroupValues(type, charge);
    this.#memory = new Charged(charge);
    const layout = layoutOf(type);
    this.#bytes = layout === "varlen" || layout === "fixed16";
    this.#waiting = layout === "varlen";
  }
  /** Makes the state of the groups, for the first value. */
  #start(): void {
    if (!this.#waiting) return;
    this.#waiting = false;
    this.grow(this.#groups);
  }
  grow(groups: number): void {
    if (this.#waiting) {
      this.#groups = Math.max(this.#groups, groups);
      return;
    }
    if (groups > this.#has.length) {
      const capacity = grownCapacity(this.#has.length, groups);
      this.#has = this.#memory.uint8(this.#has, capacity);
      if (this.type.kind === "decimal" && capacity <= FIXED_GROUPS) {
        this.#winners = this.#memory.int32(this.#winners, capacity);
        this.#numeric = this.#memory.float64(this.#numeric, capacity);
      }
      if (layoutOf(this.type) === "int64")
        this.#numeric = this.#memory.float64(this.#numeric, capacity);
      if (this.#bytes) {
        this.#position = this.#memory.float64(this.#position, capacity);
        this.#positionEpoch = this.#memory.int32(this.#positionEpoch, capacity);
      }
    }
    if (this.#values.length >= groups) return;
    const nothing: Vector = {
      form: "constant",
      type: this.type,
      length: 1,
      value: NULL_VALUES.get(this.type),
    };
    while (this.#values.length < groups) this.#values.append(nothing, 0);
  }
  update(
    vector: Vector | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    if (vector === null) return;
    if (this.#waiting) {
      if (!hasValue(vector, rows, count)) return;
      this.#start();
    }
    if (
      this.#bytes &&
      vector.form === "dictionary" &&
      vector.dictionary.validity === null &&
      4 * vector.dictionary.length <= count
    ) {
      const ranking = this.#rankingOf(vector);
      if (ranking.unlabelled) this.#refuseUnlabelled(vector, ranking, rows, count);
      if (this.batchDictionary) this.#updateBatchRanked(vector, ranking, gids, rows, count, scalar);
      else this.#updateRanked(vector, ranking, gids, rows, count, scalar);
      return;
    }
    const reader = readerOf(vector);
    if (reader.empty || count === 0) return;
    const values = this.#values;
    const has = this.#has;
    const better = this.max ? 1 : -1;
    const data = reader.flat.data;
    const decimalUniform =
      data.layout === "decimal" &&
      data.coefficients.repr === "safe" &&
      data.specials === null &&
      reader.codes === null &&
      reader.stride === 1 &&
      this.#has.length <= FIXED_GROUPS &&
      this.#winners.length >= this.#has.length
        ? batchUniformScale(reader, data, rows, count)
        : null;
    if (data.layout === "decimal" && data.coefficients.repr === "safe" && decimalUniform !== null) {
      const winners = this.#winners;
      const coefficients = data.coefficients.values;
      const groups = has.length;
      if (
        (this.#decimalScaleState === 0 ||
          (this.#decimalScaleState === 1 && this.#decimalScale === decimalUniform)) &&
        this.#numeric.length >= groups
      ) {
        // Uniform safe decimal scale across batches: track exact winning coefficients in `#numeric`
        // and write into GroupValues only when a group strictly improves (equal values at the same
        // scale are bit-identical in SQL value and display representation).
        this.#decimalScaleState = 1;
        this.#decimalScale = decimalUniform;
        const numeric = this.#numeric;
        winners.fill(-1, 0, groups);
        if (reader.validity === null && rows === IDENTITY && !scalar) {
          if (this.max) {
            for (let i = 0; i < count; i++) {
              const g = gids[i] ?? 0;
              const v = coefficients[i] ?? 0;
              if (has[g] === 0 || v > (numeric[g] ?? 0)) {
                numeric[g] = v;
                winners[g] = i;
                has[g] = 1;
              }
            }
          } else {
            for (let i = 0; i < count; i++) {
              const g = gids[i] ?? 0;
              const v = coefficients[i] ?? 0;
              if (has[g] === 0 || v < (numeric[g] ?? 0)) {
                numeric[g] = v;
                winners[g] = i;
                has[g] = 1;
              }
            }
          }
        } else {
          const isMax = this.max;
          for (let k = 0; k < count; k++) {
            const i = rows[k] ?? 0;
            if (!validAt(reader.validity, i)) continue;
            const g = scalar ? 0 : (gids[i] ?? 0);
            const v = coefficients[i] ?? 0;
            if (has[g] === 0 || (isMax ? v > (numeric[g] ?? 0) : v < (numeric[g] ?? 0))) {
              numeric[g] = v;
              winners[g] = i;
              has[g] = 1;
            }
          }
        }
        for (let g = 0; g < groups; g++) {
          const i = winners[g] ?? -1;
          if (i >= 0) values.set(g, vector, i);
        }
        return;
      }
      this.#decimalScaleState = 2;
      // One scale and finite exact coefficients: compare candidates as numbers, then compare
      // only the batch winner with the old state. Equal values take the last active input row,
      // preserving numeric_smaller/larger's representation and cross-batch scale behavior.
      winners.fill(-1, 0, groups);
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        if (!validAt(reader.validity, i)) continue;
        const g = scalar ? 0 : (gids[i] ?? 0);
        const old = winners[g] ?? -1;
        const v = coefficients[i] ?? 0;
        if (old < 0 || (this.max ? v >= (coefficients[old] ?? 0) : v <= (coefficients[old] ?? 0)))
          winners[g] = i;
      }
      for (let g = 0; g < groups; g++) {
        const i = winners[g] ?? -1;
        if (i < 0) continue;
        if (has[g] === 0 || compareToStored(values, g, reader.flat, i) !== better) {
          has[g] = 1;
          values.set(g, vector, i);
        }
      }
      return;
    }
    if (data.layout === "int64") {
      const source = data.values;
      const numeric = this.#numeric;
      const words = source.repr === "int64" ? int64Words(source.values) : null;
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        if (!validAt(reader.validity, i)) continue;
        const g = scalar ? 0 : (gids[i] ?? 0);
        const slot = slotAt(reader, i);
        const v =
          words === null
            ? Number(source.values[slot] ?? 0)
            : ((words[2 * slot + 1] ?? 0) | 0) * 4294967296 + ((words[2 * slot] ?? 0) >>> 0);
        // Check each value, including wide values in otherwise safe batches. Rounded values
        // outside the safe range never participate in a numeric comparison (2^53 ties).
        const exact = Number.isSafeInteger(v);
        const stored = numeric[g] ?? 0;
        const take =
          has[g] === 0 ||
          (exact && Number.isSafeInteger(stored)
            ? !(this.max ? stored > v : stored < v)
            : compareToStored(values, g, reader.flat, slot) !== better);
        if (take) {
          values.set(g, vector, i);
          has[g] = 1;
          numeric[g] = exact ? v : NaN;
        }
      }
      return;
    }
    // Bests stored here have no position among a ranking's ranks.
    this.#epoch += 2;
    this.#decimalScaleState = 2;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!validAt(reader.validity, i)) continue;
      const g = scalar ? 0 : (gids[i] ?? 0);
      const slot = slotAt(reader, i);
      if (has[g] === 0) {
        has[g] = 1;
        values.set(g, vector, i);
      } else if (compareToStored(values, g, reader.flat, slot) !== better) values.set(g, vector, i);
    }
  }

  /** The ranking of `vector`'s dictionary: kept while the dictionary is the same. */
  #rankingOf(vector: Vector & { form: "dictionary" }): Ranking {
    const known = this.#ranking;
    if (
      known !== null &&
      (known.dictionaryId === vector.dictionaryId || known.flat.deref() === vector.dictionary) &&
      // It may have grown under the same id.
      known.rank.length === vector.dictionary.length
    )
      return known;
    const flat = vector.dictionary;
    const size = flat.length;
    const bytes = entryBytes(flat);
    const { type } = this;
    const order = Array.from({ length: size }, (_, code) => code).filter(
      (code) =>
        type.kind !== "enum" ||
        enumRankOrNone(type, bytes, entryStart(flat, code), entryEnd(flat, code)) >= 0,
    );
    const compare = (a: number, b: number): number =>
      orderBytes(
        this.type,
        bytes,
        entryStart(flat, a),
        entryEnd(flat, a),
        bytes,
        entryStart(flat, b),
        entryEnd(flat, b),
      );
    order.sort(compare);
    // Charged before they are built (`order` is a JS array of at most a quarter-batch of codes).
    const charged = 8 * size;
    const rank = this.#memory.make(Int32Array, size);
    const byRank = this.#memory.make(Int32Array, size);
    const unlabelled = order.length < size;
    if (unlabelled) rank.fill(-1);
    let ranks = 0;
    for (let k = 0; k < order.length; k++) {
      const code = order[k] ?? 0;
      if (k === 0 || compare(order[k - 1] ?? 0, code) !== 0) byRank[ranks++] = code;
      rank[code] = ranks - 1;
    }
    if (this.#rankingBytes > 0) this.#memory.give(this.#rankingBytes);
    this.#rankingBytes = charged;
    this.#epoch += 2;
    this.#ranking = {
      dictionaryId: vector.dictionaryId,
      flat: new WeakRef(flat),
      rank,
      byRank,
      ranks,
      unlabelled,
    };
    return this.#ranking;
  }

  /** Text that is no label of the enum is an error for a row that is read. */
  #refuseUnlabelled(
    { codes, validity, dictionary }: Vector & { form: "dictionary" },
    { rank }: Ranking,
    rows: Uint16Array,
    count: number,
  ): void {
    if (this.type.kind !== "enum") return;
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
      const entry = codes[row] ?? 0;
      if ((rank[entry] ?? 0) < 0) throw notALabel(this.type, dictionary, entry);
    }
  }

  /**
   * Group g's best's position among `ranking`'s ranks (2r: equal to rank r; odd: between), over
   * `flat`, the ranked dictionary's entries.
   */
  #positionOf(ranking: Ranking, flat: FlatVector, g: number): number {
    const values = this.#values;
    const arena = values.byteArena;
    const start = values.start(g);
    const end = values.end(g);
    const bytes = entryBytes(flat);
    // The first rank whose entry is ≥ the best.
    let lo = 0;
    let hi = ranking.ranks;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      const code = ranking.byRank[mid] ?? 0;
      const c = orderBytes(
        this.type,
        bytes,
        entryStart(flat, code),
        entryEnd(flat, code),
        arena,
        start,
        end,
      );
      if (c < 0) lo = mid + 1;
      else hi = mid;
    }
    if (lo < ranking.ranks) {
      const code = ranking.byRank[lo] ?? 0;
      const c = orderBytes(
        this.type,
        bytes,
        entryStart(flat, code),
        entryEnd(flat, code),
        arena,
        start,
        end,
      );
      if (c === 0) return 2 * lo;
    }
    return 2 * lo - 1;
  }

  #updateRanked(
    vector: Vector & { form: "dictionary" },
    ranking: Ranking,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    const values = this.#values;
    const has = this.#has;
    const position = this.#position;
    const positionEpoch = this.#positionEpoch;
    const epoch = this.#epoch;
    const rank = ranking.rank;
    const codes = vector.codes;
    const validity = vector.validity;
    const max = this.max;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (validity !== null && ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) continue;
      const g = scalar ? 0 : (gids[i] ?? 0);
      const r = 2 * (rank[codes[i] ?? 0] ?? 0);
      if (has[g] === 0) {
        has[g] = 1;
        values.set(g, vector, i);
      } else {
        if (positionEpoch[g] !== epoch) {
          position[g] = this.#positionOf(ranking, vector.dictionary, g);
          positionEpoch[g] = epoch;
        }
        const best = position[g] ?? 0;
        // Equal ranks are equal bytes: a tie stores nothing new.
        if (max ? r <= best : r >= best) continue;
        values.set(g, vector, i);
      }
      position[g] = r;
      positionEpoch[g] = epoch;
    }
  }

  /** Reduce dictionary ranks per group, retaining the best verified rank bound in `#position`
   * across batches that share the same dictionary (`#epoch`). After the first batch of a
   * dictionary, any row that cannot beat a group's bound is skipped without touching `touched`
   * or calling `compareToStored`. Scratch is bounded by `6 * BATCH_ROWS` (within `8 * BATCH_ROWS`).
   */
  #updateBatchRanked(
    vector: Vector & { form: "dictionary" },
    ranking: Ranking,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    if (this.#touched.length === 0) {
      this.#touched = this.#memory.make(Int32Array, BATCH_ROWS);
      this.#batchRow = this.#memory.make(Uint16Array, BATCH_ROWS);
    }
    const dictEpoch = this.#epoch,
      verifiedEpoch = dictEpoch + 1,
      position = this.#position,
      epochs = this.#positionEpoch,
      touched = this.#touched,
      batchRow = this.#batchRow,
      codes = vector.codes,
      rank = ranking.rank,
      validity = vector.validity,
      isMax = this.max;
    let groups = 0;
    if (validity === null && rows === IDENTITY && !scalar) {
      if (isMax) {
        for (let row = 0; row < count; row++) {
          const g = gids[row] ?? 0;
          const incoming = rank[codes[row] ?? 0] ?? 0;
          if ((epochs[g] ?? 0) >= dictEpoch) {
            if (incoming <= (position[g] ?? 0)) continue;
          } else {
            epochs[g] = dictEpoch;
          }
          position[g] = incoming;
          touched[groups] = g;
          batchRow[groups] = row;
          groups++;
        }
      } else {
        for (let row = 0; row < count; row++) {
          const g = gids[row] ?? 0;
          const incoming = rank[codes[row] ?? 0] ?? 0;
          if ((epochs[g] ?? 0) >= dictEpoch) {
            if (incoming >= (position[g] ?? 0)) continue;
          } else {
            epochs[g] = dictEpoch;
          }
          position[g] = incoming;
          touched[groups] = g;
          batchRow[groups] = row;
          groups++;
        }
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = rows[k] ?? 0;
        if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
        const g = scalar ? 0 : (gids[row] ?? 0);
        const incoming = rank[codes[row] ?? 0] ?? 0;
        if ((epochs[g] ?? 0) >= dictEpoch) {
          if (isMax ? incoming <= (position[g] ?? 0) : incoming >= (position[g] ?? 0)) continue;
        } else {
          epochs[g] = dictEpoch;
        }
        position[g] = incoming;
        touched[groups] = g;
        batchRow[groups] = row;
        groups++;
      }
    }
    const values = this.#values,
      has = this.#has,
      better = isMax ? 1 : -1;
    for (let k = 0; k < groups; k++) {
      const g = touched[k] ?? 0,
        row = batchRow[k] ?? 0,
        slot = codes[row] ?? 0;
      if ((rank[slot] ?? 0) !== position[g]) continue;
      // Byte-equal ties have identical SQL value and display. They need no copy.
      if (
        has[g] === 0 ||
        epochs[g] === verifiedEpoch ||
        compareToStored(values, g, vector.dictionary, slot) === -better
      ) {
        values.set(g, vector, row);
        has[g] = 1;
        epochs[g] = verifiedEpoch;
      }
    }
  }

  outputBytes(from: number, count: number): number {
    return this.#waiting
      ? validityBytes(count) + 4 * (count + 1)
      : this.#values.outputBytes(null, from, count);
  }
  emit(from: number, count: number): FlatVector {
    if (!this.#waiting) return this.#values.emit(from, count);
    return {
      form: "flat",
      type: this.type,
      length: count,
      validity: new Uint32Array((count + 31) >>> 5),
      data: { layout: "varlen", bytes: NO_BYTES, offsets: new Int32Array(count + 1) },
    };
  }
  close(): void {
    this.#values.close();
    this.#memory.close();
    this.#ranking = null;
    this.#rankingBytes = 0;
  }
}

/** Whether a is greater than b in PostgreSQL's float order (NaN greatest, NaN = NaN). */
function greater(a: number, b: number): boolean {
  return a !== a ? b === b : a > b;
}

/** MAX of grouped rows without NULLs: the stored value stays only when strictly greater. */
function maxDense(
  best: Float64Array,
  has: Uint8Array,
  values: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): void {
  for (let k = 0; k < count; k++) {
    const i = rows[k] ?? 0;
    const g = gids[i] ?? 0;
    const v = values[i] ?? 0;
    if (has[g] === 0 || !greater(best[g] ?? 0, v)) {
      best[g] = v;
      has[g] = 1;
    }
  }
}

/** MIN of grouped rows without NULLs: the stored value stays only when strictly less. */
function minDense(
  best: Float64Array,
  has: Uint8Array,
  values: Float64Array,
  gids: Int32Array,
  rows: Uint16Array,
  count: number,
): void {
  for (let k = 0; k < count; k++) {
    const i = rows[k] ?? 0;
    const g = gids[i] ?? 0;
    const v = values[i] ?? 0;
    if (has[g] === 0 || !greater(v, best[g] ?? 0)) {
      best[g] = v;
      has[g] = 1;
    }
  }
}

/**
 * MIN / MAX over int32, float32 and float64 layouts: the best value per group in one Float64Array
 * (exact for all three), no GroupValues indirection. Ties take the new value (−0 after 0).
 */
class NumberMinMaxAccumulator implements Accumulator {
  save(group: number, row: StateRow): void {
    row.float64(this.#best, group);
    row.number(this.#has[group] ?? 0);
  }
  restore(group: number, row: StateReader): void {
    this.grow(group + 1);
    row.float64(this.#best, group);
    this.#has[group] = row.number();
  }

  growthBytes(groups: number): number {
    return arrayGrowth(this.#best.length, groups, 9);
  }

  readonly #memory: Charged;
  #best: Float64Array = new Float64Array(0);
  #has: Uint8Array = new Uint8Array(0);
  constructor(
    readonly type: PhysicalType,
    readonly max: boolean,
    charge: ByteCharge,
  ) {
    this.#memory = new Charged(charge);
  }
  grow(groups: number): void {
    if (groups <= this.#best.length) return;
    const capacity = grownCapacity(this.#best.length, groups);
    this.#best = this.#memory.float64(this.#best, capacity);
    this.#has = this.#memory.uint8(this.#has, capacity);
  }
  update(
    vector: Vector | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    if (vector === null) return;
    const reader = readerOf(vector);
    if (reader.empty) return;
    const values = rowValues(
      (reader.flat.data as { values: Float64Array | Float32Array | Int32Array }).values,
      reader,
      vector.length,
    );
    const validity = reader.validity;
    const best = this.#best;
    const has = this.#has;
    const max = this.max;
    if (!scalar && validity === null) {
      if (max) maxDense(best, has, values, gids, rows, count);
      else minDense(best, has, values, gids, rows, count);
      return;
    }
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (validity !== null && ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) continue;
      const g = scalar ? 0 : (gids[i] ?? 0);
      const v = values[i] ?? 0;
      const stored = best[g] ?? 0;
      // Keep the stored value only when it is strictly better.
      if (has[g] === 0 || !(max ? greater(stored, v) : greater(v, stored))) {
        best[g] = v;
        has[g] = 1;
      }
    }
  }
  outputBytes(_from: number, count: number): number {
    return validityBytes(count) + 8 * count;
  }
  emit(from: number, count: number): FlatVector {
    const validity = validityFrom(this.#has, from, count);
    const best = this.#best.subarray(from, from + count);
    const layout = layoutOf(this.type);
    const data: FlatVector["data"] =
      layout === "i32"
        ? { layout, values: Int32Array.from(best) }
        : layout === "f32"
          ? { layout, values: Float32Array.from(best) }
          : { layout: "f64", values: best.slice() };
    return { form: "flat", type: this.type, length: count, validity, data };
  }
  close(): void {
    this.#memory.close();
  }
}

/** A length-1 NULL flat vector per type (MIN/MAX's empty group entries). */
const NULL_VALUES = {
  cache: new Map<string, FlatVector>(),
  get(type: PhysicalType): FlatVector {
    const key = JSON.stringify(type);
    let vector = this.cache.get(key);
    if (vector === undefined) {
      const layout = layoutOf(type);
      vector = {
        form: "flat",
        type,
        length: 1,
        validity: new Uint32Array(1),
        data:
          layout === "varlen"
            ? { layout, bytes: new Uint8Array(0), offsets: new Int32Array(2) }
            : layout === "fixed16"
              ? { layout, bytes: new Uint8Array(16) }
              : layout === "decimal"
                ? {
                    layout,
                    scale: 0,
                    scales: null,
                    coefficients: { repr: "safe", values: new Float64Array(1) },
                    specials: null,
                  }
                : layout === "int64"
                  ? { layout, values: { repr: "safe", values: new Float64Array(1) } }
                  : layout === "interval"
                    ? {
                        layout,
                        months: new Int32Array(1),
                        days: new Int32Array(1),
                        micros: { repr: "safe", values: new Float64Array(1) },
                      }
                    : layout === "bool"
                      ? { layout, values: new Uint8Array(1) }
                      : layout === "i32"
                        ? { layout, values: new Int32Array(1) }
                        : layout === "f32"
                          ? { layout, values: new Float32Array(1) }
                          : { layout: "f64", values: new Float64Array(1) },
      };
      this.cache.set(key, vector);
    }
    return vector;
  },
};

// ---------------------------------------------------------------------------------------------
// BOOL_AND / BOOL_OR, single value

class BoolAccumulator implements Accumulator {
  save(group: number, row: StateRow): void {
    row.number(this.#state[group] ?? 0);
  }
  restore(group: number, row: StateReader): void {
    this.grow(group + 1);
    this.#state[group] = row.number();
  }

  growthBytes(groups: number): number {
    return arrayGrowth(this.#state.length, groups, 1);
  }

  readonly #memory: Charged;
  /** 0 no value, 1 false, 2 true. */
  #state: Uint8Array = new Uint8Array(0);
  constructor(
    readonly type: PhysicalType,
    readonly and: boolean,
    charge: ByteCharge,
  ) {
    this.#memory = new Charged(charge);
  }
  grow(groups: number): void {
    if (groups > this.#state.length)
      this.#state = this.#memory.uint8(this.#state, grownCapacity(this.#state.length, groups));
  }
  update(
    vector: Vector | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    if (vector === null) return;
    const reader = readerOf(vector);
    if (reader.empty) return;
    const values = (reader.flat.data as { values: Uint8Array }).values;
    const state = this.#state;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!validAt(reader.validity, i)) continue;
      const g = scalar ? 0 : (gids[i] ?? 0);
      const v = (values[slotAt(reader, i)] ?? 0) === 1 ? 2 : 1;
      const s = state[g] ?? 0;
      state[g] = s === 0 ? v : this.and ? Math.min(s, v) : Math.max(s, v);
    }
  }
  outputBytes(_from: number, count: number): number {
    return validityBytes(count) + 2 * count;
  }
  emit(from: number, count: number): FlatVector {
    const present = new Uint8Array(count);
    const out = new Uint8Array(count);
    for (let k = 0; k < count; k++) {
      const s = this.#state[from + k] ?? 0;
      present[k] = s === 0 ? 0 : 1;
      out[k] = s === 2 ? 1 : 0;
    }
    return {
      form: "flat",
      type: this.type,
      length: count,
      validity: validityFrom(present, 0, count),
      data: { layout: "bool", values: out },
    };
  }
  close(): void {
    this.#memory.close();
  }
}

/** The front end's MINNOW_SINGLE_VALUE: a scalar subquery's one value, 21000 on a second row. */
class SingleValueAccumulator implements Accumulator {
  save(group: number, row: StateRow): void {
    row.number(this.#seen[group] ?? 0);
    row.value(this.#values.outputBytes(null, group, 1), () => this.#values.emit(group, 1));
  }
  restore(group: number, row: StateReader): void {
    this.grow(group + 1);
    this.#seen[group] = row.number();
    this.#values.set(group, row.value(), row.row);
  }

  growthBytes(
    groups: number,
    vector: Vector | null,
    rows: number,
    selection?: Selection | null,
    tight = false,
  ): number {
    const payload = vector === null ? 0 : copiedPayloadBytes(vector, rows, groups, selection, true);
    return (
      arrayGrowth(this.#seen.length, groups, 1) + this.#values.growthBytes(groups, payload, tight)
    );
  }

  readonly #values: GroupValues;
  readonly #memory: Charged;
  #seen: Uint8Array = new Uint8Array(0);
  constructor(
    readonly type: PhysicalType,
    charge: ByteCharge,
  ) {
    this.#values = new GroupValues(type, charge);
    this.#memory = new Charged(charge);
  }
  grow(groups: number): void {
    if (groups > this.#seen.length)
      this.#seen = this.#memory.uint8(this.#seen, grownCapacity(this.#seen.length, groups));
    const nothing: Vector = {
      form: "constant",
      type: this.type,
      length: 1,
      value: NULL_VALUES.get(this.type),
    };
    while (this.#values.length < groups) this.#values.append(nothing, 0);
  }
  update(
    vector: Vector | null,
    gids: Int32Array,
    rows: Uint16Array,
    count: number,
    scalar: boolean,
  ): void {
    if (vector === null) return;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      const g = scalar ? 0 : (gids[i] ?? 0);
      if (this.#seen[g] === 1) throw new CardinalityError();
      this.#seen[g] = 1;
      this.#values.set(g, vector, i);
    }
  }
  outputBytes(from: number, count: number): number {
    return this.#values.outputBytes(null, from, count);
  }
  emit(from: number, count: number): FlatVector {
    return this.#values.emit(from, count);
  }
  close(): void {
    this.#values.close();
    this.#memory.close();
  }
}

/** The accumulator for one aggregate call over input type `input` (null for COUNT(*)). */
export function accumulatorFor(
  fn: string,
  type: PhysicalType,
  input: PhysicalType | null,
  charge: ByteCharge,
  options: {
    readonly batchDictionaryMinMax?: boolean;
    readonly safeAverage?: boolean;
    readonly overflowIsNull?: boolean;
  } = {},
): Accumulator {
  switch (fn) {
    case "count_star":
      return new CountAccumulator(type, true, charge);
    case "count":
      return new CountAccumulator(type, false, charge);
    case "sum":
    case "avg": {
      const average = fn === "avg";
      const kind = input?.kind;
      if (kind === "int32" || kind === "int64")
        return new IntegerSumAccumulator(type, charge, average);
      if (kind === "float64" || kind === "float32")
        return new FloatSumAccumulator(
          type,
          charge,
          average,
          average && kind === "float64" && options.safeAverage === true,
          options.overflowIsNull,
        );
      if (kind === "decimal") return new DecimalSumAccumulator(type, input, charge, average);
      throw new UnsupportedPlanError(`${fn} over ${String(kind)}`, { construct: "aggregate" });
    }
    case "var_pop":
    case "var_samp":
    case "stddev_pop":
    case "stddev_samp":
      return new FloatVarianceAccumulator(type, charge, fn, options.overflowIsNull);
    case "min":
    case "max":
      return layoutOf(type) === "i32" || layoutOf(type) === "f32" || layoutOf(type) === "f64"
        ? new NumberMinMaxAccumulator(type, fn === "max", charge)
        : new MinMaxAccumulator(type, fn === "max", charge, options.batchDictionaryMinMax);
    case "bool_and":
    case "bool_or":
      return new BoolAccumulator(type, fn === "bool_and", charge);
    case "single_value":
      return new SingleValueAccumulator(type, charge);
    default:
      throw new UnsupportedPlanError(`the aggregate ${fn}`, { construct: "aggregate" });
  }
}
