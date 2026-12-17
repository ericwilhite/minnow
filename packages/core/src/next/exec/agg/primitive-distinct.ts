/**
 * Compact open-addressing DISTINCT membership for fixed-width primitive types
 * (bool, int32, date, float32, float64, int64, time, timestamp).
 *
 * Avoids GroupTable value-ID indirection, key-copy arrays, and 64-group bitmap over-allocation:
 * - Groups `< MAX_PER_GROUP` each own a lazy open-addressing typed-array table starting in
 *   4-byte `i32` mode and upgrading on demand to 8-byte `f64` or `(lo, hi)` `i64` mode only
 *   if a non-int32 value arrives in that group.
 * - Groups `>= MAX_PER_GROUP` share a single flat open-addressing `(group + 1, value)` table.
 * - `growthBytes()` inspects the incoming batch vector so integer-valued `float64`/`int64`
 *   batches never reserve phantom wide-upgrade headroom, and only groups whose slack is below
 *   the batch row count contribute resize credit.
 */
import { OBJECT_OVERHEAD_BYTES as IMPORTED_OBJECT_OVERHEAD_BYTES } from "../../memory/governor.js";
/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
import type { PhysicalType } from "../../types.js";
import { MAX_SAFE as IMPORTED_MAX_SAFE } from "../../vector/int64.js";
import type { ByteCharge } from "../../vector/varlen.js";
import type { FlatVector, Selection, Vector } from "../../vector/vector.js";
import { int64Words } from "../kernels/limbs.js";
import { IDENTITY as IMPORTED_IDENTITY, flatOf } from "../kernels/vectors.js";
import { Charged } from "./groups.js";

const OBJECT_OVERHEAD_BYTES = IMPORTED_OBJECT_OVERHEAD_BYTES;
const MAX_SAFE = IMPORTED_MAX_SAFE;
const IDENTITY = IMPORTED_IDENTITY;

const MAX_PER_GROUP = 256;
/**
 * Per-bucket growth candidates of one `growthBytes` call (slack to the next resize, and its byte
 * delta). Module scratch: the call is synchronous and never re-entered, and it runs once per
 * batch per DISTINCT aggregate, so it must not allocate.
 */
const GROW_SLACKS = new Float64Array(MAX_PER_GROUP);
const GROW_DELTAS = new Float64Array(MAX_PER_GROUP);

/**
 * The most bytes `rows` new members can make `candidates` buckets grow by. Bucket `i` resizes only
 * after `slacks[i]` more members and then grows by `deltas[i]` bytes, so at most `maxResizes`
 * buckets (counted by ascending slack) can cross their limit: the sum of the `maxResizes` largest
 * deltas is a strict upper bound that avoids quadratic over-reservation across 256 groups. The
 * two orders are independent (one only counts, the other only sums), so each column is sorted on
 * its own, numerically and in place, without allocating a record per bucket.
 */
export function boundedResizeBytes(
  slacks: Float64Array,
  deltas: Float64Array,
  candidates: number,
  rows: number,
): number {
  if (candidates <= 0) return 0;
  if (candidates > 1) slacks.subarray(0, candidates).sort();
  let remainingRows = rows;
  let maxResizes = 0;
  for (let i = 0; i < candidates; i++) {
    const slack = slacks[i] ?? 0;
    if (remainingRows < slack) break;
    remainingRows -= slack;
    maxResizes++;
  }
  if (maxResizes === 0) return 0;
  if (maxResizes < candidates) deltas.subarray(0, candidates).sort();
  let bytes = 0;
  for (let i = candidates - maxResizes; i < candidates; i++) bytes += deltas[i] ?? 0;
  return bytes;
}
const INIT_CAP = 16;
const OVERFLOW_INIT_CAP = 256;
const MIN_BITSET_PROMOTE_CAP = 2048;
const MAX_BITSET_VALUE = 1 << 24;
const TWO32 = 4294967296;
const EMPTY_I32 = new Int32Array(0);
const EMPTY_F64 = new Float64Array(0);

/** Load limit: 3/4 of a power-of-2 capacity (`cap >= 16`). */
function loadLimit(cap: number): number {
  return (cap * 3) >>> 2;
}

function targetCapacity(cap: number, needed: number, minCap: number): number {
  let next = cap === 0 ? minCap : cap;
  while (loadLimit(next) < needed) next *= 2;
  return next;
}

function hashI32(v: number): number {
  let h = Math.imul(v, 0x9e3779b1);
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  return h ^ (h >>> 13);
}

function countRemainingGroup(gids: Int32Array, from: number, count: number, group: number): number {
  let rem = 0;
  for (let j = from; j < count; j++) {
    if ((gids[j] as number) === group) rem++;
  }
  return rem;
}

const F64_SCRATCH = new Float64Array(1);
const I32_SCRATCH = new Int32Array(F64_SCRATCH.buffer);

function hashF64(v: number): number {
  if ((v | 0) === v) return hashI32(v | 0);
  F64_SCRATCH[0] = v;
  let h = (I32_SCRATCH[0] ?? 0) ^ Math.imul(I32_SCRATCH[1] ?? 0, 0x9e3779b1);
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  return h ^ (h >>> 16);
}

function hashI64(lo: number, hi: number): number {
  let h = lo ^ Math.imul(hi, 0x9e3779b1);
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  return h ^ (h >>> 16);
}

function hashPairI32(group: number, v: number): number {
  let h = Math.imul(group ^ Math.imul(v, 0x9e3779b1), 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  return h ^ (h >>> 16);
}

function hashPairF64(group: number, v: number): number {
  const vh = hashF64(v);
  let h = Math.imul(group ^ Math.imul(vh, 0x9e3779b1), 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  return h ^ (h >>> 16);
}

function hashPairI64(group: number, lo: number, hi: number): number {
  const vh = hashI64(lo, hi);
  let h = Math.imul(group ^ Math.imul(vh, 0x9e3779b1), 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  return h ^ (h >>> 16);
}

/** Splits a safe JS integer `v` into signed 32-bit `[lo, hi]` words. */
function safeToLo(v: number): number {
  return v | 0;
}
function safeToHi(v: number): number {
  return Math.floor(v / TWO32) | 0;
}

type Family = "i32" | "f64" | "i64";

function familyOf(type: PhysicalType): Family | null {
  switch (type.kind) {
    case "bool":
    case "int32":
    case "date":
      return "i32";
    case "float32":
    case "float64":
      return "f64";
    case "int64":
    case "time":
    case "timestamp":
      return "i64";
    default:
      return null;
  }
}

export function supportsPrimitiveDistinct(type: PhysicalType): boolean {
  return familyOf(type) !== null;
}

/** Whether a batch vector can contain a non-int32 value that requires upgrading from 4B `i32` mode. */
function batchNeedsWide(vector: Vector, family: Family): boolean {
  if (family === "i32") return false;
  if (
    vector.form === "constant" &&
    vector.value.validity !== null &&
    ((vector.value.validity[0] ?? 0) & 1) === 0
  ) {
    return false;
  }
  const flat = flatOf(vector);
  const data = flat.data;
  const n = flat.length;
  const val = vector.form === "flat" ? vector.validity : null;
  if (family === "f64") {
    if (data.layout !== "f64" && data.layout !== "f32") return true;
    const values = data.values;
    if (val !== null) {
      const fullWords = n >>> 5;
      for (let w = 0; w < fullWords; w++) {
        let word = val[w] as number;
        if (word === 0) continue;
        const base = w << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const v = values[base + (31 - Math.clz32(lsb))] as number;
          if ((v | 0) !== v) return true;
          word ^= lsb;
        }
      }
      const tail = n & 31;
      if (tail > 0) {
        let word = (val[fullWords] as number) & (((1 << tail) >>> 0) - 1);
        const base = fullWords << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const v = values[base + (31 - Math.clz32(lsb))] as number;
          if ((v | 0) !== v) return true;
          word ^= lsb;
        }
      }
      return false;
    }
    for (let i = 0; i < n; i++) {
      const v = values[i] as number;
      if ((v | 0) !== v) return true;
    }
    return false;
  }
  if (data.layout !== "int64") return true;
  if (data.values.repr === "safe") {
    const values = data.values.values;
    if (val !== null) {
      const fullWords = n >>> 5;
      for (let w = 0; w < fullWords; w++) {
        let word = val[w] as number;
        if (word === 0) continue;
        const base = w << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const v = values[base + (31 - Math.clz32(lsb))] as number;
          if ((v | 0) !== v) return true;
          word ^= lsb;
        }
      }
      const tail = n & 31;
      if (tail > 0) {
        let word = (val[fullWords] as number) & (((1 << tail) >>> 0) - 1);
        const base = fullWords << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const v = values[base + (31 - Math.clz32(lsb))] as number;
          if ((v | 0) !== v) return true;
          word ^= lsb;
        }
      }
      return false;
    }
    for (let i = 0; i < n; i++) {
      const v = values[i] as number;
      if ((v | 0) !== v) return true;
    }
    return false;
  }
  const words = int64Words(data.values.values);
  if (val !== null) {
    const fullWords = n >>> 5;
    for (let w = 0; w < fullWords; w++) {
      let word = val[w] as number;
      if (word === 0) continue;
      const base = w << 5;
      while (word !== 0) {
        const lsb = word & -word;
        const i = base + (31 - Math.clz32(lsb));
        const lo = (words[i * 2] ?? 0) | 0;
        const hi = (words[i * 2 + 1] ?? 0) | 0;
        if (hi !== lo >> 31) return true;
        word ^= lsb;
      }
    }
    const tail = n & 31;
    if (tail > 0) {
      let word = (val[fullWords] as number) & (((1 << tail) >>> 0) - 1);
      const base = fullWords << 5;
      while (word !== 0) {
        const lsb = word & -word;
        const i = base + (31 - Math.clz32(lsb));
        const lo = (words[i * 2] ?? 0) | 0;
        const hi = (words[i * 2 + 1] ?? 0) | 0;
        if (hi !== lo >> 31) return true;
        word ^= lsb;
      }
    }
    return false;
  }
  for (let i = 0; i < n; i++) {
    const lo = (words[i * 2] ?? 0) | 0;
    const hi = (words[i * 2 + 1] ?? 0) | 0;
    if (hi !== lo >> 31) return true;
  }
  return false;
}

interface BatchRangeInfo {
  wide: boolean;
  allNonNegInt32: boolean;
  maxInt: number;
}

const SCRATCH_RANGE_INFO: BatchRangeInfo = { wide: false, allNonNegInt32: true, maxInt: 0 };

function setRangeInfo(wide: boolean, allNonNegInt32: boolean, maxInt: number): BatchRangeInfo {
  SCRATCH_RANGE_INFO.wide = wide;
  SCRATCH_RANGE_INFO.allNonNegInt32 = allNonNegInt32;
  SCRATCH_RANGE_INFO.maxInt = maxInt;
  return SCRATCH_RANGE_INFO;
}

/** Scans a batch vector for wide values and non-negative int32 upper bound (used when bitsets are active). */
function batchRangeInfo(vector: Vector, family: Family): BatchRangeInfo {
  if (
    vector.form === "constant" &&
    vector.value.validity !== null &&
    ((vector.value.validity[0] ?? 0) & 1) === 0
  ) {
    return setRangeInfo(false, true, 0);
  }
  const flat = flatOf(vector);
  const data = flat.data;
  const n = flat.length;
  const val = vector.form === "flat" ? vector.validity : null;
  let allNonNegInt32 = true;
  let maxInt = 0;
  if (family === "i32") {
    if (data.layout === "i32") {
      const values = data.values;
      if (val !== null) {
        const fullWords = n >>> 5;
        for (let w = 0; w < fullWords; w++) {
          let word = val[w] as number;
          if (word === 0) continue;
          const base = w << 5;
          while (word !== 0) {
            const lsb = word & -word;
            const v = values[base + (31 - Math.clz32(lsb))] as number;
            word ^= lsb;
            if (v >>> 0 <= maxInt) continue;
            if (v < 0) allNonNegInt32 = false;
            else maxInt = v;
          }
        }
        const tail = n & 31;
        if (tail > 0) {
          let word = (val[fullWords] as number) & (((1 << tail) >>> 0) - 1);
          const base = fullWords << 5;
          while (word !== 0) {
            const lsb = word & -word;
            const v = values[base + (31 - Math.clz32(lsb))] as number;
            word ^= lsb;
            if (v >>> 0 <= maxInt) continue;
            if (v < 0) allNonNegInt32 = false;
            else maxInt = v;
          }
        }
        return setRangeInfo(false, allNonNegInt32, maxInt);
      }
      for (let i = 0; i < n; i++) {
        const v = values[i] as number;
        if (v >>> 0 <= maxInt) continue;
        if (v < 0) allNonNegInt32 = false;
        else maxInt = v;
      }
      return setRangeInfo(false, allNonNegInt32, maxInt);
    }
    return setRangeInfo(false, true, 1);
  }
  if (family === "f64") {
    if (data.layout !== "f64" && data.layout !== "f32") {
      return setRangeInfo(true, false, 0);
    }
    const values = data.values;
    if (val !== null) {
      const fullWords = n >>> 5;
      for (let w = 0; w < fullWords; w++) {
        let word = val[w] as number;
        if (word === 0) continue;
        const base = w << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const v = values[base + (31 - Math.clz32(lsb))] as number;
          word ^= lsb;
          const iv = v | 0;
          if (iv !== v) return setRangeInfo(true, false, 0);
          if (iv >>> 0 <= maxInt) continue;
          if (iv < 0) allNonNegInt32 = false;
          else maxInt = iv;
        }
      }
      const tail = n & 31;
      if (tail > 0) {
        let word = (val[fullWords] as number) & (((1 << tail) >>> 0) - 1);
        const base = fullWords << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const v = values[base + (31 - Math.clz32(lsb))] as number;
          word ^= lsb;
          const iv = v | 0;
          if (iv !== v) return setRangeInfo(true, false, 0);
          if (iv >>> 0 <= maxInt) continue;
          if (iv < 0) allNonNegInt32 = false;
          else maxInt = iv;
        }
      }
      return setRangeInfo(false, allNonNegInt32, maxInt);
    }
    for (let i = 0; i < n; i++) {
      const v = values[i] as number;
      const iv = v | 0;
      if (iv !== v) return setRangeInfo(true, false, 0);
      if (iv >>> 0 <= maxInt) continue;
      if (iv < 0) allNonNegInt32 = false;
      else maxInt = iv;
    }
    return setRangeInfo(false, allNonNegInt32, maxInt);
  }
  if (data.layout !== "int64") return setRangeInfo(true, false, 0);
  if (data.values.repr === "safe") {
    const values = data.values.values;
    if (val !== null) {
      const fullWords = n >>> 5;
      for (let w = 0; w < fullWords; w++) {
        let word = val[w] as number;
        if (word === 0) continue;
        const base = w << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const v = values[base + (31 - Math.clz32(lsb))] as number;
          word ^= lsb;
          const iv = v | 0;
          if (iv !== v) return setRangeInfo(true, false, 0);
          if (iv >>> 0 <= maxInt) continue;
          if (iv < 0) allNonNegInt32 = false;
          else maxInt = iv;
        }
      }
      const tail = n & 31;
      if (tail > 0) {
        let word = (val[fullWords] as number) & (((1 << tail) >>> 0) - 1);
        const base = fullWords << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const v = values[base + (31 - Math.clz32(lsb))] as number;
          word ^= lsb;
          const iv = v | 0;
          if (iv !== v) return setRangeInfo(true, false, 0);
          if (iv >>> 0 <= maxInt) continue;
          if (iv < 0) allNonNegInt32 = false;
          else maxInt = iv;
        }
      }
      return setRangeInfo(false, allNonNegInt32, maxInt);
    }
    for (let i = 0; i < n; i++) {
      const v = values[i] as number;
      const iv = v | 0;
      if (iv !== v) return setRangeInfo(true, false, 0);
      if (iv >>> 0 <= maxInt) continue;
      if (iv < 0) allNonNegInt32 = false;
      else maxInt = iv;
    }
    return setRangeInfo(false, allNonNegInt32, maxInt);
  }
  const words = int64Words(data.values.values);
  if (val !== null) {
    const fullWords = n >>> 5;
    for (let w = 0; w < fullWords; w++) {
      let word = val[w] as number;
      if (word === 0) continue;
      const base = w << 5;
      while (word !== 0) {
        const lsb = word & -word;
        const i = base + (31 - Math.clz32(lsb));
        word ^= lsb;
        const lo = (words[i * 2] ?? 0) | 0;
        const hi = (words[i * 2 + 1] ?? 0) | 0;
        if (hi !== lo >> 31) return setRangeInfo(true, false, 0);
        if (lo >>> 0 <= maxInt) continue;
        if (lo < 0) allNonNegInt32 = false;
        else maxInt = lo;
      }
    }
    const tail = n & 31;
    if (tail > 0) {
      let word = (val[fullWords] as number) & (((1 << tail) >>> 0) - 1);
      const base = fullWords << 5;
      while (word !== 0) {
        const lsb = word & -word;
        const i = base + (31 - Math.clz32(lsb));
        word ^= lsb;
        const lo = (words[i * 2] ?? 0) | 0;
        const hi = (words[i * 2 + 1] ?? 0) | 0;
        if (hi !== lo >> 31) return setRangeInfo(true, false, 0);
        if (lo >>> 0 <= maxInt) continue;
        if (lo < 0) allNonNegInt32 = false;
        else maxInt = lo;
      }
    }
    return setRangeInfo(false, allNonNegInt32, maxInt);
  }
  for (let i = 0; i < n; i++) {
    const lo = (words[i * 2] ?? 0) | 0;
    const hi = (words[i * 2 + 1] ?? 0) | 0;
    if (hi !== lo >> 31) return setRangeInfo(true, false, 0);
    if (lo >>> 0 <= maxInt) continue;
    if (lo < 0) allNonNegInt32 = false;
    else maxInt = lo;
  }
  return setRangeInfo(false, allNonNegInt32, maxInt);
}

interface GroupBucket {
  readonly group: number;
  /** Current mode: `false` = 4-byte Int32Array (or direct bitset), `true` = 8-byte f64 or (lo, hi) i64. */
  wide: boolean;
  cap: number;
  mask: number;
  limit: number;
  size: number;
  hasZero: boolean;
  hasNaN: boolean;
  /** Optional direct bitset covering positive int32 values `1 .. bitRange - 1` when dense. */
  bits: Uint32Array | null;
  bitRange: number;
  i32: Int32Array;
  f64: Float64Array;
  i64: Int32Array;
}

/**
 * Member ID encoding (all safe integers):
 * - Per-group `hasZero`: `group` (`0 .. MAX_PER_GROUP - 1`)
 * - Per-group `hasNaN`: `MAX_PER_GROUP + group` (`256 .. 511`)
 * - Per-group slot `s`: `(s + 2) * MAX_PER_GROUP + group` (`>= 512`)
 * - Overflow slot `s`: `-1 - s` (`<= -1`)
 */
const PER_GROUP_SLOT_BASE = 2 * MAX_PER_GROUP;

export class PrimitiveDistinct {
  readonly #family: Family;
  readonly #memory: Charged;
  readonly #groups: Array<GroupBucket | null>;
  /** Parallel flat views of active bitsets for `group < MAX_PER_GROUP` (allocated lazily on first bitset). */
  #groupBits: Array<Uint32Array | null> | null = null;
  #groupBitRanges: Int32Array | null = null;
  #activePerGroup = 0;
  #createdPerGroup = 0;
  #bitsetGroups = 0;
  #minBitRange = 0;
  /** Overflow flat table for groups `>= MAX_PER_GROUP`. */
  #ovWide = false;
  #ovCap = 0;
  #ovMask = 0;
  #ovLimit = 0;
  #ovSize = 0;
  #ovGroups: Int32Array = EMPTY_I32;
  #ovI32: Int32Array = EMPTY_I32;
  #ovF64: Float64Array = EMPTY_F64;
  #ovI64: Int32Array = EMPTY_I32;
  #closed = false;

  constructor(type: PhysicalType, charge: ByteCharge) {
    const family = familyOf(type);
    if (family === null) throw new TypeError(`Unsupported primitive distinct type: ${type.kind}`);
    this.#family = family;
    const memory = (this.#memory = new Charged(charge));
    try {
      memory.take(MAX_PER_GROUP * 8 + 4 * OBJECT_OVERHEAD_BYTES);
      this.#groups = new Array<GroupBucket | null>(MAX_PER_GROUP).fill(null);
    } catch (error) {
      memory.close();
      throw error;
    }
  }

  #refreshMinBitRange(): void {
    if (this.#bitsetGroups === 0 || this.#groupBitRanges === null) {
      this.#minBitRange = 0;
      return;
    }
    let min = 0x7fff_ffff;
    const ranges = this.#groupBitRanges;
    for (let g = 0, n = this.#activePerGroup; g < n; g++) {
      const r = ranges[g] as number;
      if (r > 0 && r < min) min = r;
    }
    this.#minBitRange = min === 0x7fff_ffff ? 0 : min;
  }

  #setGroupBitset(group: number, bits: Uint32Array | null, bitRange: number): void {
    if (bits !== null && this.#groupBits === null) {
      const bytes = MAX_PER_GROUP * 12 + 2 * OBJECT_OVERHEAD_BYTES;
      this.#memory.take(bytes);
      this.#groupBits = new Array<Uint32Array | null>(MAX_PER_GROUP).fill(null);
      this.#groupBitRanges = new Int32Array(MAX_PER_GROUP);
    }
    if (this.#groupBits !== null && this.#groupBitRanges !== null) {
      this.#groupBits[group] = bits;
      this.#groupBitRanges[group] = bitRange;
    }
    this.#refreshMinBitRange();
  }

  growthBytes(vector: Vector, rows: number, groupCount = MAX_PER_GROUP + 1): number {
    if (rows <= 0) return 0;
    const perGroupLimit = Math.min(Math.max(1, groupCount), MAX_PER_GROUP);
    const range = this.#bitsetGroups > 0 ? batchRangeInfo(vector, this.#family) : null;
    const wide = range !== null ? range.wide : batchNeedsWide(vector, this.#family);
    // O(1) fast exit when every active group is already in direct-bitset mode and covers the batch.
    if (
      !wide &&
      range !== null &&
      range.allNonNegInt32 &&
      groupCount <= MAX_PER_GROUP &&
      this.#bitsetGroups === perGroupLimit &&
      this.#activePerGroup === perGroupLimit &&
      this.#createdPerGroup === perGroupLimit &&
      range.maxInt < this.#minBitRange
    ) {
      return 4096;
    }
    let deltaSum = 0;
    let maxOverlap = 0;
    let missingCount = 0;
    const slacks = GROW_SLACKS;
    const deltas = GROW_DELTAS;
    let candidates = 0;
    for (let g = 0; g < perGroupLimit; g++) {
      const bucket = this.#groups[g];
      if (bucket === null || bucket === undefined) {
        missingCount++;
        continue;
      }
      if (bucket.bits !== null) {
        if (!wide && range !== null && range.allNonNegInt32 && range.maxInt < bucket.bitRange) {
          continue;
        }
        const oldBytes = bucket.bits.byteLength;
        const slotBytes = wide ? 8 : 4;
        const hashCap = targetCapacity(0, bucket.size + rows, INIT_CAP);
        const finalBytes = hashCap * slotBytes;
        const overlap = Math.max(oldBytes, (hashCap >>> 1) * slotBytes) + 4 * OBJECT_OVERHEAD_BYTES;
        const delta = Math.max(0, finalBytes - oldBytes) + 4 * OBJECT_OVERHEAD_BYTES;
        if (overlap > maxOverlap) maxOverlap = overlap;
        deltaSum += delta;
        continue;
      }
      const upgrading = wide && !bucket.wide;
      const slotBytes = upgrading || bucket.wide ? 8 : 4;
      const oldBytes = bucket.cap * (bucket.wide ? 8 : 4);
      const needed = bucket.size + rows;
      if (!upgrading && needed <= bucket.limit) continue;
      const nextCap = targetCapacity(bucket.cap, needed, INIT_CAP);
      const finalBytes = nextCap * slotBytes;
      const upgradeOverlap = upgrading ? oldBytes : 0;
      const growOverlap = nextCap > bucket.cap ? (nextCap >>> 1) * slotBytes : 0;
      const overlap = Math.max(upgradeOverlap, growOverlap) + 4 * OBJECT_OVERHEAD_BYTES;
      const delta = Math.max(0, finalBytes - oldBytes) + 4 * OBJECT_OVERHEAD_BYTES;
      if (overlap > maxOverlap) maxOverlap = overlap;
      if (upgrading) {
        // A single wide row can trigger an upgrade regardless of slack.
        deltaSum += delta;
      } else {
        slacks[candidates] = Math.max(1, bucket.limit - bucket.size + 1);
        deltas[candidates] = delta;
        candidates++;
      }
    }
    deltaSum += boundedResizeBytes(slacks, deltas, candidates, rows);
    if (missingCount > 0) {
      const k = Math.min(missingCount, rows);
      const slotBytes = wide ? 8 : 4;
      // Sum of capacities across k new groups sharing <= rows items is bounded by
      // k * INIT_CAP + 3 * rows (every doubling past INIT_CAP requires > 0.375 * cap items).
      deltaSum += (k * INIT_CAP + 3 * rows) * slotBytes + k * 4 * OBJECT_OVERHEAD_BYTES;
      const singleNewCap = targetCapacity(0, rows, INIT_CAP);
      const newOverlap =
        (singleNewCap > INIT_CAP ? (singleNewCap >>> 1) * slotBytes : 0) +
        4 * OBJECT_OVERHEAD_BYTES;
      if (newOverlap > maxOverlap) maxOverlap = newOverlap;
    }
    if (groupCount > MAX_PER_GROUP) {
      const upgrading = wide && !this.#ovWide && this.#ovCap > 0;
      const ovWideAfter = this.#ovWide || wide;
      const entryBytes = ovWideAfter ? 12 : 8; // 4B group + 4B or 8B value
      const oldBytes = this.#ovCap * (this.#ovWide ? 12 : 8);
      const needed = this.#ovSize + rows;
      if (this.#ovCap === 0 || upgrading || needed > this.#ovLimit) {
        const nextCap = targetCapacity(this.#ovCap, needed, OVERFLOW_INIT_CAP);
        const finalBytes = nextCap * entryBytes;
        const upgradeOverlap = upgrading ? this.#ovCap * 8 : 0;
        const growOverlap =
          this.#ovCap === 0
            ? nextCap > OVERFLOW_INIT_CAP
              ? (nextCap >>> 1) * entryBytes
              : 0
            : nextCap > this.#ovCap
              ? (nextCap >>> 1) * entryBytes
              : 0;
        const overlap = Math.max(upgradeOverlap, growOverlap) + 6 * OBJECT_OVERHEAD_BYTES;
        deltaSum += Math.max(0, finalBytes - oldBytes) + 6 * OBJECT_OVERHEAD_BYTES;
        if (overlap > maxOverlap) maxOverlap = overlap;
      }
    }
    return 4096 + deltaSum + maxOverlap;
  }

  #createGroup(group: number, wide: boolean): GroupBucket {
    const memory = this.#memory;
    memory.take(4 * OBJECT_OVERHEAD_BYTES);
    let i32 = EMPTY_I32;
    let f64 = EMPTY_F64;
    let i64 = EMPTY_I32;
    try {
      if (!wide) i32 = memory.make(Int32Array, INIT_CAP);
      else if (this.#family === "f64") f64 = memory.make(Float64Array, INIT_CAP);
      else i64 = memory.make(Int32Array, INIT_CAP * 2);
    } catch (error) {
      memory.give(4 * OBJECT_OVERHEAD_BYTES);
      throw error;
    }
    const bucket: GroupBucket = {
      group,
      wide,
      cap: INIT_CAP,
      mask: INIT_CAP - 1,
      limit: loadLimit(INIT_CAP),
      size: 0,
      hasZero: false,
      hasNaN: false,
      bits: null,
      bitRange: 0,
      i32,
      f64,
      i64,
    };
    this.#groups[group] = bucket;
    this.#createdPerGroup++;
    if (group >= this.#activePerGroup) this.#activePerGroup = group + 1;
    return bucket;
  }

  /** Grows an `i32` hash bucket, returning `true` if it promoted to direct bitset mode. */
  #growGroupI32(bucket: GroupBucket, minNeeded = bucket.size + 1, triggerVal = 0): boolean {
    const old = bucket.i32;
    const nextCap = targetCapacity(bucket.cap * 2, minNeeded, INIT_CAP);
    if (nextCap >= MIN_BITSET_PROMOTE_CAP && triggerVal >= 0 && triggerVal < MAX_BITSET_VALUE) {
      let maxVal = triggerVal;
      let allPos = true;
      for (let k = 0, len = old.length; k < len; k++) {
        const v = old[k] as number;
        if (v < 0 || v >= MAX_BITSET_VALUE) {
          allPos = false;
          break;
        }
        if (v > maxVal) maxVal = v;
      }
      if (allPos && maxVal > 0) {
        let bitRange = 4096;
        while (bitRange <= maxVal) bitRange *= 2;
        const bitBytes = bitRange >>> 3;
        if (bitBytes <= nextCap * 2) {
          const bits = this.#memory.make(Uint32Array, bitRange >>> 5);
          for (let k = 0, len = old.length; k < len; k++) {
            const v = old[k] as number;
            if (v !== 0) bits[v >>> 5] = (bits[v >>> 5] as number) | (1 << (v & 31));
          }
          this.#memory.give(old.byteLength);
          bucket.i32 = EMPTY_I32;
          bucket.bits = bits;
          bucket.bitRange = bitRange;
          bucket.cap = 0;
          bucket.mask = 0;
          bucket.limit = 0;
          this.#bitsetGroups++;
          this.#setGroupBitset(bucket.group, bits, bitRange);
          return true;
        }
      }
    }
    const next = this.#memory.make(Int32Array, nextCap);
    const mask = nextCap - 1;
    for (let k = 0, len = old.length; k < len; k++) {
      const v = old[k] as number;
      if (v === 0) continue;
      let s = hashI32(v) & mask;
      while (next[s] !== 0) s = (s + 1) & mask;
      next[s] = v;
    }
    this.#memory.give(old.byteLength);
    bucket.i32 = next;
    bucket.cap = nextCap;
    bucket.mask = mask;
    bucket.limit = loadLimit(nextCap);
    return false;
  }

  #demoteBitsetToI32(bucket: GroupBucket, minNeeded = bucket.size + 1): void {
    const bits = bucket.bits;
    if (bits === null) return;
    const cap = targetCapacity(0, minNeeded, INIT_CAP);
    const next = this.#memory.make(Int32Array, cap);
    const mask = cap - 1;
    for (let w = 0, words = bits.length; w < words; w++) {
      let word = bits[w] as number;
      if (word === 0) continue;
      const base = w << 5;
      while (word !== 0) {
        const lsb = word & -word;
        const v = base + (31 - Math.clz32(lsb));
        let s = hashI32(v) & mask;
        while (next[s] !== 0) s = (s + 1) & mask;
        next[s] = v;
        word ^= lsb;
      }
    }
    this.#memory.give(bits.byteLength);
    bucket.bits = null;
    bucket.bitRange = 0;
    this.#bitsetGroups--;
    this.#setGroupBitset(bucket.group, null, 0);
    bucket.i32 = next;
    bucket.cap = cap;
    bucket.mask = mask;
    bucket.limit = loadLimit(cap);
  }

  #insertBitsetI32(bucket: GroupBucket, v: number, minIncoming = 1): boolean {
    let bits = bucket.bits as Uint32Array;
    if (v > 0 && v < bucket.bitRange) {
      const w = v >>> 5;
      const m = 1 << (v & 31);
      const cur = bits[w] as number;
      if ((cur & m) !== 0) return false;
      bits[w] = cur | m;
      bucket.size++;
      return true;
    }
    const minNeeded = bucket.size + minIncoming;
    if (v > 0 && v < MAX_BITSET_VALUE) {
      let nextRange = bucket.bitRange * 2;
      while (nextRange <= v) nextRange *= 2;
      const nextBitBytes = nextRange >>> 3;
      const hashCap = targetCapacity(0, minNeeded, INIT_CAP);
      if (nextBitBytes <= hashCap * 2) {
        const nextBits = this.#memory.make(Uint32Array, nextRange >>> 5);
        nextBits.set(bits);
        this.#memory.give(bits.byteLength);
        bucket.bits = nextBits;
        bucket.bitRange = nextRange;
        this.#setGroupBitset(bucket.group, nextBits, nextRange);
        bits = nextBits;
        const w = v >>> 5;
        const m = 1 << (v & 31);
        bits[w] = (bits[w] as number) | m;
        bucket.size++;
        return true;
      }
    }
    this.#demoteBitsetToI32(bucket, minNeeded);
    let slots = bucket.i32;
    let mask = bucket.mask;
    let s = hashI32(v) & mask;
    for (;;) {
      const cur = slots[s] as number;
      if (cur === 0) break;
      if (cur === v) return false;
      s = (s + 1) & mask;
    }
    if (bucket.size + 1 > bucket.limit) {
      if (this.#growGroupI32(bucket, minNeeded, v))
        return this.#insertBitsetI32(bucket, v, minIncoming);
      slots = bucket.i32;
      mask = bucket.mask;
      s = hashI32(v) & mask;
      while (slots[s] !== 0) s = (s + 1) & mask;
    }
    slots[s] = v;
    bucket.size++;
    return true;
  }

  #upgradeGroupF64(bucket: GroupBucket): void {
    if (bucket.bits !== null) {
      const bits = bucket.bits;
      const cap = targetCapacity(0, bucket.size + 1, INIT_CAP);
      const next = this.#memory.make(Float64Array, cap);
      const mask = cap - 1;
      for (let w = 0, words = bits.length; w < words; w++) {
        let word = bits[w] as number;
        if (word === 0) continue;
        const base = w << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const v = base + (31 - Math.clz32(lsb));
          let s = hashI32(v) & mask;
          while (next[s] !== 0) s = (s + 1) & mask;
          next[s] = v;
          word ^= lsb;
        }
      }
      this.#memory.give(bits.byteLength);
      bucket.bits = null;
      bucket.bitRange = 0;
      this.#bitsetGroups--;
      this.#setGroupBitset(bucket.group, null, 0);
      bucket.f64 = next;
      bucket.cap = cap;
      bucket.mask = mask;
      bucket.limit = loadLimit(cap);
      bucket.wide = true;
      return;
    }
    const old = bucket.i32;
    const cap = bucket.cap;
    const next = this.#memory.make(Float64Array, cap);
    const mask = cap - 1;
    for (let k = 0, len = old.length; k < len; k++) {
      const v = old[k] as number;
      if (v === 0) continue;
      let s = hashI32(v) & mask;
      while (next[s] !== 0) s = (s + 1) & mask;
      next[s] = v;
    }
    this.#memory.give(old.byteLength);
    bucket.i32 = EMPTY_I32;
    bucket.f64 = next;
    bucket.wide = true;
  }

  #growGroupF64(bucket: GroupBucket, minNeeded = bucket.size + 1): void {
    const old = bucket.f64;
    const nextCap = targetCapacity(bucket.cap * 2, minNeeded, INIT_CAP);
    const next = this.#memory.make(Float64Array, nextCap);
    const mask = nextCap - 1;
    for (let k = 0, len = old.length; k < len; k++) {
      const v = old[k] as number;
      if (v === 0) continue;
      let s = hashF64(v) & mask;
      while (next[s] !== 0) s = (s + 1) & mask;
      next[s] = v;
    }
    this.#memory.give(old.byteLength);
    bucket.f64 = next;
    bucket.cap = nextCap;
    bucket.mask = mask;
    bucket.limit = loadLimit(nextCap);
  }

  #upgradeGroupI64(bucket: GroupBucket): void {
    if (bucket.bits !== null) {
      const bits = bucket.bits;
      const cap = targetCapacity(0, bucket.size + 1, INIT_CAP);
      const next = this.#memory.make(Int32Array, cap * 2);
      const mask = cap - 1;
      for (let w = 0, words = bits.length; w < words; w++) {
        let word = bits[w] as number;
        if (word === 0) continue;
        const base = w << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const lo = base + (31 - Math.clz32(lsb));
          let s = hashI64(lo, 0) & mask;
          while ((next[s * 2] as number) !== 0 || (next[s * 2 + 1] as number) !== 0)
            s = (s + 1) & mask;
          next[s * 2] = lo;
          next[s * 2 + 1] = 0;
          word ^= lsb;
        }
      }
      this.#memory.give(bits.byteLength);
      bucket.bits = null;
      bucket.bitRange = 0;
      this.#bitsetGroups--;
      this.#setGroupBitset(bucket.group, null, 0);
      bucket.i64 = next;
      bucket.cap = cap;
      bucket.mask = mask;
      bucket.limit = loadLimit(cap);
      bucket.wide = true;
      return;
    }
    const old = bucket.i32;
    const cap = bucket.cap;
    const next = this.#memory.make(Int32Array, cap * 2);
    const mask = cap - 1;
    for (let k = 0, len = old.length; k < len; k++) {
      const lo = old[k] as number;
      if (lo === 0) continue;
      const hi = lo >> 31;
      let s = hashI64(lo, hi) & mask;
      while ((next[s * 2] as number) !== 0 || (next[s * 2 + 1] as number) !== 0) s = (s + 1) & mask;
      next[s * 2] = lo;
      next[s * 2 + 1] = hi;
    }
    this.#memory.give(old.byteLength);
    bucket.i32 = EMPTY_I32;
    bucket.i64 = next;
    bucket.wide = true;
  }

  #growGroupI64(bucket: GroupBucket, minNeeded = bucket.size + 1): void {
    const old = bucket.i64;
    const nextCap = targetCapacity(bucket.cap * 2, minNeeded, INIT_CAP);
    const next = this.#memory.make(Int32Array, nextCap * 2);
    const mask = nextCap - 1;
    for (let i = 0; i < bucket.cap; i++) {
      const lo = old[i * 2] as number;
      const hi = old[i * 2 + 1] as number;
      if (lo === 0 && hi === 0) continue;
      let s = hashI64(lo, hi) & mask;
      while ((next[s * 2] as number) !== 0 || (next[s * 2 + 1] as number) !== 0) s = (s + 1) & mask;
      next[s * 2] = lo;
      next[s * 2 + 1] = hi;
    }
    this.#memory.give(old.byteLength);
    bucket.i64 = next;
    bucket.cap = nextCap;
    bucket.mask = mask;
    bucket.limit = loadLimit(nextCap);
  }

  #ensureOverflow(wide: boolean): void {
    if (this.#ovCap === 0) {
      const memory = this.#memory;
      const cap = OVERFLOW_INIT_CAP;
      const groups = memory.make(Int32Array, cap);
      try {
        if (!wide) {
          this.#ovI32 = memory.make(Int32Array, cap);
        } else if (this.#family === "f64") {
          this.#ovF64 = memory.make(Float64Array, cap);
        } else {
          this.#ovI64 = memory.make(Int32Array, cap * 2);
        }
      } catch (error) {
        memory.give(groups.byteLength);
        throw error;
      }
      this.#ovGroups = groups;
      this.#ovWide = wide;
      this.#ovCap = cap;
      this.#ovMask = cap - 1;
      this.#ovLimit = loadLimit(cap);
      return;
    }
    if (wide && !this.#ovWide) {
      const oldG = this.#ovGroups;
      const oldV = this.#ovI32;
      const cap = this.#ovCap;
      const nextG = this.#memory.make(Int32Array, cap);
      const mask = cap - 1;
      if (this.#family === "f64") {
        let nextV: Float64Array;
        try {
          nextV = this.#memory.make(Float64Array, cap);
        } catch (error) {
          this.#memory.give(nextG.byteLength);
          throw error;
        }
        for (let i = 0; i < cap; i++) {
          const gp = oldG[i] as number;
          if (gp === 0) continue;
          const v = oldV[i] as number;
          let s = hashPairF64(gp - 1, v) & mask;
          while (nextG[s] !== 0) s = (s + 1) & mask;
          nextG[s] = gp;
          nextV[s] = v;
        }
        this.#memory.give(oldG.byteLength + oldV.byteLength);
        this.#ovGroups = nextG;
        this.#ovI32 = EMPTY_I32;
        this.#ovF64 = nextV;
      } else {
        let nextV: Int32Array;
        try {
          nextV = this.#memory.make(Int32Array, cap * 2);
        } catch (error) {
          this.#memory.give(nextG.byteLength);
          throw error;
        }
        for (let i = 0; i < cap; i++) {
          const gp = oldG[i] as number;
          if (gp === 0) continue;
          const lo = oldV[i] as number;
          const hi = lo >> 31;
          let s = hashPairI64(gp - 1, lo, hi) & mask;
          while (nextG[s] !== 0) s = (s + 1) & mask;
          nextG[s] = gp;
          nextV[s * 2] = lo;
          nextV[s * 2 + 1] = hi;
        }
        this.#memory.give(oldG.byteLength + oldV.byteLength);
        this.#ovGroups = nextG;
        this.#ovI32 = EMPTY_I32;
        this.#ovI64 = nextV;
      }
      this.#ovWide = true;
    }
  }

  #growOverflow(): void {
    const oldG = this.#ovGroups;
    const cap = this.#ovCap;
    const nextCap = cap * 2;
    const mask = nextCap - 1;
    const nextG = this.#memory.make(Int32Array, nextCap);
    if (!this.#ovWide) {
      const oldV = this.#ovI32;
      let nextV: Int32Array;
      try {
        nextV = this.#memory.make(Int32Array, nextCap);
      } catch (error) {
        this.#memory.give(nextG.byteLength);
        throw error;
      }
      for (let i = 0; i < cap; i++) {
        const gp = oldG[i] as number;
        if (gp === 0) continue;
        const v = oldV[i] as number;
        let s = hashPairI32(gp - 1, v) & mask;
        while (nextG[s] !== 0) s = (s + 1) & mask;
        nextG[s] = gp;
        nextV[s] = v;
      }
      this.#memory.give(oldG.byteLength + oldV.byteLength);
      this.#ovGroups = nextG;
      this.#ovI32 = nextV;
    } else if (this.#family === "f64") {
      const oldV = this.#ovF64;
      let nextV: Float64Array;
      try {
        nextV = this.#memory.make(Float64Array, nextCap);
      } catch (error) {
        this.#memory.give(nextG.byteLength);
        throw error;
      }
      for (let i = 0; i < cap; i++) {
        const gp = oldG[i] as number;
        if (gp === 0) continue;
        const v = oldV[i] as number;
        let s = hashPairF64(gp - 1, v) & mask;
        while (nextG[s] !== 0) s = (s + 1) & mask;
        nextG[s] = gp;
        nextV[s] = v;
      }
      this.#memory.give(oldG.byteLength + oldV.byteLength);
      this.#ovGroups = nextG;
      this.#ovF64 = nextV;
    } else {
      const oldV = this.#ovI64;
      let nextV: Int32Array;
      try {
        nextV = this.#memory.make(Int32Array, nextCap * 2);
      } catch (error) {
        this.#memory.give(nextG.byteLength);
        throw error;
      }
      for (let i = 0; i < cap; i++) {
        const gp = oldG[i] as number;
        if (gp === 0) continue;
        const lo = oldV[i * 2] as number;
        const hi = oldV[i * 2 + 1] as number;
        let s = hashPairI64(gp - 1, lo, hi) & mask;
        while (nextG[s] !== 0) s = (s + 1) & mask;
        nextG[s] = gp;
        nextV[s * 2] = lo;
        nextV[s * 2 + 1] = hi;
      }
      this.#memory.give(oldG.byteLength + oldV.byteLength);
      this.#ovGroups = nextG;
      this.#ovI64 = nextV;
    }
    this.#ovCap = nextCap;
    this.#ovMask = mask;
    this.#ovLimit = loadLimit(nextCap);
  }

  #insertI32(group: number, v: number): boolean {
    if (group < MAX_PER_GROUP) {
      const bucket = this.#groups[group] ?? this.#createGroup(group, false);
      if (v === 0) {
        if (bucket.hasZero) return false;
        bucket.hasZero = true;
        return true;
      }
      if (!bucket.wide) {
        if (bucket.bits !== null) return this.#insertBitsetI32(bucket, v);
        let slots = bucket.i32;
        let mask = bucket.mask;
        let s = hashI32(v) & mask;
        for (;;) {
          const cur = slots[s] as number;
          if (cur === 0) break;
          if (cur === v) return false;
          s = (s + 1) & mask;
        }
        if (bucket.size + 1 > bucket.limit) {
          if (this.#growGroupI32(bucket, bucket.size + 1, v))
            return this.#insertBitsetI32(bucket, v);
          slots = bucket.i32;
          mask = bucket.mask;
          s = hashI32(v) & mask;
          while (slots[s] !== 0) s = (s + 1) & mask;
        }
        slots[s] = v;
        bucket.size++;
        return true;
      }
      if (this.#family === "f64") return this.#insertBucketF64(bucket, v);
      return this.#insertBucketI64(bucket, v, v >> 31);
    }
    this.#ensureOverflow(false);
    if (!this.#ovWide) {
      const gp = group + 1;
      let groups = this.#ovGroups;
      let values = this.#ovI32;
      let mask = this.#ovMask;
      let s = hashPairI32(group, v) & mask;
      for (;;) {
        const curG = groups[s] as number;
        if (curG === 0) break;
        if (curG === gp && values[s] === v) return false;
        s = (s + 1) & mask;
      }
      if (this.#ovSize + 1 > this.#ovLimit) {
        this.#growOverflow();
        groups = this.#ovGroups;
        values = this.#ovI32;
        mask = this.#ovMask;
        s = hashPairI32(group, v) & mask;
        while (groups[s] !== 0) s = (s + 1) & mask;
      }
      groups[s] = gp;
      values[s] = v;
      this.#ovSize++;
      return true;
    }
    if (this.#family === "f64") return this.#insertOverflowF64(group, v);
    return this.#insertOverflowI64(group, v, v >> 31);
  }

  #insertBucketF64(bucket: GroupBucket, v: number): boolean {
    let slots = bucket.f64;
    let mask = bucket.mask;
    let s = hashF64(v) & mask;
    for (;;) {
      const cur = slots[s] as number;
      if (cur === 0) break;
      if (cur === v) return false;
      s = (s + 1) & mask;
    }
    if (bucket.size + 1 > bucket.limit) {
      this.#growGroupF64(bucket);
      slots = bucket.f64;
      mask = bucket.mask;
      s = hashF64(v) & mask;
      while (slots[s] !== 0) s = (s + 1) & mask;
    }
    slots[s] = v;
    bucket.size++;
    return true;
  }

  #insertOverflowF64(group: number, v: number): boolean {
    const gp = group + 1;
    const isNaNVal = v !== v;
    const norm = isNaNVal ? NaN : v + 0;
    let groups = this.#ovGroups;
    let values = this.#ovF64;
    let mask = this.#ovMask;
    let s = hashPairF64(group, norm) & mask;
    for (;;) {
      const curG = groups[s] as number;
      if (curG === 0) break;
      if (curG === gp) {
        const curV = values[s] as number;
        if (curV === norm || (isNaNVal && curV !== curV)) return false;
      }
      s = (s + 1) & mask;
    }
    if (this.#ovSize + 1 > this.#ovLimit) {
      this.#growOverflow();
      groups = this.#ovGroups;
      values = this.#ovF64;
      mask = this.#ovMask;
      s = hashPairF64(group, norm) & mask;
      while (groups[s] !== 0) s = (s + 1) & mask;
    }
    groups[s] = gp;
    values[s] = norm;
    this.#ovSize++;
    return true;
  }

  #insertF64(group: number, raw: number): boolean {
    const v = raw + 0;
    if (v !== v) {
      if (group < MAX_PER_GROUP) {
        const bucket = this.#groups[group] ?? this.#createGroup(group, false);
        if (bucket.hasNaN) return false;
        bucket.hasNaN = true;
        return true;
      }
      this.#ensureOverflow(true);
      return this.#insertOverflowF64(group, NaN);
    }
    const iv = v | 0;
    if (iv === v) return this.#insertI32(group, iv);
    if (group < MAX_PER_GROUP) {
      let bucket = this.#groups[group];
      if (bucket === null || bucket === undefined) bucket = this.#createGroup(group, true);
      else if (!bucket.wide) this.#upgradeGroupF64(bucket);
      return this.#insertBucketF64(bucket, v);
    }
    this.#ensureOverflow(true);
    return this.#insertOverflowF64(group, v);
  }

  #insertBucketI64(bucket: GroupBucket, lo: number, hi: number): boolean {
    let slots = bucket.i64;
    let mask = bucket.mask;
    let s = hashI64(lo, hi) & mask;
    for (;;) {
      const cLo = slots[s * 2] as number;
      const cHi = slots[s * 2 + 1] as number;
      if (cLo === 0 && cHi === 0) break;
      if (cLo === lo && cHi === hi) return false;
      s = (s + 1) & mask;
    }
    if (bucket.size + 1 > bucket.limit) {
      this.#growGroupI64(bucket);
      slots = bucket.i64;
      mask = bucket.mask;
      s = hashI64(lo, hi) & mask;
      while ((slots[s * 2] as number) !== 0 || (slots[s * 2 + 1] as number) !== 0)
        s = (s + 1) & mask;
    }
    slots[s * 2] = lo;
    slots[s * 2 + 1] = hi;
    bucket.size++;
    return true;
  }

  #insertOverflowI64(group: number, lo: number, hi: number): boolean {
    const gp = group + 1;
    let groups = this.#ovGroups;
    let values = this.#ovI64;
    let mask = this.#ovMask;
    let s = hashPairI64(group, lo, hi) & mask;
    for (;;) {
      const curG = groups[s] as number;
      if (curG === 0) break;
      if (curG === gp && values[s * 2] === lo && values[s * 2 + 1] === hi) return false;
      s = (s + 1) & mask;
    }
    if (this.#ovSize + 1 > this.#ovLimit) {
      this.#growOverflow();
      groups = this.#ovGroups;
      values = this.#ovI64;
      mask = this.#ovMask;
      s = hashPairI64(group, lo, hi) & mask;
      while (groups[s] !== 0) s = (s + 1) & mask;
    }
    groups[s] = gp;
    values[s * 2] = lo;
    values[s * 2 + 1] = hi;
    this.#ovSize++;
    return true;
  }

  #insertI64(group: number, lo: number, hi: number): boolean {
    if (hi === lo >> 31) return this.#insertI32(group, lo);
    if (group < MAX_PER_GROUP) {
      let bucket = this.#groups[group];
      if (bucket === null || bucket === undefined) bucket = this.#createGroup(group, true);
      else if (!bucket.wide) this.#upgradeGroupI64(bucket);
      return this.#insertBucketI64(bucket, lo, hi);
    }
    this.#ensureOverflow(true);
    return this.#insertOverflowI64(group, lo, hi);
  }

  #filterDenseF64(
    values: Float64Array,
    gids: Int32Array,
    count: number,
    scalar: boolean,
    outRows: Uint16Array,
  ): number {
    let outCount = 0;
    const buckets = this.#groups;
    if (scalar) {
      const bucket = (buckets[0] as GroupBucket | null) ?? this.#createGroup(0, false);
      if (!bucket.wide) {
        if (bucket.bits !== null) {
          let bits = bucket.bits;
          let bitRange = bucket.bitRange;
          let size = bucket.size;
          for (let i = 0; i < count; i++) {
            const raw = values[i] as number;
            const iv = raw | 0;
            if (iv === raw && iv > 0 && iv < bitRange) {
              const w = iv >>> 5;
              const m = 1 << (iv & 31);
              const cur = bits[w] as number;
              if ((cur & m) !== 0) continue;
              bits[w] = cur | m;
              size++;
              outRows[outCount++] = i;
              continue;
            }
            bucket.size = size;
            const added =
              iv === raw && iv !== 0
                ? this.#insertBitsetI32(bucket, iv, count - i)
                : this.#insertF64(0, raw);
            if (added) outRows[outCount++] = i;
            const refreshed = this.#groups[0]?.bits ?? null;
            if (refreshed === null) {
              for (let j = i + 1; j < count; j++) {
                if (this.#insertF64(0, values[j] as number)) outRows[outCount++] = j;
              }
              return outCount;
            }
            bits = refreshed;
            bitRange = bucket.bitRange;
            size = bucket.size;
          }
          bucket.size = size;
          return outCount;
        }
        let slots = bucket.i32;
        let mask = bucket.mask;
        let limit = bucket.limit;
        let size = bucket.size;
        for (let i = 0; i < count; i++) {
          const raw = values[i] as number;
          const iv = raw | 0;
          if (iv === raw && iv !== 0) {
            let h = Math.imul(iv, 0x9e3779b1);
            h ^= h >>> 16;
            h = Math.imul(h, 0x85ebca6b);
            let s = (h ^ (h >>> 13)) & mask;
            let cur = slots[s] as number;
            while (cur !== 0 && cur !== iv) {
              s = (s + 1) & mask;
              cur = slots[s] as number;
            }
            if (cur === iv) continue;
            if (size + 1 > limit) {
              bucket.size = size;
              if (this.#growGroupI32(bucket, size + (count - i), iv)) {
                if (this.#insertBitsetI32(bucket, iv, count - i)) outRows[outCount++] = i;
                for (let j = i + 1; j < count; j++) {
                  const wRaw = values[j] as number;
                  const wIv = wRaw | 0;
                  const curBits = this.#groups[0]?.bits ?? null;
                  if (curBits !== null && wIv === wRaw && wIv > 0 && wIv < bucket.bitRange) {
                    const ww = wIv >>> 5;
                    const wm = 1 << (wIv & 31);
                    const wc = curBits[ww] as number;
                    if ((wc & wm) === 0) {
                      curBits[ww] = wc | wm;
                      bucket.size++;
                      outRows[outCount++] = j;
                    }
                  } else if (this.#insertF64(0, wRaw)) {
                    outRows[outCount++] = j;
                  }
                }
                return outCount;
              }
              slots = bucket.i32;
              mask = bucket.mask;
              limit = bucket.limit;
              s = hashI32(iv) & mask;
              while (slots[s] !== 0) s = (s + 1) & mask;
            }
            slots[s] = iv;
            size++;
            outRows[outCount++] = i;
            continue;
          }
          bucket.size = size;
          if (this.#insertF64(0, raw)) outRows[outCount++] = i;
          const curBucket = this.#groups[0];
          if (
            curBucket === null ||
            curBucket === undefined ||
            curBucket.wide ||
            curBucket.bits !== null
          ) {
            for (let j = i + 1; j < count; j++) {
              if (this.#insertF64(0, values[j] as number)) outRows[outCount++] = j;
            }
            return outCount;
          }
          slots = bucket.i32;
          mask = bucket.mask;
          limit = bucket.limit;
          size = bucket.size;
        }
        bucket.size = size;
        return outCount;
      }
      for (let i = 0; i < count; i++) {
        if (this.#insertF64(0, values[i] as number)) outRows[outCount++] = i;
      }
      return outCount;
    }
    let groupBits = this.#groupBits;
    let groupBitRanges = this.#groupBitRanges;
    if (
      groupBits !== null &&
      groupBitRanges !== null &&
      this.#bitsetGroups > 0 &&
      this.#bitsetGroups === this.#activePerGroup
    ) {
      for (let i = 0; i < count; i++) {
        const group = gids[i] as number;
        const raw = values[i] as number;
        const iv = raw | 0;
        if (iv === raw && group >>> 8 === 0 && iv > 0 && iv < (groupBitRanges[group] as number)) {
          const bits = groupBits[group] as Uint32Array;
          const w = iv >>> 5;
          const m = 1 << (iv & 31);
          const cur = bits[w] as number;
          if ((cur & m) !== 0) continue;
          bits[w] = cur | m;
          (buckets[group] as GroupBucket).size++;
          outRows[outCount++] = i;
          continue;
        }
        if (this.#insertF64(group, raw)) outRows[outCount++] = i;
      }
      return outCount;
    }
    for (let i = 0; i < count; i++) {
      const group = gids[i] as number;
      const raw = values[i] as number;
      const iv = raw | 0;
      if (iv === raw && iv !== 0 && group >>> 8 === 0) {
        if (groupBits !== null && groupBitRanges !== null) {
          const bits = groupBits[group] as Uint32Array | null;
          if (bits !== null) {
            if (iv > 0 && iv < (groupBitRanges[group] as number)) {
              const w = iv >>> 5;
              const m = 1 << (iv & 31);
              const cur = bits[w] as number;
              if ((cur & m) !== 0) continue;
              bits[w] = cur | m;
              (buckets[group] as GroupBucket).size++;
              outRows[outCount++] = i;
              continue;
            }
            const bucket = buckets[group] as GroupBucket;
            const rem = countRemainingGroup(gids, i, count, group);
            if (this.#insertBitsetI32(bucket, iv, rem)) outRows[outCount++] = i;
            continue;
          }
        }
        const bucket = buckets[group] as GroupBucket | null;
        if (bucket !== null && !bucket.wide && bucket.bits === null) {
          let slots = bucket.i32;
          let mask = bucket.mask;
          let h = Math.imul(iv, 0x9e3779b1);
          h ^= h >>> 16;
          h = Math.imul(h, 0x85ebca6b);
          let s = (h ^ (h >>> 13)) & mask;
          let cur = slots[s] as number;
          while (cur !== 0 && cur !== iv) {
            s = (s + 1) & mask;
            cur = slots[s] as number;
          }
          if (cur === iv) continue;
          if (bucket.size + 1 > bucket.limit) {
            const rem = countRemainingGroup(gids, i, count, group);
            if (this.#growGroupI32(bucket, bucket.size + rem, iv)) {
              groupBits = this.#groupBits;
              groupBitRanges = this.#groupBitRanges;
              if (this.#insertBitsetI32(bucket, iv, rem)) outRows[outCount++] = i;
              continue;
            }
            slots = bucket.i32;
            mask = bucket.mask;
            s = hashI32(iv) & mask;
            while (slots[s] !== 0) s = (s + 1) & mask;
          }
          slots[s] = iv;
          bucket.size++;
          outRows[outCount++] = i;
          continue;
        }
      }
      if (this.#insertF64(group, raw)) outRows[outCount++] = i;
      groupBits = this.#groupBits;
      groupBitRanges = this.#groupBitRanges;
    }
    return outCount;
  }

  /** Fast path for flat `f64` vectors with a validity bitmap (e.g. `COUNT(DISTINCT CASE WHEN ...)`). */
  #filterValidF64(
    values: Float64Array,
    validity: Uint32Array,
    gids: Int32Array,
    count: number,
    scalar: boolean,
    outRows: Uint16Array,
  ): number {
    let outCount = 0;
    const buckets = this.#groups;
    const fullWords = count >>> 5;
    const tail = count & 31;
    const tailMask = tail > 0 ? ((1 << tail) >>> 0) - 1 : 0;
    if (scalar) {
      const bucket = (buckets[0] as GroupBucket | null) ?? this.#createGroup(0, false);
      if (!bucket.wide && bucket.bits !== null) {
        let bits = bucket.bits;
        let bitRange = bucket.bitRange;
        let size = bucket.size;
        for (let wi = 0; wi <= fullWords; wi++) {
          let word =
            wi < fullWords
              ? (validity[wi] as number)
              : tail > 0
                ? (validity[wi] as number) & tailMask
                : 0;
          if (word === 0) continue;
          const base = wi << 5;
          while (word !== 0) {
            const lsb = word & -word;
            const i = base + (31 - Math.clz32(lsb));
            word ^= lsb;
            const raw = values[i] as number;
            const iv = raw | 0;
            if (iv === raw && iv > 0 && iv < bitRange) {
              const w = iv >>> 5;
              const m = 1 << (iv & 31);
              const cur = bits[w] as number;
              if ((cur & m) !== 0) continue;
              bits[w] = cur | m;
              size++;
              outRows[outCount++] = i;
              continue;
            }
            bucket.size = size;
            const added =
              iv === raw && iv !== 0
                ? this.#insertBitsetI32(bucket, iv, 1)
                : this.#insertF64(0, raw);
            if (added) outRows[outCount++] = i;
            const refreshed = this.#groups[0]?.bits ?? null;
            if (refreshed === null) {
              while (word !== 0) {
                const l2 = word & -word;
                const j = base + (31 - Math.clz32(l2));
                word ^= l2;
                if (this.#insertF64(0, values[j] as number)) outRows[outCount++] = j;
              }
              for (let wj = wi + 1; wj <= fullWords; wj++) {
                let w2 =
                  wj < fullWords
                    ? (validity[wj] as number)
                    : tail > 0
                      ? (validity[wj] as number) & tailMask
                      : 0;
                if (w2 === 0) continue;
                const b2 = wj << 5;
                while (w2 !== 0) {
                  const l2 = w2 & -w2;
                  const j = b2 + (31 - Math.clz32(l2));
                  w2 ^= l2;
                  if (this.#insertF64(0, values[j] as number)) outRows[outCount++] = j;
                }
              }
              return outCount;
            }
            bits = refreshed;
            bitRange = bucket.bitRange;
            size = bucket.size;
          }
        }
        bucket.size = size;
        return outCount;
      }
      for (let wi = 0; wi <= fullWords; wi++) {
        let word =
          wi < fullWords
            ? (validity[wi] as number)
            : tail > 0
              ? (validity[wi] as number) & tailMask
              : 0;
        if (word === 0) continue;
        const base = wi << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const i = base + (31 - Math.clz32(lsb));
          word ^= lsb;
          if (this.#insertF64(0, values[i] as number)) outRows[outCount++] = i;
        }
      }
      return outCount;
    }

    let groupBits = this.#groupBits;
    let groupBitRanges = this.#groupBitRanges;
    if (
      groupBits !== null &&
      groupBitRanges !== null &&
      this.#bitsetGroups > 0 &&
      this.#bitsetGroups === this.#activePerGroup
    ) {
      for (let wi = 0; wi <= fullWords; wi++) {
        let word =
          wi < fullWords
            ? (validity[wi] as number)
            : tail > 0
              ? (validity[wi] as number) & tailMask
              : 0;
        if (word === 0) continue;
        const base = wi << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const i = base + (31 - Math.clz32(lsb));
          word ^= lsb;
          const group = gids[i] as number;
          const raw = values[i] as number;
          const iv = raw | 0;
          if (iv === raw && group >>> 8 === 0 && iv > 0 && iv < (groupBitRanges[group] as number)) {
            const bits = groupBits[group] as Uint32Array;
            const w = iv >>> 5;
            const m = 1 << (iv & 31);
            const cur = bits[w] as number;
            if ((cur & m) !== 0) continue;
            bits[w] = cur | m;
            (buckets[group] as GroupBucket).size++;
            outRows[outCount++] = i;
            continue;
          }
          if (this.#insertF64(group, raw)) outRows[outCount++] = i;
        }
      }
      return outCount;
    }

    for (let wi = 0; wi <= fullWords; wi++) {
      let word =
        wi < fullWords
          ? (validity[wi] as number)
          : tail > 0
            ? (validity[wi] as number) & tailMask
            : 0;
      if (word === 0) continue;
      const base = wi << 5;
      while (word !== 0) {
        const lsb = word & -word;
        const i = base + (31 - Math.clz32(lsb));
        word ^= lsb;
        const group = gids[i] as number;
        const raw = values[i] as number;
        const iv = raw | 0;
        if (iv === raw && iv !== 0 && group >>> 8 === 0) {
          if (groupBits !== null && groupBitRanges !== null) {
            const bitRange = groupBitRanges[group] as number;
            if (bitRange > 0) {
              if (iv > 0 && iv < bitRange) {
                const bits = groupBits[group] as Uint32Array;
                const w = iv >>> 5;
                const m = 1 << (iv & 31);
                const cur = bits[w] as number;
                if ((cur & m) !== 0) continue;
                bits[w] = cur | m;
                (buckets[group] as GroupBucket).size++;
                outRows[outCount++] = i;
                continue;
              }
              const bucket = buckets[group] as GroupBucket;
              if (this.#insertBitsetI32(bucket, iv, 1)) outRows[outCount++] = i;
              continue;
            }
          }
          const bucket = buckets[group] as GroupBucket | null;
          if (bucket !== null && !bucket.wide && bucket.bits === null) {
            let slots = bucket.i32;
            let mask = bucket.mask;
            let h = Math.imul(iv, 0x9e3779b1);
            h ^= h >>> 16;
            h = Math.imul(h, 0x85ebca6b);
            let s = (h ^ (h >>> 13)) & mask;
            let cur = slots[s] as number;
            while (cur !== 0 && cur !== iv) {
              s = (s + 1) & mask;
              cur = slots[s] as number;
            }
            if (cur === iv) continue;
            if (bucket.size + 1 > bucket.limit) {
              if (this.#growGroupI32(bucket, bucket.size + 1, iv)) {
                groupBits = this.#groupBits;
                groupBitRanges = this.#groupBitRanges;
                if (this.#insertBitsetI32(bucket, iv, 1)) outRows[outCount++] = i;
                continue;
              }
              slots = bucket.i32;
              mask = bucket.mask;
              s = hashI32(iv) & mask;
              while (slots[s] !== 0) s = (s + 1) & mask;
            }
            slots[s] = iv;
            bucket.size++;
            outRows[outCount++] = i;
            continue;
          }
        }
        if (this.#insertF64(group, raw)) outRows[outCount++] = i;
        groupBits = this.#groupBits;
        groupBitRanges = this.#groupBitRanges;
      }
    }
    return outCount;
  }

  /** Fast path for flat `i32`/`date` vectors with a validity bitmap using word-level `clz32` loops. */
  #filterValidI32(
    values: Int32Array,
    validity: Uint32Array,
    gids: Int32Array,
    count: number,
    scalar: boolean,
    outRows: Uint16Array,
  ): number {
    let outCount = 0;
    const buckets = this.#groups;
    const fullWords = count >>> 5;
    const tail = count & 31;
    const tailMask = tail > 0 ? ((1 << tail) >>> 0) - 1 : 0;
    if (scalar) {
      const bucket = (buckets[0] as GroupBucket | null) ?? this.#createGroup(0, false);
      if (!bucket.wide && bucket.bits !== null) {
        let bits = bucket.bits;
        let bitRange = bucket.bitRange;
        let size = bucket.size;
        for (let wi = 0; wi <= fullWords; wi++) {
          let word =
            wi < fullWords
              ? (validity[wi] as number)
              : tail > 0
                ? (validity[wi] as number) & tailMask
                : 0;
          if (word === 0) continue;
          const base = wi << 5;
          while (word !== 0) {
            const lsb = word & -word;
            const i = base + (31 - Math.clz32(lsb));
            word ^= lsb;
            const iv = values[i] as number;
            if (iv > 0 && iv < bitRange) {
              const w = iv >>> 5;
              const m = 1 << (iv & 31);
              const cur = bits[w] as number;
              if ((cur & m) !== 0) continue;
              bits[w] = cur | m;
              size++;
              outRows[outCount++] = i;
              continue;
            }
            if (iv === 0) {
              if (!bucket.hasZero) {
                bucket.hasZero = true;
                outRows[outCount++] = i;
              }
              continue;
            }
            bucket.size = size;
            if (this.#insertBitsetI32(bucket, iv, 1)) outRows[outCount++] = i;
            const refreshed = this.#groups[0]?.bits ?? null;
            if (refreshed === null) {
              while (word !== 0) {
                const l2 = word & -word;
                const j = base + (31 - Math.clz32(l2));
                word ^= l2;
                if (this.#insertI32(0, values[j] as number)) outRows[outCount++] = j;
              }
              for (let wj = wi + 1; wj <= fullWords; wj++) {
                let w2 =
                  wj < fullWords
                    ? (validity[wj] as number)
                    : tail > 0
                      ? (validity[wj] as number) & tailMask
                      : 0;
                if (w2 === 0) continue;
                const b2 = wj << 5;
                while (w2 !== 0) {
                  const l2 = w2 & -w2;
                  const j = b2 + (31 - Math.clz32(l2));
                  w2 ^= l2;
                  if (this.#insertI32(0, values[j] as number)) outRows[outCount++] = j;
                }
              }
              return outCount;
            }
            bits = refreshed;
            bitRange = bucket.bitRange;
            size = bucket.size;
          }
        }
        bucket.size = size;
        return outCount;
      }
      for (let wi = 0; wi <= fullWords; wi++) {
        let word =
          wi < fullWords
            ? (validity[wi] as number)
            : tail > 0
              ? (validity[wi] as number) & tailMask
              : 0;
        if (word === 0) continue;
        const base = wi << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const i = base + (31 - Math.clz32(lsb));
          word ^= lsb;
          if (this.#insertI32(0, values[i] as number)) outRows[outCount++] = i;
        }
      }
      return outCount;
    }

    let groupBits = this.#groupBits;
    let groupBitRanges = this.#groupBitRanges;
    if (
      groupBits !== null &&
      groupBitRanges !== null &&
      this.#bitsetGroups > 0 &&
      this.#bitsetGroups === this.#activePerGroup
    ) {
      for (let wi = 0; wi <= fullWords; wi++) {
        let word =
          wi < fullWords
            ? (validity[wi] as number)
            : tail > 0
              ? (validity[wi] as number) & tailMask
              : 0;
        if (word === 0) continue;
        const base = wi << 5;
        while (word !== 0) {
          const lsb = word & -word;
          const i = base + (31 - Math.clz32(lsb));
          word ^= lsb;
          const group = gids[i] as number;
          const iv = values[i] as number;
          if (group >>> 8 === 0 && iv > 0 && iv < (groupBitRanges[group] as number)) {
            const bits = groupBits[group] as Uint32Array;
            const w = iv >>> 5;
            const m = 1 << (iv & 31);
            const cur = bits[w] as number;
            if ((cur & m) !== 0) continue;
            bits[w] = cur | m;
            (buckets[group] as GroupBucket).size++;
            outRows[outCount++] = i;
            continue;
          }
          if (this.#insertI32(group, iv)) outRows[outCount++] = i;
        }
      }
      return outCount;
    }

    for (let wi = 0; wi <= fullWords; wi++) {
      let word =
        wi < fullWords
          ? (validity[wi] as number)
          : tail > 0
            ? (validity[wi] as number) & tailMask
            : 0;
      if (word === 0) continue;
      const base = wi << 5;
      while (word !== 0) {
        const lsb = word & -word;
        const i = base + (31 - Math.clz32(lsb));
        word ^= lsb;
        const group = gids[i] as number;
        const iv = values[i] as number;
        if (iv !== 0 && group >>> 8 === 0) {
          if (groupBits !== null && groupBitRanges !== null) {
            const bitRange = groupBitRanges[group] as number;
            if (bitRange > 0) {
              if (iv > 0 && iv < bitRange) {
                const bits = groupBits[group] as Uint32Array;
                const w = iv >>> 5;
                const m = 1 << (iv & 31);
                const cur = bits[w] as number;
                if ((cur & m) !== 0) continue;
                bits[w] = cur | m;
                (buckets[group] as GroupBucket).size++;
                outRows[outCount++] = i;
                continue;
              }
              const bucket = buckets[group] as GroupBucket;
              if (this.#insertBitsetI32(bucket, iv, 1)) outRows[outCount++] = i;
              continue;
            }
          }
          const bucket = buckets[group] as GroupBucket | null;
          if (bucket !== null && !bucket.wide && bucket.bits === null) {
            let slots = bucket.i32;
            let mask = bucket.mask;
            let h = Math.imul(iv, 0x9e3779b1);
            h ^= h >>> 16;
            h = Math.imul(h, 0x85ebca6b);
            let s = (h ^ (h >>> 13)) & mask;
            let cur = slots[s] as number;
            while (cur !== 0 && cur !== iv) {
              s = (s + 1) & mask;
              cur = slots[s] as number;
            }
            if (cur === iv) continue;
            if (bucket.size + 1 > bucket.limit) {
              if (this.#growGroupI32(bucket, bucket.size + 1, iv)) {
                groupBits = this.#groupBits;
                groupBitRanges = this.#groupBitRanges;
                if (this.#insertBitsetI32(bucket, iv, 1)) outRows[outCount++] = i;
                continue;
              }
              slots = bucket.i32;
              mask = bucket.mask;
              s = hashI32(iv) & mask;
              while (slots[s] !== 0) s = (s + 1) & mask;
            }
            slots[s] = iv;
            bucket.size++;
            outRows[outCount++] = i;
            continue;
          }
        }
        if (this.#insertI32(group, iv)) outRows[outCount++] = i;
        groupBits = this.#groupBits;
        groupBitRanges = this.#groupBitRanges;
      }
    }
    return outCount;
  }

  #filterDenseI32(
    values: Int32Array,
    gids: Int32Array,
    count: number,
    scalar: boolean,
    outRows: Uint16Array,
  ): number {
    let outCount = 0;
    const buckets = this.#groups;
    if (scalar) {
      const bucket = (buckets[0] as GroupBucket | null) ?? this.#createGroup(0, false);
      if (!bucket.wide) {
        if (bucket.bits !== null) {
          let bits = bucket.bits;
          let bitRange = bucket.bitRange;
          let size = bucket.size;
          for (let i = 0; i < count; i++) {
            const iv = values[i] as number;
            if (iv > 0 && iv < bitRange) {
              const w = iv >>> 5;
              const m = 1 << (iv & 31);
              const cur = bits[w] as number;
              if ((cur & m) !== 0) continue;
              bits[w] = cur | m;
              size++;
              outRows[outCount++] = i;
              continue;
            }
            if (iv === 0) {
              if (!bucket.hasZero) {
                bucket.hasZero = true;
                outRows[outCount++] = i;
              }
              continue;
            }
            bucket.size = size;
            if (this.#insertBitsetI32(bucket, iv, count - i)) outRows[outCount++] = i;
            const refreshed = this.#groups[0]?.bits ?? null;
            if (refreshed === null) {
              for (let j = i + 1; j < count; j++) {
                if (this.#insertI32(0, values[j] as number)) outRows[outCount++] = j;
              }
              return outCount;
            }
            bits = refreshed;
            bitRange = bucket.bitRange;
            size = bucket.size;
          }
          bucket.size = size;
          return outCount;
        }
        let slots = bucket.i32;
        let mask = bucket.mask;
        let limit = bucket.limit;
        let size = bucket.size;
        for (let i = 0; i < count; i++) {
          const iv = values[i] as number;
          if (iv !== 0) {
            let h = Math.imul(iv, 0x9e3779b1);
            h ^= h >>> 16;
            h = Math.imul(h, 0x85ebca6b);
            let s = (h ^ (h >>> 13)) & mask;
            let cur = slots[s] as number;
            while (cur !== 0 && cur !== iv) {
              s = (s + 1) & mask;
              cur = slots[s] as number;
            }
            if (cur === iv) continue;
            if (size + 1 > limit) {
              bucket.size = size;
              if (this.#growGroupI32(bucket, size + (count - i), iv)) {
                if (this.#insertBitsetI32(bucket, iv, count - i)) outRows[outCount++] = i;
                for (let j = i + 1; j < count; j++) {
                  const wIv = values[j] as number;
                  const curBits = this.#groups[0]?.bits ?? null;
                  if (curBits !== null && wIv > 0 && wIv < bucket.bitRange) {
                    const ww = wIv >>> 5;
                    const wm = 1 << (wIv & 31);
                    const wc = curBits[ww] as number;
                    if ((wc & wm) === 0) {
                      curBits[ww] = wc | wm;
                      bucket.size++;
                      outRows[outCount++] = j;
                    }
                  } else if (this.#insertI32(0, wIv)) {
                    outRows[outCount++] = j;
                  }
                }
                return outCount;
              }
              slots = bucket.i32;
              mask = bucket.mask;
              limit = bucket.limit;
              s = hashI32(iv) & mask;
              while (slots[s] !== 0) s = (s + 1) & mask;
            }
            slots[s] = iv;
            size++;
            outRows[outCount++] = i;
            continue;
          }
          if (!bucket.hasZero) {
            bucket.hasZero = true;
            outRows[outCount++] = i;
          }
        }
        bucket.size = size;
        return outCount;
      }
      for (let i = 0; i < count; i++) {
        if (this.#insertI32(0, values[i] as number)) outRows[outCount++] = i;
      }
      return outCount;
    }
    let groupBits = this.#groupBits;
    let groupBitRanges = this.#groupBitRanges;
    if (
      groupBits !== null &&
      groupBitRanges !== null &&
      this.#bitsetGroups > 0 &&
      this.#bitsetGroups === this.#activePerGroup
    ) {
      for (let i = 0; i < count; i++) {
        const group = gids[i] as number;
        const iv = values[i] as number;
        if (group >>> 8 === 0 && iv > 0 && iv < (groupBitRanges[group] as number)) {
          const bits = groupBits[group] as Uint32Array;
          const w = iv >>> 5;
          const m = 1 << (iv & 31);
          const cur = bits[w] as number;
          if ((cur & m) !== 0) continue;
          bits[w] = cur | m;
          (buckets[group] as GroupBucket).size++;
          outRows[outCount++] = i;
          continue;
        }
        if (this.#insertI32(group, iv)) outRows[outCount++] = i;
      }
      return outCount;
    }
    for (let i = 0; i < count; i++) {
      const group = gids[i] as number;
      const iv = values[i] as number;
      if (iv !== 0 && group >>> 8 === 0) {
        if (groupBits !== null && groupBitRanges !== null) {
          const bitRange = groupBitRanges[group] as number;
          if (bitRange > 0) {
            if (iv > 0 && iv < bitRange) {
              const bits = groupBits[group] as Uint32Array;
              const w = iv >>> 5;
              const m = 1 << (iv & 31);
              const cur = bits[w] as number;
              if ((cur & m) !== 0) continue;
              bits[w] = cur | m;
              (buckets[group] as GroupBucket).size++;
              outRows[outCount++] = i;
              continue;
            }
            const bucket = buckets[group] as GroupBucket;
            const rem = countRemainingGroup(gids, i, count, group);
            if (this.#insertBitsetI32(bucket, iv, rem)) outRows[outCount++] = i;
            continue;
          }
        }
        const bucket = buckets[group] as GroupBucket | null;
        if (bucket !== null && !bucket.wide && bucket.bits === null) {
          let slots = bucket.i32;
          let mask = bucket.mask;
          let h = Math.imul(iv, 0x9e3779b1);
          h ^= h >>> 16;
          h = Math.imul(h, 0x85ebca6b);
          let s = (h ^ (h >>> 13)) & mask;
          let cur = slots[s] as number;
          while (cur !== 0 && cur !== iv) {
            s = (s + 1) & mask;
            cur = slots[s] as number;
          }
          if (cur === iv) continue;
          if (bucket.size + 1 > bucket.limit) {
            const rem = countRemainingGroup(gids, i, count, group);
            if (this.#growGroupI32(bucket, bucket.size + rem, iv)) {
              groupBits = this.#groupBits;
              groupBitRanges = this.#groupBitRanges;
              if (this.#insertBitsetI32(bucket, iv, rem)) outRows[outCount++] = i;
              continue;
            }
            slots = bucket.i32;
            mask = bucket.mask;
            s = hashI32(iv) & mask;
            while (slots[s] !== 0) s = (s + 1) & mask;
          }
          slots[s] = iv;
          bucket.size++;
          outRows[outCount++] = i;
          continue;
        }
      }
      if (this.#insertI32(group, iv)) outRows[outCount++] = i;
      groupBits = this.#groupBits;
      groupBitRanges = this.#groupBitRanges;
    }
    return outCount;
  }

  #filterDenseSafeI64(
    values: Float64Array,
    gids: Int32Array,
    count: number,
    scalar: boolean,
    outRows: Uint16Array,
  ): number {
    let outCount = 0;
    const buckets = this.#groups;
    if (scalar) {
      const bucket = (buckets[0] as GroupBucket | null) ?? this.#createGroup(0, false);
      if (!bucket.wide) {
        if (bucket.bits !== null) {
          let bits = bucket.bits;
          let bitRange = bucket.bitRange;
          let size = bucket.size;
          for (let i = 0; i < count; i++) {
            const v = values[i] as number;
            const iv = v | 0;
            if (iv === v && iv > 0 && iv < bitRange) {
              const w = iv >>> 5;
              const m = 1 << (iv & 31);
              const cur = bits[w] as number;
              if ((cur & m) !== 0) continue;
              bits[w] = cur | m;
              size++;
              outRows[outCount++] = i;
              continue;
            }
            bucket.size = size;
            const added =
              iv === v && iv !== 0
                ? this.#insertBitsetI32(bucket, iv, count - i)
                : iv === v
                  ? this.#insertI32(0, iv)
                  : this.#insertI64(0, safeToLo(v), safeToHi(v));
            if (added) outRows[outCount++] = i;
            const refreshed = this.#groups[0]?.bits ?? null;
            if (refreshed === null) {
              for (let j = i + 1; j < count; j++) {
                const w = values[j] as number;
                const iw = w | 0;
                if (
                  iw === w ? this.#insertI32(0, iw) : this.#insertI64(0, safeToLo(w), safeToHi(w))
                ) {
                  outRows[outCount++] = j;
                }
              }
              return outCount;
            }
            bits = refreshed;
            bitRange = bucket.bitRange;
            size = bucket.size;
          }
          bucket.size = size;
          return outCount;
        }
        let slots = bucket.i32;
        let mask = bucket.mask;
        let limit = bucket.limit;
        let size = bucket.size;
        for (let i = 0; i < count; i++) {
          const v = values[i] as number;
          const iv = v | 0;
          if (iv === v && iv !== 0) {
            let h = Math.imul(iv, 0x9e3779b1);
            h ^= h >>> 16;
            h = Math.imul(h, 0x85ebca6b);
            let s = (h ^ (h >>> 13)) & mask;
            let cur = slots[s] as number;
            while (cur !== 0 && cur !== iv) {
              s = (s + 1) & mask;
              cur = slots[s] as number;
            }
            if (cur === iv) continue;
            if (size + 1 > limit) {
              bucket.size = size;
              if (this.#growGroupI32(bucket, size + (count - i), iv)) {
                if (this.#insertBitsetI32(bucket, iv, count - i)) outRows[outCount++] = i;
                for (let j = i + 1; j < count; j++) {
                  const w = values[j] as number;
                  const iw = w | 0;
                  const curBits = this.#groups[0]?.bits ?? null;
                  if (curBits !== null && iw === w && iw > 0 && iw < bucket.bitRange) {
                    const ww = iw >>> 5;
                    const wm = 1 << (iw & 31);
                    const wc = curBits[ww] as number;
                    if ((wc & wm) === 0) {
                      curBits[ww] = wc | wm;
                      bucket.size++;
                      outRows[outCount++] = j;
                    }
                  } else if (
                    iw === w ? this.#insertI32(0, iw) : this.#insertI64(0, safeToLo(w), safeToHi(w))
                  ) {
                    outRows[outCount++] = j;
                  }
                }
                return outCount;
              }
              slots = bucket.i32;
              mask = bucket.mask;
              limit = bucket.limit;
              s = hashI32(iv) & mask;
              while (slots[s] !== 0) s = (s + 1) & mask;
            }
            slots[s] = iv;
            size++;
            outRows[outCount++] = i;
            continue;
          }
          bucket.size = size;
          const added =
            iv === v ? this.#insertI32(0, iv) : this.#insertI64(0, safeToLo(v), safeToHi(v));
          if (added) outRows[outCount++] = i;
          const curBucket = this.#groups[0];
          if (
            curBucket === null ||
            curBucket === undefined ||
            curBucket.wide ||
            curBucket.bits !== null
          ) {
            for (let j = i + 1; j < count; j++) {
              const w = values[j] as number;
              const iw = w | 0;
              if (
                iw === w ? this.#insertI32(0, iw) : this.#insertI64(0, safeToLo(w), safeToHi(w))
              ) {
                outRows[outCount++] = j;
              }
            }
            return outCount;
          }
          slots = bucket.i32;
          mask = bucket.mask;
          limit = bucket.limit;
          size = bucket.size;
        }
        bucket.size = size;
        return outCount;
      }
      for (let i = 0; i < count; i++) {
        const v = values[i] as number;
        const iv = v | 0;
        if (iv === v ? this.#insertI32(0, iv) : this.#insertI64(0, safeToLo(v), safeToHi(v))) {
          outRows[outCount++] = i;
        }
      }
      return outCount;
    }
    let groupBits = this.#groupBits;
    let groupBitRanges = this.#groupBitRanges;
    if (
      groupBits !== null &&
      groupBitRanges !== null &&
      this.#bitsetGroups > 0 &&
      this.#bitsetGroups === this.#activePerGroup
    ) {
      for (let i = 0; i < count; i++) {
        const group = gids[i] as number;
        const v = values[i] as number;
        const iv = v | 0;
        if (iv === v && group >>> 8 === 0 && iv > 0 && iv < (groupBitRanges[group] as number)) {
          const bits = groupBits[group] as Uint32Array;
          const w = iv >>> 5;
          const m = 1 << (iv & 31);
          const cur = bits[w] as number;
          if ((cur & m) !== 0) continue;
          bits[w] = cur | m;
          (buckets[group] as GroupBucket).size++;
          outRows[outCount++] = i;
          continue;
        }
        const added =
          iv === v ? this.#insertI32(group, iv) : this.#insertI64(group, safeToLo(v), safeToHi(v));
        if (added) outRows[outCount++] = i;
      }
      return outCount;
    }
    for (let i = 0; i < count; i++) {
      const group = gids[i] as number;
      const v = values[i] as number;
      const iv = v | 0;
      if (iv === v && iv !== 0 && group >>> 8 === 0) {
        if (groupBits !== null && groupBitRanges !== null) {
          const bitRange = groupBitRanges[group] as number;
          if (bitRange > 0) {
            if (iv > 0 && iv < bitRange) {
              const bits = groupBits[group] as Uint32Array;
              const w = iv >>> 5;
              const m = 1 << (iv & 31);
              const cur = bits[w] as number;
              if ((cur & m) !== 0) continue;
              bits[w] = cur | m;
              (buckets[group] as GroupBucket).size++;
              outRows[outCount++] = i;
              continue;
            }
            const bucket = buckets[group] as GroupBucket;
            const rem = countRemainingGroup(gids, i, count, group);
            if (this.#insertBitsetI32(bucket, iv, rem)) outRows[outCount++] = i;
            continue;
          }
        }
        const bucket = buckets[group] as GroupBucket | null;
        if (bucket !== null && !bucket.wide && bucket.bits === null) {
          let slots = bucket.i32;
          let mask = bucket.mask;
          let h = Math.imul(iv, 0x9e3779b1);
          h ^= h >>> 16;
          h = Math.imul(h, 0x85ebca6b);
          let s = (h ^ (h >>> 13)) & mask;
          let cur = slots[s] as number;
          while (cur !== 0 && cur !== iv) {
            s = (s + 1) & mask;
            cur = slots[s] as number;
          }
          if (cur === iv) continue;
          if (bucket.size + 1 > bucket.limit) {
            const rem = countRemainingGroup(gids, i, count, group);
            if (this.#growGroupI32(bucket, bucket.size + rem, iv)) {
              groupBits = this.#groupBits;
              groupBitRanges = this.#groupBitRanges;
              if (this.#insertBitsetI32(bucket, iv, rem)) outRows[outCount++] = i;
              continue;
            }
            slots = bucket.i32;
            mask = bucket.mask;
            s = hashI32(iv) & mask;
            while (slots[s] !== 0) s = (s + 1) & mask;
          }
          slots[s] = iv;
          bucket.size++;
          outRows[outCount++] = i;
          continue;
        }
      }
      const added =
        iv === v ? this.#insertI32(group, iv) : this.#insertI64(group, safeToLo(v), safeToHi(v));
      if (added) outRows[outCount++] = i;
      groupBits = this.#groupBits;
      groupBitRanges = this.#groupBitRanges;
    }
    return outCount;
  }

  filter(
    vector: Vector,
    gids: Int32Array,
    length: number,
    rows: Selection | null,
    scalar: boolean,
    out: Selection,
  ): Selection {
    if (this.#closed) throw new TypeError("Primitive distinct set is closed");
    const count = rows === null ? length : rows.count;
    out.count = 0;
    if (count === 0) return out;
    const active = rows === null ? IDENTITY : rows.rows;
    const constant = vector.form === "constant";
    const validity = constant ? vector.value.validity : vector.validity;
    if (constant && validity !== null && ((validity[0] ?? 0) & 1) === 0) return out;
    const flat =
      vector.form === "dictionary" ? vector.dictionary : constant ? vector.value : vector;
    const data = flat.data;
    const outRows = out.rows;
    let outCount = 0;
    const dense = rows === null && validity === null && vector.form === "flat";

    // Hot path: flat non-null float64 (MinnowDB column.number() IDs like order_item_id, order_id).
    if (dense && data.layout === "f64") {
      out.count = this.#filterDenseF64(data.values, gids, count, scalar, outRows);
      return out;
    }

    // Hot path: flat nullable float64 (e.g. COUNT(DISTINCT CASE WHEN ... THEN id END)).
    if (rows === null && validity !== null && vector.form === "flat" && data.layout === "f64") {
      out.count = this.#filterValidF64(data.values, validity, gids, count, scalar, outRows);
      return out;
    }

    // Hot path: flat non-null int32/date.
    if (dense && data.layout === "i32") {
      out.count = this.#filterDenseI32(data.values, gids, count, scalar, outRows);
      return out;
    }

    // Hot path: flat nullable int32/date (e.g. COUNT(DISTINCT CASE WHEN ... THEN id END)).
    if (rows === null && validity !== null && vector.form === "flat" && data.layout === "i32") {
      out.count = this.#filterValidI32(data.values, validity, gids, count, scalar, outRows);
      return out;
    }

    // Hot path: flat non-null safe int64/time/timestamp.
    if (dense && data.layout === "int64" && data.values.repr === "safe") {
      out.count = this.#filterDenseSafeI64(data.values.values, gids, count, scalar, outRows);
      return out;
    }

    // Hot path: selected flat non-null f64/i32 when all active per-group buckets are bitsets.
    if (
      vector.form === "flat" &&
      validity === null &&
      !scalar &&
      this.#groupBits !== null &&
      this.#groupBitRanges !== null &&
      this.#bitsetGroups > 0 &&
      this.#bitsetGroups === this.#activePerGroup
    ) {
      const groupBits = this.#groupBits;
      const groupBitRanges = this.#groupBitRanges;
      const buckets = this.#groups;
      if (data.layout === "f64") {
        const values = data.values;
        for (let k = 0; k < count; k++) {
          const row = active[k] as number;
          const group = gids[row] as number;
          const raw = values[row] as number;
          const iv = raw | 0;
          if (iv === raw && group >>> 8 === 0 && iv > 0 && iv < (groupBitRanges[group] as number)) {
            const bits = groupBits[group] as Uint32Array;
            const w = iv >>> 5;
            const m = 1 << (iv & 31);
            const cur = bits[w] as number;
            if ((cur & m) !== 0) continue;
            bits[w] = cur | m;
            (buckets[group] as GroupBucket).size++;
            outRows[outCount++] = row;
            continue;
          }
          if (this.#insertF64(group, raw)) outRows[outCount++] = row;
        }
        out.count = outCount;
        return out;
      }
      if (data.layout === "i32") {
        const values = data.values;
        for (let k = 0; k < count; k++) {
          const row = active[k] as number;
          const group = gids[row] as number;
          const iv = values[row] as number;
          if (group >>> 8 === 0 && iv > 0 && iv < (groupBitRanges[group] as number)) {
            const bits = groupBits[group] as Uint32Array;
            const w = iv >>> 5;
            const m = 1 << (iv & 31);
            const cur = bits[w] as number;
            if ((cur & m) !== 0) continue;
            bits[w] = cur | m;
            (buckets[group] as GroupBucket).size++;
            outRows[outCount++] = row;
            continue;
          }
          if (this.#insertI32(group, iv)) outRows[outCount++] = row;
        }
        out.count = outCount;
        return out;
      }
    }

    const codes = vector.form === "dictionary" ? vector.codes : null;
    if (data.layout === "f64" || data.layout === "f32") {
      const values = data.values;
      for (let k = 0; k < count; k++) {
        const row = active[k] as number;
        if (
          !constant &&
          validity !== null &&
          (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0
        )
          continue;
        const slot = constant ? 0 : codes !== null ? (codes[row] as number) : row;
        const group = scalar ? 0 : (gids[row] as number);
        if (this.#insertF64(group, values[slot] as number)) outRows[outCount++] = row;
      }
    } else if (data.layout === "i32" || data.layout === "bool") {
      const values = data.values;
      for (let k = 0; k < count; k++) {
        const row = active[k] as number;
        if (
          !constant &&
          validity !== null &&
          (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0
        )
          continue;
        const slot = constant ? 0 : codes !== null ? (codes[row] as number) : row;
        const group = scalar ? 0 : (gids[row] as number);
        if (this.#insertI32(group, values[slot] as number)) outRows[outCount++] = row;
      }
    } else if (data.layout === "int64") {
      if (data.values.repr === "safe") {
        const values = data.values.values;
        for (let k = 0; k < count; k++) {
          const row = active[k] as number;
          if (
            !constant &&
            validity !== null &&
            (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0
          )
            continue;
          const slot = constant ? 0 : codes !== null ? (codes[row] as number) : row;
          const group = scalar ? 0 : (gids[row] as number);
          const v = values[slot] as number;
          const iv = v | 0;
          const added =
            iv === v
              ? this.#insertI32(group, iv)
              : this.#insertI64(group, safeToLo(v), safeToHi(v));
          if (added) outRows[outCount++] = row;
        }
      } else {
        const words = int64Words(data.values.values);
        for (let k = 0; k < count; k++) {
          const row = active[k] as number;
          if (
            !constant &&
            validity !== null &&
            (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0
          )
            continue;
          const slot = constant ? 0 : codes !== null ? (codes[row] as number) : row;
          const group = scalar ? 0 : (gids[row] as number);
          const lo = (words[slot * 2] ?? 0) | 0;
          const hi = (words[slot * 2 + 1] ?? 0) | 0;
          if (this.#insertI64(group, lo, hi)) outRows[outCount++] = row;
        }
      }
    } else {
      throw new TypeError(`Unexpected vector layout for primitive distinct: ${data.layout}`);
    }
    out.count = outCount;
    return out;
  }

  *members(): Generator<{ group: number; id: number } | undefined, void, void> {
    let emitted = 0;
    for (let group = 0; group < this.#activePerGroup; group++) {
      const bucket = this.#groups[group];
      if (bucket === null || bucket === undefined) continue;
      if (bucket.hasZero) {
        yield { group, id: group };
        if ((++emitted & 511) === 0) yield;
      }
      if (bucket.hasNaN) {
        yield { group, id: MAX_PER_GROUP + group };
        if ((++emitted & 511) === 0) yield;
      }
      if (!bucket.wide) {
        if (bucket.bits !== null) {
          const bits = bucket.bits;
          const words = bits.length;
          for (let w = 0; w < words; w++) {
            let word = bits[w] as number;
            if (word === 0) {
              if ((w & 511) === 511) yield;
              continue;
            }
            const base = w << 5;
            while (word !== 0) {
              const lsb = word & -word;
              const v = base + (31 - Math.clz32(lsb));
              yield { group, id: PER_GROUP_SLOT_BASE + v * MAX_PER_GROUP + group };
              if ((++emitted & 511) === 0) yield;
              word ^= lsb;
            }
          }
        } else {
          const slots = bucket.i32;
          for (let s = 0; s < bucket.cap; s++) {
            if (slots[s] !== 0) {
              yield { group, id: PER_GROUP_SLOT_BASE + s * MAX_PER_GROUP + group };
              if ((++emitted & 511) === 0) yield;
            } else if ((s & 511) === 511) {
              yield;
            }
          }
        }
      } else if (this.#family === "f64") {
        const slots = bucket.f64;
        for (let s = 0; s < bucket.cap; s++) {
          if (slots[s] !== 0) {
            yield { group, id: PER_GROUP_SLOT_BASE + s * MAX_PER_GROUP + group };
            if ((++emitted & 511) === 0) yield;
          } else if ((s & 511) === 511) {
            yield;
          }
        }
      } else {
        const slots = bucket.i64;
        for (let s = 0; s < bucket.cap; s++) {
          if ((slots[s * 2] as number) !== 0 || (slots[s * 2 + 1] as number) !== 0) {
            yield { group, id: PER_GROUP_SLOT_BASE + s * MAX_PER_GROUP + group };
            if ((++emitted & 511) === 0) yield;
          } else if ((s & 511) === 511) {
            yield;
          }
        }
      }
    }
    if (this.#ovCap > 0) {
      const groups = this.#ovGroups;
      for (let s = 0; s < this.#ovCap; s++) {
        const gp = groups[s] as number;
        if (gp !== 0) {
          yield { group: gp - 1, id: -1 - s };
          if ((++emitted & 511) === 0) yield;
        } else if ((s & 511) === 511) {
          yield;
        }
      }
    }
  }

  memberBytes(): number {
    return 16;
  }

  memberValue(id: number, type: PhysicalType): FlatVector {
    if (id < 0) {
      const s = -1 - id;
      if (!this.#ovWide) return this.#emitI32(this.#ovI32[s] ?? 0, type);
      if (this.#family === "f64") return this.#emitF64(this.#ovF64[s] ?? 0, type);
      return this.#emitI64(this.#ovI64[s * 2] ?? 0, this.#ovI64[s * 2 + 1] ?? 0, type);
    }
    if (id < MAX_PER_GROUP) return this.#emitI32(0, type);
    if (id < PER_GROUP_SLOT_BASE) return this.#emitF64(NaN, type);
    const offset = id - PER_GROUP_SLOT_BASE;
    const group = offset % MAX_PER_GROUP;
    const s = (offset - group) / MAX_PER_GROUP;
    const bucket = this.#groups[group];
    if (bucket === null || bucket === undefined)
      throw new Error("Missing primitive distinct group");
    if (!bucket.wide) {
      if (bucket.bits !== null) return this.#emitI32(s, type);
      return this.#emitI32(bucket.i32[s] ?? 0, type);
    }
    if (this.#family === "f64") return this.#emitF64(bucket.f64[s] ?? 0, type);
    return this.#emitI64(bucket.i64[s * 2] ?? 0, bucket.i64[s * 2 + 1] ?? 0, type);
  }

  #emitI32(v: number, type: PhysicalType): FlatVector {
    switch (type.kind) {
      case "bool":
        return {
          form: "flat",
          type,
          length: 1,
          validity: null,
          data: { layout: "bool", values: Uint8Array.of(v ? 1 : 0) },
        };
      case "int32":
      case "date":
        return {
          form: "flat",
          type,
          length: 1,
          validity: null,
          data: { layout: "i32", values: Int32Array.of(v) },
        };
      case "float32":
        return {
          form: "flat",
          type,
          length: 1,
          validity: null,
          data: { layout: "f32", values: Float32Array.of(v) },
        };
      case "float64":
        return {
          form: "flat",
          type,
          length: 1,
          validity: null,
          data: { layout: "f64", values: Float64Array.of(v) },
        };
      case "int64":
      case "time":
      case "timestamp":
        return {
          form: "flat",
          type,
          length: 1,
          validity: null,
          data: { layout: "int64", values: { repr: "safe", values: Float64Array.of(v) } },
        };
      default:
        throw new TypeError(`Unsupported primitive distinct emit type: ${type.kind}`);
    }
  }

  #emitF64(v: number, type: PhysicalType): FlatVector {
    if (type.kind === "float32") {
      return {
        form: "flat",
        type,
        length: 1,
        validity: null,
        data: { layout: "f32", values: Float32Array.of(v) },
      };
    }
    return {
      form: "flat",
      type,
      length: 1,
      validity: null,
      data: { layout: "f64", values: Float64Array.of(v) },
    };
  }

  #emitI64(lo: number, hi: number, type: PhysicalType): FlatVector {
    const num = hi * TWO32 + (lo >>> 0);
    if (num >= -MAX_SAFE && num <= MAX_SAFE) {
      return {
        form: "flat",
        type,
        length: 1,
        validity: null,
        data: { layout: "int64", values: { repr: "safe", values: Float64Array.of(num) } },
      };
    }
    const big = (BigInt(hi) << 32n) | BigInt(lo >>> 0);
    return {
      form: "flat",
      type,
      length: 1,
      validity: null,
      data: { layout: "int64", values: { repr: "int64", values: BigInt64Array.of(big) } },
    };
  }

  close(): void {
    this.#closed = true;
    this.#groups.fill(null);
    this.#groupBits = null;
    this.#groupBitRanges = null;
    this.#activePerGroup = 0;
    this.#createdPerGroup = 0;
    this.#bitsetGroups = 0;
    this.#minBitRange = 0;
    this.#ovCap = 0;
    this.#ovMask = 0;
    this.#ovLimit = 0;
    this.#ovSize = 0;
    this.#ovGroups = EMPTY_I32;
    this.#ovI32 = EMPTY_I32;
    this.#ovF64 = EMPTY_F64;
    this.#ovI64 = EMPTY_I32;
    this.#memory.close();
  }
}
