/**
 * Group ids for GROUP BY: maps each active row's key to a dense group id (0, 1, 2… in first-seen
 * order), creating groups as new keys arrive, and emits the groups' key values.
 *
 * ## Equality (SQL GROUP BY)
 * NULLs group together; floats group −0 with 0 and every NaN together; NUMERIC groups by value
 * (1.5 and 1.50); text by bytes. A group's key value is the first one seen.
 *
 * ## Structure
 * One key column maps to dense value ids through a `KeyColumn` chosen by its type:
 * - `Int32Keys` (int2, int4, date): one interleaved (key, id) table, so a probe reads one cache
 *   line.
 * - `Int64Keys` (int8, time, timestamp): an interleaved (low word, high word, id) table over the
 *   exact 64-bit value, whatever its representation (safe f64 or BigInt64Array words): no BigInt
 *   and no Map, so wide keys are charged like any other.
 * - `NumberKeys` (bool, float4, float8): open addressing over the value as f64, the key stored
 *   beside its slot.
 * - `ByteKeys` (text, bytes, enum labels, uuid): open addressing over xxHash32, the hash stored in
 *   the slot array, the bytes in one arena. A dictionary column is translated once per entry and
 *   dictionary; rows then map code → id with one array read.
 * - `EncodedKeys` (decimal, interval, json, array): each row's equality-key bytes
 *   (keys/key-encoding.ts, batched) in the byte table, the first value kept for output.
 * A single key's value ids are the group ids. Several keys map each column to its value ids, then
 * the id tuple to a group id (`TupleKeys`): composite keys over dictionaries cost a few array
 * reads per row, never a byte encoding.
 *
 * A new id is inserted at the empty slot its probe stopped at; tables double at load ½ by
 * re-placing ids from their stored hashes or keys (plain loops, no callback per id).
 *
 * ## Memory
 * Every typed array is charged to the grant before it is constructed (`Charged.make`; the charge
 * is returned if construction throws). The executor funds a complete certified workspace or
 * the next hybrid batch before entering this synchronous table.
 * This low-level ByteCharge seam cannot wait or recover from a partially applied assignment;
 * The hybrid owner retires a denied tentative key admission before applying transitions;
 * isolated callers must supply a complete workspace certificate.
 * `keyBytes` bounds what `emitKey` will allocate, so the
 * operator charges an output batch before building it.
 */
import { xxHash32, xxHash32View } from "../../hash/xxhash32.js";
import { KeyBatch, encodeKeyBatch } from "../../keys/key-encoding.js";
import type { PhysicalType } from "../../types.js";
import { layoutOf } from "../../types.js";
import { MAX_SAFE as IMPORTED_MAX_SAFE } from "../../vector/int64.js";
import { SHORT_COPY_BYTES, compareBytes, type ByteCharge } from "../../vector/varlen.js";
import type { RankColumn } from "./group-top-n.js";
import {
  BATCH_ROWS as IMPORTED_BATCH_ROWS,
  newDictionaryId,
  type FlatVector,
  type Selection,
  type Validity,
  type Vector,
  type VectorData,
} from "../../vector/vector.js";
import { int64Words } from "../kernels/limbs.js";
import { IDENTITY as IMPORTED_IDENTITY, flatOf, isValidSlot, slotOf } from "../kernels/vectors.js";

const MAX_SAFE = IMPORTED_MAX_SAFE;
const BATCH_ROWS = IMPORTED_BATCH_ROWS;
const IDENTITY = IMPORTED_IDENTITY;
import { GroupValues } from "./values.js";
import { arrayGrowth, payloadBytes } from "./growth.js";
import { noRoom } from "../errors.js";

type Typed = Uint8Array | Uint16Array | Uint32Array | Int32Array | Float64Array;
interface TypedConstructor<T extends Typed> {
  new (length: number): T;
  readonly BYTES_PER_ELEMENT: number;
}

/** Per-group arrays grow 4× at once from this many elements (2× below it). */
const LARGE_ARRAY = 1 << 16;

/**
 * The capacity an array of `length` elements grows to for `needed`: 2× while small, 4× from
 * `LARGE_ARRAY` on. Growing in fewer, larger steps touches less fresh memory on the way to many
 * groups (allocating and copying, not the per-row work, dominated 632k groups at 2×).
 */
export function grownCapacity(length: number, needed: number): number {
  return Math.max(needed, (length >= LARGE_ARRAY ? 4 : 2) * length);
}

/** Charged growable typed arrays (shared by the group tables and the accumulators). */
export class Charged {
  #bytes = 0;
  constructor(readonly charge: ByteCharge) {}
  take(bytes: number): void {
    if (!this.charge.allocate(bytes)) throw noRoom("aggregate", bytes, "more groups");
    this.#bytes += bytes;
  }
  give(bytes: number): void {
    this.charge.free(bytes);
    this.#bytes -= bytes;
  }
  /** A new typed array, charged before it is constructed (the charge returns if that throws). */
  make<T extends Typed>(Type: TypedConstructor<T>, length: number): T {
    const bytes = length * Type.BYTES_PER_ELEMENT;
    this.take(bytes);
    try {
      return new Type(length);
    } catch (error) {
      this.give(bytes);
      throw error;
    }
  }
  #grow<T extends Typed>(old: T, Type: TypedConstructor<T>, length: number): T {
    const next = this.make(Type, length);
    next.set(old.subarray(0, Math.min(old.length, length)) as never); // eslint-disable-line @typescript-eslint/no-unnecessary-type-assertion -- the union of typed arrays needs it
    this.give(old.byteLength);
    return next;
  }
  uint8(old: Uint8Array, length: number): Uint8Array {
    return this.#grow(old, Uint8Array, length);
  }
  uint16(old: Uint16Array, length: number): Uint16Array {
    return this.#grow(old, Uint16Array, length);
  }
  uint32(old: Uint32Array, length: number): Uint32Array {
    return this.#grow(old, Uint32Array, length);
  }
  int32(old: Int32Array, length: number): Int32Array {
    return this.#grow(old, Int32Array, length);
  }
  float64(old: Float64Array, length: number): Float64Array {
    return this.#grow(old, Float64Array, length);
  }
  /** Bytes currently held. */
  get bytes(): number {
    return this.#bytes;
  }
  close(): void {
    if (this.#bytes > 0) this.charge.free(this.#bytes);
    this.#bytes = 0;
  }
}

/** `hashNumber`'s scratch (one synchronous call). */
const F64 = new Float64Array(1);
const WORDS = new Int32Array(F64.buffer);
const TWO32 = 4294967296;

function finalize(h: number): number {
  h ^= h >>> 16;
  h = Math.imul(h, 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  return h ^ (h >>> 16);
}

/** A 32-bit hash of a number (−0 and NaN normalized by the caller); integers hash fast. */
function hashNumber(value: number): number {
  if ((value | 0) === value) return finalize(Math.imul(value, 0x9e3779b1));
  F64[0] = value;
  return finalize((WORDS[0] ?? 0) ^ Math.imul(WORDS[1] ?? 0, 0x9e3779b1));
}

/**
 * Int32Keys' table: grows past this load (0.5 keeps linear probing short on high-cardinality keys;
 * `#grow` jumps 4× from 2K..32K to cut intermediate rehashes in half while keeping the same peak).
 */
const MAX_LOAD = 0.5;

const XXH_P1 = 0x9e3779b1;
const XXH_P2 = 0x85ebca77;
const XXH_P3 = 0xc2b2ae3d;
const XXH_P4 = 0x27d4eb2f;
const XXH_P5 = 0x165667b1;

/** Inlined exact XXH32 (seed 0) over caller's DataView + Uint8Array, identical to xxHash32/xxHash32View. */
function hashByteSlice(bytes: Uint8Array, view: DataView, start: number, end: number): number {
  const length = end - start;
  let index = start;
  let hash: number;
  if (length >= 16) {
    let v1 = (XXH_P1 + XXH_P2) | 0;
    let v2 = XXH_P2 | 0;
    let v3 = 0;
    let v4 = -XXH_P1 | 0;
    const limit = end - 16;
    while (index <= limit) {
      v1 = (v1 + Math.imul(view.getInt32(index, true), XXH_P2)) | 0;
      v1 = Math.imul((v1 << 13) | (v1 >>> 19), XXH_P1);
      v2 = (v2 + Math.imul(view.getInt32(index + 4, true), XXH_P2)) | 0;
      v2 = Math.imul((v2 << 13) | (v2 >>> 19), XXH_P1);
      v3 = (v3 + Math.imul(view.getInt32(index + 8, true), XXH_P2)) | 0;
      v3 = Math.imul((v3 << 13) | (v3 >>> 19), XXH_P1);
      v4 = (v4 + Math.imul(view.getInt32(index + 12, true), XXH_P2)) | 0;
      v4 = Math.imul((v4 << 13) | (v4 >>> 19), XXH_P1);
      index += 16;
    }
    hash =
      (((v1 << 1) | (v1 >>> 31)) +
        ((v2 << 7) | (v2 >>> 25)) +
        ((v3 << 12) | (v3 >>> 20)) +
        ((v4 << 18) | (v4 >>> 14))) |
      0;
  } else hash = XXH_P5 | 0;
  hash = (hash + length) | 0;
  while (index + 4 <= end) {
    hash = (hash + Math.imul(view.getInt32(index, true), XXH_P3)) | 0;
    hash = Math.imul((hash << 17) | (hash >>> 15), XXH_P4);
    index += 4;
  }
  while (index < end) {
    hash = (hash + Math.imul(bytes[index] ?? 0, XXH_P5)) | 0;
    hash = Math.imul((hash << 11) | (hash >>> 21), XXH_P1);
    index++;
  }
  hash ^= hash >>> 15;
  hash = Math.imul(hash, XXH_P2);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, XXH_P3);
  return (hash ^ (hash >>> 16)) | 0;
}

/** A 32-bit integer's hash (Int32Keys). */
function hashInt32(value: number): number {
  let h = Math.imul(value, 0x9e3779b1);
  h ^= h >>> 15;
  h = Math.imul(h, 0x85ebca6b);
  return h ^ (h >>> 13);
}

/** A 64-bit value's hash from its two words (Int64Keys). */
function hashWords(low: number, high: number): number {
  return finalize(Math.imul(low ^ Math.imul(high, 0x85ebca6b), 0x9e3779b1) ^ high);
}

/** The NULL id's validity over the emitted ids (null when none is the NULL id). */
function validityFromNull(
  nullId: number,
  ids: Int32Array | null,
  from: number,
  count: number,
): Validity | null {
  if (nullId < 0) return null;
  let any = false;
  const validity = new Uint32Array((count + 31) >>> 5);
  for (let k = 0; k < count; k++) {
    const id = ids === null ? from + k : (ids[k] ?? 0);
    if (id === nullId) any = true;
    else validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
  }
  return any ? validity : null;
}

/** Bytes of a validity bitmap for `count` slots. */
const validityBytes = (count: number): number => 4 * ((count + 31) >>> 5);

/** One key column → dense value ids. */
interface KeyColumn {
  readonly count: number;
  growthBytes(key: Vector, rows: number, selection?: Selection | null, tight?: boolean): number;
  lookup(key: Vector, row: number, encode: (key: Vector, row: number) => Uint8Array): number;
  /** What an int32 key column did (diagnostics, tests): its modes and moves between them. */
  readonly history?: ReadonlySet<Int32KeyEvent>;
  /** ids[row] for every active row; `length` is the batch's. */
  assign(key: Vector, length: number, rows: Selection | null, ids: Int32Array): void;
  /** The key values of ids from … from + count − 1, or of `ids[0 … count)` when given. */
  emit(type: PhysicalType, from: number, count: number, ids: Int32Array | null): FlatVector;
  /** Optional dictionary-preserving output for borrowed pipeline batches (falls back to `emit`). */
  outputVectorBytes?(
    type: PhysicalType,
    from: number,
    count: number,
    ids: Int32Array | null,
  ): number;
  emitVector?(type: PhysicalType, from: number, count: number, ids: Int32Array | null): Vector;
  /** An upper bound of the bytes `emit` allocates for the same ids. */
  outputBytes(type: PhysicalType, from: number, count: number, ids: Int32Array | null): number;
  /** Optional direct read-only ranking view for GroupTopN (immutable during finish). */
  rankColumn?(): RankColumn | null;
  close(): void;
}

/** Initial capacity for per-group hash tables and id columns (small queries stay L1-light). */
const INIT_SLOTS = 64;

/** Open-addressing slots: id + 1 (0 empty) and the stored hash, side by side. */
class Slots {
  growthBytes(groups: number): number {
    return arrayGrowth(this.ids.length, 2 * groups, 8, true);
  }

  ids: Int32Array;
  hashes: Int32Array;
  mask: number;
  constructor(
    readonly memory: Charged,
    initial = INIT_SLOTS,
  ) {
    this.ids = memory.make(Int32Array, initial);
    this.hashes = memory.make(Int32Array, initial);
    this.mask = initial - 1;
  }
  /** Whether `used` ids need a larger table (load factor ½). */
  full(used: number): boolean {
    return 2 * used > this.ids.length;
  }
  /**
   * Doubles the table and re-places ids 0 … ids − 1 from their stored hashes; ids with
   * `outside[id] === 1` (NULL) stay out of it.
   */
  grow(idHashes: Int32Array, ids: number, outside: Uint8Array | null): void {
    const size = 2 * this.ids.length;
    const slotIds = this.memory.make(Int32Array, size);
    const slotHashes = this.memory.make(Int32Array, size);
    this.memory.give(this.ids.byteLength + this.hashes.byteLength);
    const mask = size - 1;
    for (let id = 0; id < ids; id++) {
      if (outside !== null && outside[id] === 1) continue;
      const h = idHashes[id] ?? 0;
      let s = h & mask;
      while (slotIds[s] !== 0) s = (s + 1) & mask;
      slotIds[s] = id + 1;
      slotHashes[s] = h;
    }
    this.ids = slotIds;
    this.hashes = slotHashes;
    this.mask = mask;
  }
}

/** Per-id hashes and the "outside the slot table" marks, grown together. */
class IdColumns {
  growthBytes(groups: number): number {
    return arrayGrowth(this.hashes.length, groups, 5, true);
  }

  hashes: Int32Array;
  outside: Uint8Array;
  constructor(
    readonly memory: Charged,
    initial = INIT_SLOTS,
  ) {
    this.hashes = memory.make(Int32Array, initial);
    this.outside = memory.make(Uint8Array, initial);
  }
  ensure(id: number): void {
    if (id < this.hashes.length) return;
    let next = this.hashes.length;
    while (next <= id) next *= 2;
    this.hashes = this.memory.int32(this.hashes, next);
    this.outside = this.memory.uint8(this.outside, next);
  }
}

const EMPTY_F64 = new Float64Array(0);
const EMPTY_I32 = new Int32Array(0);

/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
/**
 * Standalone tight direct-mode f64 key assignment loops so V8 compiles each loop on its own
 * without slow-path register pressure. Returns `countNow` when all `count` rows completed,
 * or `~stopIdx` (with `DIRECT_OUT_COUNT[0] = countNow`) on the first row requiring key-array
 * growth, direct-table widening, or hash fallback.
 */
const DIRECT_OUT_COUNT = new Int32Array(1);

function assignDirectF64Dense(
  values: Float64Array,
  count: number,
  direct: Int32Array,
  base: number,
  span: number,
  keys: Float64Array,
  keyCap: number,
  countNow: number,
  ids: Int32Array,
): number {
  if (
    count >= 4 &&
    (values[0] === values[1] || values[1] === values[2] || values[2] === values[3])
  ) {
    let lastV = NaN;
    let lastId = -1;
    for (let i = 0; i < count; i++) {
      const v = values[i] as number;
      if (v === lastV) {
        ids[i] = lastId;
        continue;
      }
      const iv = v | 0;
      const slot = iv - base;
      if (iv !== v || slot >>> 0 >= span) {
        DIRECT_OUT_COUNT[0] = countNow;
        return ~i;
      }
      let id = (direct[slot] as number) - 1;
      if (id < 0) {
        if (countNow >= keyCap) {
          DIRECT_OUT_COUNT[0] = countNow;
          return ~i;
        }
        id = countNow++;
        keys[id] = iv;
        direct[slot] = id + 1;
      }
      lastV = iv;
      lastId = id;
      ids[i] = id;
    }
    return countNow;
  }
  for (let i = 0; i < count; i++) {
    const v = values[i] as number;
    const iv = v | 0;
    const slot = iv - base;
    if (iv !== v || slot >>> 0 >= span) {
      DIRECT_OUT_COUNT[0] = countNow;
      return ~i;
    }
    let id = (direct[slot] as number) - 1;
    if (id < 0) {
      if (countNow >= keyCap) {
        DIRECT_OUT_COUNT[0] = countNow;
        return ~i;
      }
      id = countNow++;
      keys[id] = iv;
      direct[slot] = id + 1;
    }
    ids[i] = id;
  }
  return countNow;
}

function assignDirectF64Selected(
  values: Float64Array,
  rows: Uint16Array,
  count: number,
  direct: Int32Array,
  base: number,
  span: number,
  keys: Float64Array,
  keyCap: number,
  countNow: number,
  ids: Int32Array,
): number {
  for (let k = 0; k < count; k++) {
    const i = rows[k] as number;
    const v = values[i] as number;
    const iv = v | 0;
    const slot = iv - base;
    if (iv !== v || slot >>> 0 >= span) {
      DIRECT_OUT_COUNT[0] = countNow;
      return ~k;
    }
    let id = (direct[slot] as number) - 1;
    if (id < 0) {
      if (countNow >= keyCap) {
        DIRECT_OUT_COUNT[0] = countNow;
        return ~k;
      }
      id = countNow++;
      keys[id] = iv;
      direct[slot] = id + 1;
    }
    ids[i] = id;
  }
  return countNow;
}
/* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */

/**
 * bool, float4, float8 keys: direct-mapped int32 array while flat f64 keys are exact int32s in
 * a compact range (one array load and zero hashing for integer-valued DOUBLE PRECISION IDs),
 * falling back cleanly to f64 open addressing for fractional, NaN, ±Infinity, or wide keys.
 */
class NumberKeys implements KeyColumn {
  lookup(key: Vector, row: number): number {
    if (!isValidSlot(key, row)) return this.#nullId;
    const [flat, index] = slotOf(key, row),
      data = flat.data;
    if (data.layout !== "f64" && data.layout !== "f32" && data.layout !== "bool")
      throw new TypeError("Numeric lookup");
    const value = (data.values[index] ?? 0) + 0;
    const direct = this.#direct;
    if (direct !== null) {
      if ((value | 0) !== value) return -1;
      const at = value - this.#base;
      return at >>> 0 >= direct.length ? -1 : (direct[at] ?? 0) - 1;
    }
    const slotIds = this.#slotIds;
    if (slotIds === null) return -1;
    const slotKeys = this.#slotKeys;
    const mask = this.#slotMask;
    const nan = value !== value,
      h = hashNumber(nan ? NaN : value);
    let slot = h & mask;
    for (;;) {
      const id = (slotIds[slot] ?? 0) - 1;
      if (id < 0) return -1;
      const old = slotKeys[slot] ?? 0;
      if (old === value || (nan && old !== old)) return id;
      slot = (slot + 1) & mask;
    }
  }

  growthBytes(key: Vector, rows: number): number {
    const groups = this.count + rows;
    const slotLen = this.#slotIds === null ? 0 : this.#slotIds.length;
    const hashTableGrowth =
      arrayGrowth(slotLen, Math.max(INIT_SLOTS, 2 * groups), 12, true) +
      arrayGrowth(
        this.#hashes === null ? 0 : this.#hashes.length,
        Math.max(INIT_SLOTS, groups),
        4,
        true,
      );
    const keyGrowth = arrayGrowth(this.#keys.length, groups, 8);
    if (
      key.form === "flat" &&
      key.validity === null &&
      key.data.layout === "f64" &&
      !this.#hashOnly
    ) {
      let slots = this.#slotIds === null ? INIT_SLOTS : this.#slotIds.length;
      while (slots < 2 * (this.count + Math.max(BATCH_ROWS, rows))) slots *= 2;
      const directBudget = Math.min(4 * DIRECT_MAX_SPAN, 12 * Math.max(DIRECT_MIN_SPAN, slots));
      return keyGrowth + Math.max(hashTableGrowth, directBudget);
    }
    return keyGrowth + hashTableGrowth;
  }

  readonly #memory: Charged;
  #slotIds: Int32Array | null = null;
  #slotMask = 0;
  #hashes: Int32Array | null = null;
  /** The key of each id (output). */
  #keys: Float64Array;
  /** The key beside each slot (empty while direct or before first hash insert). */
  #slotKeys: Float64Array = EMPTY_F64;
  /** Direct mode for exact int32 values in float64 columns; null when hashing. */
  #direct: Int32Array | null = null;
  #base = 0;
  get directTable(): Int32Array | null {
    return this.#direct;
  }
  get directBase(): number {
    return this.#base;
  }
  #min = Infinity;
  #max = -Infinity;
  #hashOnly = false;
  count = 0;
  #nullId = -1;
  constructor(memory: Charged) {
    this.#memory = memory;
    this.#keys = memory.make(Float64Array, INIT_SLOTS);
  }
  #ensureHash(): void {
    if (this.#slotIds !== null) return;
    let size = INIT_SLOTS;
    while (size < 2 * Math.max(1, this.count)) size *= 2;
    this.#slotIds = this.#memory.make(Int32Array, size);
    this.#slotKeys = this.#memory.make(Float64Array, size);
    this.#slotMask = size - 1;
    this.#hashes = this.#memory.make(Int32Array, Math.max(INIT_SLOTS, this.#keys.length));
  }
  #toDirect(low: number, span: number): void {
    const direct = this.#memory.make(Int32Array, span);
    const old = this.#direct;
    if (old !== null && low === this.#base && old.length <= span) {
      direct.set(old);
      this.#memory.give(old.byteLength);
    } else {
      const keys = this.#keys;
      for (let id = 0; id < this.count; id++) {
        if (id === this.#nullId) continue;
        direct[(keys[id] ?? 0) - low] = id + 1;
      }
      if (old !== null) this.#memory.give(old.byteLength);
    }
    this.#direct = direct;
    this.#base = low;
  }
  #tryDirect(min: number, max: number): boolean {
    const span = max - min + 1;
    let slots = INIT_SLOTS;
    while (slots < 2 * (this.count + BATCH_ROWS)) slots *= 2;
    const cap = Math.min(DIRECT_MAX_SPAN, Math.max(DIRECT_MIN_SPAN, 2 * slots));
    if (span <= 0 || span > cap) return false;
    const old = this.#direct;
    this.#min = min;
    this.#max = max;
    if (old !== null && min >= this.#base && max - this.#base + 1 <= cap) {
      const target = Math.min(cap, Math.max(max - this.#base + 1, old.length * 4));
      this.#toDirect(this.#base, target);
      return true;
    }
    if (old === null && min >= 0 && max < Math.min(cap, DIRECT_MIN_SPAN)) {
      this.#toDirect(0, Math.min(cap, DIRECT_MIN_SPAN));
      return true;
    }
    const slack = Math.min(span >>> 2, (cap - span) >>> 1);
    const low = Math.max(-0x8000_0000, min - slack);
    const target = Math.min(
      cap,
      Math.max(DIRECT_MIN_SPAN, span + 2 * slack, old !== null ? old.length * 2 : 0),
    );
    this.#toDirect(low, target);
    return true;
  }
  #toHash(): void {
    if (this.#direct !== null) {
      this.#memory.give(this.#direct.byteLength);
      this.#direct = null;
    }
    this.#hashOnly = true;
    this.#ensureHash();
    const slotIds = this.#slotIds;
    const hashes = this.#hashes;
    if (slotIds === null || hashes === null) return;
    const keys = this.#keys;
    const slotKeys = this.#slotKeys;
    const mask = this.#slotMask;
    const nullId = this.#nullId;
    for (let id = 0; id < this.count; id++) {
      if (id === nullId) continue;
      const value = keys[id] ?? 0;
      const h = hashNumber(value);
      hashes[id] = h;
      let s = h & mask;
      while (slotIds[s] !== 0) s = (s + 1) & mask;
      slotIds[s] = id + 1;
      slotKeys[s] = value;
    }
  }
  #newId(): number {
    const id = this.count++;
    if (this.#hashes !== null && id >= this.#hashes.length) {
      let next = this.#hashes.length;
      while (next <= id) next *= 2;
      this.#hashes = this.#memory.int32(this.#hashes, next);
    }
    if (id >= this.#keys.length)
      this.#keys = this.#memory.float64(
        this.#keys,
        grownCapacity(this.#keys.length, this.#keys.length + 1),
      );
    return id;
  }
  /** Grows the slot table (and the key column beside it) in a single sequential pass when load > ½. */
  #maybeGrow(): void {
    const oldIds = this.#slotIds;
    const hashes = this.#hashes;
    if (oldIds === null || hashes === null || 2 * this.count <= oldIds.length) return;
    const size = 2 * oldIds.length;
    const slotIds = this.#memory.make(Int32Array, size);
    let slotKeys: Float64Array;
    try {
      slotKeys = this.#memory.make(Float64Array, size);
    } catch (error) {
      this.#memory.give(slotIds.byteLength);
      throw error;
    }
    this.#memory.give(oldIds.byteLength + this.#slotKeys.byteLength);
    const mask = size - 1;
    const keys = this.#keys;
    const count = this.count;
    const nullId = this.#nullId;
    if (nullId < 0) {
      for (let id = 0; id < count; id++) {
        let s = (hashes[id] ?? 0) & mask;
        while (slotIds[s] !== 0) s = (s + 1) & mask;
        slotIds[s] = id + 1;
        slotKeys[s] = keys[id] ?? 0;
      }
    } else {
      for (let id = 0; id < count; id++) {
        if (id === nullId) continue;
        let s = (hashes[id] ?? 0) & mask;
        while (slotIds[s] !== 0) s = (s + 1) & mask;
        slotIds[s] = id + 1;
        slotKeys[s] = keys[id] ?? 0;
      }
    }
    this.#slotIds = slotIds;
    this.#slotKeys = slotKeys;
    this.#slotMask = mask;
  }
  #assignDirectFast(values: Float64Array, rows: Uint16Array, count: number, ids: Int32Array): void {
    const direct = this.#direct;
    if (direct === null) return;
    const base = this.#base;
    const span = direct.length;
    let keys = this.#keys;
    let keyCap = keys.length;
    let countNow = this.count;
    const res =
      rows === IDENTITY
        ? assignDirectF64Dense(values, count, direct, base, span, keys, keyCap, countNow, ids)
        : assignDirectF64Selected(
            values,
            rows,
            count,
            direct,
            base,
            span,
            keys,
            keyCap,
            countNow,
            ids,
          );
    if (res >= 0) {
      this.count = res;
      return;
    }
    const pos = ~res;
    countNow = DIRECT_OUT_COUNT[0] ?? countNow;
    let split = -1;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (rows === IDENTITY) {
      for (let i = pos; i < count; i++) {
        const v = values[i] as number;
        const iv = v | 0;
        const slot = iv - base;
        if (iv !== v || slot >>> 0 >= span) {
          split = i;
          break;
        }
        let id = (direct[slot] as number) - 1;
        if (id < 0) {
          id = countNow++;
          if (id >= keyCap) {
            this.count = countNow;
            let nextCap = grownCapacity(keyCap, keyCap + 1);
            const target = Math.min(span, countNow + (count - i - 1));
            while (nextCap < target) nextCap = grownCapacity(nextCap, nextCap + 1);
            keys = this.#keys = this.#memory.float64(keys, nextCap);
            keyCap = keys.length;
          }
          keys[id] = iv;
          direct[slot] = id + 1;
        }
        ids[i] = id;
      }
    } else {
      for (let k = pos; k < count; k++) {
        const i = rows[k] as number;
        const v = values[i] as number;
        const iv = v | 0;
        const slot = iv - base;
        if (iv !== v || slot >>> 0 >= span) {
          split = k;
          break;
        }
        let id = (direct[slot] as number) - 1;
        if (id < 0) {
          id = countNow++;
          if (id >= keyCap) {
            this.count = countNow;
            let nextCap = grownCapacity(keyCap, keyCap + 1);
            const target = Math.min(span, countNow + (count - k - 1));
            while (nextCap < target) nextCap = grownCapacity(nextCap, nextCap + 1);
            keys = this.#keys = this.#memory.float64(keys, nextCap);
            keyCap = keys.length;
          }
          keys[id] = iv;
          direct[slot] = id + 1;
        }
        ids[i] = id;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    this.count = countNow;
    if (split < 0) return;
    let batchLow = Infinity;
    let batchHigh = -Infinity;
    let allInt32 = true;
    if (rows === IDENTITY) {
      for (let i = split; i < count; i++) {
        const v = values[i] ?? 0;
        const iv = v | 0;
        if (iv !== v) {
          allInt32 = false;
          break;
        }
        if (iv < batchLow) batchLow = iv;
        if (iv > batchHigh) batchHigh = iv;
      }
    } else {
      for (let k = split; k < count; k++) {
        const v = values[rows[k] ?? 0] ?? 0;
        const iv = v | 0;
        if (iv !== v) {
          allInt32 = false;
          break;
        }
        if (iv < batchLow) batchLow = iv;
        if (iv > batchHigh) batchHigh = iv;
      }
    }
    // Fast-path O(1) bounds when existing keys all reside inside `[base, base + span - 1]` and
    // expanding upward from `base` stays within direct-table capacity (avoids scanning `0..countNow`).
    let directExpanded = false;
    if (allInt32 && batchLow >= base) {
      const boundHigh = Math.max(base + span - 1, batchHigh);
      directExpanded = this.#tryDirect(base, boundHigh);
    }
    if (allInt32 && !directExpanded) {
      let low = Math.min(this.#min, batchLow);
      let high = Math.max(this.#max, batchHigh);
      const nullId = this.#nullId;
      for (let id = 0; id < countNow; id++) {
        if (id === nullId) continue;
        const kv = keys[id] ?? 0;
        if (kv < low) low = kv;
        if (kv > high) high = kv;
      }
      this.#min = low;
      this.#max = high;
      directExpanded = this.#tryDirect(low, high);
    }
    if (directExpanded) {
      const nextDirect = this.#direct;
      if (nextDirect !== null) {
        const nextBase = this.#base;
        const nextSpan = nextDirect.length;
        let kArr = this.#keys;
        let kCap = kArr.length;
        let cNow = this.count;
        /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
        if (rows === IDENTITY) {
          for (let i = split; i < count; i++) {
            const iv = (values[i] as number) | 0;
            const slot = iv - nextBase;
            let id = (nextDirect[slot] as number) - 1;
            if (id < 0) {
              id = cNow++;
              if (id >= kCap) {
                this.count = cNow;
                let nextCap = grownCapacity(kCap, kCap + 1);
                const target = Math.min(nextSpan, cNow + (count - i - 1));
                while (nextCap < target) nextCap = grownCapacity(nextCap, nextCap + 1);
                kArr = this.#keys = this.#memory.float64(kArr, nextCap);
                kCap = kArr.length;
              }
              kArr[id] = iv;
              nextDirect[slot] = id + 1;
            }
            ids[i] = id;
          }
        } else {
          for (let k = split; k < count; k++) {
            const i = rows[k] as number;
            const iv = (values[i] as number) | 0;
            const slot = iv - nextBase;
            let id = (nextDirect[slot] as number) - 1;
            if (id < 0) {
              id = cNow++;
              if (id >= kCap) {
                this.count = cNow;
                let nextCap = grownCapacity(kCap, kCap + 1);
                const target = Math.min(nextSpan, cNow + (count - k - 1));
                while (nextCap < target) nextCap = grownCapacity(nextCap, nextCap + 1);
                kArr = this.#keys = this.#memory.float64(kArr, nextCap);
                kCap = kArr.length;
              }
              kArr[id] = iv;
              nextDirect[slot] = id + 1;
            }
            ids[i] = id;
          }
        }
        /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
        this.count = cNow;
        return;
      }
    }
    this.#toHash();
    this.#assignHashedF64(values, rows, split, count, ids);
  }
  #assignHashedF64(
    values: Float64Array,
    rows: Uint16Array,
    from: number,
    count: number,
    ids: Int32Array,
  ): void {
    this.#ensureHash();
    let slotIds = this.#slotIds;
    let hashes = this.#hashes;
    if (slotIds === null || hashes === null) return;
    let slotKeys = this.#slotKeys;
    let mask = this.#slotMask;
    let limit = (mask + 1) >>> 1;
    let keys = this.#keys;
    let keyCap = keys.length;
    let hashCap = hashes.length;
    let countNow = this.count;
    if (rows === IDENTITY) {
      for (let i = from; i < count; i++) {
        const value = (values[i] ?? 0) + 0;
        const iv = value | 0;
        let h: number;
        if (iv === value) {
          h = Math.imul(iv, 0x9e3779b1);
          h ^= h >>> 16;
          h = Math.imul(h, 0x85ebca6b);
          h ^= h >>> 13;
          h = Math.imul(h, 0xc2b2ae35);
          h ^= h >>> 16;
        } else {
          h = hashNumber(value !== value ? NaN : value);
        }
        let s = h & mask;
        let id = -1;
        if (iv === value) {
          for (;;) {
            const entry = slotIds[s] ?? 0;
            if (entry === 0) break;
            if (slotKeys[s] === value) {
              id = entry - 1;
              break;
            }
            s = (s + 1) & mask;
          }
        } else {
          const nan = value !== value;
          for (;;) {
            const entry = slotIds[s] ?? 0;
            if (entry === 0) break;
            const stored = slotKeys[s] ?? 0;
            if (stored === value || (nan && stored !== stored)) {
              id = entry - 1;
              break;
            }
            s = (s + 1) & mask;
          }
        }
        if (id < 0) {
          id = countNow++;
          if (id >= hashCap) {
            this.count = countNow;
            let next = hashCap;
            while (next <= id) next *= 2;
            hashes = this.#hashes = this.#memory.int32(hashes, next);
            hashCap = hashes.length;
          }
          if (id >= keyCap) {
            this.count = countNow;
            keys = this.#keys = this.#memory.float64(keys, grownCapacity(keyCap, keyCap + 1));
            keyCap = keys.length;
          }
          keys[id] = value;
          hashes[id] = h;
          slotIds[s] = id + 1;
          slotKeys[s] = value;
          if (countNow > limit) {
            this.count = countNow;
            this.#maybeGrow();
            slotIds = this.#slotIds ?? slotIds;
            slotKeys = this.#slotKeys;
            mask = this.#slotMask;
            limit = (mask + 1) >>> 1;
          }
        }
        ids[i] = id;
      }
    } else {
      for (let k = from; k < count; k++) {
        const i = rows[k] ?? 0;
        const value = (values[i] ?? 0) + 0;
        const iv = value | 0;
        const nan = value !== value;
        const h =
          iv === value ? finalize(Math.imul(iv, 0x9e3779b1)) : hashNumber(nan ? NaN : value);
        let s = h & mask;
        let id = -1;
        for (;;) {
          const entry = slotIds[s] ?? 0;
          if (entry === 0) break;
          const stored = slotKeys[s] ?? 0;
          if (stored === value || (nan && stored !== stored)) {
            id = entry - 1;
            break;
          }
          s = (s + 1) & mask;
        }
        if (id < 0) {
          id = countNow++;
          if (id >= hashCap) {
            this.count = countNow;
            let next = hashCap;
            while (next <= id) next *= 2;
            hashes = this.#hashes = this.#memory.int32(hashes, next);
            hashCap = hashes.length;
          }
          if (id >= keyCap) {
            this.count = countNow;
            keys = this.#keys = this.#memory.float64(keys, grownCapacity(keyCap, keyCap + 1));
            keyCap = keys.length;
          }
          keys[id] = value;
          hashes[id] = h;
          slotIds[s] = id + 1;
          slotKeys[s] = value;
          if (countNow > limit) {
            this.count = countNow;
            this.#maybeGrow();
            slotIds = this.#slotIds ?? slotIds;
            slotKeys = this.#slotKeys;
            mask = this.#slotMask;
            limit = (mask + 1) >>> 1;
          }
        }
        ids[i] = id;
      }
    }
    this.count = countNow;
  }
  assign(key: Vector, length: number, selection: Selection | null, ids: Int32Array): void {
    const rows = selection === null ? IDENTITY : selection.rows;
    const count = selection === null ? length : selection.count;
    const data = flatOf(key).data;
    const constant = key.form === "constant";
    const validity = constant ? key.value.validity : key.validity;
    const codes = key.form === "dictionary" ? key.codes : null;
    if (data.layout !== "bool" && data.layout !== "f32" && data.layout !== "f64")
      throw new TypeError(`number group keys over ${data.layout}`);
    if (!constant && codes === null && validity === null && data.layout === "f64") {
      const values = data.values;
      if (this.#direct !== null) {
        this.#assignDirectFast(values, rows, count, ids);
        return;
      }
      if (this.count === 0 && !this.#hashOnly && count > 0) {
        let low = Infinity;
        let high = -Infinity;
        let allInt32 = true;
        if (rows === IDENTITY) {
          for (let i = 0; i < count; i++) {
            const v = values[i] ?? 0;
            const iv = v | 0;
            if (iv !== v) {
              allInt32 = false;
              break;
            }
            if (iv < low) low = iv;
            if (iv > high) high = iv;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const v = values[rows[k] ?? 0] ?? 0;
            const iv = v | 0;
            if (iv !== v) {
              allInt32 = false;
              break;
            }
            if (iv < low) low = iv;
            if (iv > high) high = iv;
          }
        }
        if (allInt32 && low <= high && this.#tryDirect(low, high)) {
          this.#assignDirectFast(values, rows, count, ids);
          return;
        }
        this.#hashOnly = true;
      }
      this.#assignHashedF64(values, rows, 0, count, ids);
      return;
    }
    if (this.#direct !== null) this.#toHash();
    else {
      this.#hashOnly = true;
      this.#ensureHash();
    }
    const numbers: ArrayLike<number> = data.values;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      const validRow = constant ? 0 : i;
      if (validity !== null && ((validity[validRow >>> 5] ?? 0) & (1 << (validRow & 31))) === 0) {
        if (this.#nullId < 0) this.#nullId = this.#newId();
        ids[i] = this.#nullId;
        continue;
      }
      const slot = constant ? 0 : codes !== null ? (codes[i] ?? 0) : i;
      const value = (numbers[slot] ?? 0) + 0; // −0 groups with 0
      const nan = value !== value;
      const h = hashNumber(nan ? NaN : value);
      const slotIds = this.#slotIds;
      const hashes = this.#hashes;
      if (slotIds === null || hashes === null) return;
      const slotKeys = this.#slotKeys;
      const mask = this.#slotMask;
      let s = h & mask;
      let id = -1;
      for (;;) {
        const entry = slotIds[s] ?? 0;
        if (entry === 0) break;
        const stored = slotKeys[s] ?? 0;
        if (stored === value || (nan && stored !== stored)) {
          id = entry - 1;
          break;
        }
        s = (s + 1) & mask;
      }
      if (id < 0) {
        id = this.#newId();
        this.#keys[id] = value;
        const nextHashes = this.#hashes;
        if (nextHashes !== null) nextHashes[id] = h;
        slotIds[s] = id + 1;
        slotKeys[s] = value;
        this.#maybeGrow();
      }
      ids[i] = id;
    }
  }
  outputBytes(type: PhysicalType, _from: number, count: number): number {
    return validityBytes(count) + (layoutOf(type) === "bool" ? 1 : 8) * count;
  }
  emit(type: PhysicalType, from: number, count: number, ids: Int32Array | null): FlatVector {
    const validity = validityFromNull(this.#nullId, ids, from, count);
    const keys = this.#keys;
    const nullId = this.#nullId;
    const layout = layoutOf(type);
    if (layout === "f64" && nullId < 0) {
      if (ids === null) {
        return {
          form: "flat",
          type,
          length: count,
          validity: null,
          data: { layout: "f64", values: keys.slice(from, from + count) },
        };
      }
      const values = new Float64Array(count);
      for (let k = 0; k < count; k++) values[k] = keys[ids[k] ?? 0] ?? 0;
      return { form: "flat", type, length: count, validity: null, data: { layout: "f64", values } };
    }
    const values =
      layout === "bool"
        ? new Uint8Array(count)
        : layout === "f32"
          ? new Float32Array(count)
          : new Float64Array(count);
    for (let k = 0; k < count; k++) {
      const id = ids === null ? from + k : (ids[k] ?? 0);
      values[k] = id === nullId ? 0 : (keys[id] ?? 0);
    }
    return { form: "flat", type, length: count, validity, data: { layout, values } as VectorData };
  }
  close(): void {
    // Charged memory is freed by the owner's Charged.
  }
}

/**
 * 32-bit integer keys (int2, int4, date…): one interleaved table of (key, id + 1) pairs, so a
 * probe touches one cache line; no stored hashes (rehashing an int is cheaper than reading one).
 */
/** What `Int32Keys.history` records. */
export type Int32KeyEvent = "direct" | "hashed" | "widened" | "hash to direct" | "direct to hash";

/** Direct-mapped int32 keys cover at most this many key values (16 MiB of slots). */
const DIRECT_MAX_SPAN = 1 << 22;
/** … and start at this many (a range this small is direct from the first batch). */
const DIRECT_MIN_SPAN = 1 << 12;

/**
 * int32 keys: a direct-mapped array while the keys' range is small for the group count, else an
 * open-addressed hash table. Both map a key to its group id + 1 (0: unseen).
 *
 * - **Direct** (`#direct`): slot `key − #base`, one load, no hashing, no probing; 4 bytes a key
 *   value. Used while the range seen covers no more slots than the hash table would hold
 *   (`#tryDirect`: twice the slots the group count needs after the batch, so the same bytes or
 *   fewer) and at most `DIRECT_MAX_SPAN`. A key outside the span widens it (with a quarter's
 *   slack) while that holds; otherwise the keys move to the hash table.
 * - **Hash** (`#table`): (key, id + 1) pairs interleaved, linear probing, at most ½ full,
 *   growing 2×.
 * - Modes change only between batches (`#prepare`, from the batch's key range), so a batch's
 *   loop never changes mode under it.
 * Group ids are first-seen order either way, so the mode never changes the output.
 */
class Int32Keys implements KeyColumn {
  lookup(key: Vector, row: number): number {
    if (!isValidSlot(key, row)) return this.#nullId;
    const [flat, index] = slotOf(key, row),
      data = flat.data;
    if (data.layout !== "i32") throw new TypeError("Integer lookup");
    const value = data.values[index] ?? 0;
    if (this.#direct !== null) {
      const at = value - this.#base;
      return at < 0 || at >= this.#direct.length ? -1 : (this.#direct[at] ?? 0) - 1;
    }
    let slot = hashInt32(value) & this.#mask;
    for (;;) {
      const id = (this.#table[2 * slot + 1] ?? 0) - 1;
      if (id < 0) return -1;
      if (this.#table[2 * slot] === value) return id;
      slot = (slot + 1) & this.#mask;
    }
  }

  growthBytes(key: Vector, rows: number, selection?: Selection | null): number {
    const groups = this.count + rows;
    let slots = this.#direct === null ? this.#mask + 1 : 1024;
    while (MAX_LOAD * slots < this.count + Math.max(BATCH_ROWS, rows)) slots *= 2;
    const flat = flatOf(key),
      data = flat.data;
    if (data.layout !== "i32") throw new TypeError("Expected int32 keys");
    // When already hashing over a span that exceeds direct capacity, direct mode cannot activate
    // on this batch (span only grows), so skip scanning the incoming vector for min/max.
    const knownSpan = this.#min <= this.#max ? this.#max - this.#min + 1 : 0;
    const maxDirectSpan = Math.max(DIRECT_MIN_SPAN, 2 * slots);
    if (this.#direct === null && knownSpan > maxDirectSpan) {
      return (
        arrayGrowth(this.#keys.length, groups, 4) +
        Math.min(4 * DIRECT_MAX_SPAN, 12 * Math.max(DIRECT_MIN_SPAN, slots)) +
        arrayGrowth(this.#mask + 1, groups / MAX_LOAD + 1, 8, true)
      );
    }
    // Mode selection can allocate a direct table even without new group ids.
    let low = this.#min,
      high = this.#max;
    const vals = data.values;
    if (selection !== null && selection !== undefined && key.form === "flat") {
      const selRows = selection.rows;
      const selCount = selection.count;
      for (let k = 0; k < selCount; k++) {
        const v = vals[selRows[k] ?? 0] ?? 0;
        if (v < low) low = v;
        if (v > high) high = v;
      }
    } else {
      const len = flat.length;
      for (let i = 0; i < len; i++) {
        const v = vals[i] ?? 0;
        if (v < low) low = v;
        if (v > high) high = v;
      }
    }
    const span = high - low + 1;
    const inside =
      this.#direct !== null && low >= this.#base && high < this.#base + this.#direct.length;
    const direct =
      !inside && span > 0 && span <= DIRECT_MAX_SPAN && span <= maxDirectSpan
        ? 4 * (span + 2 * Math.min(span >>> 2, (DIRECT_MAX_SPAN - span) >>> 1))
        : 0;
    const hashed = inside
      ? 0
      : this.#direct !== null
        ? 8 * slots
        : arrayGrowth(this.#mask + 1, groups / MAX_LOAD + 1, 8);
    return (
      arrayGrowth(this.#keys.length, groups, 4) +
      Math.max(
        direct,
        inside ? 0 : Math.min(4 * DIRECT_MAX_SPAN, 12 * Math.max(DIRECT_MIN_SPAN, slots)),
      ) +
      hashed
    );
  }

  readonly #memory: Charged;
  /** Slot s holds the key at 2s and id + 1 at 2s + 1 (0: empty). Empty while direct. */
  #table: Int32Array;
  #mask = 1023;
  /** Direct mode: id + 1 of key `#base + k` at k (0: unseen); null in hash mode. */
  #direct: Int32Array | null = null;
  #base = 0;
  get directTable(): Int32Array | null {
    return this.#direct;
  }
  get directBase(): number {
    return this.#base;
  }
  /** The keys' range seen so far (no keys: +∞ … −∞). */
  #min = Infinity;
  #max = -Infinity;
  /** The key of each id (output). */
  #keys: Int32Array;
  count = 0;
  #nullId = -1;
  readonly history = new Set<Int32KeyEvent>();
  constructor(memory: Charged) {
    this.#memory = memory;
    this.#table = memory.make(Int32Array, 2048);
    this.#keys = memory.make(Int32Array, 1024);
  }

  /**
   * Moves the keys to a direct array over the range seen, with a quarter's slack each way it may
   * still grow (within `DIRECT_MAX_SPAN`), when that range spans at most twice `slots` (the hash
   * slots the group count needs: the same bytes or fewer). False when it does not fit.
   */
  #tryDirect(slots: number): boolean {
    const span = this.#max - this.#min + 1;
    if (span > DIRECT_MAX_SPAN || span > Math.max(DIRECT_MIN_SPAN, 2 * slots)) return false;
    const slack = Math.min(span >>> 2, (DIRECT_MAX_SPAN - span) >>> 1);
    this.#toDirect(Math.max(-0x8000_0000, this.#min - slack), span + 2 * slack);
    return true;
  }

  /** Moves the keys to a direct array over `[low, low + span)` (from either mode). */
  #toDirect(low: number, span: number): void {
    const direct = this.#memory.make(Int32Array, span);
    const keys = this.#keys;
    for (let id = 0; id < this.count; id++) {
      if (id === this.#nullId) continue;
      direct[(keys[id] ?? 0) - low] = id + 1;
    }
    if (this.#direct !== null) {
      this.#memory.give(this.#direct.byteLength);
      this.history.add("widened");
    } else {
      this.#memory.give(this.#table.byteLength);
      this.#table = new Int32Array(0);
      this.history.add(this.count > 0 ? "hash to direct" : "direct");
    }
    this.#direct = direct;
    this.#base = low;
  }

  /** Moves the keys to a hash table of `size` slots (from either mode). */
  #toHash(size: number): void {
    const table = this.#memory.make(Int32Array, 2 * size);
    if (this.#direct !== null) {
      this.#memory.give(this.#direct.byteLength);
      this.#direct = null;
      this.history.add("direct to hash");
    } else this.#memory.give(this.#table.byteLength);
    const mask = size - 1;
    const mask2 = (mask << 1) | 1;
    const keys = this.#keys;
    const count = this.count;
    const nullId = this.#nullId;
    if (nullId < 0) {
      for (let id = 0; id < count; id++) {
        const key = keys[id] ?? 0;
        let h = Math.imul(key, 0x9e3779b1);
        h ^= h >>> 15;
        h = Math.imul(h, 0x85ebca6b);
        let s2 = ((h ^ (h >>> 13)) & mask) << 1;
        while (table[s2 + 1] !== 0) s2 = (s2 + 2) & mask2;
        table[s2] = key;
        table[s2 + 1] = id + 1;
      }
    } else {
      for (let id = 0; id < count; id++) {
        if (id === nullId) continue;
        const key = keys[id] ?? 0;
        let h = Math.imul(key, 0x9e3779b1);
        h ^= h >>> 15;
        h = Math.imul(h, 0x85ebca6b);
        let s2 = ((h ^ (h >>> 13)) & mask) << 1;
        while (table[s2 + 1] !== 0) s2 = (s2 + 2) & mask2;
        table[s2] = key;
        table[s2 + 1] = id + 1;
      }
    }
    this.#table = table;
    this.#mask = mask;
  }

  /** The hash table's growth (modes change only between batches, in `#prepare`). */
  #grow(): void {
    const cur = this.#mask + 1;
    this.#toHash(cur >= 2048 && cur <= 32768 ? 4 * cur : 2 * cur);
  }

  /**
   * Before a batch whose valid keys span `[low, high]`: the direct array covers them (widened, or
   * made when the whole range now fits), or the keys are hashed.
   */
  #prepare(low: number, high: number): boolean {
    if (low > high) return this.#direct !== null;
    const min = Math.min(this.#min, low);
    const max = Math.max(this.#max, high);
    this.#min = min;
    this.#max = max;
    const direct = this.#direct;
    if (direct !== null && min >= this.#base && max < this.#base + direct.length) return true;
    // The hash slots this batch may need (every row a new group, at most 3/4 full).
    let slots = direct === null ? this.#mask + 1 : 1024;
    while (MAX_LOAD * slots < this.count + BATCH_ROWS) slots *= 2;
    if (!this.#tryDirect(slots) && direct !== null) this.#toHash(slots);
    return this.#direct !== null;
  }

  #newId(): number {
    const id = this.count++;
    if (id >= this.#keys.length)
      this.#keys = this.#memory.int32(
        this.#keys,
        grownCapacity(this.#keys.length, this.#keys.length + 1),
      );
    return id;
  }

  assign(key: Vector, length: number, selection: Selection | null, ids: Int32Array): void {
    const rows = selection === null ? IDENTITY : selection.rows;
    const count = selection === null ? length : selection.count;
    const data = flatOf(key).data;
    if (data.layout !== "i32") throw new TypeError(`int32 group keys over ${data.layout}`);
    const values = data.values;
    const constant = key.form === "constant";
    const validity = constant ? key.value.validity : key.validity;
    const codes = key.form === "dictionary" ? key.codes : null;
    if (constant || codes !== null || validity !== null) {
      this.#assignAny(values, constant, codes, validity, rows, count, ids);
      return;
    }
    // Flat keys without NULLs: skip min/max pre-scan when already hashing over a wide span
    // (new keys update #min/#max inside #assignHashed so hash->direct still triggers when due).
    if (this.#direct === null && this.count > 0 && this.#min <= this.#max) {
      let slots = this.#mask + 1;
      while (MAX_LOAD * slots < this.count + BATCH_ROWS) slots *= 2;
      if (this.#max - this.#min + 1 > Math.max(DIRECT_MIN_SPAN, 2 * slots)) {
        if (count > 0) this.history.add("hashed");
        this.#assignHashed(values, rows, 0, count, ids);
        return;
      }
    }
    if (this.#direct !== null) {
      this.#assignDirectFast(values, rows, count, ids);
      return;
    }
    let low = Infinity;
    let high = -Infinity;
    if (rows === IDENTITY) {
      for (let i = 0; i < count; i++) {
        const value = values[i] ?? 0;
        if (value < low) low = value;
        if (value > high) high = value;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const value = values[rows[k] ?? 0] ?? 0;
        if (value < low) low = value;
        if (value > high) high = value;
      }
    }
    if (this.#prepare(low, high)) this.#assignDirect(values, rows, 0, count, ids);
    else {
      if (count > 0) this.history.add("hashed");
      this.#assignHashed(values, rows, 0, count, ids);
    }
  }

  /** Single-pass direct lookup when already in direct mode; falls back cleanly on out-of-range key. */
  #assignDirectFast(values: Int32Array, rows: Uint16Array, count: number, ids: Int32Array): void {
    const direct = this.#direct ?? new Int32Array(0);
    const base = this.#base;
    const span = direct.length;
    let keys = this.#keys;
    let keyCap = keys.length;
    let countNow = this.count;
    let min = this.#min;
    let max = this.#max;
    let split = -1;
    if (rows === IDENTITY) {
      for (let i = 0; i < count; i++) {
        const v = values[i] ?? 0;
        const slot = v - base;
        if (slot >>> 0 >= span) {
          split = i;
          break;
        }
        let id = (direct[slot] ?? 0) - 1;
        if (id < 0) {
          id = countNow++;
          if (id >= keyCap) {
            this.count = countNow;
            keys = this.#keys = this.#memory.int32(keys, grownCapacity(keyCap, keyCap + 1));
            keyCap = keys.length;
          }
          keys[id] = v;
          direct[slot] = id + 1;
          if (v < min) min = v;
          if (v > max) max = v;
        }
        ids[i] = id;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const v = values[i] ?? 0;
        const slot = v - base;
        if (slot >>> 0 >= span) {
          split = k;
          break;
        }
        let id = (direct[slot] ?? 0) - 1;
        if (id < 0) {
          id = countNow++;
          if (id >= keyCap) {
            this.count = countNow;
            keys = this.#keys = this.#memory.int32(keys, grownCapacity(keyCap, keyCap + 1));
            keyCap = keys.length;
          }
          keys[id] = v;
          direct[slot] = id + 1;
          if (v < min) min = v;
          if (v > max) max = v;
        }
        ids[i] = id;
      }
    }
    this.count = countNow;
    this.#min = min;
    this.#max = max;
    if (split < 0) return;
    let low = Infinity;
    let high = -Infinity;
    if (rows === IDENTITY) {
      for (let i = split; i < count; i++) {
        const value = values[i] ?? 0;
        if (value < low) low = value;
        if (value > high) high = value;
      }
    } else {
      for (let k = split; k < count; k++) {
        const value = values[rows[k] ?? 0] ?? 0;
        if (value < low) low = value;
        if (value > high) high = value;
      }
    }
    this.#prepare(low, high);
    if (this.#direct !== null) this.#assignDirect(values, rows, split, count, ids);
    else {
      this.history.add("hashed");
      this.#assignHashed(values, rows, split, count, ids);
    }
  }

  #assignDirect(
    values: Int32Array,
    rows: Uint16Array,
    from: number,
    count: number,
    ids: Int32Array,
  ): void {
    const direct = this.#direct ?? new Int32Array(0);
    const base = this.#base;
    const span = direct.length;
    let keys = this.#keys;
    let keyCap = keys.length;
    let countNow = this.count;
    if (rows === IDENTITY) {
      for (let i = from; i < count; i++) {
        const v = values[i] ?? 0;
        const slot = v - base;
        if (slot >>> 0 >= span) {
          this.count = countNow;
          throw new RangeError("An int32 key outside its direct range");
        }
        let id = (direct[slot] ?? 0) - 1;
        if (id < 0) {
          id = countNow++;
          if (id >= keyCap) {
            this.count = countNow;
            keys = this.#keys = this.#memory.int32(keys, grownCapacity(keyCap, keyCap + 1));
            keyCap = keys.length;
          }
          keys[id] = v;
          direct[slot] = id + 1;
        }
        ids[i] = id;
      }
    } else {
      for (let k = from; k < count; k++) {
        const i = rows[k] ?? 0;
        const v = values[i] ?? 0;
        const slot = v - base;
        // `#prepare` covered the batch's range; a slot outside it would lose ids silently.
        if (slot >>> 0 >= span) {
          this.count = countNow;
          throw new RangeError("An int32 key outside its direct range");
        }
        let id = (direct[slot] ?? 0) - 1;
        if (id < 0) {
          id = countNow++;
          if (id >= keyCap) {
            this.count = countNow;
            keys = this.#keys = this.#memory.int32(keys, grownCapacity(keyCap, keyCap + 1));
            keyCap = keys.length;
          }
          keys[id] = v;
          direct[slot] = id + 1;
        }
        ids[i] = id;
      }
    }
    this.count = countNow;
  }

  #assignHashed(
    values: Int32Array,
    rows: Uint16Array,
    from: number,
    count: number,
    ids: Int32Array,
  ): void {
    let table = this.#table;
    let mask = this.#mask;
    let mask2 = (mask << 1) | 1;
    let limit = (mask + 1) >>> 1;
    let keys = this.#keys;
    let keyCap = keys.length;
    let countNow = this.count;
    let min = this.#min;
    let max = this.#max;
    if (rows === IDENTITY) {
      for (let i = from; i < count; i++) {
        const value = values[i] ?? 0;
        let h = Math.imul(value, 0x9e3779b1);
        h ^= h >>> 15;
        h = Math.imul(h, 0x85ebca6b);
        let s2 = ((h ^ (h >>> 13)) & mask) << 1;
        let found = -1;
        for (;;) {
          const entry = table[s2 + 1] ?? 0;
          if (entry === 0) break;
          if (table[s2] === value) {
            found = entry - 1;
            break;
          }
          s2 = (s2 + 2) & mask2;
        }
        if (found >= 0) {
          ids[i] = found;
          continue;
        }
        const id = countNow++;
        if (id >= keyCap) {
          this.count = countNow;
          this.#min = min;
          this.#max = max;
          keys = this.#keys = this.#memory.int32(keys, grownCapacity(keyCap, keyCap + 1));
          keyCap = keys.length;
        }
        keys[id] = value;
        table[s2] = value;
        table[s2 + 1] = id + 1;
        if (value < min) min = value;
        if (value > max) max = value;
        if (countNow > limit) {
          this.count = countNow;
          this.#min = min;
          this.#max = max;
          this.#grow();
          table = this.#table;
          mask = this.#mask;
          mask2 = (mask << 1) | 1;
          limit = (mask + 1) >>> 1;
        }
        ids[i] = id;
      }
    } else {
      for (let k = from; k < count; k++) {
        const i = rows[k] ?? 0;
        const value = values[i] ?? 0;
        let h = Math.imul(value, 0x9e3779b1);
        h ^= h >>> 15;
        h = Math.imul(h, 0x85ebca6b);
        let s2 = ((h ^ (h >>> 13)) & mask) << 1;
        let found = -1;
        for (;;) {
          const entry = table[s2 + 1] ?? 0;
          if (entry === 0) break;
          if (table[s2] === value) {
            found = entry - 1;
            break;
          }
          s2 = (s2 + 2) & mask2;
        }
        if (found >= 0) {
          ids[i] = found;
          continue;
        }
        const id = countNow++;
        if (id >= keyCap) {
          this.count = countNow;
          this.#min = min;
          this.#max = max;
          keys = this.#keys = this.#memory.int32(keys, grownCapacity(keyCap, keyCap + 1));
          keyCap = keys.length;
        }
        keys[id] = value;
        table[s2] = value;
        table[s2 + 1] = id + 1;
        if (value < min) min = value;
        if (value > max) max = value;
        if (countNow > limit) {
          this.count = countNow;
          this.#min = min;
          this.#max = max;
          this.#grow();
          table = this.#table;
          mask = this.#mask;
          mask2 = (mask << 1) | 1;
          limit = (mask + 1) >>> 1;
        }
        ids[i] = id;
      }
    }
    this.count = countNow;
    this.#min = min;
    this.#max = max;
  }

  /** The id of `value` in the hash table (a new one when unseen; the table may grow). */
  #hashed(value: number): number {
    const table = this.#table;
    const mask = this.#mask;
    let s = hashInt32(value) & mask;
    for (;;) {
      const entry = table[2 * s + 1] ?? 0;
      if (entry === 0) break;
      if (table[2 * s] === value) return entry - 1;
      s = (s + 1) & mask;
    }
    const id = this.#newId();
    this.#keys[id] = value;
    table[2 * s] = value;
    table[2 * s + 1] = id + 1;
    if (this.count > MAX_LOAD * (mask + 1)) this.#grow();
    return id;
  }

  /** Dictionary, constant or NULL-bearing keys: per row, through the same two modes. */
  #assignAny(
    values: Int32Array,
    constant: boolean,
    codes: Int32Array | null,
    validity: Validity | null,
    rows: Uint16Array,
    count: number,
    ids: Int32Array,
  ): void {
    let low = Infinity;
    let high = -Infinity;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      const validRow = constant ? 0 : i;
      if (validity !== null && ((validity[validRow >>> 5] ?? 0) & (1 << (validRow & 31))) === 0)
        continue;
      const value = values[constant ? 0 : codes !== null ? (codes[i] ?? 0) : i] ?? 0;
      if (value < low) low = value;
      if (value > high) high = value;
    }
    this.#prepare(low, high);
    if (this.#direct === null && count > 0) this.history.add("hashed");
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      const validRow = constant ? 0 : i;
      if (validity !== null && ((validity[validRow >>> 5] ?? 0) & (1 << (validRow & 31))) === 0) {
        if (this.#nullId < 0) this.#nullId = this.#newId();
        ids[i] = this.#nullId;
        continue;
      }
      const value = values[constant ? 0 : codes !== null ? (codes[i] ?? 0) : i] ?? 0;
      const direct = this.#direct;
      if (direct === null) {
        ids[i] = this.#hashed(value);
        continue;
      }
      const slot = value - this.#base;
      if (slot >>> 0 >= direct.length)
        throw new RangeError("An int32 key outside its direct range");
      let id = (direct[slot] ?? 0) - 1;
      if (id < 0) {
        id = this.#newId();
        this.#keys[id] = value;
        direct[slot] = id + 1;
      }
      ids[i] = id;
    }
  }

  outputBytes(_type: PhysicalType, _from: number, count: number): number {
    return validityBytes(count) + 4 * count;
  }
  emit(type: PhysicalType, from: number, count: number, ids: Int32Array | null): FlatVector {
    const validity = validityFromNull(this.#nullId, ids, from, count);
    const keys = this.#keys;
    const values = new Int32Array(count);
    if (ids === null) values.set(keys.subarray(from, from + count));
    else for (let k = 0; k < count; k++) values[k] = keys[ids[k] ?? 0] ?? 0;
    // The NULL id's key is never written (0), and its slot is masked by `validity` anyway.
    return { form: "flat", type, length: count, validity, data: { layout: "i32", values } };
  }
  rankColumn(): RankColumn {
    return { kind: "i32", values: this.#keys, nullId: this.#nullId };
  }
  close(): void {
    // Charged memory is freed by the owner's Charged.
  }
}

/**
 * 64-bit integer keys (int8, time, timestamp): one interleaved table of (low word, high word,
 * id + 1) triples over the exact value, read from either representation (a safe f64 is split into
 * its two's-complement words; a BigInt64Array is read through a Uint32Array view). The same value
 * in either representation is the same key. No BigInt, no Map: every key is in charged arrays.
 */
const INV_TWO32 = 1 / TWO32;

function hashSafeInt64(v: number): number {
  const h = Math.imul((v | 0) ^ Math.imul((v * INV_TWO32) | 0, 0x85ebca6b), 0x9e3779b1);
  return h ^ (h >>> 16);
}

class Int64Keys implements KeyColumn {
  lookup(key: Vector, row: number): number {
    if (!isValidSlot(key, row)) return this.#nullId;
    const [flat, index] = slotOf(key, row),
      data = flat.data;
    if (data.layout !== "int64") throw new TypeError("Int64 lookup");
    if (this.#safeMode) {
      let value: number;
      if (data.values.repr === "safe") {
        value = data.values.values[index] ?? 0;
      } else {
        const words = int64Words(data.values.values);
        // The low word as it is, the high one with the value's sign.
        value = ((words[2 * index + 1] ?? 0) | 0) * TWO32 + (words[2 * index] ?? 0);
        if (value > MAX_SAFE || value < -MAX_SAFE) return -1;
      }
      const slotVals = this.#safeSlotVals;
      const slotIds = this.#safeSlotIds;
      const mask = this.#mask;
      let slot = hashSafeInt64(value) & mask;
      for (;;) {
        const entry = slotIds[slot] ?? 0;
        if (entry === 0) return -1;
        if (slotVals[slot] === value) return entry - 1;
        slot = (slot + 1) & mask;
      }
    }
    let low: number, high: number;
    if (data.values.repr === "safe") {
      const value = data.values.values[index] ?? 0;
      const h = value >= 0 ? (value * INV_TWO32) | 0 : Math.floor(value * INV_TWO32);
      low = (value - h * TWO32) | 0;
      high = h | 0;
    } else {
      const words = int64Words(data.values.values);
      // Signed, as the table keeps them: an unsigned word of 2^31 or more equals none of its words.
      low = (words[2 * index] ?? 0) | 0;
      high = (words[2 * index + 1] ?? 0) | 0;
    }
    let slot = hashWords(low, high) & this.#mask;
    for (;;) {
      const id = (this.#table[3 * slot + 2] ?? 0) - 1;
      if (id < 0) return -1;
      if (this.#table[3 * slot] === low && this.#table[3 * slot + 1] === high) return id;
      slot = (slot + 1) & this.#mask;
    }
  }

  growthBytes(key: Vector, rows: number): number {
    const groups = this.count + rows;
    const keyLen = this.#safeMode ? this.#safeKeys.length : this.#keys.length / 2;
    let extra = 0;
    if (this.#safeMode) {
      const d = flatOf(key).data;
      if (d.layout === "int64" && d.values.repr !== "safe") {
        extra = (this.#mask + 1) * 12 + this.#safeKeys.length * 8;
      }
    }
    return (
      extra +
      arrayGrowth(keyLen, groups, 8) +
      // Int64 triples rehash at half full, unlike Int32Keys' three-quarter table.
      // Fund the new table (including overlap) before #id can cross that boundary.
      arrayGrowth(this.#mask + 1, 2 * groups, 12, true)
    );
  }

  readonly #memory: Charged;
  #safeMode = true;
  #safeSlotVals: Float64Array;
  #safeSlotIds: Int32Array;
  #safeKeys: Float64Array;
  /** Slot s: low word at 3s, high word at 3s + 1, id + 1 at 3s + 2 (0: empty). */
  #table: Int32Array = EMPTY_I32;
  #mask = 255;
  /** Each id's (low, high) words, for output and rehashing (words mode). */
  #keys: Int32Array = EMPTY_I32;
  count = 0;
  #nullId = -1;
  constructor(memory: Charged) {
    this.#memory = memory;
    this.#safeSlotVals = memory.make(Float64Array, 256);
    this.#safeSlotIds = memory.make(Int32Array, 256);
    this.#safeKeys = memory.make(Float64Array, 256);
  }
  #growSafe(): void {
    const size = 2 * (this.#mask + 1);
    const slotVals = this.#memory.make(Float64Array, size);
    let slotIds: Int32Array;
    try {
      slotIds = this.#memory.make(Int32Array, size);
    } catch (error) {
      this.#memory.give(slotVals.byteLength);
      throw error;
    }
    this.#memory.give(this.#safeSlotVals.byteLength + this.#safeSlotIds.byteLength);
    const mask = size - 1;
    const keys = this.#safeKeys;
    const nullId = this.#nullId;
    for (let id = 0; id < this.count; id++) {
      if (id === nullId) continue;
      const v = keys[id] ?? 0;
      let s = hashSafeInt64(v) & mask;
      while (slotIds[s] !== 0) s = (s + 1) & mask;
      slotVals[s] = v;
      slotIds[s] = id + 1;
    }
    this.#safeSlotVals = slotVals;
    this.#safeSlotIds = slotIds;
    this.#mask = mask;
  }
  #toWords(): void {
    if (!this.#safeMode) return;
    const size = this.#mask + 1;
    const keyCap = this.#safeKeys.length;
    const table = this.#memory.make(Int32Array, 3 * size);
    let keys: Int32Array;
    try {
      keys = this.#memory.make(Int32Array, 2 * keyCap);
    } catch (error) {
      this.#memory.give(table.byteLength);
      throw error;
    }
    const mask = size - 1;
    const safeKeys = this.#safeKeys;
    const nullId = this.#nullId;
    for (let id = 0; id < this.count; id++) {
      if (id === nullId) continue;
      const v = safeKeys[id] ?? 0;
      const h = v >= 0 ? (v * INV_TWO32) | 0 : Math.floor(v * INV_TWO32);
      const low = (v - h * TWO32) | 0;
      const high = h | 0;
      keys[2 * id] = low;
      keys[2 * id + 1] = high;
      let s = hashWords(low, high) & mask;
      while (table[3 * s + 2] !== 0) s = (s + 1) & mask;
      table[3 * s] = low;
      table[3 * s + 1] = high;
      table[3 * s + 2] = id + 1;
    }
    this.#memory.give(
      this.#safeSlotVals.byteLength + this.#safeSlotIds.byteLength + this.#safeKeys.byteLength,
    );
    this.#safeSlotVals = EMPTY_F64;
    this.#safeSlotIds = EMPTY_I32;
    this.#safeKeys = EMPTY_F64;
    this.#table = table;
    this.#keys = keys;
    this.#safeMode = false;
  }
  #grow(): void {
    const size = 2 * (this.#mask + 1);
    const table = this.#memory.make(Int32Array, 3 * size);
    this.#memory.give(this.#table.byteLength);
    const mask = size - 1;
    const keys = this.#keys;
    for (let id = 0; id < this.count; id++) {
      if (id === this.#nullId) continue;
      const low = keys[2 * id] ?? 0;
      const high = keys[2 * id + 1] ?? 0;
      let s = hashWords(low, high) & mask;
      while (table[3 * s + 2] !== 0) s = (s + 1) & mask;
      table[3 * s] = low;
      table[3 * s + 1] = high;
      table[3 * s + 2] = id + 1;
    }
    this.#table = table;
    this.#mask = mask;
  }
  #newId(): number {
    const id = this.count++;
    if (this.#safeMode) {
      if (id >= this.#safeKeys.length)
        this.#safeKeys = this.#memory.float64(
          this.#safeKeys,
          grownCapacity(this.#safeKeys.length, this.#safeKeys.length + 1),
        );
      return id;
    }
    if (2 * id + 1 >= this.#keys.length)
      this.#keys = this.#memory.int32(
        this.#keys,
        grownCapacity(this.#keys.length, this.#keys.length + 1),
      );
    return id;
  }
  #idSafe(v: number): number {
    const slotVals = this.#safeSlotVals;
    const slotIds = this.#safeSlotIds;
    const mask = this.#mask;
    let s = hashSafeInt64(v) & mask;
    for (;;) {
      const entry = slotIds[s] ?? 0;
      if (entry === 0) break;
      if (slotVals[s] === v) return entry - 1;
      s = (s + 1) & mask;
    }
    const id = this.#newId();
    this.#safeKeys[id] = v;
    slotVals[s] = v;
    slotIds[s] = id + 1;
    if (2 * this.count > mask + 1) this.#growSafe();
    return id;
  }
  #id(low: number, high: number): number {
    const table = this.#table;
    const mask = this.#mask;
    let s = hashWords(low, high) & mask;
    for (;;) {
      const entry = table[3 * s + 2] ?? 0;
      if (entry === 0) break;
      if (table[3 * s] === low && table[3 * s + 1] === high) return entry - 1;
      s = (s + 1) & mask;
    }
    const id = this.#newId();
    this.#keys[2 * id] = low;
    this.#keys[2 * id + 1] = high;
    table[3 * s] = low;
    table[3 * s + 1] = high;
    table[3 * s + 2] = id + 1;
    if (2 * this.count > mask + 1) this.#grow();
    return id;
  }
  assign(key: Vector, length: number, selection: Selection | null, ids: Int32Array): void {
    const rows = selection === null ? IDENTITY : selection.rows;
    const count = selection === null ? length : selection.count;
    const data = flatOf(key).data;
    if (data.layout !== "int64") throw new TypeError(`int64 group keys over ${data.layout}`);
    const constant = key.form === "constant";
    const validity = constant ? key.value.validity : key.validity;
    const codes = key.form === "dictionary" ? key.codes : null;
    const safe = data.values.repr === "safe" ? data.values.values : null;
    if (safe !== null && this.#safeMode && key.form === "flat" && validity === null && count > 0) {
      let slotVals = this.#safeSlotVals;
      let slotIds = this.#safeSlotIds;
      let mask = this.#mask;
      let lastVal = NaN;
      let lastId = -1;
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (selection === null) {
        for (let i = 0; i < count; i++) {
          const v = safe[i] as number;
          if (v === lastVal) {
            ids[i] = lastId;
            continue;
          }
          const h = Math.imul((v | 0) ^ Math.imul((v * INV_TWO32) | 0, 0x85ebca6b), 0x9e3779b1);
          let s = (h ^ (h >>> 16)) & mask;
          const firstEntry = slotIds[s] as number;
          if (firstEntry !== 0 && (slotVals[s] as number) === v) {
            const id = firstEntry - 1;
            lastVal = v;
            lastId = id;
            ids[i] = id;
            continue;
          }
          let id = -1;
          if (firstEntry !== 0) {
            s = (s + 1) & mask;
            for (;;) {
              const entry = slotIds[s] as number;
              if (entry === 0) break;
              if ((slotVals[s] as number) === v) {
                id = entry - 1;
                break;
              }
              s = (s + 1) & mask;
            }
          }
          if (id < 0) {
            id = this.#newId();
            this.#safeKeys[id] = v;
            slotVals[s] = v;
            slotIds[s] = id + 1;
            if (2 * this.count > mask + 1) {
              this.#growSafe();
              slotVals = this.#safeSlotVals;
              slotIds = this.#safeSlotIds;
              mask = this.#mask;
            }
          }
          lastVal = v;
          lastId = id;
          ids[i] = id;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const i = rows[k] as number;
          const v = safe[i] as number;
          if (v === lastVal) {
            ids[i] = lastId;
            continue;
          }
          const h = Math.imul((v | 0) ^ Math.imul((v * INV_TWO32) | 0, 0x85ebca6b), 0x9e3779b1);
          let s = (h ^ (h >>> 16)) & mask;
          const firstEntry = slotIds[s] as number;
          if (firstEntry !== 0 && (slotVals[s] as number) === v) {
            const id = firstEntry - 1;
            lastVal = v;
            lastId = id;
            ids[i] = id;
            continue;
          }
          let id = -1;
          if (firstEntry !== 0) {
            s = (s + 1) & mask;
            for (;;) {
              const entry = slotIds[s] as number;
              if (entry === 0) break;
              if ((slotVals[s] as number) === v) {
                id = entry - 1;
                break;
              }
              s = (s + 1) & mask;
            }
          }
          if (id < 0) {
            id = this.#newId();
            this.#safeKeys[id] = v;
            slotVals[s] = v;
            slotIds[s] = id + 1;
            if (2 * this.count > mask + 1) {
              this.#growSafe();
              slotVals = this.#safeSlotVals;
              slotIds = this.#safeSlotIds;
              mask = this.#mask;
            }
          }
          lastVal = v;
          lastId = id;
          ids[i] = id;
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
      return;
    }
    if (safe !== null && this.#safeMode) {
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const validRow = constant ? 0 : i;
        if (validity !== null && ((validity[validRow >>> 5] ?? 0) & (1 << (validRow & 31))) === 0) {
          if (this.#nullId < 0) this.#nullId = this.#newId();
          ids[i] = this.#nullId;
          continue;
        }
        const slot = constant ? 0 : codes !== null ? (codes[i] ?? 0) : i;
        ids[i] = this.#idSafe(safe[slot] ?? 0);
      }
      return;
    }
    if (this.#safeMode) this.#toWords();
    const words = data.values.repr === "int64" ? int64Words(data.values.values) : null;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      const validRow = constant ? 0 : i;
      if (validity !== null && ((validity[validRow >>> 5] ?? 0) & (1 << (validRow & 31))) === 0) {
        if (this.#nullId < 0) this.#nullId = this.#newId();
        ids[i] = this.#nullId;
        continue;
      }
      const slot = constant ? 0 : codes !== null ? (codes[i] ?? 0) : i;
      let low: number;
      let high: number;
      if (safe !== null) {
        const v = safe[slot] ?? 0;
        const h = v >= 0 ? (v * INV_TWO32) | 0 : Math.floor(v * INV_TWO32);
        low = (v - h * TWO32) | 0;
        high = h | 0;
      } else {
        low = (words?.[2 * slot] ?? 0) | 0;
        high = (words?.[2 * slot + 1] ?? 0) | 0;
      }
      ids[i] = this.#id(low, high);
    }
  }
  outputBytes(_type: PhysicalType, _from: number, count: number): number {
    return validityBytes(count) + 8 * count;
  }
  emit(type: PhysicalType, from: number, count: number, ids: Int32Array | null): FlatVector {
    const validity = validityFromNull(this.#nullId, ids, from, count);
    const nullId = this.#nullId;
    if (this.#safeMode) {
      const safeKeys = this.#safeKeys;
      if (ids === null && nullId < 0) {
        return {
          form: "flat",
          type,
          length: count,
          validity: null,
          data: {
            layout: "int64",
            values: { repr: "safe", values: safeKeys.slice(from, from + count) },
          },
        };
      }
      const values = new Float64Array(count);
      if (ids === null) {
        for (let k = 0; k < count; k++) {
          const id = from + k;
          if (id !== nullId) values[k] = safeKeys[id] ?? 0;
        }
      } else if (nullId < 0) {
        for (let k = 0; k < count; k++) values[k] = safeKeys[ids[k] ?? 0] ?? 0;
      } else {
        for (let k = 0; k < count; k++) {
          const id = ids[k] ?? 0;
          if (id !== nullId) values[k] = safeKeys[id] ?? 0;
        }
      }
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "int64", values: { repr: "safe", values } },
      };
    }
    const keys = this.#keys;
    // Check safety over the distinct keys (often far fewer than `count` when `ids !== null`)
    // or directly while building `Float64Array`, falling back to `BigInt64Array` only if unsafe.
    const values = new Float64Array(count);
    let safe = true;
    if (ids === null) {
      if (nullId < 0) {
        for (let k = 0; k < count; k++) {
          const id = from + k;
          const v = (keys[2 * id + 1] ?? 0) * TWO32 + ((keys[2 * id] ?? 0) >>> 0);
          if (v > MAX_SAFE || v < -MAX_SAFE) {
            safe = false;
            break;
          }
          values[k] = v;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const id = from + k;
          if (id === nullId) continue;
          const v = (keys[2 * id + 1] ?? 0) * TWO32 + ((keys[2 * id] ?? 0) >>> 0);
          if (v > MAX_SAFE || v < -MAX_SAFE) {
            safe = false;
            break;
          }
          values[k] = v;
        }
      }
    } else if (nullId < 0) {
      for (let k = 0; k < count; k++) {
        const id = ids[k] ?? 0;
        const v = (keys[2 * id + 1] ?? 0) * TWO32 + ((keys[2 * id] ?? 0) >>> 0);
        if (v > MAX_SAFE || v < -MAX_SAFE) {
          safe = false;
          break;
        }
        values[k] = v;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const id = ids[k] ?? 0;
        if (id === nullId) continue;
        const v = (keys[2 * id + 1] ?? 0) * TWO32 + ((keys[2 * id] ?? 0) >>> 0);
        if (v > MAX_SAFE || v < -MAX_SAFE) {
          safe = false;
          break;
        }
        values[k] = v;
      }
    }
    if (safe) {
      return {
        form: "flat",
        type,
        length: count,
        validity,
        data: { layout: "int64", values: { repr: "safe", values } },
      };
    }
    const big = new BigInt64Array(count);
    const out = int64Words(big);
    if (ids === null) {
      for (let k = 0; k < count; k++) {
        const id = from + k;
        if (id === nullId) continue;
        out[2 * k] = keys[2 * id] ?? 0;
        out[2 * k + 1] = keys[2 * id + 1] ?? 0;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const id = ids[k] ?? 0;
        if (id === nullId) continue;
        out[2 * k] = keys[2 * id] ?? 0;
        out[2 * k + 1] = keys[2 * id + 1] ?? 0;
      }
    }
    return {
      form: "flat",
      type,
      length: count,
      validity,
      data: { layout: "int64", values: { repr: "int64", values: big } },
    };
  }
  close(): void {
    // Charged memory is freed by the owner's Charged.
  }
}

/** Bytes per id in one arena: id i is `bytes[starts[i] … starts[i + 1])`. */
/** Variable-length key bytes by id (exported for its direct test). */
export class ByteArena {
  /** `tight`: the next growth is one buffer of what is asked and a quarter, not a 2-4x step. */
  growthBytes(groups: number, bytes: number, tight = false): number {
    this.#fit = tight && bytes > this.bytes.length ? bytes + Math.ceil(bytes / 4) : 0;
    return (
      arrayGrowth(this.starts.length, groups + 1, 4) +
      (bytes <= this.bytes.length
        ? 0
        : this.#fit > 0
          ? this.#fit
          : arrayGrowth(this.bytes.length, Math.max(4096, bytes), 1))
    );
  }
  /** The size the next growth takes when the last bound asked for was tight, else 0. */
  #fit = 0;

  bytes: Uint8Array;
  starts: Int32Array;
  /** `bytes` as a DataView: keys copy and compare four bytes at a time, at any offset. */
  view: DataView;
  constructor(readonly memory: Charged) {
    this.bytes = memory.make(Uint8Array, 0);
    this.starts = memory.make(Int32Array, 1025);
    this.view = new DataView(this.bytes.buffer);
  }
  /**
   * Appends `source[start … end)` as id `id`'s bytes. With `view` (a DataView over exactly
   * `source`'s bytes, so its index k is `source[k]`; the caller's, made once per source array)
   * it copies four bytes at a time.
   */
  append(id: number, source: Uint8Array, start: number, end: number, view?: DataView): void {
    if (id + 2 > this.starts.length)
      this.starts = this.memory.int32(this.starts, grownCapacity(this.starts.length, id + 2));
    const at = this.starts[id] ?? 0;
    const length = end - start;
    if (at + length > this.bytes.length) {
      // 2× while small, 4× from LARGE_ARRAY bytes: fewer copies of a large arena.
      const next = this.memory.make(
        Uint8Array,
        this.#fit > 0
          ? Math.max(this.#fit, at + length)
          : Math.max(4096, grownCapacity(this.bytes.length, at + length)),
      );
      next.set(this.bytes.subarray(0, at));
      this.memory.give(this.bytes.byteLength);
      this.bytes = next;
      this.view = new DataView(next.buffer);
    }
    const bytes = this.bytes;
    if (length > SHORT_COPY_BYTES) bytes.set(source.subarray(start, end), at);
    else if (view === undefined)
      for (let b = 0; b < length; b++) bytes[at + b] = source[start + b] ?? 0;
    else {
      const into = this.view;
      const from = start;
      let b = 0;
      for (; b + 16 <= length; b += 16) {
        into.setInt32(at + b, view.getInt32(from + b, true), true);
        into.setInt32(at + b + 4, view.getInt32(from + b + 4, true), true);
        into.setInt32(at + b + 8, view.getInt32(from + b + 8, true), true);
        into.setInt32(at + b + 12, view.getInt32(from + b + 12, true), true);
      }
      for (; b + 4 <= length; b += 4) into.setInt32(at + b, view.getInt32(from + b, true), true);
      for (; b < length; b++) bytes[at + b] = source[start + b] ?? 0;
    }
    this.starts[id + 1] = at + length;
  }
  /** Whether id `id`'s bytes equal `source[start … end)` (four at a time with `view`). */
  equals(id: number, source: Uint8Array, start: number, end: number, view?: DataView): boolean {
    const at = this.starts[id] ?? 0;
    const length = end - start;
    if ((this.starts[id + 1] ?? 0) - at !== length) return false;
    const bytes = this.bytes;
    let b = 0;
    if (view !== undefined) {
      const mine = this.view;
      const from = start;
      for (; b + 4 <= length; b += 4)
        if (mine.getInt32(at + b, true) !== view.getInt32(from + b, true)) return false;
    }
    for (; b < length; b++) if (bytes[at + b] !== source[start + b]) return false;
    return true;
  }
  /** Bytes of ids `from … from + count − 1` (or `ids[0 … count)`). */
  span(from: number, count: number, ids: Int32Array | null): number {
    if (ids === null) return (this.starts[from + count] ?? 0) - (this.starts[from] ?? 0);
    let total = 0;
    for (let k = 0; k < count; k++) {
      const id = ids[k] ?? 0;
      total += (this.starts[id + 1] ?? 0) - (this.starts[id] ?? 0);
    }
    return total;
  }
}

const EMPTY = new Uint8Array(0);
const EMPTY_VIEW = new DataView(EMPTY.buffer);

const SMALL_MAX = 8;
/** Synchronous scratch for low-cardinality flat varlen matching in ByteKeys (never live across yield). */
const SMALL_LEN = new Int32Array(SMALL_MAX);
const SMALL_START = new Int32Array(SMALL_MAX);
const SMALL_W0 = new Int32Array(SMALL_MAX);
const SMALL_W1 = new Int32Array(SMALL_MAX);
const SMALL_W2 = new Int32Array(SMALL_MAX);

class ByteKeys implements KeyColumn {
  lookup(key: Vector, row: number): number {
    if (!isValidSlot(key, row)) return this.#nullId;
    const [flat, index] = slotOf(key, row),
      data = flat.data;
    if (data.layout !== "varlen" && data.layout !== "fixed16") throw new TypeError("Byte lookup");
    const from = data.layout === "fixed16" ? 16 * index : (data.offsets[index] ?? 0);
    const to = data.layout === "fixed16" ? from + 16 : (data.offsets[index + 1] ?? 0);
    const view = this.#viewOf(data.bytes);
    const h = hashByteSlice(data.bytes, view, from, to);
    const tag = h >>> 24 || 1;
    const slotIds = this.#slotIds;
    const slotTags = this.#slotTags;
    const idHashes = this.#hashes;
    const mask = this.#slotMask;
    let slot = h & mask;
    for (;;) {
      const t = slotTags[slot] ?? 0;
      if (t === 0) return -1;
      if (t === tag) {
        const id = (slotIds[slot] ?? 0) - 1;
        if (idHashes[id] === h && this.#arena.equals(id, data.bytes, from, to, view)) return id;
      }
      slot = (slot + 1) & mask;
    }
  }

  growthBytes(key: Vector, rows: number, selection?: Selection | null, tight = false): number {
    if (key.form === "dictionary") {
      const sameId = this.#dictionaryId === key.dictionaryId;
      const dictLen = key.dictionary.length;
      const remainingEntries = sameId ? Math.max(0, dictLen - this.#translatedCount) : dictLen;
      const mayAddNull = this.#nullId < 0 && key.validity !== null ? 1 : 0;
      const extra = Math.min(rows, remainingEntries + mayAddNull);
      const transGrowth = arrayGrowth(this.#translation.length, dictLen, 4, true);
      if (extra === 0) return transGrowth;
      const groups = this.count + extra;
      const addedPayload = remainingEntries > 0 ? payloadBytes(key) : 0;
      return (
        arrayGrowth(this.#slotTags.length, 2 * groups, 5, true) +
        arrayGrowth(this.#hashes.length, groups, 4, true) +
        this.#arena.growthBytes(
          groups,
          (this.#arena.starts[this.count] ?? 0) + addedPayload,
          tight,
        ) +
        transGrowth
      );
    }
    const groups = this.count + rows;
    return (
      arrayGrowth(this.#slotTags.length, 2 * groups, 5, true) +
      arrayGrowth(this.#hashes.length, groups, 4, true) +
      this.#arena.growthBytes(
        groups,
        (this.#arena.starts[this.count] ?? 0) + payloadBytes(key, selection),
        tight,
      )
    );
  }

  /** Compact tag-guarded open addressing: 1B tag + 4B (id + 1), load factor ½. */
  #slotIds: Int32Array;
  #slotTags: Uint8Array;
  #slotMask = 255;
  readonly #arena: ByteArena;
  /** The last key bytes array seen, and a DataView over exactly its bytes (one per array). */
  #source: Uint8Array = EMPTY;
  #sourceView: DataView = EMPTY_VIEW;
  #hashes: Int32Array;
  count = 0;
  #nullId = -1;
  #dictionaryId = -1;
  #dictionaryLength = 0;
  #translatedCount = 0;
  #isIdentity = true;
  #emitDict: FlatVector | null = null;
  #emitDictId: number | null = null;
  #translation: Int32Array;
  constructor(readonly memory: Charged) {
    this.#translation = memory.make(Int32Array, 0);
    this.#slotIds = memory.make(Int32Array, 256);
    this.#slotTags = memory.make(Uint8Array, 256);
    this.#arena = new ByteArena(memory);
    this.#hashes = memory.make(Int32Array, 256);
  }
  #ensureHash(id: number): void {
    if (id < this.#hashes.length) return;
    let next = this.#hashes.length;
    while (next <= id) next *= 2;
    this.#hashes = this.memory.int32(this.#hashes, next);
  }
  #growSlots(): void {
    const size = 2 * this.#slotIds.length;
    const slotIds = this.memory.make(Int32Array, size);
    let slotTags: Uint8Array;
    try {
      slotTags = this.memory.make(Uint8Array, size);
    } catch (error) {
      this.memory.give(slotIds.byteLength);
      throw error;
    }
    this.memory.give(this.#slotIds.byteLength + this.#slotTags.byteLength);
    const mask = size - 1;
    const hashes = this.#hashes;
    const count = this.count;
    const nullId = this.#nullId;
    if (nullId < 0) {
      for (let id = 0; id < count; id++) {
        const h = hashes[id] ?? 0;
        const tag = h >>> 24 || 1;
        let s = h & mask;
        while (slotTags[s] !== 0) s = (s + 1) & mask;
        slotIds[s] = id + 1;
        slotTags[s] = tag;
      }
    } else {
      for (let id = 0; id < count; id++) {
        if (id === nullId) continue;
        const h = hashes[id] ?? 0;
        const tag = h >>> 24 || 1;
        let s = h & mask;
        while (slotTags[s] !== 0) s = (s + 1) & mask;
        slotIds[s] = id + 1;
        slotTags[s] = tag;
      }
    }
    this.#slotIds = slotIds;
    this.#slotTags = slotTags;
    this.#slotMask = mask;
  }
  #null(): number {
    if (this.#nullId < 0) {
      const id = this.count++;
      this.#ensureHash(id);
      this.#arena.append(id, EMPTY, 0, 0);
      this.#nullId = id;
    }
    return this.#nullId;
  }
  #viewOf(source: Uint8Array): DataView {
    if (source !== this.#source) {
      this.#source = source;
      this.#sourceView = new DataView(source.buffer, source.byteOffset, source.byteLength);
    }
    return this.#sourceView;
  }
  #id(source: Uint8Array, start: number, end: number): number {
    const view = this.#viewOf(source);
    return this.#intern(source, view, start, end);
  }
  #intern(source: Uint8Array, view: DataView, start: number, end: number): number {
    const length = end - start;
    const h =
      (length >= 16 && length <= 64
        ? xxHash32View(view, 0, start, end)
        : xxHash32(source, 0, start, end)) | 0;
    const tag = h >>> 24 || 1;
    const slotIds = this.#slotIds;
    const slotTags = this.#slotTags;
    const idHashes = this.#hashes;
    const mask = this.#slotMask;
    let s = h & mask;
    for (;;) {
      const t = slotTags[s] ?? 0;
      if (t === 0) break;
      if (t === tag) {
        const id = (slotIds[s] ?? 0) - 1;
        if (idHashes[id] === h && this.#arena.equals(id, source, start, end, view)) return id;
      }
      s = (s + 1) & mask;
    }
    const id = this.count++;
    this.#ensureHash(id);
    this.#hashes[id] = h;
    this.#arena.append(id, source, start, end, view);
    slotIds[s] = id + 1;
    slotTags[s] = tag;
    if (2 * this.count > mask + 1) this.#growSlots();
    return id;
  }
  /**
   * Low-cardinality flat varlen fast path: when `1 <= count <= 8` (no NULL key) and every existing
   * key fits in `<= 12` bytes, match directly against hoisted length + 1..3 int32 words with an
   * MRU last-match check, completely avoiding XXH32 hashing and hash-table probing. Returns the
   * first row index that missed (requiring normal insert), or `count` when every row matched.
   */
  #flatSmall(
    source: Uint8Array,
    view: DataView,
    offsets: Int32Array,
    from: number,
    count: number,
    ids: Int32Array,
  ): number {
    const nKeys = this.count;
    if (nKeys === 0 || nKeys > SMALL_MAX || this.#nullId >= 0) return from;
    const arena = this.#arena;
    const starts = arena.starts;
    const arenaBytes = arena.bytes;
    const arenaView = arena.view;
    for (let j = 0; j < nKeys; j++) {
      const s = starts[j] ?? 0;
      const e = starts[j + 1] ?? 0;
      const len = e - s;
      if (len > 12) return from;
      SMALL_LEN[j] = len;
      SMALL_START[j] = s;
      if (len >= 9) {
        SMALL_W0[j] = arenaView.getInt32(s, true);
        SMALL_W1[j] = arenaView.getInt32(s + 4, true);
        SMALL_W2[j] = arenaView.getInt32(e - 4, true);
      } else if (len >= 4) {
        SMALL_W0[j] = arenaView.getInt32(s, true);
        SMALL_W1[j] = arenaView.getInt32(e - 4, true);
      } else {
        SMALL_W0[j] = len > 0 ? (arenaBytes[s] ?? 0) : 0;
      }
    }
    if (nKeys === 2) {
      const l0 = SMALL_LEN[0] ?? 0;
      const l1 = SMALL_LEN[1] ?? 0;
      if (l0 >= 4 && l1 >= 4) {
        const a0 = SMALL_W0[0] ?? 0;
        const b0 = SMALL_W1[0] ?? 0;
        const c0 = SMALL_W2[0] ?? 0;
        const a1 = SMALL_W0[1] ?? 0;
        const b1 = SMALL_W1[1] ?? 0;
        const c1 = SMALL_W2[1] ?? 0;
        for (let row = from; row < count; row++) {
          const start = offsets[row] ?? 0;
          const end = offsets[row + 1] ?? 0;
          const len = end - start;
          if (len === l0 && view.getInt32(start, true) === a0) {
            if (len <= 8) {
              if (view.getInt32(end - 4, true) === b0) {
                ids[row] = 0;
                continue;
              }
            } else if (
              view.getInt32(start + 4, true) === b0 &&
              view.getInt32(end - 4, true) === c0
            ) {
              ids[row] = 0;
              continue;
            }
          }
          if (len === l1 && view.getInt32(start, true) === a1) {
            if (len <= 8) {
              if (view.getInt32(end - 4, true) === b1) {
                ids[row] = 1;
                continue;
              }
            } else if (
              view.getInt32(start + 4, true) === b1 &&
              view.getInt32(end - 4, true) === c1
            ) {
              ids[row] = 1;
              continue;
            }
          }
          return row;
        }
        return count;
      }
    }
    let last = 0;
    let lastLen = SMALL_LEN[0] ?? 0;
    let lastW0 = SMALL_W0[0] ?? 0;
    let lastW1 = SMALL_W1[0] ?? 0;
    let lastW2 = SMALL_W2[0] ?? 0;
    for (let row = from; row < count; row++) {
      const start = offsets[row] ?? 0;
      const end = offsets[row + 1] ?? 0;
      const len = end - start;
      if (len >= 4) {
        const w0 = view.getInt32(start, true);
        if (len <= 8) {
          const w1 = view.getInt32(end - 4, true);
          if (len === lastLen && w0 === lastW0 && w1 === lastW1) {
            ids[row] = last;
            continue;
          }
          let found = -1;
          for (let j = 0; j < nKeys; j++) {
            if (SMALL_LEN[j] === len && SMALL_W0[j] === w0 && SMALL_W1[j] === w1) {
              found = j;
              break;
            }
          }
          if (found < 0) return row;
          last = found;
          lastLen = len;
          lastW0 = w0;
          lastW1 = w1;
          ids[row] = found;
        } else if (len <= 12) {
          const w1 = view.getInt32(start + 4, true);
          const w2 = view.getInt32(end - 4, true);
          if (len === lastLen && w0 === lastW0 && w1 === lastW1 && w2 === lastW2) {
            ids[row] = last;
            continue;
          }
          let found = -1;
          for (let j = 0; j < nKeys; j++) {
            if (
              SMALL_LEN[j] === len &&
              SMALL_W0[j] === w0 &&
              SMALL_W1[j] === w1 &&
              SMALL_W2[j] === w2
            ) {
              found = j;
              break;
            }
          }
          if (found < 0) return row;
          last = found;
          lastLen = len;
          lastW0 = w0;
          lastW1 = w1;
          lastW2 = w2;
          ids[row] = found;
        } else {
          return row;
        }
      } else {
        let found = -1;
        const b0 = len > 0 ? (source[start] ?? 0) : 0;
        for (let j = 0; j < nKeys; j++) {
          if (SMALL_LEN[j] === len && SMALL_W0[j] === b0) {
            const aStart = SMALL_START[j] ?? 0;
            let eq = true;
            for (let b = 1; b < len; b++) {
              if (arenaBytes[aStart + b] !== source[start + b]) {
                eq = false;
                break;
              }
            }
            if (eq) {
              found = j;
              break;
            }
          }
        }
        if (found < 0) return row;
        ids[row] = found;
      }
    }
    return count;
  }

  /**
   * Dense non-null flat varlen hot path: monomorphic loop with hoisted locals, signed int32
   * DataView compare/copy, and unrolled 16-byte arena appends.
   */
  #flatDense(
    source: Uint8Array,
    view: DataView,
    offsets: Int32Array,
    from: number,
    count: number,
    ids: Int32Array,
  ): void {
    const arena = this.#arena;
    let slotIds = this.#slotIds;
    let slotTags = this.#slotTags;
    let mask = this.#slotMask;
    let slotLimit = (mask + 1) >>> 1;
    let idHashes = this.#hashes;
    let idCap = idHashes.length;
    let starts = arena.starts;
    let startsCap = starts.length;
    let arenaBytes = arena.bytes;
    let arenaView = arena.view;
    let arenaCap = arenaBytes.length;
    let countNow = this.count;
    for (let row = from; row < count; row++) {
      const start = offsets[row] ?? 0;
      const end = offsets[row + 1] ?? 0;
      const len = end - start;
      const h = hashByteSlice(source, view, start, end);
      const tag = h >>> 24 || 1;
      let s = h & mask;
      let found = -1;
      for (;;) {
        const t = slotTags[s] ?? 0;
        if (t === 0) break;
        if (t === tag) {
          const id = (slotIds[s] ?? 0) - 1;
          if (idHashes[id] === h) {
            const aStart = starts[id] ?? 0;
            if ((starts[id + 1] ?? 0) - aStart === len) {
              let eq = true;
              if (len >= 4) {
                if (len <= 8) {
                  eq =
                    arenaView.getInt32(aStart, true) === view.getInt32(start, true) &&
                    arenaView.getInt32(aStart + len - 4, true) === view.getInt32(end - 4, true);
                } else if (len <= 12) {
                  eq =
                    arenaView.getInt32(aStart, true) === view.getInt32(start, true) &&
                    arenaView.getInt32(aStart + 4, true) === view.getInt32(start + 4, true) &&
                    arenaView.getInt32(aStart + len - 4, true) === view.getInt32(end - 4, true);
                } else if (len <= 16) {
                  eq =
                    arenaView.getInt32(aStart, true) === view.getInt32(start, true) &&
                    arenaView.getInt32(aStart + 4, true) === view.getInt32(start + 4, true) &&
                    arenaView.getInt32(aStart + 8, true) === view.getInt32(start + 8, true) &&
                    arenaView.getInt32(aStart + len - 4, true) === view.getInt32(end - 4, true);
                } else {
                  let b = 0;
                  for (; b + 4 <= len; b += 4) {
                    if (arenaView.getInt32(aStart + b, true) !== view.getInt32(start + b, true)) {
                      eq = false;
                      break;
                    }
                  }
                  if (eq) {
                    for (; b < len; b++) {
                      if (arenaBytes[aStart + b] !== source[start + b]) {
                        eq = false;
                        break;
                      }
                    }
                  }
                }
              } else {
                for (let b = 0; b < len; b++) {
                  if (arenaBytes[aStart + b] !== source[start + b]) {
                    eq = false;
                    break;
                  }
                }
              }
              if (eq) {
                found = id;
                break;
              }
            }
          }
        }
        s = (s + 1) & mask;
      }
      if (found >= 0) {
        ids[row] = found;
        continue;
      }
      const id = countNow++;
      if (id >= idCap) {
        this.count = countNow;
        this.#ensureHash(id);
        idHashes = this.#hashes;
        idCap = idHashes.length;
      }
      idHashes[id] = h;
      const at = starts[id] ?? 0;
      if (id + 2 <= startsCap && at + len <= arenaCap && len <= 64) {
        let b = 0;
        for (; b + 16 <= len; b += 16) {
          arenaView.setInt32(at + b, view.getInt32(start + b, true), true);
          arenaView.setInt32(at + b + 4, view.getInt32(start + b + 4, true), true);
          arenaView.setInt32(at + b + 8, view.getInt32(start + b + 8, true), true);
          arenaView.setInt32(at + b + 12, view.getInt32(start + b + 12, true), true);
        }
        for (; b + 4 <= len; b += 4)
          arenaView.setInt32(at + b, view.getInt32(start + b, true), true);
        for (; b < len; b++) arenaBytes[at + b] = source[start + b] ?? 0;
        starts[id + 1] = at + len;
      } else {
        this.count = countNow;
        arena.append(id, source, start, end, view);
        starts = arena.starts;
        startsCap = starts.length;
        arenaBytes = arena.bytes;
        arenaView = arena.view;
        arenaCap = arenaBytes.length;
      }
      slotIds[s] = id + 1;
      slotTags[s] = tag;
      if (countNow > slotLimit) {
        this.count = countNow;
        this.#growSlots();
        slotIds = this.#slotIds;
        slotTags = this.#slotTags;
        mask = this.#slotMask;
        slotLimit = (mask + 1) >>> 1;
      }
      ids[row] = id;
    }
    this.count = countNow;
  }

  /**
   * Flat varlen input: inlines tag-guarded open-addressed probe and fast little-endian append
   * with hoisted views. Storage grows on each new key exactly as `#intern`, so batch peaks match.
   */
  #flat(
    source: Uint8Array,
    offsets: Int32Array,
    validity: Uint32Array | null,
    length: number,
    selection: Selection | null,
    ids: Int32Array,
  ): void {
    const count = selection === null ? length : selection.count;
    if (count === 0) return;
    const view = this.#viewOf(source);
    if (selection === null && validity === null) {
      let startK = 0;
      const initialCount = this.count;
      if (initialCount > 0 && initialCount <= SMALL_MAX) {
        startK = this.#flatSmall(source, view, offsets, 0, count, ids);
        if (startK >= count) return;
      } else if (initialCount === 0 && count > 32) {
        this.#flatDense(source, view, offsets, 0, 32, ids);
        if (this.count > 0 && this.count <= SMALL_MAX && this.#nullId < 0) {
          startK = this.#flatSmall(source, view, offsets, 32, count, ids);
          if (startK >= count) return;
        } else {
          startK = 32;
        }
      }
      this.#flatDense(source, view, offsets, startK, count, ids);
      return;
    }
    const dense = selection === null;
    const rows = selection === null ? IDENTITY : selection.rows;
    const arena = this.#arena;
    let slotIds = this.#slotIds;
    let slotTags = this.#slotTags;
    let mask = this.#slotMask;
    let slotLimit = (mask + 1) >>> 1;
    let idHashes = this.#hashes;
    let idCap = idHashes.length;
    let starts = arena.starts;
    let startsCap = starts.length;
    let arenaBytes = arena.bytes;
    let arenaView = arena.view;
    let arenaCap = arenaBytes.length;
    for (let k = 0; k < count; k++) {
      const row = dense ? k : (rows[k] ?? 0);
      if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
        ids[row] = this.#null();
        idHashes = this.#hashes;
        idCap = idHashes.length;
        starts = arena.starts;
        startsCap = starts.length;
        arenaBytes = arena.bytes;
        arenaView = arena.view;
        arenaCap = arenaBytes.length;
        continue;
      }
      const start = offsets[row] ?? 0;
      const end = offsets[row + 1] ?? 0;
      const len = end - start;
      const h = hashByteSlice(source, view, start, end);
      const tag = h >>> 24 || 1;
      let s = h & mask;
      let found = -1;
      for (;;) {
        const t = slotTags[s] ?? 0;
        if (t === 0) break;
        if (t === tag) {
          const id = (slotIds[s] ?? 0) - 1;
          if (idHashes[id] === h) {
            const aStart = starts[id] ?? 0;
            if ((starts[id + 1] ?? 0) - aStart === len) {
              let eq = true;
              if (len >= 4) {
                let b = 0;
                for (; b + 4 <= len; b += 4) {
                  if (arenaView.getInt32(aStart + b, true) !== view.getInt32(start + b, true)) {
                    eq = false;
                    break;
                  }
                }
                if (eq) {
                  for (; b < len; b++) {
                    if (arenaBytes[aStart + b] !== source[start + b]) {
                      eq = false;
                      break;
                    }
                  }
                }
              } else {
                for (let b = 0; b < len; b++) {
                  if (arenaBytes[aStart + b] !== source[start + b]) {
                    eq = false;
                    break;
                  }
                }
              }
              if (eq) {
                found = id;
                break;
              }
            }
          }
        }
        s = (s + 1) & mask;
      }
      if (found >= 0) {
        ids[row] = found;
        continue;
      }
      const id = this.count++;
      if (id >= idCap) {
        this.#ensureHash(id);
        idHashes = this.#hashes;
        idCap = idHashes.length;
      }
      idHashes[id] = h;
      const at = starts[id] ?? 0;
      if (id + 2 <= startsCap && at + len <= arenaCap && len <= 64) {
        let b = 0;
        for (; b + 4 <= len; b += 4)
          arenaView.setInt32(at + b, view.getInt32(start + b, true), true);
        for (; b < len; b++) arenaBytes[at + b] = source[start + b] ?? 0;
        starts[id + 1] = at + len;
      } else {
        arena.append(id, source, start, end, view);
        starts = arena.starts;
        startsCap = starts.length;
        arenaBytes = arena.bytes;
        arenaView = arena.view;
        arenaCap = arenaBytes.length;
      }
      slotIds[s] = id + 1;
      slotTags[s] = tag;
      if (this.count > slotLimit) {
        this.#growSlots();
        slotIds = this.#slotIds;
        slotTags = this.#slotTags;
        mask = this.#slotMask;
        slotLimit = (mask + 1) >>> 1;
      }
      ids[row] = id;
    }
  }
  #slotId(data: VectorData, slot: number): number {
    if (data.layout === "varlen")
      return this.#id(data.bytes, data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
    if (data.layout === "fixed16") return this.#id(data.bytes, slot * 16, slot * 16 + 16);
    throw new TypeError(`byte group keys over ${data.layout}`);
  }
  #dictionary(key: Extract<Vector, { form: "dictionary" }>): Int32Array {
    if (this.#dictionaryId !== key.dictionaryId) {
      this.#dictionaryId = key.dictionaryId;
      this.#dictionaryLength = 0;
      this.#translatedCount = 0;
      this.#isIdentity = true;
    }
    const length = key.dictionary.length;
    if (this.#translation.length < length)
      this.#translation = this.memory.int32(
        this.#translation,
        Math.max(length, 2 * this.#translation.length),
      );
    // Entry prefixes may grow under one identity. Capacity alone is insufficient:
    // spare cells can still contain translations from a previous dictionary.
    if (length > this.#dictionaryLength) this.#translation.fill(-1, this.#dictionaryLength, length);
    this.#dictionaryLength = length;
    return this.#translation;
  }
  /** True when the last dictionary's translated codes all satisfy `translation[code] === code`. */
  get dictionaryIsIdentity(): boolean {
    return this.#isIdentity && this.#translatedCount > 0;
  }
  /** True when every entry in the current dictionary has been translated to its own code. */
  get dictionaryIsFullIdentity(): boolean {
    return (
      this.#isIdentity &&
      this.#dictionaryLength > 0 &&
      this.#translatedCount === this.#dictionaryLength
    );
  }
  /** Prepares and returns the translation buffer for `key` without scanning the batch. */
  prepareDictionary(key: Extract<Vector, { form: "dictionary" }>): Int32Array {
    return this.#dictionary(key);
  }
  /** Upper bound on how many new canonical IDs `key` can still produce from untranslated codes. */
  get dictionaryUntranslated(): number {
    return this.#dictionaryLength - this.#translatedCount;
  }
  /** Lazily interns a single untranslated dictionary code, preserving borrowed-byte cleanup. */
  translateCode(data: VectorData, code: number): number {
    try {
      const id = this.#slotId(data, code);
      this.#translation[code] = id;
      if (id !== code) this.#isIdentity = false;
      this.#translatedCount++;
      return id;
    } finally {
      this.#source = EMPTY;
      this.#sourceView = EMPTY_VIEW;
    }
  }
  /** Intern selected dictionary entries, without materializing a row-ID vector.
   * Never inspect unused entries: their bytes need not belong to this query. */
  dictionaryIds(
    key: Extract<Vector, { form: "dictionary" }>,
    length: number,
    selection: Selection | null,
  ): Int32Array {
    const translation = this.#dictionary(key);
    if (this.#translatedCount === this.#dictionaryLength && this.#dictionaryLength > 0)
      return translation;
    try {
      const codes = key.codes;
      const data = key.dictionary.data;
      const dictLen = this.#dictionaryLength;
      let translated = this.#translatedCount;
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (selection === null) {
        for (let i = 0; i < length; i++) {
          const code = codes[i] as number;
          if ((translation[code] as number) < 0) {
            const id = this.#slotId(data, code);
            translation[code] = id;
            if (id !== code) this.#isIdentity = false;
            if (++translated === dictLen) break;
          }
        }
      } else {
        const rows = selection.rows,
          count = selection.count;
        for (let k = 0; k < count; k++) {
          const code = codes[rows[k] as number] as number;
          if ((translation[code] as number) < 0) {
            const id = this.#slotId(data, code);
            translation[code] = id;
            if (id !== code) this.#isIdentity = false;
            if (++translated === dictLen) break;
          }
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
      this.#translatedCount = translated;
      return translation;
    } finally {
      this.#source = EMPTY;
      this.#sourceView = EMPTY_VIEW;
    }
  }
  assign(key: Vector, length: number, selection: Selection | null, ids: Int32Array): void {
    try {
      this.#assign(key, length, selection, ids);
    } finally {
      // Nothing of the batch outlives the call (its bytes are borrowed).
      this.#source = EMPTY;
      this.#sourceView = EMPTY_VIEW;
    }
  }
  #assign(key: Vector, length: number, selection: Selection | null, ids: Int32Array): void {
    const rows = selection === null ? IDENTITY : selection.rows;
    const count = selection === null ? length : selection.count;
    if (key.form === "dictionary") {
      // Each dictionary entry is looked up once per dictionary; rows map codes.
      const translation = this.#dictionary(key);
      const codes = key.codes;
      const validity = key.validity;
      const data = key.dictionary.data;
      if (selection === null && validity === null) {
        const dictLen = this.#dictionaryLength;
        let i = 0;
        if (this.#translatedCount < dictLen || dictLen === 0) {
          for (; i < length; i++) {
            const code = codes[i] ?? 0;
            let id = translation[code] ?? -1;
            if (id < 0) {
              id = this.#slotId(data, code);
              translation[code] = id;
              if (id !== code) this.#isIdentity = false;
              ids[i] = id;
              if (++this.#translatedCount === dictLen) {
                i++;
                break;
              }
              continue;
            }
            ids[i] = id;
          }
        }
        if (i < length) {
          if (this.#isIdentity) {
            if (i === 0 && codes.length === length) ids.set(codes);
            else {
              for (; i + 3 < length; i += 4) {
                ids[i] = codes[i] ?? 0;
                ids[i + 1] = codes[i + 1] ?? 0;
                ids[i + 2] = codes[i + 2] ?? 0;
                ids[i + 3] = codes[i + 3] ?? 0;
              }
              for (; i < length; i++) ids[i] = codes[i] ?? 0;
            }
          } else {
            for (; i + 3 < length; i += 4) {
              ids[i] = translation[codes[i] ?? 0] ?? 0;
              ids[i + 1] = translation[codes[i + 1] ?? 0] ?? 0;
              ids[i + 2] = translation[codes[i + 2] ?? 0] ?? 0;
              ids[i + 3] = translation[codes[i + 3] ?? 0] ?? 0;
            }
            for (; i < length; i++) ids[i] = translation[codes[i] ?? 0] ?? 0;
          }
        }
        return;
      }
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        if (validity !== null && ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
          ids[i] = this.#null();
          continue;
        }
        const code = codes[i] ?? 0;
        let id = translation[code] ?? -1;
        if (id < 0) {
          id = this.#slotId(data, code);
          translation[code] = id;
          if (id !== code) this.#isIdentity = false;
          this.#translatedCount++;
        }
        ids[i] = id;
      }
      return;
    }
    const data = flatOf(key).data;
    if (key.form === "flat" && data.layout === "varlen") {
      this.#flat(data.bytes, data.offsets, key.validity, length, selection, ids);
      return;
    }
    const constant = key.form === "constant";
    const validity = constant ? key.value.validity : key.validity;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      const slot = constant ? 0 : i;
      if (validity !== null && ((validity[slot >>> 5] ?? 0) & (1 << (slot & 31))) === 0) {
        ids[i] = this.#null();
        continue;
      }
      ids[i] = this.#slotId(data, slot);
    }
  }
  outputBytes(type: PhysicalType, from: number, count: number, ids: Int32Array | null): number {
    if (layoutOf(type) === "fixed16") return validityBytes(count) + 16 * count;
    return validityBytes(count) + this.#arena.span(from, count, ids) + 4 * (count + 1);
  }
  outputVectorBytes(
    type: PhysicalType,
    from: number,
    count: number,
    ids: Int32Array | null,
  ): number {
    if (
      ids !== null &&
      layoutOf(type) === "varlen" &&
      this.count > 0 &&
      this.count <= 16_384 &&
      (this.#arena.starts[this.count] ?? 0) <= 65_536 &&
      this.count * 2 <= count
    )
      return this.#nullId < 0 ? 0 : validityBytes(count);
    return this.outputBytes(type, from, count, ids);
  }
  emitVector(type: PhysicalType, from: number, count: number, ids: Int32Array | null): Vector {
    if (
      ids !== null &&
      layoutOf(type) === "varlen" &&
      this.count > 0 &&
      this.count <= 16_384 &&
      (this.#arena.starts[this.count] ?? 0) <= 65_536 &&
      this.count * 2 <= count
    ) {
      if (this.#emitDict === null || this.#emitDictId === null) {
        const arena = this.#arena;
        this.#emitDictId = newDictionaryId();
        this.#emitDict = {
          form: "flat",
          type,
          length: this.count,
          validity: null,
          data: {
            layout: "varlen",
            bytes: arena.bytes.subarray(0, arena.starts[this.count] ?? 0),
            offsets: arena.starts.subarray(0, this.count + 1),
          },
        };
      }
      const validity = validityFromNull(this.#nullId, ids, from, count);
      return {
        form: "dictionary",
        type,
        length: count,
        validity,
        dictionary: this.#emitDict,
        dictionaryId: this.#emitDictId,
        codes: ids,
      };
    }
    return this.emit(type, from, count, ids);
  }
  emit(type: PhysicalType, from: number, count: number, ids: Int32Array | null): FlatVector {
    const validity = validityFromNull(this.#nullId, ids, from, count);
    const arena = this.#arena;
    const at = (k: number) => (ids === null ? from + k : (ids[k] ?? 0));
    if (layoutOf(type) === "fixed16") {
      const bytes = new Uint8Array(16 * count);
      for (let k = 0; k < count; k++) {
        const id = at(k);
        if (id !== this.#nullId)
          bytes.set(arena.bytes.subarray(arena.starts[id] ?? 0, arena.starts[id + 1] ?? 0), 16 * k);
      }
      return { form: "flat", type, length: count, validity, data: { layout: "fixed16", bytes } };
    }
    const bytes = new Uint8Array(arena.span(from, count, ids));
    const offsets = new Int32Array(count + 1);
    const src = arena.bytes;
    const starts = arena.starts;
    let o = 0;
    for (let k = 0; k < count; k++) {
      const id = ids === null ? from + k : (ids[k] ?? 0);
      const start = starts[id] ?? 0;
      const end = starts[id + 1] ?? 0;
      const len = end - start;
      if (len <= 32) {
        for (let b = 0; b < len; b++) bytes[o + b] = src[start + b] ?? 0;
      } else {
        bytes.set(src.subarray(start, end), o);
      }
      o += len;
      offsets[k + 1] = o;
    }
    return {
      form: "flat",
      type,
      length: count,
      validity,
      data: { layout: "varlen", bytes, offsets },
    };
  }
  rankColumn(): RankColumn {
    const arena = this.#arena;
    return {
      kind: "bytes",
      compare: (a: number, b: number) =>
        compareBytes(
          arena.bytes,
          arena.starts[a] ?? 0,
          arena.starts[a + 1] ?? 0,
          arena.bytes,
          arena.starts[b] ?? 0,
          arena.starts[b + 1] ?? 0,
        ),
      nullId: this.#nullId,
    };
  }
  close(): void {
    // Memory belongs to the owning table's Charged.
  }
}

/** Decimal, interval, JSON, array keys: equality-key bytes, first values kept for output. */
class EncodedKeys implements KeyColumn {
  lookup(key: Vector, row: number, encode: (key: Vector, row: number) => Uint8Array): number {
    const bytes = encode(key, row),
      h = xxHash32(bytes) | 0,
      slots = this.#slots;
    let slot = h & slots.mask;
    for (;;) {
      const id = (slots.ids[slot] ?? 0) - 1;
      if (id < 0) return -1;
      if (slots.hashes[slot] === h && this.#arena.equals(id, bytes, 0, bytes.length)) return id;
      slot = (slot + 1) & slots.mask;
    }
  }

  growthBytes(key: Vector, rows: number, selection?: Selection | null, tight = false): number {
    const groups = this.count + rows,
      payload = payloadBytes(key, selection),
      encoded = 64 * (payload + rows * 16);
    return (
      this.#slots.growthBytes(groups) +
      this.#idColumns.growthBytes(groups) +
      this.#arena.growthBytes(groups, (this.#arena.starts[this.count] ?? 0) + encoded, tight) +
      this.#values.growthBytes(groups, payload) +
      arrayGrowth(this.#batch.writer.bytes.length, encoded, 1, true) +
      arrayGrowth(this.#batch.offsets.length, rows + 1, 4, true)
    );
  }

  readonly #slots: Slots;
  readonly #arena: ByteArena;
  readonly #values: GroupValues;
  readonly #batch: KeyBatch;
  readonly #idColumns: IdColumns;
  count = 0;
  constructor(
    type: PhysicalType,
    readonly memory: Charged,
  ) {
    this.#slots = new Slots(memory);
    this.#arena = new ByteArena(memory);
    this.#idColumns = new IdColumns(memory);
    this.#values = new GroupValues(type, memory.charge);
    this.#batch = new KeyBatch(memory.charge);
  }
  assign(key: Vector, length: number, selection: Selection | null, ids: Int32Array): void {
    const rows = selection === null ? IDENTITY : selection.rows;
    const count = selection === null ? length : selection.count;
    const columns = [{ vector: key, direction: "asc" as const, nulls: "last" as const }];
    let from = 0;
    while (from < count) {
      const result = encodeKeyBatch("equality", columns, { length, selection }, this.#batch, from);
      if (!result.done && result.encoded === 0)
        throw noRoom("aggregate", result.requiredBytes, "a group's key");
      const writerBytes = this.#batch.writer.bytes;
      const writerOffsets = this.#batch.offsets;
      const view = new DataView(writerBytes.buffer, writerBytes.byteOffset, writerBytes.byteLength);
      for (let k = 0; k < result.encoded; k++) {
        const row = rows[from + k] ?? 0;
        ids[row] = this.#id(
          writerBytes,
          view,
          writerOffsets[k] ?? 0,
          writerOffsets[k + 1] ?? 0,
          key,
          row,
        );
      }
      from += result.encoded;
    }
  }
  #id(
    bytes: Uint8Array,
    view: DataView,
    start: number,
    end: number,
    key: Vector,
    row: number,
  ): number {
    const h = xxHash32View(view, 0, start, end) | 0;
    const slots = this.#slots;
    let s = h & slots.mask;
    for (;;) {
      const entry = slots.ids[s] ?? 0;
      if (entry === 0) break;
      if (slots.hashes[s] === h && this.#arena.equals(entry - 1, bytes, start, end, view))
        return entry - 1;
      s = (s + 1) & slots.mask;
    }
    const id = this.count++;
    this.#idColumns.ensure(id);
    this.#idColumns.hashes[id] = h;
    this.#arena.append(id, bytes, start, end, view);
    this.#values.append(key, row);
    slots.ids[s] = id + 1;
    slots.hashes[s] = h;
    if (slots.full(this.count)) slots.grow(this.#idColumns.hashes, this.count, null);
    return id;
  }
  outputBytes(_type: PhysicalType, from: number, count: number, ids: Int32Array | null): number {
    return this.#values.outputBytes(ids, from, count);
  }
  emit(_type: PhysicalType, from: number, count: number, ids: Int32Array | null): FlatVector {
    return this.#values.emitAt(ids, from, count);
  }
  close(): void {
    this.#values.close();
    this.#batch.close();
  }
}

function keyColumnFor(type: PhysicalType, memory: Charged): KeyColumn {
  const layout = layoutOf(type);
  if (layout === "i32") return new Int32Keys(memory);
  if (layout === "int64") return new Int64Keys(memory);
  if (layout === "bool" || layout === "f32" || layout === "f64") return new NumberKeys(memory);
  if (
    (layout === "varlen" || layout === "fixed16") &&
    type.kind !== "json" &&
    type.kind !== "array"
  )
    return new ByteKeys(memory);
  return new EncodedKeys(type, memory);
}

/** One row of a fixed-width key in every form a key column sizes itself by. */
function oneRowKeys(type: PhysicalType): Vector[] {
  const layout = layoutOf(type);
  const flat = (data: VectorData): FlatVector => ({
    form: "flat",
    type,
    length: 1,
    validity: null,
    data,
  });
  const values: FlatVector[] = [];
  if (layout === "bool") values.push(flat({ layout, values: new Uint8Array(1) }));
  else if (layout === "i32") values.push(flat({ layout, values: new Int32Array(1) }));
  else if (layout === "f32") values.push(flat({ layout, values: new Float32Array(1) }));
  else if (layout === "f64") values.push(flat({ layout, values: new Float64Array(1) }));
  else if (layout === "fixed16") values.push(flat({ layout, bytes: new Uint8Array(16) }));
  else if (layout === "int64")
    values.push(
      flat({ layout, values: { repr: "safe", values: new Float64Array(1) } }),
      flat({ layout, values: { repr: "int64", values: new BigInt64Array(1) } }),
    );
  else throw new TypeError(`A ${type.kind} key has no fixed width`);
  return values.flatMap((value) => [value, { form: "constant", type, length: 1, value }]);
}

/** Most slots of the direct-mapped composite table (2^16 group-id slots, 256 KiB). */
const DIRECT_BITS = 16;

/**
 * Group ids over the tuple of per-column value ids (several keys), in one of two modes:
 * - **Direct-mapped** while every column's value count, rounded up to a power of two, multiplies
 *   to at most 2^DIRECT_BITS: a group's slot is its value ids bit-packed (column c shifted by the
 *   bits of the columns before it), so a row costs one table read and no hash. Low-cardinality
 *   dimensions (dictionary-encoded text, small integers) stay here. A column whose value count
 *   passes its radix widens it and the table is rebuilt from the groups' ids; past 2^DIRECT_BITS
 *   slots the table switches to hashing for good.
 * - **Hashed**: open addressing over a hash of the tuple; the hash is computed column by column
 *   into a per-batch vector (one tight loop per column), then each row probes.
 */
class TupleKeys {
  lookup(ids: readonly Int32Array[], row: number): number {
    if (this.#primary !== null) {
      const pv = ids[this.#primaryCol]?.[row] ?? -1;
      if (pv < 0 || pv >= this.#primary.length) return -1;
      const g = (this.#primary[pv] ?? 0) - 1;
      if (g < 0) return -1;
      for (let c = 0; c < this.width; c++) if (this.columnIds[c]?.[g] !== ids[c]?.[row]) return -1;
      return g;
    }
    let h = 0x2545f491,
      slot = 0,
      shift = 0;
    for (let c = 0; c < this.width; c++) {
      const id = ids[c]?.[row] ?? -1;
      if (id < 0) return -1;
      h = Math.imul(h ^ id, 0x9e3779b1) + c;
      slot |= id << shift;
      shift += this.#bits[c] ?? 0;
    }
    if (this.#direct !== null) return (this.#direct[slot] ?? 0) - 1;
    h = finalize(h);
    const slots = this.#slots;
    if (slots === null) return -1;
    slot = h & slots.mask;
    for (;;) {
      const id = (slots.ids[slot] ?? 0) - 1;
      if (id < 0) return -1;
      if (slots.hashes[slot] === h) {
        let same = true;
        for (let c = 0; c < this.width; c++)
          if (this.columnIds[c]?.[id] !== ids[c]?.[row]) {
            same = false;
            break;
          }
        if (same) return id;
      }
      slot = (slot + 1) & slots.mask;
    }
  }

  growthBytes(rows: number): number {
    const groups = this.count + rows;
    const primaryGrowth =
      this.#primary === null
        ? 0
        : arrayGrowth(this.#primary.length, Math.max(INIT_SLOTS, 2 * groups), 4, true);
    return (
      arrayGrowth(this.#hashes.length, groups, 4) +
      this.columnIds.reduce((n, ids) => n + arrayGrowth(ids.length, groups, 4), 0) +
      primaryGrowth +
      (this.#slots === null
        ? arrayGrowth(0, Math.max(INIT_SLOTS, 2 * groups), 8, true)
        : this.#slots.growthBytes(groups)) +
      (this.#direct === null ? 0 : 2 * (1 << DIRECT_BITS) * 4)
    );
  }

  #slots: Slots | null = null;
  /** Per key column: the value id of each group. */
  readonly columnIds: Int32Array[];
  #hashes: Int32Array;
  count = 0;
  /** Direct mode: bits per column, and the slot → group id + 1 table; null once past DIRECT_BITS. */
  #bits: number[];
  #direct: Int32Array | null;
  /**
   * Primary-column direct index (when past DIRECT_BITS and each value of `#primaryCol` has mapped
   * to at most one group so far — e.g. grouping by a key + functionally-determined attributes).
   * Falls back seamlessly to `#slots` hash mode on the first collision.
   */
  #primary: Int32Array | null = null;
  #primaryCol = -1;
  /** Per batch row: the direct slot, or the running hash. */
  readonly #rowKeys: Int32Array;
  constructor(
    readonly width: number,
    readonly memory: Charged,
    capacity: number,
  ) {
    this.#hashes = memory.make(Int32Array, INIT_SLOTS);
    this.columnIds = [];
    for (let c = 0; c < width; c++) this.columnIds.push(memory.make(Int32Array, INIT_SLOTS));
    this.#rowKeys = memory.make(Int32Array, capacity);
    this.#bits = Array.from({ length: width }, () => 0);
    this.#direct = memory.make(Int32Array, 1);
  }

  /** Whether the composite keys are still direct-mapped (tests, benches). */
  get direct(): boolean {
    return this.#direct !== null;
  }
  get primaryCol(): number {
    return this.#primary !== null ? this.#primaryCol : -1;
  }

  /** Migrates all existing groups from `#direct` or `#primary` into `#slots` open-addressed hashing. */
  #toHash(): void {
    if (this.#direct !== null) {
      this.memory.give(this.#direct.byteLength);
      this.#direct = null;
    }
    if (this.#primary !== null) {
      this.memory.give(this.#primary.byteLength);
      this.#primary = null;
      this.#primaryCol = -1;
    }
    let initSize = INIT_SLOTS;
    while (initSize < 2 * Math.max(1, this.count)) initSize *= 2;
    const slots = (this.#slots = new Slots(this.memory, initSize));
    for (let g = 0; g < this.count; g++) {
      const h = this.#hashOfGroup(g);
      this.#hashes[g] = h;
      let s = h & slots.mask;
      while (slots.ids[s] !== 0) s = (s + 1) & slots.mask;
      slots.ids[s] = g + 1;
      slots.hashes[s] = h;
      if (slots.full(g + 1)) slots.grow(this.#hashes, g + 1, null);
      // The table never passes half full (so every probe ends at an empty slot).
      if (slots.full(g + 1))
        throw new Error("TupleKeys: the slot table is more than half full while migrating");
    }
  }

  /** Widens the direct table's radices for `counts`, rebuilding it, or switches to primary/hashing. */
  #fit(counts: readonly number[]): boolean {
    let changed = false;
    for (let c = 0; c < this.width; c++) {
      let bits = this.#bits[c] ?? 0;
      while ((counts[c] ?? 0) > 1 << bits) bits += 1;
      if (bits !== this.#bits[c]) {
        this.#bits[c] = bits;
        changed = true;
      }
    }
    if (!changed) return this.#direct !== null;
    const total = this.#bits.reduce((a, b) => a + b, 0);
    const old = this.#direct;
    if (total > DIRECT_BITS) {
      // Try primary-column direct index on the highest-cardinality column when width >= 2
      // and its existing values are 1-to-1 with groups; otherwise fall back straight to hashing.
      if (this.width >= 2) {
        let bestCol = 0;
        let bestCount = counts[0] ?? 0;
        for (let c = 1; c < this.width; c++) {
          const n = counts[c] ?? 0;
          if (n > bestCount) {
            bestCount = n;
            bestCol = c;
          }
        }
        if (bestCount > 0 && bestCount >= this.count) {
          let cap = INIT_SLOTS;
          while (cap < bestCount) cap *= 2;
          const primary = this.memory.make(Int32Array, cap);
          const col = this.columnIds[bestCol];
          let unique = col !== undefined;
          if (unique && col !== undefined) {
            for (let g = 0; g < this.count; g++) {
              const v = col[g] ?? 0;
              if (v < 0 || v >= cap || primary[v] !== 0) {
                unique = false;
                break;
              }
              primary[v] = g + 1;
            }
          }
          if (unique) {
            if (old !== null) this.memory.give(old.byteLength);
            this.#direct = null;
            this.#primary = primary;
            this.#primaryCol = bestCol;
            return false;
          }
          this.memory.give(primary.byteLength);
        }
      }
      this.#toHash();
      return false;
    }
    const table = this.memory.make(Int32Array, 1 << total);
    if (old !== null) this.memory.give(old.byteLength);
    for (let g = 0; g < this.count; g++) table[this.#slotOfGroup(g)] = g + 1;
    this.#direct = table;
    return true;
  }

  #slotOfGroup(g: number): number {
    let slot = 0;
    let shift = 0;
    for (let c = 0; c < this.width; c++) {
      slot |= (this.columnIds[c]?.[g] ?? 0) << shift;
      shift += this.#bits[c] ?? 0;
    }
    return slot;
  }

  #hashOfGroup(g: number): number {
    let h = 0x2545f491;
    for (let c = 0; c < this.width; c++)
      h = Math.imul(h ^ (this.columnIds[c]?.[g] ?? 0), 0x9e3779b1) + c;
    return finalize(h);
  }

  #reserveGroup(h: number): number {
    const g = this.count++;
    if (g >= this.#hashes.length) {
      const size = 2 * this.#hashes.length;
      this.#hashes = this.memory.int32(this.#hashes, size);
      this.columnIds.forEach((column, c) => {
        this.columnIds[c] = this.memory.int32(column, size);
      });
    }
    this.#hashes[g] = h;
    return g;
  }

  #newGroup(ids: readonly Int32Array[], i: number, h: number): number {
    const g = this.#reserveGroup(h);
    for (let c = 0; c < this.width; c++) {
      const column = this.columnIds[c];
      if (column !== undefined) column[g] = ids[c]?.[i] ?? 0;
    }
    return g;
  }

  /**
   * Read-only fused probe for 2-key `(dict, direct-f64)` or `(direct-f64, dict)` when both the
   * numeric key column and the tuple table are already direct-mapped. Avoids writing/reading the
   * intermediate per-column ID buffer on hit batches; returns `false` without mutating any state
   * on the first unseen/out-of-range row so the caller falls back cleanly to the standard path.
   */
  probeDictAndDirectF64(
    dictMap: Int32Array,
    codes: Int32Array,
    dictFullIdentity: boolean,
    numDirect: Int32Array,
    numBase: number,
    numValues: Float64Array,
    dictFirst: boolean,
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
  ): boolean {
    const direct = this.#direct;
    if (direct === null) return false;
    const shift1 = this.#bits[0] ?? 0;
    const span = numDirect.length;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (rows === IDENTITY) {
      if (dictFirst) {
        if (dictFullIdentity) {
          for (let row = 0; row < count; row++) {
            const v = numValues[row] as number;
            const iv = v | 0;
            if (iv !== v) return false;
            const nSlot = iv - numBase;
            if (nSlot >>> 0 >= span) return false;
            const y1 = numDirect[nSlot] as number;
            if (y1 === 0) return false;
            const g1 = direct[(codes[row] as number) | ((y1 - 1) << shift1)] as number;
            if (g1 === 0) return false;
            gids[row] = g1 - 1;
          }
        } else {
          for (let row = 0; row < count; row++) {
            const x = dictMap[codes[row] as number] as number;
            if (x < 0) return false;
            const v = numValues[row] as number;
            const iv = v | 0;
            if (iv !== v) return false;
            const nSlot = iv - numBase;
            if (nSlot >>> 0 >= span) return false;
            const y1 = numDirect[nSlot] as number;
            if (y1 === 0) return false;
            const g1 = direct[x | ((y1 - 1) << shift1)] as number;
            if (g1 === 0) return false;
            gids[row] = g1 - 1;
          }
        }
      } else if (dictFullIdentity) {
        for (let row = 0; row < count; row++) {
          const v = numValues[row] as number;
          const iv = v | 0;
          if (iv !== v) return false;
          const nSlot = iv - numBase;
          if (nSlot >>> 0 >= span) return false;
          const x1 = numDirect[nSlot] as number;
          if (x1 === 0) return false;
          const g1 = direct[(x1 - 1) | ((codes[row] as number) << shift1)] as number;
          if (g1 === 0) return false;
          gids[row] = g1 - 1;
        }
      } else {
        for (let row = 0; row < count; row++) {
          const y = dictMap[codes[row] as number] as number;
          if (y < 0) return false;
          const v = numValues[row] as number;
          const iv = v | 0;
          if (iv !== v) return false;
          const nSlot = iv - numBase;
          if (nSlot >>> 0 >= span) return false;
          const x1 = numDirect[nSlot] as number;
          if (x1 === 0) return false;
          const g1 = direct[(x1 - 1) | (y << shift1)] as number;
          if (g1 === 0) return false;
          gids[row] = g1 - 1;
        }
      }
    } else if (dictFirst) {
      if (dictFullIdentity) {
        for (let k = 0; k < count; k++) {
          const row = rows[k] as number;
          const v = numValues[row] as number;
          const iv = v | 0;
          if (iv !== v) return false;
          const nSlot = iv - numBase;
          if (nSlot >>> 0 >= span) return false;
          const y1 = numDirect[nSlot] as number;
          if (y1 === 0) return false;
          const g1 = direct[(codes[row] as number) | ((y1 - 1) << shift1)] as number;
          if (g1 === 0) return false;
          gids[row] = g1 - 1;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const row = rows[k] as number;
          const x = dictMap[codes[row] as number] as number;
          if (x < 0) return false;
          const v = numValues[row] as number;
          const iv = v | 0;
          if (iv !== v) return false;
          const nSlot = iv - numBase;
          if (nSlot >>> 0 >= span) return false;
          const y1 = numDirect[nSlot] as number;
          if (y1 === 0) return false;
          const g1 = direct[x | ((y1 - 1) << shift1)] as number;
          if (g1 === 0) return false;
          gids[row] = g1 - 1;
        }
      }
    } else if (dictFullIdentity) {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const v = numValues[row] as number;
        const iv = v | 0;
        if (iv !== v) return false;
        const nSlot = iv - numBase;
        if (nSlot >>> 0 >= span) return false;
        const x1 = numDirect[nSlot] as number;
        if (x1 === 0) return false;
        const g1 = direct[(x1 - 1) | ((codes[row] as number) << shift1)] as number;
        if (g1 === 0) return false;
        gids[row] = g1 - 1;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const y = dictMap[codes[row] as number] as number;
        if (y < 0) return false;
        const v = numValues[row] as number;
        const iv = v | 0;
        if (iv !== v) return false;
        const nSlot = iv - numBase;
        if (nSlot >>> 0 >= span) return false;
        const x1 = numDirect[nSlot] as number;
        if (x1 === 0) return false;
        const g1 = direct[(x1 - 1) | (y << shift1)] as number;
        if (g1 === 0) return false;
        gids[row] = g1 - 1;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    return true;
  }

  /**
   * Read-only fused probe for 2-key `(dict, direct-f64)` or `(direct-f64, dict)` when the
   * numeric key column is direct-mapped and the tuple table is in primary-column mode on that
   * numeric column (e.g. `GROUP BY category, product_id` or `GROUP BY customer_id, segment`).
   * Returns false without mutating any state if any row is unseen, out of span, or violates
   * the 1-to-1 primary functional dependency.
   */
  probeDictAndDirectF64Primary(
    dictMap: Int32Array,
    codes: Int32Array,
    dictFullIdentity: boolean,
    numDirect: Int32Array,
    numBase: number,
    numValues: Float64Array,
    dictFirst: boolean,
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
  ): boolean {
    const primary = this.#primary;
    const numCol = dictFirst ? 1 : 0;
    if (primary === null || this.#primaryCol !== numCol) return false;
    const pLen = primary.length;
    const otherIds = this.columnIds[dictFirst ? 0 : 1];
    if (otherIds === undefined) return false;
    const span = numDirect.length;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (rows === IDENTITY) {
      if (dictFullIdentity) {
        for (let row = 0; row < count; row++) {
          const v = numValues[row] as number;
          const iv = v | 0;
          if (iv !== v) return false;
          const nSlot = iv - numBase;
          if (nSlot >>> 0 >= span) return false;
          const pv1 = numDirect[nSlot] as number;
          if (pv1 === 0) return false;
          const pv = pv1 - 1;
          if (pv >= pLen) return false;
          const g1 = primary[pv] as number;
          if (g1 === 0) return false;
          const g = g1 - 1;
          if (otherIds[g] !== (codes[row] as number)) return false;
          gids[row] = g;
        }
      } else {
        for (let row = 0; row < count; row++) {
          const d = dictMap[codes[row] as number] as number;
          if (d < 0) return false;
          const v = numValues[row] as number;
          const iv = v | 0;
          if (iv !== v) return false;
          const nSlot = iv - numBase;
          if (nSlot >>> 0 >= span) return false;
          const pv1 = numDirect[nSlot] as number;
          if (pv1 === 0) return false;
          const pv = pv1 - 1;
          if (pv >= pLen) return false;
          const g1 = primary[pv] as number;
          if (g1 === 0) return false;
          const g = g1 - 1;
          if (otherIds[g] !== d) return false;
          gids[row] = g;
        }
      }
    } else if (dictFullIdentity) {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const v = numValues[row] as number;
        const iv = v | 0;
        if (iv !== v) return false;
        const nSlot = iv - numBase;
        if (nSlot >>> 0 >= span) return false;
        const pv1 = numDirect[nSlot] as number;
        if (pv1 === 0) return false;
        const pv = pv1 - 1;
        if (pv >= pLen) return false;
        const g1 = primary[pv] as number;
        if (g1 === 0) return false;
        const g = g1 - 1;
        if (otherIds[g] !== (codes[row] as number)) return false;
        gids[row] = g;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const d = dictMap[codes[row] as number] as number;
        if (d < 0) return false;
        const v = numValues[row] as number;
        const iv = v | 0;
        if (iv !== v) return false;
        const nSlot = iv - numBase;
        if (nSlot >>> 0 >= span) return false;
        const pv1 = numDirect[nSlot] as number;
        if (pv1 === 0) return false;
        const pv = pv1 - 1;
        if (pv >= pLen) return false;
        const g1 = primary[pv] as number;
        if (g1 === 0) return false;
        const g = g1 - 1;
        if (otherIds[g] !== d) return false;
        gids[row] = g;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    return true;
  }

  /**
   * Read-only fused probe for 2-key `(dict, direct-i32)` or `(direct-i32, dict)` when the
   * int32 key column is direct-mapped and the tuple table is in primary-column mode on it.
   */
  probeDictAndDirectI32Primary(
    dictMap: Int32Array,
    codes: Int32Array,
    dictFullIdentity: boolean,
    numDirect: Int32Array,
    numBase: number,
    numValues: Int32Array,
    dictFirst: boolean,
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
  ): boolean {
    const primary = this.#primary;
    const numCol = dictFirst ? 1 : 0;
    if (primary === null || this.#primaryCol !== numCol) return false;
    const pLen = primary.length;
    const otherIds = this.columnIds[dictFirst ? 0 : 1];
    if (otherIds === undefined) return false;
    const span = numDirect.length;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (rows === IDENTITY) {
      if (dictFullIdentity) {
        for (let row = 0; row < count; row++) {
          const nSlot = (numValues[row] as number) - numBase;
          if (nSlot >>> 0 >= span) return false;
          const pv1 = numDirect[nSlot] as number;
          if (pv1 === 0) return false;
          const pv = pv1 - 1;
          if (pv >= pLen) return false;
          const g1 = primary[pv] as number;
          if (g1 === 0) return false;
          const g = g1 - 1;
          if (otherIds[g] !== (codes[row] as number)) return false;
          gids[row] = g;
        }
      } else {
        for (let row = 0; row < count; row++) {
          const d = dictMap[codes[row] as number] as number;
          if (d < 0) return false;
          const nSlot = (numValues[row] as number) - numBase;
          if (nSlot >>> 0 >= span) return false;
          const pv1 = numDirect[nSlot] as number;
          if (pv1 === 0) return false;
          const pv = pv1 - 1;
          if (pv >= pLen) return false;
          const g1 = primary[pv] as number;
          if (g1 === 0) return false;
          const g = g1 - 1;
          if (otherIds[g] !== d) return false;
          gids[row] = g;
        }
      }
    } else if (dictFullIdentity) {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const nSlot = (numValues[row] as number) - numBase;
        if (nSlot >>> 0 >= span) return false;
        const pv1 = numDirect[nSlot] as number;
        if (pv1 === 0) return false;
        const pv = pv1 - 1;
        if (pv >= pLen) return false;
        const g1 = primary[pv] as number;
        if (g1 === 0) return false;
        const g = g1 - 1;
        if (otherIds[g] !== (codes[row] as number)) return false;
        gids[row] = g;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const d = dictMap[codes[row] as number] as number;
        if (d < 0) return false;
        const nSlot = (numValues[row] as number) - numBase;
        if (nSlot >>> 0 >= span) return false;
        const pv1 = numDirect[nSlot] as number;
        if (pv1 === 0) return false;
        const pv = pv1 - 1;
        if (pv >= pLen) return false;
        const g1 = primary[pv] as number;
        if (g1 === 0) return false;
        const g = g1 - 1;
        if (otherIds[g] !== d) return false;
        gids[row] = g;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    return true;
  }

  /**
   * Read-only fused probe for 2-key `(dict, direct-i32)` or `(direct-i32, dict)` when both the
   * int32 key column and the tuple table are already direct-mapped.
   */
  probeDictAndDirectI32(
    dictMap: Int32Array,
    codes: Int32Array,
    dictFullIdentity: boolean,
    numDirect: Int32Array,
    numBase: number,
    numValues: Int32Array,
    dictFirst: boolean,
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
  ): boolean {
    const direct = this.#direct;
    if (direct === null) return false;
    const shift1 = this.#bits[0] ?? 0;
    const span = numDirect.length;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    if (rows === IDENTITY) {
      if (dictFirst) {
        if (dictFullIdentity) {
          for (let row = 0; row < count; row++) {
            const nSlot = (numValues[row] as number) - numBase;
            if (nSlot >>> 0 >= span) return false;
            const y1 = numDirect[nSlot] as number;
            if (y1 === 0) return false;
            const g1 = direct[(codes[row] as number) | ((y1 - 1) << shift1)] as number;
            if (g1 === 0) return false;
            gids[row] = g1 - 1;
          }
        } else {
          for (let row = 0; row < count; row++) {
            const x = dictMap[codes[row] as number] as number;
            if (x < 0) return false;
            const nSlot = (numValues[row] as number) - numBase;
            if (nSlot >>> 0 >= span) return false;
            const y1 = numDirect[nSlot] as number;
            if (y1 === 0) return false;
            const g1 = direct[x | ((y1 - 1) << shift1)] as number;
            if (g1 === 0) return false;
            gids[row] = g1 - 1;
          }
        }
      } else if (dictFullIdentity) {
        for (let row = 0; row < count; row++) {
          const nSlot = (numValues[row] as number) - numBase;
          if (nSlot >>> 0 >= span) return false;
          const x1 = numDirect[nSlot] as number;
          if (x1 === 0) return false;
          const g1 = direct[(x1 - 1) | ((codes[row] as number) << shift1)] as number;
          if (g1 === 0) return false;
          gids[row] = g1 - 1;
        }
      } else {
        for (let row = 0; row < count; row++) {
          const y = dictMap[codes[row] as number] as number;
          if (y < 0) return false;
          const nSlot = (numValues[row] as number) - numBase;
          if (nSlot >>> 0 >= span) return false;
          const x1 = numDirect[nSlot] as number;
          if (x1 === 0) return false;
          const g1 = direct[(x1 - 1) | (y << shift1)] as number;
          if (g1 === 0) return false;
          gids[row] = g1 - 1;
        }
      }
    } else if (dictFirst) {
      if (dictFullIdentity) {
        for (let k = 0; k < count; k++) {
          const row = rows[k] as number;
          const nSlot = (numValues[row] as number) - numBase;
          if (nSlot >>> 0 >= span) return false;
          const y1 = numDirect[nSlot] as number;
          if (y1 === 0) return false;
          const g1 = direct[(codes[row] as number) | ((y1 - 1) << shift1)] as number;
          if (g1 === 0) return false;
          gids[row] = g1 - 1;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const row = rows[k] as number;
          const x = dictMap[codes[row] as number] as number;
          if (x < 0) return false;
          const nSlot = (numValues[row] as number) - numBase;
          if (nSlot >>> 0 >= span) return false;
          const y1 = numDirect[nSlot] as number;
          if (y1 === 0) return false;
          const g1 = direct[x | ((y1 - 1) << shift1)] as number;
          if (g1 === 0) return false;
          gids[row] = g1 - 1;
        }
      }
    } else if (dictFullIdentity) {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const nSlot = (numValues[row] as number) - numBase;
        if (nSlot >>> 0 >= span) return false;
        const x1 = numDirect[nSlot] as number;
        if (x1 === 0) return false;
        const g1 = direct[(x1 - 1) | ((codes[row] as number) << shift1)] as number;
        if (g1 === 0) return false;
        gids[row] = g1 - 1;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const y = dictMap[codes[row] as number] as number;
        if (y < 0) return false;
        const nSlot = (numValues[row] as number) - numBase;
        if (nSlot >>> 0 >= span) return false;
        const x1 = numDirect[nSlot] as number;
        if (x1 === 0) return false;
        const g1 = direct[(x1 - 1) | (y << shift1)] as number;
        if (g1 === 0) return false;
        gids[row] = g1 - 1;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    return true;
  }

  /** Mixed dictionary + pre-assigned canonical ID 2-key direct lookup (e.g. (dict, i32) or (i32, dict)). */
  dictAndIds2(
    dictMap: Int32Array,
    codes: Int32Array,
    dictIdentity: boolean,
    otherIds: Int32Array,
    dictFirst: boolean,
    counts: readonly number[],
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
  ): boolean {
    if (this.#direct === null) return false;
    if (!this.#fit(counts)) return false;
    const direct = this.#direct;
    const shift1 = this.#bits[0] ?? 0;
    let cap = this.#hashes.length;
    let countNow = this.count;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    let ca = this.columnIds[0] as Int32Array;
    let cb = this.columnIds[1] as Int32Array;
    if (rows === IDENTITY) {
      if (dictFirst) {
        if (dictIdentity) {
          for (let row = 0; row < count; row++) {
            const x = codes[row] as number;
            const y = otherIds[row] as number;
            const slot = x | (y << shift1);
            let g = (direct[slot] as number) - 1;
            if (g < 0) {
              g = countNow++;
              if (g >= cap) {
                cap = this.#growColumns2(countNow, count - row - 1);
                ca = this.columnIds[0] as Int32Array;
                cb = this.columnIds[1] as Int32Array;
              }
              ca[g] = x;
              cb[g] = y;
              direct[slot] = g + 1;
            }
            gids[row] = g;
          }
        } else {
          for (let row = 0; row < count; row++) {
            const x = dictMap[codes[row] as number] as number;
            const y = otherIds[row] as number;
            const slot = x | (y << shift1);
            let g = (direct[slot] as number) - 1;
            if (g < 0) {
              g = countNow++;
              if (g >= cap) {
                cap = this.#growColumns2(countNow, count - row - 1);
                ca = this.columnIds[0] as Int32Array;
                cb = this.columnIds[1] as Int32Array;
              }
              ca[g] = x;
              cb[g] = y;
              direct[slot] = g + 1;
            }
            gids[row] = g;
          }
        }
      } else {
        if (dictIdentity) {
          for (let row = 0; row < count; row++) {
            const x = otherIds[row] as number;
            const y = codes[row] as number;
            const slot = x | (y << shift1);
            let g = (direct[slot] as number) - 1;
            if (g < 0) {
              g = countNow++;
              if (g >= cap) {
                cap = this.#growColumns2(countNow, count - row - 1);
                ca = this.columnIds[0] as Int32Array;
                cb = this.columnIds[1] as Int32Array;
              }
              ca[g] = x;
              cb[g] = y;
              direct[slot] = g + 1;
            }
            gids[row] = g;
          }
        } else {
          for (let row = 0; row < count; row++) {
            const x = otherIds[row] as number;
            const y = dictMap[codes[row] as number] as number;
            const slot = x | (y << shift1);
            let g = (direct[slot] as number) - 1;
            if (g < 0) {
              g = countNow++;
              if (g >= cap) {
                cap = this.#growColumns2(countNow, count - row - 1);
                ca = this.columnIds[0] as Int32Array;
                cb = this.columnIds[1] as Int32Array;
              }
              ca[g] = x;
              cb[g] = y;
              direct[slot] = g + 1;
            }
            gids[row] = g;
          }
        }
      }
    } else if (dictFirst) {
      if (dictIdentity) {
        for (let k = 0; k < count; k++) {
          const row = rows[k] as number;
          const x = codes[row] as number;
          const y = otherIds[row] as number;
          const slot = x | (y << shift1);
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns2(countNow, count - k - 1);
              ca = this.columnIds[0] as Int32Array;
              cb = this.columnIds[1] as Int32Array;
            }
            ca[g] = x;
            cb[g] = y;
            direct[slot] = g + 1;
          }
          gids[row] = g;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const row = rows[k] as number;
          const x = dictMap[codes[row] as number] as number;
          const y = otherIds[row] as number;
          const slot = x | (y << shift1);
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns2(countNow, count - k - 1);
              ca = this.columnIds[0] as Int32Array;
              cb = this.columnIds[1] as Int32Array;
            }
            ca[g] = x;
            cb[g] = y;
            direct[slot] = g + 1;
          }
          gids[row] = g;
        }
      }
    } else if (dictIdentity) {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const x = otherIds[row] as number;
        const y = codes[row] as number;
        const slot = x | (y << shift1);
        let g = (direct[slot] as number) - 1;
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            cap = this.#growColumns2(countNow, count - k - 1);
            ca = this.columnIds[0] as Int32Array;
            cb = this.columnIds[1] as Int32Array;
          }
          ca[g] = x;
          cb[g] = y;
          direct[slot] = g + 1;
        }
        gids[row] = g;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const x = otherIds[row] as number;
        const y = dictMap[codes[row] as number] as number;
        const slot = x | (y << shift1);
        let g = (direct[slot] as number) - 1;
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            cap = this.#growColumns2(countNow, count - k - 1);
            ca = this.columnIds[0] as Int32Array;
            cb = this.columnIds[1] as Int32Array;
          }
          ca[g] = x;
          cb[g] = y;
          direct[slot] = g + 1;
        }
        gids[row] = g;
      }
    }
    this.count = countNow;
    return true;
  }

  #growColumns2(countNow: number, remaining: number): number {
    this.count = countNow;
    let size = 2 * this.#hashes.length;
    const target = countNow + remaining;
    while (size < target) size *= 2;
    this.#hashes = this.memory.int32(this.#hashes, size);
    this.columnIds[0] = this.memory.int32(this.columnIds[0] as Int32Array, size);
    this.columnIds[1] = this.memory.int32(this.columnIds[1] as Int32Array, size);
    return size;
  }

  #growColumns3(countNow: number, remaining: number): number {
    this.count = countNow;
    let size = 2 * this.#hashes.length;
    const target = countNow + remaining;
    while (size < target) size *= 2;
    this.#hashes = this.memory.int32(this.#hashes, size);
    this.columnIds[0] = this.memory.int32(this.columnIds[0] as Int32Array, size);
    this.columnIds[1] = this.memory.int32(this.columnIds[1] as Int32Array, size);
    this.columnIds[2] = this.memory.int32(this.columnIds[2] as Int32Array, size);
    return size;
  }

  #growColumnsN(countNow: number, remaining: number): number {
    this.count = countNow;
    let size = 2 * this.#hashes.length;
    const target = countNow + remaining;
    while (size < target) size *= 2;
    this.#hashes = this.memory.int32(this.#hashes, size);
    for (let c = 0; c < this.width; c++) {
      this.columnIds[c] = this.memory.int32(this.columnIds[c] as Int32Array, size);
    }
    return size;
  }

  /** True when the current direct table already fits 2-key counts without resizing or spilling to hash. */
  fitsCurrent2(count0: number, count1: number): boolean {
    return (
      this.#direct !== null &&
      this.width === 2 &&
      count0 <= 1 << (this.#bits[0] as number) &&
      count1 <= 1 << (this.#bits[1] as number)
    );
  }

  /**
   * Fused lazy dictionary translation + 2-key direct lookup when `fitsCurrent2` already holds
   * for the worst-case post-batch counts (`a.count + remA`, `b.count + remB`). Avoids a separate
   * `dictionaryIds` pre-scan over the batch when some dictionary codes never appear in the stream.
   */
  dictionaries2Lazy(
    aKeys: ByteKeys,
    bKeys: ByteKeys,
    aMap: Int32Array,
    bMap: Int32Array,
    aData: VectorData,
    bData: VectorData,
    ac: Int32Array,
    bc: Int32Array,
    aFullIdentity: boolean,
    bFullIdentity: boolean,
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
  ): void {
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    const direct = this.#direct as Int32Array;
    const shift1 = this.#bits[0] as number;
    let ca = this.columnIds[0] as Int32Array;
    let cb = this.columnIds[1] as Int32Array;
    let cap = this.#hashes.length;
    let countNow = this.count;
    if (rows === IDENTITY) {
      if (aFullIdentity && !bFullIdentity) {
        for (let row = 0; row < count; row++) {
          const x = ac[row] as number;
          const bCode = bc[row] as number;
          let y = bMap[bCode] as number;
          if (y < 0) {
            this.count = countNow;
            y = bKeys.translateCode(bData, bCode);
          }
          const slot = x | (y << shift1);
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns2(countNow, count - row - 1);
              ca = this.columnIds[0] as Int32Array;
              cb = this.columnIds[1] as Int32Array;
            }
            ca[g] = x;
            cb[g] = y;
            direct[slot] = g + 1;
          }
          gids[row] = g;
        }
      } else if (!aFullIdentity && bFullIdentity) {
        for (let row = 0; row < count; row++) {
          const aCode = ac[row] as number;
          let x = aMap[aCode] as number;
          if (x < 0) {
            this.count = countNow;
            x = aKeys.translateCode(aData, aCode);
          }
          const y = bc[row] as number;
          const slot = x | (y << shift1);
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns2(countNow, count - row - 1);
              ca = this.columnIds[0] as Int32Array;
              cb = this.columnIds[1] as Int32Array;
            }
            ca[g] = x;
            cb[g] = y;
            direct[slot] = g + 1;
          }
          gids[row] = g;
        }
      } else {
        for (let row = 0; row < count; row++) {
          const aCode = ac[row] as number;
          let x = aMap[aCode] as number;
          if (x < 0) {
            this.count = countNow;
            x = aKeys.translateCode(aData, aCode);
          }
          const bCode = bc[row] as number;
          let y = bMap[bCode] as number;
          if (y < 0) {
            this.count = countNow;
            y = bKeys.translateCode(bData, bCode);
          }
          const slot = x | (y << shift1);
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns2(countNow, count - row - 1);
              ca = this.columnIds[0] as Int32Array;
              cb = this.columnIds[1] as Int32Array;
            }
            ca[g] = x;
            cb[g] = y;
            direct[slot] = g + 1;
          }
          gids[row] = g;
        }
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const aCode = ac[row] as number;
        let x = aFullIdentity ? aCode : (aMap[aCode] as number);
        if (x < 0) {
          this.count = countNow;
          x = aKeys.translateCode(aData, aCode);
        }
        const bCode = bc[row] as number;
        let y = bFullIdentity ? bCode : (bMap[bCode] as number);
        if (y < 0) {
          this.count = countNow;
          y = bKeys.translateCode(bData, bCode);
        }
        const slot = x | (y << shift1);
        let g = (direct[slot] as number) - 1;
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            cap = this.#growColumns2(countNow, count - k - 1);
            ca = this.columnIds[0] as Int32Array;
            cb = this.columnIds[1] as Int32Array;
          }
          ca[g] = x;
          cb[g] = y;
          direct[slot] = g + 1;
        }
        gids[row] = g;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    this.count = countNow;
  }

  /** Dictionary-native 2-key direct lookup; translations are owned canonical IDs.
   * Fit may switch to hashing, in which case no group transition has occurred. */
  dictionaries2(
    a: Int32Array,
    b: Int32Array,
    ac: Int32Array,
    bc: Int32Array,
    counts: readonly number[],
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
    identity = false,
  ): boolean {
    if (this.#direct === null) return false;
    if (!this.#fit(counts)) return false;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    const direct = this.#direct;
    const shift1 = this.#bits[0] as number;
    let ca = this.columnIds[0] as Int32Array;
    let cb = this.columnIds[1] as Int32Array;
    let cap = this.#hashes.length;
    let countNow = this.count;
    if (rows === IDENTITY) {
      if (identity) {
        for (let row = 0; row < count; row++) {
          const x = ac[row] as number;
          const y = bc[row] as number;
          const slot = x | (y << shift1);
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns2(countNow, count - row - 1);
              ca = this.columnIds[0] as Int32Array;
              cb = this.columnIds[1] as Int32Array;
            }
            ca[g] = x;
            cb[g] = y;
            direct[slot] = g + 1;
          }
          gids[row] = g;
        }
      } else {
        for (let row = 0; row < count; row++) {
          const x = a[ac[row] as number] as number;
          const y = b[bc[row] as number] as number;
          const slot = x | (y << shift1);
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns2(countNow, count - row - 1);
              ca = this.columnIds[0] as Int32Array;
              cb = this.columnIds[1] as Int32Array;
            }
            ca[g] = x;
            cb[g] = y;
            direct[slot] = g + 1;
          }
          gids[row] = g;
        }
      }
    } else if (identity) {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const x = ac[row] as number;
        const y = bc[row] as number;
        const slot = x | (y << shift1);
        let g = (direct[slot] as number) - 1;
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            cap = this.#growColumns2(countNow, count - k - 1);
            ca = this.columnIds[0] as Int32Array;
            cb = this.columnIds[1] as Int32Array;
          }
          ca[g] = x;
          cb[g] = y;
          direct[slot] = g + 1;
        }
        gids[row] = g;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const x = a[ac[row] as number] as number;
        const y = b[bc[row] as number] as number;
        const slot = x | (y << shift1);
        let g = (direct[slot] as number) - 1;
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            cap = this.#growColumns2(countNow, count - k - 1);
            ca = this.columnIds[0] as Int32Array;
            cb = this.columnIds[1] as Int32Array;
          }
          ca[g] = x;
          cb[g] = y;
          direct[slot] = g + 1;
        }
        gids[row] = g;
      }
    }
    this.count = countNow;
    return true;
  }

  /** Dictionary-native 3-key direct lookup; translations are owned canonical IDs.
   * Fit may switch to hashing, in which case no group transition has occurred. */
  dictionaries(
    a: Int32Array,
    b: Int32Array,
    c: Int32Array,
    ac: Int32Array,
    bc: Int32Array,
    cc: Int32Array,
    counts: readonly number[],
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
    identity = false,
  ): boolean {
    if (this.#direct === null) return false;
    if (!this.#fit(counts)) return false;
    const direct = this.#direct;
    const shift1 = this.#bits[0] as number;
    const shift2 = shift1 + (this.#bits[1] as number);
    let ca = this.columnIds[0] as Int32Array;
    let cb = this.columnIds[1] as Int32Array;
    let cd = this.columnIds[2] as Int32Array;
    let cap = this.#hashes.length;
    let countNow = this.count;
    if (rows === IDENTITY) {
      if (identity) {
        for (let row = 0; row < count; row++) {
          const x = ac[row] as number;
          const y = bc[row] as number;
          const z = cc[row] as number;
          const slot = x | (y << shift1) | (z << shift2);
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns3(countNow, count - row - 1);
              ca = this.columnIds[0] as Int32Array;
              cb = this.columnIds[1] as Int32Array;
              cd = this.columnIds[2] as Int32Array;
            }
            ca[g] = x;
            cb[g] = y;
            cd[g] = z;
            direct[slot] = g + 1;
          }
          gids[row] = g;
        }
      } else {
        for (let row = 0; row < count; row++) {
          const x = a[ac[row] as number] as number;
          const y = b[bc[row] as number] as number;
          const z = c[cc[row] as number] as number;
          const slot = x | (y << shift1) | (z << shift2);
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns3(countNow, count - row - 1);
              ca = this.columnIds[0] as Int32Array;
              cb = this.columnIds[1] as Int32Array;
              cd = this.columnIds[2] as Int32Array;
            }
            ca[g] = x;
            cb[g] = y;
            cd[g] = z;
            direct[slot] = g + 1;
          }
          gids[row] = g;
        }
      }
    } else {
      for (let k = 0; k < count; k++) {
        const row = rows[k] as number;
        const x = identity ? (ac[row] as number) : (a[ac[row] as number] as number);
        const y = identity ? (bc[row] as number) : (b[bc[row] as number] as number);
        const z = identity ? (cc[row] as number) : (c[cc[row] as number] as number);
        const slot = x | (y << shift1) | (z << shift2);
        let g = (direct[slot] as number) - 1;
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            cap = this.#growColumns3(countNow, count - k - 1);
            ca = this.columnIds[0] as Int32Array;
            cb = this.columnIds[1] as Int32Array;
            cd = this.columnIds[2] as Int32Array;
          }
          ca[g] = x;
          cb[g] = y;
          cd[g] = z;
          direct[slot] = g + 1;
        }
        gids[row] = g;
      }
    }
    this.count = countNow;
    return true;
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */

  #assignDirect3(
    ids: readonly Int32Array[],
    direct: Int32Array,
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
  ): void {
    const keys = this.#rowKeys;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    const col0 = ids[0] ?? keys;
    const col1 = ids[1] ?? keys;
    const col2 = ids[2] ?? keys;
    const shift1 = this.#bits[0] as number;
    const shift2 = shift1 + (this.#bits[1] as number);
    let cap = this.#hashes.length;
    let countNow = this.count;
    let ca = this.columnIds[0] as Int32Array;
    let cb = this.columnIds[1] as Int32Array;
    let cc = this.columnIds[2] as Int32Array;
    if (rows === IDENTITY) {
      for (let i = 0; i < count; i++) {
        const x = col0[i] as number;
        const y = col1[i] as number;
        const z = col2[i] as number;
        const slot = x | (y << shift1) | (z << shift2);
        let g = (direct[slot] as number) - 1;
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            cap = this.#growColumns3(countNow, count - i - 1);
            ca = this.columnIds[0] as Int32Array;
            cb = this.columnIds[1] as Int32Array;
            cc = this.columnIds[2] as Int32Array;
          }
          ca[g] = x;
          cb[g] = y;
          cc[g] = z;
          direct[slot] = g + 1;
        }
        gids[i] = g;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const i = rows[k] as number;
        const x = col0[i] as number;
        const y = col1[i] as number;
        const z = col2[i] as number;
        const slot = x | (y << shift1) | (z << shift2);
        let g = (direct[slot] as number) - 1;
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            cap = this.#growColumns3(countNow, count - k - 1);
            ca = this.columnIds[0] as Int32Array;
            cb = this.columnIds[1] as Int32Array;
            cc = this.columnIds[2] as Int32Array;
          }
          ca[g] = x;
          cb[g] = y;
          cc[g] = z;
          direct[slot] = g + 1;
        }
        gids[i] = g;
      }
    }
    this.count = countNow;
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  }

  #assignDirect4(
    ids: readonly Int32Array[],
    direct: Int32Array,
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
  ): void {
    const keys = this.#rowKeys;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    const col0 = ids[0] ?? keys;
    const col1 = ids[1] ?? keys;
    const col2 = ids[2] ?? keys;
    const col3 = ids[3] ?? keys;
    const shift1 = this.#bits[0] as number;
    const shift2 = shift1 + (this.#bits[1] as number);
    const shift3 = shift2 + (this.#bits[2] as number);
    let cap = this.#hashes.length;
    let countNow = this.count;
    let ca = this.columnIds[0] as Int32Array;
    let cb = this.columnIds[1] as Int32Array;
    let cc = this.columnIds[2] as Int32Array;
    let cd = this.columnIds[3] as Int32Array;
    if (rows === IDENTITY) {
      for (let i = 0; i < count; i++) {
        const x = col0[i] as number;
        const y = col1[i] as number;
        const z = col2[i] as number;
        const w = col3[i] as number;
        const slot = x | (y << shift1) | (z << shift2) | (w << shift3);
        let g = (direct[slot] as number) - 1;
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            cap = this.#growColumnsN(countNow, count - i - 1);
            ca = this.columnIds[0] as Int32Array;
            cb = this.columnIds[1] as Int32Array;
            cc = this.columnIds[2] as Int32Array;
            cd = this.columnIds[3] as Int32Array;
          }
          ca[g] = x;
          cb[g] = y;
          cc[g] = z;
          cd[g] = w;
          direct[slot] = g + 1;
        }
        gids[i] = g;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const i = rows[k] as number;
        const x = col0[i] as number;
        const y = col1[i] as number;
        const z = col2[i] as number;
        const w = col3[i] as number;
        const slot = x | (y << shift1) | (z << shift2) | (w << shift3);
        let g = (direct[slot] as number) - 1;
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            cap = this.#growColumnsN(countNow, count - k - 1);
            ca = this.columnIds[0] as Int32Array;
            cb = this.columnIds[1] as Int32Array;
            cc = this.columnIds[2] as Int32Array;
            cd = this.columnIds[3] as Int32Array;
          }
          ca[g] = x;
          cb[g] = y;
          cc[g] = z;
          cd[g] = w;
          direct[slot] = g + 1;
        }
        gids[i] = g;
      }
    }
    this.count = countNow;
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  }

  #assignPrimary4(
    ids: readonly Int32Array[],
    primary: Int32Array,
    pCol: number,
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
  ): number {
    const keys = this.#rowKeys;
    const dense = rows === IDENTITY;
    let cap = this.#hashes.length;
    let countNow = this.count;
    let collided = -1;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    const colP = ids[pCol] ?? keys;
    const col0 = ids[0] ?? keys;
    const col1 = ids[1] ?? keys;
    const col2 = ids[2] ?? keys;
    const col3 = ids[3] ?? keys;
    let c0 = this.columnIds[0] as Int32Array;
    let c1 = this.columnIds[1] as Int32Array;
    let c2 = this.columnIds[2] as Int32Array;
    let c3 = this.columnIds[3] as Int32Array;
    if (dense) {
      for (let i = 0; i < count; i++) {
        const pv = colP[i] as number;
        const x = col0[i] as number;
        const y = col1[i] as number;
        const z = col2[i] as number;
        const w = col3[i] as number;
        const entry = primary[pv] as number;
        if (entry > 0) {
          const g = entry - 1;
          if (c0[g] === x && c1[g] === y && c2[g] === z && c3[g] === w) {
            gids[i] = g;
            continue;
          }
          collided = i;
          break;
        }
        const g = countNow++;
        if (g >= cap) {
          cap = this.#growColumnsN(countNow, count - i - 1);
          c0 = this.columnIds[0] as Int32Array;
          c1 = this.columnIds[1] as Int32Array;
          c2 = this.columnIds[2] as Int32Array;
          c3 = this.columnIds[3] as Int32Array;
        }
        c0[g] = x;
        c1[g] = y;
        c2[g] = z;
        c3[g] = w;
        primary[pv] = g + 1;
        gids[i] = g;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const i = rows[k] as number;
        const pv = colP[i] as number;
        const x = col0[i] as number;
        const y = col1[i] as number;
        const z = col2[i] as number;
        const w = col3[i] as number;
        const entry = primary[pv] as number;
        if (entry > 0) {
          const g = entry - 1;
          if (c0[g] === x && c1[g] === y && c2[g] === z && c3[g] === w) {
            gids[i] = g;
            continue;
          }
          collided = k;
          break;
        }
        const g = countNow++;
        if (g >= cap) {
          cap = this.#growColumnsN(countNow, count - k - 1);
          c0 = this.columnIds[0] as Int32Array;
          c1 = this.columnIds[1] as Int32Array;
          c2 = this.columnIds[2] as Int32Array;
          c3 = this.columnIds[3] as Int32Array;
        }
        c0[g] = x;
        c1[g] = y;
        c2[g] = z;
        c3[g] = w;
        primary[pv] = g + 1;
        gids[i] = g;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    this.count = countNow;
    return collided;
  }

  #assignPrimary5(
    ids: readonly Int32Array[],
    primary: Int32Array,
    pCol: number,
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
  ): number {
    const keys = this.#rowKeys;
    const dense = rows === IDENTITY;
    let cap = this.#hashes.length;
    let countNow = this.count;
    let collided = -1;
    /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
    const colP = ids[pCol] ?? keys;
    const col0 = ids[0] ?? keys;
    const col1 = ids[1] ?? keys;
    const col2 = ids[2] ?? keys;
    const col3 = ids[3] ?? keys;
    const col4 = ids[4] ?? keys;
    let c0 = this.columnIds[0] as Int32Array;
    let c1 = this.columnIds[1] as Int32Array;
    let c2 = this.columnIds[2] as Int32Array;
    let c3 = this.columnIds[3] as Int32Array;
    let c4 = this.columnIds[4] as Int32Array;
    if (dense) {
      for (let i = 0; i < count; i++) {
        const pv = colP[i] as number;
        const x = col0[i] as number;
        const y = col1[i] as number;
        const z = col2[i] as number;
        const w = col3[i] as number;
        const u = col4[i] as number;
        const entry = primary[pv] as number;
        if (entry > 0) {
          const g = entry - 1;
          if (c0[g] === x && c1[g] === y && c2[g] === z && c3[g] === w && c4[g] === u) {
            gids[i] = g;
            continue;
          }
          collided = i;
          break;
        }
        const g = countNow++;
        if (g >= cap) {
          cap = this.#growColumnsN(countNow, count - i - 1);
          c0 = this.columnIds[0] as Int32Array;
          c1 = this.columnIds[1] as Int32Array;
          c2 = this.columnIds[2] as Int32Array;
          c3 = this.columnIds[3] as Int32Array;
          c4 = this.columnIds[4] as Int32Array;
        }
        c0[g] = x;
        c1[g] = y;
        c2[g] = z;
        c3[g] = w;
        c4[g] = u;
        primary[pv] = g + 1;
        gids[i] = g;
      }
    } else {
      for (let k = 0; k < count; k++) {
        const i = rows[k] as number;
        const pv = colP[i] as number;
        const x = col0[i] as number;
        const y = col1[i] as number;
        const z = col2[i] as number;
        const w = col3[i] as number;
        const u = col4[i] as number;
        const entry = primary[pv] as number;
        if (entry > 0) {
          const g = entry - 1;
          if (c0[g] === x && c1[g] === y && c2[g] === z && c3[g] === w && c4[g] === u) {
            gids[i] = g;
            continue;
          }
          collided = k;
          break;
        }
        const g = countNow++;
        if (g >= cap) {
          cap = this.#growColumnsN(countNow, count - k - 1);
          c0 = this.columnIds[0] as Int32Array;
          c1 = this.columnIds[1] as Int32Array;
          c2 = this.columnIds[2] as Int32Array;
          c3 = this.columnIds[3] as Int32Array;
          c4 = this.columnIds[4] as Int32Array;
        }
        c0[g] = x;
        c1[g] = y;
        c2[g] = z;
        c3[g] = w;
        c4[g] = u;
        primary[pv] = g + 1;
        gids[i] = g;
      }
    }
    /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    this.count = countNow;
    return collided;
  }

  /** `counts[c]`: column c's value count after this batch's ids were assigned. */
  assign(
    ids: readonly Int32Array[],
    rows: Uint16Array,
    count: number,
    gids: Int32Array,
    counts: readonly number[],
  ): void {
    if (this.#direct !== null) this.#fit(counts);
    const keys = this.#rowKeys;
    const direct = this.#direct;
    if (direct !== null) {
      if (this.width === 2) {
        /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
        const col0 = ids[0] ?? keys;
        const col1 = ids[1] ?? keys;
        const shift1 = this.#bits[0] ?? 0;
        let cap = this.#hashes.length;
        let countNow = this.count;
        let ca = this.columnIds[0] as Int32Array;
        let cb = this.columnIds[1] as Int32Array;
        if (rows === IDENTITY) {
          for (let i = 0; i < count; i++) {
            const x = col0[i] as number;
            const y = col1[i] as number;
            const slot = x | (y << shift1);
            let g = (direct[slot] as number) - 1;
            if (g < 0) {
              g = countNow++;
              if (g >= cap) {
                cap = this.#growColumns2(countNow, count - i - 1);
                ca = this.columnIds[0] as Int32Array;
                cb = this.columnIds[1] as Int32Array;
              }
              ca[g] = x;
              cb[g] = y;
              direct[slot] = g + 1;
            }
            gids[i] = g;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const i = rows[k] as number;
            const x = col0[i] as number;
            const y = col1[i] as number;
            const slot = x | (y << shift1);
            let g = (direct[slot] as number) - 1;
            if (g < 0) {
              g = countNow++;
              if (g >= cap) {
                cap = this.#growColumns2(countNow, count - k - 1);
                ca = this.columnIds[0] as Int32Array;
                cb = this.columnIds[1] as Int32Array;
              }
              ca[g] = x;
              cb[g] = y;
              direct[slot] = g + 1;
            }
            gids[i] = g;
          }
        }
        this.count = countNow;
        /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
        return;
      }
      if (this.width === 3) {
        this.#assignDirect3(ids, direct, rows, count, gids);
        return;
      }
      if (this.width === 4) {
        this.#assignDirect4(ids, direct, rows, count, gids);
        return;
      }
      // Column by column: each row's direct slot.
      let shift = 0;
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (rows === IDENTITY) {
        for (let c = 0; c < this.width; c++) {
          const column = ids[c] ?? keys;
          if (c === 0) for (let i = 0; i < count; i++) keys[i] = column[i] as number;
          else
            for (let i = 0; i < count; i++) {
              keys[i] = (keys[i] as number) | ((column[i] as number) << shift);
            }
          shift += this.#bits[c] as number;
        }
        for (let i = 0; i < count; i++) {
          const slot = keys[i] as number;
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = this.#newGroup(ids, i, 0);
            direct[slot] = g + 1;
          }
          gids[i] = g;
        }
      } else {
        for (let c = 0; c < this.width; c++) {
          const column = ids[c] ?? keys;
          if (c === 0)
            for (let k = 0; k < count; k++) {
              const i = rows[k] as number;
              keys[i] = column[i] as number;
            }
          else
            for (let k = 0; k < count; k++) {
              const i = rows[k] as number;
              keys[i] = (keys[i] as number) | ((column[i] as number) << shift);
            }
          shift += this.#bits[c] as number;
        }
        for (let k = 0; k < count; k++) {
          const i = rows[k] as number;
          const slot = keys[i] as number;
          let g = (direct[slot] as number) - 1;
          if (g < 0) {
            g = this.#newGroup(ids, i, 0);
            direct[slot] = g + 1;
          }
          gids[i] = g;
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
      return;
    }
    let startK = 0;
    if (this.#primary !== null) {
      const pCol = this.#primaryCol;
      const need = counts[pCol] ?? 0;
      if (need > this.#primary.length) {
        let cap = this.#primary.length;
        while (cap < need) cap *= 2;
        this.#primary = this.memory.int32(this.#primary, cap);
      }
      const primary = this.#primary;
      const dense = rows === IDENTITY;
      let cap = this.#hashes.length;
      let countNow = this.count;
      let collided = -1;
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (this.width === 2) {
        const colP = ids[pCol] ?? keys;
        const oCol = 1 - pCol;
        const colO = ids[oCol] ?? keys;
        let cP = this.columnIds[pCol] as Int32Array;
        let cO = this.columnIds[oCol] as Int32Array;
        if (dense) {
          for (let i = 0; i < count; i++) {
            const pv = colP[i] as number;
            const ov = colO[i] as number;
            const entry = primary[pv] as number;
            if (entry > 0) {
              const g = entry - 1;
              if (cO[g] === ov) {
                gids[i] = g;
                continue;
              }
              collided = i;
              break;
            }
            const g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns2(countNow, count - i - 1);
              cP = this.columnIds[pCol] as Int32Array;
              cO = this.columnIds[oCol] as Int32Array;
            }
            cP[g] = pv;
            cO[g] = ov;
            primary[pv] = g + 1;
            gids[i] = g;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const i = rows[k] as number;
            const pv = colP[i] as number;
            const ov = colO[i] as number;
            const entry = primary[pv] as number;
            if (entry > 0) {
              const g = entry - 1;
              if (cO[g] === ov) {
                gids[i] = g;
                continue;
              }
              collided = k;
              break;
            }
            const g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns2(countNow, count - k - 1);
              cP = this.columnIds[pCol] as Int32Array;
              cO = this.columnIds[oCol] as Int32Array;
            }
            cP[g] = pv;
            cO[g] = ov;
            primary[pv] = g + 1;
            gids[i] = g;
          }
        }
      } else if (this.width === 3) {
        const o1 = pCol === 0 ? 1 : 0;
        const o2 = pCol === 2 ? 1 : 2;
        const colP = ids[pCol] ?? keys;
        const col1 = ids[o1] ?? keys;
        const col2 = ids[o2] ?? keys;
        let cP = this.columnIds[pCol] as Int32Array;
        let c1 = this.columnIds[o1] as Int32Array;
        let c2 = this.columnIds[o2] as Int32Array;
        if (dense) {
          for (let i = 0; i < count; i++) {
            const pv = colP[i] as number;
            const y = col1[i] as number;
            const z = col2[i] as number;
            const entry = primary[pv] as number;
            if (entry > 0) {
              const g = entry - 1;
              if (c1[g] === y && c2[g] === z) {
                gids[i] = g;
                continue;
              }
              collided = i;
              break;
            }
            const g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns3(countNow, count - i - 1);
              cP = this.columnIds[pCol] as Int32Array;
              c1 = this.columnIds[o1] as Int32Array;
              c2 = this.columnIds[o2] as Int32Array;
            }
            cP[g] = pv;
            c1[g] = y;
            c2[g] = z;
            primary[pv] = g + 1;
            gids[i] = g;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const i = rows[k] as number;
            const pv = colP[i] as number;
            const y = col1[i] as number;
            const z = col2[i] as number;
            const entry = primary[pv] as number;
            if (entry > 0) {
              const g = entry - 1;
              if (c1[g] === y && c2[g] === z) {
                gids[i] = g;
                continue;
              }
              collided = k;
              break;
            }
            const g = countNow++;
            if (g >= cap) {
              cap = this.#growColumns3(countNow, count - k - 1);
              cP = this.columnIds[pCol] as Int32Array;
              c1 = this.columnIds[o1] as Int32Array;
              c2 = this.columnIds[o2] as Int32Array;
            }
            cP[g] = pv;
            c1[g] = y;
            c2[g] = z;
            primary[pv] = g + 1;
            gids[i] = g;
          }
        }
      } else if (this.width === 4) {
        collided = this.#assignPrimary4(ids, primary, pCol, rows, count, gids);
        countNow = this.count;
      } else if (this.width === 5) {
        collided = this.#assignPrimary5(ids, primary, pCol, rows, count, gids);
        countNow = this.count;
      } else {
        const width = this.width;
        const colP = ids[pCol] ?? keys;
        const colIds = this.columnIds;
        if (dense) {
          for (let i = 0; i < count; i++) {
            const pv = colP[i] as number;
            const entry = primary[pv] as number;
            if (entry > 0) {
              const g = entry - 1;
              let same = true;
              for (let c = 0; c < width; c++) {
                if (c !== pCol && (colIds[c] as Int32Array)[g] !== (ids[c] as Int32Array)[i]) {
                  same = false;
                  break;
                }
              }
              if (same) {
                gids[i] = g;
                continue;
              }
              collided = i;
              break;
            }
            const g = countNow++;
            if (g >= cap) cap = this.#growColumnsN(countNow, count - i - 1);
            for (let c = 0; c < width; c++) {
              (colIds[c] as Int32Array)[g] = (ids[c] as Int32Array)[i] as number;
            }
            primary[pv] = g + 1;
            gids[i] = g;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const i = rows[k] as number;
            const pv = colP[i] as number;
            const entry = primary[pv] as number;
            if (entry > 0) {
              const g = entry - 1;
              let same = true;
              for (let c = 0; c < width; c++) {
                if (c !== pCol && (colIds[c] as Int32Array)[g] !== (ids[c] as Int32Array)[i]) {
                  same = false;
                  break;
                }
              }
              if (same) {
                gids[i] = g;
                continue;
              }
              collided = k;
              break;
            }
            const g = countNow++;
            if (g >= cap) cap = this.#growColumnsN(countNow, count - k - 1);
            for (let c = 0; c < width; c++) {
              (colIds[c] as Int32Array)[g] = (ids[c] as Int32Array)[i] as number;
            }
            primary[pv] = g + 1;
            gids[i] = g;
          }
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
      this.count = countNow;
      if (collided < 0) return;
      this.#toHash();
      startK = collided;
    }
    if (this.width === 2) {
      const col0 = ids[0] ?? keys;
      const col1 = ids[1] ?? keys;
      const slots = this.#slots;
      if (slots === null) throw new Error("TupleKeys: missing hash slots");
      let slotIds = slots.ids;
      let slotHashes = slots.hashes;
      let mask = slots.mask;
      let limit = (mask + 1) >>> 1;
      let c0 = this.columnIds[0] ?? keys;
      let c1 = this.columnIds[1] ?? keys;
      let hashes = this.#hashes;
      let cap = hashes.length;
      let countNow = this.count;
      const dense = rows === IDENTITY;
      for (let k = startK; k < count; k++) {
        const i = dense ? k : (rows[k] ?? 0);
        const x = col0[i] ?? 0;
        const y = col1[i] ?? 0;
        let h = (Math.imul(Math.imul(0x2545f491 ^ x, 0x9e3779b1) ^ y, 0x9e3779b1) + 1) | 0;
        h ^= h >>> 16;
        h = Math.imul(h, 0x85ebca6b);
        h ^= h >>> 13;
        h = Math.imul(h, 0xc2b2ae35);
        h ^= h >>> 16;
        let s = h & mask;
        let g = -1;
        for (;;) {
          const entry = slotIds[s] ?? 0;
          if (entry === 0) break;
          if (slotHashes[s] === h) {
            const candidate = entry - 1;
            if (c0[candidate] === x && c1[candidate] === y) {
              g = candidate;
              break;
            }
          }
          s = (s + 1) & mask;
        }
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            this.count = countNow;
            const size = 2 * cap;
            hashes = this.#hashes = this.memory.int32(hashes, size);
            c0 = this.columnIds[0] = this.memory.int32(c0, size);
            c1 = this.columnIds[1] = this.memory.int32(c1, size);
            cap = size;
          }
          hashes[g] = h;
          c0[g] = x;
          c1[g] = y;
          slotIds[s] = g + 1;
          slotHashes[s] = h;
          if (countNow > limit) {
            this.count = countNow;
            slots.grow(hashes, countNow, null);
            slotIds = slots.ids;
            slotHashes = slots.hashes;
            mask = slots.mask;
            limit = (mask + 1) >>> 1;
          }
        }
        gids[i] = g;
      }
      this.count = countNow;
      return;
    }
    if (this.width === 3) {
      const col0 = ids[0] ?? keys;
      const col1 = ids[1] ?? keys;
      const col2 = ids[2] ?? keys;
      const slots = this.#slots;
      if (slots === null) throw new Error("TupleKeys: missing hash slots");
      let slotIds = slots.ids;
      let slotHashes = slots.hashes;
      let mask = slots.mask;
      let limit = (mask + 1) >>> 1;
      let c0 = this.columnIds[0] ?? keys;
      let c1 = this.columnIds[1] ?? keys;
      let c2 = this.columnIds[2] ?? keys;
      let hashes = this.#hashes;
      let cap = hashes.length;
      let countNow = this.count;
      const dense = rows === IDENTITY;
      for (let k = startK; k < count; k++) {
        const i = dense ? k : (rows[k] ?? 0);
        const x = col0[i] ?? 0;
        const y = col1[i] ?? 0;
        const z = col2[i] ?? 0;
        let h =
          (Math.imul(
            ((Math.imul(Math.imul(0x2545f491 ^ x, 0x9e3779b1) ^ y, 0x9e3779b1) + 1) ^ z) | 0,
            0x9e3779b1,
          ) +
            2) |
          0;
        h ^= h >>> 16;
        h = Math.imul(h, 0x85ebca6b);
        h ^= h >>> 13;
        h = Math.imul(h, 0xc2b2ae35);
        h ^= h >>> 16;
        let s = h & mask;
        let g = -1;
        for (;;) {
          const entry = slotIds[s] ?? 0;
          if (entry === 0) break;
          if (slotHashes[s] === h) {
            const candidate = entry - 1;
            if (c0[candidate] === x && c1[candidate] === y && c2[candidate] === z) {
              g = candidate;
              break;
            }
          }
          s = (s + 1) & mask;
        }
        if (g < 0) {
          g = countNow++;
          if (g >= cap) {
            this.count = countNow;
            const size = 2 * cap;
            hashes = this.#hashes = this.memory.int32(hashes, size);
            c0 = this.columnIds[0] = this.memory.int32(c0, size);
            c1 = this.columnIds[1] = this.memory.int32(c1, size);
            c2 = this.columnIds[2] = this.memory.int32(c2, size);
            cap = size;
          }
          hashes[g] = h;
          c0[g] = x;
          c1[g] = y;
          c2[g] = z;
          slotIds[s] = g + 1;
          slotHashes[s] = h;
          if (countNow > limit) {
            this.count = countNow;
            slots.grow(hashes, countNow, null);
            slotIds = slots.ids;
            slotHashes = slots.hashes;
            mask = slots.mask;
            limit = (mask + 1) >>> 1;
          }
        }
        gids[i] = g;
      }
      this.count = countNow;
      return;
    }
    // Column by column: each row's running hash, then one probe per row.
    for (let c = 0; c < this.width; c++) {
      const column = ids[c] ?? keys;
      if (c === 0)
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          keys[i] = Math.imul(0x2545f491 ^ (column[i] ?? 0), 0x9e3779b1);
        }
      else
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          keys[i] = Math.imul((keys[i] ?? 0) ^ (column[i] ?? 0), 0x9e3779b1) + c;
        }
    }
    const width = this.width;
    const slots = this.#slots;
    if (slots === null) throw new Error("TupleKeys: missing hash slots");
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      const h = finalize(keys[i] ?? 0);
      let s = h & slots.mask;
      let g = -1;
      for (;;) {
        const entry = slots.ids[s] ?? 0;
        if (entry === 0) break;
        if (slots.hashes[s] === h) {
          const candidate = entry - 1;
          let same = true;
          for (let c = 0; c < width; c++)
            if (this.columnIds[c]?.[candidate] !== ids[c]?.[i]) {
              same = false;
              break;
            }
          if (same) {
            g = candidate;
            break;
          }
        }
        s = (s + 1) & slots.mask;
      }
      if (g < 0) {
        g = this.#newGroup(ids, i, h);
        slots.ids[s] = g + 1;
        slots.hashes[s] = h;
        if (slots.full(this.count)) slots.grow(this.#hashes, this.count, null);
      }
      gids[i] = g;
    }
  }
}

export class GroupTable {
  /** Lookup never admits a value/tuple or grows a translation cache. Complex key
   * scratch belongs to the caller's independently admitted bounded I/O lane. */
  lookup(
    keys: readonly Vector[],
    row: number,
    encode: (key: Vector, row: number) => Uint8Array,
  ): number {
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c],
        key = keys[c];
      if (!column || !key) throw new RangeError("Missing lookup key");
      const id = column.lookup(key, row, encode);
      if (this.#tuple === null) return id;
      if (id < 0) return -1;
      const ids = this.#ids[c];
      if (!ids) throw new Error("Missing tuple scratch");
      ids[row] = id;
    }
    return this.#tuple?.lookup(this.#ids, row) ?? -1;
  }

  /** Includes all new buffers and within-batch geometric resize overlap. */
  growthBytes(
    keys: readonly Vector[],
    rows: number,
    selection?: Selection | null,
    tight = false,
  ): number {
    let bytes = 4096 + (this.#tuple?.growthBytes(rows) ?? 0);
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c],
        key = keys[c];
      if (!column || !key) throw new RangeError("Missing growth key");
      bytes += column.growthBytes(key, rows, selection, tight);
    }
    return bytes;
  }

  /**
   * The most `growthBytes` asks for the first row of a table over fixed-width keys, whatever that
   * row holds. A dictionary's entries come on top of it: a row of one is passed as a constant.
   */
  firstRowBytes(): number {
    let bytes = 4096 + (this.#tuple?.growthBytes(1) ?? 0);
    this.#columns.forEach((column, c) => {
      const type = this.keyTypes[c];
      if (!type) throw new RangeError("Missing key type");
      let most = 0;
      for (const key of oneRowKeys(type)) most = Math.max(most, column.growthBytes(key, 1));
      bytes += most;
    });
    return bytes;
  }

  readonly #memory: Charged;
  readonly #columns: KeyColumn[] = [];
  readonly #tuple: TupleKeys | null = null;
  /** Per key column: this batch's value ids (several keys only). */
  readonly #ids: Int32Array[] = [];
  /** Reusable per-batch view passed to TupleKeys (may alias identity dictionary codes directly). */
  readonly #passIds: Int32Array[] = [];
  /** Reusable per-column distinct counts array (avoids per-batch .map allocation). */
  readonly #counts: number[] = [];
  /** Selected rows using the dictionary-native tuple kernel (diagnostics). */
  dictionaryRows = 0;

  /** Throws (having released everything it took) when a key column cannot be built. */
  constructor(
    readonly keyTypes: readonly PhysicalType[],
    charge: ByteCharge,
    capacity = 2048,
    readonly dictionaryNative = true,
  ) {
    this.#memory = new Charged(charge);
    try {
      for (const type of keyTypes) {
        this.#columns.push(keyColumnFor(type, this.#memory));
        this.#counts.push(0);
      }
      if (keyTypes.length > 1) {
        this.#tuple = new TupleKeys(keyTypes.length, this.#memory, capacity);
        while (this.#ids.length < keyTypes.length) {
          const buf = this.#memory.make(Int32Array, capacity);
          this.#ids.push(buf);
          this.#passIds.push(buf);
        }
      }
    } catch (error) {
      this.close();
      throw error;
    }
  }

  get groupCount(): number {
    return this.#tuple !== null ? this.#tuple.count : (this.#columns[0]?.count ?? 0);
  }

  /**
   * Like `assign`, but when `dictionaryNative` is enabled and the single grouping key is an
   * already-translated identity dictionary with no nulls and no selection, returns `key.codes`
   * directly without copying into `gids`.
   */
  assignOrBorrow(
    keys: readonly Vector[],
    length: number,
    rows: Selection | null,
    gids: Int32Array,
  ): Int32Array {
    if (this.dictionaryNative && this.#columns.length === 1 && rows === null) {
      const a = this.#columns[0];
      const ka = keys[0];
      if (
        a instanceof ByteKeys &&
        ka?.form === "dictionary" &&
        ka.validity === null &&
        ka.dictionary.validity === null &&
        ka.codes.length >= length
      ) {
        a.prepareDictionary(ka);
        if (a.dictionaryIsFullIdentity) {
          this.dictionaryRows += length;
          return ka.codes;
        }
      }
    }
    this.assign(keys, length, rows, gids);
    return gids;
  }

  /** Writes the group id of each active row into `gids[row]`, creating groups for new keys. */
  assign(keys: readonly Vector[], length: number, rows: Selection | null, gids: Int32Array): void {
    const a = this.#columns[0],
      b = this.#columns[1],
      c = this.#columns[2],
      ka = keys[0],
      kb = keys[1],
      kc = keys[2];
    if (
      this.dictionaryNative &&
      this.#columns.length === 2 &&
      this.#tuple !== null &&
      this.#tuple.primaryCol >= 0
    ) {
      if (
        this.#tuple.primaryCol === 1 &&
        a instanceof ByteKeys &&
        b !== undefined &&
        ka?.form === "dictionary" &&
        kb?.form === "flat" &&
        ka.validity === null &&
        ka.dictionary.validity === null &&
        kb.validity === null
      ) {
        if (b instanceof NumberKeys && kb.data.layout === "f64" && b.directTable !== null) {
          const ac = a.prepareDictionary(ka);
          const rRows = rows === null ? IDENTITY : rows.rows;
          const rCount = rows === null ? length : rows.count;
          if (
            this.#tuple.probeDictAndDirectF64Primary(
              ac,
              ka.codes,
              a.dictionaryIsFullIdentity,
              b.directTable,
              b.directBase,
              kb.data.values,
              true,
              rRows,
              rCount,
              gids,
            )
          ) {
            this.dictionaryRows += rCount;
            return;
          }
        } else if (b instanceof Int32Keys && kb.data.layout === "i32" && b.directTable !== null) {
          const ac = a.prepareDictionary(ka);
          const rRows = rows === null ? IDENTITY : rows.rows;
          const rCount = rows === null ? length : rows.count;
          if (
            this.#tuple.probeDictAndDirectI32Primary(
              ac,
              ka.codes,
              a.dictionaryIsFullIdentity,
              b.directTable,
              b.directBase,
              kb.data.values,
              true,
              rRows,
              rCount,
              gids,
            )
          ) {
            this.dictionaryRows += rCount;
            return;
          }
        }
      } else if (
        this.#tuple.primaryCol === 0 &&
        b instanceof ByteKeys &&
        a !== undefined &&
        kb?.form === "dictionary" &&
        ka?.form === "flat" &&
        kb.validity === null &&
        kb.dictionary.validity === null &&
        ka.validity === null
      ) {
        if (a instanceof NumberKeys && ka.data.layout === "f64" && a.directTable !== null) {
          const bc = b.prepareDictionary(kb);
          const rRows = rows === null ? IDENTITY : rows.rows;
          const rCount = rows === null ? length : rows.count;
          if (
            this.#tuple.probeDictAndDirectF64Primary(
              bc,
              kb.codes,
              b.dictionaryIsFullIdentity,
              a.directTable,
              a.directBase,
              ka.data.values,
              false,
              rRows,
              rCount,
              gids,
            )
          ) {
            this.dictionaryRows += rCount;
            return;
          }
        } else if (a instanceof Int32Keys && ka.data.layout === "i32" && a.directTable !== null) {
          const bc = b.prepareDictionary(kb);
          const rRows = rows === null ? IDENTITY : rows.rows;
          const rCount = rows === null ? length : rows.count;
          if (
            this.#tuple.probeDictAndDirectI32Primary(
              bc,
              kb.codes,
              b.dictionaryIsFullIdentity,
              a.directTable,
              a.directBase,
              ka.data.values,
              false,
              rRows,
              rCount,
              gids,
            )
          ) {
            this.dictionaryRows += rCount;
            return;
          }
        }
      }
    }
    if (
      this.dictionaryNative &&
      this.#columns.length === 2 &&
      this.#tuple?.direct &&
      a instanceof ByteKeys &&
      b instanceof ByteKeys &&
      ka?.form === "dictionary" &&
      kb?.form === "dictionary" &&
      ka.validity === null &&
      kb.validity === null &&
      ka.dictionary.validity === null &&
      kb.dictionary.validity === null
    ) {
      const aMap = a.prepareDictionary(ka);
      const bMap = b.prepareDictionary(kb);
      const remA = a.dictionaryUntranslated;
      const remB = b.dictionaryUntranslated;
      if ((remA > 0 || remB > 0) && this.#tuple.fitsCurrent2(a.count + remA, b.count + remB)) {
        this.#tuple.dictionaries2Lazy(
          a,
          b,
          aMap,
          bMap,
          ka.dictionary.data,
          kb.dictionary.data,
          ka.codes,
          kb.codes,
          a.dictionaryIsFullIdentity,
          b.dictionaryIsFullIdentity,
          rows === null ? IDENTITY : rows.rows,
          rows === null ? length : rows.count,
          gids,
        );
        this.dictionaryRows += rows === null ? length : rows.count;
        return;
      }
      const ac = a.dictionaryIds(ka, length, rows),
        bc = b.dictionaryIds(kb, length, rows);
      if (
        this.#tuple.dictionaries2(
          ac,
          bc,
          ka.codes,
          kb.codes,
          [a.count, b.count],
          rows === null ? IDENTITY : rows.rows,
          rows === null ? length : rows.count,
          gids,
          a.dictionaryIsIdentity && b.dictionaryIsIdentity,
        )
      ) {
        this.dictionaryRows += rows === null ? length : rows.count;
        return;
      }
    }
    if (
      this.dictionaryNative &&
      this.#columns.length === 2 &&
      this.#tuple?.direct &&
      a instanceof ByteKeys &&
      b !== undefined &&
      ka?.form === "dictionary" &&
      kb !== undefined &&
      ka.validity === null &&
      ka.dictionary.validity === null
    ) {
      // Single-pass fused probe when the numeric key and tuple table are already direct-mapped.
      if (
        kb.form === "flat" &&
        kb.validity === null &&
        this.#tuple.fitsCurrent2(a.count, b.count)
      ) {
        if (b instanceof NumberKeys && kb.data.layout === "f64" && b.directTable !== null) {
          const ac = a.prepareDictionary(ka);
          const rRows = rows === null ? IDENTITY : rows.rows;
          const rCount = rows === null ? length : rows.count;
          if (
            this.#tuple.probeDictAndDirectF64(
              ac,
              ka.codes,
              a.dictionaryIsFullIdentity,
              b.directTable,
              b.directBase,
              kb.data.values,
              true,
              rRows,
              rCount,
              gids,
            )
          ) {
            this.dictionaryRows += rCount;
            return;
          }
        } else if (b instanceof Int32Keys && kb.data.layout === "i32" && b.directTable !== null) {
          const ac = a.prepareDictionary(ka);
          const rRows = rows === null ? IDENTITY : rows.rows;
          const rCount = rows === null ? length : rows.count;
          if (
            this.#tuple.probeDictAndDirectI32(
              ac,
              ka.codes,
              a.dictionaryIsFullIdentity,
              b.directTable,
              b.directBase,
              kb.data.values,
              true,
              rRows,
              rCount,
              gids,
            )
          ) {
            this.dictionaryRows += rCount;
            return;
          }
        }
      }
      const ac = a.dictionaryIds(ka, length, rows);
      const idsB = this.#ids[1];
      if (idsB !== undefined) {
        b.assign(kb, length, rows, idsB);
        if (
          this.#tuple.dictAndIds2(
            ac,
            ka.codes,
            a.dictionaryIsIdentity,
            idsB,
            true,
            [a.count, b.count],
            rows === null ? IDENTITY : rows.rows,
            rows === null ? length : rows.count,
            gids,
          )
        ) {
          this.dictionaryRows += rows === null ? length : rows.count;
          return;
        }
        // Tuple switched to hash; finish populating ids[0] from the already-translated dictionary.
        const idsA = this.#ids[0];
        if (idsA !== undefined) {
          const rCount = rows === null ? length : rows.count;
          const codes = ka.codes;
          if (rows === null) {
            if (a.dictionaryIsIdentity) idsA.set(codes.subarray(0, rCount));
            else for (let i = 0; i < rCount; i++) idsA[i] = ac[codes[i] ?? 0] ?? 0;
          } else {
            const selRows = rows.rows;
            if (a.dictionaryIsIdentity)
              for (let k = 0; k < rCount; k++) {
                const r = selRows[k] ?? 0;
                idsA[r] = codes[r] ?? 0;
              }
            else
              for (let k = 0; k < rCount; k++) {
                const r = selRows[k] ?? 0;
                idsA[r] = ac[codes[r] ?? 0] ?? 0;
              }
          }
          this.#tuple.assign(this.#ids, rows === null ? IDENTITY : rows.rows, rCount, gids, [
            a.count,
            b.count,
          ]);
          return;
        }
      }
    }
    if (
      this.dictionaryNative &&
      this.#columns.length === 2 &&
      this.#tuple?.direct &&
      b instanceof ByteKeys &&
      a !== undefined &&
      kb?.form === "dictionary" &&
      ka !== undefined &&
      kb.validity === null &&
      kb.dictionary.validity === null
    ) {
      if (
        ka.form === "flat" &&
        ka.validity === null &&
        this.#tuple.fitsCurrent2(a.count, b.count)
      ) {
        if (a instanceof NumberKeys && ka.data.layout === "f64" && a.directTable !== null) {
          const bc = b.prepareDictionary(kb);
          const rRows = rows === null ? IDENTITY : rows.rows;
          const rCount = rows === null ? length : rows.count;
          if (
            this.#tuple.probeDictAndDirectF64(
              bc,
              kb.codes,
              b.dictionaryIsFullIdentity,
              a.directTable,
              a.directBase,
              ka.data.values,
              false,
              rRows,
              rCount,
              gids,
            )
          ) {
            this.dictionaryRows += rCount;
            return;
          }
        } else if (a instanceof Int32Keys && ka.data.layout === "i32" && a.directTable !== null) {
          const bc = b.prepareDictionary(kb);
          const rRows = rows === null ? IDENTITY : rows.rows;
          const rCount = rows === null ? length : rows.count;
          if (
            this.#tuple.probeDictAndDirectI32(
              bc,
              kb.codes,
              b.dictionaryIsFullIdentity,
              a.directTable,
              a.directBase,
              ka.data.values,
              false,
              rRows,
              rCount,
              gids,
            )
          ) {
            this.dictionaryRows += rCount;
            return;
          }
        }
      }
      const bc = b.dictionaryIds(kb, length, rows);
      const idsA = this.#ids[0];
      if (idsA !== undefined) {
        a.assign(ka, length, rows, idsA);
        if (
          this.#tuple.dictAndIds2(
            bc,
            kb.codes,
            b.dictionaryIsIdentity,
            idsA,
            false,
            [a.count, b.count],
            rows === null ? IDENTITY : rows.rows,
            rows === null ? length : rows.count,
            gids,
          )
        ) {
          this.dictionaryRows += rows === null ? length : rows.count;
          return;
        }
        const idsB = this.#ids[1];
        if (idsB !== undefined) {
          const rCount = rows === null ? length : rows.count;
          const codes = kb.codes;
          if (rows === null) {
            if (b.dictionaryIsIdentity) idsB.set(codes.subarray(0, rCount));
            else for (let i = 0; i < rCount; i++) idsB[i] = bc[codes[i] ?? 0] ?? 0;
          } else {
            const selRows = rows.rows;
            if (b.dictionaryIsIdentity)
              for (let k = 0; k < rCount; k++) {
                const r = selRows[k] ?? 0;
                idsB[r] = codes[r] ?? 0;
              }
            else
              for (let k = 0; k < rCount; k++) {
                const r = selRows[k] ?? 0;
                idsB[r] = bc[codes[r] ?? 0] ?? 0;
              }
          }
          this.#tuple.assign(this.#ids, rows === null ? IDENTITY : rows.rows, rCount, gids, [
            a.count,
            b.count,
          ]);
          return;
        }
      }
    }
    if (
      this.dictionaryNative &&
      this.#columns.length === 3 &&
      this.#tuple?.direct &&
      a instanceof ByteKeys &&
      b instanceof ByteKeys &&
      c instanceof ByteKeys &&
      ka?.form === "dictionary" &&
      kb?.form === "dictionary" &&
      kc?.form === "dictionary" &&
      ka.validity === null &&
      kb.validity === null &&
      kc.validity === null &&
      ka.dictionary.validity === null &&
      kb.dictionary.validity === null &&
      kc.dictionary.validity === null
    ) {
      const ac = a.dictionaryIds(ka, length, rows),
        bc = b.dictionaryIds(kb, length, rows),
        cc = c.dictionaryIds(kc, length, rows);
      if (
        this.#tuple.dictionaries(
          ac,
          bc,
          cc,
          ka.codes,
          kb.codes,
          kc.codes,
          [a.count, b.count, c.count],
          rows === null ? IDENTITY : rows.rows,
          rows === null ? length : rows.count,
          gids,
          a.dictionaryIsIdentity && b.dictionaryIsIdentity && c.dictionaryIsIdentity,
        )
      ) {
        this.dictionaryRows += rows === null ? length : rows.count;
        return;
      }
    }
    if (this.#tuple === null) {
      const column = this.#columns[0];
      const key = keys[0];
      if (column === undefined || key === undefined) throw new RangeError("Group key 0 missing");
      column.assign(key, length, rows, gids);
      return;
    }
    const cols = this.#columns;
    const ids = this.#ids;
    const passIds = this.#passIds;
    const counts = this.#counts;
    for (let col = 0; col < cols.length; col++) {
      const column = cols[col];
      const key = keys[col];
      const dst = ids[col];
      if (column === undefined || key === undefined || dst === undefined)
        throw new RangeError(`Group key ${String(col)} missing`);
      if (
        this.dictionaryNative &&
        column instanceof ByteKeys &&
        key.form === "dictionary" &&
        key.validity === null &&
        key.dictionary.validity === null
      ) {
        const map = column.dictionaryIds(key, length, rows);
        if (column.dictionaryIsIdentity) {
          passIds[col] = key.codes;
          counts[col] = column.count;
          continue;
        }
        const codes = key.codes;
        /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
        if (rows === null) {
          for (let i = 0; i < length; i++) dst[i] = map[codes[i] as number] as number;
        } else {
          const selRows = rows.rows;
          const selCount = rows.count;
          for (let k = 0; k < selCount; k++) {
            const r = selRows[k] as number;
            dst[r] = map[codes[r] as number] as number;
          }
        }
        /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
        passIds[col] = dst;
        counts[col] = column.count;
        continue;
      }
      column.assign(key, length, rows, dst);
      passIds[col] = dst;
      counts[col] = column.count;
    }
    this.#tuple.assign(
      passIds,
      rows === null ? IDENTITY : rows.rows,
      rows === null ? length : rows.count,
      gids,
      counts,
    );
  }

  #column(c: number): [KeyColumn, PhysicalType, Int32Array | null] {
    const column = this.#columns[c];
    const type = this.keyTypes[c];
    if (column === undefined || type === undefined)
      throw new RangeError(`No key column ${String(c)}`);
    if (this.#tuple === null) return [column, type, null];
    const ids = this.#tuple.columnIds[c];
    if (ids === undefined) throw new RangeError(`No key column ${String(c)}`);
    return [column, type, ids];
  }

  /** What key column `c` did, when it is an int32 column (diagnostics, tests). */
  keyHistory(c: number): ReadonlySet<Int32KeyEvent> {
    return this.#columns[c]?.history ?? new Set();
  }

  /** Whether composite keys are direct-mapped (false for one key or once hashing). */
  get directMapped(): boolean {
    return this.#tuple?.direct ?? false;
  }

  /** An upper bound of the bytes `emitKey(c, from, count)` allocates. */
  keyBytes(c: number, from: number, count: number): number {
    const [column, type, ids] = this.#column(c);
    return ids === null
      ? column.outputBytes(type, from, count, null)
      : column.outputBytes(type, 0, count, ids.subarray(from, from + count));
  }

  /** Key column `c` of groups [from, from + count). */
  emitKey(c: number, from: number, count: number): FlatVector {
    const [column, type, ids] = this.#column(c);
    if (ids === null) return column.emit(type, from, count, null);
    return column.emit(type, 0, count, ids.subarray(from, from + count));
  }

  /** Upper bound for `emitKeyVector(c, from, count)` (may return a zero-copy dictionary view). */
  keyVectorBytes(c: number, from: number, count: number): number {
    const [column, type, ids] = this.#column(c);
    if (ids === null) return column.outputBytes(type, from, count, null);
    const slice = ids.subarray(from, from + count);
    return column.outputVectorBytes !== undefined
      ? column.outputVectorBytes(type, 0, count, slice)
      : column.outputBytes(type, 0, count, slice);
  }

  /** Key column `c` of groups [from, from + count), preserving dictionary form when compact. */
  emitKeyVector(c: number, from: number, count: number): Vector {
    const [column, type, ids] = this.#column(c);
    if (ids === null) return column.emit(type, from, count, null);
    const slice = ids.subarray(from, from + count);
    return column.emitVector !== undefined
      ? column.emitVector(type, 0, count, slice)
      : column.emit(type, 0, count, slice);
  }

  /** Direct read-only ranking view for single-key GroupTopN. */
  rankKey(c: number): RankColumn | null {
    if (this.#tuple !== null) return null;
    return this.#columns[c]?.rankColumn?.() ?? null;
  }

  /** Upper bound of bytes `emitKeyAt(c, ids)` allocates for single-key selected group ids. */
  keyBytesAt(c: number, ids: Int32Array): number {
    const [column, type, tupleIds] = this.#column(c);
    if (tupleIds !== null) throw new Error("keyBytesAt requires a single group key");
    return column.outputBytes(type, 0, ids.length, ids);
  }

  /** Key column `c` of selected single-key group ids `ids`. */
  emitKeyAt(c: number, ids: Int32Array): FlatVector {
    const [column, type, tupleIds] = this.#column(c);
    if (tupleIds !== null) throw new Error("emitKeyAt requires a single group key");
    return column.emit(type, 0, ids.length, ids);
  }

  close(): void {
    for (const column of this.#columns) column.close();
    this.#memory.close();
  }
}
