/**
 * Column storage for memtables: one `ColumnChunk` per column per `MEMORY_CHUNK_ROWS` rows,
 * append-only, in the column's exact physical layout (vector/vector.ts), so a chunk is handed to
 * readers as a zero-copy `FlatVector` view.
 *
 * ## Immutability by append-only discipline
 * Slots below a chunk's `length` are never rewritten. Appends write past it; a rollback truncates
 * only rows no reader can see (pending rows of the open transaction, snapshot.ts). When a chunk
 * must change representation (an int64 value outside the f64-safe range, a decimal coefficient past
 * int64, the first null, a varlen arena that is full), it allocates new arrays and copies; views
 * already handed out keep the old arrays, whose slots are still exactly right for their length.
 * `append` borrows its source only until it returns or throws. Its reusable source slot is cleared
 * on both exits: owned chunk views keep copied arrays, never a previous producer's entire batch.
 *
 * ## Frame column codec (`encodeColumn` / `decodeColumn`)
 * The write path's log body stores inserted rows column by column (format/log-frame.ts
 * `TableChange.inserts.columns`): a layout tag, a validity bitmap (or none), then the layout's raw
 * little-endian arrays. Decoding yields a fresh `FlatVector` that replay appends like any batch.
 */
import { decodeColumnBytes } from "../vector/column-codec.js";
import { DURABLE_CODECS } from "../durable-format.js";
import { StoreCorruptionError } from "../storage/contract.js";
import { layoutOf, type PhysicalType } from "../types.js";
import { UnsupportedPlanError } from "../errors.js";
import { OBJECT_OVERHEAD_BYTES } from "../memory-values.js";
import { INT128_MAX, INT128_MIN, int128At, setInt128 } from "../vector/int128.js";
import { MAX_SAFE as SHARED_MAX_SAFE } from "../vector/int64.js";
import {
  dataBytes,
  DecimalSpecial,
  type FlatVector,
  type Int64Values,
  type Validity,
  type Vector,
  type VectorData,
} from "../vector/vector.js";
import {
  ByteReader,
  ByteWriter,
  type ByteSink,
  charged,
  copyRange,
  need as sharedNeed,
  UNCHARGED as SHARED_UNCHARGED,
  type Charge,
} from "./bytes.js";

export const MEMORY_CHUNK_ROWS = 2048;

/** A borrowed source slot: flat exists only during append; index −1 denotes a null value. */
export interface SourceSlot {
  flat: FlatVector | null;
  index: number;
}

const bitValid = (validity: Validity | null, row: number): boolean =>
  validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;

/** Resolves row `row` of any vector form to a flat slot (index −1 for null). */
export function sourceSlot(
  vector: Vector,
  row: number,
  out: SourceSlot,
): asserts out is SourceSlot & { flat: FlatVector } {
  if (vector.form === "flat") {
    out.flat = vector;
    out.index = bitValid(vector.validity, row) ? row : -1;
  } else if (vector.form === "constant") {
    out.flat = vector.value;
    out.index = bitValid(vector.value.validity, 0) ? 0 : -1;
  } else {
    out.flat = vector.dictionary;
    out.index = bitValid(vector.validity, row) ? (vector.codes[row] ?? 0) : -1;
  }
}

/** Is row `row` of `vector` null? */
export function isNullAt(vector: Vector, row: number): boolean {
  if (vector.form === "flat") return !bitValid(vector.validity, row);
  if (vector.form === "constant") return !bitValid(vector.value.validity, 0);
  return !bitValid(vector.validity, row);
}

type DecimalData = Extract<VectorData, { layout: "decimal" }>;

/** One column's slots for one chunk of rows. */
import {
  LARGE_VALUE_BYTES as SHARED_LARGE_VALUE_BYTES,
  MAX_VALUE_BYTES as SHARED_MAX_VALUE_BYTES,
  partCount,
  pointerBytes,
} from "../page/large-value.js";
import { ExecutionError } from "../exec/errors.js";

// Module-local copies of imported bindings read inside per-row loops. A local binding is a
// plain constant load; an imported one is a live-binding read on every iteration, which V8 does
// not hoist out of the loop (and is a getter call under SSR-style module transforms).
const UNCHARGED = SHARED_UNCHARGED;
const need = sharedNeed;
const LARGE_VALUE_BYTES = SHARED_LARGE_VALUE_BYTES;
const MAX_VALUE_BYTES = SHARED_MAX_VALUE_BYTES;
const MAX_SAFE = SHARED_MAX_SAFE;

/**
 * 54000 (program_limit_exceeded): a text, bytea, json or array value whose stored bytes pass
 * `MAX_VALUE_BYTES` (page/large-value.ts, 64 MiB), the most one page slot's out-of-line value may
 * hold. A flush could never write such a row (page/writer.ts refuses it), so the write path refuses
 * it before the row exists: an acknowledged write never fails its flush.
 */
export function valueTooLarge(bytes: number, column?: string): ExecutionError {
  const what = column === undefined ? "a value" : `a value of column "${column}"`;
  return new ExecutionError(
    `${what} is ${String(bytes)} bytes, past the ${String(MAX_VALUE_BYTES)}-byte limit of a stored value`,
    "MINNOW_VALUE_TOO_LARGE",
    "54000",
  );
}

/**
 * Refuses (`valueTooLarge`) a variable-length value of `vector` longer than `MAX_VALUE_BYTES` among
 * rows `rows[0 … count)` (positions `0 … count` when null). Other layouts pass. A vector whose
 * every value together fits is accepted without a per-row walk.
 */
export function checkValueBytes(
  vector: Vector,
  rows: ArrayLike<number> | null,
  count: number,
  column?: string,
): void {
  const flat =
    vector.form === "flat" ? vector : vector.form === "constant" ? vector.value : vector.dictionary;
  const data = flat.data;
  if (data.layout !== "varlen") return;
  const offsets = data.offsets;
  if ((offsets[flat.length] ?? 0) - (offsets[0] ?? 0) <= MAX_VALUE_BYTES) return;
  for (let k = 0; k < count; k++) {
    const row = rows === null ? k : (rows[k] ?? 0);
    if (isNullAt(vector, row)) continue;
    const index =
      vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] ?? 0);
    const bytes = (offsets[index + 1] ?? 0) - (offsets[index] ?? 0);
    if (bytes > MAX_VALUE_BYTES) throw valueTooLarge(bytes, column);
  }
}

export class ColumnChunk {
  readonly type: PhysicalType;
  readonly layout: ReturnType<typeof layoutOf>;
  length = 0;
  nullCount = 0;
  validity: Validity | null = null;
  // One of these is in use, by layout.
  bools: Uint8Array | null = null;
  i32: Int32Array | null = null;
  f64: Float64Array | null = null;
  f32: Float32Array | null = null;
  /** int64 layout, interval micros, decimal coefficients (safe / int64 tiers). */
  safe: Float64Array | null = null;
  big: BigInt64Array | null = null;
  /** Decimal coefficients past int64. */
  limbs: Uint32Array | null = null;
  /** Decimal: per-slot scales (unconstrained NUMERIC), or null for the declared scale. */
  scales: Uint16Array | null = null;
  specials: Uint8Array | null = null;
  /** varlen */
  arena: Uint8Array | null = null;
  offsets: Int32Array | null = null;
  /** fixed16 */
  fixed: Uint8Array | null = null;
  months: Int32Array | null = null;
  days: Int32Array | null = null;
  readonly #slot: SourceSlot;
  readonly #charge: Charge;
  /** Bytes charged for this chunk's arrays. */
  chargedBytes = 0;
  #pageBoundsValid = false;
  #pageBytes = 0;
  #pageMaximum = 0;
  #dictionaryBytes = 0;
  #largeValues = 0;

  /** `charge` pays for every array before it is allocated (memtables pass their counter). */
  constructor(type: PhysicalType, charge: Charge = UNCHARGED) {
    this.type = type;
    this.layout = layoutOf(type);
    this.#charge = charge;
    const n = MEMORY_CHUNK_ROWS;
    this.#take(initialBytes(this.layout, type));
    switch (this.layout) {
      case "bool":
        this.bools = new Uint8Array(n);
        break;
      case "i32":
        this.i32 = new Int32Array(n);
        break;
      case "f64":
        if (type.kind === "locator") throw new TypeError("Locators are never stored");
        this.f64 = new Float64Array(n);
        break;
      case "f32":
        this.f32 = new Float32Array(n);
        break;
      case "int64":
        this.safe = new Float64Array(n);
        break;
      case "decimal":
        this.safe = new Float64Array(n);
        if (type.kind === "decimal" && type.scale === null) this.scales = new Uint16Array(n);
        break;
      case "varlen":
        this.arena = new Uint8Array(256);
        this.offsets = new Int32Array(n + 1);
        break;
      case "fixed16":
        this.fixed = new Uint8Array(n * 16);
        break;
      case "interval":
        this.months = new Int32Array(n);
        this.days = new Int32Array(n);
        this.safe = new Float64Array(n);
        break;
    }
    this.#slot = { flat: null, index: -1 };
  }

  get full(): boolean {
    return this.length >= MEMORY_CHUNK_ROWS;
  }

  /**
   * What a later append may still allocate in this chunk outside its arena, at most: the first
   * NULL's bitmap (`#setNull`), an integer's widening to int64 (both arrays live while it copies)
   * and a decimal's widening to int128 and its specials. Each is charged before it exists.
   */
  get lazyBytes(): number {
    const n = MEMORY_CHUNK_ROWS;
    let bytes = this.validity === null ? n / 8 : 0;
    if (this.safe !== null && this.big === null) bytes += n * 8;
    if (this.layout === "decimal")
      bytes += (this.limbs === null ? n * 16 : 0) + (this.specials === null ? n : 0);
    return bytes;
  }

  #take(bytes: number): void {
    charged(this.#charge, bytes);
    this.chargedBytes += bytes;
  }

  #give(bytes: number): void {
    this.#charge.free(bytes);
    this.chargedBytes -= bytes;
  }

  /** Returns every charged byte (the chunk's arrays are no longer the memtable's). */
  releaseCharge(): void {
    this.#give(this.chargedBytes);
  }

  /** Bytes the chunk's arrays hold (for memtable accounting). */
  get bytes(): number {
    let total = this.validity?.byteLength ?? 0;
    for (const array of [
      this.bools,
      this.i32,
      this.f64,
      this.f32,
      this.safe,
      this.big,
      this.limbs,
      this.scales,
      this.specials,
      this.arena,
      this.offsets,
      this.fixed,
      this.months,
      this.days,
    ])
      if (array !== null) total += array.byteLength;
    return total;
  }

  #setNull(slot: number): void {
    if (this.validity === null) {
      this.#take(MEMORY_CHUNK_ROWS / 8);
      const words = new Uint32Array(MEMORY_CHUNK_ROWS / 32);
      words.fill(0xffff_ffff);
      this.validity = words;
    }
    const word = slot >>> 5;
    this.validity[word] = (this.validity[word] ?? 0) & ~(1 << (slot & 31));
    this.nullCount += 1;
  }

  /** A new validity bitmap whose slot is valid again (a truncate re-opened it). */
  #setValid(slot: number): void {
    if (this.validity === null) return;
    if (bitValid(this.validity, slot)) return;
    const copy = this.validity.slice();
    copy[slot >>> 5] = (copy[slot >>> 5] ?? 0) | (1 << (slot & 31));
    this.validity = copy;
  }

  /** Ensures bits `[at, at + count)` are valid (1), copying `this.validity` once only if any
   * bit in the range was cleared by a prior rolled-back append. */
  #ensureValidRange(at: number, count: number): void {
    if (this.validity === null || count <= 0) return;
    let copy: Uint32Array | null = null;
    const end = at + count;
    for (let slot = at; slot < end;) {
      const word = slot >>> 5;
      const bit = slot & 31;
      const take = Math.min(32 - bit, end - slot);
      const mask = take === 32 ? 0xffff_ffff : (((1 << take) - 1) << bit) >>> 0;
      const current = (copy ?? this.validity)[word] ?? 0;
      if ((current & mask) !== mask) {
        copy ??= this.validity.slice();
        copy[word] = (current | mask) >>> 0;
      }
      slot += take;
    }
    if (copy !== null) this.validity = copy;
  }

  /** Copies validity bits for `[from, to)` from `srcValidity` into `[at, at + count)` and updates
   * `nullCount`. Allocates `this.validity` when `nulls > 0 && this.validity === null`; copies
   * `this.validity` once if any existing 0-bit flips to 1. */
  #applyValidity(
    srcValidity: Uint32Array,
    rows: Uint16Array | null,
    from: number,
    to: number,
    at: number,
    nulls: number,
  ): void {
    const count = to - from;
    if (nulls === 0) {
      this.#ensureValidRange(at, count);
      return;
    }
    let words = this.validity;
    let copied = false;
    if (words === null) {
      this.#take(MEMORY_CHUNK_ROWS / 8);
      words = new Uint32Array(MEMORY_CHUNK_ROWS / 32);
      words.fill(0xffff_ffff);
      this.validity = words;
      copied = true;
    }
    if (rows === null && (from & 31) === 0 && (at & 31) === 0) {
      const fullWords = count >>> 5;
      const srcWordBase = from >>> 5;
      const dstWordBase = at >>> 5;
      for (let w = 0; w < fullWords; w++) {
        const srcW = (srcValidity[srcWordBase + w] ?? 0) >>> 0;
        const dstIdx = dstWordBase + w;
        const cur = (words[dstIdx] ?? 0) >>> 0;
        if ((~cur & srcW) !== 0 && !copied) {
          words = words.slice();
          this.validity = words;
          copied = true;
        }
        words[dstIdx] = srcW;
      }
      for (let k = fullWords << 5; k < count; k++) {
        const valid = bitValid(srcValidity, from + k);
        const slot = at + k;
        const word = slot >>> 5;
        const bit = 1 << (slot & 31);
        const cur = words[word] ?? 0;
        if (valid) {
          if ((cur & bit) === 0) {
            if (!copied) {
              words = words.slice();
              this.validity = words;
              copied = true;
            }
            words[word] = (cur | bit) >>> 0;
          }
        } else {
          words[word] = (cur & ~bit) >>> 0;
        }
      }
      this.nullCount += nulls;
      return;
    }
    for (let k = 0; k < count; k++) {
      const r = rows === null ? from + k : (rows[from + k] ?? 0);
      const valid = bitValid(srcValidity, r);
      const slot = at + k;
      const word = slot >>> 5;
      const bit = 1 << (slot & 31);
      const cur = words[word] ?? 0;
      if (valid) {
        if ((cur & bit) === 0) {
          if (!copied) {
            words = words.slice();
            this.validity = words;
            copied = true;
          }
          words[word] = (cur | bit) >>> 0;
        }
      } else {
        words[word] = (cur & ~bit) >>> 0;
      }
    }
    this.nullCount += nulls;
  }

  /**
   * Appends rows of `vector`: `rows[from … to)` when `rows` is given, else physical rows
   * `from … to`. The caller has checked the type. Returns nothing; throws `UnsupportedPlanError`
   * (0A000) for a value the memtable cannot store (a decimal coefficient past 128 bits), leaving
   * the slots before it appended (`Memtable.append` takes them back).
   */
  append(vector: Vector, rows: Uint16Array | null, from: number, to: number): void {
    const count = to - from;
    if (
      count > 0 &&
      vector.form === "flat" &&
      this.length + count <= MEMORY_CHUNK_ROWS &&
      (rows === null ? to <= vector.length : to <= rows.length)
    ) {
      const data = vector.data;
      const at = this.length;
      const srcValidity = vector.validity;
      if (srcValidity === null) {
        switch (data.layout) {
          case "f64": {
            const dst = need(this.f64);
            const src = data.values;
            this.#ensureValidRange(at, count);
            if (rows === null) dst.set(src.subarray(from, to), at);
            else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
            this.length = at + count;
            this.#pageBoundsValid = false;
            return;
          }
          case "i32": {
            const dst = need(this.i32);
            const src = data.values;
            this.#ensureValidRange(at, count);
            if (rows === null) dst.set(src.subarray(from, to), at);
            else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
            this.length = at + count;
            this.#pageBoundsValid = false;
            return;
          }
          case "f32": {
            const dst = need(this.f32);
            const src = data.values;
            this.#ensureValidRange(at, count);
            if (rows === null) dst.set(src.subarray(from, to), at);
            else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
            this.length = at + count;
            this.#pageBoundsValid = false;
            return;
          }
          case "bool": {
            const dst = need(this.bools);
            const src = data.values;
            this.#ensureValidRange(at, count);
            if (rows === null) dst.set(src.subarray(from, to), at);
            else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
            this.length = at + count;
            this.#pageBoundsValid = false;
            return;
          }
          case "int64": {
            if (data.values.repr === "safe" && this.big === null) {
              const dst = need(this.safe);
              const src = data.values.values;
              this.#ensureValidRange(at, count);
              if (rows === null) dst.set(src.subarray(from, to), at);
              else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
              this.length = at + count;
              this.#pageBoundsValid = false;
              return;
            }
            break;
          }
          case "decimal": {
            const scale = data.scale;
            if (
              scale !== null &&
              data.specials === null &&
              data.coefficients.repr === "safe" &&
              this.limbs === null &&
              this.big === null &&
              this.specials === null &&
              (this.scales !== null ||
                (this.type.kind === "decimal" &&
                  this.type.scale !== null &&
                  scale === Math.max(0, this.type.scale)))
            ) {
              const dst = need(this.safe);
              const src = data.coefficients.values;
              this.#ensureValidRange(at, count);
              if (rows === null) dst.set(src.subarray(from, to), at);
              else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
              if (this.scales !== null) this.scales.fill(scale, at, at + count);
              this.length = at + count;
              this.#pageBoundsValid = false;
              return;
            }
            break;
          }
          case "varlen": {
            if (rows === null) this.#appendDenseBytes(data.bytes, data.offsets, from, to);
            else this.#appendSelectedBytes(data.bytes, data.offsets, rows, from, to);
            this.#ensureValidRange(at, count);
            this.#pageBoundsValid = false;
            return;
          }
          default:
            break;
        }
      } else {
        // Flat vector with validity bitmap: fast bulk path for fixed-width and varlen layouts.
        const countNulls = (): number => {
          let nulls = 0;
          if (rows === null && (from & 31) === 0) {
            const fullWords = count >>> 5;
            const wordBase = from >>> 5;
            for (let w = 0; w < fullWords; w++) {
              let inv = ~(srcValidity[wordBase + w] ?? 0);
              if (inv !== 0) {
                inv -= (inv >>> 1) & 0x5555_5555;
                inv = (inv & 0x3333_3333) + ((inv >>> 2) & 0x3333_3333);
                nulls += (((inv + (inv >>> 4)) & 0x0f0f_0f0f) * 0x0101_0101) >>> 24;
              }
            }
            for (let k = fullWords << 5; k < count; k++) {
              if (!bitValid(srcValidity, from + k)) nulls++;
            }
            return nulls;
          }
          for (let k = 0; k < count; k++) {
            const r = rows === null ? from + k : (rows[from + k] ?? 0);
            if (!bitValid(srcValidity, r)) nulls++;
          }
          return nulls;
        };
        switch (data.layout) {
          case "f64": {
            const nulls = countNulls();
            this.#applyValidity(srcValidity, rows, from, to, at, nulls);
            const dst = need(this.f64);
            const src = data.values;
            if (rows === null) dst.set(src.subarray(from, to), at);
            else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
            this.length = at + count;
            this.#pageBoundsValid = false;
            return;
          }
          case "i32": {
            const nulls = countNulls();
            this.#applyValidity(srcValidity, rows, from, to, at, nulls);
            const dst = need(this.i32);
            const src = data.values;
            if (rows === null) dst.set(src.subarray(from, to), at);
            else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
            this.length = at + count;
            this.#pageBoundsValid = false;
            return;
          }
          case "f32": {
            const nulls = countNulls();
            this.#applyValidity(srcValidity, rows, from, to, at, nulls);
            const dst = need(this.f32);
            const src = data.values;
            if (rows === null) dst.set(src.subarray(from, to), at);
            else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
            this.length = at + count;
            this.#pageBoundsValid = false;
            return;
          }
          case "bool": {
            const nulls = countNulls();
            this.#applyValidity(srcValidity, rows, from, to, at, nulls);
            const dst = need(this.bools);
            const src = data.values;
            if (rows === null) dst.set(src.subarray(from, to), at);
            else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
            this.length = at + count;
            this.#pageBoundsValid = false;
            return;
          }
          case "int64": {
            if (data.values.repr === "safe" && this.big === null) {
              const nulls = countNulls();
              this.#applyValidity(srcValidity, rows, from, to, at, nulls);
              const dst = need(this.safe);
              const src = data.values.values;
              if (rows === null) dst.set(src.subarray(from, to), at);
              else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
              this.length = at + count;
              this.#pageBoundsValid = false;
              return;
            }
            break;
          }
          case "decimal": {
            const scale = data.scale;
            if (
              scale !== null &&
              data.specials === null &&
              data.coefficients.repr === "safe" &&
              this.limbs === null &&
              this.big === null &&
              this.specials === null &&
              (this.scales !== null ||
                (this.type.kind === "decimal" &&
                  this.type.scale !== null &&
                  scale === Math.max(0, this.type.scale)))
            ) {
              const nulls = countNulls();
              this.#applyValidity(srcValidity, rows, from, to, at, nulls);
              const dst = need(this.safe);
              const src = data.coefficients.values;
              if (rows === null) dst.set(src.subarray(from, to), at);
              else for (let k = 0; k < count; k++) dst[at + k] = src[rows[from + k] ?? 0] ?? 0;
              if (this.scales !== null) this.scales.fill(scale, at, at + count);
              this.length = at + count;
              this.#pageBoundsValid = false;
              return;
            }
            break;
          }
          case "varlen": {
            let nulls = 0;
            let extra = 0;
            const source = data.offsets;
            for (let k = 0; k < count; k++) {
              const r = rows === null ? from + k : (rows[from + k] ?? 0);
              if (!bitValid(srcValidity, r)) {
                nulls++;
              } else {
                const len = (source[r + 1] ?? 0) - (source[r] ?? 0);
                if (len > MAX_VALUE_BYTES) throw valueTooLarge(len);
                extra += len;
              }
            }
            if (nulls === 0) {
              if (rows === null) this.#appendDenseBytes(data.bytes, source, from, to);
              else this.#appendSelectedBytes(data.bytes, source, rows, from, to);
              this.#ensureValidRange(at, count);
              this.#pageBoundsValid = false;
              return;
            }
            const offsets = need(this.offsets);
            const used = offsets[at] ?? 0;
            const total = used + extra;
            let arena = need(this.arena);
            if (total > arena.length) {
              let size = arena.length * 2;
              while (size < total) size *= 2;
              let grown = this.#charge.reuseBytes?.(size);
              if (grown === undefined) {
                this.#take(size);
                grown = new Uint8Array(size);
              } else this.chargedBytes += grown.byteLength;
              grown.set(arena.subarray(0, used));
              this.#give(arena.byteLength);
              arena = grown;
              this.arena = grown;
            }
            this.#applyValidity(srcValidity, rows, from, to, at, nulls);
            const bytes = data.bytes;
            if (rows === null && extra === (source[to] ?? 0) - (source[from] ?? 0)) {
              const srcStart = source[from] ?? 0;
              if (extra > 0) arena.set(bytes.subarray(srcStart, source[to] ?? 0), used);
              const base = used - srcStart;
              for (let k = 0; k < count; k++)
                offsets[at + 1 + k] = base + (source[from + 1 + k] ?? 0);
            } else {
              let dst = used;
              for (let k = 0; k < count; k++) {
                const r = rows === null ? from + k : (rows[from + k] ?? 0);
                if (bitValid(srcValidity, r)) {
                  const s = source[r] ?? 0;
                  const e = source[r + 1] ?? 0;
                  const len = e - s;
                  if (len > 0) {
                    if (len <= 32) {
                      for (let j = 0; j < len; j++) arena[dst + j] = bytes[s + j] ?? 0;
                    } else {
                      arena.set(bytes.subarray(s, e), dst);
                    }
                    dst += len;
                  }
                }
                offsets[at + 1 + k] = dst;
              }
            }
            this.length = at + count;
            this.#pageBoundsValid = false;
            return;
          }
          default:
            break;
        }
      }
    }
    const slot = this.#slot;
    try {
      for (let k = from; k < to; k++) {
        const row = rows === null ? k : (rows[k] ?? 0);
        sourceSlot(vector, row, slot);
        this.#appendSlot(slot.flat, slot.index);
      }
    } finally {
      // Values have been copied, including any prefix before a failed append. Retaining this
      // borrowed vector would keep a whole previous input batch outside the chunk's charge.
      this.#slot.flat = null;
      this.#slot.index = -1;
    }
  }

  #appendSlot(flat: FlatVector, index: number): void {
    const at = this.length;
    if (at >= MEMORY_CHUNK_ROWS) throw new RangeError("A memtable chunk is full");
    if (index < 0) {
      this.#setNull(at);
      if (this.layout === "varlen") {
        const offsets = need(this.offsets);
        offsets[at + 1] = offsets[at] ?? 0;
      }
      this.length = at + 1;
      this.#pageBoundsValid = false;
      return;
    }
    this.#setValid(at);
    const data = flat.data;
    switch (data.layout) {
      case "bool":
        need(this.bools)[at] = data.values[index] ?? 0;
        break;
      case "i32":
        need(this.i32)[at] = data.values[index] ?? 0;
        break;
      case "f64":
        need(this.f64)[at] = data.values[index] ?? 0;
        break;
      case "f32":
        need(this.f32)[at] = data.values[index] ?? 0;
        break;
      case "int64":
        this.#putInt64(at, data.values, index);
        break;
      case "decimal":
        this.#putDecimal(at, data, index);
        break;
      case "varlen": {
        const start = data.offsets[index] ?? 0;
        const end = data.offsets[index + 1] ?? 0;
        this.#putBytes(at, data.bytes, start, end);
        break;
      }
      case "fixed16":
        need(this.fixed).set(data.bytes.subarray(index * 16, index * 16 + 16), at * 16);
        break;
      case "interval":
        need(this.months)[at] = data.months[index] ?? 0;
        need(this.days)[at] = data.days[index] ?? 0;
        this.#putInt64(at, data.micros, index);
        break;
    }
    this.length = at + 1;
    this.#pageBoundsValid = false;
  }

  #putInt64(at: number, values: Int64Values, index: number): void {
    if (values.repr === "safe") {
      const value = values.values[index] ?? 0;
      if (this.big !== null) this.big[at] = BigInt(value);
      else need(this.safe)[at] = value;
      return;
    }
    const value = values.values[index] ?? 0n;
    if (this.big === null && value >= -BigInt(MAX_SAFE) && value <= BigInt(MAX_SAFE)) {
      need(this.safe)[at] = Number(value);
      return;
    }
    this.#widenToInt64();
    need(this.big)[at] = value;
  }

  #widenToInt64(): void {
    if (this.big !== null) return;
    const safe = need(this.safe);
    this.#take(MEMORY_CHUNK_ROWS * 8);
    const big = new BigInt64Array(MEMORY_CHUNK_ROWS);
    for (let slot = 0; slot < this.length; slot++) big[slot] = BigInt(safe[slot] ?? 0);
    this.big = big;
    this.safe = null;
    this.#give(MEMORY_CHUNK_ROWS * 8);
  }

  #widenToInt128(): void {
    if (this.limbs !== null) return;
    this.#take(MEMORY_CHUNK_ROWS * 16);
    const freed = (this.safe?.byteLength ?? 0) + (this.big?.byteLength ?? 0);
    const limbs = new Uint32Array(MEMORY_CHUNK_ROWS * 4);
    for (let slot = 0; slot < this.length; slot++)
      setInt128(
        limbs,
        slot,
        this.big !== null ? (this.big[slot] ?? 0n) : BigInt(need(this.safe)[slot] ?? 0),
      );
    this.limbs = limbs;
    this.safe = null;
    this.big = null;
    this.#give(freed);
  }

  #putDecimal(at: number, data: DecimalData, index: number): void {
    const special = data.specials?.[index] ?? DecimalSpecial.finite;
    if (special !== DecimalSpecial.finite) {
      if (this.specials === null) {
        this.#take(MEMORY_CHUNK_ROWS);
        this.specials = new Uint8Array(MEMORY_CHUNK_ROWS);
      }
      this.specials[at] = special;
    } else if (this.specials !== null) this.specials[at] = DecimalSpecial.finite;
    const scale = data.scale ?? data.scales?.[index] ?? 0;
    if (this.scales !== null) this.scales[at] = scale;
    else {
      const declared = this.type.kind === "decimal" ? this.type.scale : null;
      if (declared !== null && scale !== Math.max(0, declared))
        throw new RangeError(
          `A NUMERIC value has scale ${String(scale)}, not the column's ${String(declared)}`,
        );
    }
    const coefficients = data.coefficients;
    let value: bigint;
    if (coefficients.repr === "safe") {
      const number = coefficients.values[index] ?? 0;
      if (this.limbs === null && this.big === null) {
        need(this.safe)[at] = number;
        return;
      }
      value = BigInt(number);
    } else if (coefficients.repr === "int64") value = coefficients.values[index] ?? 0n;
    else if (coefficients.repr === "int128") value = int128At(coefficients.limbs, index);
    else value = coefficients.values[index] ?? 0n;
    if (value < INT128_MIN || value > INT128_MAX) throw pastInt128();
    if (this.limbs === null) {
      if (value >= -BigInt(MAX_SAFE) && value <= BigInt(MAX_SAFE) && this.big === null) {
        need(this.safe)[at] = Number(value);
        return;
      }
      if (value >= -(2n ** 63n) && value < 2n ** 63n) {
        this.#widenToInt64();
        need(this.big)[at] = value;
        return;
      }
      this.#widenToInt128();
    }
    setInt128(need(this.limbs), at, value);
  }

  /**
   * Appends non-null values `from … to` of a flat byte vector in one copy. The arena grows,
   * charged, before anything changes, so a refusal appends nothing.
   */
  #appendDenseBytes(bytes: Uint8Array, source: Int32Array, from: number, to: number): void {
    if ((source[to] ?? 0) - (source[from] ?? 0) > MAX_VALUE_BYTES)
      for (let j = from; j < to; j++) {
        const length = (source[j + 1] ?? 0) - (source[j] ?? 0);
        if (length > MAX_VALUE_BYTES) throw valueTooLarge(length);
      }
    const at = this.length;
    const offsets = need(this.offsets);
    const start = source[from] ?? 0;
    const base = (offsets[at] ?? 0) - start;
    this.#copyBytes(offsets[at] ?? 0, bytes, start, source[to] ?? 0);
    for (let j = from + 1; j <= to; j++) offsets[at + j - from] = base + (source[j] ?? 0);
    this.length = at + (to - from);
  }

  #appendSelectedBytes(
    bytes: Uint8Array,
    source: Int32Array,
    rows: Uint16Array,
    from: number,
    to: number,
  ): void {
    const at = this.length;
    const count = to - from;
    const offsets = need(this.offsets);
    const used = offsets[at] ?? 0;
    let extra = 0;
    for (let k = 0; k < count; k++) {
      const r = rows[from + k] ?? 0;
      const length = (source[r + 1] ?? 0) - (source[r] ?? 0);
      if (length > MAX_VALUE_BYTES) throw valueTooLarge(length);
      extra += length;
    }
    const total = used + extra;
    let arena = need(this.arena);
    if (total > arena.length) {
      let size = arena.length * 2;
      while (size < total) size *= 2;
      let grown = this.#charge.reuseBytes?.(size);
      if (grown === undefined) {
        this.#take(size);
        grown = new Uint8Array(size);
      } else this.chargedBytes += grown.byteLength;
      grown.set(arena.subarray(0, used));
      this.#give(arena.byteLength);
      arena = grown;
      this.arena = grown;
    }
    let dst = used;
    for (let k = 0; k < count; k++) {
      const r = rows[from + k] ?? 0;
      const s = source[r] ?? 0;
      const e = source[r + 1] ?? 0;
      const len = e - s;
      if (len > 0) {
        if (len <= 32) {
          for (let j = 0; j < len; j++) arena[dst + j] = bytes[s + j] ?? 0;
        } else {
          arena.set(bytes.subarray(s, e), dst);
        }
        dst += len;
      }
      offsets[at + 1 + k] = dst;
    }
    this.length = at + count;
    this.#pageBoundsValid = false;
  }

  #putBytes(at: number, source: Uint8Array, start: number, end: number): void {
    if (end - start > MAX_VALUE_BYTES) throw valueTooLarge(end - start);
    const offsets = need(this.offsets);
    offsets[at + 1] = this.#copyBytes(offsets[at] ?? 0, source, start, end);
  }

  /** Copies `source[start … end)` to the arena at `used`, growing it; returns the new end. */
  #copyBytes(used: number, source: Uint8Array, start: number, end: number): number {
    this.#pageBoundsValid = false;
    const total = used + (end - start);
    let arena = need(this.arena);
    if (total > arena.length) {
      let size = arena.length * 2;
      while (size < total) size *= 2;
      let grown = this.#charge.reuseBytes?.(size);
      if (grown === undefined) {
        this.#take(size);
        grown = new Uint8Array(size);
      } else this.chargedBytes += grown.byteLength;
      grown.set(arena.subarray(0, used));
      this.#give(arena.byteLength);
      arena = grown;
      this.arena = grown;
    }
    copyRange(arena, used, source, start, end);
    return total;
  }

  /** Drops slots from `length` on (rows no reader can see). */
  truncate(length: number): void {
    if (length >= this.length) return;
    if (this.validity !== null) {
      let removed = 0;
      for (let slot = length; slot < this.length; slot++)
        if (!bitValid(this.validity, slot)) removed += 1;
      this.nullCount -= removed;
    }
    this.length = length;
    this.#pageBoundsValid = false;
  }

  /** A view of slots `0 … length − 1` (or fewer): immutable for its length. */
  view(length = this.length): FlatVector {
    return { form: "flat", type: this.type, length, validity: this.validity, data: this.#data() };
  }

  #int64(): Int64Values {
    return this.big !== null
      ? { repr: "int64", values: this.big }
      : { repr: "safe", values: need(this.safe) };
  }

  #data(): VectorData {
    switch (this.layout) {
      case "bool":
        return { layout: "bool", values: need(this.bools) };
      case "i32":
        return { layout: "i32", values: need(this.i32) };
      case "f64":
        return { layout: "f64", values: need(this.f64) };
      case "f32":
        return { layout: "f32", values: need(this.f32) };
      case "int64":
        return { layout: "int64", values: this.#int64() };
      case "decimal": {
        const declared = this.type.kind === "decimal" ? this.type.scale : null;
        return {
          layout: "decimal",
          scale: this.scales === null ? Math.max(0, declared ?? 0) : null,
          scales: this.scales,
          coefficients: this.limbs !== null ? { repr: "int128", limbs: this.limbs } : this.#int64(),
          specials: this.specials,
        };
      }
      case "varlen":
        return {
          layout: "varlen",
          bytes: need(this.arena),
          offsets: need(this.offsets),
        };
      case "fixed16":
        return { layout: "fixed16", bytes: need(this.fixed) };
      case "interval":
        return {
          layout: "interval",
          months: need(this.months),
          days: need(this.days),
          micros: this.#int64(),
        };
    }
  }

  /** Allocation-free page bounds, cached until append/truncate. One chunk is <=2048 slots. */
  #pageBounds(): void {
    if (this.#pageBoundsValid) return;
    let total = 0,
      maximum = 0,
      dictionary = 0,
      large = 0;
    const offsets = this.offsets;
    if (offsets !== null)
      for (let row = 0; row < this.length; row++) {
        const length = (offsets[row + 1] ?? 0) - (offsets[row] ?? 0);
        const bytes = length > LARGE_VALUE_BYTES ? pointerBytes(partCount(length)) : length;
        total += bytes;
        maximum = Math.max(maximum, bytes);
        if (length <= LARGE_VALUE_BYTES) dictionary += length;
        else large++;
      }
    this.#pageBytes = total;
    this.#pageMaximum = maximum;
    this.#dictionaryBytes = dictionary;
    this.#largeValues = large;
    this.#pageBoundsValid = true;
  }
  get pageValueBytes(): number {
    this.#pageBounds();
    return this.#pageBytes;
  }
  get maxPageValueBytes(): number {
    this.#pageBounds();
    return this.#pageMaximum;
  }
  get dictionaryValueBytes(): number {
    this.#pageBounds();
    return this.#dictionaryBytes;
  }

  get largeValueCount(): number {
    this.#pageBounds();
    return this.#largeValues;
  }

  /** UTF-8 bytes of the values in slots `[0, length)` (varlen), for statistics. */
  get varlenBytes(): number {
    return this.offsets === null ? 0 : (this.offsets[this.length] ?? 0);
  }
}

/** What a new chunk of a column of `type` charges before its first row: its arrays
 * (`ColumnChunk` constructor), its first NULL's bitmap, and what its rows may make it widen
 * (as `ColumnChunk.lazyBytes` counts for a chunk that exists: an integer's int64 array beside
 * the one it replaces, a decimal's int128 array and specials). */
export function newChunkBytes(type: PhysicalType): number {
  const n = MEMORY_CHUNK_ROWS,
    layout = layoutOf(type);
  const widening =
    layout === "int64" || layout === "interval"
      ? n * 8
      : layout === "decimal"
        ? n * 8 + n * 16 + n
        : 0;
  return initialBytes(layout, type) + Math.ceil(n / 32) * 4 + widening;
}

/** Bytes a fresh chunk of `layout` allocates (charged before its arrays exist). */
export function initialBytes(layout: ReturnType<typeof layoutOf>, type: PhysicalType): number {
  const n = MEMORY_CHUNK_ROWS;
  switch (layout) {
    case "bool":
      return n;
    case "i32":
    case "f32":
      return n * 4;
    case "f64":
    case "int64":
      return n * 8;
    case "decimal":
      return n * 8 + (type.kind === "decimal" && type.scale === null ? n * 2 : 0);
    case "varlen":
      return 256 + (n + 1) * 4;
    case "fixed16":
      return n * 16;
    case "interval":
      return n * 16;
  }
}

// ── Frame column codec ─────────────────────────────────────────────────────────────────────────

const LAYOUT_TAG = DURABLE_CODECS.column;

function writeInt64(writer: ByteSink, values: Int64Values, from: number, count: number): void {
  writer.u8(values.repr === "safe" ? 0 : 1);
  writer.typed(values.values.subarray(from, from + count));
}

/**
 * Encodes slots `[from, from + count)` of `vector` (a stored flat vector), appended to `writer`
 * (a fresh one when omitted, whose bytes are returned).
 */
export function encodeColumn(
  vector: FlatVector,
  from: number,
  count: number,
  into?: ByteSink,
): Uint8Array {
  const writer = into ?? new ByteWriter(64 + count * 9);
  const data = vector.data;
  writer.u8(LAYOUT_TAG[data.layout]);
  writer.varuint(count);
  if (vector.validity === null) writer.u8(0);
  else {
    writer.u8(1);
    writeBits(writer, vector.validity, from, count);
  }
  switch (data.layout) {
    case "bool":
    case "i32":
    case "f64":
    case "f32":
      writer.range(data.values, from, count);
      break;
    case "int64":
      writeInt64(writer, data.values, from, count);
      break;
    case "decimal": {
      writer.u8(data.scale === null ? 1 : 0);
      if (data.scale === null) writer.typed(need(data.scales).subarray(from, from + count));
      else writer.varuint(data.scale);
      writer.u8(data.specials === null ? 0 : 1);
      if (data.specials !== null) writer.raw(data.specials.subarray(from, from + count));
      const coefficients = data.coefficients;
      if (coefficients.repr === "int128") {
        writer.u8(2);
        writer.typed(coefficients.limbs.subarray(from * 4, (from + count) * 4));
      } else if (coefficients.repr === "wide") {
        throw new RangeError("Decimal coefficients past 128 bits are not stored yet");
      } else writeInt64(writer, coefficients, from, count);
      break;
    }
    case "varlen": {
      const base = data.offsets[from] ?? 0;
      const end = data.offsets[from + count] ?? base;
      writer.ensure(4 * (count + 1) + (end - base));
      for (let k = 0; k <= count; k++) writer.u32((data.offsets[from + k] ?? base) - base);
      writer.rawRange(data.bytes, base, end);
      break;
    }
    case "fixed16":
      writer.raw(data.bytes.subarray(from * 16, (from + count) * 16));
      break;
    case "interval":
      writer.typed(data.months.subarray(from, from + count));
      writer.typed(data.days.subarray(from, from + count));
      writeInt64(writer, data.micros, from, count);
      break;
  }
  return into === undefined ? (writer as ByteWriter).finish() : EMPTY;
}

const EMPTY = new Uint8Array(0);

/** Validity bits `from … from + count − 1` as `ceil(count / 32)` little-endian words. */
function writeBits(writer: ByteSink, validity: Uint32Array, from: number, count: number): void {
  const words = Math.ceil(count / 32);
  const shift = from & 31;
  const base = from >>> 5;
  if (shift === 0) {
    const full = Math.floor(count / 32);
    writer.range(validity, base, full);
    const tail = count & 31;
    if (tail !== 0) writer.u32((validity[base + full] ?? 0) & ((1 << tail) - 1));
    return;
  }
  for (let word = 0; word < words; word++) {
    let value =
      ((validity[base + word] ?? 0) >>> shift) | ((validity[base + word + 1] ?? 0) << (32 - shift));
    if (word === words - 1 && (count & 31) !== 0) value &= (1 << (count & 31)) - 1;
    writer.u32(value);
  }
}

/** Decodes native storage with its existing corruption-error identity (`shareValues`: a varlen
 * column's values are a view of `bytes`, `decodeColumnBytes`). */
export function decodeColumn(
  bytes: Uint8Array,
  type: PhysicalType,
  shareValues = false,
): FlatVector {
  return decodeColumnBytes(bytes, type, ByteReader, StoreCorruptionError, shareValues);
}

const MAX_SAFE_BI = BigInt(Number.MAX_SAFE_INTEGER);

/**
 * Gathers `count` slots into an exact-sized `FlatVector` (avoiding 2,048-slot chunks), validating
 * that every non-null source slot matches `layoutOf(type)` rather than silently writing zeroes.
 * When `beforeAllocate` is provided, it is invoked with the exact byte footprint before any
 * output buffer is allocated.
 */
export function gatherExactColumn(
  type: PhysicalType,
  count: number,
  sourceAt: (slot: number, out: SourceSlot) => void,
  beforeAllocate?: (bytes: number) => void,
): FlatVector {
  const layout = layoutOf(type);
  if (layout === "decimal") {
    throw new TypeError("gatherExactColumn does not handle decimal layout directly");
  }
  const resolved: SourceSlot = { flat: null, index: -1 };
  let hasNull = false;
  let needsBig = false;
  let totalVarlen = 0;
  try {
    for (let slot = 0; slot < count; slot++) {
      sourceAt(slot, resolved);
      if (resolved.index < 0) {
        hasNull = true;
        continue;
      }
      const sd = need(resolved.flat).data;
      if (sd.layout !== layout) {
        throw new TypeError(`Column layout mismatch: expected ${layout}, got ${sd.layout}`);
      }
      if (sd.layout === "varlen") {
        totalVarlen += (sd.offsets[resolved.index + 1] ?? 0) - (sd.offsets[resolved.index] ?? 0);
      } else if ((sd.layout === "int64" || sd.layout === "interval") && !needsBig) {
        const iv = sd.layout === "int64" ? sd.values : sd.micros;
        if (iv.repr === "int64") {
          const v = iv.values[resolved.index] ?? 0n;
          if (v < -MAX_SAFE_BI || v > MAX_SAFE_BI) needsBig = true;
        }
      }
    }
    const validityBytes = hasNull ? Math.ceil(count / 32) * 4 : 0;
    if (beforeAllocate !== undefined) {
      beforeAllocate(
        dataBytes(type, count, totalVarlen) + validityBytes + 2 * OBJECT_OVERHEAD_BYTES,
      );
    }
    const validity = hasNull ? new Uint32Array(Math.ceil(count / 32)) : null;
    const markValid = (slot: number): void => {
      if (validity !== null)
        validity[slot >>> 5] = (validity[slot >>> 5] ?? 0) | (1 << (slot & 31));
    };
    const expectData = (): VectorData => {
      const sd = need(resolved.flat).data;
      if (sd.layout !== layout)
        throw new TypeError(`Column layout mismatch: expected ${layout}, got ${sd.layout}`);
      return sd;
    };
    let data: VectorData;
    switch (layout) {
      case "bool": {
        const values = new Uint8Array(count);
        for (let slot = 0; slot < count; slot++) {
          sourceAt(slot, resolved);
          if (resolved.index >= 0) {
            markValid(slot);
            const sd = expectData();
            if (sd.layout !== "bool") throw new TypeError(`Expected bool layout, got ${sd.layout}`);
            values[slot] = sd.values[resolved.index] ?? 0;
          }
        }
        data = { layout: "bool", values };
        break;
      }
      case "i32": {
        const values = new Int32Array(count);
        for (let slot = 0; slot < count; slot++) {
          sourceAt(slot, resolved);
          if (resolved.index >= 0) {
            markValid(slot);
            const sd = expectData();
            if (sd.layout !== "i32") throw new TypeError(`Expected i32 layout, got ${sd.layout}`);
            values[slot] = sd.values[resolved.index] ?? 0;
          }
        }
        data = { layout: "i32", values };
        break;
      }
      case "f32": {
        const values = new Float32Array(count);
        for (let slot = 0; slot < count; slot++) {
          sourceAt(slot, resolved);
          if (resolved.index >= 0) {
            markValid(slot);
            const sd = expectData();
            if (sd.layout !== "f32") throw new TypeError(`Expected f32 layout, got ${sd.layout}`);
            values[slot] = sd.values[resolved.index] ?? 0;
          }
        }
        data = { layout: "f32", values };
        break;
      }
      case "f64": {
        const values = new Float64Array(count);
        for (let slot = 0; slot < count; slot++) {
          sourceAt(slot, resolved);
          if (resolved.index >= 0) {
            markValid(slot);
            const sd = expectData();
            if (sd.layout !== "f64") throw new TypeError(`Expected f64 layout, got ${sd.layout}`);
            values[slot] = sd.values[resolved.index] ?? 0;
          }
        }
        data = { layout: "f64", values };
        break;
      }
      case "int64": {
        if (needsBig) {
          const values = new BigInt64Array(count);
          for (let slot = 0; slot < count; slot++) {
            sourceAt(slot, resolved);
            if (resolved.index >= 0) {
              markValid(slot);
              const sd = expectData();
              if (sd.layout !== "int64")
                throw new TypeError(`Expected int64 layout, got ${sd.layout}`);
              values[slot] =
                sd.values.repr === "int64"
                  ? (sd.values.values[resolved.index] ?? 0n)
                  : BigInt(sd.values.values[resolved.index] ?? 0);
            }
          }
          data = { layout: "int64", values: { repr: "int64", values } };
        } else {
          const values = new Float64Array(count);
          for (let slot = 0; slot < count; slot++) {
            sourceAt(slot, resolved);
            if (resolved.index >= 0) {
              markValid(slot);
              const sd = expectData();
              if (sd.layout !== "int64")
                throw new TypeError(`Expected int64 layout, got ${sd.layout}`);
              values[slot] =
                sd.values.repr === "safe"
                  ? (sd.values.values[resolved.index] ?? 0)
                  : Number(sd.values.values[resolved.index] ?? 0n);
            }
          }
          data = { layout: "int64", values: { repr: "safe", values } };
        }
        break;
      }
      case "varlen": {
        const offsets = new Int32Array(count + 1);
        const bytes = new Uint8Array(totalVarlen);
        let pos = 0;
        for (let slot = 0; slot < count; slot++) {
          sourceAt(slot, resolved);
          if (resolved.index >= 0) {
            markValid(slot);
            const sd = expectData();
            if (sd.layout !== "varlen")
              throw new TypeError(`Expected varlen layout, got ${sd.layout}`);
            const s = sd.offsets[resolved.index] ?? 0;
            const e = sd.offsets[resolved.index + 1] ?? 0;
            if (e > s) {
              bytes.set(sd.bytes.subarray(s, e), pos);
              pos += e - s;
            }
          }
          offsets[slot + 1] = pos;
        }
        data = { layout: "varlen", offsets, bytes };
        break;
      }
      case "fixed16": {
        const bytes = new Uint8Array(count * 16);
        for (let slot = 0; slot < count; slot++) {
          sourceAt(slot, resolved);
          if (resolved.index >= 0) {
            markValid(slot);
            const sd = expectData();
            if (sd.layout !== "fixed16")
              throw new TypeError(`Expected fixed16 layout, got ${sd.layout}`);
            bytes.set(sd.bytes.subarray(resolved.index * 16, resolved.index * 16 + 16), slot * 16);
          }
        }
        data = { layout: "fixed16", bytes };
        break;
      }
      case "interval": {
        const months = new Int32Array(count);
        const days = new Int32Array(count);
        if (needsBig) {
          const micros = new BigInt64Array(count);
          for (let slot = 0; slot < count; slot++) {
            sourceAt(slot, resolved);
            if (resolved.index >= 0) {
              markValid(slot);
              const sd = expectData();
              if (sd.layout !== "interval")
                throw new TypeError(`Expected interval layout, got ${sd.layout}`);
              months[slot] = sd.months[resolved.index] ?? 0;
              days[slot] = sd.days[resolved.index] ?? 0;
              micros[slot] =
                sd.micros.repr === "int64"
                  ? (sd.micros.values[resolved.index] ?? 0n)
                  : BigInt(sd.micros.values[resolved.index] ?? 0);
            }
          }
          data = { layout: "interval", months, days, micros: { repr: "int64", values: micros } };
        } else {
          const micros = new Float64Array(count);
          for (let slot = 0; slot < count; slot++) {
            sourceAt(slot, resolved);
            if (resolved.index >= 0) {
              markValid(slot);
              const sd = expectData();
              if (sd.layout !== "interval")
                throw new TypeError(`Expected interval layout, got ${sd.layout}`);
              months[slot] = sd.months[resolved.index] ?? 0;
              days[slot] = sd.days[resolved.index] ?? 0;
              micros[slot] =
                sd.micros.repr === "safe"
                  ? (sd.micros.values[resolved.index] ?? 0)
                  : Number(sd.micros.values[resolved.index] ?? 0n);
            }
          }
          data = { layout: "interval", months, days, micros: { repr: "safe", values: micros } };
        }
        break;
      }
    }
    return { form: "flat", type, length: count, validity, data };
  } finally {
    resolved.flat = null;
  }
}

/** A NUMERIC whose digits, read as one integer, pass 128 bits (2^127 − 1: 39 digits) has no stored
 * form yet; PostgreSQL stores it. */
export function pastInt128(): UnsupportedPlanError {
  return new UnsupportedPlanError(
    "storing a NUMERIC value whose digits, without the decimal point, pass 2^127 − 1 (39 digits)",
    { construct: "numeric-past-128-bits" },
  );
}
