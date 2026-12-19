/**
 * Decode targets for one scan column: reusable buffers of `capacity` slots in the column's
 * physical layout, charged before they are built, into which `ChunkPages` decodes a row range
 * (`decodeRange` / `decodeCodes`) or selected positions (`gather` / `gatherCodes`).
 *
 * - Dictionary-encoded spans stay codes: a `DictionaryVector` over the chunk's dictionary (whose
 *   bytes the reader charged to the query, ruling R5), one stable `dictionaryId` per dictionary.
 * - int64-family columns decode into the f64 `safe` representation when the pages prove it
 *   (`isSafe`), else into a BigInt64Array; decimals into the chunk's scale or per-slot scales, the
 *   int128 tier when the chunk needs it, specials when it has them.
 * - Buffers are sized to the rows a decode needs (at least `MIN_ROWS`, doubling, at most
 *   `capacity`), so a small grant's small batches take small buffers. Varlen bytes grow to what
 *   `varlenBytes` / `gatherBytes` say (full value lengths, out-of-line values included).
 * - Sizing reads the same layout description as decoding (`shapeOf`): `outputBytes` is what a
 *   decode produces (fixed and variable parts) and `growthFor` what it newly charges, so a scan
 *   bounds batches and reserves memory before it decodes anything.
 * `decode` borrows until the next decode. `decodeOwned` instead allocates dedicated output
 * buffers with full views (optionally rounded capacity) (including flat UTF-8 text), charged independently until the caller returns its recorded byte charge.
 * It never exposes dictionary/page/cache buffers; all-valid proofs use verified loaded masks.
 * The vector returned by `decode` is valid until the next decode into the same target.
 */
import type { Layout, PhysicalType } from "../types.js";
import { layoutOf } from "../types.js";
import {
  newDictionaryId,
  type FlatVector,
  type Validity,
  type Vector,
  type VectorData,
} from "../vector/vector.js";
import type { ChunkPages } from "./scan.js";
import { DecodeFact } from "../page/reader.js";

/** Where a target's bytes are charged (an `OutputArena` or a grant-backed `Charged`). */
export interface TargetMemory {
  take(bytes: number): void;
  give(bytes: number): void;
  /** Exact-sized exclusive output storage, already charged to its return cache until take. */
  reuse?(bytes: number): ArrayBuffer | null;
  /** Dedicated full-buffer capacity, including charged zero padding. Defaults to exact size. */
  outputSize?(bytes: number): number;
}

/** A row range `[from, to)`, or selected group positions `rows[0 … count)` (ascending). */
export type DecodeSpec =
  | { readonly from: number; readonly to: number }
  | { readonly rows: Uint16Array; readonly count: number };

/** Doubling slack a varlen byte buffer may take above a decode's need (`ColumnTarget.#grownSize`). */
const VARLEN_SLACK_BYTES = 1 << 20;
const dictionaryIds = new WeakMap<FlatVector, number>();

/** The stable id of a chunk dictionary (codes of different dictionaries never compare). */
function dictionaryIdOf(dictionary: FlatVector): number {
  let id = dictionaryIds.get(dictionary);
  if (id === undefined) {
    id = newDictionaryId();
    dictionaryIds.set(dictionary, id);
  }
  return id;
}

type Typed = Uint8Array | Uint16Array | Uint32Array | Int32Array | Float32Array | Float64Array;

/** One reusable buffer of a target: its element type and how many elements `rows` rows need. */
interface BufferSpec<T extends Typed | BigInt64Array> {
  readonly id: number;
  readonly bytesPerElement: number;
  readonly elements: (rows: number) => number;
  readonly alloc: (elements: number) => T;
  readonly wrap: (buffer: ArrayBuffer) => T;
}

function spec<T extends Typed | BigInt64Array>(
  id: number,
  Type: {
    new (lengthOrBuffer: number | ArrayBuffer): T;
    readonly BYTES_PER_ELEMENT: number;
  },
  perRow = 1,
  extra = 0,
): BufferSpec<T> {
  return {
    id,
    bytesPerElement: Type.BYTES_PER_ELEMENT,
    elements: (rows) => perRow * rows + extra,
    alloc: (n) => new Type(n),
    wrap: (buffer) => new Type(buffer),
  };
}

const VALIDITY: BufferSpec<Uint32Array> = {
  id: 0,
  bytesPerElement: 4,
  elements: (rows) => (rows + 31) >>> 5,
  alloc: (n) => new Uint32Array(n),
  wrap: (buffer) => new Uint32Array(buffer),
};
const CODES = spec(1, Int32Array);
const U8 = spec(2, Uint8Array);
const I32 = spec(3, Int32Array);
const F32 = spec(4, Float32Array);
const F64 = spec(5, Float64Array);
const I64 = spec(6, BigInt64Array);
const MONTHS = spec(7, Int32Array);
const DAYS = spec(8, Int32Array);
const FIXED16 = spec(9, Uint8Array, 16);
const SCALES = spec(10, Uint16Array);
const LIMBS = spec(11, Uint32Array, 4);
const SPECIALS = spec(12, Uint8Array);
const OFFSETS = spec(13, Int32Array, 1, 1);
const BUFFER_SPEC_COUNT = 14;
const VARLEN_BYTES: BufferSpec<Uint8Array> = {
  id: -1,
  bytesPerElement: 1,
  elements: (n) => n,
  alloc: (n) => new Uint8Array(n),
  wrap: (buffer) => new Uint8Array(buffer),
};
const EXACT_CAPACITY = (bytes: number): number => bytes;

/** Fixed buffers grow to at least this many rows (fewer reallocations for small batches). */
const MIN_ROWS = 64;

/** Fresh decode buffers, never pages/cache/pool storage. Caller returns `bytes` to the allocation memory after ownership ends.
 * A dictionary vector also borrows its immutable dictionary; its caller must retain that reader. */
export interface OwnedColumn {
  readonly vector: Vector;
  readonly buffers: readonly ArrayBuffer[];
  readonly bytes: number;
}
export class ColumnTarget {
  readonly #memory: TargetMemory;
  readonly #layout: Layout;
  #charged = 0;
  /** Buffers by spec id, with the rows each was made for (at most `capacity`). */
  readonly #buffers = new Array<{ array: Typed | BigInt64Array; rows: number } | undefined>(
    BUFFER_SPEC_COUNT,
  );
  #bytes: Uint8Array = new Uint8Array(0);

  constructor(
    readonly type: PhysicalType,
    readonly capacity: number,
    memory: TargetMemory,
  ) {
    this.#memory = memory;
    this.#layout = layoutOf(type);
  }

  /** Decode directly into dedicated output with full views. Logical length is independent of
   * capacity. Text stays UTF-8 bytes.
   * Only fresh output buffers are marked detachable. With dictionaryCodes, the caller must
   * also retain the reader/dictionary and its charge through output release. Otherwise text
   * pages decode to fresh flat UTF-8. The caller prepays outputBytes with the same policy.
   */
  decodeOwned(
    pages: ChunkPages,
    spec: DecodeSpec,
    dictionaryCodes = false,
    memory: TargetMemory = this.#memory,
  ): OwnedColumn {
    const count = rowsOf(spec);
    if (count > this.capacity) throw new RangeError("A decode larger than its target");
    const buffers: ArrayBuffer[] = [];
    let bytes = 0;
    const create = <T extends Typed | BigInt64Array>(b: BufferSpec<T>, n: number): T => {
      const bpe = b.bytesPerElement;
      const logical = n * bpe;
      const size = memory.outputSize !== undefined ? memory.outputSize(logical) : logical;
      if (!Number.isSafeInteger(size) || size < logical || size % bpe !== 0)
        throw new RangeError("Invalid dedicated output capacity");
      memory.take(size);
      bytes += size;
      const reused = memory.reuse !== undefined ? memory.reuse(size) : null;
      const array = reused !== null ? b.wrap(reused) : b.alloc(size / bpe);
      if (!(array.buffer instanceof ArrayBuffer))
        throw new TypeError("Expected dedicated ArrayBuffer");
      buffers.push(array.buffer);
      return array;
    };
    try {
      const lo = "from" in spec ? spec.from : (spec.rows[0] ?? 0);
      const hi = "from" in spec ? spec.to : (spec.rows[Math.max(0, spec.count - 1)] ?? 0) + 1;
      const facts = pages.decodeFacts?.(lo, Math.max(hi, lo + 1));
      const needValidity = !(
        count > 0 &&
        (facts === undefined
          ? pages.isAllValid?.(lo, hi) === true
          : (facts & DecodeFact.allValid) !== 0)
      );
      const validity = needValidity ? create(VALIDITY, VALIDITY.elements(count)) : null;
      const dictionary = pages.dictionary;
      let target: Vector;
      if (
        dictionaryCodes &&
        count > 0 &&
        dictionary !== null &&
        (facts === undefined
          ? pages.isDictionaryRange(lo, hi)
          : (facts & DecodeFact.dictionary) !== 0)
      ) {
        const codes = create(CODES, count);
        target = {
          form: "dictionary",
          type: this.type,
          length: count,
          validity,
          codes,
          dictionary,
          dictionaryId: dictionaryIdOf(dictionary),
        };
        if ("from" in spec) pages.decodeCodes(spec.from, spec.to, codes, validity);
        else pages.gatherCodes(spec.rows, codes, validity, 0, 0, spec.count);
      } else {
        let data: VectorData;
        switch (this.#layout) {
          case "bool":
            data = { layout: "bool", values: create(U8, count) };
            break;
          case "i32":
            data = { layout: "i32", values: create(I32, count) };
            break;
          case "f32":
            data = { layout: "f32", values: create(F32, count) };
            break;
          case "f64":
            data = { layout: "f64", values: create(F64, count) };
            break;
          case "int64":
            data = {
              layout: "int64",
              values: isSafeSpan(pages, lo, hi, facts)
                ? { repr: "safe", values: create(F64, count) }
                : { repr: "int64", values: create(I64, count) },
            };
            break;
          case "interval":
            data = {
              layout: "interval",
              months: create(MONTHS, count),
              days: create(DAYS, count),
              micros: isSafeSpan(pages, lo, hi, facts)
                ? { repr: "safe", values: create(F64, count) }
                : { repr: "int64", values: create(I64, count) },
            };
            break;
          case "fixed16":
            data = { layout: "fixed16", bytes: create(FIXED16, count * 16) };
            break;
          case "decimal": {
            const scale = pages.directory.scale;
            data = {
              layout: "decimal",
              scale,
              scales: scale === null ? create(SCALES, count) : null,
              coefficients: pages.needsInt128
                ? { repr: "int128", limbs: create(LIMBS, count * 4) }
                : isSafeSpan(pages, lo, hi, facts)
                  ? { repr: "safe", values: create(F64, count) }
                  : { repr: "int64", values: create(I64, count) },
              specials: pages.hasDecimalSpecials ? create(SPECIALS, count) : null,
            };
            break;
          }
          case "varlen":
            data = {
              layout: "varlen",
              bytes: create(VARLEN_BYTES, varlenBytes(pages, spec)),
              offsets: create(OFFSETS, count + 1),
            };
            break;
        }
        target = {
          form: "flat",
          type: this.type,
          length: count,
          validity,
          data,
        };
        if ("from" in spec) pages.decodeRange(spec.from, spec.to, target, 0);
        else pages.gather(spec.rows, target, 0, 0, spec.count);
      }
      if (validity !== null && allValid(validity, count)) {
        target.validity = null;
        const at = buffers.indexOf(validity.buffer as ArrayBuffer);
        if (at < 0) throw new Error("Missing owned validity buffer");
        buffers.splice(at, 1);
        const unused = validity.byteLength;
        memory.give(unused);
        bytes -= unused;
      }
      return { vector: target, buffers, bytes };
    } catch (error) {
      memory.give(bytes);
      throw error;
    }
  }

  /** The rows a buffer made for `held` rows grows to for a decode of `rows` (0: no growth). */
  #grownRows(held: number, rows: number): number {
    if (held >= rows) return 0;
    return Math.min(this.capacity, Math.max(rows, 2 * held, MIN_ROWS));
  }

  /**
   * Buffer `spec` with room for `rows` rows: grown (the new one charged first, then the old one
   * given back), or made on first use.
   */
  #buffer<T extends Typed | BigInt64Array>(b: BufferSpec<T>, rows: number): T {
    const existing = this.#buffers[b.id];
    const held = existing?.rows ?? 0;
    const grown = this.#grownRows(held, rows);
    if (existing !== undefined && grown === 0) return existing.array as T;
    const elements = b.elements(grown);
    const bytes = elements * b.bytesPerElement;
    this.#memory.take(bytes);
    this.#charged += bytes;
    let made: T;
    try {
      made = b.alloc(elements);
    } catch (error) {
      this.#memory.give(bytes);
      this.#charged -= bytes;
      throw error;
    }
    if (existing !== undefined) {
      const old = existing.array.byteLength;
      this.#memory.give(old);
      this.#charged -= old;
    }
    this.#buffers[b.id] = { array: made, rows: grown };
    return made;
  }

  /**
   * The varlen buffer size a decode needing `bytes` grows to (`#varlen`'s policy): doubling, but
   * with at most `VARLEN_SLACK_BYTES` above the need, so a batch holding a large value takes that
   * value's size, not twice the last buffer (page/read-bounds.ts `LARGE_VALUE_COPIES`).
   */
  #grownSize(bytes: number): number {
    return Math.max(bytes, Math.min(Math.max(2 * this.#bytes.length, 4096), VARLEN_SLACK_BYTES));
  }

  /**
   * Varlen bytes a decode needing `bytes` newly takes (0 when the buffer is large enough): the
   * grown size less the old buffer, which `#varlen` gives back first.
   */
  #varlenGrowth(bytes: number): number {
    return this.#bytes.length >= bytes ? 0 : this.#grownSize(bytes) - this.#bytes.length;
  }

  /** Bytes growing `b` to hold `rows` newly takes (0 when already big enough). */
  #bufGrowth(b: BufferSpec<Typed | BigInt64Array>, rows: number): number {
    const existing = this.#buffers[b.id];
    const grown = this.#grownRows(existing?.rows ?? 0, rows);
    return existing === undefined || grown > 0 ? b.elements(grown) * b.bytesPerElement : 0;
  }

  /**
   * Bytes decoding `spec` newly takes from this target's memory: every buffer it grows (the new
   * one, charged before the old one is given back) and the varlen buffer. Pages loaded.
   */
  growthFor(pages: ChunkPages, spec: DecodeSpec): number {
    const rows = rowsOf(spec);
    const lo = "from" in spec ? spec.from : (spec.rows[0] ?? 0);
    const hi = "from" in spec ? spec.to : (spec.rows[Math.max(0, spec.count - 1)] ?? 0) + 1;
    const facts = pages.decodeFacts?.(lo, Math.max(hi, lo + 1));
    let bytes = this.#bufGrowth(VALIDITY, rows);
    const dictionary = pages.dictionary;
    if (
      rows > 0 &&
      dictionary !== null &&
      (facts === undefined
        ? pages.isDictionaryRange(lo, hi)
        : (facts & DecodeFact.dictionary) !== 0)
    ) {
      return bytes + this.#bufGrowth(CODES, rows);
    }
    switch (this.#layout) {
      case "bool":
        return bytes + this.#bufGrowth(U8, rows);
      case "i32":
        return bytes + this.#bufGrowth(I32, rows);
      case "f32":
        return bytes + this.#bufGrowth(F32, rows);
      case "f64":
        return bytes + this.#bufGrowth(F64, rows);
      case "int64":
        return bytes + this.#bufGrowth(isSafeSpan(pages, lo, hi, facts) ? F64 : I64, rows);
      case "interval":
        return (
          bytes +
          this.#bufGrowth(MONTHS, rows) +
          this.#bufGrowth(DAYS, rows) +
          this.#bufGrowth(isSafeSpan(pages, lo, hi, facts) ? F64 : I64, rows)
        );
      case "fixed16":
        return bytes + this.#bufGrowth(FIXED16, rows);
      case "decimal":
        if (pages.directory.scale === null) bytes += this.#bufGrowth(SCALES, rows);
        bytes += this.#bufGrowth(
          pages.needsInt128 ? LIMBS : isSafeSpan(pages, lo, hi, facts) ? F64 : I64,
          rows,
        );
        if (pages.hasDecimalSpecials) bytes += this.#bufGrowth(SPECIALS, rows);
        return bytes;
      case "varlen":
        return (
          bytes + this.#varlenGrowth(varlenBytes(pages, spec)) + this.#bufGrowth(OFFSETS, rows)
        );
    }
  }

  /**
   * Bytes of the vector decoding `spec` produces, as decoded: validity, codes or values, scales,
   * limbs, specials, offsets and varlen bytes (full value lengths). Pages loaded.
   */
  static outputBytes(
    pages: ChunkPages,
    type: PhysicalType,
    spec: DecodeSpec,
    dictionaryCodes = true,
    omitAllValid = false,
  ): number {
    return bytesForLayout(layoutOf(type), pages, spec, dictionaryCodes, omitAllValid);
  }

  /** Sizing through the same once-selected layout as this column's reservation and decode. */
  outputBytes(
    pages: ChunkPages,
    spec: DecodeSpec,
    dictionaryCodes = true,
    omitAllValid = false,
    capacity?: (bytes: number) => number,
  ): number {
    return bytesForLayout(this.#layout, pages, spec, dictionaryCodes, omitAllValid, capacity);
  }

  /** Gives back every buffer (after an oversized row, before its loan is repaid). */
  shrink(): void {
    if (this.#charged > 0) this.#memory.give(this.#charged);
    this.#charged = 0;
    this.#buffers.fill(undefined);
    this.#bytes = new Uint8Array(0);
  }

  /**
   * The varlen byte buffer, at least `bytes` long (grown, charged first). A decode writes it from
   * the start and the last decode's borrow has ended, so the old bytes are dead: they go back
   * before the new size is taken, and the two never overlap (an old 4 MB buffer beside a new
   * 12 MB one was a third copy of a large value).
   */
  #varlen(bytes: number): Uint8Array {
    if (this.#bytes.length >= bytes) return this.#bytes;
    const size = this.#grownSize(bytes);
    this.#memory.give(this.#bytes.length);
    this.#charged -= this.#bytes.length;
    this.#bytes = new Uint8Array(0);
    this.#memory.take(size);
    this.#charged += size;
    try {
      this.#bytes = new Uint8Array(size);
    } catch (error) {
      this.#memory.give(size);
      this.#charged -= size;
      throw error;
    }
    return this.#bytes;
  }

  /** Bytes a varlen decode of `spec` needs (0 for fixed-width columns). */
  static varlenBytesOf(pages: ChunkPages, type: PhysicalType, spec: DecodeSpec): number {
    const layout = layoutOf(type);
    if (layout !== "varlen") return 0;
    return varlenBytes(pages, spec);
  }

  /** Decodes `spec` (pages and out-of-line values loaded) into this target. */
  decode(pages: ChunkPages, spec: DecodeSpec): Vector {
    const count = rowsOf(spec);
    if (count > this.capacity) throw new RangeError("A decode larger than its target");
    const lo = "from" in spec ? spec.from : (spec.rows[0] ?? 0);
    const hi = "from" in spec ? spec.to : (spec.rows[Math.max(0, spec.count - 1)] ?? 0) + 1;
    const facts = pages.decodeFacts?.(lo, Math.max(hi, lo + 1));
    const validity = this.#buffer(VALIDITY, count);
    validity.fill(0, 0, (count + 31) >>> 5);
    const dictionary = pages.dictionary;
    if (
      count > 0 &&
      dictionary !== null &&
      (facts === undefined
        ? pages.isDictionaryRange(lo, hi)
        : (facts & DecodeFact.dictionary) !== 0)
    ) {
      const codes = this.#buffer(CODES, count);
      if ("from" in spec) pages.decodeCodes(spec.from, spec.to, codes, validity, 0);
      else pages.gatherCodes(spec.rows, codes, validity, 0, 0, spec.count);
      return {
        form: "dictionary",
        type: this.type,
        length: count,
        codes,
        validity: allValid(validity, count) ? null : validity,
        dictionary,
        dictionaryId: dictionaryIdOf(dictionary),
      };
    }
    let data: VectorData;
    switch (this.#layout) {
      case "bool":
        data = { layout: "bool", values: this.#buffer(U8, count) };
        break;
      case "i32":
        data = { layout: "i32", values: this.#buffer(I32, count) };
        break;
      case "f32":
        data = { layout: "f32", values: this.#buffer(F32, count) };
        break;
      case "f64":
        data = { layout: "f64", values: this.#buffer(F64, count) };
        break;
      case "int64":
        data = {
          layout: "int64",
          values: isSafeSpan(pages, lo, hi, facts)
            ? { repr: "safe", values: this.#buffer(F64, count) }
            : { repr: "int64", values: this.#buffer(I64, count) },
        };
        break;
      case "interval":
        data = {
          layout: "interval",
          months: this.#buffer(MONTHS, count),
          days: this.#buffer(DAYS, count),
          micros: isSafeSpan(pages, lo, hi, facts)
            ? { repr: "safe", values: this.#buffer(F64, count) }
            : { repr: "int64", values: this.#buffer(I64, count) },
        };
        break;
      case "fixed16":
        data = { layout: "fixed16", bytes: this.#buffer(FIXED16, count) };
        break;
      case "decimal": {
        const scale = pages.directory.scale;
        data = {
          layout: "decimal",
          scale,
          scales: scale === null ? this.#buffer(SCALES, count) : null,
          coefficients: pages.needsInt128
            ? { repr: "int128", limbs: this.#buffer(LIMBS, count) }
            : isSafeSpan(pages, lo, hi, facts)
              ? { repr: "safe", values: this.#buffer(F64, count) }
              : { repr: "int64", values: this.#buffer(I64, count) },
          specials: pages.hasDecimalSpecials ? this.#buffer(SPECIALS, count) : null,
        };
        break;
      }
      case "varlen":
        data = {
          layout: "varlen",
          bytes: this.#varlen(varlenBytes(pages, spec)),
          offsets: this.#buffer(OFFSETS, count),
        };
        break;
    }
    const target: FlatVector = {
      form: "flat",
      type: this.type,
      length: count,
      validity,
      data,
    };
    if ("from" in spec) pages.decodeRange(spec.from, spec.to, target, 0);
    else pages.gather(spec.rows, target, 0, 0, spec.count);
    if (allValid(target.validity, count)) target.validity = null;
    return target;
  }

  /** Bytes this target holds from its memory. */
  get chargedBytes(): number {
    return this.#charged;
  }

  close(): void {
    this.shrink();
  }
}

function rowsOf(spec: DecodeSpec): number {
  return "from" in spec ? spec.to - spec.from : spec.count;
}

function varlenBytes(pages: ChunkPages, spec: DecodeSpec): number {
  return "from" in spec
    ? pages.varlenBytes(spec.from, spec.to)
    : pages.gatherBytes(spec.rows, 0, spec.count);
}

function isSafeSpan(pages: ChunkPages, lo: number, hi: number, facts: number | undefined): boolean {
  if (facts !== undefined) return (facts & DecodeFact.safeInt64) !== 0;
  const [first, end] = pages.pagesInRange(lo, Math.max(hi, lo + 1));
  return pages.isSafe(first, end);
}

function bytesForLayout(
  layout: Layout,
  pages: ChunkPages,
  spec: DecodeSpec,
  dictionaryCodes: boolean,
  omitAllValid: boolean,
  capacity: (bytes: number) => number = EXACT_CAPACITY,
): number {
  const rows = rowsOf(spec);
  const lo = "from" in spec ? spec.from : (spec.rows[0] ?? 0);
  const hi = "from" in spec ? spec.to : (spec.rows[Math.max(0, spec.count - 1)] ?? 0) + 1;
  const facts = pages.decodeFacts?.(lo, Math.max(hi, lo + 1));
  const needValidity = !(
    omitAllValid &&
    rows > 0 &&
    (facts === undefined
      ? pages.isAllValid?.(lo, hi) === true
      : (facts & DecodeFact.allValid) !== 0)
  );
  let bytes = needValidity ? capacity(((rows + 31) >>> 5) * 4) : 0;
  const dictionary = pages.dictionary;
  if (
    dictionaryCodes &&
    rows > 0 &&
    dictionary !== null &&
    (facts === undefined ? pages.isDictionaryRange(lo, hi) : (facts & DecodeFact.dictionary) !== 0)
  )
    return bytes + capacity(rows * 4);
  switch (layout) {
    case "bool":
      return bytes + capacity(rows);
    case "i32":
    case "f32":
      return bytes + capacity(rows * 4);
    case "f64":
    case "int64":
      return bytes + capacity(rows * 8);
    case "interval":
      return bytes + capacity(rows * 4) * 2 + capacity(rows * 8);
    case "fixed16":
      return bytes + capacity(rows * 16);
    case "decimal":
      if (pages.directory.scale === null) bytes += capacity(rows * 2);
      bytes += capacity(rows * (pages.needsInt128 ? 16 : 8));
      if (pages.hasDecimalSpecials) bytes += capacity(rows);
      return bytes;
    case "varlen":
      return bytes + capacity(varlenBytes(pages, spec)) + capacity((rows + 1) * 4);
  }
}

function allValid(validity: Validity | null, count: number): boolean {
  if (validity === null) return true;
  const words = count >>> 5;
  for (let w = 0; w < words; w++) if (validity[w] !== 0xffff_ffff) return false;
  const rest = count & 31;
  if (rest === 0) return true;
  const mask = rest === 31 ? 0x7fff_ffff : (1 << rest) - 1;
  return ((validity[words] ?? 0) & mask) === mask;
}

/** Decodes `spec` into `target` (see `ColumnTarget.decode`). */
export function decodeInto(target: ColumnTarget, pages: ChunkPages, spec: DecodeSpec): Vector {
  return target.decode(pages, spec);
}
