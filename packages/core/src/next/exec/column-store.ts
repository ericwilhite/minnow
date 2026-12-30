/**
 * A chunked columnar store of rows an operator keeps past a batch's borrow: the build side of a
 * hash join, a spill partition read back, a spill page being filled, and the dense output batches
 * a join assembles. Shared across operators: aggregation spill and sort runs use it too.
 *
 * ## Shape
 * - One `FlatVector` per column per chunk. Chunk k holds rows `[k × chunkRows, (k + 1) ×
 *   chunkRows)`, so a row id is `chunk << chunkShift | slot` and a gather is two array reads.
 * - Every chunk of a column shares one representation, fixed by what was appended so far:
 *   - int64-family (int64, time, timestamp, interval µs): `safe` (Float64Array) until a value
 *     outside ±(2^53 − 1) arrives, then `int64` (BigInt64Array) for the whole column. A `int64`
 *     batch whose values are all safe is narrowed on the way in, so the fast path survives pages
 *     that could not prove their bounds.
 *   - decimal coefficients: the highest tier seen (safe → int64 → int128 → wide). Scales are kept
 *     as appended (uniform for a declared scale, per slot otherwise); `specials` always exist.
 *   - dictionary input is flattened; constants are expanded.
 * - int64 words are read and written through Int32 views (lo, hi), never as BigInt values, so
 *   no value allocates except in the wide decimal tier (which is `bigint[]` by definition).
 *
 * ## Memory
 * Every buffer is allocated from the store's `ByteCharge` before it exists, a varlen arena grows
 * with both arenas charged during the copy, and a representation upgrade charges the new chunk
 * buffers before freeing the old ones. When the charge refuses, `append` stops at a row boundary
 * and returns how many rows it took: no row is ever half appended. The caller spills or borrows a
 * progress loan (memory/governor.ts rule 5) and calls again.
 *
 * ## Single-chunk mode
 * With `targetBytes` set, a store is one reusable output chunk: `append` also stops when its
 * varlen bytes would pass the target (one oversized row is admitted alone), `reset` empties it
 * without freeing, and `vectors()` lends the chunk as a batch's columns.
 */
import { bigintBytes } from "../memory/governor.js";
import { layoutOf, type Layout, type PhysicalType } from "../types.js";
import { int128At, setInt128 } from "../vector/int128.js";
import type { ByteCharge } from "../vector/varlen.js";
import {
  BATCH_ROWS,
  allocateData,
  type FlatVector,
  type Validity,
  type Vector,
  type VectorData,
} from "../vector/vector.js";
import { frameTransferList } from "./frame-buffers.js";

/** A destructive, terminal drain. Capacities survive irreversible detachment. */
export interface ChunkTransfer {
  reclassify(buffers: ReadonlySet<ArrayBuffer>): number;
  release(): number;
}

const TWO_32 = 4_294_967_296;
/**
 * Values up to this many bytes are copied with a loop, not `set(subarray(…))`, which allocates
 * a view per value; past it the view's cost is negligible next to the copy.
 */
const LOOP_COPY_BYTES = 4096;
/** Contiguous fixed-width appends of at most this many rows copy by a loop. */
const SMALL_COPY = 16;
const MAX_SAFE = Number.MAX_SAFE_INTEGER;

type Varlen = Extract<VectorData, { layout: "varlen" }>;
type Decimal = Extract<VectorData, { layout: "decimal" }>;
type Interval = Extract<VectorData, { layout: "interval" }>;

/** Coefficient / int64 representation tiers, ordered by width. */
export const TIER_SAFE = 0;
export const TIER_INT64 = 1;
export const TIER_INT128 = 2;
export const TIER_WIDE = 3;
/** An omitted column's slot in the wide tier: it reads as a valid zero, and is released as one. */
const WIDE_ZERO_BYTES = bigintBytes(0n);

// A cache, not scratch: each view is fixed by its array, so sharing it is safe.
const wordViews = new WeakMap<BigInt64Array, Int32Array>();

/** The (lo, hi) Int32 words of a BigInt64Array, cached per array: no BigInt per read. */
export function wordsOf(values: BigInt64Array): Int32Array {
  let view = wordViews.get(values);
  if (view === undefined) {
    view = new Int32Array(values.buffer, values.byteOffset, values.length * 2);
    wordViews.set(values, view);
  }
  return view;
}

/** The value of words (lo, hi) as a number when it is a safe integer, else NaN. */
export function safeFromWords(lo: number, hi: number): number {
  const value = hi * TWO_32 + (lo >>> 0);
  return value >= -MAX_SAFE && value <= MAX_SAFE ? value : Number.NaN;
}

/** Fixed-buffer byte cost for one ColumnStore chunk without allocating a ColumnStore instance. */
export function columnStoreFixedBytes(
  types: readonly PhysicalType[],
  chunkRows: number,
  varlenInitial = 64,
): number {
  const bitmap = ((chunkRows + 31) >>> 5) * 4;
  let perChunk = 0;
  for (const type of types) {
    switch (layoutOf(type)) {
      case "bool":
        perChunk += bitmap + chunkRows;
        break;
      case "i32":
      case "f32":
        perChunk += bitmap + chunkRows * 4;
        break;
      case "f64":
      case "int64":
        perChunk += bitmap + chunkRows * 8;
        break;
      case "fixed16":
      case "interval":
        perChunk += bitmap + chunkRows * 16;
        break;
      case "varlen":
        perChunk += bitmap + (chunkRows + 1) * 4 + varlenInitial;
        break;
      case "decimal": {
        const scales = type.kind === "decimal" && type.scale === null ? chunkRows * 2 : 0;
        perChunk += bitmap + chunkRows * 9 + scales;
        break;
      }
    }
  }
  return perChunk;
}

/** High word of a safe integer (its low word is `value >>> 0`). */
export function hiOfSafe(value: number): number {
  return Math.floor(value / TWO_32) | 0;
}

/** Bit `row` of a validity bitmap (null = valid). */
function valid(validity: Validity | null, row: number): boolean {
  return validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
}

/** A row source resolved once per call: the flat data and how a row maps to a slot. */
interface Source {
  /** 0 flat (slot = row), 1 constant (slot 0), 2 dictionary (slot = codes[row]). */
  readonly form: 0 | 1 | 2;
  readonly flat: FlatVector;
  /** Null bits by row (flat, dictionary) or of slot 0 (constant). */
  readonly validity: Validity | null;
  readonly codes: Int32Array | null;
}

function resolve(vector: Vector): Source {
  if (vector.form === "flat")
    return { form: 0, flat: vector, validity: vector.validity, codes: null };
  if (vector.form === "constant")
    return { form: 1, flat: vector.value, validity: vector.value.validity, codes: null };
  return { form: 2, flat: vector.dictionary, validity: vector.validity, codes: vector.codes };
}

/** Source slot of `row`, or −1 when it is null. */
function slotOf(source: Source, row: number): number {
  switch (source.form) {
    case 0:
      return valid(source.validity, row) ? row : -1;
    case 1:
      return valid(source.validity, 0) ? 0 : -1;
    default:
      return valid(source.validity, row) ? (source.codes?.[row] ?? 0) : -1;
  }
}

/** Representation tier of an int64-family `Int64Values`. */
function int64Tier(values: { readonly repr: "safe" | "int64" }): number {
  return values.repr === "safe" ? TIER_SAFE : TIER_INT64;
}

function decimalTier(data: Decimal): number {
  switch (data.coefficients.repr) {
    case "safe":
      return TIER_SAFE;
    case "int64":
      return TIER_INT64;
    case "int128":
      return TIER_INT128;
    case "wide":
      return TIER_WIDE;
  }
}

/** Rows a store column hands to its writer: either a vector with row ids, or store chunks. */
interface Rows {
  /** Row ids into `vector` (null: identity from `from`), or store row ids (−1: null). */
  readonly ids: ArrayLike<number> | null;
  readonly from: number;
  readonly count: number;
}

class Column {
  readonly chunks: Array<FlatVector | undefined> = [];
  /** One all-ones-initialised bitmap per chunk; `chunk.validity` points at it once it has a null. */
  readonly bitmaps: Array<Validity | undefined> = [];
  /** Bytes used in each varlen chunk's arena. */
  readonly used: number[] = [];
  tier: number;
  hasNulls = false;
  /** Fixed-width layouts: each chunk's value array (int64: only at the safe tier), for gathers. */
  arrays: Array<Int32Array | Float64Array | Float32Array | Uint8Array | undefined> = [];
  readonly skipped: boolean;
  readonly nullVec: Vector | null;
  constructor(
    readonly type: PhysicalType,
    readonly layout: Layout,
    skipped = false,
  ) {
    this.tier = TIER_SAFE;
    this.skipped = skipped;
    this.nullVec = skipped ? nullConstant(type, 0) : null;
  }
}

/** One value of slot `slot` of a decimal flat vector as a bigint coefficient. */
function coefficientAt(data: Decimal, slot: number): bigint {
  const coefficients = data.coefficients;
  switch (coefficients.repr) {
    case "safe":
      return BigInt(coefficients.values[slot] ?? 0);
    case "int64": {
      const words = wordsOf(coefficients.values);
      return (BigInt(words[slot * 2 + 1] ?? 0) << 32n) | BigInt((words[slot * 2] ?? 0) >>> 0);
    }
    case "int128":
      return int128At(coefficients.limbs, slot);
    case "wide":
      return coefficients.values[slot] ?? 0n;
  }
}

export interface ColumnStoreOptions {
  /** Rows per chunk, a power of two ≤ 65,536 (default 2,048). */
  readonly chunkRows?: number;
  /** Single-chunk mode: stop appending when varlen bytes would pass this. */
  readonly targetBytes?: number;
  /** Initial bytes of a varlen chunk arena (default 16 KiB, at most chunkRows × 32). */
  readonly varlenBytes?: number;
  /** Columns that are never read (allocated zero bytes, omitted on append, read as NULL constants). */
  readonly skipped?: ReadonlySet<number>;
  /**
   * Take fewer rows per chunk when the first rows are wide, so one arena stays near
   * `FITTED_ARENA_BYTES`: an arena grows by copying, so the old and the new one are charged
   * together, and a store of a few very large arenas could fill only half of its memory.
   * `chunkRows` is then fixed by the first append, not by the constructor.
   */
  readonly fitWidth?: boolean;
}

/** The arena size a store with `fitWidth` aims for. */
const FITTED_ARENA_BYTES = 512 << 10;
/** The fewest rows per chunk `fitWidth` picks. */
const FITTED_MIN_ROWS = 64;

const F64_CHUNK_POOL: Float64Array[] = [];
const I32_CHUNK_POOL: Int32Array[] = [];
const BITMAP_CHUNK_POOL: Uint32Array[] = [];
const BITMAP_WORDS = (BATCH_ROWS + 31) >>> 5;
const MAX_CHUNK_POOL = 32;

function acquireF64Chunk(rows: number): Float64Array {
  return rows === BATCH_ROWS
    ? (F64_CHUNK_POOL.pop() ?? new Float64Array(rows))
    : new Float64Array(rows);
}

function acquireI32Chunk(rows: number): Int32Array {
  return rows === BATCH_ROWS
    ? (I32_CHUNK_POOL.pop() ?? new Int32Array(rows))
    : new Int32Array(rows);
}

function acquireBitmapChunk(rows: number): Uint32Array {
  if (rows === BATCH_ROWS) {
    const pooled = BITMAP_CHUNK_POOL.pop();
    if (pooled !== undefined) return pooled;
  }
  return new Uint32Array((rows + 31) >>> 5).fill(0xffff_ffff);
}

function recycleBitmapChunk(bitmap: Validity): void {
  if (
    BITMAP_CHUNK_POOL.length < MAX_CHUNK_POOL &&
    bitmap.length === BITMAP_WORDS &&
    bitmap.byteOffset === 0 &&
    bitmap.buffer.byteLength === bitmap.byteLength
  ) {
    bitmap.fill(0xffff_ffff);
    BITMAP_CHUNK_POOL.push(bitmap);
  }
}

function recycleChunkData(data: VectorData): void {
  if (data.layout === "f64") {
    const v = data.values;
    if (
      F64_CHUNK_POOL.length < MAX_CHUNK_POOL &&
      v.length === BATCH_ROWS &&
      v.byteOffset === 0 &&
      v.buffer.byteLength === v.byteLength
    ) {
      F64_CHUNK_POOL.push(v);
    }
  } else if (data.layout === "i32") {
    const v = data.values;
    if (
      I32_CHUNK_POOL.length < MAX_CHUNK_POOL &&
      v.length === BATCH_ROWS &&
      v.byteOffset === 0 &&
      v.buffer.byteLength === v.byteLength
    ) {
      I32_CHUNK_POOL.push(v);
    }
  } else if (data.layout === "int64" && data.values.repr === "safe") {
    const v = data.values.values;
    if (
      F64_CHUNK_POOL.length < MAX_CHUNK_POOL &&
      v.length === BATCH_ROWS &&
      v.byteOffset === 0 &&
      v.buffer.byteLength === v.byteLength
    ) {
      F64_CHUNK_POOL.push(v);
    }
  }
}

export class ColumnStore {
  readonly types: readonly PhysicalType[];
  /** Rows per chunk. Fixed while the store holds a row (see `fitWidth` and `release`). */
  chunkRows = 0;
  chunkShift = 0;
  chunkMask = 0;
  readonly targetBytes: number;
  rows = 0;
  /** Bytes allocated from the charge. */
  retainedBytes = 0;
  readonly #columns: Column[];
  readonly #charge: ByteCharge;
  #varlenInitial = 0;
  readonly #mostChunkRows: number;
  readonly #mostVarlenInitial: number;
  /** True while the first append still picks the rows per chunk. */
  #unfitted: boolean;
  /** A column reached the wide tier. */
  #hasWide = false;
  /** Wide decimal values held (charged per value). */
  #wideBytes = 0;
  #chunkCount = 0;
  #closed = false;
  #draining = false;
  #transfers: Set<() => void> | null = null;
  #prepared: WeakSet<FlatVector> | null = null;

  constructor(
    types: readonly PhysicalType[],
    charge: ByteCharge,
    options: ColumnStoreOptions = {},
  ) {
    const chunkRows = options.chunkRows ?? 2048;
    if (!(chunkRows > 0 && chunkRows <= 65_536 && (chunkRows & (chunkRows - 1)) === 0))
      throw new RangeError("Store chunks are a power of two rows up to 65,536");
    this.types = types;
    this.#mostChunkRows = chunkRows;
    this.#mostVarlenInitial = options.varlenBytes ?? 16_384;
    this.#unfitted = options.fitWidth ?? false;
    this.#setChunkRows(chunkRows);
    this.targetBytes = options.targetBytes ?? Infinity;
    this.#charge = charge;
    const skipped = options.skipped;
    this.#columns = types.map(
      (type, c) => new Column(type, layoutOf(type), skipped?.has(c) ?? false),
    );
  }

  #setChunkRows(rows: number): void {
    this.chunkRows = rows;
    this.chunkShift = Math.log2(rows);
    this.chunkMask = rows - 1;
    this.#varlenInitial = Math.max(64, Math.min(this.#mostVarlenInitial, rows * 32));
  }

  /** `fitWidth`: picks the rows per chunk from the widest column's average over `rows` rows. */
  #fit(rows: number, varlenNeed: (c: number, n: number) => number): void {
    this.#unfitted = false;
    let width = 0;
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c];
      if (column === undefined || column.skipped || column.layout !== "varlen") continue;
      width = Math.max(width, varlenNeed(c, rows) / rows);
    }
    let fitted = this.#mostChunkRows;
    while (fitted > FITTED_MIN_ROWS && fitted * width > FITTED_ARENA_BYTES) fitted >>= 1;
    if (fitted !== this.chunkRows) this.#setChunkRows(fitted);
  }

  get chunkCount(): number {
    return this.#columns.length === 0
      ? this.rows === 0
        ? 0
        : Math.ceil(this.rows / this.chunkRows)
      : this.#chunkCount;
  }

  /** The tier of column `c` (int64-family repr, or decimal coefficient tier). */
  tier(c: number): number {
    return this.#col(c).tier;
  }

  hasNulls(c: number): boolean {
    return this.#col(c).hasNulls;
  }

  /** Chunk k of column c as a flat vector whose `length` is the rows it holds. */
  chunk(c: number, k: number): FlatVector {
    const chunk = this.#col(c).chunks[k];
    if (chunk === undefined) throw new RangeError("No such chunk");
    chunk.length = Math.max(0, Math.min(this.chunkRows, this.rows - k * this.chunkRows));
    return chunk;
  }

  /** Chunk k of column c as a vector (returns a NULL constant for `skipped` columns). */
  chunkVector(c: number, k: number): Vector {
    const column = this.#col(c);
    if (column.skipped && column.nullVec !== null) {
      return {
        ...column.nullVec,
        length: Math.max(0, Math.min(this.chunkRows, this.rows - k * this.chunkRows)),
      };
    }
    return this.chunk(c, k);
  }

  /** Prepare a tight whole chunk for a terminal transfer. The caller pays bounded handoff
   * metadata and drops its cached views in forget. No append/reset/truncate follows this call.
   * Adoption retires only the prepaid subset; release disposes anything copied/refused instead.
   * The private all-valid bitmap is retained when it is not part of the transferred vector.
   */
  transferChunk(c: number, k: number, forget: () => void): ChunkTransfer {
    if (this.#closed) throw new TypeError("Closed store cannot transfer a chunk");
    const column = this.#col(c);
    let chunk: FlatVector | null = this.chunk(c, k);
    if (chunk.data.layout === "decimal" && chunk.data.coefficients.repr === "wide")
      throw new TypeError("Wide JS coefficients cannot transfer");
    this.#prepared ??= new WeakSet();
    if (this.#prepared.has(chunk)) throw new TypeError("Chunk transfer already prepared");
    const pending = new Map(
      frameTransferList({ rowCount: chunk.length, columns: [chunk], dictionaries: [] }).map(
        (buffer) => [buffer, buffer.byteLength] as const,
      ),
    );
    this.#prepared.add(chunk);
    const bitmapMoves = chunk.validity !== null;
    this.#draining = true;
    const abandon = () => {
      pending.clear();
      chunk = null;
    };
    (this.#transfers ??= new Set()).add(abandon);
    const retire = (buffers?: ReadonlySet<ArrayBuffer>) => {
      if (pending.size === 0) return 0;
      let bytes = 0;
      for (const [buffer, capacity] of pending) {
        if (buffers !== undefined && !buffers.has(buffer)) continue;
        pending.delete(buffer);
        bytes += capacity;
      }
      if (chunk !== null && (bytes > 0 || pending.size === 0)) {
        column.chunks[k] = undefined;
        column.arrays[k] = undefined;
        column.used[k] = 0;
        if (bitmapMoves) column.bitmaps[k] = undefined;
        chunk = null;
        forget();
      }
      if (bytes > 0) this.#free(bytes);
      if (pending.size === 0) this.#transfers?.delete(abandon);
      return bytes;
    };
    return { reclassify: retire, release: () => retire() };
  }

  /** Single-chunk mode: the chunk's vectors, `length` = rows. Valid until the next append/reset. */
  vectors(): FlatVector[] {
    // A store without columns counts rows and never holds a chunk.
    if (this.#columns.length > 0 && this.chunkCount === 0 && !this.#addChunk())
      throw new RangeError("Store has no chunk");
    return this.#columns.map((_, c) => this.chunk(c, 0));
  }

  /** Varlen bytes column c holds in chunk k. */
  varlenUsed(c: number, k: number): number {
    return this.#col(c).used[k] ?? 0;
  }

  #col(c: number): Column {
    const column = this.#columns[c];
    if (column === undefined) throw new RangeError(`No column ${String(c)}`);
    return column;
  }

  #allocate(bytes: number): boolean {
    if (!this.#charge.allocate(bytes)) return false;
    this.retainedBytes += bytes;
    return true;
  }

  #free(bytes: number): void {
    this.#charge.free(bytes);
    this.retainedBytes -= bytes;
  }

  /**
   * Bytes an empty store of these columns charges for the chunks holding `rows` rows: the fixed
   * arrays and the initial varlen arenas (growth past them is the values' own).
   */
  fixedBytes(rows: number): number {
    let perChunk = 0;
    for (const column of this.#columns) perChunk += this.#chunkBytes(column);
    return Math.ceil(rows / this.chunkRows) * perChunk;
  }

  /** Bytes of one chunk of a column at `tier`. */
  #chunkBytesAtTier(column: Column, tier: number): number {
    const rows = this.chunkRows;
    const bitmap = ((rows + 31) >>> 5) * 4;
    switch (column.layout) {
      case "bool":
        return bitmap + rows;
      case "i32":
      case "f32":
        return bitmap + rows * 4;
      case "f64":
      case "int64":
        return bitmap + rows * 8;
      case "fixed16":
        return bitmap + rows * 16;
      case "interval":
        return bitmap + rows * 16;
      case "varlen":
        return bitmap + (rows + 1) * 4 + this.#varlenInitial;
      case "decimal": {
        const scales = column.type.kind === "decimal" && column.type.scale === null ? rows * 2 : 0;
        const width = tier === TIER_INT128 ? 16 : 8;
        return bitmap + rows * (width + 1) + scales;
      }
    }
  }

  /** Bytes of one chunk of a column at its current tier. */
  #chunkBytes(column: Column): number {
    return this.#chunkBytesAtTier(column, column.tier);
  }

  /** Exact storage tier of a flat vector (`0` safe/non-tiered, `1` int64, `2` int128, `3` wide). */
  static vectorTier(vector: FlatVector): number {
    const data = vector.data;
    if (data.layout === "int64") return int64Tier(data.values);
    if (data.layout === "interval") return int64Tier(data.micros);
    if (data.layout === "decimal") return decimalTier(data);
    return 0;
  }

  /** Uncreated chunk bytes (0 once chunk 0 exists) plus exact sequential peak of tier upgrades. */
  stepBytesForTiers(tiers: Uint8Array | undefined, sourceCols: readonly number[]): number {
    return this.#stepBytesForTiers(sourceCols, tiers, null);
  }

  /** Uncreated chunk bytes (0 once chunk 0 exists) plus exact sequential peak of tier upgrades. */
  stepBytesFromStore(source: ColumnStore, sourceCols: readonly number[]): number {
    return this.#stepBytesForTiers(sourceCols, undefined, source);
  }

  #stepBytesForTiers(
    sourceCols: readonly number[],
    tiers: Uint8Array | undefined,
    source: ColumnStore | null,
  ): number {
    const bytes = this.#chunkCount === 0 ? this.fixedBytes(1) : 0;
    const totalChunks = Math.max(1, this.#chunkCount);
    let net = 0;
    let peak = 0;
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c];
      if (column === undefined || column.skipped) continue;
      const src = sourceCols[c] ?? -1;
      if (src < 0) continue;
      const needTier = source !== null ? source.#col(src).tier : (tiers?.[src] ?? 0);
      if (needTier > column.tier) {
        const before = this.#chunkBytes(column) * totalChunks;
        const after = this.#chunkBytesAtTier(column, needTier) * totalChunks;
        if (net + after > peak) peak = net + after;
        net += after - before;
      }
    }
    return bytes + peak;
  }

  #newData(column: Column): VectorData {
    const rows = this.chunkRows;
    const type = column.type;
    const int64 = (tier: number) =>
      tier === TIER_SAFE
        ? ({ repr: "safe", values: acquireF64Chunk(rows) } as const)
        : ({ repr: "int64", values: new BigInt64Array(rows) } as const);
    switch (column.layout) {
      case "bool":
        return { layout: "bool", values: new Uint8Array(rows) };
      case "i32":
        return { layout: "i32", values: acquireI32Chunk(rows) };
      case "f32":
        return { layout: "f32", values: new Float32Array(rows) };
      case "f64":
        return { layout: "f64", values: acquireF64Chunk(rows) };
      case "int64":
        return { layout: "int64", values: int64(column.tier) };
      case "fixed16":
        return { layout: "fixed16", bytes: new Uint8Array(rows * 16) };
      case "interval":
        return {
          layout: "interval",
          months: new Int32Array(rows),
          days: new Int32Array(rows),
          micros: int64(column.tier),
        };
      case "varlen":
        return {
          layout: "varlen",
          bytes: new Uint8Array(this.#varlenInitial),
          offsets: new Int32Array(rows + 1),
        };
      case "decimal": {
        const declared = type.kind === "decimal" ? type.scale : null;
        const coefficients =
          column.tier === TIER_INT128
            ? ({ repr: "int128", limbs: new Uint32Array(rows * 4) } as const)
            : column.tier === TIER_WIDE
              ? ({ repr: "wide", values: new Array<bigint>(rows).fill(0n) } as const)
              : int64(column.tier);
        return {
          layout: "decimal",
          scale: declared === null ? null : Math.max(0, declared),
          scales: declared === null ? new Uint16Array(rows) : null,
          coefficients,
          specials: new Uint8Array(rows),
        };
      }
    }
  }

  #addChunk(): boolean {
    let bytes = 0;
    for (const column of this.#columns) if (!column.skipped) bytes += this.#chunkBytes(column);
    if (!this.#allocate(bytes)) return false;
    for (const column of this.#columns) {
      if (column.skipped) continue;
      column.chunks.push({
        form: "flat",
        type: column.type,
        length: 0,
        validity: null,
        data: this.#newData(column),
      });
      column.bitmaps.push(acquireBitmapChunk(this.chunkRows));
      column.used.push(0);
      pushArray(column);
    }
    this.#chunkCount++;
    return true;
  }

  /**
   * Converts every chunk of `column` to `tier`, charging the new buffers before freeing the old.
   * False (nothing changed) when the charge refuses.
   */
  #upgrade(column: Column, tier: number): boolean {
    if (tier <= column.tier) return true;
    const before = this.#chunkBytes(column);
    const previous = column.tier;
    column.tier = tier;
    const after = this.#chunkBytes(column);
    column.tier = previous;
    const chunks = column.chunks.length;
    // The wide tier keeps each value as its own BigInt, those already in the column included.
    const wide = tier === TIER_WIDE ? this.#wideColumnBytes(column) : 0;
    if (!this.#allocate(after * chunks + wide)) return false;
    this.#wideBytes += wide;
    for (let k = 0; k < chunks; k++) {
      const old = column.chunks[k];
      if (old === undefined) continue;
      const usedRows = old.length;
      column.tier = tier;
      const data = this.#newData(column);
      column.tier = previous;
      if (usedRows > 0) {
        if (column.layout === "int64" || column.layout === "interval") {
          const from = column.layout === "int64" ? (old.data as { values: unknown }) : null;
          const oldValues =
            from !== null
              ? (old.data as Extract<VectorData, { layout: "int64" }>).values
              : (old.data as Interval).micros;
          const newValues =
            column.layout === "int64"
              ? (data as Extract<VectorData, { layout: "int64" }>).values
              : (data as Interval).micros;
          if (oldValues.repr === "safe" && newValues.repr === "int64") {
            const words = wordsOf(newValues.values);
            const srcVals = oldValues.values;
            for (let i = 0; i < usedRows; i++) {
              const value = srcVals[i] ?? 0;
              words[i * 2] = value >>> 0;
              words[i * 2 + 1] = hiOfSafe(value);
            }
          }
          if (column.layout === "interval") {
            (data as Interval).months.set((old.data as Interval).months.subarray(0, usedRows));
            (data as Interval).days.set((old.data as Interval).days.subarray(0, usedRows));
          }
        } else if (column.layout === "decimal") {
          const source = old.data as Decimal;
          const target = data as Decimal;
          if (target.scales !== null && source.scales !== null)
            target.scales.set(source.scales.subarray(0, usedRows));
          if (source.specials !== null) target.specials?.set(source.specials.subarray(0, usedRows));
          const coefficients = target.coefficients;
          if (coefficients.repr === "int64") {
            const srcVals = (source.coefficients as { values: Float64Array }).values;
            const words = wordsOf(coefficients.values);
            for (let i = 0; i < usedRows; i++) {
              const value = srcVals[i] ?? 0;
              words[i * 2] = value >>> 0;
              words[i * 2 + 1] = hiOfSafe(value);
            }
          } else if (coefficients.repr === "int128") {
            const limbs = coefficients.limbs;
            for (let i = 0; i < usedRows; i++) writeLimbsFrom(limbs, i, source, i);
          } else if (coefficients.repr === "wide") {
            const vals = coefficients.values;
            for (let i = 0; i < usedRows; i++)
              if (valid(old.validity, i)) vals[i] = coefficientAt(source, i);
          }
        }
      }
      column.chunks[k] = {
        form: "flat",
        type: column.type,
        length: old.length,
        validity: old.validity,
        data,
      };
    }
    this.#free(before * chunks);
    column.tier = tier;
    if (tier === TIER_WIDE) this.#hasWide = true;
    column.arrays = [];
    for (let k = 0; k < column.chunks.length; k++) pushArray(column, k);
    return true;
  }

  /** Bytes the values of a decimal column take as BigInts. A null slot holds none. */
  #wideColumnBytes(column: Column): number {
    let bytes = 0;
    for (const chunk of column.chunks) {
      if (chunk?.data.layout !== "decimal") continue;
      for (let i = 0; i < chunk.length; i++)
        if (valid(chunk.validity, i)) bytes += bigintBytes(coefficientAt(chunk.data, i));
    }
    return bytes;
  }

  /** Gives back every BigInt. A reader may still hold a chunk, so its array lets go of them. */
  #releaseAllWide(): void {
    for (const column of this.#columns)
      for (const chunk of column.chunks)
        if (chunk?.data.layout === "decimal" && chunk.data.coefficients.repr === "wide")
          chunk.data.coefficients.values.length = 0;
    this.#free(this.#wideBytes);
    this.#wideBytes = 0;
  }

  /** Gives back the BigInts of rows `from … to`, and drops them from their slots. */
  #releaseWide(from: number, to: number): void {
    if (this.#wideBytes === 0) return;
    if (from === 0 && to === this.rows) {
      this.#releaseAllWide();
      return;
    }
    let bytes = 0;
    for (const column of this.#columns) {
      if (column.layout !== "decimal" || column.tier !== TIER_WIDE) continue;
      for (let row = from; row < to; row++) {
        const chunk = column.chunks[row >>> this.chunkShift];
        const slot = row & this.chunkMask;
        if (chunk === undefined || !valid(chunk.validity, slot)) continue;
        const { coefficients } = chunk.data as Decimal;
        if (coefficients.repr !== "wide") continue;
        bytes += bigintBytes(coefficients.values[slot] ?? 0n);
        coefficients.values[slot] = 0n;
      }
    }
    this.#wideBytes -= bytes;
    this.#free(bytes);
  }

  /**
   * Appends rows of `vectors` (one per store column): active rows `ids[from … from + count)` (or
   * `from … from + count` when `ids` is null). Returns how many it appended, in order; fewer than
   * `count` when the charge refused (or, in single-chunk mode, the chunk or its byte target filled).
   */
  append(
    vectors: readonly Vector[],
    ids: ArrayLike<number> | null,
    from: number,
    count: number,
    dense?: { readonly vectors: readonly Vector[]; readonly from: number },
  ): number {
    const sources = vectors.map(resolve);
    // Optional dense tail: the store's last columns, row k of this call at `dense.from + k`.
    const tail = dense?.vectors.length ?? 0;
    if (tail > 0 && dense !== undefined)
      for (const vector of dense.vectors) sources.push(resolve(vector));
    const split = sources.length - tail;
    const denseFrom = dense?.from ?? 0;
    return this.#appendWith(
      count,
      (n, done) =>
        this.#prepareVectors(sources, ids, from + done, denseFrom + done, split, n) &&
        (this.#writeVectors(sources, ids, from + done, denseFrom + done, split, n), true),
      (c, n, done) =>
        c >= split
          ? this.#varlenNeedVector(sources[c], null, denseFrom + done, n)
          : this.#varlenNeedVector(sources[c], ids, from + done, n),
    );
  }

  /**
   * Appends rows of `source` by store row id: `ids[start … start + count)`, where −1 appends a
   * null row. Columns map store-to-store by position (`columns[c]` is the source column of `c`);
   * `columns[c] < 0` skips column c: its slots are left unwritten (empty for varlen), for a
   * caller that never reads them (the window's partition column, emitted as a constant).
   */
  appendFrom(
    source: ColumnStore,
    columns: readonly number[],
    ids: ArrayLike<number>,
    start: number,
    count: number,
  ): number {
    return this.#appendWith(
      count,
      (n, done) => {
        const rows: Rows = { ids, from: start + done, count: n };
        return (
          this.#prepareStore(source, columns, rows) &&
          (this.#writeStore(source, columns, rows), true)
        );
      },
      (c, n, done) =>
        (columns[c] ?? 0) < 0
          ? 0
          : this.#varlenNeedStore(source, columns[c] ?? 0, { ids, from: start + done, count: n }),
    );
  }

  /**
   * The shared append loop: per tail-chunk segment, reserve varlen bytes (halving the segment if
   * refused), prepare tiers, write, commit.
   */
  #appendWith(
    count: number,
    write: (n: number, done: number) => boolean,
    varlenNeed: (c: number, n: number, done: number) => number,
  ): number {
    if (this.#closed) return 0;
    if (this.#draining) throw new TypeError("Cannot append after a terminal chunk transfer");
    // A zero-column tuple still contributes a row, but allocates no column chunks.
    if (this.#columns.length === 0) {
      const taken = Math.max(
        0,
        this.targetBytes === Infinity ? count : Math.min(count, this.chunkRows - this.rows),
      );
      this.rows += taken;
      return taken;
    }
    if (this.#unfitted && count > 0)
      this.#fit(Math.min(count, this.#mostChunkRows), (c, n) => varlenNeed(c, n, 0));
    let done = 0;
    while (done < count) {
      if (this.rows === this.chunkCount * this.chunkRows) {
        if (this.targetBytes !== Infinity && this.chunkCount > 0) return done;
        if (!this.#addChunk()) return done;
      }
      const k = this.chunkCount - 1;
      const at = this.rows - k * this.chunkRows;
      let n = Math.min(this.chunkRows - at, count - done);
      for (;;) {
        const fits = this.#reserveVarlen(k, at, n, done, varlenNeed);
        if (fits === n) break;
        if (fits <= 0) return done;
        n = fits;
      }
      // Refused a wider tier, or the rows' BigInts: fewer rows may need neither.
      while (!write(n, done)) {
        if (n === 1) return done;
        n >>= 1;
      }
      this.rows += n;
      done += n;
      for (const column of this.#columns) {
        const chunk = column.chunks[k];
        if (chunk !== undefined) chunk.length = at + n;
      }
    }
    return done;
  }

  /**
   * Grows varlen arenas of chunk k for n more rows. Returns n when they fit, a smaller row count
   * to retry with, or 0 when not even one row fits.
   */
  #reserveVarlen(
    k: number,
    at: number,
    n: number,
    done: number,
    varlenNeed: (c: number, n: number, done: number) => number,
  ): number {
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c];
      if (column === undefined || column.skipped || column.layout !== "varlen") continue;
      const used = column.used[k] ?? 0;
      const need = varlenNeed(c, n, done);
      if (used + need > this.targetBytes && (at > 0 || n > 1)) {
        if (n === 1) return 0;
        return Math.max(1, n >> 1);
      }
      const chunk = column.chunks[k];
      if (chunk === undefined) return 0;
      const data = chunk.data as Varlen;
      if (used + need <= data.bytes.length) continue;
      const size = this.#growTo(data.bytes.length, used + need);
      if (!this.#allocate(size)) {
        if (n === 1) return 0;
        return Math.max(1, n >> 1);
      }
      const grown = new Uint8Array(size);
      grown.set(data.bytes.subarray(0, used));
      this.#free(data.bytes.length);
      column.chunks[k] = {
        form: "flat",
        type: column.type,
        length: chunk.length,
        validity: chunk.validity,
        data: { layout: "varlen", bytes: grown, offsets: data.offsets },
      };
    }
    return n;
  }

  /**
   * The arena size growth picks: doubling, but in single-chunk mode exactly the need once it
   * passes the target (one oversized value is charged at its size, not twice it), and never past
   * the target before that: an arena may start at any size, and doubling need not land on it.
   */
  #growTo(length: number, need: number): number {
    if (this.targetBytes !== Infinity && need > this.targetBytes) return need;
    let size = Math.max(1, length) * 2;
    while (size < need) size *= 2;
    return Math.min(size, this.targetBytes);
  }

  /** Bytes a varlen arena of chunk k must grow by to take `length` more (0 if it fits). */
  #arenaGrowth(column: Column, k: number, newChunk: boolean, length: number): number {
    const used = newChunk ? 0 : (column.used[k] ?? 0);
    const current = newChunk
      ? this.#varlenInitial
      : ((column.chunks[k]?.data as Varlen | undefined)?.bytes.length ?? 0);
    return used + length <= current ? 0 : this.#growTo(current, used + length);
  }

  #varlenNeedVector(
    source: Source | undefined,
    ids: ArrayLike<number> | null,
    from: number,
    count: number,
  ): number {
    if (source === undefined || count === 0) return 0;
    const offsets = (source.flat.data as Varlen).offsets;
    const validity = source.validity;
    if (source.form === 0) {
      if (validity === null) {
        if (ids === null) return (offsets[from + count] ?? 0) - (offsets[from] ?? 0);
        let bytes = 0;
        for (let i = 0; i < count; i++) {
          const row = ids[from + i] ?? 0;
          bytes += (offsets[row + 1] ?? 0) - (offsets[row] ?? 0);
        }
        return bytes;
      }
      let bytes = 0;
      if (ids === null) {
        for (let i = 0; i < count; i++) {
          const row = from + i;
          if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0)
            bytes += (offsets[row + 1] ?? 0) - (offsets[row] ?? 0);
        }
      } else {
        for (let i = 0; i < count; i++) {
          const row = ids[from + i] ?? 0;
          if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0)
            bytes += (offsets[row + 1] ?? 0) - (offsets[row] ?? 0);
        }
      }
      return bytes;
    }
    if (source.form === 1) {
      return validity === null || ((validity[0] ?? 0) & 1) !== 0
        ? count * ((offsets[1] ?? 0) - (offsets[0] ?? 0))
        : 0;
    }
    const codes = source.codes;
    if (codes === null) return 0;
    let bytes = 0;
    if (validity === null) {
      if (ids === null) {
        for (let i = 0; i < count; i++) {
          const code = codes[from + i] ?? 0;
          bytes += (offsets[code + 1] ?? 0) - (offsets[code] ?? 0);
        }
      } else {
        for (let i = 0; i < count; i++) {
          const code = codes[ids[from + i] ?? 0] ?? 0;
          bytes += (offsets[code + 1] ?? 0) - (offsets[code] ?? 0);
        }
      }
    } else if (ids === null) {
      for (let i = 0; i < count; i++) {
        const row = from + i;
        if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
          const code = codes[row] ?? 0;
          bytes += (offsets[code + 1] ?? 0) - (offsets[code] ?? 0);
        }
      }
    } else {
      for (let i = 0; i < count; i++) {
        const row = ids[from + i] ?? 0;
        if (((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) {
          const code = codes[row] ?? 0;
          bytes += (offsets[code + 1] ?? 0) - (offsets[code] ?? 0);
        }
      }
    }
    return bytes;
  }

  #varlenNeedStore(source: ColumnStore, c: number, rows: Rows): number {
    const column = source.#col(c);
    if (column.skipped) return 0;
    const shift = source.chunkShift;
    const mask = source.chunkMask;
    let bytes = 0;
    for (let i = 0; i < rows.count; i++) {
      const id = rows.ids?.[rows.from + i] ?? -1;
      if (id < 0) continue;
      const chunk = column.chunks[id >>> shift];
      if (chunk === undefined) continue;
      const slot = id & mask;
      if (!valid(chunk.validity, slot)) continue;
      const offsets = (chunk.data as Varlen).offsets;
      bytes += (offsets[slot + 1] ?? 0) - (offsets[slot] ?? 0);
    }
    return bytes;
  }

  /** Raises column tiers so the incoming vector rows fit; false if the charge refused. */
  #prepareVectors(
    sources: readonly Source[],
    ids: ArrayLike<number> | null,
    from: number,
    denseFrom: number,
    split: number,
    n: number,
  ): boolean {
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c];
      const source = sources[c];
      if (column === undefined || column.skipped || source === undefined) continue;
      const need =
        c >= split
          ? this.#tierNeedVector(column, source, null, denseFrom, n)
          : this.#tierNeedVector(column, source, ids, from, n);
      if (need > column.tier && !this.#upgrade(column, need)) return false;
    }
    return this.#chargeWide((c) => {
      const source = sources[c];
      if (source === undefined) return 0;
      let bytes = 0;
      for (let i = 0; i < n; i++) {
        const row = c >= split ? denseFrom + i : ids === null ? from + i : (ids[from + i] ?? 0);
        bytes += this.#wideRowBytesVector(source, row);
      }
      return bytes;
    });
  }

  /** Charges the BigInts of the rows about to be written; false (nothing charged) when refused. */
  #chargeWide(bytesOf: (c: number) => number): boolean {
    if (!this.#hasWide) return true;
    let bytes = 0;
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c];
      if (column?.layout !== "decimal" || column.tier !== TIER_WIDE || column.skipped) continue;
      bytes += bytesOf(c);
    }
    if (bytes === 0) return true;
    if (!this.#allocate(bytes)) return false;
    this.#wideBytes += bytes;
    return true;
  }

  #tierNeedVector(
    column: Column,
    source: Source,
    ids: ArrayLike<number> | null,
    from: number,
    count: number,
  ): number {
    const data = source.flat.data;
    let values: { readonly repr: "safe" | "int64"; readonly values: Float64Array | BigInt64Array };
    if (data.layout === "int64") values = data.values;
    else if (data.layout === "interval") values = data.micros;
    else if (data.layout === "decimal") {
      const tier = decimalTier(data);
      if (tier <= column.tier) return tier;
      if (tier === TIER_INT64) {
        values = data.coefficients as { repr: "int64"; values: BigInt64Array };
      } else if (tier === TIER_INT128) {
        const limbs = (data.coefficients as { repr: "int128"; limbs: Uint32Array }).limbs;
        const specials = data.specials;
        let need = column.tier;
        for (let i = 0; i < count; i++) {
          const row = ids === null ? from + i : (ids[from + i] ?? 0);
          const slot = slotOf(source, row);
          if (slot < 0) continue;
          if (specials !== null && (specials[slot] ?? 0) !== 0) continue;
          const base = slot * 4;
          const w0 = (limbs[base] ?? 0) | 0;
          const w1 = (limbs[base + 1] ?? 0) | 0;
          const sign = w1 >> 31;
          if (((limbs[base + 2] ?? 0) | 0) !== sign || ((limbs[base + 3] ?? 0) | 0) !== sign) {
            return TIER_INT128;
          }
          if (need < TIER_INT64 && Number.isNaN(safeFromWords(w0, w1))) need = TIER_INT64;
        }
        return need;
      } else {
        return tier;
      }
    } else return column.tier;
    if (values.repr === "safe" || column.tier >= TIER_INT64) return int64Tier(values);
    // Narrow optimistically: an int64 batch whose values are safe keeps the safe column.
    const words = wordsOf(values.values as BigInt64Array);
    for (let i = 0; i < count; i++) {
      const row = ids === null ? from + i : (ids[from + i] ?? 0);
      const slot = slotOf(source, row);
      if (slot < 0) continue;
      if (Number.isNaN(safeFromWords(words[slot * 2] ?? 0, words[slot * 2 + 1] ?? 0)))
        return TIER_INT64;
    }
    return TIER_SAFE;
  }

  #prepareStore(source: ColumnStore, columns: readonly number[], rows: Rows): boolean {
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c];
      if (column === undefined || column.skipped || (columns[c] ?? 0) < 0) continue;
      const need = source.#col(columns[c] ?? 0).tier;
      if (need > column.tier && !this.#upgrade(column, need)) return false;
    }
    return this.#chargeWide((c) => {
      const from = columns[c] ?? 0;
      if (from < 0) return rows.count * WIDE_ZERO_BYTES;
      let bytes = 0;
      for (let i = 0; i < rows.count; i++)
        bytes += this.#wideRowBytesStore(source, from, rows.ids?.[rows.from + i] ?? -1);
      return bytes;
    });
  }

  #writeVectors(
    sources: readonly Source[],
    ids: ArrayLike<number> | null,
    from: number,
    denseFrom: number,
    split: number,
    n: number,
  ): void {
    const k = this.chunkCount - 1;
    const at = this.rows - k * this.chunkRows;
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c];
      const source = sources[c];
      if (column === undefined || column.skipped || source === undefined) continue;
      if (c >= split) writeFromSource(column, k, at, source, null, denseFrom, n);
      else writeFromSource(column, k, at, source, ids, from, n);
    }
  }

  #writeStore(source: ColumnStore, columns: readonly number[], rows: Rows): void {
    const k = this.chunkCount - 1;
    const at = this.rows - k * this.chunkRows;
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c];
      if (column === undefined || column.skipped) continue;
      if ((columns[c] ?? 0) < 0) {
        skipRows(column, k, at, rows.count);
        continue;
      }
      writeFromStore(column, k, at, source.#col(columns[c] ?? 0), source.chunkShift, rows);
    }
  }

  #wideRowBytesVector(source: Source, row: number): number {
    const slot = slotOf(source, row);
    if (slot < 0 || source.flat.data.layout !== "decimal") return 0;
    return bigintBytes(coefficientAt(source.flat.data, slot));
  }

  #wideRowBytesStore(source: ColumnStore, col: number, id: number): number {
    if (id < 0) return 0;
    const srcCol = source.#col(col);
    const chunk = srcCol.chunks[id >>> source.chunkShift];
    if (chunk?.data.layout !== "decimal") return 0;
    const at = id & source.chunkMask;
    if (!valid(chunk.validity, at)) return 0;
    return bigintBytes(coefficientAt(chunk.data, at));
  }

  /**
   * An upper bound of the bytes appending row `row` of `vectors` would allocate (a new chunk,
   * varlen arenas growing by doubling, tier upgrades, and wide decimal BigInt charges): the size
   * of a progress loan for one row.
   */
  appendNeed(vectors: readonly Vector[], row: number): number {
    const sources = vectors.map(resolve);
    if (this.#unfitted) this.#fit(1, (c) => this.#varlenNeedVector(sources[c], [row], 0, 1));
    let bytes = 0;
    let upgradeNet = 0;
    let upgradePeak = 0;
    let wide = 0;
    const newChunk = this.rows === this.chunkCount * this.chunkRows;
    const totalChunks = this.chunkCount + (newChunk ? 1 : 0);
    const k = this.chunkCount - 1;
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c];
      if (column === undefined || column.skipped) continue;
      if (newChunk) bytes += this.#chunkBytes(column);
      const source = sources[c];
      if (source === undefined) continue;
      if (column.layout === "varlen") {
        const length = this.#varlenNeedVector(source, [row], 0, 1);
        bytes += this.#arenaGrowth(column, k, newChunk, length);
      } else {
        const needTier = this.#tierNeedVector(column, source, [row], 0, 1);
        if (needTier > column.tier) {
          const before = this.#chunkBytes(column) * totalChunks;
          const after =
            this.#chunkBytesAtTier(column, needTier) * totalChunks +
            (needTier === TIER_WIDE ? this.#wideColumnBytes(column) : 0);
          if (upgradeNet + after > upgradePeak) upgradePeak = upgradeNet + after;
          upgradeNet += after - before;
        }
        if (column.layout === "decimal" && Math.max(column.tier, needTier) === TIER_WIDE) {
          wide += this.#wideRowBytesVector(source, row);
        }
      }
    }
    return bytes + Math.max(upgradePeak, upgradeNet + wide);
  }

  /** `appendNeed` for one row `id` of another store. */
  appendFromNeed(source: ColumnStore, columns: readonly number[], id: number): number {
    if (this.#unfitted)
      this.#fit(1, (c) =>
        (columns[c] ?? 0) < 0
          ? 0
          : this.#varlenNeedStore(source, columns[c] ?? 0, { ids: [id], from: 0, count: 1 }),
      );
    let bytes = 0;
    let upgradeNet = 0;
    let upgradePeak = 0;
    let wide = 0;
    const newChunk = this.rows === this.chunkCount * this.chunkRows;
    const totalChunks = this.chunkCount + (newChunk ? 1 : 0);
    const k = this.chunkCount - 1;
    for (let c = 0; c < this.#columns.length; c++) {
      const column = this.#columns[c];
      if (column === undefined || column.skipped) continue;
      if (newChunk) bytes += this.#chunkBytes(column);
      const src = columns[c] ?? 0;
      if (src < 0) {
        if (column.layout === "decimal" && column.tier === TIER_WIDE) wide += WIDE_ZERO_BYTES;
        continue;
      }
      if (column.layout === "varlen") {
        const length = this.#varlenNeedStore(source, src, { ids: [id], from: 0, count: 1 });
        bytes += this.#arenaGrowth(column, k, newChunk, length);
      } else {
        const needTier = source.#col(src).tier;
        if (needTier > column.tier) {
          const before = this.#chunkBytes(column) * totalChunks;
          const after =
            this.#chunkBytesAtTier(column, needTier) * totalChunks +
            (needTier === TIER_WIDE ? this.#wideColumnBytes(column) : 0);
          if (upgradeNet + after > upgradePeak) upgradePeak = upgradeNet + after;
          upgradeNet += after - before;
        }
        if (column.layout === "decimal" && Math.max(column.tier, needTier) === TIER_WIDE) {
          wide += this.#wideRowBytesStore(source, src, id);
        }
      }
    }
    return bytes + Math.max(upgradePeak, upgradeNet + wide);
  }

  /**
   * Rewrites every existing chunk of varlen column `c` from `getChunk(k, offset, len)`.
   * Used when an external dictionary capture falls back to resident flat storage.
   * Returns false (leaving chunks unchanged) if varlen arena growth is refused by the charge.
   */
  backfillVarlenColumn(c: number, getChunk: (offset: number, count: number) => Vector): boolean {
    const column = this.#col(c);
    if (column.skipped || column.layout !== "varlen") return true;
    const chunks = this.#chunkCount;
    const resolved: Array<{ source: Source; count: number; need: number }> = [];
    for (let k = 0; k < chunks; k++) {
      const offset = k * this.chunkRows;
      const count = Math.max(0, Math.min(this.chunkRows, this.rows - offset));
      const vec = getChunk(offset, count);
      const source = resolve(vec);
      const need = this.#varlenNeedVector(source, null, 0, count);
      resolved.push({ source, count, need });
    }
    // Grow any undersized chunk arenas first so a refusal leaves column state consistent.
    for (let k = 0; k < chunks; k++) {
      const entry = resolved[k];
      const chunk = column.chunks[k];
      if (entry === undefined || chunk === undefined) continue;
      const data = chunk.data as Varlen;
      if (entry.need <= data.bytes.length) continue;
      const size = this.#growTo(data.bytes.length, entry.need);
      if (!this.#allocate(size)) return false;
      const grown = new Uint8Array(size);
      this.#free(data.bytes.length);
      column.chunks[k] = {
        form: "flat",
        type: column.type,
        length: chunk.length,
        validity: null,
        data: { layout: "varlen", bytes: grown, offsets: data.offsets },
      };
    }
    column.hasNulls = false;
    for (let k = 0; k < chunks; k++) {
      const entry = resolved[k];
      const chunk = column.chunks[k];
      if (entry === undefined || chunk === undefined) continue;
      column.used[k] = 0;
      chunk.validity = null;
      column.bitmaps[k]?.fill(0xffff_ffff);
      writeFromSource(column, k, 0, entry.source, null, 0, entry.count);
      chunk.length = entry.count;
    }
    return true;
  }

  /**
   * Frees chunk k once its rows were read for the last time, front to back, where `truncate` goes
   * back to front. The store takes no more rows until every chunk is gone and `restart` empties it.
   */
  dropChunk(k: number): void {
    this.#draining = true;
    this.#releaseWide(k * this.chunkRows, Math.min(this.rows, (k + 1) * this.chunkRows));
    let bytes = 0;
    for (const column of this.#columns) {
      const chunk = column.chunks[k];
      if (chunk === undefined) continue;
      bytes += this.#chunkBytes(column);
      if (column.layout === "varlen")
        bytes += (chunk.data as Varlen).bytes.length - this.#varlenInitial;
      column.chunks[k] = undefined;
      column.arrays[k] = undefined;
      column.bitmaps[k] = undefined;
      column.used[k] = 0;
    }
    if (bytes > 0) this.#free(bytes);
  }

  /** Empties a store whose chunks were all dropped (`dropChunk`), so it can take rows again. */
  restart(): void {
    for (const column of this.#columns) {
      if (this.#transfers !== null || column.chunks.some((chunk) => chunk !== undefined))
        throw new TypeError("Cannot restart a store that still holds chunks");
      column.chunks.length = 0;
      column.bitmaps.length = 0;
      column.used.length = 0;
      column.arrays.length = 0;
    }
    this.#draining = false;
    this.rows = 0;
    this.#chunkCount = 0;
  }

  /** Drops rows past `rows`, freeing whole chunks beyond it. */
  truncate(rows: number): void {
    if (this.#draining) throw new TypeError("Cannot truncate after a terminal chunk transfer");
    if (rows < 0 || rows > this.rows) throw new RangeError("Truncate outside the store");
    this.#releaseWide(rows, this.rows);
    const keep = Math.ceil(rows / this.chunkRows);
    for (const column of this.#columns) {
      while (column.chunks.length > keep) {
        const chunk = column.chunks.pop();
        column.bitmaps.pop();
        column.used.pop();
        column.arrays.length = Math.min(column.arrays.length, column.chunks.length);
        if (chunk === undefined) continue;
        let bytes = this.#chunkBytes(column);
        if (column.layout === "varlen")
          bytes += (chunk.data as Varlen).bytes.length - this.#varlenInitial;
        this.#free(bytes);
      }
    }
    this.rows = rows;
    this.#chunkCount = keep;
    const last = keep - 1;
    if (last >= 0) {
      const at = rows - last * this.chunkRows;
      for (const column of this.#columns) {
        const chunk = column.chunks[last];
        if (chunk === undefined) continue;
        chunk.length = at;
        if (column.layout === "varlen") column.used[last] = (chunk.data as Varlen).offsets[at] ?? 0;
      }
    }
  }

  /**
   * Empties the store, keeping its first chunk's buffers but shrinking an arena past the target
   * (with `shrink`, every arena past its initial size: give a progress loan back).
   */
  reset(shrink = false): void {
    if (this.#draining) throw new TypeError("Cannot reset after a terminal chunk transfer");
    if (this.#chunkCount > 1) this.truncate(this.chunkRows);
    this.rows = 0;
    for (const column of this.#columns) {
      const bitmap = column.bitmaps[0];
      bitmap?.fill(0xffff_ffff);
      const chunk = column.chunks[0];
      if (chunk === undefined) continue;
      chunk.validity = null;
      chunk.length = 0;
      column.used[0] = 0;
      column.hasNulls = false;
      if (column.layout === "varlen") {
        const data = chunk.data as Varlen;
        const limit = shrink
          ? this.#varlenInitial
          : Math.max(this.#varlenInitial, this.targetBytes === Infinity ? 0 : this.targetBytes);
        if (data.bytes.length > limit) {
          this.#free(data.bytes.length - this.#varlenInitial);
          column.chunks[0] = {
            form: "flat",
            type: column.type,
            length: 0,
            validity: null,
            data: {
              layout: "varlen",
              bytes: new Uint8Array(this.#varlenInitial),
              offsets: data.offsets,
            },
          };
        }
      }
    }
    if (this.#wideBytes > 0) this.#releaseAllWide();
  }

  /**
   * Gives back every buffer, wider tiers included; the store then takes rows as a new one does,
   * `chunkRows` (a power of two) per chunk.
   */
  release(chunkRows = this.chunkRows): void {
    this.truncate(0);
    if (chunkRows !== this.chunkRows) this.#setChunkRows(chunkRows);
    for (const column of this.#columns) {
      column.tier = TIER_SAFE;
      column.hasNulls = false;
    }
    this.#hasWide = false;
  }

  /** Returns everything to the charge. Idempotent; the store is empty and inert afterwards. */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    const canRecycle = !this.#draining && this.#transfers === null && this.chunkRows === BATCH_ROWS;
    for (const abandon of this.#transfers ?? []) abandon();
    this.#transfers = null;
    this.#prepared = null;
    for (const column of this.#columns) {
      if (canRecycle) {
        for (const ch of column.chunks) {
          if (ch !== undefined) recycleChunkData(ch.data);
        }
        for (const bm of column.bitmaps) {
          if (bm !== undefined) recycleBitmapChunk(bm);
        }
      }
      column.chunks.length = 0;
      column.bitmaps.length = 0;
      column.used.length = 0;
      column.arrays.length = 0;
    }
    if (this.retainedBytes > 0) this.#charge.free(this.retainedBytes);
    this.retainedBytes = 0;
    this.rows = 0;
    this.#chunkCount = 0;
  }
}

/** Marks slot `at` of chunk k null. */
function setNull(column: Column, k: number, at: number): void {
  const chunk = column.chunks[k];
  const bitmap = column.bitmaps[k];
  if (chunk === undefined || bitmap === undefined) return;
  bitmap[at >>> 5] = (bitmap[at >>> 5] ?? 0) & ~(1 << (at & 31));
  chunk.validity = bitmap;
  column.hasNulls = true;
}

/** Marks slots `at … at + count` of chunk k null: whole words at once. */
function setNullRange(column: Column, k: number, at: number, count: number): void {
  const chunk = column.chunks[k];
  const bitmap = column.bitmaps[k];
  if (chunk === undefined || bitmap === undefined || count <= 0) return;
  let i = at;
  const end = at + count;
  for (; i < end && (i & 31) !== 0; i++)
    bitmap[i >>> 5] = (bitmap[i >>> 5] ?? 0) & ~(1 << (i & 31));
  for (; i + 32 <= end; i += 32) bitmap[i >>> 5] = 0;
  for (; i < end; i++) bitmap[i >>> 5] = (bitmap[i >>> 5] ?? 0) & ~(1 << (i & 31));
  chunk.validity = bitmap;
  column.hasNulls = true;
}

/** Marks slots `at … at + count` valid when chunk k already carries a validity bitmap. */
function setValidRange(column: Column, k: number, at: number, count: number): void {
  const bitmap = column.bitmaps[k];
  if (bitmap === undefined || count <= 0) return;
  let i = at;
  const end = at + count;
  for (; i < end && (i & 31) !== 0; i++) bitmap[i >>> 5] = (bitmap[i >>> 5] ?? 0) | (1 << (i & 31));
  for (; i + 32 <= end; i += 32) bitmap[i >>> 5] = 0xffff_ffff;
  for (; i < end; i++) bitmap[i >>> 5] = (bitmap[i >>> 5] ?? 0) | (1 << (i & 31));
}

/** Whether every bit in `src[from … from + count)` is 1. */
function rangeAllValid(src: Validity, from: number, count: number): boolean {
  let i = from;
  const end = from + count;
  if ((i & 31) !== 0) {
    const bitOff = i & 31;
    const take = Math.min(32 - bitOff, end - i);
    const mask = take === 32 ? 0xffff_ffff : ((1 << take) - 1) << bitOff;
    if (((src[i >>> 5] ?? 0) & mask) !== mask) return false;
    i += take;
  }
  while (i + 32 <= end) {
    if (src[i >>> 5] !== 0xffff_ffff) return false;
    i += 32;
  }
  if (i < end) {
    const rest = end - i;
    const mask = (1 << rest) - 1;
    if (((src[i >>> 5] ?? 0) & mask) !== mask) return false;
  }
  return true;
}

/** Copies contiguous validity bits `src[srcFrom … srcFrom + count)` into chunk k at `dstAt`. */
function copyValidityRange(
  src: Validity,
  srcFrom: number,
  column: Column,
  k: number,
  target: FlatVector,
  dstAt: number,
  count: number,
): void {
  if (rangeAllValid(src, srcFrom, count)) {
    if (target.validity !== null) setValidRange(column, k, dstAt, count);
    return;
  }
  const bitmap = column.bitmaps[k];
  if (bitmap === undefined) return;
  target.validity = bitmap;
  column.hasNulls = true;
  let i = 0;
  while (i < count && ((dstAt + i) & 31) !== 0) {
    const s = srcFrom + i;
    const d = dstAt + i;
    if (((src[s >>> 5] ?? 0) & (1 << (s & 31))) !== 0)
      bitmap[d >>> 5] = (bitmap[d >>> 5] ?? 0) | (1 << (d & 31));
    else bitmap[d >>> 5] = (bitmap[d >>> 5] ?? 0) & ~(1 << (d & 31));
    i++;
  }
  while (i + 32 <= count) {
    const s = srcFrom + i;
    const sw = s >>> 5;
    const sb = s & 31;
    bitmap[(dstAt + i) >>> 5] =
      sb === 0 ? (src[sw] ?? 0) : ((src[sw] ?? 0) >>> sb) | ((src[sw + 1] ?? 0) << (32 - sb));
    i += 32;
  }
  while (i < count) {
    const s = srcFrom + i;
    const d = dstAt + i;
    if (((src[s >>> 5] ?? 0) & (1 << (s & 31))) !== 0)
      bitmap[d >>> 5] = (bitmap[d >>> 5] ?? 0) | (1 << (d & 31));
    else bitmap[d >>> 5] = (bitmap[d >>> 5] ?? 0) & ~(1 << (d & 31));
    i++;
  }
}

/** Copies selected validity bits `src[ids[srcFrom + i]]` into chunk k at `dstAt + i`. */
function copyValiditySelected(
  src: Validity,
  ids: ArrayLike<number>,
  srcFrom: number,
  column: Column,
  k: number,
  target: FlatVector,
  dstAt: number,
  count: number,
): void {
  let bitmap = target.validity;
  for (let i = 0; i < count; i++) {
    const row = ids[srcFrom + i] ?? 0;
    const isVal = ((src[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
    if (!isVal) {
      if (bitmap === null) {
        const chunkBitmap = column.bitmaps[k];
        if (chunkBitmap === undefined) return;
        bitmap = chunkBitmap;
        target.validity = bitmap;
        column.hasNulls = true;
      }
      const d = dstAt + i;
      bitmap[d >>> 5] = (bitmap[d >>> 5] ?? 0) & ~(1 << (d & 31));
    } else if (bitmap !== null) {
      const d = dstAt + i;
      bitmap[d >>> 5] = (bitmap[d >>> 5] ?? 0) | (1 << (d & 31));
    }
  }
}

/** Marks slot `at` valid (only needed when a chunk slot is rewritten). */
function setValidSlot(column: Column, k: number, at: number): void {
  const bitmap = column.bitmaps[k];
  if (bitmap !== undefined) bitmap[at >>> 5] = (bitmap[at >>> 5] ?? 0) | (1 << (at & 31));
}

/** Writes int64-family `values` slot into an int64-family target at its column tier. */
function writeInt64(
  target: { readonly repr: "safe" | "int64"; readonly values: Float64Array | BigInt64Array },
  at: number,
  source: { readonly repr: "safe" | "int64"; readonly values: Float64Array | BigInt64Array },
  slot: number,
): void {
  if (target.repr === "safe") {
    if (source.repr === "safe") (target.values as Float64Array)[at] = source.values[slot] as number;
    else {
      const words = wordsOf(source.values as BigInt64Array);
      (target.values as Float64Array)[at] = safeFromWords(
        words[slot * 2] ?? 0,
        words[slot * 2 + 1] ?? 0,
      );
    }
    return;
  }
  const out = wordsOf(target.values as BigInt64Array);
  if (source.repr === "safe") {
    const value = (source.values as Float64Array)[slot] ?? 0;
    out[at * 2] = value >>> 0;
    out[at * 2 + 1] = hiOfSafe(value);
  } else {
    const words = wordsOf(source.values as BigInt64Array);
    out[at * 2] = words[slot * 2] ?? 0;
    out[at * 2 + 1] = words[slot * 2 + 1] ?? 0;
  }
}

/** Writes the int128 limbs of slot `slot` of a decimal at or below the int128 tier. */
function writeLimbsFrom(limbs: Uint32Array, at: number, source: Decimal, slot: number): void {
  const coefficients = source.coefficients;
  let lo: number;
  let hi: number;
  if (coefficients.repr === "int128") {
    for (let limb = 0; limb < 4; limb++)
      limbs[at * 4 + limb] = coefficients.limbs[slot * 4 + limb] ?? 0;
    return;
  }
  if (coefficients.repr === "safe") {
    const value = coefficients.values[slot] ?? 0;
    lo = value >>> 0;
    hi = hiOfSafe(value);
  } else if (coefficients.repr === "int64") {
    const words = wordsOf(coefficients.values);
    lo = words[slot * 2] ?? 0;
    hi = words[slot * 2 + 1] ?? 0;
  } else {
    setInt128(limbs, at, coefficients.values[slot] ?? 0n);
    return;
  }
  const extension = hi < 0 ? 0xffff_ffff : 0;
  limbs[at * 4] = lo >>> 0;
  limbs[at * 4 + 1] = hi >>> 0;
  limbs[at * 4 + 2] = extension;
  limbs[at * 4 + 3] = extension;
}

/** Copies one slot of any decimal into a decimal target whose tier fits the value. */
function writeDecimal(target: Decimal, at: number, source: Decimal, slot: number): void {
  const coefficients = target.coefficients;
  const srcCoeff = source.coefficients;
  if (coefficients.repr === "safe") {
    if (srcCoeff.repr === "int128") {
      const base = slot * 4;
      coefficients.values[at] =
        (source.specials?.[slot] ?? 0) !== 0
          ? 0
          : safeFromWords((srcCoeff.limbs[base] ?? 0) | 0, (srcCoeff.limbs[base + 1] ?? 0) | 0);
    } else {
      writeInt64(
        coefficients,
        at,
        srcCoeff as { repr: "safe" | "int64"; values: Float64Array | BigInt64Array },
        slot,
      );
    }
  } else if (coefficients.repr === "int64") {
    if (srcCoeff.repr === "int128") {
      const words = wordsOf(coefficients.values);
      if ((source.specials?.[slot] ?? 0) !== 0) {
        words[at * 2] = 0;
        words[at * 2 + 1] = 0;
      } else {
        const base = slot * 4;
        words[at * 2] = (srcCoeff.limbs[base] ?? 0) | 0;
        words[at * 2 + 1] = (srcCoeff.limbs[base + 1] ?? 0) | 0;
      }
    } else {
      writeInt64(
        coefficients,
        at,
        srcCoeff as { repr: "safe" | "int64"; values: Float64Array | BigInt64Array },
        slot,
      );
    }
  } else if (coefficients.repr === "int128") writeLimbsFrom(coefficients.limbs, at, source, slot);
  else coefficients.values[at] = coefficientAt(source, slot);
  const scale = source.scale ?? source.scales?.[slot] ?? 0;
  if (target.scales !== null) target.scales[at] = scale;
  else if (target.scale !== scale)
    throw new TypeError(
      `A decimal of scale ${String(scale)} cannot join a column of scale ${String(target.scale)}`,
    );
  if (target.specials !== null) target.specials[at] = source.specials?.[slot] ?? 0;
}

/** One value: slot `slot` of `flat` (non-null) into slot `at` of chunk `target`. */
function writeSlot(
  target: FlatVector,
  at: number,
  flat: FlatVector,
  slot: number,
  used: number,
): number {
  const out = target.data;
  const data = flat.data;
  switch (out.layout) {
    case "bool":
      out.values[at] = (data as typeof out).values[slot] ?? 0;
      return used;
    case "i32":
      out.values[at] = (data as typeof out).values[slot] ?? 0;
      return used;
    case "f32":
      out.values[at] = (data as typeof out).values[slot] ?? 0;
      return used;
    case "f64":
      out.values[at] = (data as typeof out).values[slot] ?? 0;
      return used;
    case "int64":
      writeInt64(out.values, at, (data as typeof out).values, slot);
      return used;
    case "fixed16": {
      const from = (data as typeof out).bytes;
      for (let b = 0; b < 16; b++) out.bytes[at * 16 + b] = from[slot * 16 + b] ?? 0;
      return used;
    }
    case "interval": {
      const source = data as typeof out;
      out.months[at] = source.months[slot] ?? 0;
      out.days[at] = source.days[slot] ?? 0;
      writeInt64(out.micros, at, source.micros, slot);
      return used;
    }
    case "decimal":
      writeDecimal(out, at, data as Decimal, slot);
      return used;
    case "varlen": {
      const source = data as Varlen;
      const start = source.offsets[slot] ?? 0;
      const end = source.offsets[slot + 1] ?? 0;
      const length = end - start;
      if (length <= LOOP_COPY_BYTES) {
        const from = source.bytes;
        const to = out.bytes;
        for (let b = 0; b < length; b++) to[used + b] = from[start + b] ?? 0;
      } else out.bytes.set(source.bytes.subarray(start, end), used);
      used += length;
      out.offsets[at + 1] = used;
      return used;
    }
  }
}

/** Leaves `count` slots from `at` unwritten (a varlen column's values empty). */
function skipRows(column: Column, k: number, at: number, count: number): void {
  const target = column.chunks[k];
  if (target?.data.layout === "decimal" && target.data.coefficients.repr === "wide")
    target.data.coefficients.values.fill(0n, at, at + count);
  if (target?.data.layout !== "varlen") return;
  const used = column.used[k] ?? 0;
  const offsets = target.data.offsets;
  if (at === 0) offsets[0] = 0;
  for (let i = 1; i <= count; i++) offsets[at + i] = used;
}

/** Finishes a null slot: a varlen null is an empty value; the bitmap carries the null. */
function writeNull(column: Column, k: number, target: FlatVector, at: number, used: number): void {
  setNull(column, k, at);
  if (target.data.layout === "varlen") target.data.offsets[at + 1] = used;
}

function writeFromSource(
  column: Column,
  k: number,
  at: number,
  source: Source,
  ids: ArrayLike<number> | null,
  from: number,
  n: number,
): void {
  const target = column.chunks[k];
  if (target === undefined || n === 0) return;
  const out = target.data;
  const srcValidity = source.validity;
  const flat = source.form === 0;
  // Fast paths: fixed-width flat sources (both non-null and nullable).
  if (flat && out.layout === source.flat.data.layout) {
    switch (out.layout) {
      case "i32":
      case "f64":
      case "f32":
      case "bool": {
        const src = (
          source.flat.data as { values: Int32Array | Float64Array | Float32Array | Uint8Array }
        ).values;
        const dst = out.values;
        // A few rows copy by a loop: a subarray per call costs more than it saves.
        if (ids === null && n <= SMALL_COPY)
          for (let i = 0; i < n; i++) dst[at + i] = src[from + i] ?? 0;
        else if (ids === null) dst.set(src.subarray(from, from + n), at);
        else if (dst instanceof Int32Array) copyI32(src as Int32Array, ids, from, n, dst, at);
        else if (dst instanceof Float64Array) copyF64(src as Float64Array, ids, from, n, dst, at);
        else if (dst instanceof Float32Array) copyF32(src as Float32Array, ids, from, n, dst, at);
        else copyU8(src as Uint8Array, ids, from, n, dst, at);
        if (srcValidity === null) {
          if (target.validity !== null) setValidRange(column, k, at, n);
        } else if (ids === null) {
          copyValidityRange(srcValidity, from, column, k, target, at, n);
        } else {
          copyValiditySelected(srcValidity, ids, from, column, k, target, at, n);
        }
        return;
      }
      case "int64": {
        const src = (source.flat.data as typeof out).values;
        const dst = out.values;
        if (src.repr === "safe" && dst.repr === "safe") {
          if (ids === null && n <= SMALL_COPY)
            for (let i = 0; i < n; i++) dst.values[at + i] = src.values[from + i] ?? 0;
          else if (ids === null) dst.values.set(src.values.subarray(from, from + n), at);
          else copyF64(src.values, ids, from, n, dst.values, at);
        } else if (src.repr === "int64" && dst.repr === "int64") {
          const srcW = wordsOf(src.values);
          const dstW = wordsOf(dst.values);
          if (ids === null) {
            dstW.set(srcW.subarray(from * 2, (from + n) * 2), at * 2);
          } else {
            for (let i = 0; i < n; i++) {
              const row = ids[from + i] ?? 0;
              dstW[(at + i) * 2] = srcW[row * 2] ?? 0;
              dstW[(at + i) * 2 + 1] = srcW[row * 2 + 1] ?? 0;
            }
          }
        } else break;
        if (srcValidity === null) {
          if (target.validity !== null) setValidRange(column, k, at, n);
        } else if (ids === null) {
          copyValidityRange(srcValidity, from, column, k, target, at, n);
        } else {
          copyValiditySelected(srcValidity, ids, from, column, k, target, at, n);
        }
        return;
      }
      case "fixed16": {
        if (ids === null) {
          const src = (source.flat.data as typeof out).bytes;
          out.bytes.set(src.subarray(from * 16, (from + n) * 16), at * 16);
          if (srcValidity === null) {
            if (target.validity !== null) setValidRange(column, k, at, n);
          } else {
            copyValidityRange(srcValidity, from, column, k, target, at, n);
          }
          return;
        }
        break;
      }
      case "decimal": {
        const srcDec = source.flat.data as Decimal;
        const srcC = srcDec.coefficients;
        const dstC = out.coefficients;
        const scalesMatch =
          (out.scales !== null && (srcDec.scales !== null || srcDec.scale !== null)) ||
          (out.scales === null && srcDec.scales === null && out.scale === srcDec.scale);
        if (scalesMatch && srcC.repr === dstC.repr && dstC.repr !== "wide") {
          if (ids === null) {
            if (dstC.repr === "safe") {
              dstC.values.set((srcC as typeof dstC).values.subarray(from, from + n), at);
            } else if (dstC.repr === "int64") {
              wordsOf(dstC.values).set(
                wordsOf((srcC as typeof dstC).values).subarray(from * 2, (from + n) * 2),
                at * 2,
              );
            } else {
              dstC.limbs.set(
                (srcC as typeof dstC).limbs.subarray(from * 4, (from + n) * 4),
                at * 4,
              );
            }
            if (out.scales !== null) {
              if (srcDec.scales !== null)
                out.scales.set(srcDec.scales.subarray(from, from + n), at);
              else out.scales.fill(srcDec.scale ?? 0, at, at + n);
            }
            if (out.specials !== null) {
              if (srcDec.specials !== null)
                out.specials.set(srcDec.specials.subarray(from, from + n), at);
              else out.specials.fill(0, at, at + n);
            }
          } else {
            if (dstC.repr === "safe") {
              copyF64((srcC as typeof dstC).values, ids, from, n, dstC.values, at);
            } else if (dstC.repr === "int64") {
              const srcW = wordsOf((srcC as typeof dstC).values);
              const dstW = wordsOf(dstC.values);
              for (let i = 0; i < n; i++) {
                const row = ids[from + i] ?? 0;
                dstW[(at + i) * 2] = srcW[row * 2] ?? 0;
                dstW[(at + i) * 2 + 1] = srcW[row * 2 + 1] ?? 0;
              }
            } else {
              const srcL = (srcC as typeof dstC).limbs;
              const dstL = dstC.limbs;
              for (let i = 0; i < n; i++) {
                const s = (ids[from + i] ?? 0) * 4;
                const d = (at + i) * 4;
                dstL[d] = srcL[s] ?? 0;
                dstL[d + 1] = srcL[s + 1] ?? 0;
                dstL[d + 2] = srcL[s + 2] ?? 0;
                dstL[d + 3] = srcL[s + 3] ?? 0;
              }
            }
            if (out.scales !== null) {
              if (srcDec.scales !== null) {
                const srcSc = srcDec.scales;
                for (let i = 0; i < n; i++) out.scales[at + i] = srcSc[ids[from + i] ?? 0] ?? 0;
              } else out.scales.fill(srcDec.scale ?? 0, at, at + n);
            }
            if (out.specials !== null) {
              if (srcDec.specials !== null) {
                const srcSp = srcDec.specials;
                for (let i = 0; i < n; i++) out.specials[at + i] = srcSp[ids[from + i] ?? 0] ?? 0;
              } else out.specials.fill(0, at, at + n);
            }
          }
          if (srcValidity === null) {
            if (target.validity !== null) setValidRange(column, k, at, n);
          } else if (ids === null) {
            copyValidityRange(srcValidity, from, column, k, target, at, n);
          } else {
            copyValiditySelected(srcValidity, ids, from, column, k, target, at, n);
          }
          return;
        }
        break;
      }
      default:
        break;
    }
  }
  let used = column.used[k] ?? 0;
  if (out.layout === "varlen" && at === 0) out.offsets[0] = 0;
  if (source.form === 1 && srcValidity !== null && ((srcValidity[0] ?? 0) & 1) === 0) {
    // A NULL constant (an all-NULL or unread column): one bitmap range, empty varlen values.
    setNullRange(column, k, at, n);
    if (out.layout === "varlen") for (let i = 1; i <= n; i++) out.offsets[at + i] = used;
    return;
  }
  if (out.layout === "varlen" && flat) {
    const data = source.flat.data as Varlen;
    const offsets = data.offsets;
    const bytes = data.bytes;
    const to = out.bytes;
    const toOffsets = out.offsets;
    if (srcValidity === null) {
      if (ids === null) {
        const start = offsets[from] ?? 0;
        const end = offsets[from + n] ?? 0;
        to.set(bytes.subarray(start, end), used);
        const shift = used - start;
        for (let i = 1; i <= n; i++) toOffsets[at + i] = (offsets[from + i] ?? 0) + shift;
        used += end - start;
      } else {
        for (let i = 0; i < n; i++) {
          const row = ids[from + i] ?? 0;
          const start = offsets[row] ?? 0;
          const length = (offsets[row + 1] ?? 0) - start;
          if (length <= LOOP_COPY_BYTES)
            for (let b = 0; b < length; b++) to[used + b] = bytes[start + b] ?? 0;
          else to.set(bytes.subarray(start, start + length), used);
          used += length;
          toOffsets[at + i + 1] = used;
        }
      }
      if (target.validity !== null) setValidRange(column, k, at, n);
      column.used[k] = used;
      return;
    }
    let bitmap = target.validity;
    for (let i = 0; i < n; i++) {
      const row = ids === null ? from + i : (ids[from + i] ?? 0);
      if (((srcValidity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
        if (bitmap === null) {
          const chunkBitmap = column.bitmaps[k];
          if (chunkBitmap === undefined) break;
          bitmap = chunkBitmap;
          target.validity = bitmap;
          column.hasNulls = true;
        }
        const d = at + i;
        bitmap[d >>> 5] = (bitmap[d >>> 5] ?? 0) & ~(1 << (d & 31));
        toOffsets[d + 1] = used;
        continue;
      }
      if (bitmap !== null) {
        const d = at + i;
        bitmap[d >>> 5] = (bitmap[d >>> 5] ?? 0) | (1 << (d & 31));
      }
      const start = offsets[row] ?? 0;
      const length = (offsets[row + 1] ?? 0) - start;
      if (length <= LOOP_COPY_BYTES)
        for (let b = 0; b < length; b++) to[used + b] = bytes[start + b] ?? 0;
      else to.set(bytes.subarray(start, start + length), used);
      used += length;
      toOffsets[at + i + 1] = used;
    }
    column.used[k] = used;
    return;
  }
  if (out.layout === "varlen" && source.form === 2 && source.codes !== null) {
    // Dictionary text/bytes flattened into varlen store chunk without per-row layout dispatch.
    const data = source.flat.data as Varlen;
    const dictOffsets = data.offsets;
    const dictBytes = data.bytes;
    const codes = source.codes;
    const to = out.bytes;
    const toOffsets = out.offsets;
    if (srcValidity === null) {
      if (ids === null) {
        for (let i = 0; i < n; i++) {
          const code = codes[from + i] ?? 0;
          const start = dictOffsets[code] ?? 0;
          const length = (dictOffsets[code + 1] ?? 0) - start;
          if (length <= LOOP_COPY_BYTES)
            for (let b = 0; b < length; b++) to[used + b] = dictBytes[start + b] ?? 0;
          else to.set(dictBytes.subarray(start, start + length), used);
          used += length;
          toOffsets[at + i + 1] = used;
        }
      } else {
        for (let i = 0; i < n; i++) {
          const code = codes[ids[from + i] ?? 0] ?? 0;
          const start = dictOffsets[code] ?? 0;
          const length = (dictOffsets[code + 1] ?? 0) - start;
          if (length <= LOOP_COPY_BYTES)
            for (let b = 0; b < length; b++) to[used + b] = dictBytes[start + b] ?? 0;
          else to.set(dictBytes.subarray(start, start + length), used);
          used += length;
          toOffsets[at + i + 1] = used;
        }
      }
      if (target.validity !== null) setValidRange(column, k, at, n);
      column.used[k] = used;
      return;
    }
    let bitmap = target.validity;
    for (let i = 0; i < n; i++) {
      const row = ids === null ? from + i : (ids[from + i] ?? 0);
      if (((srcValidity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
        if (bitmap === null) {
          const chunkBitmap = column.bitmaps[k];
          if (chunkBitmap === undefined) break;
          bitmap = chunkBitmap;
          target.validity = bitmap;
          column.hasNulls = true;
        }
        const d = at + i;
        bitmap[d >>> 5] = (bitmap[d >>> 5] ?? 0) & ~(1 << (d & 31));
        toOffsets[d + 1] = used;
        continue;
      }
      if (bitmap !== null) {
        const d = at + i;
        bitmap[d >>> 5] = (bitmap[d >>> 5] ?? 0) | (1 << (d & 31));
      }
      const code = codes[row] ?? 0;
      const start = dictOffsets[code] ?? 0;
      const length = (dictOffsets[code + 1] ?? 0) - start;
      if (length <= LOOP_COPY_BYTES)
        for (let b = 0; b < length; b++) to[used + b] = dictBytes[start + b] ?? 0;
      else to.set(dictBytes.subarray(start, start + length), used);
      used += length;
      toOffsets[at + i + 1] = used;
    }
    column.used[k] = used;
    return;
  }
  for (let i = 0; i < n; i++) {
    const row = ids === null ? from + i : (ids[from + i] ?? 0);
    const slot = slotOf(source, row);
    if (slot < 0) {
      writeNull(column, k, target, at + i, used);
      continue;
    }
    if (target.validity !== null) setValidSlot(column, k, at + i);
    used = writeSlot(target, at + i, source.flat, slot, used);
  }
  column.used[k] = used;
}

function writeFromStore(
  column: Column,
  k: number,
  at: number,
  source: Column,
  shift: number,
  rows: Rows,
): void {
  const target = column.chunks[k];
  if (target === undefined) return;
  const ids = rows.ids;
  if (ids === null) return;
  const n = rows.count;
  const mask = (1 << shift) - 1;
  const out = target.data;
  const chunks = source.chunks;
  // Fast paths: fixed-width columns without nulls in the source, one monomorphic kernel each.
  if (!source.hasNulls) {
    let nulls = -1;
    const from = rows.from;
    switch (out.layout) {
      case "i32":
        nulls = gatherI32(source.arrays as Int32Array[], ids, from, n, out.values, at, shift, mask);
        break;
      case "f64":
        nulls = gatherF64(
          source.arrays as Float64Array[],
          ids,
          from,
          n,
          out.values,
          at,
          shift,
          mask,
        );
        break;
      case "f32":
        nulls = gatherF32(
          source.arrays as Float32Array[],
          ids,
          from,
          n,
          out.values,
          at,
          shift,
          mask,
        );
        break;
      case "bool":
        nulls = gatherU8(source.arrays as Uint8Array[], ids, from, n, out.values, at, shift, mask);
        break;
      case "int64":
        if (out.values.repr === "safe" && source.tier === TIER_SAFE)
          nulls = gatherF64(
            source.arrays as Float64Array[],
            ids,
            from,
            n,
            out.values.values,
            at,
            shift,
            mask,
          );
        break;
      default:
        break;
    }
    if (nulls >= 0) {
      if (nulls > 0 || target.validity !== null)
        for (let i = 0; i < n; i++) {
          if ((ids[from + i] ?? -1) < 0) writeNull(column, k, target, at + i, 0);
          else if (target.validity !== null) setValidSlot(column, k, at + i);
        }
      return;
    }
    switch (out.layout) {
      case "int64": {
        const dst = out.values;
        // `dst.repr === "safe" && source.tier === TIER_SAFE` was already handled by `gatherF64`.
        if (dst.repr !== "int64" || source.tier === TIER_SAFE) break;
        let nulls = false;
        const to = wordsOf(dst.values);
        for (let i = 0; i < n; i++) {
          const id = ids[rows.from + i] ?? -1;
          if (id < 0) {
            nulls = true;
            continue;
          }
          const from = wordsOf(
            (chunks[id >>> shift]?.data as typeof out).values.values as BigInt64Array,
          );
          const slot = id & mask;
          to[(at + i) * 2] = from[slot * 2] ?? 0;
          to[(at + i) * 2 + 1] = from[slot * 2 + 1] ?? 0;
        }
        if (nulls || target.validity !== null)
          for (let i = 0; i < n; i++) {
            if ((ids[rows.from + i] ?? -1) < 0) writeNull(column, k, target, at + i, 0);
            else if (target.validity !== null) setValidSlot(column, k, at + i);
          }
        return;
      }
      case "decimal": {
        const dstC = out.coefficients;
        if (
          (dstC.repr === "safe" && source.tier === TIER_SAFE) ||
          (dstC.repr === "int64" && source.tier === TIER_INT64) ||
          (dstC.repr === "int128" && source.tier === TIER_INT128)
        ) {
          const dstSpecials = out.specials;
          const dstScales = out.scales;
          let nulls = false;
          if (chunks.length === 1) {
            const srcDec = chunks[0]?.data as Decimal | undefined;
            if (srcDec?.coefficients.repr === dstC.repr) {
              const srcSpecials = srcDec.specials;
              const srcScales = srcDec.scales;
              const srcScale = srcDec.scale ?? 0;
              if (dstC.repr === "safe") {
                const srcV = (srcDec.coefficients as typeof dstC).values;
                const dstV = dstC.values;
                for (let i = 0; i < n; i++) {
                  const id = ids[rows.from + i] ?? -1;
                  if (id < 0) {
                    nulls = true;
                    continue;
                  }
                  dstV[at + i] = srcV[id] ?? 0;
                  if (dstSpecials !== null) dstSpecials[at + i] = srcSpecials?.[id] ?? 0;
                  if (dstScales !== null) dstScales[at + i] = srcScales?.[id] ?? srcScale;
                }
              } else if (dstC.repr === "int64") {
                const srcW = wordsOf((srcDec.coefficients as typeof dstC).values);
                const dstW = wordsOf(dstC.values);
                for (let i = 0; i < n; i++) {
                  const id = ids[rows.from + i] ?? -1;
                  if (id < 0) {
                    nulls = true;
                    continue;
                  }
                  dstW[(at + i) * 2] = srcW[id * 2] ?? 0;
                  dstW[(at + i) * 2 + 1] = srcW[id * 2 + 1] ?? 0;
                  if (dstSpecials !== null) dstSpecials[at + i] = srcSpecials?.[id] ?? 0;
                  if (dstScales !== null) dstScales[at + i] = srcScales?.[id] ?? srcScale;
                }
              } else {
                const srcL = (srcDec.coefficients as typeof dstC).limbs;
                const dstL = dstC.limbs;
                for (let i = 0; i < n; i++) {
                  const id = ids[rows.from + i] ?? -1;
                  if (id < 0) {
                    nulls = true;
                    continue;
                  }
                  const s = id * 4;
                  const d = (at + i) * 4;
                  dstL[d] = srcL[s] ?? 0;
                  dstL[d + 1] = srcL[s + 1] ?? 0;
                  dstL[d + 2] = srcL[s + 2] ?? 0;
                  dstL[d + 3] = srcL[s + 3] ?? 0;
                  if (dstSpecials !== null) dstSpecials[at + i] = srcSpecials?.[id] ?? 0;
                  if (dstScales !== null) dstScales[at + i] = srcScales?.[id] ?? srcScale;
                }
              }
              if (nulls || target.validity !== null)
                for (let i = 0; i < n; i++) {
                  if ((ids[rows.from + i] ?? -1) < 0) writeNull(column, k, target, at + i, 0);
                  else if (target.validity !== null) setValidSlot(column, k, at + i);
                }
              return;
            }
          } else if (dstC.repr === "safe") {
            const dstV = dstC.values;
            for (let i = 0; i < n; i++) {
              const id = ids[rows.from + i] ?? -1;
              if (id < 0) {
                nulls = true;
                continue;
              }
              const srcDec = chunks[id >>> shift]?.data as Decimal | undefined;
              if (srcDec === undefined) continue;
              const slot = id & mask;
              dstV[at + i] = (srcDec.coefficients as typeof dstC).values[slot] ?? 0;
              if (dstSpecials !== null) dstSpecials[at + i] = srcDec.specials?.[slot] ?? 0;
              if (dstScales !== null)
                dstScales[at + i] = srcDec.scales?.[slot] ?? srcDec.scale ?? 0;
            }
            if (nulls || target.validity !== null)
              for (let i = 0; i < n; i++) {
                if ((ids[rows.from + i] ?? -1) < 0) writeNull(column, k, target, at + i, 0);
                else if (target.validity !== null) setValidSlot(column, k, at + i);
              }
            return;
          }
        }
        break;
      }
      default:
        break;
    }
  }
  let used = column.used[k] ?? 0;
  if (out.layout === "varlen" && at === 0) out.offsets[0] = 0;
  if (out.layout === "varlen" && !source.hasNulls) {
    // Bytes of non-null rows: one loop, no per-value dispatch or view.
    const to = out.bytes;
    const toOffsets = out.offsets;
    let nulls = false;
    if (chunks.length === 1) {
      const data = chunks[0]?.data as Varlen | undefined;
      if (data !== undefined) {
        const srcOffsets = data.offsets;
        const srcBytes = data.bytes;
        for (let i = 0; i < n; i++) {
          const id = ids[rows.from + i] ?? -1;
          if (id < 0) {
            nulls = true;
            toOffsets[at + i + 1] = used;
            continue;
          }
          const start = srcOffsets[id] ?? 0;
          const length = (srcOffsets[id + 1] ?? 0) - start;
          if (length <= LOOP_COPY_BYTES)
            for (let b = 0; b < length; b++) to[used + b] = srcBytes[start + b] ?? 0;
          else to.set(srcBytes.subarray(start, start + length), used);
          used += length;
          toOffsets[at + i + 1] = used;
        }
      }
    } else {
      for (let i = 0; i < n; i++) {
        const id = ids[rows.from + i] ?? -1;
        if (id < 0) {
          nulls = true;
          toOffsets[at + i + 1] = used;
          continue;
        }
        const data = chunks[id >>> shift]?.data as Varlen | undefined;
        if (data === undefined) continue;
        const slot = id & mask;
        const start = data.offsets[slot] ?? 0;
        const length = (data.offsets[slot + 1] ?? 0) - start;
        const from = data.bytes;
        if (length <= LOOP_COPY_BYTES)
          for (let b = 0; b < length; b++) to[used + b] = from[start + b] ?? 0;
        else to.set(from.subarray(start, start + length), used);
        used += length;
        toOffsets[at + i + 1] = used;
      }
    }
    column.used[k] = used;
    if (nulls || target.validity !== null)
      for (let i = 0; i < n; i++) {
        if ((ids[rows.from + i] ?? -1) < 0) setNull(column, k, at + i);
        else if (target.validity !== null) setValidSlot(column, k, at + i);
      }
    return;
  }
  for (let i = 0; i < n; i++) {
    const id = ids[rows.from + i] ?? -1;
    const chunk = id < 0 ? undefined : chunks[id >>> shift];
    const slot = id & mask;
    if (chunk === undefined || !valid(chunk.validity, slot)) {
      writeNull(column, k, target, at + i, used);
      continue;
    }
    if (target.validity !== null) setValidSlot(column, k, at + i);
    used = writeSlot(target, at + i, chunk, slot, used);
  }
  column.used[k] = used;
}

const NULL_VALIDITY: Validity = new Uint32Array(1);
const NULL_DATA_CACHE = new Map<string, VectorData>();

function cachedNullData(type: PhysicalType): VectorData {
  const layout = layoutOf(type);
  const key =
    layout === "decimal"
      ? type.kind === "decimal" && type.scale !== null
        ? `decimal:${String(Math.max(0, type.scale))}`
        : "decimal:var"
      : layout;
  let data = NULL_DATA_CACHE.get(key);
  if (data === undefined) {
    data = allocateData(type, 1);
    if (data.layout === "varlen") data.offsets[1] = 0;
    NULL_DATA_CACHE.set(key, data);
  }
  return data;
}

/** A constant null vector of `type` (one shared slot), for null-extended join sides. */
export function nullConstant(type: PhysicalType, length: number, charge?: ByteCharge): Vector {
  if (charge === undefined) {
    const value: FlatVector = {
      form: "flat",
      type,
      length: 1,
      validity: NULL_VALIDITY,
      data: cachedNullData(type),
    };
    return { form: "constant", type, length, value };
  }
  const store = new ColumnStore([type], charge, {
    chunkRows: 1,
    varlenBytes: 64,
  });
  const value = store.vectors()[0];
  if (value === undefined) throw new RangeError("No null slot");
  value.length = 1;
  value.validity = new Uint32Array(1);
  if (value.data.layout === "varlen") value.data.offsets[1] = 0;
  return { form: "constant", type, length, value };
}

/** Records chunk k's value array (fixed-width layouts) for the gather kernels. */
function pushArray(column: Column, k = column.chunks.length - 1): void {
  const data = column.chunks[k]?.data;
  if (data === undefined) return;
  switch (data.layout) {
    case "i32":
    case "f64":
    case "f32":
    case "bool":
      column.arrays[k] = data.values;
      break;
    case "int64":
      if (data.values.repr === "safe") column.arrays[k] = data.values.values;
      break;
    default:
      break;
  }
}

/*
 * Gather kernels: `dst[at + i] = chunk(ids[from + i])[slot]`, −1 ids skipped. One per array type,
 * so every element access stays monomorphic. They return how many ids were −1.
 */
/** A fully checked contiguous run (endpoints alone do not establish a permutation). */
function contiguousStart(ids: ArrayLike<number>, from: number, n: number): number {
  const first = ids[from] ?? -1;
  if (n < 2 || first < 0 || ids[from + n - 1] !== first + n - 1) return -1;
  for (let i = 1; i + 1 < n; i++) if (ids[from + i] !== first + i) return -1;
  return first;
}

function gatherI32(
  arrays: Int32Array[],
  ids: ArrayLike<number>,
  from: number,
  n: number,
  dst: Int32Array,
  at: number,
  shift: number,
  mask: number,
): number {
  const first = contiguousStart(ids, from, n);
  if (first >= 0) {
    let copied = 0;
    while (copied < n) {
      const id = first + copied;
      const values = arrays[id >>> shift];
      if (values === undefined) break;
      const slot = id & mask;
      const take = Math.min(n - copied, (1 << shift) - slot);
      dst.set(values.subarray(slot, slot + take), at + copied);
      copied += take;
    }
    if (copied === n) return 0;
  }
  let nulls = 0;
  if (arrays.length === 1) {
    const src = arrays[0];
    if (src !== undefined) {
      for (let i = 0; i < n; i++) {
        const id = ids[from + i] ?? -1;
        if (id < 0) nulls++;
        else dst[at + i] = src[id] ?? 0;
      }
      return nulls;
    }
  }
  for (let i = 0; i < n; i++) {
    const id = ids[from + i] ?? -1;
    if (id < 0) nulls++;
    else dst[at + i] = arrays[id >>> shift]?.[id & mask] ?? 0;
  }
  return nulls;
}

function gatherF64(
  arrays: Float64Array[],
  ids: ArrayLike<number>,
  from: number,
  n: number,
  dst: Float64Array,
  at: number,
  shift: number,
  mask: number,
): number {
  const first = contiguousStart(ids, from, n);
  if (first >= 0) {
    let copied = 0;
    while (copied < n) {
      const id = first + copied;
      const values = arrays[id >>> shift];
      if (values === undefined) break;
      const slot = id & mask;
      const take = Math.min(n - copied, (1 << shift) - slot);
      dst.set(values.subarray(slot, slot + take), at + copied);
      copied += take;
    }
    if (copied === n) return 0;
  }
  let nulls = 0;
  if (arrays.length === 1) {
    const src = arrays[0];
    if (src !== undefined) {
      for (let i = 0; i < n; i++) {
        const id = ids[from + i] ?? -1;
        if (id < 0) nulls++;
        else dst[at + i] = src[id] ?? 0;
      }
      return nulls;
    }
  }
  for (let i = 0; i < n; i++) {
    const id = ids[from + i] ?? -1;
    if (id < 0) nulls++;
    else dst[at + i] = arrays[id >>> shift]?.[id & mask] ?? 0;
  }
  return nulls;
}

function gatherF32(
  arrays: Float32Array[],
  ids: ArrayLike<number>,
  from: number,
  n: number,
  dst: Float32Array,
  at: number,
  shift: number,
  mask: number,
): number {
  let nulls = 0;
  for (let i = 0; i < n; i++) {
    const id = ids[from + i] ?? -1;
    if (id < 0) nulls++;
    else dst[at + i] = arrays[id >>> shift]?.[id & mask] ?? 0;
  }
  return nulls;
}

function gatherU8(
  arrays: Uint8Array[],
  ids: ArrayLike<number>,
  from: number,
  n: number,
  dst: Uint8Array,
  at: number,
  shift: number,
  mask: number,
): number {
  let nulls = 0;
  for (let i = 0; i < n; i++) {
    const id = ids[from + i] ?? -1;
    if (id < 0) nulls++;
    else dst[at + i] = arrays[id >>> shift]?.[id & mask] ?? 0;
  }
  return nulls;
}

/* Row copies from one vector by row id, one monomorphic kernel per array type. */
/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
function copyI32(
  src: Int32Array,
  ids: ArrayLike<number>,
  from: number,
  n: number,
  dst: Int32Array,
  at: number,
): void {
  if (ids instanceof Uint16Array) {
    for (let i = 0; i < n; i++) dst[at + i] = src[ids[from + i] as number] as number;
    return;
  }
  for (let i = 0; i < n; i++) dst[at + i] = src[ids[from + i] as number] as number;
}
function copyF64(
  src: Float64Array,
  ids: ArrayLike<number>,
  from: number,
  n: number,
  dst: Float64Array,
  at: number,
): void {
  if (ids instanceof Uint16Array) {
    for (let i = 0; i < n; i++) dst[at + i] = src[ids[from + i] as number] as number;
    return;
  }
  for (let i = 0; i < n; i++) dst[at + i] = src[ids[from + i] as number] as number;
}
function copyF32(
  src: Float32Array,
  ids: ArrayLike<number>,
  from: number,
  n: number,
  dst: Float32Array,
  at: number,
): void {
  if (ids instanceof Uint16Array) {
    for (let i = 0; i < n; i++) dst[at + i] = src[ids[from + i] as number] as number;
    return;
  }
  for (let i = 0; i < n; i++) dst[at + i] = src[ids[from + i] as number] as number;
}
function copyU8(
  src: Uint8Array,
  ids: ArrayLike<number>,
  from: number,
  n: number,
  dst: Uint8Array,
  at: number,
): void {
  if (ids instanceof Uint16Array) {
    for (let i = 0; i < n; i++) dst[at + i] = src[ids[from + i] as number] as number;
    return;
  }
  for (let i = 0; i < n; i++) dst[at + i] = src[ids[from + i] as number] as number;
}
/* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
