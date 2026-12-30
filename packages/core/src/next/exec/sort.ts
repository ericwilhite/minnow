/**
 * Sort, top-N and per-group top-k.
 *
 * ## Operators (the executor composes them; exec/executor.ts)
 * - `SortOperator`: ORDER BY with optional LIMIT / OFFSET / WITH TIES (IR `sort`). A breaker:
 *   `push` takes rows, `finish` emits them in order to its downstream, then finishes it.
 * - `GroupTopKOperator`: sole ROW_NUMBER/RANK upper bounds as a per-group top-k, with the
 *   ranking value appended (int64). RANK keeps every K-th-row boundary peer and counts rows
 *   before a peer group. Compiler recognition keeps the outer filter and only traverses
 *   immutable direct aliases (window-topk-plan.ts).
 * Key columns are input column indexes; outputs are the input columns (plus the row number).
 *
 * ## How (sort-keys.ts for the key law)
 * - **Rows** are copied into a `ColumnStore` under the operator's spillable grant, each with its
 *   normalized key bytes and prefix words (key mode), and sorted as row ids (the locator): radix
 *   over the prefix, byte refinement of ties; payload is gathered only for the rows emitted.
 * - **Top-N** (k = offset + limit): rows are kept while their key beats the current k-th key (a
 *   threshold); periodically the buffer is compacted to its best k (ties kept for WITH TIES),
 *   so memory is O(k) and most rows are rejected before encoding when their first numeric key is worse. Ties and unsupported first keys use the full encoded comparison. A k too large for
 *   memory falls back to the external sort, still filtering by the threshold.
 * - **Per-group top-k** compacts the same way per partition (k rows plus boundary peers for RANK); if the
 *   survivors do not fit, it falls back to the external sort with the per-group cut at output.
 * - **External sort**: when the grant refuses, the rows in memory are sorted and written as a
 *   run of typed, checksummed spill pages (keys included); at the end the runs are merged with
 *   bounded fan-in (each input holds one page from the spill pool), in passes when needed. OFFSET
 *   rows are counted, not materialized.
 * - **ICU collations**: rows are kept, the distinct collated values collected, and at the
 *   end ranked with `Intl.Collator` (ties by bytes) and substituted into the keys. If the values
 *   or keys do not fit, or the input spilled, the sort runs in **compare mode**: runs ordered and
 *   merged by a value comparator (also used for JSON and array keys).
 *
 * ## Memory and backpressure
 * Grant-or-spill, never refuse. Transient buffers come from the spill pool (spill-pool.ts), whose
 * loans cover one bounded step. `push` returns `blocked` while a run is written; `finish` awaits
 * downstream readiness. Without a spill the whole sort runs without an await.
 */
import { ownedController } from "../signals.js";
import { semanticStepBytes, type SemanticStep } from "./semantic-step.js";
import { RecordCheckpoint } from "./record-checkpoint.js";
import type { Grant } from "../memory/governor.js";
import { MemoryAdmissionError, bigintBytes, stringBytes } from "../memory/governor.js";
import type { SpillService } from "../spill/contract.js";
import { layoutOf, type PhysicalType, type StatValue } from "../types.js";
import { SHORT_COPY_BYTES } from "../vector/varlen.js";
import {
  BATCH_ROWS,
  BATCH_TARGET_BYTES,
  allocateData,
  type Batch,
  type FlatVector,
  type Vector,
} from "../vector/vector.js";
import { lsdSortIds } from "./sort-lsd.js";
import { validAt } from "./kernels/vectors.js";
import { ColumnarSortOperator, columnarSort } from "./sort-columnar.js";
import type { TaskClock } from "./pipeline.js";
import { ColumnStore, columnStoreFixedBytes } from "./column-store.js";
import { sortRowView, SORT_ROW_VIEW_BYTES } from "./sort-row.js";
import {
  YIELD_INTERVAL_MS,
  isPromise,
  yieldTask,
  type Operator,
  type PushResult,
  type Transfer,
} from "./pipeline.js";
import {
  DirectKeyEncoder,
  FirstKeyThreshold,
  PREFIX_WORDS,
  RadixScratch,
  SortKeyEncoder,
  TUPLE_WORDS,
  directWidth,
  msdSort,
  msdStackWords,
  collatorFor,
  compareRanges,
  compareRows,
  decodeOperands,
  dropOperands,
  emptyOperands,
  isByteCollation,
  mergeSortJob,
  needsOperands,
  operandBytes,
  sortMode,
  type Operands,
  type SortColumn,
  type TopNScanGate,
} from "./sort-keys.js";
import { Slice, SLICE_ROWS, runSliced, runToEnd, type SlicedJob } from "./slices.js";
import { PageWriter, SpillFiles, SpilledRun } from "./spill-pages.js";
import { loanGuardedSpillCharge } from "./spill-charge.js";
import { Charge, Pool, RowStep, SpillIo, StagingCharge } from "./spill-pool.js";
import { noRoom } from "./errors.js";

type MaybePromise<T> = T | Promise<T>;

const UTF8_DECODER = new TextDecoder("utf-8", { ignoreBOM: true });
const BYTES: PhysicalType = { kind: "bytes" };
const INT: PhysicalType = { kind: "int32", bits: 32 };
const BIGINT: PhysicalType = { kind: "int64" };
/** Most spill runs one merge reads at once. */
const MAX_FAN_IN = 64;
/** Complete wide merge workspace: two input pages/operands, one output,
 * optional retained row/key, caller-owned row metadata, and fixed codec scratch.
 * Admission may supply conservative page/arena/metadata bounds; runtime supplies
 * measured maxima. Keep this arithmetic shared with aggregate DISTINCT planning.
 */
export function sortMergeWorkspaceBytes(
  pageBytes: number,
  outputBytes: number,
  rowMetadataBytes: number,
  pageOperandBytes = 0,
  heldKeyBytes?: number,
): number {
  const held = heldKeyBytes === undefined ? 0 : outputBytes + 2 * heldKeyBytes + 16 * 1024;
  return (
    2 * pageBytes +
    held +
    Math.max(pageBytes + 4096, outputBytes) +
    (2 + Number(heldKeyBytes !== undefined)) * pageOperandBytes +
    rowMetadataBytes +
    64 * 1024
  );
}

/**
 * Sort scratch reserved per row as rows arrive: ids, then (prefix words, row id) tuples and the
 * radix's copy of them, and a byte for the MSD stack (n / 49 ranges of 12 bytes; compare and
 * ranks modes use ids and a merge buffer, 8 bytes).
 */
const SCRATCH_PER_ROW = 4 + 2 * 4 * TUPLE_WORDS + 1;
const POOL_BYTES = 1024 * 1024;
/**
 * Unified spill-page held-byte budget (encoded page + decoded wide-decimal bytes) enforced on
 * every multi-row spill page (`#spillRun` and `mergeNarrowBatch`): any single row whose own
 * footprint exceeds this budget is spilled alone as a 1-row page (`#writeRow`). Keeping every
 * multi-row page `<= 128 KiB` (32 KiB when compare operands are decoded per page) guarantees
 * that two input pages plus an alignment copy, bounded staging (`<= 64 KiB` fixed), and bounded
 * output (`<= 64 KiB` fixed) always fit inside the 1 MiB base pool with zero progress loans.
 */
const SPILL_PAGE_HELD_BUDGET = 128 * 1024;
const DECODE_PAGE_HELD_BUDGET = 32 * 1024;
/** Maximum fixed bytes of a staging or spilled-merge output chunk (`chunkRows` shrinks to fit). */
const BOUNDED_CHUNK_FIXED_BYTES = 64 * 1024;
/** Most operand bytes one decode step builds (the store-wide decode is sliced by them). */
const DECODE_BYTES = 256 * 1024;
/** Most varlen bytes of an arriving batch handled in one step (encoding, filtering, copying). */
const ARRIVAL_BYTES = 512 * 1024;
/** Top-N up to this many rows holds its next compaction's store in reserve (never spills). */
const COMPACT_RESERVE_ROWS = 65_536;
/** Frozen identity row indices `0 .. BATCH_ROWS - 1` (never written). */
const BATCH_IDENTITY = Uint16Array.from({ length: BATCH_ROWS }, (_, i) => i);

/**
 * A sorter's own scratch, charged at construction: survivor rows, partition key
 * lengths, identity rows and group survivors per batch row, and the radix histograms.
 */
const SORTER_SCRATCH_BYTES =
  BATCH_ROWS * (2 + 4 + 2 + 2) +
  RadixScratch.BYTES +
  FirstKeyThreshold.BYTES +
  FirstKeyThreshold.HEAP_BYTES +
  2048;

export interface SortSpec {
  readonly types: readonly PhysicalType[];
  readonly keys: readonly SortColumn[];
  /** Rows to emit after the offset (null: all); bound by the executor. */
  readonly limit: number | null;
  readonly offset: number;
  /** WITH TIES: also emit the rows equal to the last one within the limit. */
  readonly withTies: boolean;
}

interface GroupTopKSpec {
  readonly types: readonly PhysicalType[];
  /** PARTITION BY columns. */
  readonly partitionBy: readonly number[];
  readonly orderBy: readonly SortColumn[];
  /** Row-count bound per partition; RANK includes all peers at the boundary. */
  readonly k: number;
  readonly ranking?: "row_number" | "rank";
  readonly partitionNulls?: "first" | "last";
}

export interface SortContext {
  /** Raw record recipe: no additional normalized byte-key payload in spill pages. */
  readonly valueComparison?: boolean;

  /** Optional JSON-host workspace; decoded caches are ordinary, never required progress. */
  readonly semanticStep?: SemanticStep;
  /** Spillable; the operator closes it when done or aborted. */
  readonly grant: Grant;
  readonly spill: SpillService;
  readonly queryId: number;
  readonly signal?: AbortSignal;
  /** Compiler opt-in; ordered-set and window-internal sorts retain their existing recipes. */
  readonly columnar?: boolean;
  /** Paired control for dedicated gather/result ownership. */
  readonly columnarOwnership?: boolean;
  readonly columnarDictionaries?: boolean;
  readonly columnarCompression?: boolean;
  /** Optional power-of-two ColumnStore chunk rows (e.g. small late-fetch ordinal restores). */
  readonly chunkRows?: number;
  /** Deterministic private clock for lifecycle tests; production uses the shared task clock. */
  readonly clock?: TaskClock;
}

export interface SortProfile {
  readonly keyBits?: number;
  readonly packedWords?: number;
  readonly rankedKeys?: number;
  readonly orderedSuffixKeys?: number;
  readonly rankRefusals?: number;
  /** Varying digits in a normalized prefix selected instead of packing. */
  readonly directDigits?: number;
  readonly radixPasses?: number;
  mode: "keys" | "ranks" | "compare";
  rowsIn: number;
  rowsOut: number;
  /** Rows a top-N threshold rejected before storing them. */
  rejected: number;
  compactions: number;
  runs: number;
  mergePasses: number;
  spilledBytes: number;
  peakHeldBytes: number;
  loans: number;
  /** Compare mode: most bytes of decoded operands (JSONB, arrays, ICU text) held, charged. */
  operandBytes: number;
  /** Per-group top-k: most bytes of partition threshold keys held (charged). */
  thresholdBytes: number;
}

/** Bytes a sort needs admitted before it runs (encoder, pool, output chunk). */
export function sortMinimumBytes(types: readonly PhysicalType[]): number {
  // Pool, the key encoders, and one store chunk with its sort scratch: an empty store always
  // takes its first chunk, so only a row larger than all of that needs a loan.
  let row = 4 + PREFIX_WORDS * 4 + 4;
  for (const type of types) row += type.kind === "text" || type.kind === "bytes" ? 24 : 17;
  return (
    POOL_BYTES +
    SORTER_SCRATCH_BYTES +
    2 * (2048 * (PREFIX_WORDS * 4 + 4) + 4096 + 260) +
    2048 * (row + SCRATCH_PER_ROW) +
    16 * 1024 * (types.length + 2) +
    // Byte sets (ICU ranks, group thresholds): their initial arenas and slots.
    (types.length + 1) * (4096 + 256) +
    64 * 1024
  );
}

/** Rows of one page held by a merge input. */
interface Cursor {
  readonly run: SpilledRun;
  page: number;
  held: { bytes: Uint8Array; charged: number } | null;
  columns: readonly FlatVector[];
  /** Compare mode: the page's decoded operands, charged to the pool while the page is held. */
  readonly operands: Operands;
  rows: number;
  pos: number;
}

/** Per sort key, the rank of each stored row's value (-1 NULL); null for byte-comparable keys. */
type RankedKeys = Array<Int32Array | null>;

/** A small open-addressing set of byte strings (ICU ranks), charged; ids in insertion order. */
export class ByteSet {
  #slots = new Int32Array(64).fill(-1);
  #arena = new Uint8Array(4096);
  #used = 0;
  starts: number[] = [];
  ends: number[] = [];
  hashes: number[] = [];
  charged = 0;
  /** Charges its initial arena and slot array (the caller's minimum covers them). */
  constructor(readonly charge: { allocate(n: number): boolean; free(n: number): void }) {
    const initial = 4096 + 64 * 4;
    if (!charge.allocate(initial)) throw noRoom("sort", initial, "byte set");
    this.charged = initial;
  }

  get size(): number {
    return this.starts.length;
  }

  bytes(id: number): Uint8Array {
    return this.#arena.subarray(this.starts[id] ?? 0, this.ends[id] ?? 0);
  }

  get arena(): Uint8Array {
    return this.#arena;
  }

  #hash(bytes: Uint8Array, start: number, end: number): number {
    let h = 0x811c_9dc5;
    for (let i = start; i < end; i++) h = Math.imul(h ^ (bytes[i] ?? 0), 0x0100_0193);
    return h >>> 0;
  }

  /** The id of the value, inserting it; −1 when the charge refused. */
  add(bytes: Uint8Array, start: number, end: number): number {
    const h = this.#hash(bytes, start, end);
    const mask = this.#slots.length - 1;
    for (let s = h & mask; ; s = (s + 1) & mask) {
      const id = this.#slots[s] ?? -1;
      if (id < 0) break;
      if ((this.hashes[id] ?? 0) === h) {
        const a = this.starts[id] ?? 0;
        if (compareRanges(this.#arena, a, this.ends[id] ?? 0, bytes, start, end) === 0) return id;
      }
    }
    const length = end - start;
    // Grow the arena / table first (charged), then insert.
    if (this.#used + length > this.#arena.length) {
      let size = this.#arena.length * 2;
      while (size < this.#used + length) size *= 2;
      if (!this.charge.allocate(size + 64)) return -1;
      const grown = new Uint8Array(size);
      grown.set(this.#arena.subarray(0, this.#used));
      this.charged += size + 64 - this.#arena.length;
      this.charge.free(this.#arena.length);
      this.#arena = grown;
    }
    if ((this.size + 1) * 2 > this.#slots.length) {
      const size = this.#slots.length * 2;
      if (!this.charge.allocate(size * 4)) return -1;
      // The old slots go back once the new ones are held.
      this.charged += size * 4 - this.#slots.length * 4;
      this.charge.free(this.#slots.length * 4);
      this.#slots = new Int32Array(size).fill(-1);
      for (let id = 0; id < this.size; id++) this.#place(id);
    }
    if (!this.charge.allocate(3 * 8 + 16)) return -1;
    this.charged += 3 * 8 + 16;
    if (length <= SHORT_COPY_BYTES) {
      const dst = this.#arena;
      const base = this.#used;
      for (let b = 0; b < length; b++) dst[base + b] = bytes[start + b] ?? 0;
    } else this.#arena.set(bytes.subarray(start, end), this.#used);
    const id = this.size;
    this.starts.push(this.#used);
    this.ends.push(this.#used + length);
    this.hashes.push(h);
    this.#used += length;
    this.#place(id);
    return id;
  }

  /** The id of a value present in the set (−1 when absent). */
  find(bytes: Uint8Array, start: number, end: number): number {
    const h = this.#hash(bytes, start, end);
    const mask = this.#slots.length - 1;
    for (let s = h & mask; ; s = (s + 1) & mask) {
      const id = this.#slots[s] ?? -1;
      if (id < 0) return -1;
      if (
        (this.hashes[id] ?? 0) === h &&
        compareRanges(this.#arena, this.starts[id] ?? 0, this.ends[id] ?? 0, bytes, start, end) ===
          0
      )
        return id;
    }
  }

  #place(id: number): void {
    const mask = this.#slots.length - 1;
    let s = (this.hashes[id] ?? 0) & mask;
    while ((this.#slots[s] ?? -1) >= 0) s = (s + 1) & mask;
    this.#slots[s] = id;
  }

  close(): void {
    this.charge.free(this.charged);
    this.charged = 0;
  }
}

/** Widest single-row dynamic payload and decimal tier presence across a spilled page. */
function measureSpilledPage(
  columns: readonly FlatVector[],
  rows: number,
): { maxRowPayload: number; hasWide: boolean; hasInt128: boolean } {
  let hasWide = false;
  let hasInt128 = false;
  let firstVarlen: FlatVector | null = null;
  let multiDynamic = false;
  for (const col of columns) {
    if (col.data.layout === "decimal") {
      if (col.data.coefficients.repr === "wide") {
        hasWide = true;
        multiDynamic = true;
      } else if (col.data.coefficients.repr === "int128") {
        hasInt128 = true;
      }
    } else if (col.data.layout === "varlen") {
      if (firstVarlen === null) firstVarlen = col;
      else multiDynamic = true;
    }
  }
  if (!multiDynamic) {
    if (firstVarlen === null) return { maxRowPayload: 0, hasWide, hasInt128 };
    const off = (firstVarlen.data as { offsets: Int32Array }).offsets;
    const validity = firstVarlen.validity;
    let maxRowPayload = 0;
    if (validity === null) {
      for (let r = 0; r < rows; r++) {
        const len = (off[r + 1] ?? 0) - (off[r] ?? 0);
        if (len > maxRowPayload) maxRowPayload = len;
      }
    } else {
      for (let r = 0; r < rows; r++) {
        if (!validAt(validity, r)) continue;
        const len = (off[r + 1] ?? 0) - (off[r] ?? 0);
        if (len > maxRowPayload) maxRowPayload = len;
      }
    }
    return { maxRowPayload, hasWide, hasInt128 };
  }
  const wideCols: Array<{ validity: Uint32Array | null; values: readonly bigint[] }> = [];
  const varlenCols: Array<{ validity: Uint32Array | null; offsets: Int32Array }> = [];
  for (const col of columns) {
    if (col.data.layout === "decimal" && col.data.coefficients.repr === "wide") {
      wideCols.push({ validity: col.validity, values: col.data.coefficients.values });
    } else if (col.data.layout === "varlen") {
      varlenCols.push({ validity: col.validity, offsets: col.data.offsets });
    }
  }
  let maxRowPayload = 0;
  for (let r = 0; r < rows; r++) {
    let rowBytes = 0;
    for (const wc of wideCols) {
      if (!validAt(wc.validity, r)) continue;
      rowBytes += bigintBytes(wc.values[r] ?? 0n);
    }
    for (const vc of varlenCols) {
      if (!validAt(vc.validity, r)) continue;
      rowBytes += (vc.offsets[r + 1] ?? 0) - (vc.offsets[r] ?? 0);
    }
    if (rowBytes > maxRowPayload) maxRowPayload = rowBytes;
  }
  return { maxRowPayload, hasWide, hasInt128 };
}

/** Worst-case fixed chunk bytes (including decimal 128-bit/wide tier upgrade) for sizing sort chunks. */
function worstStoreChunkBytes(
  types: readonly PhysicalType[],
  chunkRows: number,
  varlenBytes = Math.min(16 * 1024, chunkRows * 32),
  upgradeDecimals = true,
): number {
  let bytes = columnStoreFixedBytes(types, chunkRows, varlenBytes);
  if (upgradeDecimals) {
    for (const type of types) if (type.kind === "decimal") bytes += chunkRows * 8;
  }
  return bytes;
}

/** Largest page length in a spilled run (0 if empty). */
function runMaxPage(run: SpilledRun): number {
  let max = 0;
  for (const ref of run.pages) if (ref.length > max) max = ref.length;
  return max;
}

/** Orders runs smallest-first so multi-pass merges never rewrite a growing run on every pass. */
function sortRunsSmallestFirst(runs: SpilledRun[]): void {
  runs.sort((a, b) => a.bytes - b.bytes || a.rows - b.rows);
}

/** Options of the shared sorter. */
interface SorterSpec {
  readonly types: readonly PhysicalType[];
  /** Full key: partition columns (group top-k) then order columns. */
  readonly keys: readonly SortColumn[];
  /** Leading keys that form the partition (0: none). */
  readonly partition: number;
  /** Rows to keep while buffering: top-N (offset + limit) or per partition; null: all. */
  readonly keep: number | null;
  readonly withTies: boolean;
  /** WITH TIES and group top-k keep one boundary/partition row beside the merge inputs. */
  readonly heldRow: boolean;
}

/** A contiguous range of sorted rows: of the store by ids, or of a merge input's page. */
type Range =
  | {
      readonly kind: "store";
      readonly ids: Int32Array;
      readonly from: number;
      readonly count: number;
    }
  | {
      readonly kind: "page";
      readonly columns: readonly Vector[];
      /** Compare mode: the page's decoded operands (rows as in `columns`). */
      readonly operands: Operands;
      readonly from: number;
      readonly count: number;
    };

/**
 * What both operators share: rows with keys in a store, compaction, runs, merge. It owns its
 * grant and closes it at the end.
 */
/**
 * Top-N gate on a leading byte-order TEXT key (keys mode, no partition): rejects the rows whose
 * raw UTF-8 value is strictly worse than the k-th kept row's, before their full keys are
 * encoded. Byte-order TEXT keys sort as their bytes do (a prefix first), so a strictly worse
 * first value proves the whole key worse; equal values (ties) reach the full comparator. The
 * copied value is charged while held; refused room turns the gate off (no row is lost).
 */
class TextFirstGate implements TopNScanGate {
  ready = false;
  #null = false;
  #value: Uint8Array = new Uint8Array(0);
  #held = 0;
  #off = false;
  #version = 0;
  #dict: FlatVector | null = null;
  #dictVersion = -1;
  #dictMask: Uint8Array | null = null;
  #dictBytes = 0;
  readonly rows = new Uint16Array(BATCH_ROWS);
  constructor(
    readonly key: SortColumn,
    readonly charge: Charge,
  ) {}
  get direction(): "asc" | "desc" {
    return this.key.direction;
  }
  get nulls(): "first" | "last" {
    return this.key.nulls;
  }
  mayMatchStats(
    rowCount: number,
    nullCount: number,
    min: StatValue | null,
    max: StatValue | null,
  ): boolean {
    if (!this.ready) return true;
    if (rowCount <= 0) return false;
    const nullsFirst = this.key.nulls === "first";
    if (nullCount > 0) {
      if (this.#null || nullsFirst) return true;
      if (nullCount >= rowCount) return false;
    }
    if (this.#null) return !nullsFirst;
    if (!(min instanceof Uint8Array) || !(max instanceof Uint8Array)) return true;
    if (this.key.direction === "desc") {
      return compareRanges(max, 0, max.length, this.#value, 0, this.#value.length) >= 0;
    }
    return compareRanges(min, 0, min.length, this.#value, 0, this.#value.length) <= 0;
  }
  /** Charge for `rows`, taken by the sorter before the gate exists. */
  static readonly SCRATCH_BYTES = 2 * BATCH_ROWS;
  /** Takes the k-th row's value (slot `row` of the store's chunk `vector`). */
  capture(vector: FlatVector, row: number): void {
    if (this.#off) return;
    if (!validAt(vector.validity, row)) {
      this.#release();
      this.#null = true;
      this.#version++;
      this.ready = true;
      return;
    }
    const data = vector.data;
    if (data.layout !== "varlen") throw new TypeError("TextFirstGate expects varlen data");
    const start = data.offsets[row] ?? 0,
      end = data.offsets[row + 1] ?? 0;
    if (!this.charge.allocate(end - start)) {
      this.close();
      this.#off = true;
      return;
    }
    this.#release();
    this.#held = end - start;
    this.#value = data.bytes.slice(start, end);
    this.#null = false;
    this.#version++;
    this.ready = true;
  }
  /** The rows of `ids` (or 0 … count) that may still beat the threshold, into `out`. */
  filter(
    vector: Vector,
    ids: Uint16Array | null,
    count: number,
    out: Uint16Array = this.rows,
  ): number {
    const nullsFirst = this.key.nulls === "first",
      desc = this.key.direction === "desc";
    const thresholdNull = this.#null,
      value = this.#value;
    // Output order of a NULL against a non-NULL value: first or last whatever the direction.
    const nullOrder = nullsFirst ? -1 : 1;
    if (vector.form === "constant") {
      const flat = vector.value;
      const data = flat.data;
      if (data.layout !== "varlen") throw new TypeError("TextFirstGate expects varlen data");
      const isNull = !validAt(flat.validity, 0);
      let order: number;
      if (isNull) order = thresholdNull ? 0 : nullOrder;
      else if (thresholdNull) order = -nullOrder;
      else {
        order = compareRanges(
          data.bytes,
          data.offsets[0] ?? 0,
          data.offsets[1] ?? 0,
          value,
          0,
          value.length,
        );
        if (desc) order = -order;
      }
      if (order > 0) return 0;
      if (out !== this.rows) {
        if (ids === null) {
          for (let k = 0; k < count; k++) out[k] = k;
        } else {
          for (let k = 0; k < count; k++) out[k] = ids[k] ?? 0;
        }
      }
      return count;
    }
    if (vector.form === "dictionary") {
      const flat = vector.dictionary;
      const data = flat.data;
      if (data.layout !== "varlen") throw new TypeError("TextFirstGate expects varlen data");
      const dictLen = flat.length;
      const mask = dictLen <= 4096 ? this.#dictionaryMask(flat, data.bytes, data.offsets) : null;
      if (mask !== null) {
        const codes = vector.codes;
        const validity = vector.validity;
        let m = 0;
        if (validity === null) {
          for (let k = 0; k < count; k++) {
            const row = ids === null ? k : (ids[k] ?? 0);
            if ((mask[codes[row] ?? 0] ?? 0) !== 0) out[m++] = row;
          }
        } else {
          const nullPasses = thresholdNull || nullsFirst;
          for (let k = 0; k < count; k++) {
            const row = ids === null ? k : (ids[k] ?? 0);
            if (!validAt(validity, row)) {
              if (nullPasses) out[m++] = row;
              continue;
            }
            if ((mask[codes[row] ?? 0] ?? 0) !== 0) out[m++] = row;
          }
        }
        return m;
      }
    }
    let flat: FlatVector, codes: Uint16Array | Int32Array | null, validity: Uint32Array | null;
    if (vector.form === "flat") {
      flat = vector;
      codes = null;
      validity = vector.validity;
    } else {
      flat = vector.dictionary;
      codes = vector.codes;
      validity = vector.validity;
    }
    const data = flat.data;
    if (data.layout !== "varlen") throw new TypeError("TextFirstGate expects varlen data");
    const bytes = data.bytes,
      offsets = data.offsets,
      slotValidity = flat.validity;
    let m = 0;
    for (let k = 0; k < count; k++) {
      const row = ids === null ? k : (ids[k] ?? 0);
      const slot = codes === null ? row : (codes[row] ?? 0);
      // A row's own NULL, or (dictionary) a NULL entry.
      const isNull = !validAt(validity, row) || (codes !== null && !validAt(slotValidity, slot));
      let order: number;
      if (isNull) order = thresholdNull ? 0 : nullOrder;
      else if (thresholdNull) order = -nullOrder;
      else {
        order = compareRanges(
          bytes,
          offsets[slot] ?? 0,
          offsets[slot + 1] ?? 0,
          value,
          0,
          value.length,
        );
        if (desc) order = -order;
      }
      if (order <= 0) out[m++] = row;
    }
    return m;
  }
  #dictionaryMask(flat: FlatVector, bytes: Uint8Array, offsets: Int32Array): Uint8Array | null {
    if (this.#dict === flat && this.#dictVersion === this.#version) return this.#dictMask;
    this.#dict = null;
    this.#dictVersion = -1;
    const len = flat.length;
    if (this.#dictMask === null || this.#dictMask.length < len) {
      if (this.#dictBytes > 0) {
        this.charge.free(this.#dictBytes);
        this.#dictBytes = 0;
        this.#dictMask = null;
      }
      if (!this.charge.allocate(len)) return null;
      this.#dictBytes = len;
      this.#dictMask = new Uint8Array(len);
    }
    const mask = this.#dictMask;
    const nullsFirst = this.key.nulls === "first";
    const desc = this.key.direction === "desc";
    const thresholdNull = this.#null;
    const value = this.#value;
    const nullOrder = nullsFirst ? -1 : 1;
    const slotValidity = flat.validity;
    for (let slot = 0; slot < len; slot++) {
      const isNull = slotValidity !== null && !validAt(slotValidity, slot);
      let order: number;
      if (isNull) order = thresholdNull ? 0 : nullOrder;
      else if (thresholdNull) order = -nullOrder;
      else {
        order = compareRanges(
          bytes,
          offsets[slot] ?? 0,
          offsets[slot + 1] ?? 0,
          value,
          0,
          value.length,
        );
        if (desc) order = -order;
      }
      mask[slot] = order <= 0 ? 1 : 0;
    }
    this.#dict = flat;
    this.#dictVersion = this.#version;
    return mask;
  }
  #release(): void {
    if (this.#held > 0) this.charge.free(this.#held);
    this.#held = 0;
    this.#value = new Uint8Array(0);
  }
  close(): void {
    this.#release();
    if (this.#dictBytes > 0) this.charge.free(this.#dictBytes);
    this.#dictBytes = 0;
    this.#dictMask = null;
    this.#dict = null;
    this.#dictVersion = -1;
    this.ready = false;
  }
}

const SORTER_FIXED_SCRATCH_BYTES = BATCH_ROWS * 8; // keptRows (4 KiB) + groupKept (4 KiB) + partLengths (8 KiB) = 16 KiB
const SORTER_SCRATCH_POOL: ArrayBuffer[] = [];
const MAX_SORTER_SCRATCH_POOL = 8;

function acquireSorterScratch(): ArrayBuffer {
  return SORTER_SCRATCH_POOL.pop() ?? new ArrayBuffer(SORTER_FIXED_SCRATCH_BYTES * 2);
}

class Sorter {
  #checkpointWork: Promise<void> | null = null;
  #checkpointClose: Promise<void> | null = null;
  readonly #keyStorage: boolean;
  /**
   * When true, spilled runs omit the redundant normalized `BYTES` key column (keeping only the
   * 4 integer prefix words alongside the payload columns) and break prefix ties with `compareRows`.
   * Halves spilled bytes, staging copies, and checksum work for varlen byte-collated sorts while
   * keeping in-memory MSD radix sort untouched.
   */
  readonly #omitSpillKey: boolean;
  readonly #spillColumns: readonly number[];
  readonly #spillVarlenCols: readonly number[];
  readonly #spillDecimalCols: readonly number[];
  readonly #spillRowFixedBytes: number;
  readonly #spillPageOverhead: number;
  readonly #emptyTail: readonly Vector[];
  #wideOutputBytes = 0;
  #pageKeyBytes = 0;
  #mergeStep: (() => void) | null = null;
  #inMergeNarrow = false;
  /** Runs containing at least one wide (>64 KiB) row that require the 2-way wide merge workspace. */
  readonly #wideRuns = new WeakSet<SpilledRun>();
  /** Exact per-run maximum encoded page bytes, decoded wide-decimal bytes, and total held bytes. */
  readonly #runMaxEncoded = new WeakMap<SpilledRun, number>();
  readonly #runMaxWide = new WeakMap<SpilledRun, number>();
  readonly #runMaxHeld = new WeakMap<SpilledRun, number>();
  #seenWideDecimal = false;
  #seenDecimal128 = false;
  #maxSpilledRowPayload = 0;
  #shrunkChunk = false;
  #defaultChunkRows = BATCH_ROWS;
  /** One complete small-row ingestion/spill step, repaid before returning to the source. */
  #rowStep: { loan: { repay(): void }; release: () => void } | null = null;
  readonly spec: SorterSpec;
  readonly width: number;
  mode: "keys" | "ranks" | "compare";
  readonly charge: Charge;
  readonly pool: Pool;
  #files: SpillFiles | null = null;
  /** Held from the start: a sort that runs short of memory writes pages with it. */
  readonly pages: PageWriter;
  #io: SpillIo | null = null;
  get files(): SpillFiles {
    return (this.#files ??= new SpillFiles(
      this.context.spill,
      this.context.queryId,
      loanGuardedSpillCharge(this.context.grant, this.charge),
    ));
  }
  get io(): SpillIo {
    if (this.#io === null) {
      const io = new SpillIo(this.pool, this.files, this.pages, this.context, () => {
        this.checkAborted();
      });
      io.onFlush = (staging) => {
        const columns = staging.vectors();
        this.#observePageKeys(columns, staging.rows);
        if (this.mode !== "keys" && this.decodes && !this.context.semanticStep) {
          const bytes = operandBytes(this.spec.types, this.spec.keys, columns, 0, staging.rows);
          this.#pageOperands = Math.max(this.#pageOperands, bytes);
        }
        if (staging.rows === 1 && PageWriter.encodedBytes(columns, 1) > 64 * 1024)
          this.#observeWide(columns, 0);
      };
      io.onPage = (run, columns, rows, _header, encodedBytes, wideDecodeBytes) => {
        this.#observeSpilledPage(run, columns, rows, encodedBytes, wideDecodeBytes);
      };
      this.#io = io;
    }
    return this.#io;
  }
  store: ColumnStore;
  readonly encoder: SortKeyEncoder | null;
  readonly partEncoder: SortKeyEncoder | null;
  readonly runs: SpilledRun[] = [];
  readonly profile: SortProfile;
  #reserved = 0;
  readonly #scratchBuf: ArrayBuffer;
  #scratchReleased = false;
  /** Operator-owned scratch: it lives across `#makeRoom`'s awaits. */
  readonly keptRows: Uint16Array;
  readonly partLengths: Int32Array;
  /** Rows 0 … BATCH_ROWS − 1 (never written after construction). */
  readonly #identity: Uint16Array;
  /** Group thresholds (partition > 0), or the raw first-key gate (partition = 0).
   * This charged buffer is distinct from keptRows, which full-key filtering overwrites.
   */
  readonly groupKept: Uint16Array;
  #radix: RadixScratch | null = null;
  get radix(): RadixScratch {
    return (this.#radix ??= new RadixScratch());
  }
  #groupKeptCount = 0;
  /**
   * Compare mode: the resident rows' decoded operands by row id, charged as the rows arrive, so
   * a run's comparisons never decode (and a full store already holds what its sort needs).
   */
  readonly operands: Operands;
  /** Whether compare mode decodes operands (collated text that needs ICU). */
  readonly decodes: boolean;
  readonly #partKeys: readonly SortColumn[];
  /** The slice of the current finish or compaction work; merges and runs pace by it. */
  readonly slice: Slice;
  /** Compare mode: most operand bytes of one written page (a merge input holds one). */
  #pageOperands = 0;
  #stepCompare = false;
  readonly #semanticMinimum: number;
  readonly #activeCursors: Set<Cursor> | null;
  /** A loan for operands of rows stored before compare mode (repaid after their run). */
  #operandLoan: { repay(): void } | null = null;
  /** Longest key bytes stored: within the prefix words no full comparison is needed. */
  #maxKey = 0;
  #threshold: Uint8Array | null = null;
  /** Direct mode: the threshold's prefix words. */
  #thresholdWords: Uint32Array | null = null;
  readonly #firstThreshold: FirstKeyThreshold | null;
  /** The leading byte-order TEXT key's top-N gate (keys mode, no partition), or null. */
  readonly #textGate: TextFirstGate | null;
  /** Fixed-width keys encoded straight into the prefix words (no key bytes, no refinement). */
  readonly direct: boolean;
  readonly directEncoder: DirectKeyEncoder | null;
  /** Per-group top-k: partition key → its k-th order key so far (rows must beat it). */
  readonly #groups: ByteSet | null;
  #groupThresholds: Array<Uint8Array | undefined> = [];
  #groupFirstThresholds: Array<FirstKeyThreshold | undefined> = [];
  /** Bytes of the threshold copies (charged before each copy, freed on replace and close). */
  #thresholdBytes = 0;
  /** The grant refused a threshold: the optimization is off (rows are kept, just not filtered). */
  #groupThresholdsOff = false;
  #groupsVersion = 0;
  #partDict: FlatVector | null = null;
  #partDictVersion = -1;
  #partDictMap: Int32Array | null = null;
  #partDictNull = -1;
  #partDictBytes = 0;
  #lastSurvivors = 0;
  /** Spilled per-group cut backoff: skip cutting + threshold updates when cutting drops too little. */
  #spillCutNext = 0;
  #spillCutGap = 2;
  #spillLastRejected = 0;
  /**
   * Top-N: bytes held for the next compaction's store, so a full grant can always compact
   * rather than spill: the chunks for `keep` rows (`fixedBytes`, initial arenas included), and
   * per varlen column twice `keep` of its largest value so far. The compaction copies at most
   * `SLICE_ROWS` (four whole chunks) per append, so each chunk's arena grows once, to at most
   * twice its bytes. Freed just before the compaction allocates; held again as rows arrive.
   */
  #compactionHeld = 0;
  readonly #reservesCompaction: boolean;
  readonly #varlenColumns: readonly number[];
  /** Largest value of each varlen payload column stored so far (for `#compactionHeld`). */
  readonly #maxVarlen: number[];
  #sets: Array<ByteSet | null>;
  #aborted: unknown = undefined;
  #closed = false;

  constructor(
    spec: SorterSpec,
    readonly context: SortContext,
  ) {
    this.spec = spec;
    this.#semanticMinimum = context.semanticStep ? context.grant.held : 0;
    this.slice = new Slice(YIELD_INTERVAL_MS, context.clock);
    this.width = spec.types.length;
    this.mode = context.valueComparison ? "compare" : sortMode(spec.types, spec.keys);
    this.#keyStorage = this.mode === "keys";
    this.operands = emptyOperands(spec.types, spec.keys);
    this.decodes = needsOperands(spec.types, spec.keys);
    this.#activeCursors = context.semanticStep && this.decodes ? new Set() : null;
    this.#partKeys = spec.keys.slice(0, spec.partition);
    this.#reservesCompaction =
      this.mode === "keys" &&
      spec.partition === 0 &&
      spec.keep !== null &&
      spec.keep > 0 &&
      spec.keep <= COMPACT_RESERVE_ROWS;
    this.#varlenColumns = spec.types.flatMap((type, c) => (layoutOf(type) === "varlen" ? [c] : []));
    this.#maxVarlen = this.#varlenColumns.map(() => 0);
    this.charge = new Charge(context.grant);
    this.pool = new Pool(this.charge, POOL_BYTES);
    if (!this.charge.allocate(SORTER_SCRATCH_BYTES)) {
      this.pool.close();
      throw new RangeError("A sort's minimum must be admitted");
    }
    // All sorter scratch is constructed only after its owning reservation succeeds.
    this.#scratchBuf = acquireSorterScratch();
    this.partLengths = new Int32Array(this.#scratchBuf, 0, BATCH_ROWS);
    this.keptRows = new Uint16Array(this.#scratchBuf, BATCH_ROWS * 4, BATCH_ROWS);
    this.#identity = BATCH_IDENTITY;
    this.groupKept = new Uint16Array(this.#scratchBuf, BATCH_ROWS * 6, BATCH_ROWS);
    this.pages = new PageWriter(this.pool, 16 * 1024);
    // RadixScratch is constructed lazily via `get radix()` on first radix sort while its bytes
    // remain admitted in SORTER_SCRATCH_BYTES.
    this.direct =
      this.mode === "keys" && spec.partition === 0 && directWidth(spec.types, spec.keys) !== null;
    this.#omitSpillKey = this.#keyStorage && !this.direct && spec.partition === 0;
    this.#spillColumns = this.#omitSpillKey
      ? [
          ...spec.types.map((_, c) => c),
          ...Array.from({ length: PREFIX_WORDS }, (_, w) => this.width + 1 + w),
        ]
      : this.storeTypes.map((_, c) => c);
    const spillTypesInit = this.spillTypes;
    this.#spillVarlenCols = spillTypesInit.flatMap((t, c) => (layoutOf(t) === "varlen" ? [c] : []));
    this.#spillDecimalCols = spillTypesInit.flatMap((t, c) => (t.kind === "decimal" ? [c] : []));
    let fixedRow = 0;
    for (const t of spillTypesInit) {
      const l = layoutOf(t);
      if (l === "bool") fixedRow += 2;
      else if (l === "i32" || l === "f32" || l === "varlen") fixedRow += 5;
      else if (l === "f64" || l === "int64") fixedRow += 9;
      else if (l === "fixed16" || l === "interval") fixedRow += 17;
      else fixedRow += 20;
    }
    this.#spillRowFixedBytes = Math.max(1, fixedRow);
    this.#spillPageOverhead = 64 + spillTypesInit.length * 40;
    const first = spec.keys[0];
    this.#firstThreshold =
      this.mode === "keys" &&
      spec.partition === 0 &&
      spec.keep !== null &&
      first !== undefined &&
      directWidth(spec.types, [first]) !== null
        ? new FirstKeyThreshold(first, spec.withTies ? 0 : spec.keep)
        : null;
    const firstType = first === undefined ? undefined : spec.types[first.column];
    this.#textGate =
      this.mode === "keys" &&
      !this.direct &&
      spec.partition === 0 &&
      spec.keep !== null &&
      first !== undefined &&
      firstType?.kind === "text" &&
      firstType.fixed !== true &&
      isByteCollation(first.collation) &&
      this.charge.allocate(TextFirstGate.SCRATCH_BYTES)
        ? new TextFirstGate(first, this.charge)
        : null;
    this.directEncoder = this.direct
      ? new DirectKeyEncoder(spec.types, spec.keys, this.pool)
      : null;
    this.encoder =
      this.mode === "keys" && !this.direct ? new SortKeyEncoder(spec.keys, this.pool) : null;
    this.#groups = this.mode === "keys" && spec.partition > 0 ? new ByteSet(this.charge) : null;
    this.partEncoder =
      this.mode === "keys" && spec.partition > 0
        ? new SortKeyEncoder(spec.keys.slice(0, spec.partition), this.pool)
        : null;
    const blank = (type: PhysicalType): Vector => ({
      form: "constant",
      type,
      length: BATCH_ROWS,
      value: { form: "flat", type, length: 1, validity: null, data: allocateData(type, 1) },
    });
    const zero = blank(INT);
    this.#emptyTail = [
      blank(BYTES),
      ...Array.from({ length: PREFIX_WORDS }, () => zero),
      ...(spec.partition > 0 ? [zero] : []),
    ];
    this.store = this.#newStore();
    this.#defaultChunkRows = this.store.chunkRows;
    this.#sets = spec.keys.map((key) =>
      this.mode === "ranks" && !isByteCollation(key.collation) ? new ByteSet(this.charge) : null,
    );
    this.profile = {
      mode: this.mode,
      rowsIn: 0,
      rowsOut: 0,
      rejected: 0,
      compactions: 0,
      runs: 0,
      mergePasses: 0,
      spilledBytes: 0,
      peakHeldBytes: 0,
      loans: 0,
      operandBytes: 0,
      thresholdBytes: 0,
    };
  }

  /** Store columns: payload, then (key mode) key bytes, prefix words, partition key length. */
  get storeTypes(): PhysicalType[] {
    if (!this.#keyStorage) return [...this.spec.types];
    if (this.direct)
      return [...this.spec.types, ...Array.from({ length: PREFIX_WORDS }, () => INT)];
    return [
      ...this.spec.types,
      BYTES,
      ...Array.from({ length: PREFIX_WORDS }, () => INT),
      ...(this.spec.partition > 0 ? [INT] : []),
    ];
  }

  #newStore(chunkRows?: number): ColumnStore {
    if (chunkRows !== undefined) {
      return new ColumnStore(this.storeTypes, this.charge, {
        chunkRows,
        varlenBytes: Math.min(4096, chunkRows * 32),
      });
    }
    if (this.context.chunkRows !== undefined) {
      return new ColumnStore(this.storeTypes, this.charge, {
        chunkRows: this.context.chunkRows,
      });
    }
    const keep = this.spec.keep;
    if (keep !== null && keep > 0 && keep <= 256 && this.spec.partition === 0) {
      let rows = 32;
      while (rows < keep * 2 && rows < BATCH_ROWS) rows <<= 1;
      return new ColumnStore(this.storeTypes, this.charge, {
        chunkRows: rows,
        varlenBytes: 512,
      });
    }
    return new ColumnStore(this.storeTypes, this.charge, { fitWidth: true });
  }

  /** Spill-run column types: omits the redundant normalized BYTES key when `#omitSpillKey`. */
  get spillTypes(): PhysicalType[] {
    if (!this.#omitSpillKey) return this.storeTypes;
    return [...this.spec.types, ...Array.from({ length: PREFIX_WORDS }, () => INT)];
  }

  get spillPrefixColumn(): number {
    return this.#omitSpillKey ? this.width : this.prefixColumn;
  }

  get keyColumn(): number {
    return this.width;
  }
  /** First prefix-word column (after the key bytes, except in direct mode). */
  get prefixColumn(): number {
    return this.width + (this.direct ? 0 : 1);
  }

  /** Conservative leading-key gate exposed read-only to an upstream TableScan for Top-N pruning. */
  get topNScanGate(): TopNScanGate | null {
    if (this.mode !== "keys" || this.spec.partition !== 0 || this.spec.keep === null) return null;
    return this.#firstThreshold ?? this.#textGate;
  }

  checkAborted(): void {
    if (this.#aborted !== undefined)
      throw this.#aborted instanceof Error
        ? this.#aborted
        : new Error("Aborted", { cause: this.#aborted });
    this.context.signal?.throwIfAborted();
  }

  // --- input -----------------------------------------------------------------------------

  /** Takes the active rows of a batch; a Promise while a run is being written. */
  add(batch: Batch): MaybePromise<void> {
    this.checkAborted();
    let count = batch.selection === null ? batch.length : batch.selection.count;
    this.profile.rowsIn += count;
    if (count === 0) return;
    let ids = batch.selection?.rows ?? null;
    let preFiltered = false;
    if (this.mode === "keys") {
      const gate = this.#firstThreshold;
      if (gate !== null) {
        const vector = batch.columns[gate.key.column];
        if (vector !== undefined) {
          gate.observeBatch(vector, ids, count);
          if (gate.ready) {
            const n = gate.filter(vector, ids, count, this.groupKept);
            this.profile.rejected += count - n;
            if (n === 0) return;
            if (n !== count) {
              ids = this.groupKept.subarray(0, n);
              count = n;
            }
            preFiltered = true;
          }
        }
      } else if (this.#textGate?.ready === true) {
        const text = this.#textGate;
        const vector = batch.columns[text.key.column];
        if (vector !== undefined) {
          const n = text.filter(vector, ids, count);
          this.profile.rejected += count - n;
          if (n === 0) return;
          if (n < count) {
            ids = text.rows.subarray(0, n);
            count = n;
          }
          preFiltered = true;
        }
      } else if (
        this.spec.partition === 1 &&
        this.#groups !== null &&
        this.partEncoder !== null &&
        this.#groupFirstThresholds.length > 0
      ) {
        const partKey = this.#partKeys[0];
        const firstOrder = this.spec.keys[1];
        const partVector = partKey === undefined ? undefined : batch.columns[partKey.column];
        const orderVector = firstOrder === undefined ? undefined : batch.columns[firstOrder.column];
        if (
          partKey !== undefined &&
          partVector?.form === "dictionary" &&
          orderVector !== undefined
        ) {
          const map = this.#resolvePartDict(partVector, partKey.column);
          if (map !== null) {
            const n = FirstKeyThreshold.filterDictionaryGrouped(
              this.#groupFirstThresholds,
              map,
              this.#partDictNull,
              partVector.codes,
              partVector.validity,
              orderVector,
              ids,
              count,
              this.groupKept,
            );
            this.profile.rejected += count - n;
            if (n === 0) return;
            if (n !== count) {
              ids = this.groupKept.subarray(0, n);
              count = n;
            }
            preFiltered = true;
          }
        }
      }
    }
    const first = partRows(batch.columns, this.#varlenColumns, ids, 0, count);
    if (first >= count) return this.#addRows(batch.columns, ids, count, preFiltered);
    return this.#addParts(batch.columns, ids ?? this.#identity, count, first, preFiltered);
  }

  #resolvePartDict(
    vector: Extract<Vector, { form: "dictionary" }>,
    partColumn: number,
  ): Int32Array | null {
    const dict = vector.dictionary;
    if (dict.length > 4096) return null;
    if (this.#partDict === dict && this.#partDictVersion === this.#groupsVersion)
      return this.#partDictMap;
    this.#partDict = null;
    this.#partDictVersion = -1;
    this.#partDictNull = -1;
    const groups = this.#groups;
    const part = this.partEncoder;
    if (groups === null || part === null) return null;
    const need = dict.length * 4;
    if (this.#partDictMap === null || this.#partDictMap.length < dict.length) {
      if (this.#partDictBytes > 0) {
        this.charge.free(this.#partDictBytes);
        this.#partDictBytes = 0;
        this.#partDictMap = null;
      }
      if (!this.charge.allocate(need)) return null;
      this.#partDictBytes = need;
      this.#partDictMap = new Int32Array(dict.length);
    }
    const map = this.#partDictMap;
    const cols: Vector[] = new Array<Vector>(partColumn + 1);
    cols[partColumn] = dict;
    for (let at = 0; at < dict.length; at += BATCH_ROWS) {
      const take = Math.min(BATCH_ROWS, dict.length - at);
      const encoded = part.encode(cols, null, at, take);
      if (encoded.done < take) return null;
      const bytes = part.keys.writer.bytes;
      const offsets = part.keys.offsets;
      for (let i = 0; i < take; i++)
        map[at + i] = groups.find(bytes, offsets[i] ?? 0, offsets[i + 1] ?? 0);
    }
    const nullFlat: FlatVector = {
      form: "flat",
      type: dict.type,
      length: 1,
      validity: new Uint32Array([0]),
      data: allocateData(dict.type, 1),
    };
    cols[partColumn] = nullFlat;
    const nullEncoded = part.encode(cols, null, 0, 1);
    if (nullEncoded.done < 1) return null;
    this.#partDictNull = groups.find(
      part.keys.writer.bytes,
      part.keys.offsets[0] ?? 0,
      part.keys.offsets[1] ?? 0,
    );
    this.#partDict = dict;
    this.#partDictVersion = this.#groupsVersion;
    return map;
  }

  #addRows(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    count: number,
    preFiltered = false,
  ): MaybePromise<void> {
    if (this.mode === "keys") {
      if (!preFiltered) {
        const gate = this.#firstThreshold;
        if (gate?.ready) {
          const vector = columns[gate.key.column];
          if (vector !== undefined) {
            const n = gate.filter(vector, ids, count, this.groupKept);
            this.profile.rejected += count - n;
            if (n === 0) return;
            if (n !== count) return this.#addKeyed(columns, this.groupKept.subarray(0, n), n, true);
          }
        } else if (this.#textGate?.ready === true) {
          const text = this.#textGate;
          const vector = columns[text.key.column];
          if (vector !== undefined) {
            const n = text.filter(vector, ids, count);
            this.profile.rejected += count - n;
            if (n === 0) return;
            if (n < count) return this.#addKeyed(columns, text.rows.subarray(0, n), n, true);
            preFiltered = true;
          }
        }
        const groups = this.#groups,
          part = this.partEncoder;
        if (groups !== null && part !== null && this.#groupFirstThresholds.length > 0) {
          const encoded = part.encode(columns, ids, 0, count);
          const first = this.spec.keys[this.spec.partition];
          const vector = first === undefined ? undefined : columns[first.column];
          if (encoded.done === count && vector !== undefined) {
            const bytes = part.keys.writer.bytes,
              offsets = part.keys.offsets;
            let kept = 0;
            for (let i = 0; i < count; i++) {
              const id = groups.find(bytes, offsets[i] ?? 0, offsets[i + 1] ?? 0);
              const row = ids === null ? i : (ids[i] ?? 0);
              if (id < 0 || this.#groupFirstThresholds[id]?.accepts(vector, row) !== false)
                this.groupKept[kept++] = row;
            }
            this.profile.rejected += count - kept;
            if (kept === 0) return;
            if (kept < count)
              return this.#addKeyed(columns, this.groupKept.subarray(0, kept), kept, true);
          }
        }
      }
      return this.#addKeyed(columns, ids, count, preFiltered);
    }
    if (this.mode === "ranks" && !this.#collect(columns, ids, count)) this.#toCompare();
    return this.#append(columns, ids, count, [], 0);
  }

  /**
   * A batch with more than `ARRIVAL_BYTES` of varlen values arrives in parts of at most that
   * (one row at least), a task yield and the abort check between them: its encoding, filtering,
   * decoding and copying are bounded by bytes, not rows. The parts are copies.
   */
  async #addParts(
    columns: readonly Vector[],
    rows: Uint16Array,
    count: number,
    first: number,
    preFiltered = false,
  ): Promise<void> {
    const textRows = this.#textGate?.rows;
    const owned =
      rows === this.groupKept ||
      rows.buffer === this.groupKept.buffer ||
      (textRows !== undefined && (rows === textRows || rows.buffer === textRows.buffer))
        ? rows.slice(0, count)
        : rows;
    let at = 0;
    let n = first;
    for (;;) {
      const done = this.#addRows(columns, owned.slice(at, at + n), n, preFiltered);
      if (isPromise(done)) await done;
      at += n;
      if (at >= count) return;
      await yieldTask();
      this.checkAborted();
      n = partRows(columns, this.#varlenColumns, owned, at, count - at);
    }
  }

  #addKeyed(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    count: number,
    preFiltered = false,
  ): MaybePromise<void> {
    if (this.mode !== "keys") return this.#append(columns, ids, count, [], 0);
    if (this.directEncoder !== null) return this.#addDirect(columns, ids, count);
    const encoder = this.encoder;
    if (encoder === null) return;
    let rows: Uint16Array | null = ids;
    let n = count;
    const threshold = this.#threshold;
    let alreadyEncoded = false;
    if (threshold !== null && this.spec.partition === 0) {
      // A leading TEXT value strictly worse than the k-th row's decides without the full key.
      const text = preFiltered ? null : this.#textGate;
      if (text?.ready === true) {
        const vector = columns[text.key.column];
        if (vector !== undefined) {
          const passed = text.filter(vector, ids, count);
          this.profile.rejected += count - passed;
          if (passed === 0) return;
          if (passed < count) {
            ids = text.rows.subarray(0, passed);
            count = passed;
          }
        }
      }
      // Top-N: rows whose key cannot beat the k-th best so far are not stored at all.
      const encoded = encoder.encode(columns, ids, 0, count);
      if (encoded.done < count) return this.#split(columns, ids, count, encoded);
      const keys = encoder.keys;
      let m = 0;
      for (let k = 0; k < count; k++) {
        const order = compareRanges(
          keys.writer.bytes,
          keys.offsets[k] ?? 0,
          keys.offsets[k + 1] ?? 0,
          threshold,
          0,
          threshold.length,
        );
        if (order < 0 || (order === 0 && this.spec.withTies))
          this.keptRows[m++] = ids === null ? k : (ids[k] ?? 0);
      }
      this.profile.rejected += count - m;
      if (m === 0) return;
      if (m === count) {
        rows = ids;
        n = count;
        alreadyEncoded = true;
      } else {
        rows = this.keptRows.subarray(0, m);
        n = m;
      }
    }
    if (!alreadyEncoded) {
      const encoded = encoder.encode(columns, rows, 0, n);
      if (encoded.done < n) return this.#split(columns, rows, n, encoded);
    }
    const tail = encoder.tail;
    const offsets = encoder.keys.offsets;
    for (let k = 0; k < n; k++) {
      const length = (offsets[k + 1] ?? 0) - (offsets[k] ?? 0);
      if (length > this.#maxKey) this.#maxKey = length;
    }
    if (this.partEncoder !== null) {
      const part = this.partEncoder.encode(columns, rows, 0, n);
      if (part.done < n) return this.#split(columns, rows, n, part);
      const offsets = this.partEncoder.keys.offsets;
      for (let k = 0; k < n; k++) this.partLengths[k] = (offsets[k + 1] ?? 0) - (offsets[k] ?? 0);
      tail.push(partLengthVector(this.partLengths, n));
      if (this.#groupThresholds.length > 0 && this.#filterGroups(rows, n)) {
        // Some rows lost to their partition's k-th key: encode the survivors again.
        const kept = this.groupKept.subarray(0, this.#groupKeptCount);
        this.profile.rejected += n - kept.length;
        if (kept.length === 0) return;
        return this.#addKeyedRows(columns, kept);
      }
    }
    return this.#append(columns, rows, n, tail, 0);
  }

  /** Re-encodes and appends rows that passed the per-group thresholds. */
  #addKeyedRows(columns: readonly Vector[], rows: Uint16Array): MaybePromise<void> {
    const encoder = this.encoder;
    const part = this.partEncoder;
    if (encoder === null || part === null) return;
    const n = rows.length;
    const encoded = encoder.encode(columns, rows, 0, n);
    if (encoded.done < n) return this.#split(columns, rows, n, encoded);
    const parted = part.encode(columns, rows, 0, n);
    if (parted.done < n) return this.#split(columns, rows, n, parted);
    const offsets = part.keys.offsets;
    for (let k = 0; k < n; k++) this.partLengths[k] = (offsets[k + 1] ?? 0) - (offsets[k] ?? 0);
    const tail = encoder.tail;
    tail.push(partLengthVector(this.partLengths, n));
    return this.#append(columns, rows, n, tail, 0);
  }

  /**
   * Per-group top-k: keeps (in `groupKept`) the rows whose key beats their partition's k-th key
   * so far; true when some were dropped. Keys and partition lengths are in the encoders.
   */
  #filterGroups(rows: Uint16Array | null, n: number): boolean {
    const groups = this.#groups;
    const encoder = this.encoder;
    if (groups === null || encoder === null) return false;
    const bytes = encoder.keys.writer.bytes;
    const offsets = encoder.keys.offsets;
    let m = 0;
    for (let k = 0; k < n; k++) {
      const start = offsets[k] ?? 0;
      const end = offsets[k + 1] ?? 0;
      const id = groups.find(bytes, start, start + (this.partLengths[k] ?? 0));
      const threshold = id < 0 ? undefined : this.#groupThresholds[id];
      if (
        threshold === undefined ||
        compareRanges(bytes, start, end, threshold, 0, threshold.length) <
          (this.spec.withTies ? 1 : 0)
      )
        this.groupKept[m++] = rows === null ? k : (rows[k] ?? 0);
    }
    this.#groupKeptCount = m;
    return m < n;
  }

  /** Direct mode: words straight from the vectors; top-N rows that cannot win are dropped. */
  #addDirect(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    count: number,
  ): MaybePromise<void> {
    const encoder = this.directEncoder;
    if (encoder === null) return;
    encoder.encode(columns, ids, 0, count);
    const threshold = this.#thresholdWords;
    if (threshold === null) return this.#append(columns, ids, count, encoder.tail, 0);
    const prefixes = encoder.prefixes;
    let m = 0;
    for (let k = 0; k < count; k++) {
      let order = 0;
      for (let w = 0; w < PREFIX_WORDS && order === 0; w++) {
        const x = (prefixes[w]?.[k] ?? 0) >>> 0;
        const y = threshold[w] ?? 0;
        if (x !== y) order = x < y ? -1 : 1;
      }
      if (order < 0 || (order === 0 && this.spec.withTies))
        this.keptRows[m++] = ids === null ? k : (ids[k] ?? 0);
    }
    this.profile.rejected += count - m;
    if (m === 0) return;
    if (m === count) return this.#append(columns, ids, count, encoder.tail, 0);
    const kept = this.keptRows.slice(0, m);
    encoder.encode(columns, kept, 0, m);
    return this.#append(columns, kept, m, encoder.tail, 0);
  }

  /**
   * Appends rows `done … n` (by `ids`, or 0 … n) with their dense key tail; when the grant
   * refuses, makes room (compaction or a run) and resumes at the row it reached.
   */
  #append(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    n: number,
    tail: readonly Vector[],
    done: number,
  ): MaybePromise<void> {
    if (this.mode !== "keys" && this.#keyStorage) tail = this.#emptyTail;
    // Rows stored before compare mode get their operands first (or the store is spilled).
    const decoding = this.mode === "compare" && this.decodes;
    while (done < n && (!decoding || this.#decodeStore() === 0)) {
      // A row-progress loan funds one row, not a fresh whole-batch varlen arena.
      const want = Math.min(n - done, this.#rowStep === null ? 2048 : 1);
      if (!this.#reserve(this.store.rows + want)) break;
      // Top-N: rows go in only while the next compaction's store stays in reserve.
      if (
        this.#rowStep === null &&
        this.#reservesCompaction &&
        !this.#holdCompaction(columns, ids, done, want)
      )
        break;
      const before = this.store.rows;
      const taken = this.store.append(
        columns,
        ids,
        done,
        want,
        tail.length > 0 ? { vectors: tail, from: done } : undefined,
      );
      done += taken;
      if (decoding && this.#decodeStore() > 0) {
        // Rows whose operands do not fit go back out, and in again once room is made.
        const decoded = this.operands.rows;
        this.store.truncate(decoded);
        done -= before + taken - decoded;
        break;
      }
      if (taken < want) break;
    }
    if (done >= n) {
      // A legacy source may itself need credit for its next batch. Finish this complete
      // ingestion/spill step before returning readiness, rather than retaining its loan.
      if (this.#rowStep !== null) return this.#spillRun();
      return this.#maybeCompact();
    }
    const row = ids === null ? done : (ids[done] ?? 0);
    return this.#makeRoom(columns, row, tail, done).then((written) =>
      this.#append(columns, ids, n, tail, done + Number(written)),
    );
  }

  /**
   * Top-N: holds the next compaction's store for rows `from … from + count` arriving; false
   * when the grant refused and compaction would shrink the store (the caller makes room, by
   * compacting). A grant that cannot hold the reserve beside `keep` rows ends in a run, as
   * without it, and reserving stops: after a run, compaction no longer applies.
   */
  #holdCompaction(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    from: number,
    count: number,
  ): boolean {
    // After a run, compaction no longer applies (the threshold filters arrivals instead).
    if (this.runs.length > 0) {
      this.#releaseCompaction();
      return true;
    }
    const keep = this.spec.keep ?? 0;
    let widest = this.#maxKey;
    for (let v = 0; v < this.#varlenColumns.length; v++) {
      const vector = columns[this.#varlenColumns[v] ?? 0];
      let max = this.#maxVarlen[v] ?? 0;
      if (vector !== undefined)
        for (let k = 0; k < count; k++) {
          const bytes = varlenBytes(vector, ids === null ? from + k : (ids[from + k] ?? 0));
          if (bytes > max) max = bytes;
        }
      this.#maxVarlen[v] = max;
      widest += max;
    }
    const need = this.store.fixedBytes(keep) + 2 * keep * widest;
    if (need <= this.#compactionHeld) return true;
    if (this.charge.allocate(need - this.#compactionHeld)) {
      this.#compactionHeld = need;
      return true;
    }
    return this.store.rows <= keep;
  }

  #releaseCompaction(): void {
    if (this.#compactionHeld > 0) this.charge.free(this.#compactionHeld);
    this.#compactionHeld = 0;
  }

  #collect(columns: readonly Vector[], ids: Uint16Array | null, count: number): boolean {
    for (let k = 0; k < this.spec.keys.length; k++) {
      const set = this.#sets[k];
      const key = this.spec.keys[k];
      if (set === null || set === undefined || key === undefined) continue;
      const vector = columns[key.column];
      if (vector === undefined) continue;
      for (let i = 0; i < count; i++) {
        const value = textAt(vector, ids === null ? i : (ids[i] ?? 0));
        if (value !== null && set.add(value.bytes, value.start, value.end) < 0) return false;
      }
    }
    return true;
  }

  #toCompare(): void {
    for (const set of this.#sets) set?.close();
    this.#sets = this.#sets.map(() => null);
    this.mode = "compare";
    this.profile.mode = "compare";
  }

  /** Reserves sort scratch for `rows` stored rows; false when the grant refuses. */
  #reserve(rows: number): boolean {
    const step = this.#shrunkChunk ? Math.max(64, this.store.chunkRows) : 2048;
    const want = Math.ceil(rows / step) * step * SCRATCH_PER_ROW;
    if (want <= this.#reserved) return true;
    if (!this.charge.allocate(want - this.#reserved)) return false;
    this.#reserved = want;
    return true;
  }

  /**
   * The key bytes of `count` rows did not fit the encoder: the rows go in as parts (those that
   * were encoded, then the rest), each encoded alone. A refused single key abandons byte
   * normalization for exact value comparison before any progress request. The parts are copies,
   * so no scratch is shared across awaits.
   */
  #split(
    columns: readonly Vector[],
    ids: Uint16Array | null,
    count: number,
    encoded: { done: number; requiredBytes: number },
  ): MaybePromise<void> {
    if (count === 1) {
      // A key loan followed by a row/page loan is hold-and-wait. Abandon normalization before
      // making any further request; the exact value comparator orders existing and new runs.
      this.encoder?.reset();
      this.partEncoder?.reset();
      this.pool.settle();
      this.#toCompare();
      return this.#append(columns, ids, 1, this.#emptyTail, 0);
    }
    const rows = ids ?? this.#identity;
    const cut = encoded.done > 0 ? encoded.done : count >>> 1;
    const first = rows.slice(0, cut);
    const rest = rows.slice(cut, count);
    const done = this.#addKeyed(columns, first, first.length);
    if (isPromise(done)) return done.then(() => this.#addKeyed(columns, rest, rest.length));
    return this.#addKeyed(columns, rest, rest.length);
  }

  /**
   * Top-N / per-group: compacts the buffer once it holds a few times what is kept, in slices
   * (the push blocks while a long compaction yields).
   */
  #maybeCompact(): MaybePromise<void> {
    const keep = this.spec.keep;
    if (keep === null || this.mode !== "keys" || this.runs.length > 0) return;
    let floor: number;
    if (this.spec.partition > 0) {
      const firstOrder = this.spec.keys[this.spec.partition];
      floor =
        this.profile.compactions === 0 &&
        firstOrder !== undefined &&
        directWidth(this.spec.types, [firstOrder]) !== null
          ? Math.max(2 * keep, 8192)
          : 65_536;
    } else {
      const hasFirstGate = this.#firstThreshold !== null || this.#textGate !== null;
      floor = hasFirstGate
        ? this.profile.compactions === 0
          ? Math.min(keep + 4096, Math.max(2 * keep, 256))
          : Math.min(keep + 4096, Math.max(4 * keep, 2048))
        : keep + 4096;
    }
    if (this.store.rows < Math.max(2 * keep, floor, 4 * this.#lastSurvivors)) return;
    const done = this.sliced(this.compactJob());
    if (isPromise(done)) return done.then(() => undefined);
  }

  /**
   * Runs a job in the current slice: task yields between slices, the abort check at each
   * resumption. Its deadline is the worker's task clock (nothing here starts a slice; a
   * task begins only at a real yield or an owner entry point).
   */
  sliced<T>(job: SlicedJob<T>): MaybePromise<T> {
    return runSliced(job, this.slice, () => {
      this.checkAborted();
    });
  }

  /** Between merge and run steps: a task yield and the abort check once the slice is due. */
  pace(): Promise<void> | null {
    if (!this.slice.due()) return null;
    return yieldTask().then(() => {
      this.checkAborted();
    });
  }

  /** Keeps the best `keep` rows (per partition when grouped); false when it did not fit. */
  compact(): boolean {
    return runToEnd(this.compactJob(new Slice(Infinity)));
  }

  /** `compact` as a sliced job (sort, cut, then the survivors copied in bounded steps). */
  *compactJob(slice: Slice = this.slice): SlicedJob<boolean> {
    const keep = this.spec.keep;
    if (keep === null || this.mode !== "keys") return false;
    const ids = yield* this.sortJob(slice);
    if (ids === null) return false;
    const survivors = yield* this.cutJob(ids, slice);
    if (survivors.length === this.store.rows) {
      this.#lastSurvivors = survivors.length;
      return true;
    }
    // The reserve becomes the new store (re-held as rows arrive after it).
    this.#releaseCompaction();
    const next = this.#newStore();
    const columns = this.storeTypes.map((_, c) => c);
    let taken = 0;
    while (taken < survivors.length) {
      const want = Math.min(SLICE_ROWS, survivors.length - taken);
      const got = next.appendFrom(this.store, columns, survivors, taken, want);
      taken += got;
      if (got < want) break;
      if (slice.due()) yield;
    }
    if (taken < survivors.length) {
      next.close();
      return false;
    }
    if (this.spec.partition === 0 && keep > 0 && survivors.length >= keep) {
      const id = survivors[keep - 1] ?? 0;
      const gate = this.#firstThreshold;
      if (gate !== null)
        gate.capture(
          this.store.chunk(gate.key.column, id >>> this.store.chunkShift),
          id & this.store.chunkMask,
        );
      if (this.direct) this.#thresholdWords = this.#wordsOf(id);
      else {
        const [bytes, start, end] = keyOf(this.store, this.keyColumn, id);
        this.#threshold = bytes.slice(start, end);
        const text = this.#textGate;
        if (text !== null)
          text.capture(
            this.store.chunk(text.key.column, id >>> this.store.chunkShift),
            id & this.store.chunkMask,
          );
      }
    }
    if (this.spec.partition > 0) yield* this.#setGroupThresholds(survivors, keep, slice);
    this.store.close();
    this.store = next;
    this.#lastSurvivors = survivors.length;
    this.profile.compactions++;
    return true;
  }

  /** Prefix words of store row `id`. */
  #wordsOf(id: number): Uint32Array {
    const store = this.store;
    const words = new Uint32Array(PREFIX_WORDS);
    for (let w = 0; w < PREFIX_WORDS; w++)
      words[w] = valueAt32(store, this.prefixColumn + w, id) >>> 0;
    return words;
  }

  /** After a per-group compaction: each partition with k survivors gets its k-th key. */
  *#setGroupThresholds(survivors: Int32Array, keep: number, slice: Slice): SlicedJob<void> {
    const groups = this.#groups;
    if (groups === null || this.#groupThresholdsOff) return;
    const store = this.store;
    let inGroup = 0;
    for (let i = 0; i < survivors.length; i++) {
      const id = survivors[i] ?? 0;
      if (i > 0 && !this.samePartitionIds(survivors[i - 1] ?? 0, id)) inGroup = 0;
      inGroup++;
      if (slice.tick()) yield;
      if (inGroup !== keep) continue;
      const [bytes, start, end] = keyOf(store, this.keyColumn, id);
      const length = valueAt32(store, this.prefixColumn + PREFIX_WORDS, id);
      const group = groups.add(bytes, start, start + length);
      // Charged before the copy; the old one (overlapping it) goes back after.
      if (group < 0) {
        this.#dropGroupThresholds();
        return;
      }
      const old = this.#groupThresholds[group];
      if (old !== undefined && compareRanges(bytes, start, end, old, 0, old.length) >= 0) continue;
      if (!this.charge.allocate(end - start)) {
        this.#dropGroupThresholds();
        return;
      }
      const first = this.spec.keys[this.spec.partition];
      if (first !== undefined && directWidth(this.spec.types, [first]) !== null) {
        let gate = this.#groupFirstThresholds[group];
        if (gate === undefined && this.charge.allocate(FirstKeyThreshold.BYTES)) {
          gate = new FirstKeyThreshold(first);
          this.#groupFirstThresholds[group] = gate;
          this.#thresholdBytes += FirstKeyThreshold.BYTES;
        }
        gate?.capture(store.chunk(first.column, id >>> store.chunkShift), id & store.chunkMask);
      }
      this.#groupThresholds[group] = bytes.slice(start, end);
      this.#thresholdBytes += end - start;
      if (this.#thresholdBytes > this.profile.thresholdBytes)
        this.profile.thresholdBytes = this.#thresholdBytes;
      if (old !== undefined) {
        this.charge.free(old.length);
        this.#thresholdBytes -= old.length;
      }
    }
    this.#groupsVersion++;
  }

  /** Frees every threshold copy and stops making them (no row is lost: none is filtered). */
  #dropGroupThresholds(): void {
    if (this.#thresholdBytes > 0) this.charge.free(this.#thresholdBytes);
    this.#thresholdBytes = 0;
    if (this.#partDictBytes > 0) {
      this.charge.free(this.#partDictBytes);
      this.#partDictBytes = 0;
    }
    this.#partDictMap = null;
    this.#partDict = null;
    this.#partDictVersion = -1;
    this.#groupThresholds = [];
    this.#groupFirstThresholds = [];
    this.#groupThresholdsOff = true;
  }

  /** From sorted ids, the ones to keep: the first `keep` (with ties), or per partition. */
  *cutJob(ids: Int32Array, slice: Slice): SlicedJob<Int32Array> {
    const keep = this.spec.keep;
    if (keep === null) return ids;
    if (this.spec.partition === 0) {
      let n = Math.min(keep, ids.length);
      if (this.spec.withTies && n > 0)
        while (n < ids.length && this.compareIds(ids[n - 1] ?? 0, ids[n] ?? 0) === 0) {
          n++;
          if (slice.tick()) yield;
        }
      return ids.subarray(0, n);
    }
    if (keep >= 4) {
      // Any contiguous partition of > keep rows must contain two indices `step = floor(keep / 2)`
      // apart (`a` and `a + step` for some multiple `a` of `step`). When no such pair shares a
      // partition, every partition already has <= keep rows and nothing can be cut.
      const step = keep >>> 1;
      let mayCut = false;
      for (let i = 0; i + step < ids.length; i += step) {
        if (this.samePartitionIds(ids[i] ?? 0, ids[i + step] ?? 0)) {
          mayCut = true;
          break;
        }
        if (slice.tick()) yield;
      }
      if (!mayCut) return ids;
    }
    let m = 0,
      inGroup = 0,
      rank = 1,
      previous = -1;
    for (const id of ids) {
      if (previous < 0 || !this.samePartitionIds(previous, id)) {
        inGroup = 0;
        rank = 1;
      } else if (this.spec.withTies && this.compareIds(previous, id) !== 0) rank = inGroup + 1;
      if (inGroup < keep || (this.spec.withTies && rank <= keep)) ids[m++] = id;
      previous = id;
      inGroup++;
      if (slice.tick()) yield;
    }
    return ids.subarray(0, m);
  }

  /** Order of store rows a, b. */
  compareIds(a: number, b: number): number {
    const store = this.store;
    if (this.direct) {
      for (let w = 0; w < PREFIX_WORDS; w++) {
        const x = valueAt32(store, this.prefixColumn + w, a) >>> 0;
        const y = valueAt32(store, this.prefixColumn + w, b) >>> 0;
        if (x !== y) return x < y ? -1 : 1;
      }
      return 0;
    }
    if (this.mode === "keys") {
      const shift = store.chunkShift;
      const mask = store.chunkMask;
      const x = store.chunk(this.keyColumn, a >>> shift).data as {
        bytes: Uint8Array;
        offsets: Int32Array;
      };
      const y = store.chunk(this.keyColumn, b >>> shift).data as {
        bytes: Uint8Array;
        offsets: Int32Array;
      };
      const i = a & mask;
      const j = b & mask;
      return compareRanges(
        x.bytes,
        x.offsets[i] ?? 0,
        x.offsets[i + 1] ?? 0,
        y.bytes,
        y.offsets[j] ?? 0,
        y.offsets[j + 1] ?? 0,
      );
    }
    if (this.#ranks !== null) return this.#compareRanks(this.#ranks, this.spec.keys.length, a, b);
    if (this.#stepCompare)
      return this.#semanticStep().compare(
        this,
        this.spec.types,
        this.spec.keys,
        chunkColumns(store, a >>> store.chunkShift),
        a & store.chunkMask,
        chunkColumns(store, b >>> store.chunkShift),
        b & store.chunkMask,
      );
    return compareRows(
      this.spec.types,
      this.spec.keys,
      chunkColumns(store, a >>> store.chunkShift),
      a & store.chunkMask,
      chunkColumns(store, b >>> store.chunkShift),
      b & store.chunkMask,
      this.operands,
      this.operands,
      a,
      b,
    );
  }

  /**
   * Compare mode: decodes the operands of resident rows not yet decoded (charged first); 0, or
   * the bytes the charge refused (what is decoded stays).
   */
  #decodeStore(): number {
    return runToEnd(this.#decodeStoreJob(new Slice(Infinity)));
  }

  /**
   * `#decodeStore` as a sliced job: rows are decoded in ranges of at most `DECODE_BYTES` of
   * operands (a decode's cost is its bytes), the deadline checked after each.
   */
  *#decodeStoreJob(slice: Slice): SlicedJob<number> {
    if (this.mode !== "compare" || !this.decodes || this.#stepCompare) return 0;
    if (this.context.semanticStep && this.context.grant.loaned > 0) {
      this.#useSemanticStep();
      return 0;
    }
    const store = this.store;
    const operands = this.operands;
    const { types, keys } = this.spec;
    while (operands.rows < store.rows) {
      const from = operands.rows & store.chunkMask;
      const end = Math.min(store.chunkRows, from + store.rows - operands.rows);
      const columns = chunkColumns(store, operands.rows >>> store.chunkShift);
      let to = from + 1;
      let bytes = operandBytes(types, keys, columns, from, to);
      while (to < end && bytes < DECODE_BYTES) {
        bytes += operandBytes(types, keys, columns, to, to + 1);
        to++;
      }
      let needed = decodeOperands(types, keys, columns, from, to, this.charge, operands);
      if (needed > 0 && to - from > 1) {
        // Refused as a whole: as many single rows as fit (a loaned row always gets its own).
        needed = 0;
        for (let row = from; row < to && needed === 0; row++)
          needed = decodeOperands(types, keys, columns, row, row + 1, this.charge, operands);
      }
      if (needed > 0) {
        if (this.context.semanticStep) {
          this.#useSemanticStep();
          return 0;
        }
        return needed;
      }
      if (slice.due()) yield;
    }
    if (operands.bytes > this.profile.operandBytes) this.profile.operandBytes = operands.bytes;
    return 0;
  }

  #semanticStep(): SemanticStep {
    const step = this.context.semanticStep;
    if (!step) throw new Error("Missing semantic comparison workspace");
    return step;
  }

  #useSemanticStep(): void {
    this.#stepCompare = true;
    dropOperands(this.operands, this.charge);
    for (const cursor of this.#activeCursors ?? []) dropOperands(cursor.operands, this.pool);
  }

  /** The final resident order no longer needs cached trees. Retire them before
   * the JSON consumer allocates its own pair; reusable fixed/progress credit stays. */
  finishSemanticComparisons(): void {
    if (!this.context.semanticStep || !this.decodes || this.mode !== "compare") return;
    this.#useSemanticStep();
    const grant = this.context.grant;
    const unusedGrowth =
      grant.held - Math.max(this.#semanticMinimum, grant.allocated + grant.loaned);
    if (unusedGrowth > 0) grant.release(unusedGrowth);
  }

  #residentSemanticPeak(): number {
    let peak = 0;
    for (let row = 0; row < this.store.rows;) {
      const count = Math.min(this.store.chunkRows, this.store.rows - row);
      peak = Math.max(
        peak,
        semanticStepBytes(
          this.spec.types,
          this.spec.keys,
          chunkColumns(this.store, row >>> this.store.chunkShift),
          0,
          count,
        ),
      );
      row += count;
    }
    return peak;
  }

  async #primeMergeStep(cursors: readonly Cursor[]): Promise<void> {
    if (!this.#stepCompare || cursors.length < 2) return;
    let peak = 0;
    for (const cursor of cursors)
      peak = Math.max(
        peak,
        semanticStepBytes(this.spec.types, this.spec.keys, cursor.columns, cursor.pos, cursor.rows),
      );
    await this.#semanticStep().prepare(this, peak);
    this.checkAborted();
  }

  /** Bytes the resident rows' missing operands would charge. */
  #missingOperandBytes(): number {
    const store = this.store;
    let bytes = 0;
    for (let row = this.operands.rows; row < store.rows;) {
      const from = row & store.chunkMask;
      const to = Math.min(store.chunkRows, from + store.rows - row);
      bytes += operandBytes(
        this.spec.types,
        this.spec.keys,
        chunkColumns(store, row >>> store.chunkShift),
        from,
        to,
      );
      row += to - from;
    }
    return bytes;
  }

  samePartitionIds(a: number, b: number): boolean {
    if (this.spec.partition === 0) return true;
    const store = this.store;
    const shift = store.chunkShift;
    const mask = store.chunkMask;
    if (this.#ranks !== null)
      return this.#compareRanks(this.#ranks, this.spec.partition, a, b) === 0;
    if (this.mode !== "keys")
      return (
        compareRows(
          this.spec.types,
          this.#partKeys,
          chunkColumns(store, a >>> shift),
          a & mask,
          chunkColumns(store, b >>> shift),
          b & mask,
          this.operands,
          this.operands,
          a,
          b,
        ) === 0
      );
    // Direct reads: the partition key length, then that prefix of the key bytes.
    const plen = this.prefixColumn + PREFIX_WORDS;
    const la = valueAt32(store, plen, a);
    if (la !== valueAt32(store, plen, b)) return false;
    const x = store.chunk(this.keyColumn, a >>> shift).data as {
      bytes: Uint8Array;
      offsets: Int32Array;
    };
    const y = store.chunk(this.keyColumn, b >>> shift).data as {
      bytes: Uint8Array;
      offsets: Int32Array;
    };
    const xs = x.offsets[a & mask] ?? 0;
    const ys = y.offsets[b & mask] ?? 0;
    return compareRanges(x.bytes, xs, xs + la, y.bytes, ys, ys + la) === 0;
  }

  /** Whether two rows (page or held vectors, with their operands) are in one partition. */
  samePartition(
    a: readonly Vector[],
    i: number,
    b: readonly Vector[],
    j: number,
    ao: Operands | null = null,
    bo: Operands | null = null,
  ): boolean {
    if (this.spec.partition === 0) return true;
    if (this.mode !== "keys")
      return compareRows(this.spec.types, this.#partKeys, a, i, b, j, ao, bo) === 0;
    const plen = this.prefixColumn + PREFIX_WORDS;
    const la = int32At(a[plen], i);
    if (la !== int32At(b[plen], j)) return false;
    const x = varlenOf(a[this.keyColumn]);
    const y = varlenOf(b[this.keyColumn]);
    const xs = x.offsets[i] ?? 0;
    const ys = y.offsets[j] ?? 0;
    return compareRanges(x.bytes, xs, xs + la, y.bytes, ys, ys + la) === 0;
  }

  /** Whether two rows (page or held vectors, with their operands) have equal keys (ties). */
  sameKey(
    a: readonly Vector[],
    i: number,
    b: readonly Vector[],
    j: number,
    ao: Operands | null = null,
    bo: Operands | null = null,
  ): boolean {
    if (this.mode !== "keys")
      return compareRows(this.spec.types, this.spec.keys, a, i, b, j, ao, bo) === 0;
    const prefixCol = this.spillPrefixColumn;
    if (this.direct || this.#omitSpillKey) {
      for (let w = 0; w < PREFIX_WORDS; w++)
        if (int32At(a[prefixCol + w], i) !== int32At(b[prefixCol + w], j)) return false;
      if (this.direct) return true;
      return compareRows(this.spec.types, this.spec.keys, a, i, b, j) === 0;
    }
    const x = varlenOf(a[this.keyColumn]);
    const y = varlenOf(b[this.keyColumn]);
    return (
      compareRanges(
        x.bytes,
        x.offsets[i] ?? 0,
        x.offsets[i + 1] ?? 0,
        y.bytes,
        y.offsets[j] ?? 0,
        y.offsets[j + 1] ?? 0,
      ) === 0
    );
  }

  /**
   * Makes room for row `row`: compacts (buffered top-N) when that drops rows, else writes the rows
   * in memory as a run. A row refused by an empty store becomes a page directly from its
   * borrowed input, without pinning a second resident copy or a row-store progress loan.
   */
  async #makeRoom(
    columns: readonly Vector[],
    row: number,
    tail: readonly Vector[],
    k: number,
  ): Promise<boolean> {
    this.checkAborted();
    const before = this.store.rows;
    if (
      this.spec.keep !== null &&
      this.mode === "keys" &&
      this.runs.length === 0 &&
      (await this.sliced(this.compactJob())) &&
      this.store.rows < before
    )
      return false;
    if (this.store.rows > 0) {
      await this.#spillRun();
      return false;
    }
    // A failed append can have allocated an empty chunk. Drop it before retrying or spilling.
    this.store.truncate(0);
    let payload = 0;
    for (const column of this.#varlenColumns) {
      const vector = columns[column];
      if (vector !== undefined) payload += varlenBytes(vector, row);
    }
    for (let c = 0; c < this.spec.types.length; c++) {
      if (this.spec.types[c]?.kind === "decimal") {
        const vector = columns[c];
        if (vector !== undefined) payload += decimalRowBytes(vector, row);
      }
    }
    // If an empty store could not allocate one chunk of `chunkRows` for a normal-sized row
    // (e.g. tight grant room), shrink `chunkRows` down to a size that fits the remaining grant
    // room (>= 16 rows) so rows still batch without needing a loan or writing one run per row.
    if (payload <= 64 * 1024 && this.store.chunkRows > 16) {
      const grantBudget = Math.max(0, this.context.grant.held - this.context.grant.allocated);
      const minChunk = worstStoreChunkBytes(this.storeTypes, 16) + 16 * SCRATCH_PER_ROW;
      if (grantBudget >= minChunk) {
        let smaller = this.store.chunkRows >>> 1;
        while (
          smaller > 16 &&
          worstStoreChunkBytes(this.storeTypes, smaller) + smaller * SCRATCH_PER_ROW > grantBudget
        ) {
          smaller >>>= 1;
        }
        this.store.close();
        this.store = this.#newStore(smaller);
        this.#shrunkChunk = true;
        return false;
      }
    }
    if (this.mode === "keys" && this.encoder !== null) {
      this.encoder.reset();
      this.partEncoder?.reset();
      this.pool.settle();
      this.#toCompare();
      tail = this.#emptyTail;
      k = 0;
    }
    const rowNeed = this.store.appendNeed(columns, row);
    if (!this.decodes && payload <= 64 * 1024) {
      if (this.#rowStep !== null) throw noRoom("sort", rowNeed, "a row");
      this.#releaseCompaction();
      const options = this.#stagingOptions();
      const staging = new ColumnStore(this.spillTypes, this.pool, options);
      // Staging metadata, bounded payload/page resize overlap and fixed bookkeeping are
      // reserved together with the resident chunk and its sorting scratch. The pool takes
      // its share from that SAME loan; no second resource is requested while it is held.
      const ioBytes =
        5 * staging.fixedBytes(options.chunkRows) + 4 * options.targetBytes + 64 * 1024;
      staging.close();
      let loan: { repay(): void } | null = null;
      const reserve = this.context.grant.lendable ?? Infinity;
      for (;;) {
        const need = this.store.appendNeed(columns, row);
        const scratchRows = this.#shrunkChunk ? Math.max(64, this.store.chunkRows) : 2048;
        const bytes =
          need + scratchRows * SCRATCH_PER_ROW + 64 * 1024 + Math.max(0, ioBytes - this.pool.room);
        if (bytes > reserve) {
          if (this.store.rows === 0 && this.store.chunkRows > 16) {
            const smaller = Math.max(16, this.store.chunkRows >>> 1);
            this.store.close();
            this.store = this.#newStore(smaller);
            this.#shrunkChunk = true;
            continue;
          }
          // Even a 16-row step exceeds the governor reserve: spill this single row directly.
          break;
        }
        loan = await this.context.grant.borrow(bytes, this.context.signal);
        break;
      }
      if (loan !== null) {
        try {
          this.checkAborted();
        } catch (error) {
          loan.repay();
          throw error;
        }
        this.#rowStep = { loan, release: this.pool.pinStep() };
        this.profile.loans++;
        await this.io.need(ioBytes);
        this.checkAborted();
        return false;
      }
    }
    const run = new SpilledRun();
    if (payload > 64 * 1024) {
      this.#observeWide(columns, row);
      if (!this.#shrunkChunk && this.store.chunkRows < this.#defaultChunkRows) {
        this.store.close();
        this.store = this.#newStore();
      }
    }
    await this.#writeRow(run, columns, row, this.#omitSpillKey ? tail.slice(1) : tail, k);
    this.runs.push(run);
    this.profile.runs++;
    this.profile.spilledBytes = this.files.written;
    if (this.mode === "ranks") this.#toCompare();
    return true;
  }

  /** Actual dynamic payload (varlen + wide decimal) of resident row `row`. */
  #rowPayloadBytes(store: ColumnStore, row: number): number {
    const chunk = row >>> store.chunkShift,
      slot = row & store.chunkMask;
    let bytes = 0;
    for (const column of this.#varlenColumns)
      bytes += varlenBytes(store.chunk(column, chunk), slot);
    if (this.#keyStorage && !this.direct && !this.#omitSpillKey)
      bytes += varlenBytes(store.chunk(this.keyColumn, chunk), slot);
    for (const column of this.#spillDecimalCols)
      if (column < this.width) bytes += decimalRowBytes(store.chunk(column, chunk), slot);
    return bytes;
  }

  /**
   * Conservative upper bound on the bytes (encoded + decoded wide BigInts) that row `row` of
   * spill-column vectors `columns` adds to a spill page.
   */
  #spillRowHeldBytes(columns: readonly Vector[], row: number): number {
    let bytes = this.#spillRowFixedBytes;
    for (const c of this.#spillVarlenCols) {
      const v = columns[c];
      if (v !== undefined) bytes += varlenBytes(v, row);
    }
    for (const c of this.#spillDecimalCols) {
      const v = columns[c];
      if (v !== undefined) bytes += decimalSpillHeldBytes(v, row);
    }
    return bytes;
  }

  /** Live dynamic payload (varlen + wide decimal) of row `row` across payload columns `0..width-1`. */
  rowDynamicPayloadBytes(columns: readonly Vector[], row: number): number {
    let bytes = 0;
    const varlenCols = this.#varlenColumns;
    if (!this.#seenWideDecimal && varlenCols.length === 1) {
      const v = columns[varlenCols[0] ?? 0];
      if (v?.form === "flat" && v.data.layout === "varlen") {
        if (v.validity !== null && !validAt(v.validity, row)) return 0;
        return (v.data.offsets[row + 1] ?? 0) - (v.data.offsets[row] ?? 0);
      }
    }
    for (const c of varlenCols) {
      const v = columns[c];
      if (v !== undefined) bytes += varlenBytes(v, row);
    }
    if (this.#seenWideDecimal) {
      for (const c of this.#spillDecimalCols) {
        if (c < this.width) {
          const v = columns[c];
          if (v !== undefined) bytes += decimalRowBytes(v, row);
        }
      }
    }
    return bytes;
  }

  /**
   * O(varlenCols) total dynamic payload bytes for `columns[from..from+count)` when all varlen
   * columns are non-null flat vectors and no wide decimal has been seen; returns `-1` otherwise.
   */
  rangeDynamicPayloadBytes(columns: readonly Vector[], from: number, count: number): number {
    if (this.#seenWideDecimal) return -1;
    const varlenCols = this.#varlenColumns;
    let total = 0;
    for (const c of varlenCols) {
      const v = columns[c];
      if (v?.form !== "flat" || v.data.layout !== "varlen" || v.validity !== null) return -1;
      total += (v.data.offsets[from + count] ?? 0) - (v.data.offsets[from] ?? 0);
    }
    return total;
  }

  /** Spill-page held-byte budget enforced on every multi-row spill page. */
  #pageHeldBudget(): number {
    return this.decodes ? DECODE_PAGE_HELD_BUDGET : SPILL_PAGE_HELD_BUDGET;
  }

  #observePageKeys(columns: readonly Vector[], rows: number): void {
    if (!this.#keyStorage || this.direct || this.#omitSpillKey) return;
    const keys = columns[this.keyColumn];
    if (keys !== undefined)
      for (let row = 0; row < rows; row++)
        this.#pageKeyBytes = Math.max(this.#pageKeyBytes, varlenBytes(keys, row));
  }

  /** Wide output leaves before the merge advances or aligns its next input page. */
  get wide(): boolean {
    return this.#wideOutputBytes > 0;
  }

  #observeWide(columns: readonly Vector[], row: number): void {
    const upgradeDecimals = this.#seenDecimal128 || this.#seenWideDecimal;
    let varlenCols = 0;
    for (const type of this.spec.types) if (layoutOf(type) === "varlen") varlenCols++;
    let chunkRows = this.context.chunkRows ?? BATCH_ROWS;
    let outVarlen =
      varlenCols <= 2
        ? Math.min(16 * 1024, chunkRows * 32)
        : Math.min(chunkRows * 32, Math.max(256, Math.floor((32 * 1024) / varlenCols)));
    if (this.context.chunkRows === undefined) {
      while (
        chunkRows > 1 &&
        worstStoreChunkBytes(this.spec.types, chunkRows, outVarlen, upgradeDecimals) >
          BOUNDED_CHUNK_FIXED_BYTES
      ) {
        chunkRows >>>= 1;
        outVarlen = Math.min(outVarlen, Math.max(256, chunkRows * 32));
      }
    }
    const output = new ColumnStore(this.spec.types, this.pool, {
      targetBytes: BATCH_TARGET_BYTES,
      chunkRows,
      varlenBytes: outVarlen,
    });
    this.#wideOutputBytes = Math.max(this.#wideOutputBytes, output.appendNeed(columns, row));
  }

  /** Borrow the input row until its one-row page is appended; never retain a row-store loan. */
  async #writeRow(
    run: SpilledRun,
    columns: readonly Vector[],
    row: number,
    tail: readonly Vector[] = [],
    key = 0,
  ): Promise<void> {
    const metadata = SORT_ROW_VIEW_BYTES * (columns.length + tail.length);
    if (!this.pool.allocate(metadata)) {
      // One step for the views and the row's page: a second could not borrow beside the first.
      let values = 0;
      for (const column of columns) values += Math.max(16, varlenBytes(column, row));
      for (const column of tail) values += Math.max(16, varlenBytes(column, key));
      const need = metadata + this.pages.growthBound(values, columns.length + tail.length);
      await this.io.need(need);
      this.checkAborted();
      if (!this.pool.allocate(metadata))
        throw new MemoryAdmissionError("sort", need, 0, "has no room for a row's spill page");
    }
    const views: FlatVector[] = [];
    try {
      for (const column of columns) views.push(sortRowView(column, row));
      for (const column of tail) views.push(sortRowView(column, key));
      this.#observePageKeys(views, 1);
      if (this.mode !== "keys" && this.decodes && !this.context.semanticStep)
        this.#pageOperands = Math.max(
          this.#pageOperands,
          operandBytes(this.spec.types, this.spec.keys, views, 0, 1),
        );
      const header = {
        queryId: this.context.queryId,
        run: this.runs.length,
        partition: 0,
        sequence: run.pages.length,
      };
      let page = this.pages.encode(header, views, 1);
      if (page === null) {
        await this.io.need(this.pages.growthFor(views, 1));
        this.checkAborted();
        page = this.pages.encode(header, views, 1);
        if (page === null) throw new RangeError("A single sort row could not be encoded");
      }
      if (page.length > 64 * 1024) this.#observeWide(columns, row);
      this.#observeSpilledPage(run, views, 1, page.length, this.pages.lastWideBytes);
      await this.files.append(run, page, 1);
    } finally {
      views.length = 0;
      this.pages.shrinkIf(true);
      this.pool.settle();
      this.pool.free(metadata);
    }
  }

  // --- sorting ---------------------------------------------------------------------------

  /**
   * The in-memory sort as a sliced job (see `msdSort`, `mergeSortJob`): row ids of the
   * store in order, or null when its memory (rank arrays, operands) was refused. Its scratch was
   * reserved as the rows arrived.
   */
  *sortJob(
    slice: Slice = this.slice,
    wantLo = 0,
    wantHi = this.store.rows,
  ): SlicedJob<Int32Array | null> {
    const store = this.store;
    const n = store.rows;
    if (!this.#reserve(n)) return null;
    const ids = new Int32Array(n);
    if (this.mode === "keys") {
      if (this.direct && n >= 65_536 && wantLo === 0 && wantHi >= n) {
        // Normalized fixed-width words already live in columns. Keep this layout and scatter
        // row ids, rather than constructing/moving six-word tuples on every digit pass.
        // 5 word columns + ids + temporary = 28 bytes/row, within the existing tuple reserve.
        const columns = Array.from({ length: PREFIX_WORDS }, () => new Uint32Array(n));
        for (let w = 0; w < PREFIX_WORDS; w++) {
          const column = columns[w];
          if (column === undefined) throw new Error("Missing normalized sort column");
          for (let k = 0; k < store.chunkCount; k++) {
            const values = (store.chunk(this.prefixColumn + w, k).data as { values: Int32Array })
              .values;
            column.set(
              values.subarray(0, store.chunk(this.prefixColumn + w, k).length),
              k * store.chunkRows,
            );
            if (slice.due()) yield;
          }
        }
        yield* lsdSortIds(columns, ids, new Int32Array(n), n, slice, this.radix);
        return ids;
      }
      // (prefix words, row id) tuples read straight from the store's word columns, then an MSD
      // radix over them; 4 + 2 × 4 × TUPLE_WORDS bytes per row, inside the reserve.
      const S = TUPLE_WORDS;
      const tuples = new Uint32Array(n * S);
      // Written through a signed view of the same words (the stored words are int32).
      const words = new Int32Array(tuples.buffer);
      const prefix = (w: number, k: number): Int32Array =>
        (store.chunk(this.prefixColumn + w, k).data as { values: Int32Array }).values;
      for (let k = 0; k < store.chunkCount; k++) {
        const base = k * store.chunkRows;
        const length = store.chunk(0, k).length;
        // Row by row (one pass over the tuples); PREFIX_WORDS is 5.
        const [p0, p1, p2, p3, p4] = [0, 1, 2, 3, 4].map((w) => prefix(w, k)) as [
          Int32Array,
          Int32Array,
          Int32Array,
          Int32Array,
          Int32Array,
        ];
        for (let i = 0; i < length; i++) {
          const at = (base + i) * S;
          words[at] = p0[i] ?? 0;
          words[at + 1] = p1[i] ?? 0;
          words[at + 2] = p2[i] ?? 0;
          words[at + 3] = p3[i] ?? 0;
          words[at + 4] = p4[i] ?? 0;
          words[at + 5] = base + i;
        }
        if (slice.due()) yield;
      }
      const covered = this.direct || this.#maxKey <= 4 * PREFIX_WORDS;
      const lo = Math.max(0, Math.min(n, wantLo));
      const hi = Math.max(lo, Math.min(n, wantHi));
      let refine: ((a: number, b: number) => number) | null = null;
      if (!covered) {
        // `msdSort` only calls `refine` on rows whose first `4 * PREFIX_WORDS` (20) normalized key
        // bytes are equal: compare only the remaining suffix and pre-resolve the key chunks once.
        const shift = store.chunkShift;
        const mask = store.chunkMask;
        const skip = 4 * PREFIX_WORDS;
        const keyChunks: Array<{ bytes: Uint8Array; offsets: Int32Array }> = [];
        for (let k = 0; k < store.chunkCount; k++) {
          keyChunks.push(
            store.chunk(this.keyColumn, k).data as { bytes: Uint8Array; offsets: Int32Array },
          );
        }
        refine = (a: number, b: number) => {
          const x = keyChunks[a >>> shift];
          const y = keyChunks[b >>> shift];
          if (x === undefined || y === undefined) return this.compareIds(a, b);
          const i = a & mask;
          const j = b & mask;
          const xs = (x.offsets[i] ?? 0) + skip;
          const xe = x.offsets[i + 1] ?? 0;
          const ys = (y.offsets[j] ?? 0) + skip;
          const ye = y.offsets[j + 1] ?? 0;
          if (xs >= xe || ys >= ye) return xe - xs - (ye - ys);
          return compareRanges(x.bytes, xs, xe, y.bytes, ys, ye);
        };
      }
      yield* msdSort(
        tuples,
        new Uint32Array(n * S),
        n,
        refine,
        slice,
        this.radix,
        // Its stack (at most n / 49 ranges of 3 words): the reserve's last byte per row.
        new Int32Array(msdStackWords(n)),
        lo,
        hi,
      );
      for (let i = lo; i < hi; i++) {
        ids[i] = tuples[i * S + PREFIX_WORDS] ?? 0;
        if (((i - lo) & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
      }
      return ids;
    }
    for (let i = 0; i < n; i++) ids[i] = i;
    // Inside the reserve (ids and the merge buffer are 8 of its bytes per row).
    const temp = new Int32Array(n);
    if (this.mode === "ranks") {
      const ranks = yield* this.#rankKeys(slice);
      if (ranks !== null) {
        this.#ranks = ranks;
        const keys = this.spec.keys.length;
        yield* mergeSortJob(ids, temp, (a, b) => this.#compareRanks(ranks, keys, a, b), slice);
        return ids;
      }
      this.#toCompare();
    }
    if ((yield* this.#decodeStoreJob(slice)) > 0) return null;
    try {
      if (this.#stepCompare && n > 1) {
        yield this.#semanticStep().prepare(this, this.#residentSemanticPeak());
        this.checkAborted();
      }
      yield* mergeSortJob(ids, temp, (a, b) => this.compareIds(a, b), slice);
      return ids;
    } finally {
      this.context.semanticStep?.release(this);
    }
  }

  /**
   * Ranks mode: per key, the rank of each row's collated value (null for a key that is
   * byte-comparable), or null when the ranks or their decoded strings do not fit (compare mode
   * then). Sliced like the sort.
   */
  *#rankKeys(slice: Slice): SlicedJob<RankedKeys | null> {
    // Internal semantic consumers may cache ranks only from ordinary credit too.
    if (this.context.semanticStep && this.context.grant.loaned > 0) return null;
    const store = this.store;
    const n = store.rows;
    const ranks: RankedKeys = [];
    for (let k = 0; k < this.spec.keys.length; k++) {
      const set = this.#sets[k];
      const key = this.spec.keys[k];
      if (set === null || set === undefined || key === undefined) {
        ranks.push(null);
        continue;
      }
      let charged = 0;
      try {
        const strings: string[] = [];
        for (let id = 0; id < set.size; id++) {
          const value = UTF8_DECODER.decode(set.bytes(id));
          const bytes = stringBytes(value);
          if (!this.charge.allocate(bytes)) return null;
          charged += bytes;
          strings.push(value);
          // A decode's cost is the value's bytes: each one counts.
          if (slice.tick()) yield;
        }
        // The order, its merge buffer and the rank of each value: charged while they live.
        if (!this.charge.allocate(3 * set.size * 4)) return null;
        charged += 3 * set.size * 4;
        const collator = collatorFor(key.collation ?? "");
        const order = Int32Array.from({ length: set.size }, (_, id) => id);
        yield* mergeSortJob(
          order,
          new Int32Array(set.size),
          (a, b) => {
            const c = collator.compare(strings[a] ?? "", strings[b] ?? "");
            if (c !== 0) return c;
            return compareRanges(
              set.arena,
              set.starts[a] ?? 0,
              set.ends[a] ?? 0,
              set.arena,
              set.starts[b] ?? 0,
              set.ends[b] ?? 0,
            );
          },
          slice,
        );
        if (!this.charge.allocate(n * 4)) return null;
        this.#rankBytes += n * 4;
        const rankOf = new Int32Array(set.size);
        for (let rank = 0; rank < order.length; rank++) {
          rankOf[order[rank] ?? 0] = rank;
          if ((rank & (SLICE_ROWS - 1)) === SLICE_ROWS - 1 && slice.due()) yield;
        }
        const perRow = new Int32Array(n).fill(-1);
        for (let c = 0; c < store.chunkCount; c++) {
          const vector = store.chunk(key.column, c);
          for (let i = 0; i < vector.length; i++) {
            const value = textAt(vector, i);
            if (value !== null)
              perRow[c * store.chunkRows + i] =
                rankOf[set.find(value.bytes, value.start, value.end)] ?? 0;
            // A lookup hashes the value's bytes: each one counts.
            if (slice.tick()) yield;
          }
          if (slice.due()) yield;
        }
        ranks.push(perRow);
      } finally {
        this.charge.free(charged);
      }
    }
    return ranks;
  }

  /** Order of store rows a, b by the first `count` keys, over the ranks of the last sort. */
  #compareRanks(ranks: RankedKeys, count: number, a: number, b: number): number {
    const store = this.store;
    for (let k = 0; k < count; k++) {
      const key = this.spec.keys[k];
      if (key === undefined) continue;
      const rank = ranks[k];
      if (rank !== null && rank !== undefined) {
        const x = rank[a] ?? -1;
        const y = rank[b] ?? -1;
        if (x < 0 || y < 0) {
          if (x < 0 && y < 0) continue;
          return x < 0 === (key.nulls === "first") ? -1 : 1;
        }
        if (x !== y) return (key.direction === "desc" ? y - x : x - y) < 0 ? -1 : 1;
        continue;
      }
      // Ranks mode's other keys are byte-comparable (no operands).
      const order = compareRows(
        this.spec.types,
        [key],
        chunkColumns(store, a >>> store.chunkShift),
        a & store.chunkMask,
        chunkColumns(store, b >>> store.chunkShift),
        b & store.chunkMask,
      );
      if (order !== 0) return order;
    }
    return 0;
  }

  /**
   * The ranks of the stored rows after a sort in ranks mode: ties and partitions are read off
   * them, since that mode decodes no operands. Charged in `#rankBytes`, dropped with it.
   */
  #ranks: RankedKeys | null = null;
  #rankBytes = 0;

  // --- runs ------------------------------------------------------------------------------

  /** Spill at a batch boundary before another admitted pipeline's read can be refused. */
  async reclaim(): Promise<void> {
    // A checkpoint borrows resident chunks across writes. The phase controller
    // retires this graph after sealing, so a new reclaim must only drain that
    // borrow, never spill/truncate the same rows while it is being copied.
    if (this.#checkpointWork !== null) {
      await this.#checkpointWork;
      return;
    }
    this.checkAborted();
    if (this.store.rows > 0) await this.#spillRun();
    const free = this.context.grant.held - this.context.grant.allocated - this.context.grant.loaned;
    if (free > 0) this.context.grant.release(free);
  }

  /** Sorts the rows in memory and writes them as one run; the store is emptied. */
  async #spillRun(): Promise<void> {
    const store = this.store;
    if (store.rows === 0) return;
    let ids = await this.sliced(this.sortJob());
    if (ids === null && this.mode === "compare" && this.#operandLoan === null) {
      // Rows stored before compare mode (ranks that did not fit) lack operands the grant cannot
      // hold: one loan for them (rule 5), repaid when their run is written.
      const needed = this.#missingOperandBytes();
      this.#operandLoan = await this.context.grant.borrow(needed, this.context.signal);
      this.profile.loans++;
      ids = await this.sliced(this.sortJob());
    }
    if (ids === null) throw noRoom("sort", store.rows * SCRATCH_PER_ROW, "the order of a run");
    // Operands were only needed to produce `ids`; release them and any compare-mode operand loan
    // before staging spill pages so page flushes never overlap a held operand loan.
    if (this.#operandLoan !== null) {
      dropOperands(this.operands, this.charge);
      this.#operandLoan.repay();
      this.#operandLoan = null;
    }
    if (this.spec.keep !== null && this.mode === "keys") {
      if (this.spec.partition === 0) {
        ids = await this.sliced(this.cutJob(ids, this.slice));
        if (this.spec.keep > 0 && ids.length >= this.spec.keep) {
          const id = ids[this.spec.keep - 1] ?? 0;
          let shouldTighten = false;
          if (this.direct) {
            const prev = this.#thresholdWords;
            if (prev === null) shouldTighten = true;
            else {
              const next = this.#wordsOf(id);
              for (let w = 0; w < PREFIX_WORDS; w++) {
                const a = next[w] ?? 0;
                const b = prev[w] ?? 0;
                if (a !== b) {
                  shouldTighten = a < b;
                  break;
                }
              }
            }
          } else if (this.#threshold === null) {
            shouldTighten = true;
          } else {
            const [b, s, e] = keyOf(store, this.keyColumn, id);
            shouldTighten = compareRanges(b, s, e, this.#threshold, 0, this.#threshold.length) < 0;
          }
          if (shouldTighten) {
            const gate = this.#firstThreshold;
            if (gate !== null)
              gate.capture(
                store.chunk(gate.key.column, id >>> store.chunkShift),
                id & store.chunkMask,
              );
            if (this.direct) this.#thresholdWords = this.#wordsOf(id);
            else {
              const [bytes, start, end] = keyOf(store, this.keyColumn, id);
              this.#threshold = bytes.slice(start, end);
              const text = this.#textGate;
              if (text !== null)
                text.capture(
                  store.chunk(text.key.column, id >>> store.chunkShift),
                  id & store.chunkMask,
                );
            }
          }
        }
      } else if (this.runs.length >= this.#spillCutNext) {
        const before = ids.length;
        ids = await this.sliced(this.cutJob(ids, this.slice));
        const dropped = before - ids.length;
        const rejectedSince = this.profile.rejected - this.#spillLastRejected;
        this.#spillLastRejected = this.profile.rejected;
        const totalSeen = before + rejectedSince;
        if ((dropped + rejectedSince) * 4 >= totalSeen) {
          this.#spillCutGap = 2;
          this.#spillCutNext = this.runs.length + 1;
          await this.sliced(this.#setGroupThresholds(ids, this.spec.keep, this.slice));
        } else {
          this.#spillCutNext = this.runs.length + this.#spillCutGap;
          this.#spillCutGap = Math.min(this.#spillCutGap * 2, 16);
        }
      }
    }
    this.#scanStoreDecimalTiers(store);
    const run = new SpilledRun();
    const spillTypes = this.spillTypes;
    const charge = new StagingCharge(this.pool, this.pages, spillTypes.length);
    const staging = new ColumnStore(spillTypes, charge, this.#stagingOptions());
    const columns = this.#spillColumns;
    const header = { run: this.runs.length, partition: 0 };
    const pageBudget = this.#pageHeldBudget();
    let pageHeld = this.#spillPageOverhead;
    const storeHasDynamic = this.#spillVarlenCols.length > 0 || this.#seenWideDecimal;
    const oversizedLimit = Math.max(staging.targetBytes, 64 * 1024);
    // O(1) page-budget guarantee: when no wide decimals are present and the staging chunk's fixed
    // rows plus `varlenCols * targetBytes` already fit `pageBudget`, `ColumnStore.appendFrom`
    // enforces `targetBytes` on every multi-row page so no per-row `storeRowHeld` scan is needed.
    const boundedByTarget =
      !this.#seenWideDecimal &&
      this.#spillPageOverhead +
        staging.chunkRows * this.#spillRowFixedBytes +
        this.#spillVarlenCols.length * staging.targetBytes <=
        pageBudget;
    // Each page is one step. Buffers staged inside a step's room would hold the step, and its
    // loan, until the run ends, and the next page's step could not borrow its own.
    const flush = async () => {
      await this.io.flush(staging, run, header);
      if (this.pool.owes) staging.truncate(0);
      this.pool.settle();
      pageHeld = this.#spillPageOverhead;
    };
    const storeRowHeld = (rowId: number): number => {
      if (!storeHasDynamic) return this.#spillRowFixedBytes;
      const chunk = rowId >>> store.chunkShift;
      const slot = rowId & store.chunkMask;
      let bytes = this.#spillRowFixedBytes;
      for (const sc of this.#spillVarlenCols) {
        const col = columns[sc];
        if (col !== undefined) bytes += varlenBytes(store.chunk(col, chunk), slot);
      }
      if (this.#seenWideDecimal) {
        for (const sc of this.#spillDecimalCols) {
          const col = columns[sc];
          if (col !== undefined) bytes += decimalSpillHeldBytes(store.chunk(col, chunk), slot);
        }
      }
      return bytes;
    };
    try {
      let at = 0;
      while (at < ids.length) {
        this.checkAborted();
        const paced = this.pace();
        if (paced !== null) await paced;
        const maxRows = Math.min(ids.length - at, staging.chunkRows - staging.rows);
        if (boundedByTarget) {
          if (staging.rows === 0 && storeHasDynamic) {
            const row = ids[at] ?? 0;
            const payload = this.#rowPayloadBytes(store, row);
            if (
              payload > oversizedLimit ||
              this.#spillPageOverhead + this.#spillRowFixedBytes + payload > pageBudget
            ) {
              await flush();
              staging.reset(true);
              const source = chunkColumns(store, row >>> store.chunkShift);
              const spillSource = this.#omitSpillKey
                ? columns.map((c) => {
                    const col = source[c];
                    if (!col) throw new Error(`Missing sort spill column ${String(c)}`);
                    return col;
                  })
                : source;
              this.#observeWide(spillSource, row & store.chunkMask);
              await this.#writeRow(run, spillSource, row & store.chunkMask);
              at++;
              continue;
            }
          }
          const added = staging.appendFrom(store, columns, ids, at, maxRows);
          if (added > 0) {
            at += added;
            if (at >= ids.length) break;
            if (added < maxRows || staging.rows >= staging.chunkRows) await flush();
            continue;
          }
          if (staging.rows === 0) {
            staging.truncate(0);
            const need = staging.appendFromNeed(store, columns, ids[at] ?? 0);
            await this.io.need(need + Math.max(need + 64 * 1024, charge.pageBytes(need)));
            if (staging.appendFrom(store, columns, ids, at, 1) === 0)
              throw new MemoryAdmissionError("sort", need, 0, "has no room for a row's spill page");
            at++;
            continue;
          }
          await flush();
          continue;
        }
        const row = ids[at] ?? 0;
        const firstHeld = storeRowHeld(row);
        const firstPayload = this.#seenWideDecimal
          ? this.#rowPayloadBytes(store, row)
          : firstHeld - this.#spillRowFixedBytes;
        if (firstPayload > oversizedLimit || this.#spillPageOverhead + firstHeld > pageBudget) {
          // A wide resident row is already owned: borrow it into the page writer rather than
          // acquiring staging credit and then requesting a second loan for its page.
          await flush();
          staging.reset(true);
          const source = chunkColumns(store, row >>> store.chunkShift);
          const spillSource = this.#omitSpillKey
            ? columns.map((c) => {
                const col = source[c];
                if (!col) throw new Error(`Missing sort spill column ${String(c)}`);
                return col;
              })
            : source;
          this.#observeWide(spillSource, row & store.chunkMask);
          await this.#writeRow(run, spillSource, row & store.chunkMask);
          at++;
          continue;
        }
        if (staging.rows > 0 && pageHeld + firstHeld > pageBudget) {
          await flush();
          continue;
        }
        // Cut the batch to fit both `staging.chunkRows` and the unified page held-byte budget.
        let take = 1;
        let runHeldSum = firstHeld;
        if (!storeHasDynamic) {
          const fit = Math.floor((pageBudget - pageHeld) / this.#spillRowFixedBytes);
          take = Math.max(1, Math.min(maxRows, fit));
          runHeldSum = take * this.#spillRowFixedBytes;
        } else {
          while (take < maxRows) {
            const nextHeld = storeRowHeld(ids[at + take] ?? 0);
            if (pageHeld + runHeldSum + nextHeld > pageBudget) break;
            runHeldSum += nextHeld;
            take++;
          }
        }
        const added = staging.appendFrom(store, columns, ids, at, take);
        if (added > 0) {
          if (added === take) {
            pageHeld += runHeldSum;
          } else {
            for (let j = 0; j < added; j++) pageHeld += storeRowHeld(ids[at + j] ?? 0);
          }
          at += added;
          if (at >= ids.length) break;
          if (added < take || staging.rows >= staging.chunkRows) await flush();
          continue;
        }
        if (staging.rows === 0) {
          // No room for one row: a step for it and its page, and as many more rows as fit there.
          staging.truncate(0);
          const need = staging.appendFromNeed(store, columns, ids[at] ?? 0);
          await this.io.need(need + Math.max(need + 64 * 1024, charge.pageBytes(need)));
          if (staging.appendFrom(store, columns, ids, at, 1) === 0)
            throw new MemoryAdmissionError("sort", need, 0, "has no room for a row's spill page");
          pageHeld += firstHeld;
          at++;
          continue;
        }
        await flush();
      }
      await flush();
      await this.files.seal(run);
    } finally {
      staging.close();
    }
    this.runs.push(run);
    this.profile.runs++;
    this.profile.spilledBytes = this.files.written;
    store.truncate(0);
    dropOperands(this.operands, this.charge);
    // Later rows compare (a run's ranks do not carry over): their operands come as they arrive.
    if (this.mode === "ranks") this.#toCompare();
    // The scratch goes back with the rows: the next run reserves its own.
    if (this.#reserved > 0) this.charge.free(this.#reserved);
    this.#reserved = 0;
    this.#ranks = null;
    if (this.#rankBytes > 0) {
      this.charge.free(this.#rankBytes);
      this.#rankBytes = 0;
    }
    this.pages.shrinkIf(true);
    if (this.#rowStep !== null) {
      this.encoder?.reset();
      this.partEncoder?.reset();
      this.#rowStep.release();
      this.pool.trimStep();
      this.#rowStep.loan.repay();
      this.#rowStep = null;
    }
    if (this.#shrunkChunk) {
      const grantBudget = Math.max(0, this.context.grant.held - this.context.grant.allocated);
      const fullChunk =
        worstStoreChunkBytes(this.storeTypes, this.#defaultChunkRows) +
        this.#defaultChunkRows * SCRATCH_PER_ROW;
      if (grantBudget >= fullChunk) {
        this.store.close();
        this.store = this.#newStore();
        this.#shrunkChunk = false;
      }
    }
  }

  get seenWideDecimal(): boolean {
    return this.#seenWideDecimal;
  }

  get seenDecimal128(): boolean {
    return this.#seenDecimal128;
  }

  get maxSpilledRowPayload(): number {
    return this.#maxSpilledRowPayload;
  }

  get pageOperands(): number {
    return this.#pageOperands;
  }

  #scanStoreDecimalTiers(store: ColumnStore): void {
    if (store.chunkCount === 0) return;
    for (let c = 0; c < this.spec.types.length; c++) {
      if (this.spec.types[c]?.kind !== "decimal") continue;
      const data = store.chunk(c, 0).data;
      if (data.layout !== "decimal") continue;
      if (data.coefficients.repr === "wide") this.#seenWideDecimal = true;
      else if (data.coefficients.repr === "int128") this.#seenDecimal128 = true;
    }
  }

  #observeSpilledPage(
    run: SpilledRun,
    columns: readonly FlatVector[],
    rows: number,
    encoded: number,
    wideBytes: number,
  ): void {
    // Intermediate narrow merges only copy rows already observed when their input runs were written.
    if (!this.#inMergeNarrow) {
      const { maxRowPayload, hasWide, hasInt128 } = measureSpilledPage(columns, rows);
      if (hasWide) this.#seenWideDecimal = true;
      if (hasInt128) this.#seenDecimal128 = true;
      if (maxRowPayload > this.#maxSpilledRowPayload) this.#maxSpilledRowPayload = maxRowPayload;
    }
    const prevEnc = this.#runMaxEncoded.get(run) ?? 0;
    if (encoded > prevEnc) this.#runMaxEncoded.set(run, encoded);
    const prevWide = this.#runMaxWide.get(run) ?? 0;
    if (wideBytes > prevWide) this.#runMaxWide.set(run, wideBytes);
    const held = encoded + wideBytes;
    const prevHeld = this.#runMaxHeld.get(run) ?? 0;
    if (held > prevHeld) this.#runMaxHeld.set(run, held);
    if (rows === 1 && (encoded > 64 * 1024 || held > this.#pageHeldBudget()))
      this.#wideRuns.add(run);
  }

  /**
   * Spill page staging: keeps every staging chunk's fixed footprint `<= 64 KiB` across all column
   * counts (1-64+) and decimal tiers (`#seenDecimal128` / `#seenWideDecimal`), including
   * compare-mode (`#widePageKeys`) sorts. Multi-row byte volume is bounded by `#pageHeldBudget()`.
   */
  #stagingOptions(): { chunkRows: number; targetBytes: number; varlenBytes: number } {
    let varlenCols = 0;
    for (const type of this.spillTypes) {
      if (layoutOf(type) === "varlen") varlenCols++;
    }
    const baseTarget = this.decodes ? 8 * 1024 : 64 * 1024;
    const targetBytes =
      varlenCols <= 1 ? baseTarget : Math.max(4096, Math.floor(baseTarget / varlenCols));
    const varlenBytes =
      varlenCols <= 2
        ? Math.min(4096, targetBytes)
        : Math.max(256, Math.min(4096, Math.floor((32 * 1024) / varlenCols)));
    let chunkRows = this.decodes ? 128 : 512;
    const upgradeDecimals = this.#seenDecimal128 || this.#seenWideDecimal;
    while (
      chunkRows > 1 &&
      worstStoreChunkBytes(this.spillTypes, chunkRows, varlenBytes, upgradeDecimals) >
        BOUNDED_CHUNK_FIXED_BYTES
    ) {
      chunkRows >>>= 1;
    }
    return { chunkRows, targetBytes, varlenBytes };
  }

  /** Writes what is in memory as a run, then merges smallest runs first in balanced passes. */
  async prepareMerge(prepareOutput?: () => number): Promise<number> {
    if (this.store.rows > 0) await this.#spillRun();
    this.encoder?.reset();
    this.partEncoder?.reset();
    this.pool.settle();
    const finalOutputReserve = prepareOutput?.() ?? 0;
    const stageOpts = this.#stagingOptions();
    const upgradeDecimals = this.#seenDecimal128 || this.#seenWideDecimal;
    const stageFixed = worstStoreChunkBytes(
      this.spillTypes,
      stageOpts.chunkRows,
      stageOpts.varlenBytes,
      upgradeDecimals,
    );
    const runEncoded = (run: SpilledRun): number => this.#runMaxEncoded.get(run) ?? runMaxPage(run);
    const runHeld = (run: SpilledRun): number =>
      (this.#runMaxHeld.get(run) ?? runMaxPage(run)) + this.#pageOperands;

    let maxEncoded = 0;
    let maxNarrowHeld = 0;
    let maxNarrowEncoded = 0;
    for (const run of this.runs) {
      const enc = runEncoded(run);
      if (enc > maxEncoded) maxEncoded = enc;
      if (!this.#wideRuns.has(run)) {
        if (enc > maxNarrowEncoded) maxNarrowEncoded = enc;
        const h = runHeld(run);
        if (h > maxNarrowHeld) maxNarrowHeld = h;
      }
    }
    // Exact headroom an intermediate merge pass needs beside open cursors: one staging chunk,
    // one row's payload, and any additional PageWriter buffer growth past what it already holds.
    const oneRowPageBound = Math.max(this.#maxSpilledRowPayload + 4096, maxNarrowEncoded);
    const pageGrowth = Math.max(0, oneRowPageBound - this.pages.retainedBytes);
    const stageReserve = stageFixed + this.#maxSpilledRowPayload + pageGrowth + 4096;

    // Grow the pool from free grant room now that resident rows are on disk so the merge uses
    // the widest fan-in memory allows (avoiding unnecessary passes).
    const growInput = Math.max(
      1,
      this.#wideOutputBytes > 0 ? maxNarrowHeld : maxNarrowHeld || maxEncoded + this.#pageOperands,
    );
    const wantFinal =
      Math.min(MAX_FAN_IN, this.runs.length) * growInput +
      (maxNarrowEncoded || maxEncoded) +
      Math.max(finalOutputReserve, this.runs.length > MAX_FAN_IN ? stageReserve : 0);
    const missing = wantFinal - this.pool.room;
    for (let more = missing; more > 0 && !this.pool.grow(more);) more >>>= 1;

    // Count how many leading (smallest) runs fit in `budget` bytes of pool room (including one
    // transient alignment copy of the largest open page). Returns 0 when not even `minRuns` fit.
    const fitCount = (runs: readonly SpilledRun[], budget: number, minRuns = 2): number => {
      if (runs.length === 0) return 0;
      const neededMin = Math.min(minRuns, runs.length);
      let used = 0;
      let peakEnc = 0;
      let count = 0;
      const limit = Math.min(MAX_FAN_IN, runs.length);
      for (let i = 0; i < limit; i++) {
        const run = runs[i];
        if (run === undefined) break;
        const need = runHeld(run);
        const nextPeak = Math.max(peakEnc, runEncoded(run));
        if (used + need + nextPeak > budget) break;
        used += need;
        peakEnc = nextPeak;
        count++;
      }
      return count >= neededMin ? count : 0;
    };

    const pinTwoWayStep = async (
      runs: readonly SpilledRun[],
      extraReserve: number,
    ): Promise<void> => {
      if (this.#mergeStep !== null) return;
      let top1 = 0;
      let top2 = 0;
      let maxEnc = 0;
      for (const run of runs) {
        const h = runHeld(run);
        const e = runEncoded(run);
        if (e > maxEnc) maxEnc = e;
        if (h >= top1) {
          top2 = top1;
          top1 = h;
        } else if (h > top2) {
          top2 = h;
        }
      }
      const workspace = top1 + top2 + maxEnc + extraReserve + 16 * 1024;
      this.#mergeStep = this.pool.pinStep();
      await this.io.need(workspace);
      this.checkAborted();
    };

    const mergeNarrowBatch = async (inputs: readonly SpilledRun[]): Promise<SpilledRun> => {
      const run = new SpilledRun();
      const charge = new StagingCharge(this.pool, this.pages, this.spillTypes.length);
      const staging = new ColumnStore(this.spillTypes, charge, stageOpts);
      const header = { run: this.runs.length + inputs.length, partition: 0 };
      const pageBudget = this.#pageHeldBudget();
      let pageHeld = this.#spillPageOverhead;
      const hasDynamic = this.#spillVarlenCols.length > 0 || this.#seenWideDecimal;
      const boundedDirect =
        !this.#seenWideDecimal &&
        this.#maxSpilledRowPayload <= Math.max(staging.targetBytes, 64 * 1024) &&
        this.#spillPageOverhead +
          staging.chunkRows * this.#spillRowFixedBytes +
          this.#spillVarlenCols.length * staging.targetBytes <=
          pageBudget;
      this.#inMergeNarrow = true;
      try {
        for await (const part of this.merge(inputs)) {
          if (boundedDirect) {
            await this.io.stage(staging, run, header, part.columns, null, part.from, part.count);
            continue;
          }
          let at = part.from;
          const end = part.from + part.count;
          while (at < end) {
            const firstHeld = hasDynamic
              ? this.#spillRowHeldBytes(part.columns, at)
              : this.#spillRowFixedBytes;
            if (this.#spillPageOverhead + firstHeld > pageBudget) {
              if (staging.rows > 0) {
                await this.io.flush(staging, run, header);
                pageHeld = this.#spillPageOverhead;
              }
              await this.#writeRow(run, part.columns, at);
              at++;
              continue;
            }
            if (staging.rows > 0 && pageHeld + firstHeld > pageBudget) {
              await this.io.flush(staging, run, header);
              pageHeld = this.#spillPageOverhead;
            }
            const roomRows = Math.min(end - at, Math.max(1, staging.chunkRows - staging.rows));
            let take = 1;
            let sumHeld = firstHeld;
            if (!hasDynamic) {
              const fit = Math.floor((pageBudget - pageHeld) / this.#spillRowFixedBytes);
              take = Math.max(1, Math.min(roomRows, fit));
              sumHeld = take * this.#spillRowFixedBytes;
            } else {
              while (take < roomRows) {
                const nextHeld = this.#spillRowHeldBytes(part.columns, at + take);
                if (pageHeld + sumHeld + nextHeld > pageBudget) break;
                sumHeld += nextHeld;
                take++;
              }
            }
            const rowsBefore = staging.rows;
            await this.io.stage(staging, run, header, part.columns, null, at, take);
            if (staging.rows === 0) pageHeld = this.#spillPageOverhead;
            else if (staging.rows === rowsBefore + take) pageHeld += sumHeld;
            else {
              // `stage` flushed midway and kept a trailing suffix: recompute its held bytes.
              pageHeld = this.#spillPageOverhead;
              for (let r = at + take - staging.rows; r < at + take; r++) {
                pageHeld += hasDynamic
                  ? this.#spillRowHeldBytes(part.columns, r)
                  : this.#spillRowFixedBytes;
              }
            }
            at += take;
            if (staging.rows >= staging.chunkRows) {
              await this.io.flush(staging, run, header);
              pageHeld = this.#spillPageOverhead;
            }
          }
        }
        await this.io.flush(staging, run, header);
        await this.files.seal(run);
      } finally {
        this.#inMergeNarrow = false;
        staging.close();
      }
      for (const item of inputs) await this.files.release(item);
      this.profile.mergePasses++;
      return run;
    };

    // Phase 1: merge narrow runs smallest-first using balanced Knuth batching so tiny runs never
    // force a large run (or wide rows) to be rewritten on every pass.
    if (this.#wideOutputBytes === 0) {
      for (;;) {
        sortRunsSmallestFirst(this.runs);
        const finalBudget = Math.max(0, this.pool.room - finalOutputReserve);
        const finalFanIn = fitCount(this.runs, finalBudget, 1);
        if (this.runs.length <= finalFanIn) break;
        const passBudget = Math.max(0, this.pool.room - stageReserve);
        const passFanIn = fitCount(this.runs, passBudget, 2);
        if (passFanIn < 2) {
          // Even two inputs do not fit beside staging/output reserves: pin one complete 2-way
          // workspace step (as the wide merge does) so no second progress loan is ever needed.
          await pinTwoWayStep(this.runs, Math.max(stageReserve, finalOutputReserve));
          while (this.runs.length > 2) {
            sortRunsSmallestFirst(this.runs);
            const inputs = this.runs.splice(0, 2);
            this.runs.push(await mergeNarrowBatch(inputs));
          }
          break;
        }
        const targetFinal = Math.max(2, finalFanIn);
        if (this.runs.length <= targetFinal) {
          // Intermediate passes fit, but the final merge + output reserve does not: pin one
          // workspace step for the remaining <= 2 runs before exiting to the final merge.
          await pinTwoWayStep(this.runs, finalOutputReserve);
          break;
        }
        // Knuth balanced first-pass size so the final merge is a full `targetFinal`-way pass.
        const excess = this.runs.length - targetFinal;
        const rem = passFanIn > 2 ? excess % (passFanIn - 1) : 0;
        const take =
          rem > 0 ? Math.min(this.runs.length, rem + 1) : Math.min(this.runs.length, passFanIn);
        const inputs = this.runs.splice(0, take);
        const merged = await mergeNarrowBatch(inputs);
        this.runs.push(merged);
      }
      // With intermediate passes complete, grant any idle pool/grant slack (up to 1 MiB for
      // single-varlen or 1.5 MiB for multi-varlen, never borrowing) to expand output batches
      // while strictly preserving every byte of `finalCursorHeld + finalOutputReserve`.
      let finalCursorHeld = 0;
      for (const run of this.runs) finalCursorHeld += runHeld(run);
      const wantExtra =
        !this.#seenWideDecimal && !this.spec.heldRow && this.#varlenColumns.length > 0
          ? this.#varlenColumns.length === 1
            ? BATCH_TARGET_BYTES
            : Math.floor(BATCH_TARGET_BYTES * 1.5)
          : 0;
      if (wantExtra > 0 && !this.pool.owes) {
        const curSlack = this.pool.lastingRoom - finalCursorHeld - finalOutputReserve;
        const needMore = wantExtra - Math.max(0, curSlack);
        for (let more = needMore; more > 0 && !this.pool.grow(more);) more >>>= 1;
      }
      this.profile.mergePasses++;
      return Math.max(0, this.pool.lastingRoom - finalCursorHeld - finalOutputReserve);
    }

    // Wide-output mode: first collapse all narrow runs (no wide rows) with full narrow
    // fan-in before pinning the 2-way wide merge workspace.
    const narrow: SpilledRun[] = [];
    const wide: SpilledRun[] = [];
    for (const run of this.runs) {
      if (this.#wideRuns.has(run)) wide.push(run);
      else narrow.push(run);
    }
    if (narrow.length >= 2) {
      this.runs.length = 0;
      for (const run of wide) this.runs.push(run);
      try {
        while (narrow.length > 1) {
          sortRunsSmallestFirst(narrow);
          const passFanIn = fitCount(narrow, Math.max(0, this.pool.room - stageReserve), 2);
          if (passFanIn < 2) break;
          const excess = narrow.length - 1;
          const rem = passFanIn > 2 ? excess % (passFanIn - 1) : 0;
          const take =
            rem > 0 ? Math.min(narrow.length, rem + 1) : Math.min(narrow.length, passFanIn);
          const inputs = narrow.splice(0, take);
          narrow.push(await mergeNarrowBatch(inputs));
        }
      } finally {
        for (const run of narrow) this.runs.push(run);
      }
    }

    // Phase 2: pin the 2-way wide merge workspace and merge smallest pairs first.
    let page = 0;
    for (const run of this.runs) page = Math.max(page, runHeld(run) - this.#pageOperands);
    if (this.#mergeStep === null) {
      this.#mergeStep = this.pool.pinStep();
      // Two input pages plus the larger of a spill page or one output row. No later buffer
      // asks for more credit while either cursor holds the step. Normal pages keep their path.
      await this.io.need(
        sortMergeWorkspaceBytes(
          page,
          this.#wideOutputBytes,
          SORT_ROW_VIEW_BYTES * this.spillTypes.length,
          this.#pageOperands,
          this.spec.heldRow ? this.#pageKeyBytes : undefined,
        ),
      );
      this.checkAborted();
    }
    while (this.runs.length > 2) {
      sortRunsSmallestFirst(this.runs);
      const inputs = this.runs.splice(0, 2);
      const run = new SpilledRun();
      const staging = new ColumnStore(this.spillTypes, this.pool, stageOpts);
      const header = { run: this.runs.length + 2, partition: 0 };
      try {
        for await (const part of this.merge(inputs)) {
          for (let row = part.from; row < part.from + part.count; row++) {
            const paced = this.pace();
            if (paced !== null) await paced;
            this.checkAborted();
            await this.#writeRow(run, part.columns, row);
          }
        }
        await this.io.flush(staging, run, header);
        await this.files.seal(run);
      } finally {
        staging.close();
      }
      for (const item of inputs) await this.files.release(item);
      this.runs.push(run);
      this.profile.mergePasses++;
    }
    this.profile.mergePasses++;
    return 0;
  }

  /** k-way merge of runs (bounded fan-in): ranges of one input's page, in order. */
  async *merge(
    runs: readonly SpilledRun[] = this.runs,
  ): AsyncGenerator<Extract<Range, { kind: "page" }>> {
    const types = this.spillTypes;
    const cursors: Cursor[] = [];
    try {
      for (const run of runs) {
        const paced = this.pace();
        if (paced !== null) await paced;
        this.checkAborted();
        const cursor: Cursor = {
          run,
          page: -1,
          held: null,
          columns: [],
          operands: emptyOperands(this.spec.types, this.spec.keys),
          rows: 0,
          pos: 0,
        };
        cursors.push(cursor);
        this.#activeCursors?.add(cursor);
        if (!(await this.#nextPage(cursor, types))) {
          cursors.pop();
          this.#activeCursors?.delete(cursor);
        }
      }
      const heap = cursors.slice();
      const less = (a: Cursor, b: Cursor) => this.#compareCursors(a, a.pos, b, b.pos) < 0;
      const sift = (start: number) => {
        let i = start;
        for (;;) {
          const l = 2 * i + 1;
          const r = l + 1;
          let m = i;
          if (l < heap.length && less(cursorAt(heap, l), cursorAt(heap, m))) m = l;
          if (r < heap.length && less(cursorAt(heap, r), cursorAt(heap, m))) m = r;
          if (m === i) return;
          const t = cursorAt(heap, i);
          heap[i] = cursorAt(heap, m);
          heap[m] = t;
          i = m;
        }
      };
      if (this.#stepCompare) await this.#primeMergeStep(heap);
      for (let i = (heap.length >> 1) - 1; i >= 0; i--) sift(i);
      while (heap.length > 0) {
        this.checkAborted();
        const top = cursorAt(heap, 0);
        // The rows of this input that stay ahead of the best other input go out as one range.
        let next: Cursor | null = null;
        if (heap.length === 2) next = cursorAt(heap, 1);
        else if (heap.length > 2)
          next = less(cursorAt(heap, 1), cursorAt(heap, 2)) ? cursorAt(heap, 1) : cursorAt(heap, 2);
        let end = top.pos + 1;
        if (next === null) end = top.rows;
        else while (end < top.rows && this.#compareCursors(top, end, next, next.pos) <= 0) end++;
        this.context.semanticStep?.release(this);
        yield {
          kind: "page",
          columns: top.columns,
          operands: top.operands,
          from: top.pos,
          count: end - top.pos,
        };
        top.pos = end;
        // The consumer's work counts toward the slice too: a task yield once it is due.
        const paced = this.pace();
        if (paced !== null) await paced;
        if (top.pos >= top.rows && !(await this.#nextPage(top, types))) {
          const last = heap.pop();
          if (last !== undefined && last !== top) heap[0] = last;
        }
        if (this.#stepCompare) await this.#primeMergeStep(heap);
        if (heap.length > 0) sift(0);
      }
    } finally {
      this.context.semanticStep?.release(this);
      for (const cursor of cursors) {
        this.#releaseCursor(cursor);
        this.#activeCursors?.delete(cursor);
      }
    }
  }

  #releaseCursor(cursor: Cursor): void {
    cursor.columns = [];
    if (cursor.held !== null) this.io.releasePage(cursor.held);
    cursor.held = null;
    dropOperands(cursor.operands, this.pool);
  }

  /**
   * Moves a cursor to its run's next non-empty page: read, decoded into views, and (compare
   * mode) its operands decoded once. When the operands do not fit, the page goes back and the
   * page, its copies and its operands are made room for as one step before it is read again.
   */
  async #nextPage(cursor: Cursor, types: readonly PhysicalType[]): Promise<boolean> {
    let retried = false;
    for (;;) {
      this.#releaseCursor(cursor);
      cursor.page++;
      if (cursor.page >= cursor.run.pages.length) return false;
      const held = await this.io.readPage(cursor.run, cursor.page);
      cursor.held = held;
      const decoded = await this.io.decode(held, types);
      cursor.columns = decoded.columns;
      cursor.rows = decoded.rows;
      cursor.pos = 0;
      if (cursor.rows === 0) continue;
      if (this.context.semanticStep && (this.context.grant.loaned > 0 || this.pool.owes))
        this.#useSemanticStep();
      if (this.mode === "keys" || !this.decodes || this.#stepCompare) return true;
      const { types: values, keys } = this.spec;
      const needed = decodeOperands(
        values,
        keys,
        decoded.columns,
        0,
        decoded.rows,
        this.pool,
        cursor.operands,
      );
      if (needed === 0) return true;
      if (this.context.semanticStep) {
        this.#useSemanticStep();
        return true;
      }
      if (retried) throw noRoom("sort", needed, "a page's sort keys");
      retried = true;
      const step = held.charged + needed;
      this.#releaseCursor(cursor);
      cursor.page--;
      await this.io.need(step);
    }
  }

  #compareCursors(a: Cursor, i: number, b: Cursor, j: number): number {
    if (this.mode !== "keys") {
      if (this.#stepCompare)
        return this.#semanticStep().compare(
          this,
          this.spec.types,
          this.spec.keys,
          a.columns,
          i,
          b.columns,
          j,
        );
      return compareRows(
        this.spec.types,
        this.spec.keys,
        a.columns,
        i,
        b.columns,
        j,
        a.operands,
        b.operands,
      );
    }
    const prefixCol = this.spillPrefixColumn;
    for (let w = 0; w < PREFIX_WORDS; w++) {
      const x = int32At(a.columns[prefixCol + w], i) >>> 0;
      const y = int32At(b.columns[prefixCol + w], j) >>> 0;
      if (x !== y) return x < y ? -1 : 1;
    }
    if (this.direct) return 0;
    if (this.#omitSpillKey) {
      return compareRows(this.spec.types, this.spec.keys, a.columns, i, b.columns, j);
    }
    const ka = varlenOf(a.columns[this.keyColumn]);
    const kb = varlenOf(b.columns[this.keyColumn]);
    return compareRanges(
      ka.bytes,
      ka.offsets[i] ?? 0,
      ka.offsets[i + 1] ?? 0,
      kb.bytes,
      kb.offsets[j] ?? 0,
      kb.offsets[j + 1] ?? 0,
    );
  }

  /** Pre-finish runs are chronological and stable within equal keys; resident input follows. */
  checkpoint(): Promise<RecordCheckpoint> {
    if (this.#closed || this.#checkpointWork)
      return Promise.reject(new Error("Sort checkpoint is not at an input boundary"));
    const work = (async () => {
      const checkpointIO = new SpillIo(
        this.pool,
        this.files,
        this.pages,
        this.context,
        () => this.checkAborted(),
        () => this.pace(),
      );
      const records = new RecordCheckpoint(checkpointIO, this.context.spill, this.spec.types);
      try {
        for (const run of this.runs)
          for (let at = 0; at < run.pages.length; at++) {
            this.checkAborted();
            const ref = run.pages[at];
            if (!ref) throw new Error("Missing sort checkpoint page");
            await this.io.need(6 * ref.length + 64 * 1024);
            const page = await this.io.readPage(run, at);
            try {
              const decoded = await this.io.decode(page, this.spillTypes);
              await records.write(decoded.columns, 0, decoded.rows);
            } finally {
              this.io.releasePage(page);
            }
          }
        for (let at = 0; at < this.store.chunkCount; at++) {
          this.checkAborted();
          const columns = this.spec.types.map((_, c) => this.store.chunk(c, at));
          // A key-only window may have no payload columns. Its rows still exist.
          const rows = Math.min(this.store.chunkRows, this.store.rows - at * this.store.chunkRows);
          await records.write(columns, 0, rows);
        }
        await records.seal();
        this.checkAborted();
        return records;
      } catch (error) {
        await records.close().catch(() => undefined);
        throw error;
      }
    })();
    const settled = work.then(
      () => undefined,
      () => undefined,
    );
    this.#checkpointWork = settled;
    void settled.then(() => {
      if (this.#checkpointWork === settled) this.#checkpointWork = null;
    });
    return work;
  }

  /** Mark cancellation before draining asynchronous borrowers; do not free their buffers. */
  cancel(reason: unknown): void {
    if (this.#aborted === undefined) this.#aborted = reason ?? new Error("Aborted");
  }

  abort(reason: unknown): void {
    this.cancel(reason);
    this.close();
  }

  close(): void {
    if (this.#checkpointWork) {
      this.#checkpointClose ??= this.#checkpointWork.then(() => this.close());
      void this.#checkpointClose.catch(() => undefined);
      return;
    }
    if (this.#closed) return;
    this.#closed = true;
    this.context.semanticStep?.release(this);
    this.store.close();
    this.encoder?.close(this.pool);
    this.directEncoder?.close(this.pool);
    this.#groups?.close();
    if (this.#textGate !== null) {
      this.#textGate.close();
      this.charge.free(TextFirstGate.SCRATCH_BYTES);
    }
    if (this.#thresholdBytes > 0) this.charge.free(this.#thresholdBytes);
    this.#thresholdBytes = 0;
    if (this.#partDictBytes > 0) {
      this.charge.free(this.#partDictBytes);
      this.#partDictBytes = 0;
    }
    this.#partDictMap = null;
    this.#partDict = null;
    this.#partDictVersion = -1;
    this.#partDictNull = -1;
    this.#groupThresholds = [];
    this.#groupFirstThresholds = [];
    this.partEncoder?.close(this.pool);
    for (const set of this.#sets) set?.close();
    if (this.#reserved > 0) this.charge.free(this.#reserved);
    if (this.#rankBytes > 0) this.charge.free(this.#rankBytes);
    dropOperands(this.operands, this.charge);
    this.#releaseCompaction();
    this.charge.free(SORTER_SCRATCH_BYTES);
    this.#operandLoan?.repay();
    this.#operandLoan = null;
    this.#reserved = 0;
    this.#rankBytes = 0;
    this.#ranks = null;
    this.pages.close();
    this.#mergeStep?.();
    this.#mergeStep = null;
    this.profile.peakHeldBytes = this.charge.peak;
    this.profile.loans += this.pool.loans;
    this.pool.close();
    if (!this.#scratchReleased) {
      this.#scratchReleased = true;
      if (SORTER_SCRATCH_POOL.length < MAX_SORTER_SCRATCH_POOL) {
        SORTER_SCRATCH_POOL.push(this.#scratchBuf);
      }
    }
    this.#rowStep?.release();
    this.#rowStep?.loan.repay();
    this.#rowStep = null;
    this.profile.spilledBytes = this.#files?.written ?? 0;
    this.#files?.closeAll().catch(() => undefined);
    this.context.grant.close();
  }

  /** Settles when the sort's spill files are closed (rejects with the first close failure). */
  get closed(): Promise<void> {
    return (
      this.#checkpointClose?.then(async () => {
        await this.#files?.closed;
      }) ??
      this.#files?.closed ??
      Promise.resolve()
    );
  }
}

function cursorAt(heap: readonly Cursor[], i: number): Cursor {
  const cursor = heap[i];
  if (cursor === undefined) throw new RangeError("No such merge input");
  return cursor;
}

function partLengthVector(values: Int32Array, n: number): FlatVector {
  return { form: "flat", type: INT, length: n, validity: null, data: { layout: "i32", values } };
}

function chunkColumns(store: ColumnStore, k: number): FlatVector[] {
  return store.types.map((_, c) => store.chunk(c, k));
}

function keyOf(store: ColumnStore, column: number, id: number): [Uint8Array, number, number] {
  const data = store.chunk(column, id >>> store.chunkShift).data as {
    bytes: Uint8Array;
    offsets: Int32Array;
  };
  const slot = id & store.chunkMask;
  return [data.bytes, data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0];
}

function valueAt32(store: ColumnStore, column: number, id: number): number {
  return (
    (store.chunk(column, id >>> store.chunkShift).data as { values: Int32Array }).values[
      id & store.chunkMask
    ] ?? 0
  );
}

function int32At(vector: Vector | undefined, row: number): number {
  return (
    ((vector as FlatVector | undefined)?.data as { values: Int32Array } | undefined)?.values[row] ??
    0
  );
}

function varlenOf(vector: Vector | undefined): { bytes: Uint8Array; offsets: Int32Array } {
  return (vector as FlatVector).data as { bytes: Uint8Array; offsets: Int32Array };
}

/** Bytes of row `row`'s value in a varlen vector (0 for null or fixed-width vectors). */
function varlenBytes(vector: Vector, row: number): number {
  const flat =
    vector.form === "flat" ? vector : vector.form === "constant" ? vector.value : vector.dictionary;
  if (flat.data.layout !== "varlen") return 0;
  const slot =
    vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] ?? 0);
  return (flat.data.offsets[slot + 1] ?? 0) - (flat.data.offsets[slot] ?? 0);
}

/** Wide-tier BigInt bytes of row `row`'s value in a decimal vector (0 for 64/128-bit or null). */
function decimalRowBytes(vector: Vector, row: number): number {
  const flat =
    vector.form === "flat" ? vector : vector.form === "constant" ? vector.value : vector.dictionary;
  if (flat.data.layout !== "decimal" || flat.data.coefficients.repr !== "wide") return 0;
  const validity = vector.form === "constant" ? vector.value.validity : vector.validity;
  if (!validAt(validity, vector.form === "constant" ? 0 : row)) return 0;
  const slot =
    vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] ?? 0);
  return bigintBytes(flat.data.coefficients.values[slot] ?? 0n);
}

/**
 * Upper bound on the encoded + decoded wide-decimal bytes of row `row` in a decimal vector
 * (includes the 24-byte decoded `0n` slot charged for NULLs in `TIER_WIDE` pages).
 */
function decimalSpillHeldBytes(vector: Vector, row: number): number {
  const flat =
    vector.form === "flat" ? vector : vector.form === "constant" ? vector.value : vector.dictionary;
  if (flat.data.layout !== "decimal" || flat.data.coefficients.repr !== "wide") return 0;
  const validity = vector.form === "constant" ? vector.value.validity : vector.validity;
  if (!validAt(validity, vector.form === "constant" ? 0 : row)) return 32;
  const slot =
    vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] ?? 0);
  return 2 * bigintBytes(flat.data.coefficients.values[slot] ?? 0n) + 16;
}

/**
 * How many of rows `from … from + count` (by `ids`) fit `ARRIVAL_BYTES` of varlen values, at
 * least one: `count` without a scan when the batch has no varlen columns.
 */
function partRows(
  columns: readonly Vector[],
  varlenColumns: readonly number[],
  ids: Uint16Array | null,
  from: number,
  count: number,
): number {
  if (varlenColumns.length === 0) return count;
  let bytes = 0;
  for (let k = 0; k < count; k++) {
    const row = ids === null ? from + k : (ids[from + k] ?? 0);
    for (const v of varlenColumns) {
      const vector = columns[v];
      if (vector !== undefined) bytes += varlenBytes(vector, row);
    }
    if (bytes > ARRIVAL_BYTES) return Math.max(1, k);
  }
  return count;
}

/** UTF-8 bytes of a text row, or null. */
function textAt(
  vector: Vector,
  row: number,
): { bytes: Uint8Array; start: number; end: number } | null {
  const valid = (v: Uint32Array | null, r: number) =>
    v === null || ((v[r >>> 5] ?? 0) & (1 << (r & 31))) !== 0;
  let flat: FlatVector;
  let slot: number;
  if (vector.form === "flat") {
    if (!valid(vector.validity, row)) return null;
    flat = vector;
    slot = row;
  } else if (vector.form === "constant") {
    if (!valid(vector.value.validity, 0)) return null;
    flat = vector.value;
    slot = 0;
  } else {
    if (!valid(vector.validity, row)) return null;
    flat = vector.dictionary;
    slot = vector.codes[row] ?? 0;
  }
  const data = flat.data as { bytes: Uint8Array; offsets: Int32Array };
  return { bytes: data.bytes, start: data.offsets[slot] ?? 0, end: data.offsets[slot + 1] ?? 0 };
}

// --- emission -------------------------------------------------------------------------------

/**
 * Pushes output batches to a downstream: rows are copied into one reusable output chunk (the
 * payload columns, plus a row-number column for group top-k) and pushed when it fills.
 */
class Emitter {
  out: ColumnStore;
  readonly rowNumbers: Float64Array | null;
  #rowNumber: FlatVector | null;
  #outputBaseBudget = 0;
  #outputBaseMaxRetained = 0;
  #outputPayloadBudget = 0;
  #outputMaxRetained = 0;
  #outputPayloadBytes = 0;
  rowsOut = 0;
  constructor(
    readonly sorter: Sorter,
    readonly downstream: Operator,
    withRowNumber: boolean,
  ) {
    let outOptions: { targetBytes: number; chunkRows?: number; varlenBytes?: number } = {
      targetBytes: BATCH_TARGET_BYTES,
    };
    if (sorter.context.chunkRows !== undefined) {
      outOptions = { targetBytes: BATCH_TARGET_BYTES, chunkRows: sorter.context.chunkRows };
    } else if (
      sorter.spec.keep !== null &&
      sorter.spec.keep > 0 &&
      sorter.spec.keep < BATCH_ROWS &&
      sorter.spec.partition === 0
    ) {
      // Size the output store from the statically known keep bound (LIMIT + OFFSET), never from
      // `sorter.store.rows` which is still 0 when `Emitter` is constructed before input arrives.
      let chunkRows = 16;
      while (chunkRows < sorter.spec.keep && chunkRows < BATCH_ROWS) chunkRows <<= 1;
      outOptions = {
        targetBytes: BATCH_TARGET_BYTES,
        chunkRows,
        varlenBytes: chunkRows <= 64 ? 256 : chunkRows <= 512 ? 2048 : 16_384,
      };
    }
    this.out = new ColumnStore(sorter.spec.types, sorter.pool, outOptions);
    this.rowNumbers = withRowNumber ? new Float64Array(BATCH_ROWS) : null;
    this.#rowNumber =
      this.rowNumbers === null
        ? null
        : {
            form: "flat",
            type: BIGINT,
            length: 0,
            validity: null,
            data: { layout: "int64", values: { repr: "safe", values: this.rowNumbers } },
          };
  }

  /**
   * Sizes the output chunk for an external merge (keeping wide-decimal output chunks bounded so
   * they leave room for open merge cursors) and returns the exact headroom `prepareMerge` must
   * preserve for output rows and any held boundary row.
   */
  prepareMergedOutput(): number {
    const sorter = this.sorter;
    const upgradeDecimals = sorter.seenDecimal128 || sorter.seenWideDecimal;
    let varlenCols = 0;
    for (const type of sorter.spec.types) if (layoutOf(type) === "varlen") varlenCols++;
    const defaultVarlen = Math.min(16 * 1024, this.out.chunkRows * 32);
    let outVarlen =
      varlenCols <= 2
        ? defaultVarlen
        : Math.min(defaultVarlen, Math.max(256, Math.floor((32 * 1024) / varlenCols)));
    const outFixedBudget =
      sorter.seenWideDecimal ||
      sorter.spec.heldRow ||
      sorter.maxSpilledRowPayload > SPILL_PAGE_HELD_BUDGET
        ? BOUNDED_CHUNK_FIXED_BYTES
        : 4 * BOUNDED_CHUNK_FIXED_BYTES;
    if (this.out.rows === 0 && sorter.context.chunkRows === undefined) {
      let chunkRows = this.out.chunkRows;
      while (
        chunkRows > 1 &&
        worstStoreChunkBytes(sorter.spec.types, chunkRows, outVarlen, upgradeDecimals) >
          outFixedBudget
      ) {
        chunkRows >>>= 1;
        outVarlen = Math.min(outVarlen, Math.max(256, chunkRows * 32));
      }
      if (chunkRows < this.out.chunkRows || outVarlen < defaultVarlen) {
        this.out.close();
        this.out = new ColumnStore(sorter.spec.types, sorter.pool, {
          targetBytes: BATCH_TARGET_BYTES,
          chunkRows,
          varlenBytes: outVarlen,
        });
      }
    }
    const outputFixed = worstStoreChunkBytes(
      sorter.spec.types,
      this.out.chunkRows,
      outVarlen,
      upgradeDecimals,
    );
    const hasDynamic = sorter.seenWideDecimal || sorter.maxSpilledRowPayload > 0;
    const basePayload = hasDynamic ? Math.max(64 * 1024, sorter.maxSpilledRowPayload) : 0;
    // Varlen buffers double up to 2x live bytes across `varlenCols` (plus initial growth up to
    // `varlenCols * outVarlen <= 32 KiB`). Reserve that full envelope for narrow rows so output
    // growth never steals room from open merge cursors.
    const reservePayload =
      basePayload === 0
        ? 0
        : sorter.seenWideDecimal || sorter.maxSpilledRowPayload > SPILL_PAGE_HELD_BUDGET
          ? basePayload
          : basePayload * 2 + (varlenCols > 0 ? Math.min(32 * 1024, varlenCols * outVarlen) : 0);
    this.#outputBaseBudget = basePayload;
    this.#outputBaseMaxRetained = outputFixed + reservePayload;
    this.#outputPayloadBudget = basePayload;
    this.#outputMaxRetained = outputFixed + reservePayload;
    this.#outputPayloadBytes = 0;
    const held = sorter.spec.heldRow
      ? worstStoreChunkBytes(sorter.spillTypes, 1, 64, upgradeDecimals) +
        sorter.maxSpilledRowPayload +
        sorter.pageOperands
      : 0;
    return outputFixed + reservePayload + held;
  }

  /** Expands live output payload budget using verified lasting pool slack above cursor + reserve. */
  setMergedSlack(slack: number): void {
    if (this.#outputBaseBudget === 0 || this.sorter.seenWideDecimal || slack <= 0) return;
    // A single varlen column hits `BATCH_TARGET_BYTES` (exact power of 2) with 1x allocation;
    // multiple varlen columns may double up to 2x live bytes.
    const factor =
      this.sorter.spec.types.filter((t) => layoutOf(t) === "varlen").length <= 1 ? 1 : 2;
    const extraLive = Math.min(
      Math.max(0, BATCH_TARGET_BYTES - this.#outputBaseBudget),
      Math.floor(slack / factor),
    );
    if (extraLive <= 0) return;
    this.#outputPayloadBudget = this.#outputBaseBudget + extraLive;
    this.#outputMaxRetained = this.#outputBaseMaxRetained + extraLive * factor;
  }

  get payload(): readonly number[] {
    return this.sorter.spec.types.map((_, c) => c);
  }

  /** Copies rows in; returns how many it took (fewer when the chunk is full: flush first). */
  take(range: Range, from: number, count: number, rowNumber: number, step: 0 | 1 = 1): number {
    const before = this.out.rows;
    const room = this.out.chunkRows - before;
    let n = Math.min(room, count);
    if (n <= 0) return 0;
    let addedPayload = 0;
    if (range.kind === "page" && this.#outputPayloadBudget > 0) {
      const fastTotal = this.sorter.rangeDynamicPayloadBytes(range.columns, from, n);
      if (fastTotal >= 0 && this.#outputPayloadBytes + fastTotal <= this.#outputPayloadBudget) {
        addedPayload = fastTotal;
      } else {
        let fit = 0;
        while (fit < n) {
          const rowDyn = this.sorter.rowDynamicPayloadBytes(range.columns, from + fit);
          if (
            fit > 0 &&
            this.#outputPayloadBytes + addedPayload + rowDyn > this.#outputPayloadBudget
          )
            break;
          if (
            before > 0 &&
            fit === 0 &&
            this.#outputPayloadBytes + rowDyn > this.#outputPayloadBudget
          )
            return 0;
          addedPayload += rowDyn;
          fit++;
        }
        n = fit;
      }
    }
    const taken =
      range.kind === "store"
        ? this.out.appendFrom(this.sorter.store, this.payload, range.ids, from, n)
        : this.out.append(
            range.columns.length === this.sorter.width
              ? range.columns
              : range.columns.slice(0, this.sorter.width),
            null,
            from,
            n,
          );
    if (range.kind === "page" && this.#outputPayloadBudget > 0 && taken > 0) {
      if (taken === n) {
        this.#outputPayloadBytes += addedPayload;
      } else {
        const fastTaken = this.sorter.rangeDynamicPayloadBytes(range.columns, from, taken);
        if (fastTaken >= 0) {
          this.#outputPayloadBytes += fastTaken;
        } else {
          for (let i = 0; i < taken; i++)
            this.#outputPayloadBytes += this.sorter.rowDynamicPayloadBytes(range.columns, from + i);
        }
      }
    }
    if (this.rowNumbers !== null)
      for (let i = 0; i < taken; i++) this.rowNumbers[before + i] = rowNumber + i * step;
    return taken;
  }

  get full(): boolean {
    return (
      this.out.rows >= this.out.chunkRows ||
      (this.#outputPayloadBudget > 0 &&
        this.out.rows > 0 &&
        this.#outputPayloadBytes >= this.#outputPayloadBudget)
    );
  }

  /** Pushes the chunk; a Promise when the downstream blocks. */
  flush(): MaybePromise<void> {
    const rows = this.out.rows;
    if (rows === 0) return;
    const columns: Vector[] = this.out.vectors();
    if (this.#rowNumber !== null) {
      this.#rowNumber.length = rows;
      columns.push(this.#rowNumber);
    }
    this.rowsOut += rows;
    const result = this.downstream.push({ length: rows, columns, selection: null });
    const done = () => {
      this.#outputPayloadBytes = 0;
      this.out.reset(
        this.sorter.pool.owes ||
          (this.#outputMaxRetained > 0 && this.out.retainedBytes > this.#outputMaxRetained),
      );
      this.sorter.pool.settle();
    };
    if (result === "blocked")
      return this.downstream.ready().then(() => {
        done();
        // A resumption after backpressure: the query may have been cancelled meanwhile.
        this.sorter.checkAborted();
      });
    done();
  }

  close(): void {
    this.#outputPayloadBytes = 0;
    this.out.close();
  }
}

/** Bytes the emitter's chunk needs for row `from + done` of a range (one oversized row). */
function rowNeed(emitter: Emitter, range: Range, at: number): number {
  return range.kind === "store"
    ? emitter.out.appendFromNeed(emitter.sorter.store, emitter.payload, range.ids[at] ?? 0)
    : emitter.out.appendNeed(range.columns.slice(0, emitter.sorter.width), at);
}

/**
 * Emits rows `from … from + count` of a range as a sliced job: flushes as the chunk fills
 * (blocking on the downstream when it blocks, yielding when the slice is due); one oversized
 * row makes room for itself first.
 */
function* emitJob(
  emitter: Emitter,
  range: Range,
  from: number,
  count: number,
  rowNumber: number,
  slice: Slice,
  rankStep: 0 | 1 = 1,
): SlicedJob<void> {
  const step = new RowStep(emitter.sorter.io, "sort", "an output row");
  let done = 0;
  while (done < count) {
    const most = step.held ? 1 : count - done;
    const added = emitter.take(range, from + done, most, rowNumber + done * rankStep, rankStep);
    done += added;
    if (added > 0) step.end();
    if (done >= count && !emitter.full) return;
    if (emitter.out.rows === 0) {
      emitter.out.reset(true);
      yield step.ask(rowNeed(emitter, range, from + done));
      continue;
    }
    const flushed = emitter.flush();
    if (isPromise(flushed)) yield flushed;
    else if (slice.due()) yield;
  }
}

/** `emitJob` from async code (merge output): a task yield whenever its slice is due. */
async function emitRange(
  emitter: Emitter,
  range: Range,
  from: number,
  count: number,
  rowNumber: number,
  rankStep: 0 | 1 = 1,
): Promise<void> {
  const done = runSliced(
    emitJob(emitter, range, from, count, rowNumber, emitter.sorter.slice, rankStep),
    emitter.sorter.slice,
    () => {
      emitter.sorter.checkAborted();
    },
  );
  if (isPromise(done)) await done;
  if (emitter.sorter.wide) {
    const flushed = emitter.flush();
    if (isPromise(flushed)) await flushed;
  }
}

/** Host surface needed by `HeldRow` (satisfied by `Sorter`). */
interface HeldRowHost {
  readonly spillTypes: readonly PhysicalType[];
  readonly pool: Pool;
  readonly spec: { readonly types: readonly PhysicalType[]; readonly keys: readonly SortColumn[] };
  readonly mode: "keys" | "ranks" | "compare";
  readonly decodes: boolean;
  readonly io: { need(bytes: number): Promise<void> };
}

/**
 * One row held past its page (WITH TIES' last row, a group's first row), with its operands in
 * compare mode; both charged to the pool.
 */
export class HeldRow {
  readonly store: ColumnStore;
  readonly operands: Operands;
  constructor(readonly sorter: HeldRowHost) {
    this.store = new ColumnStore(sorter.spillTypes, sorter.pool, {
      chunkRows: 1,
      varlenBytes: 64,
      targetBytes: BATCH_TARGET_BYTES,
    });
    this.operands = emptyOperands(sorter.spec.types, sorter.spec.keys);
  }

  get empty(): boolean {
    return this.store.rows === 0;
  }

  get vectors(): readonly Vector[] {
    return this.store.vectors();
  }

  /** Synchronous fast path for `hold`: stores row without async loan when room already exists. */
  holdSync(columns: readonly Vector[], row: number): boolean {
    return this.#tryHold(columns, row, false);
  }

  /** Holds row `row` of `columns` in place of the last one; room is made for it when refused. */
  async hold(columns: readonly Vector[], row: number): Promise<void> {
    if (this.#tryHold(columns, row, false)) return;
    const sorter = this.sorter;
    const { types, keys } = sorter.spec;
    const operands =
      sorter.mode !== "keys" && sorter.decodes
        ? operandBytes(types, keys, columns, row, row + 1)
        : 0;
    await sorter.io.need(this.store.appendNeed(columns, row) + operands);
    if (!this.#tryHold(columns, row, true))
      throw noRoom("sort", this.store.appendNeed(columns, row), "a held row");
  }

  /** Stores the row if there is room for all of it; else holds nothing. */
  #tryHold(columns: readonly Vector[], row: number, shrink: boolean): boolean {
    const sorter = this.sorter;
    const { types, keys } = sorter.spec;
    const decodes = sorter.mode !== "keys" && sorter.decodes;
    // Pin the prepaid step across all columns so freeing column 0's old buffer when growing
    // cannot settle the step before later columns allocate.
    const held = sorter.pool.withStep(() => {
      // A big buffer left by an earlier value goes now when the pool owes: kept, it would fill
      // the step this row needs.
      this.#drop(shrink || sorter.pool.owes);
      const stored = this.store.append(columns, null, row, 1) === 1;
      return (
        stored &&
        (!decodes ||
          decodeOperands(types, keys, columns, row, row + 1, sorter.pool, this.operands) === 0)
      );
    });
    // Room given up here would go to another query before `need` asks for it.
    if (!held) this.#drop();
    return held;
  }

  #drop(shrink = this.sorter.pool.owes): void {
    this.store.reset(shrink);
    dropOperands(this.operands, this.sorter.pool);
  }

  close(): void {
    this.store.close();
    dropOperands(this.operands, this.sorter.pool);
  }
}

// --- operators ------------------------------------------------------------------------------

/** ORDER BY [LIMIT / OFFSET / WITH TIES] (see the module comment). */
class GeneralSortOperator implements Operator {
  async checkpoint(): Promise<RecordCheckpoint> {
    if (this.#done || this.#finishing) throw new Error("Sort evaluation has begun");
    await this.#working;
    await this.#reclaiming;
    return this.#sorter.checkpoint();
  }

  readonly spec: SortSpec;
  readonly #sorter: Sorter;
  readonly #emitter: Emitter;
  #pending: Promise<void> | null = null;
  #done = false;
  #working: Promise<void> | null = null;
  #reclaiming: Promise<void> | null = null;
  #finishing = false;
  #draining: Promise<void> | null = null;

  constructor(spec: SortSpec, context: SortContext, downstream: Operator) {
    if (context.semanticStep && (spec.limit !== null || spec.offset !== 0 || spec.withTies))
      throw new Error("Shared semantic workspace requires an unbounded internal JSON sort");
    this.spec = spec;
    const keep = spec.limit === null ? null : spec.offset + spec.limit;
    this.#sorter = new Sorter(
      {
        types: spec.types,
        keys: spec.keys,
        partition: 0,
        keep,
        withTies: spec.withTies,
        heldRow: spec.withTies,
      },
      context,
    );
    this.#emitter = new Emitter(this.#sorter, downstream, false);
    context.grant.onReclaimRequest(() => this.reclaim());
  }

  /** Serialize a cooperative spill with push/finish and retain borrowed batches until it ends. */
  reclaim(): void | Promise<void> {
    if (this.#done || this.#finishing) return;
    if (this.#reclaiming !== null) return this.#reclaiming;
    const run = async () => {
      if (this.#working !== null) await this.#working;
      if (!this.#done && !this.#finishing) await this.#sorter.reclaim();
    };
    const pending = run().then(
      () => {
        this.#reclaiming = null;
      },
      (error: unknown) => {
        this.#reclaiming = null;
        // Cancelled by its signal or aborted by its owner (a phase handoff, a pipeline error):
        // that abort frees this sort's memory. Its reason belongs to its own statement and
        // never answers another statement's request for room.
        const cancelled = this.#done || this.#sorter.context.signal?.aborted === true;
        this.abort(error);
        if (!cancelled) throw error;
      },
    );
    this.#reclaiming = pending;
    return pending;
  }

  get profile(): SortProfile {
    const profile = this.#sorter.profile;
    profile.rowsOut = this.#emitter.rowsOut;
    profile.peakHeldBytes = Math.max(profile.peakHeldBytes, this.#sorter.charge.peak);
    profile.spilledBytes = this.#sorter.files.written;
    return profile;
  }

  get closed(): Promise<void> {
    return this.#draining ?? this.#sorter.closed;
  }

  get topNScanGate(): TopNScanGate | null {
    return this.#sorter.topNScanGate;
  }

  push(batch: Batch, transfer?: Transfer): PushResult {
    let result: MaybePromise<void>;
    try {
      result =
        this.#reclaiming === null
          ? this.#sorter.add(batch)
          : this.#reclaiming.then(() => this.#sorter.add(batch));
    } catch (error) {
      // The batch was not kept: its credit returns here (pipeline.ts, Ownership handoff).
      transfer?.release();
      this.abort(error);
      throw error;
    }
    if (!isPromise(result)) {
      transfer?.release();
      return "ready";
    }
    this.#pending = result.then(
      () => transfer?.release(),
      (error: unknown) => {
        transfer?.release();
        this.abort(error);
        throw error;
      },
    );
    const working = this.#pending;
    this.#working = working;
    void working.then(
      () => {
        if (this.#working === working) this.#working = null;
      },
      () => {
        if (this.#working === working) this.#working = null;
      },
    );
    return "blocked";
  }

  ready(): Promise<void> {
    const pending = this.#pending ?? Promise.resolve();
    this.#pending = null;
    return pending;
  }

  finish(): MaybePromise<void> {
    if (this.#reclaiming !== null) return this.#reclaiming.then(() => this.finish());
    this.#finishing = true;
    const sorter = this.#sorter;
    let resident: MaybePromise<boolean>;
    try {
      sorter.checkAborted();
      resident = sorter.runs.length === 0 ? sorter.sliced(this.#memoryJob()) : false;
    } catch (error) {
      this.abort(error);
      throw error;
    }
    const fail = (error: unknown): never => {
      this.abort(error);
      throw error;
    };
    const after = (inMemory: boolean): MaybePromise<void> => {
      if (inMemory) {
        this.#end();
        return this.#emitter.downstream.finish();
      }
      return this.#emitMerged().then(async () => {
        this.#end();
        await sorter.closed;
        await this.#emitter.downstream.finish();
      }, fail);
    };
    const result = isPromise(resident) ? resident.then(after, fail) : after(resident);
    if (!this.#sorter.context.semanticStep || !isPromise(result)) return result;
    const work = result;
    this.#working = work;
    void work.then(
      () => {
        if (this.#working === work) this.#working = null;
      },
      () => {
        if (this.#working === work) this.#working = null;
      },
    );
    return work;
  }

  /**
   * In-memory output as a sliced job: compaction (top-N), the sort, then offset, limit and ties
   * over the sorted ids. False when the sort's memory was refused (the rows go out merged).
   */
  *#memoryJob(): SlicedJob<boolean> {
    const sorter = this.#sorter;
    const slice = sorter.slice;
    const spec = this.spec;
    const n = sorter.store.rows;
    const wantLo = !spec.withTies && spec.limit !== null ? Math.min(n, spec.offset) : 0;
    const wantHi =
      !spec.withTies && spec.limit !== null ? Math.min(n, spec.offset + spec.limit) : n;
    const all = yield* sorter.sortJob(slice, wantLo, wantHi);
    if (all === null) return false;
    let end = spec.limit === null ? all.length : Math.min(all.length, spec.offset + spec.limit);
    if (spec.withTies && spec.limit !== null && end > spec.offset && end < all.length)
      while (end < all.length && sorter.compareIds(all[end - 1] ?? 0, all[end] ?? 0) === 0) {
        end++;
        if (slice.tick()) yield;
      }
    sorter.finishSemanticComparisons();
    const count = Math.max(0, end - spec.offset);
    const range: Range = { kind: "store", ids: all, from: spec.offset, count };
    yield* emitJob(this.#emitter, range, spec.offset, count, 0, slice);
    const flushed = this.#emitter.flush();
    if (isPromise(flushed)) yield flushed;
    return true;
  }

  /** External output: the merge, with offset counted, limit and ties. */
  async #emitMerged(): Promise<void> {
    const sorter = this.#sorter;
    const spec = this.spec;
    const slack = await sorter.prepareMerge(() => this.#emitter.prepareMergedOutput());
    this.#emitter.setMergedSlack(slack);
    let skip = spec.offset;
    let left = spec.limit ?? Infinity;
    const last = new HeldRow(sorter);
    try {
      for await (const range of sorter.merge()) {
        let from = range.from;
        let count = range.count;
        if (skip > 0) {
          const skipped = Math.min(skip, count);
          skip -= skipped;
          from += skipped;
          count -= skipped;
          if (count === 0) continue;
        }
        if (left <= 0) {
          // WITH TIES: rows equal to the last one emitted still go out.
          if (!spec.withTies || last.empty) break;
          let ties = 0;
          const held = last.vectors;
          while (
            ties < count &&
            sorter.sameKey(held, 0, range.columns, from + ties, last.operands, range.operands)
          )
            ties++;
          if (ties > 0) await emitRange(this.#emitter, range, from, ties, 0);
          if (ties < count) break;
          continue;
        }
        const n = Math.min(left, count);
        await emitRange(this.#emitter, range, from, n, 0);
        left -= n;
        if (spec.withTies) {
          await last.hold(range.columns, from + n - 1);
          // Ties past the limit inside this range.
          if (left <= 0 && n < count) {
            let ties = 0;
            const held = last.vectors;
            while (
              n + ties < count &&
              sorter.sameKey(held, 0, range.columns, from + n + ties, last.operands, range.operands)
            )
              ties++;
            if (ties > 0) await emitRange(this.#emitter, range, from + n, ties, 0);
            if (n + ties < count) break;
          }
        } else if (left <= 0) break;
      }
      await this.#emitter.flush();
    } finally {
      last.close();
    }
  }

  #end(): void {
    if (this.#done) return;
    this.#done = true;
    this.#emitter.close();
    this.#sorter.close();
  }

  /** Releases a sort that took no rows and never will (its owner sorted another way). */
  discard(): void {
    this.#end();
  }

  abort(reason: unknown): void {
    if (this.#sorter.context.semanticStep) {
      this.#sorter.cancel(reason);
      this.#done = true;
      this.#draining ??= (async () => {
        await this.#working?.catch(() => undefined);
        await this.#reclaiming?.catch(() => undefined);
        this.#emitter.close();
        this.#sorter.close();
        await this.#sorter.closed;
      })();
      void this.#draining.catch(() => undefined);
      return;
    }
    this.#sorter.abort(reason);
    if (!this.#done) {
      this.#done = true;
      this.#emitter.close();
    }
  }
}

/** The full numeric path is optional; the original sorter owns every other shape/fallback. */
export class SortOperator implements Operator {
  checkpoint(): Promise<RecordCheckpoint> {
    return this.#operator.checkpoint();
  }

  readonly #operator: GeneralSortOperator | ColumnarSortOperator;
  constructor(
    readonly spec: SortSpec,
    context: SortContext,
    downstream: Operator,
  ) {
    this.#operator =
      context.columnar === true && columnarSort(spec)
        ? new ColumnarSortOperator(
            spec,
            context,
            downstream,
            sortMinimumBytes(spec.types),
            (fallback) => new GeneralSortOperator(spec, fallback, downstream),
          )
        : new GeneralSortOperator(spec, context, downstream);
  }
  get profile(): SortProfile & { readonly columnarRows?: number } {
    return this.#operator.profile;
  }
  get closed(): Promise<void> {
    return this.#operator.closed;
  }
  get topNScanGate(): TopNScanGate | null {
    return this.#operator instanceof GeneralSortOperator ? this.#operator.topNScanGate : null;
  }
  push(batch: Batch, transfer?: Transfer): PushResult {
    return this.#operator.push(batch, transfer);
  }
  ready(): Promise<void> {
    return this.#operator.ready();
  }
  finish(): MaybePromise<void> {
    return this.#operator.finish();
  }
  reclaim(): void | Promise<void> {
    return this.#operator.reclaim();
  }
  discard(): void {
    this.#operator.discard();
  }
  abort(reason: unknown): void {
    this.#operator.abort(reason);
  }
}

/** Sole ROW_NUMBER/RANK <= k, with complete boundary peers for RANK. */
export class GroupTopKOperator implements Operator {
  readonly spec: GroupTopKSpec;
  readonly #sorter: Sorter;
  readonly #emitter: Emitter;
  #pending: Promise<void> | null = null;
  #done = false;
  #working: Promise<void> | null = null;
  #closing: Promise<void> | null = null;
  readonly #cancel = ownedController();

  constructor(spec: GroupTopKSpec, context: SortContext, downstream: Operator) {
    this.spec = spec;
    const partition: SortColumn[] = spec.partitionBy.map((column) => ({
      column,
      direction: "asc",
      nulls: spec.partitionNulls ?? "first",
      collation: null,
    }));
    this.#sorter = new Sorter(
      {
        types: spec.types,
        keys: [...partition, ...spec.orderBy],
        partition: partition.length,
        keep: spec.k,
        withTies: spec.ranking === "rank",
        heldRow: true,
      },
      {
        ...context,
        signal: context.signal
          ? AbortSignal.any([context.signal, this.#cancel.signal])
          : this.#cancel.signal,
      },
    );
    this.#emitter = new Emitter(this.#sorter, downstream, true);
  }

  get profile(): SortProfile {
    const profile = this.#sorter.profile;
    profile.rowsOut = this.#emitter.rowsOut;
    profile.spilledBytes = this.#sorter.files.written;
    return profile;
  }

  get closed(): Promise<void> {
    return this.#closing ?? this.#sorter.closed;
  }

  #track(work: Promise<unknown>): void {
    const settled = work.then(
      () => undefined,
      () => undefined,
    );
    this.#working = settled;
    void settled.then(() => {
      if (this.#working === settled) this.#working = null;
    });
  }

  push(batch: Batch, transfer?: Transfer): PushResult {
    let result: MaybePromise<void>;
    try {
      result = this.#sorter.add(batch);
    } catch (error) {
      // The batch was not kept: its credit returns here (pipeline.ts, Ownership handoff).
      transfer?.release();
      this.abort(error);
      throw error;
    }
    if (!isPromise(result)) {
      transfer?.release();
      return "ready";
    }
    this.#pending = result.then(
      () => transfer?.release(),
      (error: unknown) => {
        transfer?.release();
        this.abort(error);
        throw error;
      },
    );
    this.#track(this.#pending);
    return "blocked";
  }

  ready(): Promise<void> {
    const pending = this.#pending ?? Promise.resolve();
    this.#pending = null;
    return pending;
  }

  /** Before evaluation, only candidates that can still satisfy the proven bound matter.
   * Runs/compactions retain the per-partition bound and all RANK boundary peers. Their
   * union with a future suffix has the same bounded result. ROW_NUMBER identity is fixed
   * by its SQL keys; the window retains the original arrival count separately.
   */
  async checkpoint(): Promise<RecordCheckpoint> {
    await this.ready();
    this.#sorter.checkAborted();
    const work = this.#sorter.checkpoint();
    this.#track(work);
    return work;
  }

  finish(): MaybePromise<void> {
    const sorter = this.#sorter;
    let resident: MaybePromise<boolean>;
    try {
      sorter.checkAborted();
      resident = sorter.runs.length === 0 ? sorter.sliced(this.#memoryJob()) : false;
    } catch (error) {
      this.abort(error);
      throw error;
    }
    if (isPromise(resident)) this.#track(resident);
    const fail = (error: unknown): never => {
      this.abort(error);
      throw error;
    };
    const after = (inMemory: boolean): MaybePromise<void> => {
      sorter.checkAborted();
      if (inMemory) {
        this.#end();
        return this.#emitter.downstream.finish();
      }
      const merged = this.#emitMerged();
      this.#track(merged);
      return merged.then(async () => {
        this.#end();
        await sorter.closed;
        await this.#emitter.downstream.finish();
      }, fail);
    };
    if (isPromise(resident)) return resident.then(after, fail);
    return after(resident);
  }

  /**
   * In-memory output as a sliced job: compaction, the sort, then row numbers restarting at each
   * partition (compare mode cuts here). False when the sort's memory was refused.
   */
  *#memoryJob(): SlicedJob<boolean> {
    const sorter = this.#sorter;
    const slice = sorter.slice;
    const k = this.spec.k;
    const ids = yield* sorter.sortJob(slice);
    if (ids === null) return false;
    const kept = sorter.mode === "keys" ? yield* sorter.cutJob(ids, slice) : ids;
    const range: Range = { kind: "store", ids: kept, from: 0, count: kept.length };
    const isRank = this.spec.ranking === "rank";
    let rowNumber = 0,
      rank = 1,
      previous = -1;
    // Batch contiguous runs whose output ranks either step by +1 (distinct rows / row_number)
    // or stay constant (step = 0, tied peer run under rank), avoiding one emitJob per row.
    let runStart = -1,
      runRank = 0,
      runStep: 0 | 1 = 1;
    for (let i = 0; i < kept.length; i++) {
      const id = kept[i] ?? 0;
      const newPartition = previous < 0 || !sorter.samePartitionIds(previous, id);
      if (newPartition) {
        rowNumber = 0;
        rank = 1;
      } else if (isRank && sorter.compareIds(previous, id) !== 0) rank = rowNumber + 1;
      rowNumber++;
      const value = isRank ? rank : rowNumber;
      if (value <= k) {
        if (runStart < 0) {
          runStart = i;
          runRank = value;
          runStep = 1;
        } else if (i === runStart + 1 && !newPartition && value === runRank) {
          runStep = 0;
        } else if (newPartition || value !== runRank + (i - runStart) * runStep) {
          yield* emitJob(this.#emitter, range, runStart, i - runStart, runRank, slice, runStep);
          runStart = i;
          runRank = value;
          runStep = 1;
        }
      } else if (runStart >= 0) {
        yield* emitJob(this.#emitter, range, runStart, i - runStart, runRank, slice, runStep);
        runStart = -1;
      }
      previous = id;
      if (slice.tick()) yield;
    }
    if (runStart >= 0)
      yield* emitJob(
        this.#emitter,
        range,
        runStart,
        kept.length - runStart,
        runRank,
        slice,
        runStep,
      );
    const flushed = this.#emitter.flush();
    if (isPromise(flushed)) yield flushed;
    return true;
  }

  /** External output: the merge, row numbers restarting where the partition changes. */
  async #emitMerged(): Promise<void> {
    const sorter = this.#sorter;
    const emitter = this.#emitter;
    const k = this.spec.k;
    const isRank = this.spec.ranking === "rank";
    emitter.setMergedSlack(await sorter.prepareMerge(() => emitter.prepareMergedOutput()));
    // Holds the latest partition (and for `rank`, latest peer sort key when `rank <= k`) across
    // merged range boundaries; updated only when a partition or rank-relevant key changed.
    const first = new HeldRow(sorter);
    let rowNumber = 0,
      rank = 1;
    try {
      for await (const range of sorter.merge()) {
        const end = range.from + range.count;
        if (end <= range.from) continue;
        let runStart = -1,
          runRank = 0,
          runStep: 0 | 1 = 1;
        let needHold = false;
        for (let r = range.from; r < end; r++) {
          const atRangeStart = r === range.from;
          const prevCols = atRangeStart ? first.vectors : range.columns;
          const prevRow = atRangeStart ? 0 : r - 1;
          const prevOps = atRangeStart ? first.operands : range.operands;
          const newPartition =
            (atRangeStart && first.empty) ||
            !sorter.samePartition(prevCols, prevRow, range.columns, r, prevOps, range.operands);
          if (newPartition) {
            rowNumber = 0;
            rank = 1;
            needHold = true;
          } else if (
            isRank &&
            rank <= k &&
            !sorter.sameKey(prevCols, prevRow, range.columns, r, prevOps, range.operands)
          ) {
            rank = rowNumber + 1;
            needHold = true;
          }
          rowNumber++;
          const value = isRank ? rank : rowNumber;
          if (value <= k) {
            if (runStart < 0) {
              runStart = r;
              runRank = value;
              runStep = 1;
            } else if (r === runStart + 1 && !newPartition && value === runRank) {
              runStep = 0;
            } else if (newPartition || value !== runRank + (r - runStart) * runStep) {
              const count = r - runStart;
              const done = sorter.wide ? 0 : emitter.take(range, runStart, count, runRank, runStep);
              if (done < count || emitter.full) {
                await emitRange(
                  emitter,
                  range,
                  runStart + done,
                  count - done,
                  runRank + done * runStep,
                  runStep,
                );
              }
              runStart = r;
              runRank = value;
              runStep = 1;
            }
          } else {
            if (runStart >= 0) {
              const count = r - runStart;
              const done = sorter.wide ? 0 : emitter.take(range, runStart, count, runRank, runStep);
              if (done < count || emitter.full) {
                await emitRange(
                  emitter,
                  range,
                  runStart + done,
                  count - done,
                  runRank + done * runStep,
                  runStep,
                );
              }
              runStart = -1;
            }
            if ((r & (SLICE_ROWS - 1)) === 0) {
              const paced = sorter.pace();
              if (paced !== null) await paced;
            }
          }
        }
        if (runStart >= 0) {
          const count = end - runStart;
          const done = sorter.wide ? 0 : emitter.take(range, runStart, count, runRank, runStep);
          if (done < count || emitter.full) {
            await emitRange(
              emitter,
              range,
              runStart + done,
              count - done,
              runRank + done * runStep,
              runStep,
            );
          }
        }
        if (needHold && !first.holdSync(range.columns, end - 1)) {
          await first.hold(range.columns, end - 1);
        }
      }
      await emitter.flush();
    } finally {
      first.close();
    }
  }

  #end(): void {
    if (this.#done) return;
    this.#done = true;
    this.#emitter.close();
    this.#sorter.close();
  }

  abort(reason: unknown): void {
    if (this.#closing !== null) return;
    this.#cancel.abort(reason);
    this.#sorter.cancel(reason);
    this.#done = true;
    const working = this.#working;
    this.#closing = (async () => {
      await working;
      this.#emitter.close();
      this.#sorter.abort(reason);
      await this.#sorter.closed;
    })();
    void this.#closing.catch(() => undefined);
  }
}
