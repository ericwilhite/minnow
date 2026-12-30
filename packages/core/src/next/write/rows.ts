/**
 * Reading stored rows by row id, for the write path's own needs: the old row an UPDATE completes
 * and re-inserts, the index keys a DELETE tombstones, and index backfill. Rows come from a
 * memtable (copied from its chunk views) or from a durable group (decoded through the page
 * format's chunk reader, pages read once per call). Output: one stored-form vector per column, in
 * request order, built in `ColumnChunk`s (so at most `MEMORY_CHUNK_ROWS` rows per call).
 */
import type { MaybePromise } from "../access/key-index.js";
import type { GroupRoot, PageEntry } from "../format/manifest.js";
import { directoryCacheFor } from "../page/directory-cache.js";
import { VALUE_PART_BYTES } from "../page/large-value.js";
import { chunkMayMatch, compilePredicate, type ColumnPredicate } from "../page/predicate.js";
import { ChunkReader } from "../page/reader.js";
import { layoutOf, type PhysicalType } from "../types.js";
import type { FlatVector, Vector, VectorData } from "../vector/vector.js";
import { MemtableMemoryError, need, type Charge } from "./bytes.js";
import { missingVector } from "./missing-value.js";
import { allocateData, dataBytes } from "../vector/vector.js";
import { isValid } from "../vector/validity.js";
import { findBytes } from "../vector/varlen.js";
import { OBJECT_OVERHEAD_BYTES } from "../memory-values.js";
import { allocateOr, ReadDeniedError, type ByteBudget } from "../storage/extents.js";
import { ColumnChunk, gatherExactColumn, MEMORY_CHUNK_ROWS, sourceSlot } from "./columns.js";
import { groupRootOf, type Memtable } from "./memtable.js";
import { segmentEnd, type TableSnapshotImpl } from "./view.js";

const ONE = new Uint16Array(1);

/** A row's share of a replay read's workspace: its segment entry (an object and a list slot), and
 * its source (a list slot and an index). */
const ROW_WORKSPACE_BYTES = OBJECT_OVERHEAD_BYTES + 32;

/** One memtable chunk's or durable group's share: its list of column vectors, and each wanted
 * column's view (a vector and its data descriptor). */
function groupWorkspaceBytes(columns: number, wanted: number): number {
  return 2 * OBJECT_OVERHEAD_BYTES + columns * 8 + wanted * 2 * OBJECT_OVERHEAD_BYTES;
}

/** The column vectors one memtable chunk or durable group supplies: a column the read does not
 * want has no entry (a placeholder vector for every unused column of every
 * row, 9.9 MB for 512 rows of 32 columns). */
type SourceVectors = ReadonlyArray<Vector | undefined>;

/**
 * Rows `rowIds` (≤ MEMORY_CHUNK_ROWS) of `table`, every column in catalog order. Durable pages are
 * charged to `budget`, by default the table's. A replay read (`budget` capped at its admission)
 * passes `shareDirectories` false: each attempt parses its chunk directories on its own budget, so
 * a refused attempt leaves none in the owner's cache and its retry needs the same.
 */
export function readRows(
  table: TableSnapshotImpl,
  rowIds: readonly number[],
  budget: ByteBudget = table.snapshot.shared.budget,
  shareDirectories = true,
  /** Records what the read learns it holds at once (`KnownReadBytes`). */
  known?: KnownReadBytes,
  /** Optional early cap check invoked after directory/header discovery before allocating output. */
  checkKnown?: () => void,
): MaybePromise<FlatVector[]> {
  return readRowColumns(
    table,
    rowIds,
    null,
    budget,
    shareDirectories,
    known,
    checkKnown,
  ) as MaybePromise<FlatVector[]>;
}

/**
 * `readRows` of the columns in `read` only (null: all). By default every other column is its
 * missing value (a constant); when `omitUnread` is true, unread slots are `undefined` instead so
 * no caller can mistake an unread column for a real value, and every wanted column is a
 * `FlatVector`.
 */
export function readRowColumns<OmitUnread extends boolean = false>(
  table: TableSnapshotImpl,
  rowIds: readonly number[],
  read: ReadonlySet<number> | null,
  budget: ByteBudget = table.snapshot.shared.budget,
  shareDirectories = true,
  known?: KnownReadBytes,
  checkKnown?: () => void,
  omitUnread?: OmitUnread,
): MaybePromise<OmitUnread extends true ? Array<FlatVector | undefined> : Vector[]> {
  // Charge the read's workspace and assembled output vectors to `budget` before allocation so
  // `readRows` can never allocate large uncharged output arenas past the governor cap. The
  // temporary output charge is released on return once all columns have fit simultaneously.
  // Direct unit tests (`row-borrow.test.ts`) may omit `shared.budget` at runtime.
  const hasBudget = (budget as ByteBudget | undefined) !== undefined;
  const charges = hasBudget ? { gathered: 0, assembled: 0 } : null;
  return readColumns(
    table,
    rowIds,
    budget,
    shareDirectories,
    read,
    charges,
    false,
    known,
    checkKnown,
    omitUnread === true,
  ) as MaybePromise<OmitUnread extends true ? Array<FlatVector | undefined> : Vector[]>;
}

/**
 * What one row read (`readRows`) has learned it holds at once, a lower bound: the out-of-line
 * values (page/large-value.ts) of every stored page all of whose rows it requests, and the
 * variable-length bytes of every requested row of an unpublished memtable. Such a page's
 * `largeRegion` is exactly its large values' bytes (stored raw, in parts that tile it); a
 * memtable row's value is its bytes in the memtable's chunk; and the read copies every requested
 * value into its output (`ColumnChunk.append`), which it holds whole until it returns, wherever the
 * row lives (a memtable row flushed before a retry is read from its page instead, and copied the
 * same). Recorded per segment and column: a stored group's as its chunk's directory opens, before
 * its values load; a memtable's as its rows are located, before any wait. So a read refused
 * partway has recorded what it learned of every segment it reached; a retry records the same keys
 * again, never adding twice. Anything not learned counts 0 (a group whose directory was refused,
 * a stored page some of whose rows are not requested), so the total is never too large.
 *
 * A bulk UPDATE whose rows read at once exceed what the cap admits can never be served, whatever
 * else is released (judging one 1 MiB page at a time would misclassify an oversized read as
 * transient beside a live query).
 */
export class KnownReadBytes {
  readonly #bytes = new Map<string, number>();
  readonly #byColumn = new Map<number, number>();
  #total = 0;
  #maxStreamingPart = 0;

  /** The strict lower-bound peak bytes held simultaneously by the row read. */
  get total(): number {
    return this.#total + this.#maxStreamingPart;
  }

  /**
   * The strict lower-bound peak bytes for an UPDATE whose `doubledColumnIds` keep their old values
   * in the staged new rows: during the read it holds `#total + #maxStreamingPart`, and once the
   * streaming part is released and `#update` stages the new memtable copy it holds
   * `#total + sum(doubledColumnIds)`. The peak across both phases is their maximum.
   */
  totalFor(doubledColumnIds: ReadonlySet<number>): number {
    let doubled = this.#total;
    for (const columnId of doubledColumnIds) doubled += this.#byColumn.get(columnId) ?? 0;
    return Math.max(this.#total + this.#maxStreamingPart, doubled);
  }

  record(group: number, columnId: number, bytes: number, streamingPart = 0): void {
    if (streamingPart > this.#maxStreamingPart) this.#maxStreamingPart = streamingPart;
    const key = `${String(group)}:${String(columnId)}`;
    const before = this.#bytes.get(key) ?? 0;
    if (bytes <= before) return;
    const delta = bytes - before;
    this.#bytes.set(key, bytes);
    this.#byColumn.set(columnId, (this.#byColumn.get(columnId) ?? 0) + delta);
    this.#total += delta;
  }
}

/**
 * The variable-length bytes of the requested rows of one unpublished memtable segment, per column
 * (`KnownReadBytes`): exactly what the read copies of them into its output. Other layouts count 0.
 */
function recordMemtableBytes(
  known: KnownReadBytes,
  segmentIndex: number,
  columns: ReadonlyArray<{ readonly id: number }>,
  run: SegmentRows,
  slots: Uint16Array,
  sources: ReadonlyArray<SourceVectors | undefined>,
  indexes: Int32Array,
): void {
  const totals = new Float64Array(columns.length);
  for (let k = run.from; k < run.to; k++) {
    const slot = slots[k] ?? 0;
    const vectors = sources[slot];
    if (vectors === undefined) continue;
    const index = indexes[slot] ?? 0;
    for (let c = 0; c < columns.length; c++) {
      const vector = vectors[c];
      if (vector?.form !== "flat" || vector.data.layout !== "varlen") continue;
      if (!isValid(vector.validity, index)) continue;
      const { offsets } = vector.data;
      totals[c] = (totals[c] ?? 0) + Math.max(0, (offsets[index + 1] ?? 0) - (offsets[index] ?? 0));
    }
  }
  for (let c = 0; c < columns.length; c++) {
    const bytes = totals[c] ?? 0;
    const column = columns[c];
    if (bytes > 0 && column !== undefined) known.record(segmentIndex, column.id, bytes);
  }
}

/**
 * The large values of the pages of `pages` all of whose rows `positions` (ascending) names, plus a
 * proven single-value streaming-part lower bound: only single-row pages (`page.rowCount === 1`)
 * reveal an individual value's exact length from the directory alone, so multi-row pages contribute
 * 0 here and Pass 2a establishes their exact per-row `maxStreamingPart` after loading headers.
 */
function wholePagesLargeInfo(
  pages: readonly PageEntry[],
  positions: Int32Array,
): { readonly total: number; readonly streamingPart: number } {
  let total = 0,
    streamingPart = 0,
    k = 0;
  for (const page of pages) {
    const end = page.firstRow + page.rowCount;
    while (k < positions.length && (positions[k] ?? 0) < page.firstRow) k++;
    let requested = 0,
      last = -1;
    while (k < positions.length && (positions[k] ?? 0) < end) {
      const position = positions[k] ?? 0;
      if (position !== last) requested++;
      last = position;
      k++;
    }
    if (requested === page.rowCount && page.rowCount > 0) {
      const largeLen = page.largeRegion?.length ?? 0;
      total += largeLen;
      if (page.rowCount === 1 && largeLen > 0) {
        const part = Math.min(VALUE_PART_BYTES, largeLen);
        if (part > streamingPart) streamingPart = part;
      }
    }
    if (k >= positions.length) break;
  }
  return { total, streamingPart };
}

/**
 * Rows `rowIds` of `table` as `readRows` reads them for replay, but only the columns in `read`
 * (an index build's key columns): every other column is its missing value, a constant, so no
 * page of it is read and nothing of it is copied (an index build read every
 * column). Vectors stay in catalog order.
 */
export function readIndexedRows(
  table: TableSnapshotImpl,
  rowIds: readonly number[],
  budget: ByteBudget,
  read: ReadonlySet<number>,
): MaybePromise<{ readonly vectors: Vector[]; readonly charged: number }> {
  // Replay charges what it gathers (an index build's vectors were uncharged, 8 MiB
  // a chunk of 4 KiB keys): each group's gathered vectors while they are assembled, then the
  // assembled chunk, which stays charged to `budget` until the caller frees `charged`.
  const charges = { gathered: 0, assembled: 0 };
  const done = (vectors: Vector[]) => ({ vectors, charged: charges.assembled });
  const got = readColumns(table, rowIds, budget, false, read, charges, true) as MaybePromise<
    Vector[]
  >;
  return got instanceof Promise ? got.then(done) : done(got);
}

/** The rows of one segment: slots `slots[from … to − 1]`, by position. */
interface SegmentRows {
  readonly segment: number;
  readonly from: number;
  to: number;
}

interface DurableSegmentJob {
  readonly segmentIndex: number;
  readonly positions: Int32Array;
  root: GroupRoot | null;
  readonly rootPromise: Promise<GroupRoot> | null;
  readonly readers: Array<ChunkReader | null>;
}

function setValidBit(validity: Uint32Array, slot: number): void {
  validity[slot >>> 5] = (validity[slot >>> 5] ?? 0) | (1 << (slot & 31));
}

function varlenSlotLength(vector: Vector, index: number): number | null {
  const flat =
    vector.form === "flat" ? vector : vector.form === "constant" ? vector.value : vector.dictionary;
  const slot =
    vector.form === "flat"
      ? index
      : vector.form === "constant"
        ? 0
        : isValid(vector.validity, index)
          ? (vector.codes[index] ?? 0)
          : -1;
  if (slot < 0 || !isValid(flat.validity, slot)) return null;
  if (flat.data.layout !== "varlen") throw new TypeError("Expected varlen vector");
  const { offsets } = flat.data;
  return Math.max(0, (offsets[slot + 1] ?? 0) - (offsets[slot] ?? 0));
}

function copyVarlenSlot(
  vector: Vector,
  index: number,
  dest: Uint8Array,
  destOffset: number,
): number {
  const flat =
    vector.form === "flat" ? vector : vector.form === "constant" ? vector.value : vector.dictionary;
  const slot =
    vector.form === "flat" ? index : vector.form === "constant" ? 0 : (vector.codes[index] ?? 0);
  if (flat.data.layout !== "varlen") throw new TypeError("Expected varlen vector");
  const { offsets, bytes } = flat.data;
  const start = offsets[slot] ?? 0;
  const end = offsets[slot + 1] ?? start;
  dest.set(bytes.subarray(start, end), destOffset);
  return end - start;
}

function readColumns(
  table: TableSnapshotImpl,
  rowIds: readonly number[],
  budget: ByteBudget,
  shareDirectories: boolean,
  read: ReadonlySet<number> | null,
  /** When set, workspace, gathered buffers, and assembled output vectors are charged to `budget`. */
  charges: { gathered: number; assembled: number } | null = null,
  /** True for replay (`readIndexedRows`), where the caller frees `charges.assembled`. */
  retainAssembled = false,
  known?: KnownReadBytes,
  checkKnown?: () => void,
  omitUnread = false,
): MaybePromise<Array<Vector | undefined>> {
  if (rowIds.length > MEMORY_CHUNK_ROWS) throw new RangeError("readRows reads one chunk of rows");
  const columns = table.columns;
  const wanted = (columnId: number) => read === null || read.has(columnId);
  // Charge assembled output arrays to `budget` before each is allocated. A refusal is the read's
  // own (`ReadDeniedError`): its retry is admitted more.
  const assembledCharge: Charge | undefined =
    charges === null
      ? undefined
      : {
          allocate: (bytes) => {
            if (!budget.allocate(bytes)) return false;
            charges.assembled += bytes;
            return true;
          },
          free: (bytes) => {
            budget.free(bytes);
            charges.assembled -= bytes;
          },
        };
  // Compute the incremental shortfall above `budget`'s current unused headroom so `#retryReadWithBudget`
  // (`target = floor + error.bytes`) asks for the exact working set rather than double-counting
  // `budget`'s already-free credit.
  const shortfall = (bytes: number): number => {
    const g = budget as ByteBudget & { readonly held?: number; readonly allocated?: number };
    if (typeof g.held === "number" && typeof g.allocated === "number") {
      const unused = Math.max(0, g.held - g.allocated);
      if (unused > 0 && bytes > unused) return bytes - unused;
    }
    return bytes;
  };
  // Fund the read's workspace before building it (it grew 9.9 MB before the
  // read's first charge): first each row's share, then each chunk's or group's.
  let workspace = 0;
  const fund = (bytes: number): void => {
    if (charges === null) return;
    let ask = bytes;
    const giveBack = () => {
      ask = shortfall(bytes);
      unfund();
    };
    if (!allocateOr(budget, bytes, giveBack)) throw new ReadDeniedError(ask);
    workspace += bytes;
  };
  const unfund = (): void => {
    if (workspace === 0) return;
    budget.free(workspace);
    workspace = 0;
  };
  fund(rowIds.length * ROW_WORKSPACE_BYTES);
  // Each row's locator, and the output slots in locator order: a segment's rows are then one run,
  // and its positions ascend, as a chunk reader needs them.
  const count = rowIds.length;
  const locators = new Float64Array(count);
  let ordered = true;
  {
    const { tableView } = table;
    // The row ids of the segment the last one was in: rows come in runs of one segment.
    let base = 0;
    let first = 1;
    let end = 0;
    for (let slot = 0; slot < count; slot++) {
      const rowId = rowIds[slot] ?? 0;
      if (rowId < first || rowId >= end) {
        try {
          base = table.locator(rowId) - rowId;
        } catch (error) {
          // (A row id that names no row gives back the rows' share.)
          unfund();
          throw error;
        }
        first = rowId - ((base + rowId) % 65_536);
        end = segmentEnd(tableView, Math.floor((base + rowId) / 65_536));
      }
      locators[slot] = base + rowId;
      if (slot > 0 && (locators[slot] ?? 0) < (locators[slot - 1] ?? 0)) ordered = false;
    }
  }
  const slots = new Uint16Array(count);
  if (ordered) for (let k = 0; k < count; k++) slots[k] = k;
  else {
    // A chunk's rows are fewer than 2^12: a slot rides below its locator, so equal rows keep
    // their order and one native sort needs no comparator.
    const packed = new Float64Array(count);
    for (let k = 0; k < count; k++) packed[k] = (locators[k] ?? 0) * 4096 + k;
    packed.sort();
    for (let k = 0; k < count; k++) slots[k] = (packed[k] ?? 0) % 4096;
  }
  const runs: SegmentRows[] = [];
  let groups = 0;
  for (let k = 0, chunk = -1; k < count; k++) {
    const locator = locators[slots[k] ?? 0] ?? 0;
    const segment = Math.floor(locator / 65_536);
    let run = runs[runs.length - 1];
    if (run?.segment !== segment) runs.push((run = { segment, from: k, to: k }));
    run.to = k + 1;
    const at = Math.floor(locator / MEMORY_CHUNK_ROWS);
    if (at !== chunk) groups++;
    chunk = at;
  }
  fund(
    groups *
      groupWorkspaceBytes(columns.length, columns.filter((column) => wanted(column.id)).length),
  );
  // Per-slot source maps: resident memtable slots live in `memSources`/`memIndex`; durable slots
  // live in `durableSlotSeg`/`durableSlotPos`/`durableSlotOrder`.
  const memSources = new Array<SourceVectors | undefined>(rowIds.length);
  const memIndex = new Int32Array(rowIds.length);
  const durableSlotSeg = new Int32Array(rowIds.length).fill(-1);
  const durableSlotPos = new Int32Array(rowIds.length);
  const durableSlotOrder = new Int32Array(rowIds.length);
  const durableJobs: DurableSegmentJob[] = [];
  const borrowed = new Map<Memtable, Set<number>>();
  const release = (): void => {
    for (const [memtable, chunks] of borrowed) for (const chunk of chunks) memtable.unborrow(chunk);
    borrowed.clear();
  };
  const closeAllReaders = (): void => {
    for (const job of durableJobs) {
      for (let c = 0; c < job.readers.length; c++) {
        const reader = job.readers[c];
        if (reader !== null && reader !== undefined) {
          job.readers[c] = null;
          reader.close();
        }
      }
    }
  };
  // A failed read gives back what it charged (its retry charges again).
  const unwind = (error: unknown): never => {
    closeAllReaders();
    if (charges !== null) {
      budget.free(charges.gathered + charges.assembled);
      charges.gathered = charges.assembled = 0;
    }
    unfund();
    throw error;
  };
  const registerDurable = (run: SegmentRows, rootOrPromise: MaybePromise<GroupRoot>): void => {
    const positions = new Int32Array(run.to - run.from);
    const jobIndex = durableJobs.length;
    for (let k = 0; k < positions.length; k++) {
      const slot = slots[run.from + k] ?? 0;
      const position = (locators[slot] ?? 0) % 65_536;
      positions[k] = position;
      durableSlotSeg[slot] = jobIndex;
      durableSlotPos[slot] = position;
      durableSlotOrder[slot] = k;
    }
    durableJobs.push({
      segmentIndex: run.segment,
      positions,
      root: rootOrPromise instanceof Promise ? null : rootOrPromise,
      rootPromise: rootOrPromise instanceof Promise ? rootOrPromise : null,
      readers: new Array<ChunkReader | null>(columns.length).fill(null),
    });
  };
  try {
    for (const run of runs) {
      const segmentIndex = run.segment;
      const segment = table.segments[segmentIndex];
      if (segment === undefined) throw new RangeError("A row id names no segment");
      if (segment.kind === "memory") {
        const memtable = (segment as unknown as { memtable: import("./memtable.js").Memtable })
          .memtable;
        if (memtable.published === null) {
          // One list of views per chunk, shared by its rows: only the wanted columns' (e.g. an
          // index build's key columns); the rest are never read and have no entry.
          const views = new Map<number, SourceVectors>();
          let chunk = -1;
          let vectors: SourceVectors | undefined;
          for (let k = run.from; k < run.to; k++) {
            const slot = slots[k] ?? 0;
            const position = (locators[slot] ?? 0) % 65_536;
            if (Math.floor(position / MEMORY_CHUNK_ROWS) !== chunk) {
              chunk = Math.floor(position / MEMORY_CHUNK_ROWS);
              vectors = views.get(chunk);
            }
            if (vectors === undefined) {
              let chunks = borrowed.get(memtable);
              if (chunks === undefined) borrowed.set(memtable, (chunks = new Set()));
              if (!chunks.has(chunk)) {
                memtable.borrow(chunk, -1);
                chunks.add(chunk);
              }
              vectors = columns.map((column, position) => {
                if (!wanted(column.id)) return undefined;
                const c =
                  memtable.schemaVersion === table.schemaVersion
                    ? position
                    : memtable.columns.findIndex((stored) => stored.id === column.id);
                if (c < 0) return missingVector(column, MEMORY_CHUNK_ROWS);
                const stored = memtable.chunks[c]?.[chunk];
                if (stored === undefined) throw new RangeError("A memtable row is missing");
                return stored.view();
              });
              views.set(chunk, vectors);
            }
            memSources[slot] = vectors;
            memIndex[slot] = position % MEMORY_CHUNK_ROWS;
          }
          if (known !== undefined)
            recordMemtableBytes(known, segmentIndex, columns, run, slots, memSources, memIndex);
          continue;
        }
        registerDurable(run, groupRootOf(memtable.published.groupRoot, budget));
        continue;
      }
      registerDurable(run, segment.root(budget));
    }

    const finalize = (vectors: Array<Vector | undefined>): Array<Vector | undefined> => {
      if (charges !== null && charges.gathered > 0) {
        budget.free(charges.gathered);
        charges.gathered = 0;
      }
      unfund();
      if (!retainAssembled && charges !== null && charges.assembled > 0) {
        budget.free(charges.assembled);
        charges.assembled = 0;
      }
      return vectors;
    };

    const buildFixedColumn = (
      c: number,
      durableVectors: ReadonlyArray<Vector | undefined>,
    ): Vector => {
      const column = need(columns[c]);
      const n = rowIds.length;
      if (layoutOf(column.type) === "decimal") {
        let chunk: ColumnChunk;
        try {
          chunk = new ColumnChunk(column.type, assembledCharge);
          for (let slot = 0; slot < n; slot++) {
            const d = durableSlotSeg[slot] ?? -1;
            let src: Vector | undefined;
            if (d < 0) {
              src = memSources[slot]?.[c];
              ONE[0] = memIndex[slot] ?? 0;
            } else {
              src = durableVectors[d];
              ONE[0] = durableSlotOrder[slot] ?? 0;
            }
            if (src === undefined) throw new RangeError("A row lacks a column");
            chunk.append(src, ONE, 0, 1);
          }
        } catch (error) {
          if (error instanceof MemtableMemoryError)
            throw new ReadDeniedError(shortfall(error.bytes));
          throw error;
        }
        return chunk.view();
      }
      return gatherExactColumn(
        column.type,
        n,
        (slot, out) => {
          const d = durableSlotSeg[slot] ?? -1;
          const src = d < 0 ? memSources[slot]?.[c] : durableVectors[d];
          if (src === undefined) throw new RangeError("A row lacks a column");
          sourceSlot(src, d < 0 ? (memIndex[slot] ?? 0) : (durableSlotOrder[slot] ?? 0), out);
        },
        assembledCharge === undefined
          ? undefined
          : (chargeBytes) => {
              if (!assembledCharge.allocate(chargeBytes))
                throw new ReadDeniedError(shortfall(chargeBytes));
            },
      );
    };

    // Synchronous fast path when every requested row lives in an unpublished memtable.
    if (durableJobs.length === 0) {
      let result: Array<Vector | undefined>;
      try {
        checkKnown?.();
        // Pre-compute exact varlen sizes across ALL wanted varlen columns and charge their total
        // upfront before allocating any output byte buffer so a denied attempt allocates 0 B.
        const memVarlenTotals = new Float64Array(columns.length);
        const memVarlenHasNull = new Uint8Array(columns.length);
        let totalVarlenCharge = 0;
        for (let c = 0; c < columns.length; c++) {
          const column = need(columns[c]);
          if (!wanted(column.id) || layoutOf(column.type) !== "varlen") continue;
          let totalBytes = 0;
          let hasNull = false;
          for (let slot = 0; slot < rowIds.length; slot++) {
            const src = memSources[slot]?.[c];
            if (src === undefined) throw new RangeError("A row lacks a column");
            const len = varlenSlotLength(src, memIndex[slot] ?? 0);
            if (len === null) hasNull = true;
            else totalBytes += len;
          }
          memVarlenTotals[c] = totalBytes;
          memVarlenHasNull[c] = hasNull ? 1 : 0;
          const validityBytes = hasNull ? Math.ceil(rowIds.length / 32) * 4 : 0;
          totalVarlenCharge +=
            dataBytes(column.type, rowIds.length, totalBytes) +
            validityBytes +
            2 * OBJECT_OVERHEAD_BYTES;
        }
        if (
          totalVarlenCharge > 0 &&
          assembledCharge !== undefined &&
          !assembledCharge.allocate(totalVarlenCharge)
        )
          throw new ReadDeniedError(shortfall(totalVarlenCharge));

        const vectors: Array<Vector | undefined> = [];
        for (let c = 0; c < columns.length; c++) {
          const column = need(columns[c]);
          if (!wanted(column.id)) {
            if (omitUnread) {
              vectors.push(undefined);
              continue;
            }
            if (assembledCharge !== undefined && !assembledCharge.allocate(OBJECT_OVERHEAD_BYTES))
              throw new ReadDeniedError(shortfall(OBJECT_OVERHEAD_BYTES));
            vectors.push(missingVector(column, rowIds.length));
            continue;
          }
          if (layoutOf(column.type) === "varlen") {
            const totalBytes = memVarlenTotals[c] ?? 0;
            const hasNull = memVarlenHasNull[c] === 1;
            const offsets = new Int32Array(rowIds.length + 1);
            const bytes = new Uint8Array(totalBytes);
            const validity = hasNull ? new Uint32Array(Math.ceil(rowIds.length / 32)) : null;
            let writePos = 0;
            for (let slot = 0; slot < rowIds.length; slot++) {
              const src = need(memSources[slot]?.[c]);
              const idx = memIndex[slot] ?? 0;
              if (varlenSlotLength(src, idx) !== null) {
                if (validity !== null) setValidBit(validity, slot);
                writePos += copyVarlenSlot(src, idx, bytes, writePos);
              }
              offsets[slot + 1] = writePos;
            }
            vectors.push({
              form: "flat",
              type: column.type,
              length: rowIds.length,
              validity,
              data: { layout: "varlen", offsets, bytes },
            });
          } else {
            vectors.push(buildFixedColumn(c, []));
          }
        }
        result = finalize(vectors);
      } catch (error) {
        return unwind(error);
      }
      release();
      return result;
    }

    // Async path for durable groups (or mixed memtable + durable):
    // Pass 1: resolve all GroupRoots and open every wanted column's ChunkReader directory across
    // all durable segments BEFORE loading any pages or values, recording `wholePagesLargeBytes`
    // and checking `checkKnown?.()` so impossible reads refuse at 0 B of value allocations
    // regardless of column order.
    // Pass 2: assemble column by column, charging exact output FlatVector sizes BEFORE allocating
    // and streaming durable out-of-line large values one part (<= 1 MiB) at a time directly into
    // the final FlatVector.
    const runDurable = async (): Promise<Array<Vector | undefined>> => {
      // 1a. Settle all pending GroupRoot reads before opening directories.
      const pendingRoots: Array<Promise<void>> = [];
      for (const job of durableJobs) {
        if (job.rootPromise !== null) {
          pendingRoots.push(
            job.rootPromise.then((resolved) => {
              job.root = resolved;
            }),
          );
        }
      }
      if (pendingRoots.length > 0) {
        const settled = await Promise.allSettled(pendingRoots);
        for (const s of settled) if (s.status === "rejected") throw s.reason;
      }

      // 1b. Open ChunkReader directories for all durable segments & wanted columns concurrently.
      // Wrap each open inside an async IIFE so synchronous throws (e.g. a cached directory
      // hitting PageBudgetError) become rejected promises inside `openTasks` rather than aborting
      // the loop before `Promise.allSettled` settles earlier in-flight async directory reads.
      const shared = table.snapshot.shared;
      const directories = shareDirectories ? directoryCacheFor(shared.space) : undefined;
      const openTasks: Array<Promise<void>> = [];
      for (const job of durableJobs) {
        const root = job.root;
        if (root === null) throw new RangeError("Missing resolved group root");
        for (let c = 0; c < columns.length; c++) {
          const column = need(columns[c]);
          if (!wanted(column.id)) continue;
          const stored = root.columns.find((chunk) => chunk.columnId === column.id);
          if (stored === undefined) continue;
          openTasks.push(
            (async () => {
              const reader = await ChunkReader.open(shared.space, stored, {
                budget,
                ...(directories === undefined ? {} : { directories }),
              });
              job.readers[c] = reader;
              const info = wholePagesLargeInfo(reader.directory.pages, job.positions);
              known?.record(job.segmentIndex, column.id, info.total, info.streamingPart);
            })(),
          );
        }
      }
      if (openTasks.length > 0) {
        const settled = await Promise.allSettled(openTasks);
        for (const s of settled) if (s.status === "rejected") throw s.reason;
      }

      // Check cap against all discovered directories + memtable bytes BEFORE loading any values.
      checkKnown?.();

      // 2a. Pre-flight all wanted varlen columns: load ONLY their tiny inline page headers
      // (never `loadValuesOf`), compute exact total output bytes across ALL varlen columns,
      // tighten `known` for partial pages, run `checkKnown?.()`, and charge the full varlen
      // output byte total BEFORE allocating any `Uint8Array` so a denied attempt allocates 0 B
      // and succeeds in a single retry round.
      const varlenTotals = new Float64Array(columns.length);
      const varlenHasNull = new Uint8Array(columns.length);
      const missingSingles = new Array<Vector | undefined>(columns.length);
      const headerTasks: Array<Promise<void>> = [];
      for (let c = 0; c < columns.length; c++) {
        const column = need(columns[c]);
        if (!wanted(column.id) || layoutOf(column.type) !== "varlen") continue;
        for (const job of durableJobs) {
          const reader = job.readers[c];
          if (reader !== null && reader !== undefined) {
            headerTasks.push(
              (async () => {
                await reader.load(reader.pagesForRows(job.positions));
              })(),
            );
          }
        }
      }
      if (headerTasks.length > 0) {
        const settled = await Promise.allSettled(headerTasks);
        for (const s of settled) if (s.status === "rejected") throw s.reason;
      }
      let totalVarlenCharge = 0;
      let maxStreamingPart = 0;
      for (let c = 0; c < columns.length; c++) {
        const column = need(columns[c]);
        if (!wanted(column.id) || layoutOf(column.type) !== "varlen") continue;
        const segTotals = new Float64Array(durableJobs.length);
        const missingSingle = missingVector(column, 1);
        missingSingles[c] = missingSingle;
        let totalBytes = 0;
        let hasNull = false;
        for (let slot = 0; slot < rowIds.length; slot++) {
          const d = durableSlotSeg[slot] ?? -1;
          if (d < 0) {
            const src = memSources[slot]?.[c];
            if (src === undefined) throw new RangeError("A row lacks a column");
            const len = varlenSlotLength(src, memIndex[slot] ?? 0);
            if (len === null) hasNull = true;
            else totalBytes += len;
          } else {
            const job = need(durableJobs[d]);
            const reader = job.readers[c];
            if (reader === null || reader === undefined) {
              const len = varlenSlotLength(missingSingle, 0);
              if (len === null) hasNull = true;
              else totalBytes += len;
            } else {
              const len = reader.valueLength(durableSlotPos[slot] ?? 0);
              if (len === null) hasNull = true;
              else {
                totalBytes += len;
                segTotals[d] = (segTotals[d] ?? 0) + len;
                if (reader.hasLarge) {
                  const part = Math.min(VALUE_PART_BYTES, len);
                  if (part > maxStreamingPart) maxStreamingPart = part;
                }
              }
            }
          }
        }
        if (known !== undefined) {
          for (let d = 0; d < durableJobs.length; d++) {
            const segBytes = segTotals[d] ?? 0;
            if (segBytes > 0)
              known.record(
                need(durableJobs[d]).segmentIndex,
                column.id,
                segBytes,
                maxStreamingPart,
              );
          }
        }
        varlenTotals[c] = totalBytes;
        varlenHasNull[c] = hasNull ? 1 : 0;
        const validityBytes = hasNull ? Math.ceil(rowIds.length / 32) * 4 : 0;
        totalVarlenCharge +=
          dataBytes(column.type, rowIds.length, totalBytes) +
          validityBytes +
          2 * OBJECT_OVERHEAD_BYTES;
      }
      checkKnown?.();
      if (
        totalVarlenCharge > 0 &&
        assembledCharge !== undefined &&
        !assembledCharge.allocate(totalVarlenCharge)
      )
        throw new ReadDeniedError(
          shortfall(totalVarlenCharge + maxStreamingPart),
          totalVarlenCharge,
        );

      // 2b. Column-by-column single-copy assembly (all varlen outputs already charged above).
      const vectors: Array<Vector | undefined> = [];
      for (let c = 0; c < columns.length; c++) {
        const column = need(columns[c]);
        if (!wanted(column.id)) {
          if (omitUnread) {
            vectors.push(undefined);
            continue;
          }
          if (assembledCharge !== undefined && !assembledCharge.allocate(OBJECT_OVERHEAD_BYTES))
            throw new ReadDeniedError(shortfall(OBJECT_OVERHEAD_BYTES));
          vectors.push(missingVector(column, rowIds.length));
          continue;
        }
        if (layoutOf(column.type) === "varlen") {
          const totalBytes = varlenTotals[c] ?? 0;
          const hasNull = varlenHasNull[c] === 1;
          const missingSingle = need(missingSingles[c]);
          const offsets = new Int32Array(rowIds.length + 1);
          const bytes = new Uint8Array(totalBytes);
          const validity = hasNull ? new Uint32Array(Math.ceil(rowIds.length / 32)) : null;
          let writePos = 0;
          for (let slot = 0; slot < rowIds.length; slot++) {
            const d = durableSlotSeg[slot] ?? -1;
            if (d < 0) {
              const src = need(memSources[slot]?.[c]);
              const idx = memIndex[slot] ?? 0;
              if (varlenSlotLength(src, idx) !== null) {
                if (validity !== null) setValidBit(validity, slot);
                writePos += copyVarlenSlot(src, idx, bytes, writePos);
              }
            } else {
              const job = need(durableJobs[d]);
              const reader = job.readers[c];
              if (reader === null || reader === undefined) {
                if (varlenSlotLength(missingSingle, 0) !== null) {
                  if (validity !== null) setValidBit(validity, slot);
                  writePos += copyVarlenSlot(missingSingle, 0, bytes, writePos);
                }
              } else {
                const pos = durableSlotPos[slot] ?? 0;
                const len = reader.valueLength(pos);
                if (len !== null) {
                  if (validity !== null) setValidBit(validity, slot);
                  writePos += await reader.copyValueInto(pos, bytes, writePos);
                }
              }
            }
            offsets[slot + 1] = writePos;
          }
          // Close column `c`'s readers immediately before advancing to column `c + 1`.
          for (const job of durableJobs) {
            const reader = job.readers[c];
            if (reader !== null && reader !== undefined) {
              job.readers[c] = null;
              reader.close();
            }
          }
          vectors.push({
            form: "flat",
            type: column.type,
            length: rowIds.length,
            validity,
            data: { layout: "varlen", offsets, bytes },
          });
        } else {
          // Fixed-width column: load pages, gather per segment, close readers, assemble chunk.
          const durableVectors = new Array<Vector | undefined>(durableJobs.length);
          const gatherTasks: Array<Promise<void>> = [];
          for (let d = 0; d < durableJobs.length; d++) {
            const job = need(durableJobs[d]);
            const reader = job.readers[c];
            if (reader === null || reader === undefined) {
              durableVectors[d] = missingVector(column, job.positions.length);
              continue;
            }
            const stored = need(job.root?.columns.find((chunk) => chunk.columnId === column.id));
            gatherTasks.push(
              (async () => {
                try {
                  await reader.load(reader.pagesForRows(job.positions));
                  const decimalInt128 = column.type.kind === "decimal" && reader.needsInt128;
                  const decimalSpecials =
                    column.type.kind === "decimal" && reader.hasDecimalSpecials;
                  if (charges !== null) {
                    const gathered =
                      dataBytes(column.type, job.positions.length, 0) +
                      (decimalInt128 ? job.positions.length * 8 : 0) +
                      (decimalSpecials ? job.positions.length : 0) +
                      (stored.statistics.nullCount === 0
                        ? 0
                        : Math.ceil(job.positions.length / 32) * 4) +
                      2 * OBJECT_OVERHEAD_BYTES;
                    if (!budget.allocate(gathered)) throw new ReadDeniedError(shortfall(gathered));
                    charges.gathered += gathered;
                  }
                  const targetData: VectorData =
                    column.type.kind === "decimal" && (decimalInt128 || decimalSpecials)
                      ? {
                          layout: "decimal",
                          scale: column.type.scale === null ? null : Math.max(0, column.type.scale),
                          scales:
                            column.type.scale === null
                              ? new Uint16Array(job.positions.length)
                              : null,
                          coefficients: decimalInt128
                            ? { repr: "int128", limbs: new Uint32Array(job.positions.length * 4) }
                            : { repr: "int64", values: new BigInt64Array(job.positions.length) },
                          specials: decimalSpecials ? new Uint8Array(job.positions.length) : null,
                        }
                      : allocateData(column.type, job.positions.length, 0, "int64");
                  const target: FlatVector = {
                    form: "flat",
                    type: column.type,
                    length: 0,
                    validity:
                      stored.statistics.nullCount === 0
                        ? null
                        : new Uint32Array(Math.ceil(job.positions.length / 32)),
                    data: targetData,
                  };
                  reader.gather(job.positions, target, 0);
                  target.length = job.positions.length;
                  durableVectors[d] = target;
                } finally {
                  job.readers[c] = null;
                  reader.close();
                }
              })(),
            );
          }
          if (gatherTasks.length > 0) {
            const settled = await Promise.allSettled(gatherTasks);
            for (const s of settled) if (s.status === "rejected") throw s.reason;
          }
          vectors.push(buildFixedColumn(c, durableVectors));
          if (charges !== null && charges.gathered > 0) {
            budget.free(charges.gathered);
            charges.gathered = 0;
          }
        }
      }
      return finalize(vectors);
    };

    return runDurable()
      .catch(unwind)
      .finally(() => {
        closeAllReaders();
        release();
      });
  } catch (error) {
    // If an earlier segment already started an async root read before a later segment threw
    // synchronously (e.g. a peeked root hit ParseBudgetError), settle every started read before
    // freeing charges and unborrowing memtables so retries start with zero leaked bytes.
    const started = durableJobs
      .map((job) => job.rootPromise)
      .filter((p): p is Promise<GroupRoot> => p !== null);
    if (started.length > 0) {
      return Promise.allSettled(started)
        .then(() => unwind(error))
        .finally(release);
    }
    release();
    return unwind(error);
  }
}

/**
 * Reads (and keeps, as `readRows` does) the group roots of the durable segments `rowIds` are in,
 * charged to `budget`. Replay reads them in a step of their own before the rows, so that a denied
 * rows read is retried with the same need (a root read by a denied attempt stays held).
 */
export function readRowRoots(
  table: TableSnapshotImpl,
  rowIds: readonly number[],
  budget: ByteBudget,
): MaybePromise<void> {
  const pending: Array<Promise<unknown>> = [];
  const seen = new Set<number>();
  try {
    for (const rowId of rowIds) {
      const segmentIndex = Math.floor(table.locator(rowId) / 65_536);
      if (seen.has(segmentIndex)) continue;
      seen.add(segmentIndex);
      const segment = table.segments[segmentIndex];
      if (segment === undefined) throw new RangeError("A row id names no segment");
      if (segment.kind === "memory") {
        const memtable = (segment as unknown as { memtable: Memtable }).memtable;
        if (memtable.published === null) continue;
        const root = groupRootOf(memtable.published.groupRoot, budget);
        if (root instanceof Promise) pending.push(root);
        continue;
      }
      const root = segment.root(budget);
      if (root instanceof Promise) pending.push(root);
    }
  } catch (error) {
    if (pending.length > 0) {
      return Promise.allSettled(pending).then(() => {
        throw error;
      });
    }
    throw error;
  }
  if (pending.length === 0) return;
  // Settled before the first refusal is thrown, as readRows is.
  return Promise.allSettled(pending).then((settled) => {
    for (const result of settled) if (result.status === "rejected") throw result.reason;
  });
}

const BACKFILL_CHUNK_ROWS = 4096;

/** Rows a scan looks for by the value of one column. */
export interface SoughtRows {
  readonly columnId: number;
  readonly predicate: Extract<ColumnPredicate, { readonly op: "in" }>;
  /** Between two reads: yields when it is due, and refuses a caller that has ended. */
  readonly pause: () => MaybePromise<void>;
}

/**
 * The rows of a memtable chunk's column that hold the one value sought (a NULL's slot may be among
 * them). Null where the caller compares every row's key instead.
 */
function soughtRowsOf(vector: Vector, { predicate }: SoughtRows): Uint16Array | null {
  const [value] = predicate.values;
  if (predicate.values.length !== 1 || vector.form !== "flat") return null;
  const { data, length } = vector;
  const found = new Uint16Array(length);
  let count = 0;
  if (data.layout === "varlen" && value instanceof Uint8Array) {
    count = findBytes(data.bytes, data.offsets, value, 0, length, found, 0, 0);
  } else if (data.layout === "i32" || (data.layout === "int64" && data.values.repr === "safe")) {
    const values = data.layout === "i32" ? data.values : data.values.values;
    const sought = Number(value);
    for (let row = 0; row < length; row++) if (values[row] === sought) found[count++] = row;
  } else return null;
  return found.subarray(0, count);
}

/** Stored bytes of the sought column read at once. */
const SOUGHT_READ_BYTES = 512 * 1024;

/**
 * The positions from `first` on, ascending, where a stored column matches. Null when its type is
 * not compared as stored: the caller reads every row.
 */
async function soughtPositions(
  reader: ChunkReader,
  { predicate, pause }: SoughtRows,
  first: number,
  rowCount: number,
  readWithBudget: <T>(read: () => MaybePromise<T>) => MaybePromise<T>,
): Promise<Uint16Array | null> {
  const compiled = reader.compilePredicate(predicate);
  if (compiled === null) return null;
  const pages = reader.pagesMatching(compiled, first, rowCount);
  const found: Uint16Array[] = [];
  let total = 0;
  if (pages.length > 1 && reader.isDictionaryRange(first, rowCount)) {
    await readWithBudget(() => reader.loadDictionary());
    if (!(await readWithBudget(() => reader.dictionaryHolds(compiled)))) return new Uint16Array(0);
  }
  for (let at = 0; at < pages.length;) {
    const batch: number[] = [];
    let bytes = 0;
    while (at < pages.length && (batch.length === 0 || bytes < SOUGHT_READ_BYTES)) {
      const page = need(pages[at++]);
      bytes += need(reader.directory.pages[page]).length;
      batch.push(page);
    }
    await readWithBudget(() => reader.load(batch));
    for (const page of batch) {
      const { firstRow, rowCount: rows } = need(reader.directory.pages[page]);
      const from = Math.max(first, firstRow);
      const to = Math.min(rowCount, firstRow + rows);
      const out = new Uint16Array(to - from);
      const count = await readWithBudget(() => reader.select(compiled, from, to, out));
      if (count === 0) continue;
      found.push(out.subarray(0, count));
      total += count;
    }
    reader.release(batch);
    const paused = pause();
    if (paused instanceof Promise) await paused;
  }
  const positions = new Uint16Array(total);
  let length = 0;
  for (const part of found) {
    positions.set(part, length);
    length += part.length;
  }
  return positions;
}

/**
 * Sequentially scans every live row of `table`, reading ONLY the columns in `wanted` (every other
 * column is a zero-copy constant placeholder). Opens durable `ChunkReader`s once per segment per
 * indexed column, borrows in-memory chunks directly without copying, and yields contiguous
 * `baseRowId` whenever a chunk has no deletions.
 *
 * With `sought`, rows it cannot match may be left out, and stored data without a match is not read
 * where the statistics or the dictionary of a group say so.
 */
export async function scanProjectedSegments(
  table: TableSnapshotImpl,
  wanted: ReadonlySet<number>,
  readWithBudget: <T>(read: () => MaybePromise<T>) => MaybePromise<T>,
  onChunk: (
    vectors: readonly Vector[],
    rows: Uint16Array | null,
    rowIds: readonly number[] | number,
    count: number,
  ) => MaybePromise<void>,
  sought: SoughtRows | null = null,
): Promise<void> {
  const columns = table.columns;
  const shared = table.snapshot.shared;
  const budget = shared.budget;
  const directories = directoryCacheFor(shared.space);
  const wantedIndices: number[] = [];
  for (let c = 0; c < columns.length; c++) {
    const col = columns[c];
    if (col !== undefined && wanted.has(col.id)) wantedIndices.push(c);
  }
  for (const segment of table.segments) {
    if (segment.liveRowCount === 0) continue;
    const deletions = await readWithBudget(() => segment.deletions());
    const segFirstRowId = table.rowId(segment.index * 65_536);
    if (segment.kind === "memory") {
      const memtable = (segment as unknown as { memtable: Memtable }).memtable;
      /** Rows read from the memtable: a flush may publish it while a chunk's caller waits. */
      let scanned = 0;
      if (memtable.published === null) {
        const chunkCount = Math.ceil(segment.rowCount / MEMORY_CHUNK_ROWS);
        const colMap = wantedIndices.map((c) => {
          const column = need(columns[c]);
          return memtable.schemaVersion === table.schemaVersion
            ? c
            : memtable.columns.findIndex((stored) => stored.id === column.id);
        });
        for (let chunk = 0; chunk < chunkCount; chunk++) {
          if ((memtable.published as Memtable["published"]) !== null) break;
          const basePos = chunk * MEMORY_CHUNK_ROWS;
          const chunkLen = Math.min(MEMORY_CHUNK_ROWS, segment.rowCount - basePos);
          scanned = basePos + chunkLen;
          memtable.borrow(chunk, -1);
          try {
            const soughtAt = wantedIndices.findIndex((c) => columns[c]?.id === sought?.columnId);
            const held = memtable.chunks[colMap[soughtAt] ?? -1]?.[chunk]?.view(chunkLen);
            const matching =
              sought === null || held === undefined ? null : soughtRowsOf(held, sought);
            const rows = matching?.length ?? chunkLen;
            let deletedCount = 0;
            if (deletions !== null) {
              for (let k = 0; k < rows; k++) {
                if (deletions.isDeleted(basePos + (matching?.[k] ?? k))) deletedCount++;
              }
            }
            if (deletedCount === rows) {
              const paused = sought?.pause();
              if (paused instanceof Promise) await paused;
              continue;
            }
            const vectors: Vector[] = columns.map((column) => missingVector(column, chunkLen));
            for (let wi = 0; wi < wantedIndices.length; wi++) {
              const c = wantedIndices[wi] ?? 0;
              const mc = colMap[wi] ?? -1;
              if (mc < 0) continue;
              const stored = memtable.chunks[mc]?.[chunk];
              if (stored === undefined) throw new RangeError("A memtable row is missing");
              vectors[c] = stored.view();
            }
            if (deletedCount === 0 && matching === null) {
              const out = onChunk(vectors, null, segFirstRowId + basePos, chunkLen);
              if (out instanceof Promise) await out;
            } else {
              const liveCount = rows - deletedCount;
              const liveRows = new Uint16Array(liveCount);
              const liveIds = new Array<number>(liveCount);
              let outIdx = 0;
              for (let k = 0; k < rows; k++) {
                const p = matching?.[k] ?? k;
                if (deletions?.isDeleted(basePos + p) === true) continue;
                liveRows[outIdx] = p;
                liveIds[outIdx] = segFirstRowId + basePos + p;
                outIdx++;
              }
              const out = onChunk(vectors, liveRows, liveIds, liveCount);
              if (out instanceof Promise) await out;
            }
          } finally {
            memtable.unborrow(chunk);
          }
        }
        // The rest of a memtable published meanwhile is in its group, at the same positions.
        if (scanned >= segment.rowCount) continue;
      }
      const root = await readWithBudget(() =>
        groupRootOf(need(memtable.published).groupRoot, budget),
      );
      await scanDurableGroup(
        table,
        root,
        segment.rowCount,
        segFirstRowId,
        deletions,
        wantedIndices,
        directories,
        readWithBudget,
        onChunk,
        sought,
        scanned,
      );
      continue;
    }
    const root = await readWithBudget(() => segment.root(budget));
    await scanDurableGroup(
      table,
      root,
      segment.rowCount,
      segFirstRowId,
      deletions,
      wantedIndices,
      directories,
      readWithBudget,
      onChunk,
      sought,
    );
  }
}

async function scanDurableGroup(
  table: TableSnapshotImpl,
  root: import("../format/manifest.js").GroupRoot,
  rowCount: number,
  segFirstRowId: number,
  deletions: import("../access/snapshot.js").DeletionVector | null,
  wantedIndices: readonly number[],
  directories: ReturnType<typeof directoryCacheFor>,
  readWithBudget: <T>(read: () => MaybePromise<T>) => MaybePromise<T>,
  onChunk: (
    vectors: readonly Vector[],
    rows: Uint16Array | null,
    rowIds: readonly number[] | number,
    count: number,
  ) => MaybePromise<void>,
  sought: SoughtRows | null,
  /** The first row to read (chunk-aligned). */
  first = 0,
): Promise<void> {
  const columns = table.columns;
  const shared = table.snapshot.shared;
  const budget = shared.budget;
  const readers: Array<{
    readonly colIdx: number;
    readonly column: (typeof columns)[number];
    readonly stored: NonNullable<(typeof root.columns)[number]>;
    readonly reader: ChunkReader;
  }> = [];
  const open = async (stored: (typeof root.columns)[number]): Promise<ChunkReader> =>
    readWithBudget(() =>
      ChunkReader.open(shared.space, stored, {
        budget,
        ...(directories === undefined ? {} : { directories }),
      }),
    );
  try {
    /** Null: every row. */
    let matching: Uint16Array | null = null;
    const held = root.columns.find((chunk) => chunk.columnId === sought?.columnId);
    if (
      sought !== null &&
      held !== undefined &&
      held.type.kind === columns.find(({ id }) => id === sought.columnId)?.type.kind
    ) {
      const compiled = compilePredicate(held.type, null, sought.predicate);
      if (compiled !== null && !chunkMayMatch(compiled, root.rowCount, held.statistics)) return;
      const reader = await open(held);
      try {
        matching = await soughtPositions(reader, sought, first, rowCount, readWithBudget);
      } finally {
        reader.close();
      }
      if (matching?.length === 0) return;
    }
    for (const colIdx of wantedIndices) {
      const column = need(columns[colIdx]);
      const stored = root.columns.find((chunk) => chunk.columnId === column.id);
      if (stored === undefined) continue;
      readers.push({ colIdx, column, stored, reader: await open(stored) });
    }
    const last = matching?.length ?? rowCount;
    for (let from = matching === null ? first : 0; from < last; from += BACKFILL_CHUNK_ROWS) {
      const end = Math.min(last, from + BACKFILL_CHUNK_ROWS);
      const span = end - from;
      const at = (k: number): number => (matching === null ? k : (matching[k] ?? 0));
      let deletedCount = 0;
      if (deletions !== null) {
        for (let k = from; k < end; k++) if (deletions.isDeleted(at(k))) deletedCount++;
      }
      if (deletedCount === span) continue;
      const liveCount = span - deletedCount;
      const positions = new Int32Array(liveCount);
      let rowIds: number | number[];
      if (deletedCount === 0 && matching === null) {
        for (let k = 0; k < liveCount; k++) positions[k] = from + k;
        rowIds = segFirstRowId + from;
      } else {
        const ids = new Array<number>(liveCount);
        let k = 0;
        for (let row = from; row < end; row++) {
          const p = at(row);
          if (deletions?.isDeleted(p) === true) continue;
          positions[k] = p;
          ids[k] = segFirstRowId + p;
          k++;
        }
        rowIds = ids;
      }
      const vectors: Vector[] = columns.map((column) => missingVector(column, liveCount));
      for (const entry of readers) {
        const { colIdx, column, stored, reader } = entry;
        vectors[colIdx] = await gatherGroupColumn(
          reader,
          column.type,
          stored.statistics.nullCount,
          positions,
          readWithBudget,
        );
      }
      const out = onChunk(vectors, null, rowIds, liveCount);
      if (out instanceof Promise) await out;
    }
  } finally {
    for (const entry of readers) entry.reader.close();
  }
}

/**
 * Loads the pages and out-of-line large values needed for `positions`, copies them into a fresh
 * `FlatVector` (aliasing nothing in the reader's pages or value leases), and releases the reader's
 * loaded pages and values before returning.
 */
export async function gatherGroupColumn(
  reader: ChunkReader,
  type: PhysicalType,
  nullCount: number,
  positions: Int32Array,
  readWithBudget?: <T>(read: () => MaybePromise<T>) => MaybePromise<T>,
): Promise<FlatVector> {
  const count = positions.length;
  const pageLoad =
    readWithBudget !== undefined
      ? readWithBudget(() => reader.load(reader.pagesForRows(positions)))
      : reader.load(reader.pagesForRows(positions));
  if (pageLoad instanceof Promise) await pageLoad;
  const valueLoad =
    readWithBudget !== undefined
      ? readWithBudget(() => reader.loadValuesOf(positions))
      : reader.loadValuesOf(positions);
  if (valueLoad instanceof Promise) await valueLoad;
  try {
    const bytes = reader.gatherBytes(positions);
    const decimalInt128 = type.kind === "decimal" && reader.needsInt128;
    const decimalSpecials = type.kind === "decimal" && reader.hasDecimalSpecials;
    const targetData: VectorData =
      type.kind === "decimal" && (decimalInt128 || decimalSpecials)
        ? {
            layout: "decimal",
            scale: type.scale === null ? null : Math.max(0, type.scale),
            scales: type.scale === null ? new Uint16Array(count) : null,
            coefficients: decimalInt128
              ? { repr: "int128", limbs: new Uint32Array(count * 4) }
              : { repr: "int64", values: new BigInt64Array(count) },
            specials: decimalSpecials ? new Uint8Array(count) : null,
          }
        : allocateData(type, count, bytes, "int64");
    const target: FlatVector = {
      form: "flat",
      type,
      length: 0,
      validity: nullCount === 0 ? null : new Uint32Array(Math.ceil(count / 32)),
      data: targetData,
    };
    reader.gather(positions, target, 0);
    target.length = count;
    return target;
  } finally {
    reader.release();
  }
}
