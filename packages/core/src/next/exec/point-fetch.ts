/**
 * One statement's reusable fetch of rows by locator: ON CONFLICT DO UPDATE reads conflicting
 * rows with it (exec/modify-upsert.ts).
 *
 * A row of a memory segment is read with the segment's bounded one-row contract directly
 * (`readHint`, then `chunk` per column), sharing one `ReaderMemo` (access/reader-memo.ts) so
 * published memtables reuse their opened group root and column readers across rows.
 *
 * A row (or sorted slice of rows) of a group segment uses the same statement-owned `ReaderMemo`
 * to keep the segment's opened `ChunkPages` readers (and parsed page directories via the owner's
 * metadata caches) and at most one loaded page per column across consecutive fetches. Every byte
 * held by a memo entry and reusable decode target is charged to `memoBudget` (outside the pool's
 * step room) and released on `invalidate`, decline, abort, error or `close`. On any budget
 * refusal the memo is declined and closed, falling back to the ordinary one-row `TableScan`.
 */
import { metadataCachesFor } from "../access/metadata.js";
import { MemoDeclinedError, ReaderMemo, type ReaderMemoEntry } from "../access/reader-memo.js";
import type { ByteBudget, SpaceReader } from "../access/space.js";
import type {
  GroupSegment,
  MemoryReadContext,
  MemorySegment,
  Segment,
  TableSnapshot,
} from "../access/snapshot.js";
import { MEMORY_CHUNK_ROWS } from "../access/snapshot.js";
import type { Grant } from "../memory/governor.js";
import { PageBudgetError } from "../page/reader.js";
import { ReadDeniedError } from "../access/space.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import { ColumnStore } from "./column-store.js";
import { ColumnTarget } from "./column-target.js";
import type { CompileContext } from "./kernels/compile.js";
import { nullParameter } from "./parameters.js";
import { selectedSegment } from "./late-fetch.js";
import { isPromise } from "./pipeline.js";
import { MemoryOutputs } from "./memory-output.js";
import type { ChunkPages, ChunkReads } from "./scan.js";
import type { Pool } from "./spill-pool.js";
import { TableScan } from "./table-scan.js";

/** The one-row read's byte target (as the one-row scan it replaces). */
const POINT_TARGET_BYTES = 16384;
/** Maximum rows decoded in one group-segment batch gather slice. */
const GROUP_BATCH_CAPACITY = 256;

/** Work counters for tests (counts opens, reuses and page loads, never wall time). */
export const pointFetchWork = {
  groupOpens: 0,
  groupReuses: 0,
  groupPageLoads: 0,
  groupPageHits: 0,
  groupBatchFetches: 0,
  scans: 0,
};

function isBudgetRefusal(error: unknown): boolean {
  return (
    error instanceof MemoDeclinedError ||
    error instanceof PageBudgetError ||
    error instanceof ReadDeniedError ||
    (error instanceof Error && error.name === "ParseBudgetError")
  );
}

/**
 * Memo entry for one `GroupSegment`: keeps opened `ChunkPages` readers (sharing parsed
 * directories via `metadataCachesFor(pages)`) and at most one loaded page per column across
 * fetches on the same group segment.
 */
class GroupMemoEntry implements ReaderMemoEntry {
  readonly #readers = new Map<number, ChunkPages | { readonly missing: FlatVector }>();
  readonly #keptPage = new Map<ChunkPages, number>();
  readonly #budget: ByteBudget;
  #rootReady = false;
  #closed = false;

  constructor(
    readonly owner: GroupSegment,
    readonly table: TableSnapshot,
    readonly pages: SpaceReader,
    readonly reads: ChunkReads,
    readonly memo: ReaderMemo,
  ) {
    this.#budget = {
      allocate: (bytes) => memo.budget.allocate(bytes),
      free: (bytes) => {
        memo.budget.free(bytes);
      },
    };
  }

  #isClosed(): boolean {
    return this.#closed;
  }

  async ensureRoot(): Promise<void> {
    if (this.#rootReady) return;
    if (this.#isClosed()) throw new MemoDeclinedError(0);
    // Uses the table snapshot's own budget (cached per segment, released on snapshot close).
    const pending = this.owner.root();
    if (isPromise(pending)) await pending;
    this.#rootReady = true;
  }

  async readerFor(
    columnId: number,
    type: PhysicalType,
  ): Promise<ChunkPages | { readonly missing: FlatVector }> {
    if (this.#isClosed()) throw new MemoDeclinedError(0);
    const existing = this.#readers.get(columnId);
    if (existing !== undefined) return existing;
    await this.ensureRoot();
    const chunk = this.owner.chunk(columnId);
    if (chunk === null) {
      const def = this.table.columns.find((col) => col.id === columnId);
      const entry = { missing: def?.missing ?? nullParameter(type) };
      this.#readers.set(columnId, entry);
      return entry;
    }
    const caches = metadataCachesFor(this.pages);
    const pending = this.reads.open(this.pages, chunk, {
      budget: this.#budget,
      signal: this.memo.signal,
      ...(caches === undefined ? {} : { directories: caches.directories }),
    });
    const reader = isPromise(pending) ? await pending : pending;
    if (this.#isClosed()) {
      reader.close();
      throw new MemoDeclinedError(0);
    }
    this.#readers.set(columnId, reader);
    return reader;
  }

  async decodeRows(
    reader: ChunkPages,
    rows: Uint16Array,
    count: number,
    target: ColumnTarget,
  ): Promise<Vector> {
    if (this.#closed) throw new MemoDeclinedError(0);
    const needed = reader.pagesForRows(rows, 0, count);
    const prev = this.#keptPage.get(reader);
    if (prev !== undefined && !needed.includes(prev)) {
      reader.release([prev]);
      this.#keptPage.delete(reader);
    }
    let toLoad: number[];
    if (prev !== undefined && needed.includes(prev)) {
      pointFetchWork.groupPageHits += 1;
      toLoad = needed.length === 1 ? [] : needed.filter((p) => p !== prev);
    } else {
      toLoad = needed;
    }
    if (toLoad.length > 0) {
      pointFetchWork.groupPageLoads += toLoad.length;
      const loading = reader.load(toLoad);
      if (isPromise(loading)) await loading;
    }
    let loadedLarge = false;
    try {
      if (reader.hasLarge === true && reader.largeValueBytesOf(rows, 0, count) > 0) {
        const vals = reader.loadValuesOf(rows, 0, count);
        if (isPromise(vals)) await vals;
        loadedLarge = true;
      }
      return target.decode(reader, { rows, count });
    } finally {
      if (loadedLarge) reader.releaseValues();
      // Keep at most the last page loaded for the next consecutive row/slice; release all others.
      const keep = needed.length > 0 ? needed[needed.length - 1] : undefined;
      if (needed.length > 1) {
        const drop = needed.slice(0, needed.length - 1);
        reader.release(drop);
      }
      if (keep !== undefined) this.#keptPage.set(reader, keep);
    }
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    for (const [reader, page] of this.#keptPage) {
      reader.release([page]);
    }
    this.#keptPage.clear();
    for (const entry of this.#readers.values()) {
      if (!("missing" in entry)) entry.close();
    }
    this.#readers.clear();
  }
}

export interface PointFetcherOptions {
  /** Catalog column ids to read, in output order, and their types. */
  readonly columns: readonly number[];
  readonly types: readonly PhysicalType[];
  readonly pool: Pool;
  readonly grant: Grant;
  /** The statement's signal: every read and the memo stop with it. */
  readonly signal: AbortSignal;
  readonly reads: ChunkReads;
  readonly context: CompileContext;
  /** What the memo holds is charged here (default: the pool's own charge on the grant). */
  readonly memoBudget?: ByteBudget;
}

export class PointFetcher {
  readonly memo: ReaderMemo;
  readonly #vectors: Vector[];
  readonly #oneRow = new Uint16Array(1);
  readonly #batchPositions = new Uint16Array(GROUP_BATCH_CAPACITY);
  readonly #batchOrder = new Int32Array(GROUP_BATCH_CAPACITY);
  readonly #batchOrigToSorted = new Int32Array(GROUP_BATCH_CAPACITY);
  /**
   * The one-row outputs, kept across fetches: `MemoryOutputs.prepare` reuses its buffers while a
   * row fits them, so consecutive rows allocate nothing. A row is copied into the caller's store
   * (`#append`) before the next fetch prepares them again. Charged as the memo is, until `close`.
   */
  #outputs: MemoryOutputs | null = null;
  /** Reusable 1-row decode targets for group-segment point fetches, charged as the memo is. */
  #groupTargets: ColumnTarget[] | null = null;
  /** Fetches read with the memory contract, and those the memo's budget refused. */
  memoryFetches = 0;
  declines = 0;
  constructor(readonly options: PointFetcherOptions) {
    if (options.columns.length !== options.types.length)
      throw new RangeError("One type per fetched column");
    this.memo = new ReaderMemo(options.memoBudget ?? options.pool.charge, options.signal);
    this.#vectors = new Array<Vector>(options.columns.length);
  }

  #targetMemory(budget: ByteBudget) {
    return {
      take: (bytes: number) => {
        if (!budget.allocate(bytes)) throw new MemoDeclinedError(bytes);
      },
      give: (bytes: number) => {
        budget.free(bytes);
      },
    };
  }

  #groupEntry(source: GroupSegment, table: TableSnapshot, pages: SpaceReader): GroupMemoEntry {
    const existing = this.memo.entry(source);
    if (existing instanceof GroupMemoEntry) {
      pointFetchWork.groupReuses += 1;
      return existing;
    }
    const created = new GroupMemoEntry(source, table, pages, this.options.reads, this.memo);
    this.memo.install(created);
    pointFetchWork.groupOpens += 1;
    return created;
  }

  #rowGroupTargets(): ColumnTarget[] {
    if (this.#groupTargets !== null) return this.#groupTargets;
    const budget = this.options.memoBudget ?? this.options.pool.charge;
    const mem = this.#targetMemory(budget);
    this.#groupTargets = this.options.types.map((type) => new ColumnTarget(type, 1, mem));
    return this.#groupTargets;
  }

  #closeGroupTargets(): void {
    const targets = this.#groupTargets;
    if (targets === null) return;
    this.#groupTargets = null;
    for (const target of targets) target.shrink();
  }

  /** Appends the row `locator` names in `table` to `into` (one row). */
  async fetch(
    table: TableSnapshot,
    pages: SpaceReader,
    locator: number,
    into: ColumnStore,
  ): Promise<void> {
    this.options.signal.throwIfAborted();
    const source = table.segments[locatorSegment(locator)];
    const position = locatorPosition(locator);
    if (!source || position >= source.rowCount)
      throw new RangeError("Conflict locator is outside statement snapshot");
    if (source.kind !== "memory") {
      if (!this.memo.closed) {
        try {
          await this.#fetchGroupOne(table, source, position, pages, into);
          return;
        } catch (error) {
          if (!isBudgetRefusal(error)) {
            this.#closeGroupTargets();
            throw error;
          }
          this.declines += 1;
          this.memo.close();
          this.#closeGroupTargets();
        }
      }
      return this.#scan(table, source, position, pages, into);
    }
    this.memoryFetches += 1;
    const chunk = Math.floor(position / MEMORY_CHUNK_ROWS),
      row = position % MEMORY_CHUNK_ROWS;
    const plain: MemoryReadContext = {
      pages,
      budget: this.options.pool,
      signal: this.options.signal,
    };
    // Kept across steps, so charged where the memo is (outside the pool's step room).
    const outputs = (this.#outputs ??= new MemoryOutputs(
      this.options.types,
      this.options.memoBudget ?? this.options.pool.charge,
    ));
    let vectors: readonly Vector[];
    try {
      if (this.memo.closed) vectors = await this.#read(source, chunk, row, plain, outputs);
      else
        try {
          vectors = await this.#read(source, chunk, row, { ...plain, readers: this.memo }, outputs);
        } catch (error) {
          if (!(error instanceof MemoDeclinedError)) throw error;
          // The memo is optional: give back what it holds and read as an ordinary read.
          this.declines += 1;
          this.memo.close();
          vectors = await this.#read(source, chunk, row, plain, outputs);
        }
    } catch (error) {
      // A failed read may leave its buffers half filled: the next fetch prepares new ones.
      this.#closeOutputs();
      throw error;
    }
    await this.#append(vectors, null, 0, into);
  }

  async #fetchGroupOne(
    table: TableSnapshot,
    source: GroupSegment,
    position: number,
    pages: SpaceReader,
    into: ColumnStore,
  ): Promise<void> {
    const entry = this.#groupEntry(source, table, pages);
    const targets = this.#rowGroupTargets();
    const ids = this.options.columns;
    const types = this.options.types;
    const vectors = this.#vectors;
    this.#oneRow[0] = position;
    for (let c = 0; c < ids.length; c++) {
      const colId = ids[c] ?? -1;
      const type = types[c];
      const target = targets[c];
      if (type === undefined || target === undefined) throw new RangeError("Missing point column");
      const reader = await entry.readerFor(colId, type);
      if ("missing" in reader) {
        vectors[c] = { form: "constant", type, length: 1, value: reader.missing };
      } else {
        vectors[c] = await entry.decodeRows(reader, this.#oneRow, 1, target);
      }
    }
    await this.#append(vectors, null, 0, into);
  }

  /**
   * Batch-fetches `colIndices` (positions in `options.columns`) for `count` distinct group-segment
   * `locators`, sorting by `(segment, position)` so each group segment and column page is opened
   * once per run, then writes rows into `into` in exact original `locators[0..count-1]` order.
   * Returns false if the memo is closed or budget is declined so the caller falls back cleanly.
   */
  async fetchGroupColumns(
    table: TableSnapshot,
    pages: SpaceReader,
    locators: Float64Array,
    count: number,
    colIndices: readonly number[],
    into: ColumnStore,
  ): Promise<boolean> {
    this.options.signal.throwIfAborted();
    if (count === 0) return true;
    if (count > GROUP_BATCH_CAPACITY || this.memo.closed) return false;
    const order = this.#batchOrder;
    for (let i = 0; i < count; i++) order[i] = i;
    // Insertion sort when nearly sorted, else Array sort via tiny view: <= 256 elements.
    const view = order.subarray(0, count);
    view.sort((a, b) => (locators[a] ?? 0) - (locators[b] ?? 0));
    const origToSorted = this.#batchOrigToSorted;
    for (let s = 0; s < count; s++) origToSorted[view[s] ?? 0] = s;

    const types = colIndices.map((idx) => {
      const t = this.options.types[idx];
      if (t === undefined) throw new RangeError("Invalid column index");
      return t;
    });
    const sorted = new ColumnStore(types, this.options.pool, {
      chunkRows: GROUP_BATCH_CAPACITY,
      targetBytes: 65536,
    });
    const targets = types.map(
      (type) => new ColumnTarget(type, count, this.#targetMemory(this.options.pool)),
    );
    const decoded = new Array<Vector>(colIndices.length);
    const positions = this.#batchPositions;
    const ids = this.options.columns;
    try {
      pointFetchWork.groupBatchFetches += 1;
      let runStart = 0;
      while (runStart < count) {
        const firstLoc = locators[view[runStart] ?? 0] ?? -1;
        const segIdx = locatorSegment(firstLoc);
        let runEnd = runStart;
        while (runEnd < count) {
          const loc = locators[view[runEnd] ?? 0] ?? -1;
          if (locatorSegment(loc) !== segIdx) break;
          positions[runEnd - runStart] = locatorPosition(loc);
          runEnd++;
        }
        const runLen = runEnd - runStart;
        const source = table.segments[segIdx];
        if (source?.kind !== "group") return false;
        const entry = this.#groupEntry(source, table, pages);
        for (let k = 0; k < colIndices.length; k++) {
          const colIdx = colIndices[k] ?? -1;
          const colId = ids[colIdx] ?? -1;
          const type = types[k];
          const target = targets[k];
          if (type === undefined || target === undefined)
            throw new RangeError("Missing batch column");
          const reader = await entry.readerFor(colId, type);
          if ("missing" in reader) {
            decoded[k] = { form: "constant", type, length: runLen, value: reader.missing };
          } else {
            decoded[k] = await entry.decodeRows(reader, positions, runLen, target);
          }
        }
        if (sorted.append(decoded, null, 0, runLen) !== runLen) {
          throw new MemoDeclinedError(65536);
        }
        runStart = runEnd;
      }
      const cols = colIndices.map((_, k) => k);
      into.reset(true);
      if (into.appendFrom(sorted, cols, origToSorted, 0, count) !== count) {
        throw new MemoDeclinedError(65536);
      }
      return true;
    } catch (error) {
      if (isBudgetRefusal(error)) {
        this.declines += 1;
        this.memo.close();
        this.#closeGroupTargets();
        into.reset(true);
        return false;
      }
      throw error;
    } finally {
      for (const target of targets) target.shrink();
      sorted.close();
    }
  }

  #closeOutputs(): void {
    const outputs = this.#outputs;
    this.#outputs = null;
    outputs?.close();
  }

  async #read(
    source: MemorySegment,
    chunk: number,
    row: number,
    context: MemoryReadContext,
    outputs: MemoryOutputs,
  ): Promise<readonly Vector[]> {
    const ids = this.options.columns;
    const vectors = this.#vectors;
    if (source.readRow !== undefined) {
      // Sized and filled in one step (`MemorySegment.readRow`).
      const pending = source.readRow(
        { columns: ids, chunk, startRow: row, maxRows: 1, targetBytes: POINT_TARGET_BYTES },
        context,
        (needs) => outputs.prepare(needs),
      );
      const results = isPromise(pending) ? await pending : pending;
      if (results?.length !== ids.length) throw new RangeError("Conflict row disappeared");
      for (let c = 0; c < ids.length; c++) {
        const result = results[c];
        if (result?.firstRow !== row || result.rowCount !== 1)
          throw new RangeError("Conflict row disappeared");
        vectors[c] = result.vector;
      }
      return vectors;
    }
    const pending = source.readHint(
      { columns: ids, chunk, startRow: row, maxRows: 1, targetBytes: POINT_TARGET_BYTES },
      context,
    );
    const hint = isPromise(pending) ? await pending : pending;
    if (hint.rowCount !== 1) throw new RangeError("Conflict row disappeared");
    const out = outputs.prepare(hint.outputs);
    for (let c = 0; c < ids.length; c++) {
      const target = out[c];
      if (target === undefined) throw new RangeError("Missing point output");
      const read = source.chunk(ids[c] ?? -1, chunk, target, row, { hint, context });
      const result = isPromise(read) ? await read : read;
      if (result.firstRow !== row || result.rowCount !== 1)
        throw new RangeError("Conflict row disappeared");
      vectors[c] = result.vector;
    }
    return vectors;
  }

  async #append(
    vectors: readonly Vector[],
    rows: Uint16Array | null,
    row: number,
    into: ColumnStore,
  ): Promise<void> {
    const { pool, grant, signal } = this.options;
    await pool.need(2 * into.appendNeed(vectors, row) + 65536, grant, signal);
    if (into.append(vectors, rows, 0, 1) !== 1)
      throw new RangeError("Conflict row copy was not funded");
  }

  /** A group segment's row: the one-row scan (fallback when the memo is declined). */
  async #scan(
    original: TableSnapshot,
    source: Segment,
    position: number,
    pages: SpaceReader,
    into: ColumnStore,
  ): Promise<void> {
    pointFetchWork.scans += 1;
    const { pool, grant, signal } = this.options;
    const scan = new TableScan({
      table: {
        tableId: original.tableId,
        schemaVersion: original.schemaVersion,
        columns: original.columns,
        liveRowCount: 1,
        segments: [selectedSegment(source, 0, new Uint16Array([position]))],
      },
      columns: this.options.columns,
      filter: null,
      emitLocator: false,
      context: { ...this.options.context, input: this.options.types },
      budget: pool,
      pages,
      reads: this.options.reads,
      boundedMemory: true,
      targetBytes: POINT_TARGET_BYTES,
      rowsNeeded: () => 1,
      loans: {
        borrow: async (bytes) => {
          await pool.need(bytes, grant, signal);
          return { bytes, repay: () => undefined };
        },
      },
    });
    try {
      const item = await scan.next();
      if (!item || (item.batch.selection?.count ?? item.batch.length) !== 1)
        throw new RangeError("Conflict row disappeared");
      try {
        const row = item.batch.selection?.rows[0] ?? 0;
        await this.#append(item.batch.columns, item.batch.selection?.rows ?? null, row, into);
      } finally {
        item.transfer?.release();
      }
    } finally {
      scan.abort();
    }
  }

  /** Gives back everything the memo and the kept outputs hold; later fetches read without the
   * memo. Idempotent. */
  close(): void {
    this.memo.close();
    this.#closeGroupTargets();
    this.#closeOutputs();
  }
}
