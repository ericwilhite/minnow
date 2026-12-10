/**
 * One statement's reusable fetch of single rows by locator: ON CONFLICT DO UPDATE reads each
 * conflicting row, one proposal at a time, with it (exec/modify-upsert.ts).
 *
 * A row of a memory segment is read with the segment's bounded one-row contract directly
 * (`readHint`, then `chunk` per column), not through a `TableScan` built per row. The reads share
 * one `ReaderMemo` (access/reader-memo.ts): a row of a published memtable reuses the group root
 * and column readers the previous fetch opened on the same root, so consecutive conflicting rows
 * cost one page decode each instead of a root parse and a reader open per column per read.
 *
 * Memory: the memo is charged to `memoBudget` (the statement grant's charge, outside the pool's
 * step room, so it never holds a progress loan open) and given back by `close`, which the writer
 * calls at statement end, on abort and on error. A fetch the memo's budget refuses closes the memo
 * and reads again without it. The one-row outputs are kept across fetches on the same charge
 * (their buffers are reused while a row fits) and given back by `close` too.
 * A row of a group segment keeps the one-row scan.
 */
import { MemoDeclinedError, ReaderMemo } from "../access/reader-memo.js";
import type { ByteBudget, SpaceReader } from "../access/space.js";
import type {
  MemoryReadContext,
  MemorySegment,
  Segment,
  TableSnapshot,
} from "../access/snapshot.js";
import { MEMORY_CHUNK_ROWS } from "../access/snapshot.js";
import { PageBudgetError } from "../page/reader.js";
import type { Grant } from "../memory/governor.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import type { PhysicalType } from "../types.js";
import type { Vector } from "../vector/vector.js";
import type { ColumnStore } from "./column-store.js";
import type { CompileContext } from "./kernels/compile.js";
import { selectedSegment } from "./late-fetch.js";
import { isPromise } from "./pipeline.js";
import { MEMORY_OUTPUT_LABEL, MemoryOutputs } from "./memory-output.js";
import { MemoryAdmissionError } from "../memory-values.js";
import type { ChunkReads } from "./scan.js";
import type { Pool } from "./spill-pool.js";
import { TableScan } from "./table-scan.js";

/** A memory read's own call charge, held while it sizes and reads (`MemoryReads.#during`). */
const MEMORY_READ_CALL_BYTES = 1024;
/** Doubling rooms a refused conflict-row read asks for before its refusal stands. */
const READ_RETRIES = 6;

/** The one-row read's byte target (as the one-row scan it replaces). */
const POINT_TARGET_BYTES = 16384;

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
  /**
   * The one-row outputs, kept across fetches: `MemoryOutputs.prepare` reuses its buffers while a
   * row fits them, so consecutive rows allocate nothing. A row is copied into the caller's store
   * (`#append`) before the next fetch prepares them again. Charged as the memo is, until `close`.
   */
  #outputs: MemoryOutputs | null = null;
  /** Fetches read with the memory contract, and those the memo's budget refused. */
  memoryFetches = 0;
  declines = 0;
  constructor(readonly options: PointFetcherOptions) {
    if (options.columns.length !== options.types.length)
      throw new RangeError("One type per fetched column");
    this.memo = new ReaderMemo(options.memoBudget ?? options.pool.charge, options.signal);
    this.#vectors = new Array<Vector>(options.columns.length);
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
    if (source.kind !== "memory") return this.#scan(table, source, position, pages, into);
    this.memoryFetches += 1;
    const chunk = Math.floor(position / MEMORY_CHUNK_ROWS),
      row = position % MEMORY_CHUNK_ROWS;
    const plain: MemoryReadContext = {
      pages,
      budget: this.options.pool,
      signal: this.options.signal,
    };
    // Kept across steps, so charged where the memo is (outside the pool's step room). When that
    // cannot hold this row's outputs, they are this fetch's alone, in the pool's step.
    let step: MemoryOutputs | null = null;
    const read = async (): Promise<readonly Vector[]> => {
      const outputs =
        step ??
        (this.#outputs ??= new MemoryOutputs(
          this.options.types,
          this.options.memoBudget ?? this.options.pool.charge,
        ));
      if (this.memo.closed) return this.#read(source, chunk, row, plain, outputs);
      try {
        return await this.#read(source, chunk, row, { ...plain, readers: this.memo }, outputs);
      } catch (error) {
        if (!(error instanceof MemoDeclinedError)) throw error;
        // The memo is optional: give back what it holds and read as an ordinary read.
        this.declines += 1;
        this.memo.close();
        return this.#read(source, chunk, row, plain, outputs);
      }
    };
    let vectors: readonly Vector[];
    // The read charges its working set to the pool as it goes, and its outputs where they are
    // kept. Refused either, it gives everything back: room for at least what it was refused
    // (doubling), held until the read is done (a free mid-read must not repay the step), then
    // the read again. Past the progress the statement holds, `need` refuses the statement.
    let room = 0;
    try {
      for (let tries = 0; ; tries++) {
        const release = room === 0 ? null : this.options.pool.pinStep();
        try {
          vectors = await read();
          break;
        } catch (error) {
          // A failed read may leave its buffers half filled: the next read prepares new ones.
          this.#closeOutputs();
          step?.close();
          step = null;
          const outputs =
            error instanceof MemoryAdmissionError && error.label === MEMORY_OUTPUT_LABEL;
          if (!(error instanceof PageBudgetError || outputs) || tries >= READ_RETRIES) throw error;
          room = Math.max(error.bytes + MEMORY_READ_CALL_BYTES, 2 * room);
          if (outputs) step = new MemoryOutputs(this.options.types, this.options.pool);
        } finally {
          release?.();
        }
        await this.options.pool.need(room, this.options.grant, this.options.signal);
      }
      await this.#append(vectors, null, 0, into);
    } finally {
      // Step outputs go back once the row is copied, so the step's loan can be repaid.
      step?.close();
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
    // `appendNeed` bounds the copy itself (its chunk and arena growth): a second copy's worth
    // would only push a wide row's step past the progress the statement holds.
    await pool.need(into.appendNeed(vectors, row) + 65536, grant, signal);
    if (into.append(vectors, rows, 0, 1) !== 1)
      throw new RangeError("Conflict row copy was not funded");
  }

  /** A group segment's row: the one-row scan. */
  async #scan(
    original: TableSnapshot,
    source: Segment,
    position: number,
    pages: SpaceReader,
    into: ColumnStore,
  ): Promise<void> {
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
    this.#closeOutputs();
  }
}
