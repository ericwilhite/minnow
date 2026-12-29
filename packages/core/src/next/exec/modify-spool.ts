/** Bounded modification-input spool: retire read reservations before the writer can wait. */
import type { Grant } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import type { Batch, Vector } from "../vector/vector.js";
import type { SpillService } from "../spill/contract.js";
import type { ByteCharge } from "../vector/varlen.js";
import { releaseIdle } from "./admission.js";
import { ColumnStore, columnStoreFixedBytes } from "./column-store.js";
import { ensurePoolRoom } from "./row-expr-host.js";
import { Charge, Pool, SpillIo } from "./spill-pool.js";
import { PageWriter, SpillFiles } from "./spill-pages.js";
import { RecursiveTape } from "./recursive-tape.js";
import { sortRowView, SORT_ROW_VIEW_BYTES } from "./sort-row.js";
import { pushAndWait, type Operator, type Transfer } from "./pipeline.js";

export const modifySpoolBytes = (columns: number): number => 262144 + columns * 8192;
/** Spill write-batch allowance kept on the modify grant outside `Pool` (matches `SPILL_BATCH_BYTES`). */
export const MODIFY_SPOOL_BATCH_BYTES = 262144;
/** Secondary spill write-batch allowance when a `RETURNING` spool runs alongside the input spool. */
export const MODIFY_SPOOL_RETURN_BATCH_BYTES = 65536;
/** Working headroom kept inside `Pool` before borrowing surplus room for a spill batch buffer. */
const SPOOL_POOL_KEEP_BYTES = 160 * 1024;
/** The pool step one wide row takes in `#append`: its encoded page twice (the page and its
 * copy) and a working page. The statement's result progress lane is sized from it (run.ts). */
export function wideRowStepBytes(valueBytes: number, columns: number): number {
  return 2 * PageWriter.oneRowBound(valueBytes, columns) + 65536;
}

/** Rows a write step takes at most: a memtable chunk (write/columns.ts `MEMORY_CHUNK_ROWS`). */
const STEP_ROWS = 2048;
/** Rows a spool's chunk holds by default. */
const SPOOL_ROWS = 256;

/** What a step's chunk may take of the pool, beside each column's own share (`modifySpoolBytes`). */
const STEP_CHUNK_BYTES = 32768;

/**
 * Rows a spool of `types` holds a chunk, for a writer that takes a whole step at once: a step's
 * where a chunk of the input is narrow enough for the pool, else the default. The writer's cost a
 * batch (a row read, an admitted step, an undo record, an index-order merge) is then paid once a
 * step; the writer itself holds fewer old rows of a wide table at once (write/transaction.ts
 * `#inSteps`).
 */
export function stepSpoolRows(types: readonly PhysicalType[]): number {
  return columnStoreFixedBytes(types, STEP_ROWS) <= 8192 * types.length + STEP_CHUNK_BYTES
    ? STEP_ROWS
    : SPOOL_ROWS;
}

const RESOLVED: Promise<void> = Promise.resolve();

export class ModifySpool implements Operator {
  readonly #grant: Grant;
  readonly #pool: Pool;
  readonly #files: SpillFiles;
  readonly #pages: PageWriter;
  readonly #io: SpillIo;
  readonly #tape: RecursiveTape;
  readonly #store: ColumnStore;
  readonly #views: number;
  readonly #spillOnFinish: boolean;
  #spilled = false;
  #pending: Promise<void> | null = null;
  #closing: Promise<void> | null = null;
  #sealed = false;
  /** Rows appended; a producer-phase handoff requires none (see handoff). */
  #rows = 0;
  readonly #ownsPool: boolean;
  #readMultiplier = 1;
  constructor(
    readonly types: readonly PhysicalType[],
    grant: Grant,
    spill: SpillService,
    queryId: number,
    readonly signal: AbortSignal,
    sharedPool?: Pool,
    readMultiplier = 1,
    onRefuse?: (missing: number, available: number) => never,
    chunkRows = SPOOL_ROWS,
    spillOnFinish = false,
  ) {
    this.#grant = grant;
    const charge = new Charge(grant);
    const pool = sharedPool ?? new Pool(charge, modifySpoolBytes(types.length));
    this.#pool = pool;
    this.#ownsPool = sharedPool === undefined;
    this.#readMultiplier = readMultiplier;
    this.#spillOnFinish = spillOnFinish;
    // Fund spill write batching from reserved/free grant credit first; if a bounded grant has
    // none left, borrow idle base-pool surplus (never while a progress loan is active, and
    // keeping working room for ColumnStore + PageWriter so normal steps do not borrow loans).
    let poolBatchBytes = 0;
    const spillBudget: ByteCharge = {
      allocate(bytes: number): boolean {
        if (charge.allocate(bytes)) return true;
        if (!pool.owes && pool.allocate(bytes, SPOOL_POOL_KEEP_BYTES)) {
          poolBatchBytes += bytes;
          return true;
        }
        return false;
      },
      free(bytes: number): void {
        const fromPool = Math.min(bytes, poolBatchBytes);
        if (fromPool > 0) {
          poolBatchBytes -= fromPool;
          pool.free(fromPool);
        }
        const fromGrant = bytes - fromPool;
        if (fromGrant > 0) charge.free(fromGrant);
      },
    };
    this.#files = new SpillFiles(spill, queryId, spillBudget);
    this.#pages = new PageWriter(pool, 16384);
    this.#io = new SpillIo(
      pool,
      this.#files,
      this.#pages,
      {
        grant,
        queryId,
        signal,
        ...(onRefuse === undefined
          ? {}
          : { need: (bytes) => ensurePoolRoom(pool, grant, bytes, signal, onRefuse) }),
      },
      () => signal.throwIfAborted(),
    );
    this.#tape = new RecursiveTape(this.#io, 0);
    this.#store = new ColumnStore(types, pool, { chunkRows, targetBytes: 65536 });
    this.#views = types.length * SORT_ROW_VIEW_BYTES;
    if (!pool.allocate(this.#views))
      throw new RangeError("Modification input views were not admitted");
  }
  push(batch: Batch, transfer?: Transfer): "ready" | "blocked" {
    const count = batch.selection?.count ?? batch.length;
    let start = 0;
    if (!this.#sealed && this.#pending === null && !this.signal.aborted) {
      start =
        count === 0
          ? 0
          : this.#store.append(batch.columns, batch.selection?.rows ?? null, 0, count);
      if (start === count) {
        this.#rows += count;
        transfer?.release();
        return "ready";
      }
      this.#rows += start;
    }
    const prev = this.#pending;
    const tracked = (
      prev ? prev.then(() => this.#append(batch, start, count)) : this.#append(batch, start, count)
    ).finally(() => {
      if (this.#pending === tracked) this.#pending = null;
      transfer?.release();
    });
    this.#pending = tracked;
    return "blocked";
  }
  ready(): Promise<void> {
    return this.#pending ?? RESOLVED;
  }
  async #flush(): Promise<void> {
    if (this.#store.rows === 0) return;
    this.#spilled = true;
    const oversized = PageWriter.encodedBytes(this.#store.vectors(), this.#store.rows) > 65536;
    await this.#tape.append(this.#store.vectors(), this.#store.rows);
    this.#io.reset(this.#store);
    this.#pages.shrinkIf(oversized || this.#pool.owes);
  }
  async #append(batch: Batch, start: number, count: number): Promise<void> {
    if (this.#sealed) throw new TypeError("Modification input spool is sealed");
    this.#rows += count - start;
    let at = start;
    if (start > 0) await this.#flush();
    while (at < count) {
      this.signal.throwIfAborted();
      const copied = this.#store.append(
        batch.columns,
        batch.selection?.rows ?? null,
        at,
        count - at,
      );
      at += copied;
      if (this.#store.rows === 1 && PageWriter.encodedBytes(this.#store.vectors(), 1) > 65536)
        await this.#flush();
      if (at === count) break;
      await this.#flush();
      const row = batch.selection?.rows[at] ?? at;
      if (this.#store.appendNeed(batch.columns, row) > 65536) {
        this.#spilled = true;
        const views = batch.columns.map((column) => sortRowView(column, row));
        // Preflight the complete encode step before borrowing: a wide row gets one loan.
        await this.#io.need(2 * PageWriter.encodedBytes(views, 1) + 65536);
        await this.#tape.append(views, 1);
        this.#pages.shrinkIf(true);
        at++;
      } else if (copied === 0) {
        // A denied small row must obtain a complete step before retry, never spin.
        await this.#io.need(2 * this.#store.appendNeed(batch.columns, row) + 65536);
      }
    }
  }
  async finish(): Promise<void> {
    await this.#pending;
    if (this.#spilled || (this.#spillOnFinish && this.#store.rows > 0)) {
      await this.#flush();
      this.#store.close();
      this.#pages.shrinkIf(true);
    } else if (this.#store.rows === 0) {
      this.#store.close();
    }
    this.#sealed = true;
  }
  async drain(sink: Operator, trimBeforePush = false): Promise<void> {
    if (!this.#sealed) throw new TypeError("Modification input spool is not sealed");
    const emit = async (columns: readonly Vector[], length: number) => {
      if (trimBeforePush) {
        this.#pool.trimStep();
        releaseIdle(this.#grant);
      }
      await pushAndWait(sink, { columns, length, selection: null });
      return true;
    };
    if (!this.#spilled) {
      try {
        if (this.#store.rows > 0) await emit(this.#store.vectors(), this.#store.rows);
      } finally {
        this.#store.close();
        if (trimBeforePush) {
          this.#pool.trimStep();
          releaseIdle(this.#grant);
        }
      }
    } else {
      await (this.#pending = this.#tape.each(
        this.types,
        emit,
        this.#readMultiplier === 1
          ? undefined
          : (bytes) => this.#io.need(Math.ceil(this.#readMultiplier * bytes)),
      ));
      this.#pending = null;
    }
    await sink.finish();
  }
  /**
   * A producer phase hands off (exec/plan.ts phases). A producer's ancestors stay empty while it
   * spools, and the modification root is an ancestor of every producer, so rows reach this spool
   * only after the last cut: it holds none here. Its buffers sit on the result reservation that
   * the handoff parks idle, so they are released now; the next phase builds its own spool.
   */
  async handoff(): Promise<void> {
    await this.#pending;
    if (this.#rows !== 0)
      throw new Error("Modification input reached its spool before a producer phase handoff");
    await this.close();
  }
  abort(): void {
    /* The execution aborts signal; close fences outstanding spill I/O. */
  }
  close(): Promise<void> {
    return (this.#closing ??= (async () => {
      await this.#pending?.catch(() => undefined);
      try {
        await this.#tape.close();
        await this.#files.closeAll();
      } finally {
        this.#store.close();
        this.#pages.close();
        this.#pool.free(this.#views);
        if (this.#ownsPool) this.#pool.close();
      }
    })());
  }
}

/**
 * Streaming handoff for a pure batch insert/upsert that feeds its writer directly without
 * spooling. Keeps `QueryExecution`'s spool lifecycle (`finish` -> `drain` -> `close`) without
 * calling `ModifySpool.prototype.push` or allocating spill/store state.
 */
export function directModifyHandoff(writer: Operator): {
  readonly sink: Operator;
  readonly spool: ModifySpool;
} {
  const sink: Operator = {
    push: (batch, transfer) => writer.push(batch, transfer),
    ready: () => writer.ready(),
    finish: () => writer.ready(),
    abort: (reason) => writer.abort(reason),
  };
  const spool = {
    finish: () => writer.ready(),
    drain: (target: Operator) => Promise.resolve(target.finish()),
    handoff: () => writer.ready(),
    abort: (reason: unknown) => writer.abort(reason),
    close: () => Promise.resolve(),
  } as unknown as ModifySpool;
  return { sink, spool };
}
