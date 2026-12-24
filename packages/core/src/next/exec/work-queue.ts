/**
 * One work table of a recursion: the rows of a level, first in first out, of any column types.
 *
 * ## Memory
 * Rows stay in a charged column store while they fit `limitBytes`, so a level that fits is never
 * written. Past that (or when the grant refuses), the rest of the level goes to scratch pages in
 * append order (`RecursiveTape`). `append` and `each` return a value, not a Promise, while the
 * level is in memory: a chain of one-row levels runs without waiting.
 *
 * The queue owns its grant's one progress loan: a wide row is written alone, and a page of it is
 * read back alone. The two queues of a recursion never share a loan, so one can be read while the
 * other is written.
 */
import type { MaybePromise } from "../access/key-index.js";
import { MemoryAdmissionError, type Grant } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import type { PhysicalType } from "../types.js";
import type { SpillService } from "../spill/contract.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { Batch } from "../vector/vector.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { ColumnStore, columnStoreFixedBytes } from "./column-store.js";
import { UnsupportedPlanError } from "./errors.js";
import { isPromise } from "./pipeline.js";
import { RecursiveTape, type TapeReader } from "./recursive-tape.js";
import { sortRowView, SORT_ROW_VIEW_BYTES } from "./sort-row.js";
import { loanGuardedSpillCharge } from "./spill-charge.js";
import { Charge, Pool, SpillIo } from "./spill-pool.js";
import { PageWriter, SpillFiles } from "./spill-pages.js";

/** Bytes of one value; a column that is not listed varies in width. */
const WIDTH: Readonly<Record<string, number>> = {
  bool: 1,
  int32: 4,
  int64: 8,
  float32: 4,
  float64: 8,
  date: 4,
  time: 8,
  timestamp: 8,
  interval: 16,
  uuid: 16,
};
const PAGE_BYTES = 64 << 10;
/** A row whose page is larger than this is written alone, under a progress loan. */
const WIDE_ROW_BYTES = 64 << 10;
const VARLEN_BYTES = 1024;

export interface WorkLayout {
  /** Rows per chunk, in memory and per page. */
  readonly rows: number;
  /** Varlen bytes of one column in a page. */
  readonly targetBytes: number;
  /** The scratch side: a page being filled, encoded and read. */
  readonly pool: number;
  /** The first chunk of rows in memory. */
  readonly memory: number;
  /** Everything one queue reserves. */
  readonly minimum: number;
}

export function workLayout(types: readonly PhysicalType[]): WorkLayout {
  if (types.length === 0)
    throw new UnsupportedPlanError("a recursive work table without columns", {
      construct: "recursive",
    });
  const variable = types.filter((type) => WIDTH[type.kind] === undefined).length;
  // A decimal's coefficient, scale and class; the offsets of a varlen value.
  const width = types.reduce((sum, type) => sum + (WIDTH[type.kind] ?? 19) + 1, 0);
  let rows = 1;
  while (rows * 2 <= BATCH_ROWS && rows * 2 * width <= PAGE_BYTES) rows *= 2;
  const targetBytes = Math.max(4096, Math.floor(PAGE_BYTES / Math.max(1, variable)));
  const page =
    2 **
    Math.ceil(
      Math.log2(4096 + 256 * types.length + rows * width + (variable > 0 ? PAGE_BYTES : 0)),
    );
  const pool = 5 * page + 65536 + types.length * SORT_ROW_VIEW_BYTES;
  const memory = columnStoreFixedBytes(types, rows, VARLEN_BYTES);
  return { rows, targetBytes, pool, memory, minimum: pool + memory };
}

export interface WorkQueueContext {
  readonly grant: Grant;
  readonly spill: SpillService;
  readonly queryId: number;
  readonly signal?: AbortSignal;
  /** Memory the rows of one level may take before the rest goes to scratch pages. */
  readonly limitBytes: number;
  readonly check: () => void;
  readonly pace: () => Promise<void> | null;
}

/** One pass over the rows of a sealed queue. A batch is lent until the next call. */
export interface WorkReader {
  next(): MaybePromise<Batch | null>;
  /** Not while `next` is at work. */
  close(): void;
}

export class WorkQueue {
  readonly #memory: ColumnStore;
  readonly #layout: WorkLayout;
  readonly #pool: Pool;
  readonly #files: SpillFiles;
  readonly #pages: PageWriter;
  readonly #io: SpillIo;
  #staging: ColumnStore | null = null;
  #tape: RecursiveTape | null = null;
  #rows = 0;
  #poolOpen = true;
  #closing: Promise<void> | null = null;

  constructor(
    readonly types: readonly PhysicalType[],
    readonly id: number,
    readonly context: WorkQueueContext,
  ) {
    const layout = (this.#layout = workLayout(types));
    const { grant } = context;
    const charge = new Charge(grant);
    this.#pool = new Pool(charge, layout.pool);
    const held: ByteCharge = {
      allocate: (bytes) =>
        this.#memory.retainedBytes + bytes <= Math.max(context.limitBytes, layout.memory) &&
        grant.allocate(bytes),
      free: (bytes) => {
        grant.free(bytes);
      },
    };
    this.#memory = new ColumnStore(types, held, {
      chunkRows: layout.rows,
      varlenBytes: VARLEN_BYTES,
    });
    this.#memory.vectors();
    this.#files = new SpillFiles(
      context.spill,
      context.queryId,
      loanGuardedSpillCharge(grant, charge),
    );
    this.#pages = new PageWriter(this.#pool, 16384);
    this.#io = new SpillIo(
      this.#pool,
      this.#files,
      this.#pages,
      {
        grant,
        queryId: context.queryId,
        ...(context.signal === undefined ? {} : { signal: context.signal }),
      },
      context.check,
      context.pace,
    );
  }

  get rows(): number {
    return this.#rows;
  }
  get spilled(): boolean {
    return this.#tape !== null;
  }
  get spilledBytes(): number {
    return this.#files.written;
  }

  /** Copies the active rows of `batch`, to scratch pages from now on if not `inMemory`. */
  append(batch: Batch, inMemory = true): MaybePromise<void> {
    const count = batch.selection?.count ?? batch.length;
    this.#rows += count;
    let done = 0;
    if (inMemory && this.#tape === null) {
      done = this.#memory.append(batch.columns, batch.selection?.rows ?? null, 0, count);
      if (done === count) return;
    }
    return this.#write(batch, done, count);
  }

  /** The rest of a level that memory refused, a page at a time. */
  async #write(batch: Batch, from: number, count: number): Promise<void> {
    const { context } = this;
    this.#tape ??= new RecursiveTape(this.#io, this.id);
    const tape = this.#tape;
    const staging = (this.#staging ??= new ColumnStore(this.types, this.#pool, {
      chunkRows: this.#layout.rows,
      targetBytes: this.#layout.targetBytes,
      varlenBytes: VARLEN_BYTES,
    }));
    const ids = batch.selection?.rows ?? null;
    const guard = retryGuard("work-queue spill");
    let retryNeed = 0;
    let at = from;
    while (at < count) {
      context.check();
      const paced = context.pace();
      if (paced !== null) await paced;
      const copied = staging.append(batch.columns, ids, at, count - at);
      at += copied;
      if (copied > 0) retryNeed = 0;
      if (at === count) return;
      if (staging.rows > 0) await this.#flush(staging, tape);
      const row = ids === null ? at : (ids[at] ?? 0);
      if (staging.appendNeed(batch.columns, row) > WIDE_ROW_BYTES) {
        // One loan covers the row's views and both copies of its page.
        const views = batch.columns.map((column) => sortRowView(column, row));
        await this.#io.need(2 * PageWriter.encodedBytes(views, 1) + 65536);
        await tape.append(views, 1);
        this.#pages.shrinkIf(true);
        retryNeed = 0;
        at++;
      } else if (copied === 0) {
        const need = 2 * staging.appendNeed(batch.columns, row) + 65536;
        const totalNeed = this.#pool.used + need;
        if (retryNeed > 0 && totalNeed <= retryNeed) {
          throw new MemoryAdmissionError(
            "WorkQueue",
            need,
            this.#pool.room,
            "could not fund one queued row after retry",
          );
        }
        guard.round(totalNeed);
        retryNeed = totalNeed;
        await this.#io.need(need);
      }
    }
  }

  async #flush(staging: ColumnStore, tape: RecursiveTape): Promise<void> {
    const wide = PageWriter.encodedBytes(staging.vectors(), staging.rows) > WIDE_ROW_BYTES;
    await tape.append(staging.vectors(), staging.rows);
    this.#io.reset(staging);
    this.#pages.shrinkIf(wide || this.#pool.owes);
  }

  /**
   * Lends the rows in order, a batch at a time, until `visit` answers false. The level can be read
   * again; it takes no more rows until `reset`.
   */
  each(visit: (batch: Batch) => MaybePromise<boolean>): MaybePromise<void> {
    const memory = this.#memory;
    const chunks = Math.ceil(memory.rows / memory.chunkRows);
    const from = (first: number): MaybePromise<void> => {
      for (let k = first; k < chunks; k++) {
        const columns = this.types.map((_, c) => memory.chunk(c, k));
        const more = visit({ length: columns[0]?.length ?? 0, columns, selection: null });
        if (isPromise(more)) return more.then((next) => (next ? from(k + 1) : undefined));
        if (!more) return;
      }
      return this.#tape === null ? undefined : this.#read(this.#tape, visit);
    };
    return from(0);
  }

  async #read(tape: RecursiveTape, visit: (batch: Batch) => MaybePromise<boolean>): Promise<void> {
    if (this.#staging !== null && this.#staging.rows > 0) await this.#flush(this.#staging, tape);
    await tape.each(
      this.types,
      async (columns, length) => visit({ length, columns, selection: null }),
      (bytes) => this.#io.need(2 * bytes + 4096),
    );
  }

  /** Ends the writing for good: the buffers of the writer go back, and `reader` may be used. */
  async seal(): Promise<void> {
    const staging = this.#staging;
    if (this.#tape !== null && staging !== null && staging.rows > 0)
      await this.#flush(staging, this.#tape);
    await this.#files.sealAll();
    staging?.close();
    this.#staging = null;
    this.#pages.close();
    if (this.#tape === null) this.#closePool();
  }

  /**
   * Reads the rows of a sealed queue from the first one. Several readers may be open at once: each
   * reads pages into buffers of its own, and `grow` makes room for one that is larger than what
   * the queue still holds, or throws.
   */
  reader(grow: (bytes: number) => Promise<void>): WorkReader {
    const memory = this.#memory,
      chunks = Math.ceil(memory.rows / memory.chunkRows),
      tape = this.#tape,
      { context } = this;
    let chunk = 0,
      pages: { readonly pool: Pool; readonly reader: TapeReader } | null = null;
    const openPages = (from: RecursiveTape) => {
      const pool = new Pool(this.#pool, 0);
      const io = new SpillIo(
        pool,
        this.#files,
        this.#pages,
        {
          grant: context.grant,
          queryId: context.queryId,
          ...(context.signal === undefined ? {} : { signal: context.signal }),
          need: async (bytes) => {
            const missing = bytes - pool.room;
            if (missing <= 0 || pool.grow(missing)) return;
            await grow(missing);
            if (!pool.grow(missing)) throw new RangeError("A page of rows found no room");
          },
        },
        context.check,
      );
      return { pool, reader: from.reader(this.types, io) };
    };
    return {
      next: () => {
        context.check();
        const k = chunk;
        if (k < chunks) {
          chunk++;
          const columns = this.types.map((_, c) => memory.chunk(c, k));
          return { length: columns[0]?.length ?? 0, columns, selection: null };
        }
        if (tape === null) return null;
        pages ??= openPages(tape);
        return pages.reader
          .next()
          .then((page) =>
            page === null ? null : { length: page.rows, columns: page.columns, selection: null },
          );
      },
      close: () => {
        pages?.reader.release();
        pages?.pool.close();
        pages = null;
      },
    };
  }

  #closePool(): void {
    if (this.#poolOpen) this.#pool.close();
    this.#poolOpen = false;
  }

  /** Empties the queue for the next level. */
  reset(): MaybePromise<void> {
    this.#rows = 0;
    this.#memory.reset();
    const tape = this.#tape;
    if (tape === null) return;
    this.#tape = null;
    if (this.#staging !== null) this.#io.reset(this.#staging);
    return tape.close();
  }

  close(): Promise<void> {
    return (this.#closing ??= (async () => {
      try {
        await this.#tape?.close();
        await this.#files.closeAll();
      } finally {
        this.#tape = null;
        this.#staging?.close();
        this.#memory.close();
        this.#pages.close();
        this.#closePool();
      }
    })());
  }
}
