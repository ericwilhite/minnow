/**
 * Phase-retaining UNION ALL continuation. While a later arm can still cut a producer phase,
 * earlier arms spill into bounded checkpoint chunks rather than pushing into non-checkpointing
 * ancestors (Sort, Aggregate, Limit, ModifySpool, ResultSink). Once no remaining arm can cut,
 * saved chunks stream out in arm order and remaining arms pass straight through.
 */
import { sharedError } from "../errors.js";
import type { Grant } from "../memory/governor.js";
import type { SpillService } from "../spill/contract.js";
import type { PhysicalType } from "../types.js";
import type { Batch } from "../vector/vector.js";
import { RecordCheckpoint } from "./record-checkpoint.js";
import {
  afterYield,
  yieldTask,
  YIELD_INTERVAL_MS,
  type Operator,
  type PushResult,
  type Transfer,
} from "./pipeline.js";
import { Slice } from "./slices.js";
import { PageWriter, SpillFiles } from "./spill-pages.js";
import { Charge, Pool, SpillIo } from "./spill-pool.js";

const unionStopped = sharedError(() => new Error("UNION ALL stopped"));

/** Minimum pool for buffering/replaying UNION ALL arms across a producer-phase cut. */
export function unionAllMinimumBytes(types: readonly PhysicalType[]): number {
  return 262144 + types.length * 8192;
}

export interface UnionAllContext {
  readonly grant: Grant;
  readonly spill: SpillService;
  readonly queryId: number;
  readonly signal: AbortSignal;
  readonly stopped?: () => boolean;
  readonly rowsNeeded?: () => number;
}

/** Only sealed spill files and scalar arm progress survive a phase boundary. */
export class UnionAllCheckpoint {
  readonly restoreLoanSlots = 0;
  readonly #chunks: RecordCheckpoint[];
  #closing: Promise<void> | null = null;
  readonly maxPageBytes: number;
  constructor(
    readonly completedArms: number,
    readonly bufferedRows: number,
    chunks: readonly RecordCheckpoint[],
    readonly priorSpilledBytes: number,
  ) {
    this.#chunks = [...chunks];
    let maxPage = 0;
    for (const chunk of chunks) maxPage = Math.max(maxPage, chunk.maxPageBytes);
    this.maxPageBytes = maxPage;
  }
  /** Additional workspace when restoring/replaying saved pages beyond the base pool. */
  get minimumBytes(): number {
    return this.bufferedRows === 0 ? 0 : 6 * this.maxPageBytes + 64 * 1024;
  }
  /** Progress envelope for downstream consumers receiving replayed rows. */
  get progressBytes(): number {
    return this.bufferedRows === 0 ? 0 : 4 * this.maxPageBytes + 64 * 1024;
  }
  get spilledBytes(): number {
    let written = this.priorSpilledBytes;
    for (const chunk of this.#chunks) written += chunk.files.written;
    return written;
  }
  /** Transfer chunk ownership to a restored operator so closing this wrapper is a no-op. */
  detach(): RecordCheckpoint[] {
    return this.#chunks.splice(0);
  }
  close(): Promise<void> {
    return (this.#closing ??= Promise.allSettled(
      this.#chunks.splice(0).map((chunk) => chunk.close()),
    ).then((results) => {
      const errors = results
        .filter((r): r is PromiseRejectedResult => r.status === "rejected")
        .map((r) => r.reason as unknown);
      if (errors.length) throw new AggregateError(errors, "UNION ALL checkpoint close failed");
    }));
  }
}

export class UnionAllOperator {
  readonly armSink: Operator;
  readonly streamSink: Operator;
  readonly profile = { spilledBytes: 0, spillPasses: 0 };
  readonly #pool: Pool;
  readonly #files: SpillFiles;
  readonly #pages: PageWriter;
  readonly #io: SpillIo;
  readonly #slice = new Slice(YIELD_INTERVAL_MS);
  #priorChunks: RecordCheckpoint[] = [];
  #currentChunk: RecordCheckpoint | null = null;
  #completedArms = 0;
  #bufferedRows = 0;
  #priorSpilled = 0;
  #flushed = false;
  #pending: Promise<void> = Promise.resolve();
  #disposed: Promise<void> | null = null;
  #aborted = false;
  #reason: unknown;
  readonly closed: Promise<void>;
  #resolveClosed!: () => void;
  #rejectClosed!: (reason: unknown) => void;

  constructor(
    readonly types: readonly PhysicalType[],
    readonly context: UnionAllContext,
    readonly downstream: Operator,
  ) {
    this.closed = new Promise<void>((resolve, reject) => {
      this.#resolveClosed = resolve;
      this.#rejectClosed = reject;
    });
    this.closed.catch(() => undefined);
    const charge = new Charge(context.grant);
    let pool: Pool | null = null,
      pages: PageWriter | null = null;
    try {
      pool = new Pool(charge, unionAllMinimumBytes(types));
      this.#files = new SpillFiles(context.spill, context.queryId, {
        allocate: () => false,
        free: () => {
          throw new Error("Unbuffered UNION ALL freed a write cache");
        },
      });
      pages = new PageWriter(pool, 16 * 1024);
      this.#pool = pool;
      this.#pages = pages;
      this.#io = new SpillIo(
        pool,
        this.#files,
        pages,
        { grant: context.grant, queryId: context.queryId, signal: context.signal },
        () => this.#check(),
        () => this.#pace(),
      );
    } catch (error) {
      pages?.close();
      pool?.close();
      throw error;
    }
    this.armSink = {
      push: (batch, transfer) => this.#pushBuffered(batch, transfer),
      ready: () => this.#pending,
      finish: () => this.#pending,
      abort: (reason) => this.abort(reason),
    };
    this.streamSink = {
      get reclassifiesTransfers() {
        return downstream.reclassifiesTransfers === true;
      },
      push: (batch, transfer) => downstream.push(batch, transfer),
      ready: () => downstream.ready(),
      finish: () => undefined,
      abort: (reason) => this.abort(reason),
    };
  }

  get completedArms(): number {
    return this.#completedArms;
  }

  get bufferedRows(): number {
    return this.#bufferedRows;
  }

  get flushed(): boolean {
    return this.#flushed;
  }

  get stopped(): boolean {
    return (
      this.context.stopped?.() === true ||
      (!this.#flushed && this.#bufferedRows >= (this.context.rowsNeeded?.() ?? Infinity))
    );
  }

  restore(saved: UnionAllCheckpoint): void {
    this.#completedArms = saved.completedArms;
    this.#bufferedRows = saved.bufferedRows;
    this.#priorSpilled = saved.priorSpilledBytes;
    this.#priorChunks = saved.detach();
  }

  async completeArm(): Promise<void> {
    await this.#pending;
    this.#check();
    this.#completedArms++;
  }

  async checkpoint(): Promise<UnionAllCheckpoint> {
    await this.#pending;
    this.#check();
    const chunks = this.#priorChunks.splice(0);
    if (this.#currentChunk !== null) {
      const current = this.#currentChunk;
      this.#currentChunk = null;
      await current.seal();
      chunks.push(current);
    }
    return new UnionAllCheckpoint(
      this.#completedArms,
      this.#bufferedRows,
      chunks,
      this.#priorSpilled + this.#files.written,
    );
  }

  /** Replay all buffered arm chunks into downstream in arm order before direct streaming. */
  async flushToDownstream(): Promise<void> {
    await this.#pending;
    this.#check();
    if (this.#currentChunk !== null) {
      const current = this.#currentChunk;
      this.#currentChunk = null;
      await current.seal();
      this.#priorChunks.push(current);
    }
    this.#flushed = true;
    let stopped = false;
    while (this.#priorChunks.length > 0) {
      const chunk = this.#priorChunks.shift();
      if (!chunk) continue;
      try {
        if (!stopped && !this.context.stopped?.()) {
          if (chunk.files.written > 0) this.profile.spillPasses++;
          try {
            await chunk.read(
              this.#io,
              async (columns, length) => {
                if (this.context.stopped?.()) throw unionStopped();
                if (this.downstream.push({ columns, length, selection: null }) === "blocked")
                  await this.downstream.ready();
              },
              chunk.maxPageBytes ? 4 * chunk.maxPageBytes + 64 * 1024 : 0,
            );
          } catch (error) {
            if (error === unionStopped()) stopped = true;
            else throw error;
          }
        }
      } finally {
        this.#priorSpilled += chunk.files.written;
        await chunk.close();
      }
    }
    this.profile.spilledBytes = this.#priorSpilled + this.#files.written;
  }

  async finish(): Promise<void> {
    try {
      await this.flushToDownstream();
      this.#check();
      await this.downstream.finish();
    } finally {
      await this.#dispose();
    }
  }

  /** Retire buffers at a phase cut without finishing downstream or closing checkpointed chunks. */
  async retire(): Promise<void> {
    await this.#dispose();
  }

  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    try {
      this.downstream.abort(reason);
    } finally {
      this.#pending
        .catch(() => undefined)
        .then(() => this.#dispose())
        .catch(() => undefined);
    }
  }

  #pushBuffered(batch: Batch, transfer?: Transfer): PushResult {
    const count = batch.selection?.count ?? batch.length;
    if (count === 0) {
      transfer?.release();
      return "ready";
    }
    this.#pending = this.#append(batch).finally(() => transfer?.release());
    return "blocked";
  }

  async #append(batch: Batch): Promise<void> {
    this.#check();
    const limit = this.context.rowsNeeded?.() ?? Infinity;
    if (this.context.stopped?.() || this.#bufferedRows >= limit) return;
    const chunk = (this.#currentChunk ??= new RecordCheckpoint(
      this.#io,
      this.context.spill,
      this.types,
    ));
    if (batch.selection === null) {
      const take = Math.min(batch.length, Math.max(0, limit - this.#bufferedRows));
      if (take > 0) {
        await chunk.write(batch.columns, 0, take);
        this.#bufferedRows += take;
      }
      return;
    }
    const { rows, count } = batch.selection;
    for (let k = 0; k < count; k++) {
      this.#check();
      if (this.context.stopped?.() || this.#bufferedRows >= limit) break;
      const row = rows[k];
      if (row === undefined) continue;
      await chunk.write(batch.columns, row, 1);
      this.#bufferedRows++;
    }
  }

  #check(): void {
    if (this.#aborted) throw this.#reason;
    this.context.signal.throwIfAborted();
  }

  #pace(): Promise<void> | null {
    this.#check();
    return this.#slice.due()
      ? yieldTask().then(() => {
          afterYield(this.#slice.clock);
          this.#check();
        })
      : null;
  }

  #dispose(): Promise<void> {
    return (this.#disposed ??= (async () => {
      await this.#pending.catch(() => undefined);
      const closing: Array<Promise<void>> = [];
      if (this.#currentChunk !== null) {
        const current = this.#currentChunk;
        this.#currentChunk = null;
        closing.push(current.close());
      }
      for (const chunk of this.#priorChunks.splice(0)) closing.push(chunk.close());
      closing.push(this.#files.closeAll());
      const settled = await Promise.allSettled(closing);
      this.#pages.close();
      this.#pool.close();
      const errors = settled
        .filter((r): r is PromiseRejectedResult => r.status === "rejected")
        .map((r) => r.reason as unknown);
      if (errors.length) throw new AggregateError(errors, "UNION ALL cleanup failed");
    })().then(
      () => this.#resolveClosed(),
      (error: unknown) => {
        this.#rejectClosed(error);
        throw error;
      },
    ));
  }
}
