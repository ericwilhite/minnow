/** Owned, compact result frames. Borrowed input is copied; authorized dedicated input stays charged through frame credit. */
import { ownedController } from "../signals.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { allocatableFree } from "./row-expr-host.js";
import type { MaybePromise } from "../access/key-index.js";
import {
  OBJECT_OVERHEAD_BYTES,
  ValueTooLargeError,
  bigintBytes,
  type Grant,
  type Loan,
} from "../memory/governor.js";
import { type PhysicalType } from "../types.js";
import { BATCH_ROWS, type Batch, type FlatVector } from "../vector/vector.js";
import {
  ResultDictionaries,
  type DictionaryPlan,
  type DictionaryFrame,
} from "./result-dictionaries.js";
import { ResultBuffers, takeResultBuffers } from "./result-buffer.js";
import { ownedResultColumns } from "./result-owned.js";
import { ColumnStore, columnStoreFixedBytes } from "./column-store.js";
import { slotOf, validAt } from "./kernels/vectors.js";
import {
  abortable,
  afterYield,
  clockFor,
  yieldTask,
  YIELD_INTERVAL_MS,
  type TaskClock,
  type Operator,
  type PushResult,
  type Transfer,
} from "./pipeline.js";
import {
  frameByteLength,
  frameTransferList,
  RESULT_FRAME_TARGET_BYTES,
  ResultChannel,
  type WireVector,
} from "./result.js";
import { materializePackedFrame, planPackedFrame, resolvePackColumns } from "./result-pack.js";

interface FrameStore extends DictionaryFrame {
  readonly store: ColumnStore | null;
  columns: WireVector[] | null;
  metadata: boolean;
  loan: Loan | null;
  freed: boolean;
  returned: (() => void) | null;
}

export interface ResultSinkOptions {
  readonly deferEnd?: boolean;
  readonly maxRows?: number | null;
  /** Test clock only; production uses the worker's task clock, without starting a slice. */
  readonly now?: () => number;
  /** Classifies a single-row result frame refusal when neither grant growth nor step loan fits. */
  readonly onRefuse?: (needed: number, available: number) => never;
}

/** Frame wrappers coexist with a source's already charged result-owned buffers. */
export const resultFrameMetadataBytes = (columns: number): number =>
  OBJECT_OVERHEAD_BYTES * (5 + 2 * columns);

/** A failed multi-row attempt returns its buffers before retrying at one row.
 * #make(1) uses targetBytes=0, so each field's arena is exact, overlapping only
 * its initial 64 bytes while resizing. Producer buffers are charged elsewhere;
 * the ordinary frame window funds bounded small/multi-row attempts. */
export const resultRowOverheadBytes = (columns: number): number =>
  64 + 4096 + 2 * OBJECT_OVERHEAD_BYTES + 288 * columns;
export function resultRowStepBytes(widths: readonly number[]): number {
  return widths.reduce(
    (n, width) => n + Math.max(64, width),
    resultRowOverheadBytes(widths.length),
  );
}

export class ResultSink implements Operator {
  readonly reclassifiesTransfers = true;
  readonly deferEnd: boolean;
  readonly #maxRows: number | null;
  readonly #clock: TaskClock;
  readonly #onRefuse: ((needed: number, available: number) => never) | undefined;
  #zeroSent = 0;
  #dictionaries: ResultDictionaries | null = null;
  #dictionaryPlan: DictionaryPlan | null = null;
  #abort: AbortController | null = null;
  #aborted = false;
  #abortReason: unknown = undefined;
  readonly #frames = new Set<FrameStore>();
  readonly #ownedAllocations = new Set<ResultBuffers>();
  readonly #creditWaiters = new Set<() => void>();
  readonly #metadataBytes: number;
  #rowsPerFrame = 0;
  #target: number;
  #batch: Batch | null = null;
  #transfer: Transfer | null = null;
  #at = 0;
  #waiting: Promise<void> | null = null;
  #pending: FrameStore | null = null;
  #rows = 0;
  #finished = false;
  #budgetSuspended = false;
  #requiresLsn: number;

  constructor(
    readonly types: readonly PhysicalType[],
    readonly grant: Grant,
    readonly channel: ResultChannel,
    requiresLsn: number,
    options: ResultSinkOptions = {},
  ) {
    this.#requiresLsn = requiresLsn;
    this.deferEnd = options.deferEnd ?? false;
    this.#maxRows = options.maxRows ?? null;
    this.#clock = clockFor(options.now);
    this.#onRefuse = options.onRefuse;
    if (this.#maxRows !== null && (!Number.isSafeInteger(this.#maxRows) || this.#maxRows <= 0))
      throw new TypeError("positive result frame row limit required");
    this.#metadataBytes = resultFrameMetadataBytes(types.length);
    this.#target = Math.min(RESULT_FRAME_TARGET_BYTES, channel.windowBytes);
  }

  #getDictionaries(): ResultDictionaries {
    return (this.#dictionaries ??= new ResultDictionaries(this.grant));
  }

  #getRowsPerFrame(): number {
    if (this.#rowsPerFrame > 0) return this.#rowsPerFrame;
    let rows = 1;
    const maximum = Math.min(BATCH_ROWS, this.#maxRows ?? BATCH_ROWS);
    while (2 * rows <= maximum) rows *= 2;
    for (;;) {
      const fits = columnStoreFixedBytes(this.types, rows, 64) <= this.#target;
      if (fits || rows === 1) break;
      rows /= 2;
    }
    this.#rowsPerFrame = rows;
    return rows;
  }

  get requiresLsn(): number {
    return this.#requiresLsn;
  }

  requireLsn(lsn: number): void {
    if (lsn > this.#requiresLsn) this.#requiresLsn = lsn;
  }

  /** This phase's complete admission already funds the requested result allocation.
   * Only consumer-owned frames can postpone it: wait for their credit, never self-admit. With none
   * left there is nothing to wait for: a retryable refusal (53200). */
  async allocateOwnedResult(bytes: number): Promise<ResultBuffers> {
    for (;;) {
      this.#check();
      if (this.#budgetSuspended) throw new TypeError("Result allocation between phases");
      const free = () => this.grant.held - this.grant.allocated - this.grant.loaned;
      // What names the dictionaries sent before lies in the same room, admitted for this row alone.
      // They are sent once more if they come again.
      if (free() < bytes && this.#frames.size === 0) this.#dictionaries?.close();
      if (free() >= bytes) {
        const owned = new ResultBuffers(this.grant, bytes, () =>
          this.#ownedAllocations.delete(owned),
        );
        this.#ownedAllocations.add(owned);
        return owned;
      }
      if (this.#frames.size === 0)
        throw new MemoryAdmissionError(
          `${this.grant.label} result-owned buffers`,
          bytes,
          Math.max(0, free()),
          "needs room that its delivery has in use: retry",
        );
      await abortable(this.#credit(), this.#abortSignal());
    }
  }

  get ownsPartialResult(): boolean {
    return this.#ownedAllocations.size > 0;
  }

  /** A direct terminal scan can amortize wide-column allocation with a larger owned batch.
   * Configure before input; the existing credit window is a hard bound. Copying fallbacks keep
   * their conservative row capacity. Nothing changes for other producers/consumer pipelines.
   */
  terminalBatchTarget(bytes: number): number {
    this.#check();
    if (!Number.isSafeInteger(bytes) || bytes <= 0)
      throw new TypeError("Positive terminal batch target required");
    if (this.#batch !== null || this.#rows !== 0 || this.#frames.size !== 0)
      throw new TypeError("Terminal batch target must precede input");
    this.#target = Math.max(this.#target, Math.min(bytes, this.channel.windowBytes));
    return this.#target;
  }

  /** Stable per-stream admission used by a direct terminal source before output reservation. */
  admitDictionary(dictionary: FlatVector): boolean {
    this.#check();
    return this.#getDictionaries().admit(dictionary) !== null;
  }

  get rowCount(): number {
    return this.#rows;
  }

  /** A producer phase has stopped. Return every offered frame before moving its minimum;
   * consumer credit is external progress, never another execution's memory admission.
   * Published dictionary IDs are not reused after the registry releases its source objects.
   */
  async suspendBudget(): Promise<void> {
    this.#check();
    if (this.#budgetSuspended || this.#finished) throw new TypeError("Result sink cannot suspend");
    if (this.#batch !== null || this.#waiting !== null)
      throw new TypeError("Result handoff requires a ready producer");
    this.#budgetSuspended = true;
    await this.ready();
    while (this.#frames.size > 0) {
      this.#check();
      await abortable(this.#credit(), this.#abortSignal());
    }
    this.#check();
    this.#dictionaries?.close();
    if (this.grant.allocated !== 0 || this.grant.loaned !== 0)
      throw new TypeError("Result budget retained buffers at handoff");
  }

  /** The runtime has atomically installed the next phase's native budget. */
  resumeBudget(): void {
    this.#check();
    if (!this.#budgetSuspended || this.grant.held === 0)
      throw new TypeError("Result budget is not admitted");
    this.#budgetSuspended = false;
  }

  /**
   * Zero-copy synchronous emission for compact caller-allocated flat vectors (e.g. fast point
   * lookups). Charges the exact wire payload + metadata directly to `this.grant` without
   * constructing a `ColumnStore` or copying buffers. Returns `false` if the frame does not fit
   * immediately, leaving `this` untouched so the caller can fall back to `push`.
   */
  offerDirect(columns: readonly FlatVector[], rowCount: number): boolean {
    this.#check();
    if (
      this.#budgetSuspended ||
      this.#batch !== null ||
      columns.length !== this.types.length ||
      (this.#maxRows !== null && rowCount > this.#maxRows)
    )
      return false;
    if (this.types.length === 0 || rowCount === 0) {
      this.#rows += rowCount;
      return true;
    }
    const wireCols: WireVector[] = columns.map((col) => ({
      form: "flat",
      length: col.length,
      validity: col.validity,
      data: col.data,
    }));
    const bytes = frameByteLength({ rowCount, columns: wireCols, dictionaries: [] });
    if (bytes > this.#target && rowCount > 1) return false;
    const total = this.#metadataBytes + bytes;
    if (!this.grant.allocate(total)) return false;
    const frame: FrameStore = {
      store: null,
      columns: wireCols,
      dictionaries: [],
      extraBytes: bytes,
      metadata: true,
      loan: null,
      freed: false,
      returned: null,
    };
    this.#rows += rowCount;
    const offered = this.#offer(frame, rowCount);
    if (offered === "blocked") this.#wait(this.channel.ready());
    return true;
  }

  push(batch: Batch, transfer?: Transfer): PushResult {
    try {
      this.#check();
      if (this.#budgetSuspended) throw new TypeError("Result input arrived between phases");
      if (this.#batch !== null) throw new TypeError("push before result readiness");
      if (batch.columns.length !== this.types.length)
        throw new TypeError("result columns differ from the plan");
    } catch (error) {
      transfer?.release();
      throw error;
    }
    const count = batch.selection?.count ?? batch.length;
    if (this.types.length === 0 || count === 0) {
      this.#rows += count;
      transfer?.release();
      return "ready";
    }
    this.#batch = batch;
    this.#transfer = transfer ?? null;
    this.#at = 0;
    try {
      let hasDict = false;
      for (const column of batch.columns) {
        if (column.form === "dictionary") {
          hasDict = true;
          break;
        }
      }
      this.#dictionaryPlan = hasDict
        ? this.#getDictionaries().plan(this.types, batch.columns, count)
        : null;
      return this.#drain();
    } catch (error) {
      this.abort(error);
      throw error;
    }
  }

  async ready(): Promise<void> {
    try {
      for (;;) {
        const waiting = this.#waiting;
        this.#waiting = null;
        if (waiting !== null) await abortable(waiting, this.#abortSignal());
        this.#check();
        if (this.#hasWaiting()) continue;
        if (this.#batch === null || this.#drain() === "ready") return;
      }
    } catch (error) {
      this.abort(error);
      throw error;
    }
  }

  finish(): MaybePromise<void> {
    this.#check();
    if (this.#budgetSuspended) throw new TypeError("Result finish arrived between phases");
    if (this.#batch !== null) throw new TypeError("finish before result readiness");
    // Zero-column rows have no payload bytes, hence no byte-window pressure. Coalesce their
    // count instead of queuing an unbounded number of zero-byte frames.
    if (this.types.length === 0 && this.#rows > 0) return this.#emptyFrames();
    this.#finishFrames();
  }

  #emptyFrames(): MaybePromise<void> {
    while (this.#zeroSent < this.#rows) {
      this.#check();
      if (this.#zeroSent > 0 && this.#clock.due(YIELD_INTERVAL_MS))
        return this.#yield().then(() => this.#emptyFrames());
      const rows = Math.min(this.#rows - this.#zeroSent, this.#maxRows ?? this.#rows);
      const frame = this.#make(1);
      if (frame.metadata) {
        this.#offer(frame, rows);
        this.#zeroSent += rows;
        continue;
      }
      if (this.#frames.size > 0) {
        this.#free(frame);
        return this.#credit().then(() => this.#emptyFrames());
      }
      this.#pending = frame;
      return this.grant.borrow(this.#metadataBytes, this.#abortSignal()).then((loan) => {
        if (this.#aborted) {
          if (this.grant.loaned > 0) loan.repay();
          this.#check();
        }
        frame.loan = loan;
        if (!this.grant.allocate(this.#metadataBytes))
          throw new Error("result metadata reservation failed");
        frame.metadata = true;
        this.#pending = null;
        const returned = new Promise<void>((resolve) => {
          frame.returned = resolve;
        });
        this.#offer(frame, rows);
        this.#zeroSent += rows;
        // Loan-backed metadata is returned on credit before asking for another loan.
        return this.channel.waitForRelease(returned).then(() => this.#emptyFrames());
      });
    }
    this.#finishFrames();
  }

  /** The execution ends delivery only after all pipeline cleanup succeeded. */
  complete(): void {
    this.#check();
    if (!this.#finished) throw new TypeError("pipeline did not finish its result sink");
    this.channel.end();
  }

  #finishFrames(): void {
    this.#dictionaries?.close();
    this.#finished = true;
    if (!this.deferEnd) this.complete();
  }

  /** Stops production; already offered frames retain their credit until released or discarded. */
  abort(reason: unknown): void {
    if (!this.#aborted) {
      this.#aborted = true;
      this.#abortReason = reason;
      this.#abort?.abort(reason);
    }
    this.#releaseInput();
    this.#dictionaries?.close();
    for (const wake of this.#creditWaiters) wake();
    this.#creditWaiters.clear();
    if (this.#pending !== null) this.#free(this.#pending);
    this.#pending = null;
  }

  /** Execution cancellation discards queued and handed-out frame ownership alike. */
  discard(reason: unknown): void {
    this.abort(reason);
    for (const frame of this.#frames) this.#free(frame);
  }

  #make(rows: number, types = this.#dictionaryPlan?.types ?? this.types): FrameStore {
    const frame: FrameStore = {
      store: new ColumnStore(types, this.grant, {
        chunkRows: rows,
        varlenBytes: 64,
        // ColumnStore permits one oversized row even with a finite target. Keeping that
        // target makes its arena grow to the actual need, rather than doubling past reserve.
        // One row cannot be split further: geometric spare bytes are optional and
        // must not consume the metadata's admitted credit under pinned pressure.
        targetBytes: rows === 1 ? 0 : this.#target,
      }),
      columns: null,
      dictionaries: [],
      extraBytes: 0,
      metadata: this.grant.allocate(this.#metadataBytes),
      loan: null,
      freed: false,
      returned: null,
    };
    this.#pending = frame;
    return frame;
  }

  #free(frame: FrameStore): void {
    if (frame.freed) return;
    frame.freed = true;
    if (this.#pending === frame) this.#pending = null;
    const offered = this.#frames.delete(frame);
    // close() uses retainedBytes, so it remains correct after transfer detached the buffers.
    frame.store?.close();
    this.grant.free(frame.extraBytes);
    if (frame.metadata) this.grant.free(this.#metadataBytes);
    if (frame.loan !== null && this.grant.loaned > 0) frame.loan.repay();
    frame.returned?.();
    if (offered) {
      for (const wake of this.#creditWaiters) wake();
      this.#creditWaiters.clear();
    }
  }

  #offer(frame: FrameStore, rows: number): PushResult {
    if (this.#pending === frame) this.#pending = null;
    this.#frames.add(frame);
    try {
      const columns =
        frame.columns ??
        this.types.map((_, c) => {
          const store = frame.store;
          if (store === null) throw new TypeError("Missing result frame store");
          const { form, length, validity, data } = store.chunk(c, 0);
          const flat = { form, length, validity, data };
          return this.#dictionaryPlan === null
            ? flat
            : this.#getDictionaries().wire(this.#dictionaryPlan, flat, c);
        });
      if (this.#dictionaryPlan !== null)
        this.#getDictionaries().publish(this.#dictionaryPlan, frame);
      return this.channel.offer({
        payload: {
          rowCount: rows,
          columns,
          dictionaries: frame.dictionaries,
        },
        requiresLsn: this.requiresLsn,
        free: () => this.#free(frame),
      });
    } catch (error) {
      this.#free(frame);
      throw error;
    }
  }

  /** One compact source batch, mixing authorized buffers with owned fallback copies.
   * The whole frame must fit the normal byte/row limits. Otherwise use the copying splitter.
   */
  #offerOwned(batch: Batch): PushResult | null {
    if (this.#maxRows !== null && batch.length > this.#maxRows) return null;
    const plan = this.#dictionaryPlan;
    const columns = ownedResultColumns(batch, plan?.ids ?? null, this.#transfer, this.grant);
    if (columns === null) return null;
    const srcColumns = plan?.columns ?? batch.columns;
    const srcTypes = plan?.types ?? this.types;
    const copies = srcColumns.filter((_, c) => columns[c] === null);
    const types = srcTypes.filter((_, c) => columns[c] === null);
    const frame = this.#make(2 ** Math.ceil(Math.log2(batch.length)), types);
    const frameStore = frame.store;
    if (frameStore === null) throw new TypeError("Missing result frame store");
    try {
      if (
        !frame.metadata ||
        (plan !== null && !this.#getDictionaries().stage(plan, frame)) ||
        (copies.length > 0 && frameStore.append(copies, null, 0, batch.length) !== batch.length)
      ) {
        this.#free(frame);
        return null;
      }
      let copied = 0;
      frame.columns = columns.map((column, c) => {
        if (column !== null) return column;
        const { form, length, validity, data } = frameStore.chunk(copied++, 0);
        const flat = { form, length, validity, data };
        return plan === null ? flat : this.#getDictionaries().wire(plan, flat, c);
      });
      const bytes = frameByteLength({
        rowCount: batch.length,
        columns: frame.columns,
        dictionaries: frame.dictionaries,
      });
      if (bytes > this.#target && batch.length > 1) {
        this.#free(frame);
        return null;
      }
      // The source token also retains query dictionaries/readers. A wire frame has copied
      // those deltas and owns only dedicated arrays: reclassify their charge before returning
      // the source lifetime, so execution can close its query grant before frame credit.
      const adoptedBuffers = frameTransferList({
        rowCount: batch.length,
        columns: columns.filter((column): column is WireVector => column !== null),
        dictionaries: [],
      });
      const adoptedBytes = adoptedBuffers.reduce((sum, buffer) => sum + buffer.byteLength, 0);
      const adoptedSet = new Set(adoptedBuffers);
      const prepaid = takeResultBuffers(this.#transfer, this.grant, adoptedSet);
      if (prepaid !== null) {
        // The source already charged this exact result grant. Move its cleanup owner,
        // never free/reacquire or charge the payload a second time.
        frame.extraBytes += prepaid;
      } else {
        if (!this.grant.allocate(adoptedBytes)) {
          this.#free(frame);
          return null;
        }
        frame.extraBytes += adoptedBytes;
        this.#transfer?.reclassify?.(adoptedSet);
      }
      this.#at = batch.length;
      this.#rows += batch.length;
      const result = this.#offer(frame, batch.length);
      this.#releaseInput();
      if (result === "blocked") this.#wait(this.channel.ready());
      return result;
    } catch (error) {
      this.#free(frame);
      throw error;
    }
  }

  #drain(): PushResult {
    const batch = this.#batch;
    if (batch === null) return "ready";
    if (this.#at === 0) {
      const owned = this.#offerOwned(batch);
      if (owned !== null) return owned;
    }
    const input = this.#dictionaryPlan?.columns ?? batch.columns;
    const stage = (frame: FrameStore) =>
      this.#dictionaryPlan === null || this.#getDictionaries().stage(this.#dictionaryPlan, frame);
    const count = batch.selection?.count ?? batch.length;
    const resolved = resolvePackColumns(input);
    const selection = batch.selection?.rows ?? null;
    while (this.#at < count) {
      this.#check();
      if (this.#at > 0 && this.#clock.due(YIELD_INTERVAL_MS)) {
        this.#wait(this.#yield());
        return "blocked";
      }
      if (resolved !== null) {
        const remaining = count - this.#at;
        const maxRows = Math.min(remaining, this.#maxRows ?? BATCH_ROWS);
        const dictNeeded =
          this.#dictionaryPlan === null ? 0 : this.#getDictionaries().needed(this.#dictionaryPlan);
        const targetPayload = Math.max(0, this.#target - dictNeeded);
        let plan = planPackedFrame(resolved, selection, this.#at, maxRows, targetPayload);
        let total = this.#metadataBytes + dictNeeded + plan.payloadBytes;
        let allocated = this.grant.allocate(total);
        if (!allocated && this.#frames.size === 0 && plan.rows > 1) {
          const shrinkBudget = Math.max(
            0,
            allocatableFree(this.grant) - this.#metadataBytes - dictNeeded,
          );
          if (shrinkBudget > 0) {
            plan = planPackedFrame(resolved, selection, this.#at, plan.rows - 1, shrinkBudget);
            total = this.#metadataBytes + dictNeeded + plan.payloadBytes;
            allocated = this.grant.allocate(total);
          }
        }
        if (allocated) {
          // Hand dictionary staging charge back momentarily so `stage(frame)` accounts for it once.
          if (dictNeeded > 0) this.grant.free(dictNeeded);
          const frame: FrameStore = {
            store: null,
            columns: null,
            dictionaries: [],
            extraBytes: 0,
            metadata: true,
            loan: null,
            freed: false,
            returned: null,
          };
          this.#pending = frame;
          let payloadClaimed = false;
          try {
            if (dictNeeded > 0 && !stage(frame)) {
              this.grant.free(plan.payloadBytes);
              this.#free(frame);
              allocated = false;
            } else {
              frame.extraBytes += plan.payloadBytes;
              payloadClaimed = true;
              const flats = materializePackedFrame(plan, selection, this.#at);
              const dictPlan = this.#dictionaryPlan;
              frame.columns =
                dictPlan === null
                  ? flats
                  : flats.map((flat, c) => this.#getDictionaries().wire(dictPlan, flat, c));
              this.#at += plan.rows;
              this.#rows += plan.rows;
              if (this.#offer(frame, plan.rows) === "blocked") {
                this.#wait(this.channel.ready());
                if (this.#at === count) this.#releaseInput();
                return "blocked";
              }
              continue;
            }
          } catch (error) {
            if (!payloadClaimed) this.grant.free(plan.payloadBytes);
            this.#free(frame);
            throw error;
          }
        }
        if (this.#frames.size > 0) {
          this.#wait(this.#credit());
          return "blocked";
        }
      }
      const remaining = count - this.#at;
      const rowsPerFrame = this.#getRowsPerFrame();
      let capacity =
        remaining === 1
          ? 1
          : remaining < rowsPerFrame
            ? Math.min(rowsPerFrame, 1 << (32 - Math.clz32(remaining - 1)))
            : rowsPerFrame;
      let frame = this.#make(capacity);
      const appendFrame = (target: FrameStore, rows: number): number => {
        if (target.store === null) throw new TypeError("Missing result frame store");
        return target.store.append(input, batch.selection?.rows ?? null, this.#at, rows);
      };
      let copied =
        frame.metadata && stage(frame)
          ? appendFrame(frame, Math.min(capacity, count - this.#at))
          : 0;
      // The constructor's estimate covers fixed buffers. Several varlen arenas can each fit
      // the target while their sum exceeds it; seal by the whole retained payload, including
      // unused capacity. Retry without advancing the borrowed selection. Only one row may
      // exceed the target.
      while (
        (copied === 0 || (frame.store?.retainedBytes ?? 0) + frame.extraBytes > this.#target) &&
        capacity > 1
      ) {
        const maximum = copied === 0 ? capacity / 2 : Math.min(capacity / 2, copied);
        this.#free(frame);
        do capacity /= 2;
        while (capacity > maximum);
        frame = this.#make(capacity);
        copied =
          frame.metadata && stage(frame)
            ? appendFrame(frame, Math.min(capacity, count - this.#at))
            : 0;
      }
      if (copied === 0) {
        if (this.#frames.size > 0) {
          // At its admitted minimum, a result sink can own one frame. Return unused
          // construction scratch and wait for consumer credit before asking for another
          // bounded step; never retain one frame while seeking another execution's memory.
          this.#free(frame);
          this.#wait(this.#credit());
          return "blocked";
        }
        this.#pending = frame;
        const row = batch.selection?.rows[this.#at] ?? this.#at;
        const pendingStore = frame.store;
        if (pendingStore === null) throw new TypeError("Missing result frame store");
        let needed =
          pendingStore.appendNeed(input, row) + (frame.metadata ? 0 : this.#metadataBytes);
        if (this.#dictionaryPlan !== null && frame.extraBytes === 0)
          needed += this.#getDictionaries().needed(this.#dictionaryPlan);
        // An empty store may not yet have observed numeric input tiers. Allow fixed-width
        // promotions, and charge any wide decimal coefficient copied into its one row.
        needed += 32 * this.types.length;
        for (const vector of input) {
          const [source, slot] = slotOf(vector, row);
          const data = source.data;
          if (
            validAt(source.validity, slot) &&
            data.layout === "decimal" &&
            data.coefficients.repr === "wide"
          )
            needed += bigintBytes(data.coefficients.values[slot] ?? 0n);
        }
        const commitOneRow = (loan: Loan | null): PushResult => {
          frame.loan = loan;
          if (!frame.metadata) {
            if (!this.grant.allocate(this.#metadataBytes))
              throw new Error("result metadata reservation failed");
            frame.metadata = true;
          }
          if (frame.extraBytes === 0 && !stage(frame))
            throw new Error("result dictionary reservation failed");
          if (pendingStore.append(input, batch.selection?.rows ?? null, this.#at, 1) !== 1)
            throw new Error("result reservation did not cover one row");
          this.#pending = null;
          this.#at++;
          this.#rows++;
          if (loan !== null) {
            // A grant may own only one progress loan: do not start another frame until this one
            // returns its loan, even when its payload is smaller than the wire credit window.
            const returned = new Promise<void>((resolve) => {
              frame.returned = resolve;
            });
            this.#offer(frame, 1);
            this.#wait(this.channel.waitForRelease(returned));
            return "blocked";
          }
          if (this.#offer(frame, 1) === "blocked") {
            this.#wait(this.channel.ready());
            return "blocked";
          }
          return "ready";
        };
        const free = allocatableFree(this.grant);
        const missing = Math.max(0, needed - free);
        if (missing > 0 && this.grant.tryGrow(missing)) {
          if (commitOneRow(null) === "blocked") {
            if (this.#at === count) this.#releaseInput();
            return "blocked";
          }
          continue;
        }
        const obtainRoom = (): Promise<Loan | null> => {
          const signal = this.#abortSignal();
          return this.grant.borrow(needed, signal).catch(async (error: unknown) => {
            if (error instanceof MemoryAdmissionError || error instanceof ValueTooLargeError) {
              if (!this.#aborted && this.grant.reclaimRoom !== undefined) {
                await this.grant.reclaimRoom(needed, signal, true);
                signal.throwIfAborted();
                const afterReclaim = allocatableFree(this.grant);
                if (afterReclaim >= needed || this.grant.tryGrow(needed - afterReclaim)) {
                  return null;
                }
              }
              if (this.#onRefuse !== undefined) {
                this.#onRefuse(needed, allocatableFree(this.grant));
              }
            }
            throw error;
          });
        };
        this.#wait(
          obtainRoom().then((loan) => {
            if (this.#aborted) {
              if (loan !== null && this.grant.loaned > 0) loan.repay();
              this.#check();
            }
            if (loan === null) {
              const curFree = allocatableFree(this.grant);
              if (curFree < needed) this.grant.tryGrow(needed - curFree);
            }
            commitOneRow(loan);
          }),
        );
        return "blocked";
      }
      this.#at += copied;
      this.#rows += copied;
      if (this.#offer(frame, copied) === "blocked") {
        this.#wait(this.channel.ready());
        if (this.#at === count) this.#releaseInput();
        return "blocked";
      }
    }
    this.#releaseInput();
    return "ready";
  }

  #releaseInput(): void {
    this.#batch = null;
    if (this.#dictionaryPlan !== null) this.#getDictionaries().abandon(this.#dictionaryPlan);
    this.#dictionaryPlan = null;
    const transfer = this.#transfer;
    this.#transfer = null;
    transfer?.release();
  }

  /** Settles when the consumer returns a frame: that wait is on the consumer, never on memory. */
  #credit(): Promise<void> {
    return this.channel.waitForRelease(
      new Promise<void>((resolve) => this.#creditWaiters.add(resolve)),
    );
  }

  #abortSignal(): AbortSignal {
    if (this.#abort === null) {
      this.#abort = ownedController();
      if (this.#aborted) this.#abort.abort(this.#abortReason);
    }
    return this.#abort.signal;
  }

  #check(): void {
    if (this.#aborted) this.#abortSignal().throwIfAborted();
  }

  #hasWaiting(): boolean {
    return this.#waiting !== null;
  }

  #yield(): Promise<void> {
    return yieldTask().then(() => afterYield(this.#clock));
  }

  #wait(promise: Promise<void>): void {
    this.#waiting = promise;
    promise.catch(() => undefined);
  }
}
