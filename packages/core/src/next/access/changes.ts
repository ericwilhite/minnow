/** Native publication feed. Events are borrowed until the listener returns; never retain them.
 * A missed event is recovered with probe(): any gap requires global invalidation. The fixed
 * table frontier deliberately widens to unknown instead of allocating transaction-sized state.
 */
import type { ByteBudget } from "../storage/extents.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import type { KeyChangeRun } from "./key-changes.js";
import { KEY_FORWARDS_TABLE_ID } from "./key-forwards.js";
import {
  LIVE_IMAGE_BYTE_LIMIT,
  LIVE_IMAGE_ROW_LIMIT,
  mergeTableRowImages,
  WatchedColumns,
  type LiveRowImageBatch,
  type StatementLiveImages,
  type TableRowImages,
} from "./live-images.js";

export type { LiveRowImageBatch, StatementLiveImages, TableRowImages } from "./live-images.js";

/**
 * The keys one statement changed, for live results that follow their rows while no forwards are
 * stored (`keyForwardRetentionMs: 0`). Its transaction holds it until the commit.
 */
export interface StatementRekeys {
  /** Null: more than the feed keeps, so live results start over. */
  runs: readonly KeyChangeRun[] | null;
  /** Held in the feed (`ChangeFeed.hold`). */
  bytes: number;
}
interface CommitRekeys {
  lsn: number;
  readonly runs: readonly KeyChangeRun[];
  readonly bytes: number;
}
/** Commits whose changed keys are kept, and the memory of all of them. */
export const REKEY_HISTORY_LIMIT = 64;
export const REKEY_BYTES = 1024 * 1024;

export interface CommittedChange {
  /** Previous publication in this feed, excluding sequence/log-fragment LSN gaps. */
  readonly previousLsn: number;
  readonly lsn: number;
  readonly tables: readonly number[];
  readonly tableCount: number;
  readonly catalog: boolean;
  /** Key forwards were written (key-changes.ts); also true when `unknown`. */
  readonly keyChanges: boolean;
  readonly replacement: boolean;
  /** Globally dirty, never an empty set of effects. */
  readonly unknown: boolean;
  /** Per-table captured row images for watched tables, borrowed until the listener returns. */
  readonly rowImages?: ReadonlyMap<number, TableRowImages> | null;
}

// Includes two extra fixed frontiers/events and the single deferred dispatch task.
export const CHANGE_FEED_BYTES = 12288;
export const CHANGE_LISTENER_BYTES = 1024;
export const CHANGE_TABLE_LIMIT = 64;

interface ObserverCell {
  readonly epoch: number;
  readonly listener: (change: CommittedChange) => void;
}

const rawSetImmediate = typeof setImmediate === "function" ? setImmediate : null;
const rawClearImmediate = typeof clearImmediate === "function" ? clearImmediate : null;
const nativeSetImmediate: ((callback: () => void) => unknown) | null =
  rawSetImmediate !== null ? (callback) => rawSetImmediate(callback) : null;
const nativeClearImmediate: ((handle: unknown) => void) | null =
  rawClearImmediate !== null
    ? (handle) => {
        rawClearImmediate(handle as ReturnType<typeof setImmediate>);
      }
    : null;
let feedChannelSender: MessagePort | null = null;
const feedChannelQueue: Array<() => void> = [];

function scheduleFeedTask(callback: () => void): () => void {
  let cancelled = false;
  if (nativeSetImmediate !== null) {
    const handle = nativeSetImmediate(() => {
      if (!cancelled) callback();
    });
    return () => {
      cancelled = true;
      nativeClearImmediate?.(handle);
    };
  }
  if (typeof MessageChannel === "function") {
    if (feedChannelSender === null) {
      const { port1, port2 } = new MessageChannel();
      port1.onmessage = () => {
        feedChannelQueue.shift()?.();
      };
      feedChannelSender = port2;
    }
    feedChannelQueue.push(() => {
      if (!cancelled) callback();
    });
    feedChannelSender.postMessage(null);
    return () => {
      cancelled = true;
    };
  }
  const timer = setTimeout(() => {
    if (!cancelled) callback();
  }, 0);
  return () => {
    cancelled = true;
    clearTimeout(timer);
  };
}

/** Single-writer preparation and allocation-free publication. Not a persistent log. */
export class ChangeFeed {
  readonly #listeners = new Set<ObserverCell>();
  #observerEpoch = 0;
  readonly #tables: number[] = [];
  readonly #event = {
    lsn: 0,
    previousLsn: 0,
    tables: this.#tables,
    tableCount: 0,
    catalog: false,
    keyChanges: false,
    replacement: false,
    unknown: false,
    rowImages: null as ReadonlyMap<number, TableRowImages> | null,
  };
  readonly #queuedTables: number[] = [];
  readonly #dispatchTables: number[] = [];
  readonly #queued = {
    lsn: 0,
    previousLsn: 0,
    tables: this.#queuedTables,
    tableCount: 0,
    catalog: false,
    keyChanges: false,
    replacement: false,
    unknown: false,
    rowImages: null as ReadonlyMap<number, TableRowImages> | null,
  };
  readonly #dispatch = {
    lsn: 0,
    previousLsn: 0,
    tables: this.#dispatchTables,
    tableCount: 0,
    catalog: false,
    keyChanges: false,
    replacement: false,
    unknown: false,
    rowImages: null as ReadonlyMap<number, TableRowImages> | null,
  };
  readonly #watched = new WatchedColumns();
  #pendingImages: Map<number, TableRowImages> | null = null;
  #pendingImageBytes = 0;
  #queuedImages: Map<number, TableRowImages> | null = null;
  #queuedImageBytes = 0;
  #dispatchImages: Map<number, TableRowImages> | null = null;
  #dispatchImageBytes = 0;
  #heldImageBytes = 0;
  #queuedPublication = false;
  #dispatching = false;
  #cancelTask: (() => void) | null = null;
  readonly #deliver = () => {
    this.#cancelTask = null;
    if (this.#closed || !this.#queuedPublication) return;
    this.#copy(this.#queued, this.#dispatch);
    this.#dispatchImages = this.#queuedImages;
    this.#dispatchImageBytes = this.#queuedImageBytes;
    this.#dispatch.rowImages = this.#dispatchImages;
    this.#queuedImages = null;
    this.#queuedImageBytes = 0;
    this.#queued.rowImages = null;
    this.#queuedPublication = false;
    this.#dispatching = true;
    // New registrations cannot join this borrowed event, including replacement callbacks.
    const through = this.#observerEpoch;
    try {
      for (const cell of this.#listeners) {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a preceding observer can close the feed reentrantly.
        if (cell.epoch > through || this.#closed) break;
        try {
          cell.listener(this.#dispatch);
        } catch {
          /* Consumer-owned error. */
        }
      }
    } finally {
      this.#dropDispatchImages();
      this.#dispatching = false;
      // A reentrant close leaves this borrowed dispatch storage funded until callout returns.
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- consumer callout can close the feed.
      if (this.#closed) this.budget.free(CHANGE_FEED_BYTES);
      else this.#schedule();
    }
  };
  readonly #history: Array<CommitRekeys | null> = Array.from(
    { length: REKEY_HISTORY_LIMIT },
    () => null,
  );
  #historyCount = 0;
  #historyBytes = 0;
  #pending: CommitRekeys | null = null;
  /** `StatementRekeys.bytes` of open transactions. */
  #heldBytes = 0;
  #rekeyReset = false;
  #floor = 0;
  #prepared: unknown = null;
  #closed = false;
  static create(budget: ByteBudget, lsn: number): ChangeFeed {
    if (!budget.allocate(CHANGE_FEED_BYTES))
      throw new MemoryAdmissionError("live publication", CHANGE_FEED_BYTES, 0);
    return new ChangeFeed(budget, lsn);
  }
  private constructor(
    readonly budget: ByteBudget,
    lsn: number,
  ) {
    this.#event.lsn = lsn;
    this.#event.previousLsn = lsn;
    this.#floor = lsn;
    // Preallocate array capacity before publication, including its maximum backing storage.
    for (let i = 0; i < CHANGE_TABLE_LIMIT; i++) {
      this.#tables.push(0);
      this.#queuedTables.push(0);
      this.#dispatchTables.push(0);
    }
    this.#event.tableCount = 0;
  }
  /** Compare with the last consumed LSN. A mismatch without its event means globally dirty. */
  probe(): number {
    return this.#event.lsn;
  }
  /** True while a coalesced table-scoped dispatch is already scheduled or actively delivering.
   * Callers polling probe() can defer global invalidation until the queued task delivers. */
  hasPendingDispatch(): boolean {
    return !this.#closed && (this.#cancelTask !== null || this.#dispatching);
  }
  observe(listener: (change: CommittedChange) => void): () => void {
    if (this.#closed) throw new Error("Publication feed is closed");
    if (this.#observerEpoch === Number.MAX_SAFE_INTEGER)
      throw new RangeError("Live observer registration epoch exhausted");
    // Each registration owns an independent cell even when callbacks are identical.
    // Its existing reservation includes the epoch, Set membership and unsubscribe closure.
    if (!this.budget.allocate(CHANGE_LISTENER_BYTES))
      throw new MemoryAdmissionError("live observer", CHANGE_LISTENER_BYTES, 0);
    const cell: ObserverCell = { epoch: ++this.#observerEpoch, listener };
    this.#listeners.add(cell);
    return () => {
      if (this.#listeners.delete(cell)) this.budget.free(CHANGE_LISTENER_BYTES);
    };
  }
  /** Whether any gated live query currently watches at least one table. */
  get hasWatchedTables(): boolean {
    return this.#watched.hasWatchedTables;
  }
  /** Sorted catalog column IDs watched on `tableId`, or `null` when unwatched. */
  watchedColumns(tableId: number): readonly number[] | null {
    return this.#watched.columnsOf(tableId);
  }
  /** Registers a gated live query's read columns for `tableId`; returns its unregister callback. */
  watchColumns(tableId: number, columns: readonly number[]): () => void {
    return this.#watched.watch(tableId, columns);
  }
  /** Bytes currently charged for captured live-query row images across all stages. */
  get imageBytes(): number {
    return (
      this.#heldImageBytes +
      this.#pendingImageBytes +
      this.#queuedImageBytes +
      this.#dispatchImageBytes
    );
  }
  /** Charges `bytes` for captured row images of an open transaction; false means widen to unknown. */
  holdImages(bytes: number): boolean {
    if (this.#closed) return false;
    if (bytes <= 0) return true;
    try {
      if (!this.budget.allocate(bytes)) return false;
    } catch {
      return false;
    }
    this.#heldImageBytes += bytes;
    return true;
  }
  releaseImages(bytes: number): void {
    if (this.#closed || bytes <= 0) return;
    this.#heldImageBytes -= bytes;
    this.budget.free(bytes);
  }
  /** Surviving undo only. Unknown future kinds conservatively widen, never disappear. */
  prepare(
    owner: unknown,
    undo: Iterable<{
      readonly kind: string;
      readonly tableId?: number;
      readonly rekeys?: StatementRekeys;
      readonly liveImages?: StatementLiveImages;
      readonly liveImageCovered?: boolean;
    }>,
  ): void {
    this.#dropPending();
    this.#dropPendingImages();
    this.#rekeyReset = false;
    this.#prepared = owner;
    this.#event.tableCount = 0;
    this.#event.catalog = this.#event.replacement = this.#event.unknown = false;
    this.#event.keyChanges = false;
    this.#event.rowImages = null;
    const rekeys: StatementRekeys[] = [];
    let liveImages: StatementLiveImages[] | null = null;
    let uncoveredTables: Set<number> | null = null;
    const trackImages = this.#watched.hasWatchedTables;
    for (const entry of undo) {
      if (entry.tableId === KEY_FORWARDS_TABLE_ID) {
        this.#event.keyChanges = true;
        continue;
      }
      if (entry.rekeys !== undefined) {
        if (entry.rekeys.runs === null) this.#rekeyReset = true;
        else rekeys.push(entry.rekeys);
        continue;
      }
      if (entry.liveImages !== undefined) {
        liveImages ??= [];
        liveImages.push(entry.liveImages);
        continue;
      }
      switch (entry.kind) {
        case "rows":
        case "deletes":
          if (entry.tableId === undefined) this.#widen();
          else {
            if (trackImages && entry.liveImageCovered !== true) {
              uncoveredTables ??= new Set();
              uncoveredTables.add(entry.tableId);
            }
            let found = false;
            for (let i = 0; i < this.#event.tableCount; i++)
              if (this.#tables[i] === entry.tableId) found = true;
            if (!found) {
              if (this.#event.tableCount === CHANGE_TABLE_LIMIT) this.#widen();
              else this.#tables[this.#event.tableCount++] = entry.tableId;
            }
          }
          break;
        case "catalog":
          this.#event.catalog = true;
          // Names and primary-key definitions can change; old identity proofs cannot cross DDL.
          this.#rekeyReset = true;
          break;
        case "delta":
        case "staged":
        case "freeze":
        case "indexDelta":
          break;
        default:
          this.#widen();
          this.#rekeyReset = true;
      }
    }
    this.#prepareRekeys(rekeys);
    this.#prepareImages(liveImages, uncoveredTables);
  }
  #widen(): void {
    this.#event.unknown = this.#event.keyChanges = true;
  }
  /** Releases prepared state of a commit that aborted before `install`. */
  discard(owner: unknown): void {
    if (this.#prepared !== owner) return;
    this.#dropPending();
    this.#dropPendingImages();
    this.#prepared = null;
  }
  /** Only field writes: no allocation, IO, observer callout or validation after publication. */
  install(owner: unknown, lsn: number): void {
    if (this.#prepared !== owner) {
      this.#event.tableCount = 0;
      this.#widen();
      this.#event.catalog = true;
      this.#rekeyReset = true;
      this.#dropPendingImages();
    }
    this.#event.rowImages = this.#pendingImages;
    if (this.#rekeyReset) {
      this.#floor = lsn;
      this.#dropPending();
      this.#dropHistory();
      this.#rekeyReset = false;
    } else {
      const pending = this.#pending;
      if (pending !== null) {
        pending.lsn = lsn;
        this.#history[this.#historyCount++] = pending;
        this.#historyBytes += pending.bytes;
        this.#pending = null;
      }
    }
    this.#event.previousLsn = this.#event.lsn;
    this.#event.lsn = lsn;
    this.#prepared = null;
  }
  get rekeyBytes(): number {
    return this.#historyBytes + this.#heldBytes + (this.#pending?.bytes ?? 0);
  }
  /** Takes `bytes` for changed keys of an open transaction, older commits' if it must. */
  hold(bytes: number): boolean {
    if (this.#closed) return false;
    if (this.rekeyBytes + bytes > REKEY_BYTES) this.#forgetHistory();
    if (this.rekeyBytes + bytes > REKEY_BYTES) return false;
    try {
      if (!this.budget.allocate(bytes)) return false;
    } catch {
      return false;
    }
    this.#heldBytes += bytes;
    return true;
  }
  release(bytes: number): void {
    if (this.#closed) return;
    this.#heldBytes -= bytes;
    this.budget.free(bytes);
  }
  /** What the listener cells hold (`observe`): each its subscriber's. */
  get listenerBytes(): number {
    return CHANGE_LISTENER_BYTES * this.#listeners.size;
  }
  /** The keys changed in commits after `after`, in order. Caller funds the returned array. */
  rekeysSince(
    after: number,
    through: number,
  ): { readonly reset: boolean; readonly rekeys: readonly KeyChangeRun[] } {
    if (after < this.#floor) return { reset: true, rekeys: [] };
    const rekeys: KeyChangeRun[] = [];
    for (let i = 0; i < this.#historyCount; i++) {
      const commit = this.#history[i];
      if (commit && commit.lsn > after && commit.lsn <= through)
        for (const run of commit.runs) rekeys.push(run);
    }
    return { reset: false, rekeys };
  }
  #dropPending(): void {
    if (this.#pending === null) return;
    this.budget.free(this.#pending.bytes);
    this.#pending = null;
  }
  #dropHistory(): void {
    for (let i = 0; i < this.#historyCount; i++) this.#history[i] = null;
    this.budget.free(this.#historyBytes);
    this.#historyBytes = this.#historyCount = 0;
  }
  /** Results older than the last commit start over. */
  #forgetHistory(): void {
    if (this.#historyCount === 0) return;
    this.#floor = this.#event.lsn;
    this.#dropHistory();
  }
  #dropPendingImages(): void {
    if (this.#pendingImageBytes > 0) {
      this.budget.free(this.#pendingImageBytes);
      this.#pendingImageBytes = 0;
    }
    this.#pendingImages = null;
    this.#event.rowImages = null;
  }
  #dropQueuedImages(): void {
    if (this.#queuedImageBytes > 0) {
      this.budget.free(this.#queuedImageBytes);
      this.#queuedImageBytes = 0;
    }
    this.#queuedImages = null;
    this.#queued.rowImages = null;
  }
  #dropDispatchImages(): void {
    if (this.#dispatchImageBytes > 0) {
      this.budget.free(this.#dispatchImageBytes);
      this.#dispatchImageBytes = 0;
    }
    this.#dispatchImages = null;
    this.#dispatch.rowImages = null;
  }
  /** Transfers committing transaction row images into `#pendingImages` or frees them immediately. */
  #prepareImages(
    entries: readonly StatementLiveImages[] | null,
    uncoveredTables: ReadonlySet<number> | null,
  ): void {
    let heldTransfer = 0;
    if (entries !== null) {
      for (const item of entries) {
        heldTransfer += item.bytes;
        item.bytes = 0;
      }
      this.#heldImageBytes -= heldTransfer;
    }
    const discardAll =
      !this.#watched.hasWatchedTables ||
      this.#event.catalog ||
      this.#event.replacement ||
      this.#event.unknown ||
      this.#event.tableCount === 0;
    if (discardAll) {
      if (heldTransfer > 0) this.budget.free(heldTransfer);
      return;
    }
    const byTable = new Map<
      number,
      { batches: LiveRowImageBatch[]; rowCount: number; bytes: number }
    >();
    if (entries !== null) {
      for (const item of entries) {
        const batch = item.batch;
        item.batch = null;
        if (batch === null) continue;
        let bucket = byTable.get(item.tableId);
        if (bucket === undefined) {
          bucket = { batches: [], rowCount: 0, bytes: 0 };
          byTable.set(item.tableId, bucket);
        }
        bucket.batches.push(batch);
        bucket.rowCount += batch.count;
        bucket.bytes += batch.bytes;
      }
    }
    const result = new Map<number, TableRowImages>();
    let keptBytes = 0;
    for (let i = 0; i < this.#event.tableCount; i++) {
      const tableId = this.#tables[i];
      if (tableId === undefined) continue;
      const bucket = byTable.get(tableId);
      if (
        bucket === undefined ||
        uncoveredTables?.has(tableId) === true ||
        bucket.rowCount > LIVE_IMAGE_ROW_LIMIT ||
        bucket.bytes > LIVE_IMAGE_BYTE_LIMIT
      ) {
        result.set(tableId, { kind: "unknown" });
      } else {
        result.set(tableId, {
          kind: "rows",
          batches: bucket.batches,
          rowCount: bucket.rowCount,
          bytes: bucket.bytes,
        });
        keptBytes += bucket.bytes;
      }
    }
    const freed = heldTransfer - keptBytes;
    if (freed > 0) this.budget.free(freed);
    this.#pendingImages = result;
    this.#pendingImageBytes = keptBytes;
  }
  /** Takes over what the committing transaction holds. */
  #prepareRekeys(statements: readonly StatementRekeys[]): void {
    let bytes = 0;
    for (const statement of statements) {
      bytes += statement.bytes;
      statement.bytes = 0;
    }
    if (bytes === 0) return;
    this.#heldBytes -= bytes;
    if (this.#historyCount === REKEY_HISTORY_LIMIT) this.#forgetHistory();
    this.#pending = { lsn: 0, runs: statements.flatMap(({ runs }) => runs ?? []), bytes };
  }
  #copy(
    from: CommittedChange,
    into: {
      lsn: number;
      previousLsn: number;
      tables: number[];
      tableCount: number;
      catalog: boolean;
      keyChanges: boolean;
      replacement: boolean;
      unknown: boolean;
    },
  ): void {
    into.lsn = from.lsn;
    into.previousLsn = from.previousLsn;
    into.tableCount = from.tableCount;
    into.catalog = from.catalog;
    into.keyChanges = from.keyChanges;
    into.replacement = from.replacement;
    into.unknown = from.unknown;
    for (let i = 0; i < from.tableCount; i++) into.tables[i] = from.tables[i] ?? 0;
  }
  #schedule(): void {
    if (this.#closed || !this.#queuedPublication || this.#cancelTask !== null || this.#dispatching)
      return;
    // A scheduling failure cannot cross the outcome boundary. probe() still recovers it.
    try {
      this.#cancelTask = scheduleFeedTask(this.#deliver);
    } catch {
      /* Poll recovers the hint. */
    }
  }
  /** After bookkeeping and writer release. One funded task coalesces any publication burst. */
  notify(): void {
    if (this.#closed) {
      this.#dropPendingImages();
      return;
    }
    if (!this.#queuedPublication) {
      this.#copy(this.#event, this.#queued);
      this.#queuedImages = this.#pendingImages;
      this.#queuedImageBytes = this.#pendingImageBytes;
      this.#queued.rowImages = this.#queuedImages;
      this.#pendingImages = null;
      this.#pendingImageBytes = 0;
      this.#event.rowImages = null;
    } else {
      const into = this.#queued,
        from = this.#event;
      const priorTableCount = into.tableCount;
      into.lsn = from.lsn;
      into.catalog ||= from.catalog;
      into.keyChanges ||= from.keyChanges;
      into.replacement ||= from.replacement;
      into.unknown ||= from.unknown;
      for (let i = 0; i < from.tableCount; i++) {
        const id = from.tables[i] ?? 0;
        let found = false;
        for (let j = 0; j < into.tableCount; j++) if (into.tables[j] === id) found = true;
        if (!found) {
          if (into.tableCount === CHANGE_TABLE_LIMIT) into.unknown = true;
          else into.tables[into.tableCount++] = id;
        }
      }
      if (into.catalog || into.replacement || into.unknown) {
        this.#dropQueuedImages();
        this.#dropPendingImages();
      } else if (this.#queuedImages !== null || this.#pendingImages !== null) {
        if (this.#queuedImages === null) {
          this.#queuedImages = new Map();
          for (let j = 0; j < priorTableCount; j++) {
            const id = into.tables[j];
            if (id !== undefined) this.#queuedImages.set(id, { kind: "unknown" });
          }
        }
        const freed = mergeTableRowImages(
          this.#queuedImages,
          this.#pendingImages,
          from.tables,
          from.tableCount,
        );
        this.#queuedImageBytes = this.#queuedImageBytes + this.#pendingImageBytes - freed;
        if (freed > 0) this.budget.free(freed);
        this.#pendingImages = null;
        this.#pendingImageBytes = 0;
        this.#event.rowImages = null;
        this.#queued.rowImages = this.#queuedImages;
      }
    }
    this.#queuedPublication = true;
    this.#schedule();
  }
  /** Offline replacement owners call after their single root publication has succeeded. */
  replace(lsn: number): void {
    if (this.#closed) return;
    this.#dropPending();
    this.#dropPendingImages();
    this.#dropHistory();
    this.#floor = lsn;
    this.#event.tableCount = 0;
    this.#widen();
    this.#event.catalog = this.#event.replacement = true;
    this.#event.previousLsn = this.#event.lsn;
    this.#event.lsn = lsn;
    this.#prepared = null;
    this.notify();
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    if (this.#cancelTask !== null) this.#cancelTask();
    this.#cancelTask = null;
    this.#queuedPublication = false;
    this.#dropPending();
    this.#dropPendingImages();
    this.#dropQueuedImages();
    if (!this.#dispatching) this.#dropDispatchImages();
    this.#dropHistory();
    this.budget.free(this.#heldBytes);
    this.#heldBytes = 0;
    if (this.#heldImageBytes > 0) {
      this.budget.free(this.#heldImageBytes);
      this.#heldImageBytes = 0;
    }
    this.#watched.clear();
    this.budget.free(CHANGE_LISTENER_BYTES * this.#listeners.size);
    if (!this.#dispatching) this.budget.free(CHANGE_FEED_BYTES);
    this.#listeners.clear();
    this.#event.tableCount = 0;
  }
}
