import { sharedError } from "../errors.js";
import { ioLink, ownedController, type IoLink } from "../signals.js";
import { prepareGroup } from "../page/query-roots.js";
import {
  groupAggregateMinimum,
  readGroupAggregates,
  type ColumnChunk,
  type GroupAggregateBatchLease,
  type GroupAggregateRecord,
} from "../page/group-aggregate.js";
import type { ChunkReadOptions } from "../page/reader.js";
/**
 * The `scan` operator's source (ir/ir.ts): one table of a snapshot (access/snapshot.ts), every
 * segment in row-id order, batches of at most `BATCH_ROWS` rows and about `targetBytes`, its
 * `columns` in output order (plus a locator column when `emitLocator`), filtered by `filter`.
 *
 * ## Group segments: prune → pushed predicates → decode the selected positions
 * - **Prune.** The filter's pushable conjuncts (exec/pushdown.ts) are compiled per column chunk;
 *   a group whose chunk statistics rule one out is skipped without reading a page.
 * - **Select.** Per range of `BATCH_ROWS` positions: the live rows (`deletions().liveRows`), then
 *   each pushed conjunct `select`s qualifying positions on encoded pages (over a whole range,
 *   loading only the pages it cannot rule out) or `refine`s them (loading the pages they touch).
 * - **Decode.** At or above `DENSE_SELECTION` of the range every output column decodes densely
 *   (`decodeRange`, the selection kept; the residual then narrows it); below it only the selected
 *   positions (`gather`, a compact batch). There, with a residual (conjuncts not pushed down), its
 *   columns decode first, the residual narrows the candidates, and only then are the other
 *   columns gathered for the survivors.
 * - **Out-of-line values** (page/large-value.ts) are loaded for exactly what is decoded
 *   (`loadValues` for a dense range, `loadValuesOf` for positions) and released when the batch's
 *   borrow ends; pages before the next range are released as the scan moves on.
 * - **Byte-bounded batches.** A batch's decoded bytes (ColumnTarget.outputBytes: validity, values
 *   or codes, scales, limbs, specials, offsets, varlen bytes at full value lengths; plus
 *   locators) are known from page headers before any value is read; a batch that would pass
 *   `targetBytes` decodes a prefix of its positions and resumes with the rest. One row larger
 *   than the target is a batch of its own.
 * - **Reserved working set.** Before decoding, the scan prepays the batch's working set: the
 *   out-of-line values it leases and every target buffer it grows (`ScanMemory`, which both the
 *   targets and the chunk readers charge, draws on that reserve first). A refusal halves the
 *   batch; for one row the scan borrows a progress loan (memory/governor.ts rule 5)
 *   for it, and repays it once its buffers and values are back: when that batch's borrow ends,
 *   or at once when the residual rejected the row (before the scan moves on or borrows again).
 * - A column the group predates reads `ColumnDef.missing` (a constant).
 *
 * ## Direct selected-page consumers
 * Restricted scalar reductions may consume a completely selected stored step through
 * `pageConsumer`, without intermediate output vectors. Eligibility for every argument and
 * optional descriptor credit precede all transitions. Unsupported steps retain the ordinary
 * batch path. Existing byte sizing and 2048-row transition barriers remain unchanged; the
 * source's task pacing, read boundaries, abort and close still own every borrowed page.
 *
 * ## Memory segments
 * Read through `MemorySegmentScan` (exec/memory-scan.ts: one borrowed chunk at a time, zero copy
 * while resident); the whole filter is the residual there.
 *
 * ## Pacing and ending
 * - Work that emits nothing (ranges, chunks and groups filtered or pruned away) yields with a task
 *   once `yieldIntervalMs` has passed since the worker's task began (using the shared task clock,
 *   stamped by that yield; nothing here starts a slice, not construction nor a `next()`), so a
 *   long run of rejected rows does not hold the owner.
 * - At the end of the table the scan releases everything it holds (readers, values, buffers,
 *   scratch) and repays a loan. `abort` (a cancellation, an error, a LIMIT) does so at once and
 *   never throws; a `next()` suspended on a read then resolves null: whatever settles after the
 *   abort (a reader opened, a loan served) is closed or repaid, and nothing more is read, decoded
 *   or emitted. While the scan's own read still holds loan-backed bytes, the loan is repaid when
 *   that read settles and the step unwinds. `close` is `abort`, and reports a loan that another
 *   operator's bytes still hold.
 *
 * ## Dedicated terminal output (opt-in)
 * Complete unfiltered groups without locators, deletions or missing columns may decode directly
 * into tight, fresh buffers. Text stays UTF-8 bytes or dictionary codes; dictionary lifetimes
 * and charges extend through retained output, including after source end/abort. SourceItem.transfer
 * marks only these buffers detachable; pages,
 * dictionaries and pooled slabs are never marked. Charges survive detachment until release.
 * Four batch credits and a four-MiB threshold (plus the current batch) bound retained output;
 * a loan-backed output must be released before the next step. Memory segments keep borrowing.
 *
 * ## Borrowing, sync-when-cached
 * A batch's vectors are the scan's own buffers (or a memory segment's lent chunk), valid until the
 * next `next()`: the pipeline asks again only after the batch's borrow ended. Every access call is
 * `MaybePromise`; `next()` returns a value when everything it needed was resident (the generator
 * below runs synchronously until a call actually returns a Promise).
 */
import type { TaskWork } from "../task.js";
import type { MaybePromise } from "../access/key-index.js";
import type { ColumnDef } from "../access/catalog.js";
import {
  MEMORY_CHUNK_ROWS,
  type ChunkOutput,
  type DeletionVector,
  type GroupSegment,
  type MemorySegment,
  type Segment,
  type TableSnapshot,
} from "../access/snapshot.js";
import type { BlobRef, ByteBudget, SpaceReader } from "../access/space.js";
import { VOLATILE_FUNCTIONS } from "../ir/functions.js";
import type { ScalarExpr } from "../ir/ir.js";
import { MemoryAdmissionError, type Loan } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import { layoutOf, type PhysicalType } from "../types.js";
import type { EncodedPageCheck } from "../page/consume.js";
import { readRefused } from "../page/read-ahead.js";
import { blobOf, DecodeFact } from "../page/reader.js";
import { LOCATOR_POSITIONS } from "../vector/locator.js";
import {
  BATCH_ROWS,
  BATCH_TARGET_BYTES,
  allocateFlat,
  dataBytes,
  type Batch,
  type FlatVector,
  type Selection,
  type Vector,
} from "../vector/vector.js";
import {
  ColumnTarget,
  type DecodeSpec,
  type TargetMemory,
  type OwnedColumn,
} from "./column-target.js";
import { Predicate } from "./filter.js";
import {
  DeferredInitPlanError,
  hasNextvalCall,
  PendingSequenceError,
  type CompileContext,
} from "./kernels/compile.js";
import { ExpressionMemoryError } from "./kernels/vectors.js";
import { MemorySegmentScan } from "./memory-scan.js";
import {
  YIELD_INTERVAL_MS,
  isPromise,
  afterYield,
  clockFor,
  type TaskClock,
  yieldTask,
  type BatchSource,
  type SourceItem,
  type Transfer,
} from "./pipeline.js";
import {
  CompiledFallback,
  pushedColumn,
  splitFilter,
  loadProfiled,
  type PushedColumn,
  type PushedPredicate,
} from "./pushdown.js";
import { engineChunkReads, type ChunkPages, type ChunkReads, type ColumnChunkRef } from "./scan.js";
import { type AheadBudget, ReadAhead } from "../page/read-ahead.js";
import { isDictionaryPage } from "../page/sizing-need.js";
import { PAGE_CONSUMER_METADATA_BYTES, type ScanPageConsumer } from "./page-consumer.js";
import type { TopNScanGate } from "./sort-keys.js";

/** Read-only Top-N leading-key pushdown hint from a downstream SortOperator. */
export interface ScanTopNHint {
  /** Output column index (in TableScan's `columns` array) of the leading sort key. */
  readonly column: number;
  readonly gate: TopNScanGate;
}

/** Fixed staging needed when a scan reaches a resident or re-pointed memory segment.
 * The executor reserves this before keeping other breaker buffers resident. */
export function memoryScanBufferBytes(types: readonly PhysicalType[]): number {
  return (
    types.reduce((sum, type) => sum + dataBytes(type, BATCH_ROWS), 0) +
    types.length * BATCH_ROWS * Int32Array.BYTES_PER_ELEMENT +
    MEMORY_CHUNK_ROWS * Uint16Array.BYTES_PER_ELEMENT
  );
}

/** Immutable [0, 1, …, 65535] table for zero-copy contiguous row views in EncodedTableScan. */
const DENSE_ROWS_TAG = Symbol.for("minnow.next.denseRowsBuffer");
let denseRowsCache: Uint16Array | null = null;
function denseRowsView(from: number, to: number): Uint16Array {
  let table = denseRowsCache;
  if (table === null) {
    table = new Uint16Array(LOCATOR_POSITIONS);
    for (let i = 0; i < LOCATOR_POSITIONS; i++) table[i] = i;
    Object.defineProperty(table.buffer, DENSE_ROWS_TAG, { value: true });
    denseRowsCache = table;
  }
  return table.subarray(from, to);
}

/** True when every validity bit in `[0, length)` is 1. */
function allValid(validity: Uint32Array, length: number): boolean {
  const fullWords = length >>> 5;
  for (let w = 0; w < fullWords; w++) if (validity[w] !== 0xffff_ffff) return false;
  const rem = length & 31;
  if (rem !== 0) {
    const mask = ((1 << rem) >>> 0) - 1;
    if (((validity[fullWords] ?? 0) & mask) !== mask) return false;
  }
  return true;
}

/** `xs[i]`, which must exist. */
function at<T>(xs: readonly T[], i: number): T {
  const x = xs[i];
  if (x === undefined) throw new RangeError(`no element ${String(i)}`);
  return x;
}

/**
 * Byte splitting can leave a compact selection that is still one contiguous range. Preserve
 * that range through sizing, loading and decoding instead of walking its rows per column.
 * Check every position: endpoints alone would accept a selection with interior gaps/duplicates.
 */
function specForRows(rows: Uint16Array, count: number): DecodeSpec {
  if (count === 0) return { rows, count };
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  const from = rows[0] as number;
  if ((rows[count - 1] as number) !== from + count - 1) return { rows, count };
  for (let k = 1; k < count - 1; k++) {
    if ((rows[k] as number) !== from + k) return { rows, count };
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  return { from, to: from + count };
}

/**
 * `specForRows` for `rows[0 … count)` when `known` already classifies `rows[0 … knownCount)`
 * (the same positions, possibly in another array). A prefix of a contiguous run is contiguous, so
 * shrinking a batch never re-walks it; a gapped selection is walked again, up to its first gap.
 */
function specForPrefix(
  rows: Uint16Array,
  count: number,
  known: DecodeSpec,
  knownCount: number,
): DecodeSpec {
  if ("from" in known && count > 0 && count <= knownCount)
    return count === knownCount ? known : { from: known.from, to: known.from + count };
  return specForRows(rows, count);
}

/** At or above this share of a range's positions selected, decode the range densely (40 %). */
export const DENSE_SELECTION = 0.4;

/** What the scan counts (diagnostics, tests, benches). */
export interface ScanStats {
  /** Encoded data pages first opened by a chunk reader (including cache hits). */
  pagesRead: number;
  /** Pages directly ruled out by whole-group or encoded page bounds, once per predicate. */
  pagesPruned: number;
  groupsPruned: number;
  groupsRead: number;
  denseBatches: number;
  gatherBatches: number;
  /** Batches a residual narrowed (or emptied). */
  residualBatches: number;
  memoryBatches: number;
  /** Batches cut short by the byte target. */
  splits: number;
  loans: number;
  /** Pushed conjuncts per chunk evaluated on encoded pages, and on decoded values. */
  encodedPredicates: number;
  decodedPredicates: number;
  /** Yields requested directly by this scan; reader-window task yields are not counted here. */
  yields: number;
  /** Top-N key batches spanning more than one encoded page of the leading sort key. */
  topNMultiPageBatches: number;
  /** Dense Top-N late-materialization batches that fell back to the split path after filtering. */
  topNFallbacks: number;
  /** Dense Top-N fallbacks whose input range was already filtered (count < span). */
  topNFilteredFallbacks: number;
}

export interface TableScanOptions {
  /** The pin owner's charged immutable cache, resolved before wrapping page reads. */
  readonly directories?: NonNullable<ChunkReadOptions["directories"]>;
  /** Non-retaining sources borrow hits without admitting directory misses, even
   * when coalesced windows are disabled or refused. */
  readonly directoryOnce?: boolean;
  /** Open stored chunk readers with `once: true` (one-pass payload reads without cache admission). */
  readonly pageOnce?: boolean;
  /** Fresh detachable outputs for terminal unfiltered groups without locators/deletions/missing columns.
   * true flattens dictionaries to UTF-8; "dictionary" preserves codes and retains dictionary charges.
   * At most four batches / four target MiB (plus one oversized row) may be retained.
   * Other sources/plans retain their ordinary borrowed contract.
   */
  readonly transferOutputs?: boolean | "dictionary";
  /** Terminal ownership: allocate dedicated buffers in this result budget from creation.
   * Without it, detachable output stays charged to the scan budget. Refusal shrinks a batch;
   * an output budget refusing even one row is reported (no second grant's progress loan),
   * unless the terminal caller permits ordinary borrowed output with borrowOutputOnRefusal.
   */
  readonly outputBudget?: ByteBudget;
  readonly outputBuffers?: {
    take(bytes: number): ArrayBuffer | null;
    outputSize?(bytes: number): number;
  };
  /** Owning terminal consumer resolves each dictionary's wire form before sizing output. */
  readonly outputDictionary?: (dictionary: FlatVector) => boolean;
  /** Terminal transfer optimization may use ordinary borrowed decode on one-row refusal. */
  readonly borrowOutputOnRefusal?: boolean;
  /** Full unfiltered scans: one-pass coalesced row windows when the reader factory supports it.
   * Opt-in stored-byte target; absent/zero keeps cached per-batch reads.
   * Filtered/deleted groups stay selective. Refusal shrinks the window, then falls back.
   */
  readonly readWindowBytes?: number;
  /** EncodedTableScan only: direct reduction of selected stored pages.
   * Residuals, locators, missing/unsupported
   * pages and memory segments retain the ordinary bounded batch route.
   */
  readonly pageConsumer?: ScanPageConsumer;
  readonly table: TableSnapshot;
  readonly pages: SpaceReader;
  readonly reads: ChunkReads;
  /** Page leases, dictionaries and decode buffers are charged here (the scan's grant). */
  readonly budget: ByteBudget;
  /** Catalog column ids, in output order. */
  readonly columns: readonly number[];
  /** Index fetch only: consecutive physical locators in one stored group, read one row per step. */
  readonly locatorRun?: {
    readonly group: GroupSegment;
    readonly from: number;
    readonly to: number;
  };
  /** Over the output columns; null: every live row. */
  readonly filter: ScalarExpr | null;
  readonly emitLocator: boolean;
  /** Kernels compile from here (its arena, parameter slots); `input` is ignored. */
  readonly context: CompileContext;
  /** The pipeline grant's progress loans; without them a refused single row fails. */
  readonly loans?: { borrow(bytes: number): Promise<Loan> };
  /** Acquires temporary memory for a required single-row filter expression step, or throws a
   * properly classified `MemoryAdmissionError` (deterministic vs transient). */
  readonly growFilter?: (bytes: number) => Promise<Loan | null>;
  /**
   * False: pushed conjuncts run on decoded values (the fallback) even where the page format
   * pushes them down (tests compare the two). Default true.
   */
  readonly encodedPushdown?: boolean;
  /** False: no pushdown, dense decode, the whole filter on decoded values (decode-then-filter). */
  readonly pushdown?: boolean;
  readonly targetBytes?: number;
  /** Executor admission includes the write path's complete publication-stable memory step. */
  readonly boundedMemory?: boolean;
  /**
   * Given the step in flight when the scan is aborted, which still holds what it reads (a read of
   * recent rows keeps its view's pin and charges the scan's grant) until it unwinds: the caller's
   * resource fence waits for it (exec/plan.ts registers it with the execution's retirement,
   * `trackSizing`; exec/late-fetch.ts likewise). LIVE-RUNTIME-GOVERNOR-LEAK: without it a
   * cancelled live re-execution settled while its scan still streamed a value, and 4,409,396 B
   * stayed held after the owner closed. A caller that aborts only once its awaited `next()` has
   * settled (a point fetch, a domain probe), or whose close awaits that `next()` (prefix images,
   * command checks), has no step in flight to hand over.
   */
  readonly retire?: (work: Promise<unknown>) => void;
  /** A streaming consumer's remaining demand, including OFFSET. Bounds emitted rows and
   * payload decode; predicates/deletions inspect vectorized ranges first. Zero ends the source.
   * Update between batches. A breaker or separate filter starts a new domain. Default: full batches. */
  readonly rowsNeeded?: () => number;
  /**
   * Out-of-line values are read one row at a time: the scan was admitted for one row's
   * (`ReadBound.batchRows`). Rows whose values are all in their pages, and recent rows, come in
   * batches: the same bound admits a read interval of those pages and `targetBytes` of output.
   */
  readonly singleRows?: boolean;
  /** Rows whose pages are read and held together, and the most a batch has (`ReadBound.spanRows`). */
  readonly intervalRows?: number;
  /**
   * The consumer's own demand where `rowsNeeded` also holds a step to fewer rows (one-row steps
   * under pressure): how far pages may be read ahead. Default: `rowsNeeded`, else the whole source.
   */
  readonly rowsAhead?: () => number;
  /**
   * Free memory for pages read ahead when `budget` has no room for them. A scan with small batches
   * has a small budget, but how far it reads ahead follows what is free. `giveBack` returns it.
   */
  readonly admitAhead?: (bytes: number, giveBack: () => void) => AheadBudget | null;
  /** Synchronous work between the scan's task yields (default `YIELD_INTERVAL_MS`). */
  readonly yieldIntervalMs?: number;
  /** The clock in ms (default `performance.now`); injectable for tests. */
  readonly now?: () => number;
  /** Optional Top-N leading-key pushdown hint from an immediate SortOperator. */
  readonly topN?: ScanTopNHint;
}

// ── Sync-when-possible steps ────────────────────────────────────────────────────────────────

type Step<T> = Generator<Promise<unknown>, T, unknown>;

/** Thrown into a step resumed after `abort`: it unwinds (closing what it opened) to `next`. */
class ScanAborted extends Error {}
const scanAborted = sharedError(() => new ScanAborted("The scan was aborted"));

// ── Group segments ──────────────────────────────────────────────────────────────────────────

/** One output column of an open group: its reader and target, or the group predates it. */
interface GroupColumn {
  ownedDictionary?: boolean;
  dictionarySent?: boolean;
  opened: boolean;
  hasLarge: boolean;
  pages: ChunkPages | null;
  /** The group predates the column: every row is this value (`ColumnDef.missing` or NULL). */
  missing: FlatVector | null;
}

/** An open group segment and where the scan is in it. */
class OpenGroup {
  owned: boolean;
  retained: number;
  retired: boolean;
  allOpen: boolean;
  windowRows: number;
  windowEnd: number;
  anyLarge: boolean;
  readonly releasedThrough: number[];
  readonly releaseAt: Int32Array;
  readonly segment: GroupSegment;
  readonly columns: readonly GroupColumn[];
  readonly pushed: readonly PushedColumn[];
  /** Pushed conjunct indices deferred to the budgeted decode path (out-of-line ordering). */
  readonly deferred: readonly number[];
  readonly deletions: DeletionVector | null;
  /** Exact sorted physical positions for a private late-fetch view (`Picks`). */
  readonly pickedRows: Uint16Array | null;
  pickedAt: number;
  /** Next range start. */
  from: number;
  /** Positions (in the scan's `#pending`) still to emit from the current range. */
  pendingCount: number;
  pendingFrom: number;
  pendingTo: number;
  /** True when the pending positions are the full contiguous range `[pendingFrom, pendingTo)`. */
  pendingAll: boolean;
  /** True when pending positions already passed `#residual` (late-mat fallback to gather). */
  pendingFiltered: boolean;
  /** How often a batch took pending positions, which cannot be tried again. */
  taken = 0;
  /** The pending positions are the whole selection of their range (nothing emitted yet). */
  fresh: boolean;
  /**
   * Its pages of several intervals were refused together. The scan is admitted for the pages of
   * one interval (page/read-bounds.ts `spanRows`); more are optional, so from here on it holds
   * and emits one at a time.
   */
  oneInterval = false;

  constructor(init: {
    owned: boolean;
    retained: number;
    retired: boolean;
    allOpen: boolean;
    windowRows: number;
    windowEnd: number;
    anyLarge: boolean;
    releasedThrough: number[];
    releaseAt: Int32Array;
    segment: GroupSegment;
    columns: readonly GroupColumn[];
    pushed: readonly PushedColumn[];
    deferred: readonly number[];
    deletions: DeletionVector | null;
    pickedRows: Uint16Array | null;
    pickedAt: number;
    from: number;
    pendingCount: number;
    pendingFrom: number;
    pendingTo: number;
    pendingAll: boolean;
    pendingFiltered: boolean;
    fresh: boolean;
  }) {
    this.owned = init.owned;
    this.retained = init.retained;
    this.retired = init.retired;
    this.allOpen = init.allOpen;
    this.windowRows = init.windowRows;
    this.windowEnd = init.windowEnd;
    this.anyLarge = init.anyLarge;
    this.releasedThrough = init.releasedThrough;
    this.releaseAt = init.releaseAt;
    this.segment = init.segment;
    this.columns = init.columns;
    this.pushed = init.pushed;
    this.deferred = init.deferred;
    this.deletions = init.deletions;
    this.pickedRows = init.pickedRows;
    this.pickedAt = init.pickedAt;
    this.from = init.from;
    this.pendingCount = init.pendingCount;
    this.pendingFrom = init.pendingFrom;
    this.pendingTo = init.pendingTo;
    this.pendingAll = init.pendingAll;
    this.pendingFiltered = init.pendingFiltered;
    this.fresh = init.fresh;
  }

  /**
   * Re-aims this open group at a new locator-run start `from`, releasing any column pages that
   * must be reread backwards and resetting all cursor/pending/window state in one place.
   */
  rewind(from: number): void {
    if (from < this.from) {
      for (const col of this.columns) {
        const pages = col.pages;
        if (pages === null) continue;
        const [page] = pages.pagesInRange(from, from + 1);
        if (!pages.isLoaded(page)) pages.release();
      }
    }
    this.from = from;
    this.pendingCount = 0;
    this.pendingFrom = from;
    this.pendingTo = from;
    this.pendingAll = false;
    this.pendingFiltered = false;
    this.fresh = true;
    this.windowRows = 0;
    this.windowEnd = 0;
    this.releasedThrough.fill(0);
    this.releaseAt.fill(-1);
  }
}

/** Skipping a source decode cannot hide its demanded safe-number checks. The source
 * retains its original dense/gather spec; this certificate inspects no scalar values.
 */
const DECODE_HEADER_PROVES_SAFE: EncodedPageCheck = (view) =>
  view.allNull || !view.safe || view.boundSafe;

/**
 * Memory charged through the scan's budget: its own buffers (`take`) and, as the `ByteBudget` its
 * chunk readers charge, their page and value leases. `reserve` holds bytes taken ahead of a
 * decode; both kinds of charge draw on it first, so one prepayment covers a decode's whole
 * working set (values leased and the buffers decoded into).
 */
class ScanMemory implements TargetMemory, ByteBudget {
  reserve = 0;
  /** Optional memory of the scan's own (its read-ahead): given back before anything is refused. */
  spare: { readonly held: boolean; drop(): void } | null = null;
  constructor(
    readonly budget: ByteBudget,
    readonly buffers?: {
      take(bytes: number): ArrayBuffer | null;
      outputSize?(bytes: number): number;
    },
  ) {}
  outputSize = (bytes: number): number => this.buffers?.outputSize?.(bytes) ?? bytes;
  reuse(bytes: number): ArrayBuffer | null {
    return this.buffers?.take(bytes) ?? null;
  }
  allocate(bytes: number): boolean {
    if (bytes <= this.reserve) {
      this.reserve -= bytes;
      return true;
    }
    if (!this.#more(bytes - this.reserve)) return false;
    this.reserve = 0;
    return true;
  }
  /**
   * Optional room (format/manifest-codec.ts `OptionalParseBudget`), forwarded: a cached root probe
   * through the scan's memory must not raise the owner's mandatory requirement (a sizing pass's
   * `required`, read-step `sourceBudget`'s refused watermark).
   */
  optionalAllocate(bytes: number): boolean {
    if (bytes <= this.reserve) {
      this.reserve -= bytes;
      return true;
    }
    if (!this.#optional(bytes - this.reserve)) return false;
    this.reserve = 0;
    return true;
  }
  #optional(bytes: number): boolean {
    const owner = this.budget as ByteBudget & { optionalAllocate?(bytes: number): boolean };
    return owner.optionalAllocate?.(bytes) ?? owner.allocate(bytes);
  }
  #more(bytes: number): boolean {
    if (this.spare?.held === true) {
      if (this.#optional(bytes)) return true;
      this.spare.drop();
    }
    return this.budget.allocate(bytes);
  }
  free(bytes: number): void {
    this.budget.free(bytes);
  }
  take(bytes: number): void {
    if (!this.allocate(bytes))
      throw rowRefused(bytes, `A ${String(bytes)}-byte scan buffer was refused by its grant`);
  }
  give(bytes: number): void {
    this.free(bytes);
  }
  /** Takes `bytes` ahead of a decode; false when the budget refuses. */
  prepay(bytes: number): boolean {
    if (bytes <= 0) return true;
    if (!this.#more(bytes)) return false;
    this.reserve += bytes;
    return true;
  }
  /** Returns an unused reserve. */
  settle(): void {
    if (this.reserve > 0) this.budget.free(this.reserve);
    this.reserve = 0;
  }
}

function hasLargeRegion(pages: ChunkPages): boolean {
  if (pages.pageEntry === undefined) return false;
  const [first, stop] = pages.pagesInRange(0, pages.rowCount);
  for (let p = first; p < stop; p++) if (pages.pageEntry(p).largeRegion !== undefined) return true;
  return false;
}

/**
 * Whether memory was refused to a step of the scan, in whichever account the step reached: its
 * reads', its own buffers', a fallback predicate's, or its progress lane.
 */
export function stepRefused(error: unknown): error is Error & { readonly bytes: number | null } {
  return (
    readRefused(error) ||
    error instanceof MemoryAdmissionError ||
    error instanceof ExpressionMemoryError
  );
}

/** The scan's smallest step does not fit its memory: SQLSTATE 53200, never an untyped error. */
function rowRefused(bytes: number, why: string): MemoryAdmissionError {
  return new MemoryAdmissionError("table scan", bytes, 0, `has no room for one step. ${why}`);
}

/** The scan's fixed scratch: position lists, selections and (with `emitLocator`) locators. */
export function scanScratchBytes(emitLocator: boolean): number {
  // The constant placeholder owns one boolean slot beside the five position lists.
  return 1 + 5 * BATCH_ROWS * Uint16Array.BYTES_PER_ELEMENT + (emitLocator ? BATCH_ROWS * 8 : 0);
}

const EMPTY_LOCATORS = new Float64Array(0);
const SHARED_PLACEHOLDER: Vector = {
  form: "constant",
  type: { kind: "bool" },
  length: 0,
  value: allocateFlat({ kind: "bool" }, 1),
};

/** Pages one column has to load for a batch. */
interface PageLoad {
  readonly column: number;
  readonly reader: ChunkPages;
  readonly pages: readonly number[];
}

const SCAN_SCRATCH_POOL: ArrayBuffer[] = [];
const MAX_SCAN_SCRATCH_POOL = 8;

function acquireScanScratch(): ArrayBuffer {
  return SCAN_SCRATCH_POOL.pop() ?? new ArrayBuffer(BATCH_ROWS * 10);
}

export class TableScan implements BatchSource {
  readonly stats: ScanStats = {
    pagesRead: 0,
    pagesPruned: 0,
    groupsPruned: 0,
    groupsRead: 0,
    denseBatches: 0,
    gatherBatches: 0,
    residualBatches: 0,
    memoryBatches: 0,
    splits: 0,
    loans: 0,
    encodedPredicates: 0,
    decodedPredicates: 0,
    yields: 0,
    topNMultiPageBatches: 0,
    topNFallbacks: 0,
    topNFilteredFallbacks: 0,
  };
  readonly #options: TableScanOptions;
  readonly #transferOutputs: boolean | "dictionary";
  #ownedBytes = 0;
  #ownedCount = 0;
  readonly #ownedWaiters = new Set<() => void>();
  readonly #defs: readonly ColumnDef[];
  readonly #types: readonly PhysicalType[];
  readonly #pushed: readonly PushedPredicate[];
  readonly #fallbacks: readonly CompiledFallback[];
  readonly #residual: Predicate | null;
  /** Output columns the residual reads (decoded first on the gather path). */
  readonly #residualColumns: ReadonlySet<number>;
  readonly #residualColList: readonly number[];
  readonly #nonResidualColList: readonly number[];
  /** Columns opened eagerly in `#open` (null = open all output columns eagerly). */
  readonly #eagerOpenSet: ReadonlySet<number> | null;
  readonly #topN: ScanTopNHint | null;
  readonly #topNColList: readonly number[];
  readonly #nonTopNColList: readonly number[];
  readonly #segmentOrder: readonly number[] | null;
  readonly #all: readonly number[];
  readonly #memory: ScanMemory;
  readonly #ownedMemory: ScanMemory;
  #targets: ColumnTarget[] | null = null;
  #ensureTargets(): ColumnTarget[] {
    return (this.#targets ??= this.#types.map(
      (type) => new ColumnTarget(type, BATCH_ROWS, this.#memory),
    ));
  }
  readonly #scratchBytes: number;
  readonly #scratchBuf: ArrayBuffer;
  #scratchReleased = false;
  readonly #positions: Uint16Array;
  readonly #survivors: Uint16Array;
  /** The open group's positions still to emit (one group is open at a time). */
  readonly #pending: Uint16Array;
  readonly #selection: Selection;
  readonly #live: Selection;
  readonly #locators: Float64Array;
  readonly #locatorType: PhysicalType;
  readonly #placeholder: Vector;
  readonly #target: number;
  readonly #interval: number;
  readonly #intervalRows: number;
  /** The worker's task clock, or a test's: no slice start of its own. */
  readonly #clock: TaskClock;
  readonly #readTask: TaskWork | undefined;
  #segment = 0;
  #group: OpenGroup | null = null;
  #memoryScan: MemorySegmentScan | null = null;
  #memoryFilterRetired = 0;
  /** Memory segments' staging (re-pointed chunks decode into it) and selection, charged. */
  #memoryOut: { out: ChunkOutput[]; selection: Selection; bytes: number } | null = null;
  #memColumns: Vector[] | null = null;
  #loan: Loan | null = null;
  readonly #readAbort = ownedController();
  readonly #reads: ChunkReads;
  /** The scan's reader: serves the directories read ahead for a group's columns, if any. */
  readonly #pages: SpaceReader;
  /** The store's reads cost a transaction each: gather them (`ExtentReader.transactionalReads`). */
  readonly #transactional: boolean;
  #ahead: ReadAhead | null = null;
  /**
   * An injected `ChunkReads` is code outside the engine: each open gets an I/O target of its own
   * (`ioLink`), for its signal and its task's, so one reader's listener cannot keep another's
   * cancellation from running. They are released when their stored group closes so links do not
   * accumulate across a long scan, and they share one identity (`signalIdentity`), so a factory's
   * `loadTogether` still coalesces a group's readers across columns. The engine's own readers take
   * the owned signal: they link each storage read themselves (exec/read-step.ts).
   */
  readonly #injected: boolean;
  readonly #groupLinks = new Map<GroupSegment, IoLink[]>();
  readonly #sequenceAttempt: { value: number } | null;
  #aborted = false;
  #released = false;
  #locatorRun: TableScanOptions["locatorRun"];
  /** The suspended step's resumption, settled once it has run to its end (`retire`). */
  #inFlight: Promise<unknown> | null = null;

  constructor(options: TableScanOptions) {
    this.#options = options;
    this.#locatorRun = options.locatorRun;
    this.#reads = options.reads;
    this.#injected = !engineChunkReads(options.reads);
    this.#transactional = !this.#injected && options.pages.transactionalReads === true;
    const { pages } = options;
    this.#pages = this.#transactional
      ? {
          transactionalReads: true,
          peek: (ref, peek) => this.#ahead?.peek(ref) ?? pages.peek(ref, peek),
          parsed: (ref) => pages.parsed?.(ref) ?? null,
          attach: (ref, parsed, bytes, of) => pages.attach?.(ref, parsed, bytes, of) ?? false,
          read: async (refs, read) =>
            this.#ahead?.lease(refs, read.budget) ?? pages.read(refs, read),
        }
      : pages;
    this.#transferOutputs =
      (options.transferOutputs === true || options.transferOutputs === "dictionary") &&
      options.filter === null &&
      !options.emitLocator &&
      options.topN === undefined
        ? options.transferOutputs
        : false;
    const table = options.table;
    const tableCols = table.columns;
    if (tableCols.length <= 8) {
      this.#defs = options.columns.map((id) => {
        const def = tableCols.find((column) => column.id === id);
        if (def === undefined) throw new RangeError(`Column ${String(id)} is not in the table`);
        return def;
      });
    } else {
      let byId: Map<number, ColumnDef> | null = null;
      this.#defs = options.columns.map((id) => {
        const direct = tableCols[id - 1];
        if (direct?.id === id) return direct;
        const direct0 = tableCols[id];
        if (direct0?.id === id) return direct0;
        if (byId === null) {
          byId = new Map<number, ColumnDef>();
          for (const col of tableCols) byId.set(col.id, col);
        }
        const def = byId.get(id);
        if (def === undefined) throw new RangeError(`Column ${String(id)} is not in the table`);
        return def;
      });
    }
    this.#types = this.#defs.map((def) => def.type);
    this.#all = this.#defs.map((_, c) => c);
    this.#sequenceAttempt =
      options.filter !== null && hasNextvalCall(options.filter) ? { value: 0 } : null;
    const context: CompileContext = {
      ...options.context,
      input: this.#types,
      ...(this.#sequenceAttempt === null ? {} : { sequenceAttempt: this.#sequenceAttempt }),
    };
    const pendingInit = options.context.params.pendingInitSlots;
    const pushdownSlots =
      pendingInit !== undefined && pendingInit.size > 0
        ? (options.context.params.slots.map((v, i) =>
            pendingInit.has(i) ? undefined : v,
          ) as unknown as readonly FlatVector[])
        : options.context.params.slots;
    const split =
      options.pushdown === false
        ? { pushed: [], residual: options.filter }
        : splitFilter(options.filter, this.#types, pushdownSlots);
    this.#pushed = split.pushed;
    const decoded = new Map<number, ColumnTarget>();
    this.#fallbacks = split.pushed.map((pushed) => {
      const type = at(this.#types, pushed.column);
      let target = decoded.get(pushed.column);
      if (target === undefined)
        decoded.set(
          pushed.column,
          (target = new ColumnTarget(type, context.arena.capacity, context.arena)),
        );
      return new CompiledFallback(pushed, type, context, target);
    });
    this.#residual = split.residual === null ? null : new Predicate(split.residual, context);
    this.#residualColumns = new Set(split.residual === null ? [] : columnsOf(split.residual));
    this.#residualColList = [...this.#residualColumns];
    this.#nonResidualColList = this.#all.filter((c) => !this.#residualColumns.has(c));
    this.#topN =
      options.topN !== undefined &&
      options.pushdown !== false &&
      options.locatorRun === undefined &&
      options.pageConsumer === undefined &&
      this.#sequenceAttempt === null &&
      (options.filter === null || !exprMayBeVolatile(options.filter)) &&
      options.topN.column >= 0 &&
      options.topN.column < this.#defs.length
        ? options.topN
        : null;
    this.#topNColList = this.#topN === null ? [] : [this.#topN.column];
    this.#nonTopNColList =
      this.#topN === null ? [] : this.#all.filter((c) => c !== this.#topN?.column);
    if (this.#topN !== null && table.segments.length > 1 && this.#topN.gate.direction === "desc") {
      // Visit newest segments first (memory tail reverse, then durable groups reverse) so
      // chronological DESC Top-N establishes a tight threshold on the first segment and prunes
      // older groups unread.
      const order: number[] = [];
      for (let i = table.segments.length - 1; i >= 0; i--) {
        if (table.segments[i]?.kind === "memory") order.push(i);
      }
      for (let i = table.segments.length - 1; i >= 0; i--) {
        if (table.segments[i]?.kind === "group") order.push(i);
      }
      this.#segmentOrder = order;
    } else {
      this.#segmentOrder = null;
    }
    if (options.pushdown !== false && options.locatorRun === undefined && this.#defs.length > 1) {
      if (this.#pushed.length > 0) {
        const pushedSet = new Set(this.#pushed.map((p) => p.column));
        this.#eagerOpenSet = pushedSet.size < this.#defs.length ? pushedSet : null;
      } else if (
        this.#residual !== null &&
        this.#residualColList.length > 0 &&
        this.#nonResidualColList.length > 0
      ) {
        this.#eagerOpenSet = this.#residualColumns;
      } else if (this.#topN !== null) {
        this.#eagerOpenSet = new Set([this.#topN.column]);
      } else {
        this.#eagerOpenSet = null;
      }
    } else {
      this.#eagerOpenSet = null;
    }
    this.#memory = new ScanMemory(options.budget);
    this.#ownedMemory =
      options.outputBudget === undefined || options.outputBudget === options.budget
        ? this.#memory
        : new ScanMemory(options.outputBudget, options.outputBuffers);
    // The scratch is charged before it is built (a refusal throws, holding nothing).
    const scratch = scanScratchBytes(options.emitLocator);
    this.#memory.take(scratch);
    try {
      const scratchBuf = acquireScanScratch();
      this.#scratchBuf = scratchBuf;
      this.#positions = new Uint16Array(scratchBuf, 0, BATCH_ROWS);
      this.#survivors = new Uint16Array(scratchBuf, BATCH_ROWS * 2, BATCH_ROWS);
      this.#pending = new Uint16Array(scratchBuf, BATCH_ROWS * 4, BATCH_ROWS);
      this.#selection = { rows: new Uint16Array(scratchBuf, BATCH_ROWS * 6, BATCH_ROWS), count: 0 };
      this.#live = { rows: new Uint16Array(scratchBuf, BATCH_ROWS * 8, BATCH_ROWS), count: 0 };
      this.#locators = options.emitLocator ? new Float64Array(BATCH_ROWS) : EMPTY_LOCATORS;
    } catch (error) {
      this.#memory.give(scratch);
      throw error;
    }
    this.#scratchBytes = scratch;
    this.#locatorType = { kind: "locator", tableId: table.tableId };
    this.#placeholder = SHARED_PLACEHOLDER;
    this.#target = options.targetBytes ?? BATCH_TARGET_BYTES;
    this.#interval = options.yieldIntervalMs ?? YIELD_INTERVAL_MS;
    this.#intervalRows = Math.min(BATCH_ROWS, options.intervalRows ?? BATCH_ROWS);
    this.#clock = clockFor(options.now);
    this.#readTask = Number.isFinite(this.#interval)
      ? { clock: this.#clock, signal: this.#readAbort.signal }
      : undefined;
  }

  /** Charged allocation components; these are not physical RSS attribution. */
  get memoryStats(): {
    reusedDecodeBytes: number;
    ownedOutputBytes: number;
    ownedOutputInQueryBytes: number;
    outputReserveBytes: number;
    scratchBytes: number;
    reserveBytes: number;
  } {
    return {
      reusedDecodeBytes:
        this.#targets === null ? 0 : this.#targets.reduce((n, t) => n + t.chargedBytes, 0),
      ownedOutputBytes: this.#ownedBytes,
      ownedOutputInQueryBytes: this.#ownedMemory === this.#memory ? this.#ownedBytes : 0,
      outputReserveBytes: this.#ownedMemory === this.#memory ? 0 : this.#ownedMemory.reserve,
      scratchBytes: this.#released ? 0 : this.#scratchBytes,
      reserveBytes: this.#memory.reserve,
    };
  }

  next(): MaybePromise<SourceItem | null> {
    // No slice starts here: a caller resuming at once (a resolved Promise, a
    // microtask) is no task yield; only a yield begins the worker's task.
    const fast = this.#trySyncDense();
    if (fast !== undefined) return fast;
    return this.#run(this.#next());
  }

  /**
   * Zero-generator fast path for an open, unfiltered, deletion-free group whose next dense batch's
   * pages are already loaded in memory. Returns `undefined` to fall back to the full generator.
   */
  #trySyncDense(): SourceItem | undefined {
    const group = this.#group;
    if (
      group === null ||
      this.#aborted ||
      this.#loan !== null ||
      this.#options.filter !== null ||
      this.#topN !== null ||
      this.emitReserved !== TableScan.prototype.emitReserved ||
      this.#locatorRun !== undefined ||
      group.deletions !== null ||
      group.pickedRows !== null ||
      group.pendingCount !== 0 ||
      group.anyLarge ||
      this.#ownedCount >= 4 ||
      this.#ownedBytes >= 4 * BATCH_TARGET_BYTES
    )
      return undefined;
    const needed = this.#rowsNeeded();
    if (needed === 0) return undefined;
    const end = group.segment.rowCount;
    const from = group.from;
    if (from >= end) return undefined;
    const to = Math.min(from + needed, end);
    if (group.windowRows > 0 && to > group.windowEnd) return undefined;
    const cols = group.columns;
    const inWindow = group.windowRows > 0 && to <= group.windowEnd;
    if (!inWindow) {
      for (const col of cols) {
        const pages = col.pages;
        if (pages === null) continue;
        const [first, stop] = pages.pagesInRange(from, to);
        for (let p = first; p < stop; p++) if (!pages.isLoaded(p)) return undefined;
      }
    }
    this.#endBorrow();
    this.#releaseBefore(group, from);
    const spec: DecodeSpec = { from, to };
    const sized = this.#bytesAndColumnsFor(group, spec);
    if (sized.total > this.#target) return undefined;
    let prepayOk: boolean;
    if (group.owned) {
      const colBytes = sized.columns;
      if (this.#ownedMemory !== this.#memory) {
        prepayOk = this.#ownedMemory.prepay(colBytes);
      } else {
        prepayOk = this.#memory.prepay(colBytes);
      }
    } else {
      const targets = this.#ensureTargets();
      let grow = 0;
      for (let c = 0; c < this.#types.length; c++) {
        const pages = cols[c]?.pages;
        if (pages !== null && pages !== undefined) grow += at(targets, c).growthFor(pages, spec);
      }
      prepayOk = this.#memory.prepay(grow);
    }
    if (!prepayOk) {
      this.#memory.settle();
      if (this.#ownedMemory !== this.#memory) this.#ownedMemory.settle();
      return undefined;
    }
    group.from = to;
    const span = to - from;
    const out: Vector[] = new Array<Vector>(this.#defs.length);
    const owned = group.owned ? ([] as OwnedColumn[]) : undefined;
    let published = false;
    try {
      for (let c = 0; c < cols.length; c++) {
        const column = at(cols, c);
        if (column.pages === null) {
          out[c] = {
            form: "constant",
            type: at(this.#types, c),
            length: span,
            value: column.missing ?? nullOf(at(this.#types, c)),
          };
        } else if (owned === undefined) {
          out[c] = at(this.#ensureTargets(), c).decode(column.pages, spec);
        } else {
          const decoded = at(this.#ensureTargets(), c).decodeOwned(
            column.pages,
            spec,
            this.#dictionaryCodes(group, c),
            this.#ownedMemory,
          );
          owned.push(decoded);
          out[c] = decoded.vector;
        }
      }
      this.stats.denseBatches += 1;
      const batch = this.#withLocators(
        { length: span, columns: out, selection: null },
        group,
        (k) => from + k,
      );
      if (owned === undefined || owned.length === 0) {
        published = true;
        return { batch };
      }
      const buffers = new Set<ArrayBuffer>();
      let bytes = 0;
      for (const col of owned) {
        bytes += col.bytes;
        for (const buf of col.buffers) buffers.add(buf);
      }
      for (let c = 0; c < cols.length; c++) {
        if (out[c]?.form === "dictionary") {
          const col = cols[c];
          if (col !== undefined) col.dictionarySent = true;
        }
      }
      const transfer = this.#retainOwned(buffers, bytes, group);
      published = true;
      return { batch, transfer };
    } finally {
      if (!published && owned !== undefined) {
        let bytes = 0;
        for (const col of owned) bytes += col.bytes;
        if (bytes > 0) this.#ownedMemory.give(bytes);
      }
      this.#memory.settle();
      if (this.#ownedMemory !== this.#memory) this.#ownedMemory.settle();
    }
  }

  /**
   * Runs a step generator, synchronously until it yields a Promise. After `abort`, a resumed step
   * is thrown `scanAborted()` (a rejection, often the abort's own doing, too), so it unwinds through its
   * cleanup and `next` ends with null.
   */
  #run(
    step: Step<SourceItem | null>,
    input?: unknown,
    failure?: { error: unknown },
  ): MaybePromise<SourceItem | null> {
    let result: IteratorResult<Promise<unknown>, SourceItem | null>;
    this.#inFlight = null;
    try {
      if (failure !== undefined) result = step.throw(this.#aborted ? scanAborted() : failure.error);
      else result = step.next(input);
    } catch (error) {
      if (error !== scanAborted()) throw error;
      this.#settleAborted();
      return null;
    }
    if (result.done) {
      if (this.#aborted) this.#settleAborted();
      return result.value;
    }
    const resumed = result.value.then(
      (value) => this.#run(step, value),
      (error: unknown) => this.#run(step, undefined, { error }),
    );
    this.#inFlight = resumed;
    // An injected read may have aborted us synchronously before it returned its promise.
    if (this.#aborted) this.#options.retire?.(resumed);
    return resumed;
  }

  /**
   * Waits for `value` only when it is a Promise; resumed after `abort`, disposes of what it
   * resolved to (a reader opened, a loan served) and unwinds.
   */
  *#wait<T>(value: MaybePromise<T>, dispose?: (value: T) => void): Step<T> {
    if (!isPromise(value)) return value;
    const resolved = (yield value) as T;
    if (this.#aborted) {
      dispose?.(resolved);
      throw scanAborted();
    }
    return resolved;
  }

  /**
   * Scan progress that emits nothing (ranges, chunks and groups filtered or pruned away) yields
   * with a task once `yieldIntervalMs` has passed since the task began (using the
   * worker's task clock, stamped by the yield itself), so a long run of rejected rows does not
   * hold the owner for the whole table. Nothing here starts a slice: not construction, not a
   * `next()`, which a caller may make again at once, in a microtask.
   */
  *#pace(): Step<void> {
    if (!this.#clock.due(this.#interval)) return;
    this.stats.yields += 1;
    yield* this.#wait(yieldTask());
    afterYield(this.#clock);
  }

  #rowsNeeded(): number {
    const rows = this.#options.rowsNeeded?.() ?? BATCH_ROWS;
    if (rows !== Infinity && (!Number.isSafeInteger(rows) || rows < 0))
      throw new RangeError("nonnegative scan row demand required");
    const single =
      this.#options.singleRows === true &&
      this.#group !== null &&
      (this.#group.anyLarge || !this.#group.allOpen);
    return Math.min(single ? 1 : this.#intervalRows, rows);
  }

  *#next(): Step<SourceItem | null> {
    this.#endBorrow();
    while (
      !this.#aborted &&
      (this.#ownedCount >= 4 ||
        this.#ownedBytes >= 4 * BATCH_TARGET_BYTES ||
        (this.#loan !== null && this.#ownedCount > 0))
    ) {
      yield* this.#wait(
        new Promise<void>((resolve) => {
          this.#ownedWaiters.add(resolve);
        }),
      );
      this.#endBorrow();
    }
    for (;;) {
      if (this.#aborted) return null;
      if (this.#rowsNeeded() === 0) {
        this.abort();
        return null;
      }
      const run = this.#locatorRun;
      const segIdx =
        this.#segmentOrder === null ? this.#segment : this.#segmentOrder[this.#segment];
      const segment: Segment | undefined =
        run === undefined
          ? segIdx === undefined
            ? undefined
            : this.#options.table.segments[segIdx]
          : this.#segment === 0
            ? run.group
            : undefined;
      if (segment === undefined) {
        // The end: the last batch's borrow has ended, so everything goes back now.
        this.#release();
        return null;
      }
      // An empty memory tail cannot decode anything. Do not allocate full chunk staging
      // just to discover its end, especially after a stored scan or for a wide empty table.
      // Nor can a group whose every row was deleted (an UPDATE or DELETE of all of them, until
      // the group is dropped): its marks are counted, not walked an interval at a time.
      if (segment.kind === "memory" ? segment.rowCount === 0 : segment.liveRowCount === 0) {
        this.#segment += 1;
        yield* this.#pace();
        continue;
      }
      const item =
        segment.kind === "group"
          ? yield* this.#fromGroup(segment)
          : yield* this.#fromMemory(segment);
      if (item !== null) return item;
      this.#closeSegment();
      this.#segment += 1;
      yield* this.#pace();
    }
  }

  /**
   * Re-aims an open `locatorRun` scan at a new `[from, to)` range inside `group`, reusing
   * `this.#targets`, `this.#scratchBuf`, and (when `group` matches) already-open `ChunkReader`s
   * and loaded pages. Caller must invoke this only after releasing the previous emitted item.
   */
  retargetLocatorRun(group: GroupSegment, from: number, to: number): boolean {
    if (this.#released || this.#aborted || this.#locatorRun === undefined) return false;
    this.#endBorrow();
    this.#locatorRun = { group, from, to };
    this.#segment = 0;
    if (this.#group !== null) {
      if (this.#group.segment === group && !this.#group.retired) {
        this.#group.rewind(from);
      } else {
        this.#closeSegment();
      }
    }
    return true;
  }

  /**
   * The previous batch's borrow ended, or a candidate the residual rejected is done: release its
   * values, and repay a loan it needed (its buffers go back first) before the scan moves on or
   * borrows again.
   */
  #endBorrow(): void {
    const group = this.#group;
    if (group?.anyLarge) {
      for (const column of group.columns) if (column.hasLarge) column.pages?.releaseValues();
    }
    this.#memory.settle();
    // A locator run is funded for one row. Its output must not overlap the next row's page reads.
    if (this.#loan !== null || this.#locatorRun !== undefined)
      if (this.#targets !== null) for (const target of this.#targets) target.shrink();
    if (this.#loan !== null) {
      try {
        this.#repay();
      } catch {
        // Still allocated elsewhere in the grant: kept, and retried (next batch, `close`).
      }
    }
  }

  /**
   * After an abort, once no step is suspended: a loan whose repayment the abort could not make
   * (its own in-flight read still held loan-backed bytes, given back when that read settled) is
   * repaid now. Still refused: kept for `close`.
   */
  #settleAborted(): void {
    if (this.#loan === null) return;
    try {
      this.#repay();
    } catch {
      // Held elsewhere in the grant: `close` retries and reports it.
    }
  }

  /** Repays an outstanding loan (Loan: throws, changing nothing, while its bytes are in use). */
  #repay(): void {
    const loan = this.#loan;
    if (loan === null) return;
    loan.repay();
    this.#loan = null;
  }

  // ── Memory segments ──

  #memoryBuffers(): { out: ChunkOutput[]; selection: Selection } {
    if (this.#memoryOut !== null) return this.#memoryOut;
    const bytes = memoryScanBufferBytes(this.#types);
    this.#memory.take(bytes);
    try {
      this.#memoryOut = {
        out: this.#types.map((type) => ({
          flat: allocateFlat(type, BATCH_ROWS),
          codes: new Int32Array(BATCH_ROWS),
          varlen: null,
        })),
        selection: this.#selection,
        bytes,
      };
    } catch (error) {
      this.#memory.give(bytes);
      throw error;
    }
    return this.#memoryOut;
  }

  /** Strips redundant all-ones validity bitmaps from memory-segment batches without mutating lent vectors. */
  #normalizeMemoryBatch(batch: Batch): Batch {
    const len = batch.length;
    if (len === 0) return batch;
    const cols = batch.columns;
    let changed = false;
    for (const col of cols) {
      if (col.form !== "constant" && col.validity !== null && allValid(col.validity, len)) {
        changed = true;
        break;
      }
    }
    if (!changed) return batch;
    let out = this.#memColumns;
    if (out?.length !== cols.length) {
      out = new Array<Vector>(cols.length);
      this.#memColumns = out;
    }
    for (let c = 0; c < cols.length; c++) {
      const col = at(cols, c);
      out[c] =
        col.form !== "constant" && col.validity !== null && allValid(col.validity, len)
          ? { ...col, validity: null }
          : col;
    }
    return { length: len, columns: out, selection: batch.selection };
  }

  *#fromMemory(segment: MemorySegment): Step<SourceItem | null> {
    if (this.#memoryScan === null) {
      // The read bound funds a step of a stored group or one of a memtable, not both.
      if (this.#targets !== null) for (const target of this.#targets) target.shrink();
      const filterCols =
        this.#options.filter === null ||
        this.#sequenceAttempt !== null ||
        this.#options.rowsNeeded !== undefined ||
        exprMayBeVolatile(this.#options.filter)
          ? undefined
          : [...new Set(columnsOf(this.#options.filter))];
      this.#memoryScan = new MemorySegmentScan(
        [segment],
        this.#options.columns,
        () => this.#memoryBuffers().out,
        this.#selection,
        this.#options.filter === null || this.#sequenceAttempt !== null
          ? undefined
          : (batch) => {
              this.#memoryFilterRetired = 0;
              try {
                return this.#memoryPredicate().select(batch);
              } catch (error) {
                this.#memoryFilterRetired = this.#options.context.arena.retireVarlenBytes();
                throw error;
              } finally {
                this.#options.context.arena.retireVarlen();
              }
            },
        this.#options.boundedMemory === true
          ? {
              context: {
                pages: this.#options.pages,
                budget: this.#memory,
                signal: this.#readAbort.signal,
                // A non-retaining source borrows cached metadata and admits none (as its groups do).
                ...(this.#options.directoryOnce === true ? { once: true } : {}),
              },
              targetBytes: this.#target,
            }
          : undefined,
        filterCols,
        !this.#options.emitLocator,
      );
    }
    const scan = this.#memoryScan;
    for (;;) {
      const needed = this.#rowsNeeded();
      if (needed === 0) {
        this.abort();
        return null;
      }
      const stepRows = this.#sequenceAttempt !== null ? 1 : needed;
      const arena = this.#options.context.arena;
      let item: SourceItem | null;
      let filterLoan: Loan | null = null;
      let filterNeed = 0;
      const filterGuard = retryGuard("filter expression");
      const prevExact = arena.exactVarlenGrowth;
      try {
        for (;;) {
          try {
            this.#memoryFilterRetired = 0;
            item = yield* this.#wait(scan.next(filterNeed > 0 ? 1 : stepRows));
            break;
          } catch (error) {
            const liveVarlen = Math.max(arena.retireVarlenBytes(), this.#memoryFilterRetired);
            this.#memoryFilterRetired = 0;
            const resolve = this.#options.context.resolveInitPlan;
            if (error instanceof DeferredInitPlanError && resolve !== undefined) {
              yield* this.#wait(resolve(error.slot));
              continue;
            }
            if (error instanceof ExpressionMemoryError) {
              arena.exactVarlenGrowth = true;
              const required = liveVarlen + error.bytes;
              const need =
                filterNeed === 0
                  ? required
                  : Math.max(required, filterNeed + Math.max(4096, error.bytes));
              if (filterLoan !== null) {
                filterLoan.repay();
                filterLoan = null;
              }
              filterGuard.round(need);
              const grown = yield* this.#growFilter(need);
              if (grown === "denied")
                throw new MemoryAdmissionError("filter expression", error.bytes, 0);
              filterLoan = grown;
              filterNeed = need;
              continue;
            }
            throw error;
          }
        }
      } finally {
        arena.exactVarlenGrowth = prevExact;
        filterLoan?.repay();
      }
      if (item === null) return null;
      let batch = this.#normalizeMemoryBatch(item.batch);
      if (this.#sequenceAttempt !== null && this.#options.filter !== null) {
        this.#sequenceAttempt.value += 1;
        const sel = yield* this.#evalFilterWithRetry(() => this.#memoryPredicate().select(batch));
        if (sel.count === 0) {
          item.transfer?.release();
          yield* this.#pace();
          continue;
        }
        batch = { ...batch, selection: sel };
      } else if (this.#options.filter !== null && batch.selection?.count === 0) {
        yield* this.#pace();
        continue;
      }
      this.stats.memoryBatches += 1;
      if (this.#options.emitLocator) {
        const base = scan.lastSegment * LOCATOR_POSITIONS + scan.lastStart;
        for (let k = 0; k < batch.length; k++) this.#locators[k] = base + k;
        batch = { ...batch, columns: [...batch.columns, this.#locatorVector(batch.length)] };
      }
      return { batch };
    }
  }

  #memoryFilter: Predicate | null = null;
  /** Memory segments evaluate the whole filter on their (lent) vectors. */
  #memoryPredicate(): Predicate {
    const filter = this.#options.filter;
    if (filter === null) throw new RangeError("No filter to evaluate");
    if (this.#pushed.length === 0 && this.#residual !== null) return this.#residual;
    this.#memoryFilter ??= new Predicate(filter, {
      ...this.#options.context,
      input: this.#types,
      ...(this.#sequenceAttempt === null ? {} : { sequenceAttempt: this.#sequenceAttempt }),
    });
    return this.#memoryFilter;
  }

  #locatorVector(length: number): FlatVector {
    return {
      form: "flat",
      type: this.#locatorType,
      length,
      validity: null,
      data: { layout: "f64", values: this.#locators },
    };
  }

  // ── Group segments ──

  *#tryConsumeGroupSummary(segment: GroupSegment): Step<boolean> {
    if (
      this.#options.filter !== null ||
      this.#options.emitLocator ||
      this.#locatorRun !== undefined ||
      this.#rowsNeeded() === 0 ||
      segment.rowCount <= 0 ||
      segment.liveRowCount !== segment.rowCount
    )
      return false;
    const chunks = this.#defs.map((def) => segment.chunk(def.id));
    if (!chunks.some((chunk) => chunk !== null && chunk.aggregateSummary !== null)) return false;
    const consumer = this.#options.pageConsumer;
    if (
      !consumer?.summaryColumns ||
      !consumer.canConsumeGroupSummary ||
      !consumer.consumeGroupSummary
    )
      return false;
    // Admit the 256-byte metadata credit first (preserving the ScanPageConsumer contract),
    // then check group-root eligibility and summary-blob budget before reading any MAGS1 blob.
    if (!this.#memory.prepay(PAGE_CONSUMER_METADATA_BYTES)) return false;
    this.#memory.take(PAGE_CONSUMER_METADATA_BYTES);
    let batchLease: GroupAggregateBatchLease | null = null;
    try {
      const groupRef = segment.group;
      if (
        segment.rowCount !== groupRef.rowCount ||
        groupRef.deletions !== null ||
        groupRef.liveRowCount !== groupRef.rowCount
      )
        return false;
      const needed = consumer.summaryColumns(chunks);
      if (needed === null || needed.length === 0) return false;
      // Certify no in-memory overlay deletions exist for this stored group either.
      const deletions = yield* this.#wait(segment.deletions());
      if (deletions !== null) return false;
      const wantedChunks: ColumnChunk[] = [];
      let summaryBytes = 0;
      for (const col of needed) {
        const chunk = chunks[col];
        if (chunk === undefined || chunk === null) return false;
        wantedChunks.push(chunk);
        summaryBytes += groupAggregateMinimum(chunk);
      }
      if (summaryBytes > 0 && !this.#memory.prepay(summaryBytes)) return false;
      const held = yield* this.#wait(
        readGroupAggregates(this.#options.pages, groupRef, wantedChunks, {
          budget: this.#memory,
          signal: this.#readAbort.signal,
          ...(this.#options.pageOnce === true ? { once: true } : {}),
        }),
        (late) => {
          late?.release();
        },
      );
      if (held === null) return false;
      batchLease = held;
      const records: Array<GroupAggregateRecord | null> = Array.from(
        { length: chunks.length },
        () => null,
      );
      for (let i = 0; i < needed.length; i++) {
        const col = needed[i];
        if (col !== undefined) records[col] = held.values[i] ?? null;
      }
      if (!consumer.canConsumeGroupSummary(records)) return false;
      consumer.consumeGroupSummary(records, segment.rowCount);
      this.stats.groupsRead += 1;
      return true;
    } catch (error) {
      if (readRefused(error)) return false;
      throw error;
    } finally {
      batchLease?.release();
      this.#memory.settle();
      this.#memory.give(PAGE_CONSUMER_METADATA_BYTES);
    }
  }

  *#open(segment: GroupSegment): Step<OpenGroup | null> {
    const run = this.#locatorRun;
    yield* this.#wait(run ? segment.root() : prepareGroup(segment, this.#options.columns), () =>
      segment.releaseRoot?.(),
    );
    if (this.#topN?.gate.ready === true) {
      const def = at(this.#defs, this.#topN.column);
      const stats = segment.statistics(def.id);
      const stored: { readonly rowCount?: number } = segment.group;
      if (
        stats !== null &&
        !this.#topN.gate.mayMatchStats(
          stored.rowCount ?? segment.rowCount,
          stats.nullCount,
          stats.min,
          stats.max,
        )
      ) {
        this.stats.groupsPruned += 1;
        this.#endSegment(segment);
        return null;
      }
    }
    if (yield* this.#tryConsumeGroupSummary(segment)) {
      this.#endSegment(segment);
      return null;
    }
    const links: IoLink[] = [];
    if (this.#injected) this.#groupLinks.set(segment, links);
    /** The signal and task an open takes: the owned ones, or a target of its own. */
    const targets = () => {
      if (!this.#injected) return { signal: this.#readAbort.signal, task: this.#readTask };
      const link = ioLink(this.#readAbort.signal);
      links.push(link);
      return {
        signal: link.signal,
        task: this.#readTask === undefined ? undefined : { ...this.#readTask, signal: link.signal },
      };
    };
    const columns: GroupColumn[] = [];
    const opened: ChunkPages[] = [];
    const windowBytes =
      this.#options.filter === null && this.#options.reads.loadTogether
        ? (this.#options.readWindowBytes ?? 0)
        : 0;
    const eagerSet = this.#eagerOpenSet;
    let storedBytes = 0;
    try {
      for (let c = 0; c < this.#defs.length; c++) {
        const def = at(this.#defs, c);
        const chunk = segment.chunk(def.id);
        if (chunk === null) {
          columns.push({
            opened: true,
            pages: null,
            missing: def.missing ?? nullOf(def.type),
            hasLarge: false,
          });
          continue;
        }
        storedBytes += chunk.data.length;
        if (eagerSet !== null && !eagerSet.has(c)) {
          columns.push({ opened: false, pages: null, missing: null, hasLarge: false });
          continue;
        }
        yield* this.#directoriesAhead(segment, chunk, c, (k) => eagerSet?.has(k) !== false);
        // Its page and value leases are charged through the scan's memory (see `ScanMemory`).
        const { signal, task } = targets();
        const pages = yield* this.#wait(
          this.#reads.open(this.#pages, chunk, {
            budget: this.#memory,
            signal,
            ...(this.#options.directories === undefined
              ? {}
              : { directories: this.#options.directories }),
            ...(windowBytes > 0 || this.#options.directoryOnce === true
              ? { once: true, ...(task ? { task } : {}) }
              : this.#options.pageOnce === true
                ? { once: true }
                : {}),
          }),
          (late) => {
            late.close();
          },
        );
        opened.push(pages);
        const hasLarge = pages.hasLarge ?? (pages.pageEntry === undefined || hasLargeRegion(pages));
        columns.push({ opened: true, pages, missing: null, hasLarge });
      }
      this.#ahead?.drop();
      // Prune: a pushed conjunct the chunk's statistics rule out skips the group unread.
      const pushed: PushedColumn[] = [];
      const deferred: number[] = [];
      for (let p = 0; p < this.#pushed.length; p++) {
        const predicate = at(this.#pushed, p);
        const column = at(columns, predicate.column);
        if (column.pages === null) {
          // A missing column is one constant: decide the conjunct once.
          const value = column.missing ?? nullOf(at(this.#types, predicate.column));
          if (!this.#missingMatches(p, { form: "constant", type: value.type, length: 1, value })) {
            let prunedPages = 0;
            for (const pages of opened) {
              prunedPages += pages.pagesInRange(0, pages.rowCount)[1];
              pages.close();
            }
            this.stats.pagesPruned += prunedPages > 0 ? prunedPages : segment.rowCount > 0 ? 1 : 0;
            this.stats.groupsPruned += 1;
            this.#endSegment(segment);
            return null;
          }
          pushed.push(ALWAYS);
          continue;
        }
        const chunk = segment.chunk(this.#defs[predicate.column]?.id ?? -1);
        if (chunk === null) throw new RangeError("Chunk vanished");
        const compiled = pushedColumn(
          column.pages,
          predicate,
          at(this.#fallbacks, p),
          this.#options.encodedPushdown ?? true,
          this.stats,
        );
        // Statistics count the COMPLETE stored group, including an invisible suffix of
        // a re-pointed memory snapshot. Its visible rowCount is only the scan boundary.
        // Synthetic readers may supply only the legacy visible count.
        const stored: { readonly rowCount?: number } = segment.group;
        if (!compiled.mayMatch(stored.rowCount ?? segment.rowCount, chunk.statistics)) {
          for (const pages of opened) {
            this.stats.pagesPruned += pages.pagesInRange(0, pages.rowCount)[1];
            pages.close();
          }
          this.stats.groupsPruned += 1;
          this.#endSegment(segment);
          return null;
        }
        if (
          compiled.needsLargeValues === true &&
          (column.pages.hasLarge ?? hasLargeRegion(column.pages))
        ) {
          this.stats.decodedPredicates += 1;
          pushed.push(ALWAYS);
          deferred.push(p);
          continue;
        }
        if (compiled.encoded) this.stats.encodedPredicates += 1;
        else this.stats.decodedPredicates += 1;
        pushed.push(compiled);
      }
      // The pinned index already selected every physical row in the run.
      const deletions = run ? null : yield* this.#wait(segment.deletions());
      const pickedCandidate =
        deletions !== null && "pickedRows" in deletions
          ? (deletions as { pickedRows?: unknown }).pickedRows
          : undefined;
      const pickedRows = pickedCandidate instanceof Uint16Array ? pickedCandidate : null;
      this.stats.groupsRead += 1;
      const releasedThrough = columns.map(({ pages }) =>
        run && pages ? pages.pagesInRange(run.from, run.from + 1)[0] : 0,
      );
      const releaseAt = new Int32Array(columns.length);
      const anyLarge = columns.some((c) => c.hasLarge);
      const allOpen = eagerSet === null;
      return new OpenGroup({
        owned:
          this.#transferOutputs !== false &&
          allOpen &&
          deletions === null &&
          deferred.length === 0 &&
          columns.every((c) => c.pages !== null),
        retained: 0,
        retired: false,
        allOpen,
        windowRows:
          windowBytes > 0 && deletions === null
            ? Math.min(
                segment.rowCount,
                Math.max(
                  1,
                  Math.floor(
                    (windowBytes * segment.rowCount) / Math.max(1, storedBytes) / BATCH_ROWS,
                  ),
                ) * BATCH_ROWS,
              )
            : 0,
        windowEnd: 0,
        anyLarge,
        releasedThrough,
        releaseAt,
        segment,
        columns,
        pushed,
        deferred,
        deletions,
        pickedRows,
        pickedAt: 0,
        from: run?.from ?? 0,
        pendingCount: 0,
        pendingFrom: 0,
        pendingTo: 0,
        pendingAll: false,
        pendingFiltered: false,
        fresh: false,
      });
    } catch (error) {
      this.#ahead?.drop();
      for (const pages of opened) pages.close();
      this.#endSegment(segment);
      throw error;
    }
  }

  /**
   * The scan's read-ahead, funded from what its grant has to spare (`ScanMemory.spare`), else from
   * what is free (`admitAhead`).
   */
  #readAhead(): ReadAhead {
    if (this.#ahead !== null) return this.#ahead;
    const ahead = new ReadAhead(this.#options.pages, {
      signal: this.#readAbort.signal,
      task: this.#readTask,
      ...(this.#options.directoryOnce === true || this.#options.pageOnce === true
        ? { retain: false }
        : {}),
      admit: (bytes) => {
        this.#memory.spare = null;
        if (!this.#memory.optionalAllocate(bytes))
          return (
            this.#options.admitAhead?.(bytes, () => {
              ahead.giveBack();
            }) ?? null
          );
        this.#memory.spare = ahead;
        let left = bytes;
        return {
          allocate(need) {
            if (need > left) return false;
            left -= need;
            return true;
          },
          free(back) {
            left += back;
          },
          close: () => {
            this.#memory.free(bytes);
          },
        };
      },
    });
    this.#ahead = ahead;
    return ahead;
  }

  /**
   * Before `loads[k]` loads over a store whose reads cost transactions: reads its pages with those
   * of the columns after it, up to one slab. Where the scan is sure to need them (no filter, as far
   * as its consumer still asks for rows) the pages of the rows after `spec` follow: a small batch
   * (one row under pressure) otherwise reads its table a page per transaction. So do the pages of
   * selected rows that leave one interval at a time. Each reader still charges and releases its own
   * pages, so a page never waits for its neighbours to be freed.
   */
  *#pagesAhead(
    group: OpenGroup,
    spec: DecodeSpec,
    all: boolean,
    loads: readonly PageLoad[],
    k: number,
  ): Step<boolean> {
    const chunkOf = (c: number): ColumnChunkRef | null => group.segment.chunk(at(this.#defs, c).id);
    const blobs = function* ({ column, reader, pages }: PageLoad): Generator<BlobRef> {
      const chunk = chunkOf(column);
      if (chunk === null || reader.pageEntry === undefined) return;
      let coded = false;
      for (const page of pages) {
        const entry = reader.pageEntry(page);
        coded ||= isDictionaryPage(entry);
        yield blobOf(chunk, entry);
      }
      const dictionary = reader.directory.dictionary ?? null;
      if (coded && dictionary !== null && reader.dictionary === null)
        yield blobOf(chunk, dictionary);
    };
    const ahead = this.#readAhead();
    let missing = false;
    for (const ref of blobs(at(loads, k))) if ((missing ||= ahead.misses(ref))) break;
    if (!missing) return false;
    const sure = all && this.#options.filter === null && group.deletions === null;
    const demand = (this.#options.rowsAhead ?? this.#options.rowsNeeded)?.() ?? Infinity;
    const later = sure && "from" in spec ? spec.to : Infinity;
    const end = "from" in spec ? Math.min(group.segment.rowCount, spec.from + demand) : 0;
    const { columns } = group;
    const selected = all && this.#selectedLater(group) ? this.#pending : null;
    const last = new Int32Array(selected === null ? 0 : columns.length).fill(-1);
    yield* this.#wait(
      ahead.read(function* () {
        for (const load of loads.slice(k)) yield* blobs(load);
        last.fill(-1);
        if (selected !== null)
          for (let row = rowsIn(spec); row < group.pendingCount; row++)
            for (let c = 0; c < columns.length; c++) {
              const reader = at(columns, c).pages;
              const chunk = reader === null ? null : chunkOf(c);
              if (reader?.pageEntry === undefined || chunk === null) continue;
              const from = selected[row] ?? 0;
              const [page] = reader.pagesInRange(from, from + 1);
              if (page === last[c]) continue;
              last[c] = page;
              if (!reader.isLoaded(page)) yield blobOf(chunk, reader.pageEntry(page));
            }
        for (let row = later; row < end; row += BATCH_ROWS)
          for (let c = 0; c < columns.length; c++) {
            const reader = at(columns, c).pages;
            const chunk = reader === null ? null : chunkOf(c);
            if (reader?.pageEntry === undefined || chunk === null) continue;
            const [first, stop] = reader.pagesInRange(row, Math.min(end, row + BATCH_ROWS));
            for (let page = first; page < stop; page++) {
              const entry = reader.pageEntry(page);
              // A page that began in an earlier step was named there.
              if (entry.firstRow >= row) yield blobOf(chunk, entry);
            }
          }
      }),
      () => {
        ahead.drop();
      },
    );
    return true;
  }

  /**
   * Before column `c` opens over a store whose reads cost transactions: the directories of the
   * columns from `c` on that `wanted` names and the scan still lacks, in one read.
   */
  *#directoriesAhead(
    segment: GroupSegment,
    chunk: ColumnChunkRef,
    c: number,
    wanted: (column: number) => boolean,
  ): Step<void> {
    if (!this.#transactional) return;
    const { directories } = this.#options;
    const parsed = (ref: BlobRef): boolean => (directories?.peek(ref) ?? null) !== null;
    if (parsed(chunk.directory)) return;
    const ahead = this.#readAhead();
    if (!ahead.misses(chunk.directory)) return;
    const defs = this.#defs;
    yield* this.#wait(
      ahead.read(function* () {
        for (let k = c; k < defs.length; k++) {
          const next = wanted(k) ? segment.chunk(at(defs, k).id) : null;
          if (next !== null && !parsed(next.directory)) yield next.directory;
        }
      }),
      () => {
        ahead.drop();
      },
    );
  }

  /** Opens any still-unopened output column readers in `cols` lazily when surviving rows need them. */
  *#ensureColumnsOpen(group: OpenGroup, cols: readonly number[]): Step<void> {
    if (group.allOpen) return;
    const segment = group.segment;
    const links = this.#injected ? this.#groupLinks.get(segment) : undefined;
    const closed = (k: number): boolean => cols.includes(k) && !at(group.columns, k).opened;
    try {
      for (const c of cols) {
        const col = at(group.columns, c);
        if (col.opened) continue;
        const def = at(this.#defs, c);
        const chunk = segment.chunk(def.id);
        if (chunk === null) {
          col.missing = def.missing ?? nullOf(def.type);
          col.opened = true;
          continue;
        }
        yield* this.#directoriesAhead(segment, chunk, c, closed);
        let signal = this.#readAbort.signal;
        if (this.#injected) {
          const link = ioLink(this.#readAbort.signal);
          links?.push(link);
          signal = link.signal;
        }
        const pages = yield* this.#wait(
          this.#reads.open(this.#pages, chunk, {
            budget: this.#memory,
            signal,
            ...(this.#options.directories === undefined
              ? {}
              : { directories: this.#options.directories }),
            ...(this.#options.directoryOnce === true || this.#options.pageOnce === true
              ? { once: true }
              : {}),
          }),
          (late) => {
            late.close();
          },
        );
        const hasLarge = pages.hasLarge ?? (pages.pageEntry === undefined || hasLargeRegion(pages));
        col.pages = pages;
        col.hasLarge = hasLarge;
        col.opened = true;
        if (hasLarge) group.anyLarge = true;
      }
    } finally {
      this.#ahead?.drop();
    }
    if (cols === this.#all) group.allOpen = true;
  }

  /** A group's readers are closed: its root and its readers' target go. */
  #endSegment(segment: GroupSegment): void {
    this.#ahead?.drop();
    segment.releaseRoot?.();
    const links = this.#groupLinks.get(segment);
    if (links === undefined) return;
    this.#groupLinks.delete(segment);
    for (const link of links) link.release();
  }

  /** Whether pushed conjunct `p` holds for a missing column's constant. */
  #missingMatches(p: number, value: Vector): boolean {
    const hits = at(this.#fallbacks, p).evaluate(value, 1);
    return hits.count > 0;
  }

  *#fromGroup(segment: GroupSegment): Step<SourceItem | null> {
    if (this.#group?.segment !== segment) {
      const group = yield* this.#open(segment);
      if (group === null) return null;
      this.#group = group;
    }
    const group = this.#group;
    for (;;) {
      if (this.#aborted) return null;
      if (this.#rowsNeeded() === 0) {
        this.abort();
        return null;
      }
      if (group.pendingCount > 0) {
        const item = yield* this.#emitPending(group);
        if (item !== null) return item;
        // Rejected by the residual: its working set ends here (no borrow will end it).
        this.#endBorrow();
        yield* this.#pace();
        continue;
      }
      if (group.pickedRows !== null && this.#options.filter === null) {
        const picked = group.pickedRows;
        if (group.pickedAt >= picked.length) return null;
        const wanted = this.#rowsNeeded();
        const startAt = group.pickedAt;
        const count = Math.min(BATCH_ROWS, wanted, picked.length - startAt);
        const from = picked[startAt] ?? 0;
        this.#pending.set(picked.subarray(startAt, startAt + count));
        group.pickedAt = startAt + count;
        group.pendingCount = count;
        group.pendingFrom = from;
        group.pendingTo = (picked[startAt + count - 1] ?? from) + 1;
        group.pendingAll = false;
        group.fresh = true;
        const item = yield* this.#emitPending(group);
        if (item !== null) return item;
        this.#endBorrow();
        yield* this.#pace();
        continue;
      }
      const end = this.#locatorRun?.to ?? segment.rowCount;
      if (group.from >= end) return null;
      if (
        this.#options.filter === null &&
        group.deletions === null &&
        !group.anyLarge &&
        !group.owned &&
        this.#locatorRun === undefined &&
        !this.#options.emitLocator &&
        this.#loan === null
      ) {
        const denseState = this.consumeLoadedDense(group, end);
        if (denseState !== false) {
          if (denseState !== true) {
            yield* this.#wait(denseState, () => {
              if (group.retired && group.retained > 0)
                for (const col of group.columns) col.pages?.release();
            });
          }
          yield* this.#pace();
          continue;
        }
      }
      const from = group.from;
      // Vectorize predicates independently of LIMIT selectivity. Bound survivors below,
      // rather than repeatedly opening one-row intervals for a sparse predicate.
      const rangeRows =
        this.#sequenceAttempt !== null
          ? 1
          : this.#options.filter === null && group.deletions === null
            ? this.#rowsNeeded()
            : this.#intervalRows;
      let to = Math.min(from + rangeRows, end);
      if (this.#locatorRun !== undefined && to - from > 1) {
        // Selected-row sizing funds at most one data page per column. Stay within the single page
        // containing `from` across every column so multi-row locator batches never load a second
        // page per column.
        for (const column of group.columns) {
          const pages = column.pages;
          if (pages === null) continue;
          if (pages.pageEntry === undefined) {
            to = from + 1;
            break;
          }
          const [page] = pages.pagesInRange(from, from + 1);
          const entry = pages.pageEntry(page);
          const pageEnd = entry.firstRow + entry.rowCount;
          if (pageEnd < to) to = pageEnd;
        }
        if (to <= from) to = from + 1;
      }
      group.from = to;
      if (this.#topN?.gate.ready === true) {
        const keyCol = at(group.columns, this.#topN.column);
        if (keyCol.opened && keyCol.pages?.pageEntry !== undefined) {
          const [firstPage, stopPage] = keyCol.pages.pagesInRange(from, to);
          if (stopPage - firstPage > 1) this.stats.topNMultiPageBatches += 1;
          let mayMatch = false;
          for (let p = firstPage; p < stopPage; p++) {
            const entry = keyCol.pages.pageEntry(p);
            if (
              this.#topN.gate.mayMatchStats(entry.rowCount, entry.nullCount, entry.min, entry.max)
            ) {
              mayMatch = true;
              break;
            }
          }
          if (!mayMatch) {
            this.stats.pagesPruned += stopPage - firstPage;
            yield* this.#pace();
            continue;
          }
        }
      }
      this.#releaseBefore(group, from);
      yield* this.#prefetch(group, from);
      // Live rows, then each pushed conjunct, as group positions.
      const positions = this.#positions;
      let count: number;
      let all = false;
      if (group.deletions !== null) {
        group.deletions.liveRows(from, to - from, null, this.#live);
        count = this.#live.count;
        for (let k = 0; k < count; k++) positions[k] = from + (this.#live.rows[k] ?? 0);
      } else {
        count = to - from;
        all = true;
      }
      for (const pushed of group.pushed) {
        if (count === 0) break;
        if (pushed === ALWAYS) continue;
        if (all) {
          yield* this.#wait(pushed.prepare(from, to));
          count = pushed.select(from, to, positions);
          all = false;
        } else {
          yield* this.#wait(pushed.prepareRows(positions, count));
          count = pushed.refine(positions, count);
        }
      }
      if (count > 0) {
        if (all) {
          group.pendingAll = true;
          group.pendingCount = count;
          group.pendingFrom = from;
          group.pendingTo = to;
          group.fresh = true;
          const item = yield* this.#emitPending(group);
          if (item !== null) return item;
          // Rejected by the residual: its working set ends here (no borrow will end it).
          this.#endBorrow();
        } else {
          let canCoalesce =
            this.#residual === null &&
            group.deferred.length === 0 &&
            group.pushed.length > 0 &&
            !group.anyLarge &&
            !group.oneInterval &&
            this.#locatorRun === undefined &&
            this.emitReserved === TableScan.prototype.emitReserved &&
            count <= 256 &&
            to < end &&
            count < this.#rowsNeeded();
          if (canCoalesce && !group.allOpen) {
            yield* this.#ensureColumnsOpen(group, this.#all);
            canCoalesce = !group.anyLarge;
          }
          if (canCoalesce) {
            // Sparse pushed-predicate matches: coalesce consecutive windows inside the same group
            // into one gather batch so selective scans avoid emitting many tiny batches. The later
            // windows' pages are optional: refused, the scan emits what it selected so far, one
            // interval at a time (`#oneInterval`), and goes on from the refused window.
            this.#pending.set(positions.subarray(0, count));
            let totalCount = count;
            let coalescedTo = to;
            const cap = Math.min(BATCH_ROWS, this.#rowsNeeded());
            try {
              while (
                totalCount <= 256 &&
                totalCount < cap &&
                coalescedTo < end &&
                !this.#clock.due(this.#interval)
              ) {
                const nextFrom = coalescedTo;
                const nextTo = Math.min(nextFrom + this.#intervalRows, end);
                let nextCount: number;
                let nextAll = false;
                if (group.deletions !== null) {
                  group.deletions.liveRows(nextFrom, nextTo - nextFrom, null, this.#live);
                  nextCount = this.#live.count;
                  for (let k = 0; k < nextCount; k++)
                    positions[k] = nextFrom + (this.#live.rows[k] ?? 0);
                } else {
                  nextCount = nextTo - nextFrom;
                  nextAll = true;
                }
                for (const pushed of group.pushed) {
                  if (nextCount === 0) break;
                  if (pushed === ALWAYS) continue;
                  if (nextAll) {
                    yield* this.#wait(pushed.prepare(nextFrom, nextTo));
                    nextCount = pushed.select(nextFrom, nextTo, positions);
                    nextAll = false;
                  } else {
                    yield* this.#wait(pushed.prepareRows(positions, nextCount));
                    nextCount = pushed.refine(positions, nextCount);
                  }
                }
                if (totalCount + nextCount > BATCH_ROWS) break;
                if (nextCount > 0) {
                  if (nextAll) {
                    for (let k = 0; k < nextCount; k++)
                      this.#pending[totalCount + k] = nextFrom + k;
                  } else {
                    this.#pending.set(positions.subarray(0, nextCount), totalCount);
                  }
                  totalCount += nextCount;
                }
                coalescedTo = nextTo;
                group.from = coalescedTo;
              }
            } catch (error) {
              if (!stepRefused(error)) throw error;
              this.#oneInterval(group);
            }
            group.pendingAll = false;
            group.pendingCount = totalCount;
            group.pendingFrom = from;
            group.pendingTo = coalescedTo;
            group.fresh = true;
            const item = yield* this.#emitPending(group);
            if (item !== null) return item;
            this.#endBorrow();
          } else {
            this.#pending.set(positions.subarray(0, count));
            group.pendingAll = false;
            group.pendingCount = count;
            group.pendingFrom = from;
            group.pendingTo = to;
            group.fresh = true;
            const item = yield* this.#emitPending(group);
            if (item !== null) return item;
            // Rejected by the residual: its working set ends here (no borrow will end it).
            this.#endBorrow();
          }
        }
      } else if (group.anyLarge) {
        for (const column of group.columns) if (column.hasLarge) column.pages?.releaseValues();
      }
      yield* this.#pace();
    }
  }

  /** Plan once per window, then lease coalesced one-pass slabs across its columns. */
  *#prefetch(group: OpenGroup, from: number): Step<void> {
    if (group.windowRows === 0 || from < group.windowEnd) return;
    for (;;) {
      const end = Math.min(group.segment.rowCount, from + group.windowRows);
      const loads: Array<{ reader: ChunkPages; pages: number[] }> = [];
      for (const column of group.columns) {
        const reader = column.pages;
        if (reader === null) continue;
        const [first, stop] = reader.pagesInRange(from, end);
        const pages = [];
        for (let p = first; p < stop; p++) if (!reader.isLoaded(p)) pages.push(p);
        if (pages.length > 0) loads.push({ reader, pages });
      }
      try {
        if (loads.length > 0)
          yield* this.#wait(this.#options.reads.loadTogether?.(loads), () => {
            if (group.retired && group.retained > 0)
              for (const load of loads) load.reader.release();
          });
        group.windowEnd = end;
        return;
      } catch (error) {
        // Prefetch is optional. A refused window gives back partial loads and shrinks; the
        // ordinary batch path remains the fallback. Corruption/IO/abort errors still propagate.
        if (!stepRefused(error)) throw error;
        this.#dropPages(group);
        if (group.windowRows <= BATCH_ROWS) {
          group.windowRows = 0;
          return;
        }
        group.windowRows = Math.max(
          BATCH_ROWS,
          Math.floor(group.windowRows / 2 / BATCH_ROWS) * BATCH_ROWS,
        );
      }
    }
  }

  /** Gives back every page the group holds; what it reads next is loaded again. */
  #dropPages(group: OpenGroup): void {
    for (const column of group.columns) column.pages?.release();
    group.releasedThrough.fill(0);
    group.releaseAt.fill(-1);
  }

  /**
   * Memory was refused beside what other intervals hold: all of it goes, with the buffers that they
   * grew, and none is held again. No page stays: those of one read may share its lease, which only
   * the last of them gives back.
   */
  #oneInterval(group: OpenGroup): void {
    this.#dropPages(group);
    if (this.#targets !== null) for (const target of this.#targets) target.shrink();
    this.#memory.settle();
    group.windowRows = 0;
    group.oneInterval = true;
  }

  /** A batch has every pending position. */
  #takeAll(group: OpenGroup): void {
    group.taken += 1;
    group.pendingCount = 0;
    group.pendingAll = false;
    group.pendingFiltered = false;
  }

  /** How many of the first `count` pending positions lie in the read interval of the first. */
  #inFirstInterval(count: number): number {
    const positions = this.#pending;
    const rows = this.#intervalRows;
    const stop = (Math.floor((positions[0] ?? 0) / rows) + 1) * rows;
    let k = 0;
    while (k < count && (positions[k] ?? 0) < stop) k++;
    return k;
  }

  /**
   * Emits from the pending positions, which may span several read intervals: their pages are held
   * together when they fit. When memory refuses any part of that (a page, a buffer, the row's
   * progress lane), the pages go back and the positions leave one interval at a time. The last
   * interval is taken again too: pages of the ones before it may have been in its way.
   */
  *#emitPending(group: OpenGroup): Step<SourceItem | null> {
    const { taken, fresh } = group;
    this.#releaseBefore(group, group.pendingAll ? group.pendingFrom : (this.#pending[0] ?? 0));
    try {
      return yield* this.#emitPositions(group, group.pendingFrom, group.pendingTo);
    } catch (error) {
      // Positions taken already cannot be taken again. The scan goes on after the pending range
      // (`group.from`), however far that has grown.
      if (!stepRefused(error) || group.taken !== taken || group.pendingCount === 0) throw error;
      // A consumer may have counted some of the rows, a sequence has gone on, and a row that was
      // refused beside the loan it had been given has no better chance. A loan that `borrow` itself
      // refused leaves none here (`#prepay`): that step is taken again, and asks for it once more.
      const again =
        this.#options.pageConsumer === undefined &&
        this.#sequenceAttempt === null &&
        this.#loan === null;
      const parts =
        !group.oneInterval &&
        !group.pendingAll &&
        this.#inFirstInterval(group.pendingCount) < group.pendingCount;
      if (!again && !parts) throw error;
      group.fresh = again && fresh && !group.pendingFiltered;
    }
    this.#oneInterval(group);
    return yield* this.#emitPositions(group, group.pendingFrom, group.pendingTo);
  }

  /** Pages wholly before `from` are no longer needed. */
  #releaseBefore(group: OpenGroup, from: number): void {
    if (from === 0) return;
    const cols = group.columns;
    const releaseAt = group.releaseAt;
    const releasedThrough = group.releasedThrough;
    for (let c = 0; c < cols.length; c++) {
      const nextAt = releaseAt[c] ?? -1;
      if (nextAt > from) continue;
      const pages = cols[c]?.pages;
      if (pages === null || pages === undefined) continue;
      const [first] = pages.pagesInRange(from, from + 1);
      const held = releasedThrough[c] ?? 0;
      if (first > held) {
        if (first === held + 1) {
          if (pages.isLoaded(held)) pages.release([held]);
        } else {
          let toRelease: number[] | null = null;
          for (let p = held; p < first; p++) {
            if (pages.isLoaded(p)) (toRelease ??= []).push(p);
          }
          if (toRelease !== null) pages.release(toRelease);
        }
        releasedThrough[c] = first;
      }
      if (pages.pageEntry !== undefined) {
        const [, totalPages] = pages.pagesInRange(0, pages.rowCount);
        if (first < totalPages) {
          const entry = pages.pageEntry(first);
          releaseAt[c] = entry.firstRow + entry.rowCount;
        } else {
          releaseAt[c] = 0x7fff_ffff;
        }
      }
    }
  }

  #dictionaryCodes(group: OpenGroup, c: number): boolean {
    if (this.#transferOutputs !== "dictionary") return false;
    const column = at(group.columns, c),
      dictionary = column.pages?.dictionary;
    if (column.ownedDictionary === undefined && dictionary != null)
      column.ownedDictionary = this.#options.outputDictionary?.(dictionary) ?? true;
    return column.ownedDictionary ?? true;
  }

  /**
   * Bytes of the batch decoding `spec` produces: every output column as decoded (validity, codes
   * or values, varlen bytes; ColumnTarget.outputBytes) plus the locators, plus any fresh group
   * text dictionaries that an owned terminal batch will attach on its first frame. Pages loaded.
   */
  #bytesAndColumnsFor(group: OpenGroup, spec: DecodeSpec): { total: number; columns: number } {
    const locatorBytes = this.#options.emitLocator ? 8 * rowsIn(spec) : 0;
    let colBytes = 0;
    let dictBytes = 0;
    const owned = group.owned;
    const ownedDict = owned && this.#transferOutputs === "dictionary";
    const capacity = owned ? this.#ownedMemory.outputSize : undefined;
    const count = rowsIn(spec);
    const lo = "from" in spec ? spec.from : (spec.rows[0] ?? 0);
    const hi = "from" in spec ? spec.to : (spec.rows[Math.max(0, spec.count - 1)] ?? 0) + 1;
    const cols = group.columns;
    const targets = this.#ensureTargets();
    for (let c = 0; c < this.#types.length; c++) {
      const column = cols[c];
      if (column === undefined) continue;
      const pages = column.pages;
      if (pages === null) continue;
      const useDict = !owned || this.#dictionaryCodes(group, c);
      colBytes += at(targets, c).outputBytes(pages, spec, useDict, owned, capacity);
      if (ownedDict && useDict && !column.dictionarySent && count > 0) {
        const dict = pages.dictionary;
        if (dict !== null && dict.type.kind === "text" && dict.data.layout === "varlen") {
          const facts = pages.decodeFacts?.(lo, Math.max(hi, lo + 1));
          const isDict =
            facts === undefined
              ? pages.isDictionaryRange(lo, hi)
              : (facts & DecodeFact.dictionary) !== 0;
          if (isDict) {
            dictBytes +=
              (dict.data.offsets[dict.length] ?? 0) -
              (dict.data.offsets[0] ?? 0) +
              4 * (dict.length + 1);
          }
        }
      }
    }
    return { columns: colBytes, total: colBytes + dictBytes + locatorBytes };
  }

  #bytesFor(group: OpenGroup, spec: DecodeSpec): number {
    return this.#bytesAndColumnsFor(group, spec).total;
  }

  /** Loads the pages of every output column that `spec` touches (sizing and decoding read them). */
  *#loadPages(group: OpenGroup, spec: DecodeSpec): Step<void> {
    yield* this.#loadPagesFor(group, spec, this.#all);
  }

  /** Loads the pages of `cols` that `spec` touches, coalescing gathers via `loadTogether` when available. */
  *#loadPagesFor(
    group: OpenGroup,
    spec: DecodeSpec,
    cols: readonly number[],
    aheadAll = cols === this.#all,
    keepAhead = false,
  ): Step<void> {
    if (group.windowRows > 0 && "from" in spec && spec.to <= group.windowEnd) return;
    const loads: PageLoad[] = [];
    for (const c of cols) {
      const reader = group.columns[c]?.pages;
      if (reader === null || reader === undefined) continue;
      let pages: number[] | null = null;
      if ("from" in spec) {
        const [first, end] = reader.pagesInRange(spec.from, spec.to);
        for (let p = first; p < end; p++) if (!reader.isLoaded(p)) (pages ??= []).push(p);
      } else
        for (const p of reader.pagesForRows(spec.rows, 0, spec.count))
          if (!reader.isLoaded(p)) (pages ??= []).push(p);
      if (pages !== null) loads.push({ column: c, reader, pages });
    }
    if (loads.length === 0) return;
    const retired = (): void => {
      if (group.retired && group.retained > 0) for (const { reader } of loads) reader.release();
    };
    // A range loads column by column (its window, `#prefetch`, is what groups it), and so does a
    // gather whose reads are grouped ahead of it. So does one after memory was refused: a page that
    // stays (a small column has one for the whole group) must not keep the others of its read.
    const { reads } = this.#options;
    const gather =
      !("from" in spec) && !this.#transactional && !group.oneInterval && cols.length > 1;
    if (gather && reads.loadTogether !== undefined) {
      for (const { pages } of loads) this.stats.pagesRead += pages.length;
      yield* this.#wait(reads.loadTogether(loads), retired);
      return;
    }
    const all = aheadAll;
    let refilled = false;
    for (const [k, { reader, pages }] of loads.entries()) {
      if (this.#transactional)
        refilled = (yield* this.#pagesAhead(group, spec, all, loads, k)) || refilled;
      yield* this.#wait(loadProfiled(reader, pages, this.stats), retired);
    }
    // Only the rows that surely follow are worth holding on to.
    if (
      (!all && (!keepAhead || refilled)) ||
      (all && !("from" in spec || this.#selectedLater(group)))
    )
      this.#ahead?.drop();
  }

  /** Whether the pending rows passed every filter and leave one read interval at a time. */
  #selectedLater(group: OpenGroup): boolean {
    return (
      group.oneInterval &&
      !group.pendingAll &&
      (group.pendingFiltered || (this.#residual === null && group.deferred.length === 0))
    );
  }

  /** Loads pages (unless already loaded), then the out-of-line values of exactly what `spec` decodes. */
  *#load(
    group: OpenGroup,
    spec: DecodeSpec,
    columns: readonly number[],
    pagesLoaded = false,
  ): Step<void> {
    if (!pagesLoaded) yield* this.#loadPagesFor(group, spec, columns);
    if (!group.anyLarge) return;
    for (const c of columns) {
      const { pages, hasLarge } = at(group.columns, c);
      if (pages === null || !hasLarge) continue;
      yield* this.#wait(
        "from" in spec
          ? pages.loadValues(spec.from, spec.to)
          : pages.loadValuesOf(spec.rows, 0, spec.count),
      );
    }
  }

  /**
   * The working set decoding `spec` (every output column) newly takes: the out-of-line values
   * leased for it and every target buffer it grows. Pages loaded.
   */
  #workingSet(group: OpenGroup, spec: DecodeSpec): { input: number; output: number } {
    let input = 0,
      output = 0;
    const cols = group.columns;
    const targets = this.#ensureTargets();
    const owned = group.owned;
    const separateOutput = owned && this.#ownedMemory !== this.#memory;
    const outSize = this.#ownedMemory.outputSize;
    for (let c = 0; c < this.#types.length; c++) {
      const col = cols[c];
      if (col === undefined) continue;
      const pages = col.pages;
      if (pages === null) continue;
      const bytes = owned
        ? at(targets, c).outputBytes(pages, spec, this.#dictionaryCodes(group, c), true, outSize)
        : at(targets, c).growthFor(pages, spec);
      if (separateOutput) output += bytes;
      else input += bytes;
      if (col.hasLarge) {
        input +=
          "from" in spec
            ? pages.largeValueBytes(spec.from, spec.to)
            : pages.largeValueBytesOf(spec.rows, 0, spec.count);
      }
    }
    return { input, output };
  }

  /**
   * Reserves the working set of decoding `spec` (`#workingSet`), so the decode cannot be refused
   * halfway. False when the grant refuses a batch of several rows (the caller decodes fewer); for
   * one row, borrows a progress loan for it, repaid when the batch's borrow ends.
   */
  *#reserveOutput(bytes: number, spec: DecodeSpec): Step<boolean> {
    if (this.#ownedMemory === this.#memory) return true;
    while (!this.#ownedMemory.prepay(bytes)) {
      if (this.#ownedCount > 0) {
        yield* this.#wait(
          new Promise<void>((resolve) => {
            this.#ownedWaiters.add(resolve);
          }),
        );
        continue;
      }
      if (rowsIn(spec) > 1) return false;
      if (!this.#options.borrowOutputOnRefusal)
        throw rowRefused(bytes, "The result grant refused a one-row dedicated output");
      return false;
    }
    return true;
  }

  *#prepay(group: OpenGroup, spec: DecodeSpec): Step<boolean> {
    let { input: need, output } = this.#workingSet(group, spec);
    if (!(yield* this.#reserveOutput(output, spec))) {
      if (rowsIn(spec) > 1) return false;
      // Optional dedicated output must preserve the ordinary one-row progress-loan path.
      // All previous owned batches drained above; existing transfer tokens remain valid.
      group.owned = false;
      this.#ownedMemory.settle();
      need = this.#workingSet(group, spec).input;
    }
    if (this.#memory.prepay(need)) return true;
    if (this.#ownedMemory !== this.#memory) this.#ownedMemory.settle();
    if (rowsIn(spec) > 1) return false;
    // The buffers that earlier batches grew are free. One row is promised its own bytes alone, and a
    // buffer that starts empty takes no slack.
    if (this.#targets !== null) for (const target of this.#targets) target.shrink();
    ({ input: need, output } = this.#workingSet(group, spec));
    if (this.#memory.prepay(need)) return yield* this.#reserveOutput(output, spec);
    const loans = this.#options.loans;
    if (loans === undefined)
      throw rowRefused(need, `A ${String(need)}-byte row was refused by the scan's grant`);
    this.#repay();
    this.#loan = yield* this.#wait(loans.borrow(need), (late) => {
      late.repay();
    });
    this.stats.loans++;
    if (!this.#memory.prepay(need))
      throw rowRefused(need, `A ${String(need)}-byte row was refused even after a loan`);
    return yield* this.#reserveOutput(output, spec);
  }

  *#decode(
    group: OpenGroup,
    spec: DecodeSpec,
    columns: readonly number[],
    out: Vector[],
    owned?: OwnedColumn[],
    pagesLoaded = false,
  ): Step<void> {
    yield* this.#load(group, spec, columns, pagesLoaded);
    const length = rowsIn(spec);
    for (const c of columns) {
      const column = at(group.columns, c);
      out[c] =
        column.pages === null
          ? {
              form: "constant",
              type: at(this.#types, c),
              length,
              value: column.missing ?? nullOf(at(this.#types, c)),
            }
          : owned === undefined || !group.owned
            ? at(this.#ensureTargets(), c).decode(column.pages, spec)
            : (() => {
                const decoded = at(this.#ensureTargets(), c).decodeOwned(
                  column.pages,
                  spec,
                  this.#dictionaryCodes(group, c),
                  this.#ownedMemory,
                );
                owned.push(decoded);
                return decoded.vector;
              })();
    }
  }

  /** Materializes `#pending` when the pending selection is a full contiguous range. */
  #ensurePending(group: OpenGroup): void {
    if (!group.pendingAll) return;
    const from = group.pendingFrom;
    const count = group.pendingCount;
    const pending = this.#pending;
    for (let k = 0; k < count; k++) pending[k] = from + k;
    group.pendingAll = false;
  }

  /**
   * Acquires temporary room for a single-row filter expression step that exhausted the scan's
   * arena: delegates to `growFilter` when provided (which handles extra reclaim, optional progress
   * loan, and deterministic-vs-transient 53200 classification), else falls back to `loans.borrow`.
   */
  *#growFilter(bytes: number): Step<Loan | null | "denied"> {
    if (this.#options.growFilter !== undefined) {
      return yield* this.#wait(this.#options.growFilter(bytes), (late) => {
        late?.repay();
      });
    }
    if (this.#options.loans !== undefined) {
      return yield* this.#wait(this.#options.loans.borrow(bytes), (late) => {
        late.repay();
      });
    }
    return "denied";
  }

  #residualOut: Uint16Array | null = null;
  #residualOne: Uint16Array | null = null;

  /** Evaluates `#residual.select(batch)`, resolving any lazily scheduled initPlan on first use
   * and falling back row-by-row (retiring varlen scratch after each row) on ExpressionMemoryError. */
  *#selectResidual(batch: Batch): Step<Selection> {
    const residual = this.#residual;
    if (residual === null) throw new TypeError("Missing residual predicate");
    if (this.#sequenceAttempt !== null) this.#sequenceAttempt.value += 1;
    const arena = this.#options.context.arena;
    for (;;) {
      try {
        return residual.select(batch);
      } catch (error) {
        arena.retireVarlen();
        const resolve = this.#options.context.resolveInitPlan;
        if (error instanceof DeferredInitPlanError && resolve !== undefined) {
          yield* this.#wait(resolve(error.slot));
          continue;
        }
        if (error instanceof PendingSequenceError) {
          yield* this.#wait(error.wait);
          continue;
        }
        if (error instanceof ExpressionMemoryError) {
          return yield* this.#selectResidualPrecise(residual, batch);
        }
        throw error;
      } finally {
        arena.retireVarlen();
      }
    }
  }

  /** Slow-path single-row filter evaluation with initPlan, sequence, and growth retries. */
  *#evalFilterWithRetry<T>(evaluate: () => T): Step<T> {
    const arena = this.#options.context.arena;
    let loan: Loan | null = null;
    let need = 0;
    const guard = retryGuard("filter expression");
    const prevExact = arena.exactVarlenGrowth;
    try {
      for (;;) {
        try {
          return evaluate();
        } catch (error) {
          const liveVarlen = arena.retireVarlenBytes();
          const resolve = this.#options.context.resolveInitPlan;
          if (error instanceof DeferredInitPlanError && resolve !== undefined) {
            yield* this.#wait(resolve(error.slot));
            continue;
          }
          if (error instanceof PendingSequenceError) {
            yield* this.#wait(error.wait);
            continue;
          }
          if (error instanceof ExpressionMemoryError) {
            arena.exactVarlenGrowth = true;
            const required = liveVarlen + error.bytes;
            const nextNeed =
              need === 0 ? required : Math.max(required, need + Math.max(4096, error.bytes));
            if (loan !== null) {
              loan.repay();
              loan = null;
            }
            guard.round(nextNeed);
            const grown = yield* this.#growFilter(nextNeed);
            if (grown === "denied")
              throw new MemoryAdmissionError("filter expression", error.bytes, 0);
            loan = grown;
            need = nextNeed;
            continue;
          }
          throw error;
        } finally {
          arena.retireVarlen();
        }
      }
    } finally {
      arena.exactVarlenGrowth = prevExact;
      loan?.repay();
    }
  }

  /** Row-by-row residual fallback when vectorized evaluation exceeds arena memory. */
  *#selectResidualPrecise(residual: Predicate, batch: Batch): Step<Selection> {
    const total = batch.selection?.count ?? batch.length;
    const out = (this.#residualOut ??= new Uint16Array(BATCH_ROWS));
    const single = (this.#residualOne ??= new Uint16Array(1));
    const oneSel: Selection = { rows: single, count: 1 };
    let count = 0;
    for (let k = 0; k < total; k++) {
      const row = batch.selection !== null ? (batch.selection.rows[k] ?? 0) : k;
      single[0] = row;
      const oneBatch: Batch = { length: batch.length, columns: batch.columns, selection: oneSel };
      const matched = yield* this.#evalFilterWithRetry(() => residual.select(oneBatch));
      if (matched.count > 0) out[count++] = row;
    }
    return { rows: out, count };
  }

  /**
   * Emits a batch from the pending positions of range `[from, to)`: dense or gathered, byte
   * bounded, the residual applied. Null when the residual left nothing (the caller goes on).
   * What was reserved and not used goes back once the batch is decoded.
   */
  *#emitPositions(group: OpenGroup, from: number, to: number): Step<SourceItem | null> {
    const owned = group.owned ? ([] as OwnedColumn[]) : undefined;
    let published = false;
    try {
      const item = yield* this.emitReserved(group, from, to, owned);
      if (item === null || owned === undefined || owned.length === 0) return item;
      const buffers = new Set<ArrayBuffer>();
      let bytes = 0;
      for (const column of owned) {
        bytes += column.bytes;
        for (const buffer of column.buffers) buffers.add(buffer);
      }
      for (let c = 0; c < group.columns.length; c++) {
        if (item.batch.columns[c]?.form === "dictionary") {
          const col = group.columns[c];
          if (col !== undefined) col.dictionarySent = true;
        }
      }
      const transfer = this.#retainOwned(buffers, bytes, group);
      published = true;
      return { ...item, transfer };
    } finally {
      if (!published && owned !== undefined) {
        const bytes = owned.reduce((sum, column) => sum + column.bytes, 0);
        if (bytes > 0) this.#ownedMemory.give(bytes);
      }
      this.#memory.settle();
      if (this.#ownedMemory !== this.#memory) this.#ownedMemory.settle();
    }
  }

  // One charge/credit per batch, independent of the emit locals. Retired groups have dropped
  // page slabs; only their explicit dictionary/directory lifetime survives in this handle.
  #retainOwned(buffers: ReadonlySet<ArrayBuffer>, bytes: number, group: OpenGroup): Transfer {
    group.retained++;
    this.#ownedBytes += bytes;
    this.#ownedCount++;
    let released = false;
    return {
      detachableBuffers: buffers,
      detachableBudget: this.#ownedMemory.budget,
      detachableCapacity: this.#ownedMemory.outputSize,
      release: () => {
        if (released) return;
        released = true;
        this.#ownedMemory.give(bytes);
        this.#ownedBytes -= bytes;
        this.#ownedCount--;
        group.retained--;
        if (group.retired && group.retained === 0) {
          for (const column of group.columns) column.pages?.close();
          this.#endSegment(group.segment);
        }
        for (const wake of this.#ownedWaiters) wake();
        this.#ownedWaiters.clear();
        if (this.#aborted) this.#settleAborted();
      },
    };
  }

  protected consumeLoadedDense(group: OpenGroup, end: number): boolean | Promise<unknown> {
    void group;
    void end;
    return false;
  }

  protected consumeEncodedDense(group: OpenGroup, end: number): boolean | Promise<unknown> {
    const cols = group.columns;
    const spec = { from: 0, to: 0 };
    let consumedAny = false;
    for (;;) {
      if (this.#aborted) return consumedAny;
      const needed = this.#rowsNeeded();
      if (needed === 0) return consumedAny;
      const from = group.from;
      if (from >= end) return consumedAny;
      const to = Math.min(from + needed, end);
      if (group.windowRows > 0 && to > group.windowEnd) return consumedAny;
      this.#releaseBefore(group, from);
      const inWindow = group.windowRows > 0 && to <= group.windowEnd;
      if (!inWindow) {
        for (const col of cols) {
          const pages = col.pages;
          if (pages === null) continue;
          const [first, stop] = pages.pagesInRange(from, to);
          let allLoaded = true;
          for (let p = first; p < stop; p++) {
            if (!pages.isLoaded(p)) {
              allLoaded = false;
              break;
            }
          }
          if (!allLoaded) {
            const list =
              stop - first === 1
                ? [first]
                : Array.from({ length: stop - first }, (_, k) => first + k);
            const loaded = loadProfiled(pages, list, this.stats);
            if (isPromise(loaded)) return loaded;
          }
        }
      }
      spec.from = from;
      spec.to = to;
      if (this.#bytesFor(group, spec) > this.#target) return consumedAny;
      const span = to - from;
      const rows =
        to <= LOCATOR_POSITIONS ? denseRowsView(from, to) : this.#fillPending(from, span);
      if (!this.#consumePages(group, rows, span, from, to)) return consumedAny;
      group.from = to;
      this.stats.denseBatches += 1;
      consumedAny = true;
      if (this.#clock.due(this.#interval)) return true;
    }
  }

  #fillPending(from: number, span: number): Uint16Array {
    const positions = this.#pending;
    for (let k = 0; k < span; k++) positions[k] = from + k;
    return positions;
  }

  #consumePages(
    group: OpenGroup,
    rows: Uint16Array,
    count: number,
    denseFrom?: number,
    denseTo?: number,
  ): boolean {
    if (
      this.#residual !== null ||
      group.deferred.length > 0 ||
      this.#options.emitLocator ||
      group.owned
    )
      return false;
    const consumer = this.#options.pageConsumer;
    if (!consumer) return false;
    // Optional acceleration never raises the complete minimum: refusal keeps the ordinary
    // route before any transition. This credit covers one transient borrowed metadata view.
    if (!this.#memory.prepay(PAGE_CONSUMER_METADATA_BYTES)) return false;
    this.#memory.take(PAGE_CONSUMER_METADATA_BYTES);
    try {
      // The ordinary source decodes every source column, including predicate-only fields
      // hidden by a later projection. Preserve that demand before any argument transitions.
      for (let c = 0; c < group.columns.length; c++) {
        const pages = group.columns[c]?.pages,
          type = this.#types[c];
        if (!pages || !type) return false;
        const layout = layoutOf(type);
        // Other layouts finish their relevant validation during the existing page load.
        if (
          layout !== "int64" &&
          layout !== "decimal" &&
          layout !== "interval" &&
          layout !== "varlen"
        )
          continue;
        if (!pages.pageEntry || (layout !== "varlen" && !pages.checkPage)) return false;
        const [first, stop] = pages.pagesInRange(
          denseFrom ?? rows[0] ?? 0,
          denseTo ?? (rows[count - 1] ?? 0) + 1,
        );
        let k = 0;
        for (let page = first; page < stop; page++) {
          const entry = pages.pageEntry(page);
          if (denseFrom === undefined) {
            const begin = k,
              end = entry.firstRow + entry.rowCount;
            while (k < count && (rows[k] ?? 0) < end) k++;
            if (begin === k) continue;
          }
          // Values outside a dense selection are still demanded by its full range decode.
          // A sparse gather must not inspect a wholly unselected page instead.
          if (
            entry.largeRegion !== undefined ||
            (layout !== "varlen" && !pages.checkPage?.(page, DECODE_HEADER_PROVES_SAFE))
          )
            return false;
        }
      }
      if (!consumer.canConsumePages(group.columns, rows, count)) return false;
      consumer.consumePages(group.columns, rows, count);
      return true;
    } finally {
      this.#memory.give(PAGE_CONSUMER_METADATA_BYTES);
    }
  }

  /** Decoded output bytes for a subset of columns (non-owned, no locators). */
  #bytesForCols(group: OpenGroup, spec: DecodeSpec, cols: readonly number[]): number {
    let colBytes = 0;
    const targets = this.#ensureTargets();
    for (const c of cols) {
      const pages = group.columns[c]?.pages;
      if (pages === null || pages === undefined) continue;
      colBytes += at(targets, c).outputBytes(pages, spec, true, false, undefined);
    }
    return colBytes;
  }

  /** Reserves the working set for decoding `cols` at `spec` (non-owned path). */
  #prepayCols(group: OpenGroup, spec: DecodeSpec, cols: readonly number[]): boolean {
    let need = 0;
    const targets = this.#ensureTargets();
    for (const c of cols) {
      const col = group.columns[c];
      const pages = col?.pages;
      if (col === undefined || pages === null || pages === undefined) continue;
      need += at(targets, c).growthFor(pages, spec);
      if (col.hasLarge) {
        need +=
          "from" in spec
            ? pages.largeValueBytes(spec.from, spec.to)
            : pages.largeValueBytesOf(spec.rows, 0, spec.count);
      }
    }
    return this.#memory.prepay(need);
  }

  /**
   * Dense residual late materialization: decode only `#residualColList` for `[from, to)`, run
   * `#residual`, and skip or sparsely gather `#nonResidualColList` when few rows survive.
   * Returns `{ done: true, item }` if handled (including 0-survivor null), or `{ done: false }`
   * to continue with the caller's normal path. The caller takes the pending positions when it is
   * done: refused memory on the way leaves them as they were (`#emitPending`).
   */
  *#tryDenseResidualLate(
    group: OpenGroup,
    from: number,
    to: number,
    owned?: OwnedColumn[],
  ): Step<{ done: true; item: SourceItem | null } | { done: false }> {
    const span = to - from;
    const count = group.pendingCount;
    const positions = this.#pending;
    const resCols = this.#residualColList;
    const otherCols = this.#nonResidualColList;
    yield* this.#ensureColumnsOpen(group, resCols);
    yield* this.#loadPagesFor(group, { from, to }, resCols);
    if (
      this.#bytesForCols(group, { from, to }, resCols) > this.#target ||
      !this.#prepayCols(group, { from, to }, resCols)
    ) {
      return { done: false };
    }
    const columns: Vector[] = new Array<Vector>(this.#defs.length).fill(this.#placeholder);
    yield* this.#decode(group, { from, to }, resCols, columns, undefined, true);
    let selection: Selection | null = null;
    if (count < span) {
      const s = this.#selection;
      for (let k = 0; k < count; k++) s.rows[k] = (positions[k] ?? 0) - from;
      s.count = count;
      selection = s;
    }
    const rows = yield* this.#selectResidual({ length: span, columns, selection });
    this.stats.residualBatches += 1;
    if (rows.count === 0) return { done: true, item: null };
    yield* this.#ensureColumnsOpen(group, this.#all);
    if (rows.count < span * DENSE_SELECTION) {
      if (group.anyLarge) {
        for (const c of resCols) {
          const col = at(group.columns, c);
          if (col.hasLarge) col.pages?.releaseValues();
        }
      }
      const kept = rows.count;
      const survivors = this.#survivors;
      for (let k = 0; k < kept; k++) survivors[k] = from + (rows.rows[k] ?? 0);
      const spec = specForRows(survivors, kept);
      yield* this.#loadPagesFor(group, spec, otherCols);
      if (this.#bytesFor(group, spec) <= this.#target && (yield* this.#prepay(group, spec))) {
        yield* this.#decode(group, spec, this.#all, columns, owned, true);
        this.stats.gatherBatches += 1;
        return {
          done: true,
          item: {
            batch: this.#withLocators(
              { length: kept, columns, selection: null },
              group,
              (k) => survivors[k] ?? 0,
            ),
          },
        };
      }
      positions.set(survivors.subarray(0, kept));
      group.pendingCount = kept;
      group.pendingAll = false;
      group.pendingFiltered = true;
      return { done: false };
    }
    yield* this.#loadPagesFor(group, { from, to }, otherCols);
    if (
      this.#bytesFor(group, { from, to }) <= this.#target &&
      this.#prepayCols(group, { from, to }, otherCols)
    ) {
      yield* this.#decode(group, { from, to }, otherCols, columns, owned, true);
      this.stats.denseBatches += 1;
      return {
        done: true,
        item: {
          batch: this.#withLocators(
            { length: span, columns, selection: rows.count === span ? null : rows },
            group,
            (k) => from + k,
          ),
        },
      };
    }
    if (group.anyLarge) {
      for (const c of resCols) {
        const col = at(group.columns, c);
        if (col.hasLarge) col.pages?.releaseValues();
      }
    }
    const kept = rows.count;
    for (let k = 0; k < kept; k++) positions[k] = from + (rows.rows[k] ?? 0);
    group.pendingCount = kept;
    group.pendingAll = false;
    group.pendingFiltered = true;
    return { done: false };
  }

  /**
   * Dense Top-N late materialization: decode only the leading sort-key column for `[from, to)`,
   * filter against the downstream sorter's conservative first-key threshold, and skip or sparsely
   * gather all other output columns when few rows can beat or tie the threshold.
   */
  *#tryDenseTopNLate(
    group: OpenGroup,
    from: number,
    to: number,
    owned?: OwnedColumn[],
  ): Step<{ done: true; item: SourceItem | null } | { done: false }> {
    const topN = this.#topN;
    if (!topN?.gate.ready) return { done: false };
    const span = to - from;
    const count = group.pendingCount;
    const positions = this.#pending;
    const keyCols = this.#topNColList;
    const otherCols = this.#nonTopNColList;
    const aheadDense = this.#options.filter === null && group.deletions === null;
    yield* this.#ensureColumnsOpen(group, keyCols);
    yield* this.#loadPagesFor(group, { from, to }, keyCols, false, aheadDense);
    if (
      this.#bytesForCols(group, { from, to }, keyCols) > this.#target ||
      !this.#prepayCols(group, { from, to }, keyCols)
    ) {
      return { done: false };
    }
    const columns: Vector[] = new Array<Vector>(this.#defs.length).fill(this.#placeholder);
    yield* this.#decode(group, { from, to }, keyCols, columns, undefined, true);
    let selRows: Uint16Array | null = null;
    if (count < span) {
      const s = this.#selection;
      for (let k = 0; k < count; k++) s.rows[k] = (positions[k] ?? 0) - from;
      s.count = count;
      selRows = s.rows;
    }
    const keyVec = at(columns, topN.column);
    const survivors = this.#survivors;
    const kept = topN.gate.filter(keyVec, selRows, count, survivors);
    if (kept === 0) return { done: true, item: null };
    yield* this.#ensureColumnsOpen(group, this.#all);
    if (
      kept < span * DENSE_SELECTION ||
      (span === 1 && this.#intervalRows > 1 && !group.anyLarge && group.allOpen)
    ) {
      if (group.anyLarge) {
        const keyCol = at(group.columns, topN.column);
        if (keyCol.hasLarge) keyCol.pages?.releaseValues();
      }
      for (let k = 0; k < kept; k++) survivors[k] = from + (survivors[k] ?? 0);
      let totalCount = kept;
      let coalescedTo = to;
      const end = this.#locatorRun?.to ?? group.segment.rowCount;
      const keyPages = at(group.columns, topN.column).pages;
      const canCoalesce =
        !group.anyLarge &&
        this.#options.filter === null &&
        this.#locatorRun === undefined &&
        this.emitReserved === TableScan.prototype.emitReserved &&
        coalescedTo < end;
      if (canCoalesce) {
        const cap = Math.min(BATCH_ROWS, this.#options.rowsNeeded?.() ?? BATCH_ROWS, 32);
        const intervalRows = this.#intervalRows;
        const nextSurvivors = this.#positions;
        const keepKeyPages =
          keyPages === null ? null : new Set(keyPages.pagesForRows(survivors, 0, kept));
        const totalKeyPages =
          keyPages === null ? 0 : keyPages.pagesInRange(0, keyPages.rowCount)[1];
        let keyReleaseFrom = keyPages === null ? 0 : keyPages.pagesInRange(from, from + 1)[0];
        const releaseEmptyKeyPages = (upToRow: number | null): void => {
          if (keyPages === null || keepKeyPages === null) return;
          let extra: number[] | null = null;
          let p = upToRow === null ? 0 : keyReleaseFrom;
          for (; p < totalKeyPages; p++) {
            if (upToRow !== null) {
              const entry = keyPages.pageEntry?.(p);
              if (entry === undefined || entry.firstRow + entry.rowCount > upToRow) break;
            }
            if (!keepKeyPages.has(p) && keyPages.isLoaded(p)) (extra ??= []).push(p);
          }
          if (upToRow !== null) keyReleaseFrom = p;
          if (extra !== null) {
            keyPages.release(extra);
            group.releasedThrough[topN.column] = 0;
            group.releaseAt[topN.column] = -1;
          }
        };
        try {
          while (totalCount < cap && coalescedTo < end && !this.#clock.due(this.#interval)) {
            const nextFrom = coalescedTo;
            const nextTo = Math.min(nextFrom + intervalRows, end);
            const nextSpan = nextTo - nextFrom;
            if (keyPages?.pageEntry !== undefined) {
              const [firstPage, stopPage] = keyPages.pagesInRange(nextFrom, nextTo);
              if (stopPage - firstPage > 1) this.stats.topNMultiPageBatches += 1;
              let mayMatch = false;
              for (let p = firstPage; p < stopPage; p++) {
                const entry = keyPages.pageEntry(p);
                if (
                  topN.gate.mayMatchStats(entry.rowCount, entry.nullCount, entry.min, entry.max)
                ) {
                  mayMatch = true;
                  break;
                }
              }
              if (!mayMatch) {
                this.stats.pagesPruned += stopPage - firstPage;
                coalescedTo = nextTo;
                releaseEmptyKeyPages(nextTo);
                continue;
              }
            }
            try {
              yield* this.#loadPagesFor(
                group,
                { from: nextFrom, to: nextTo },
                keyCols,
                false,
                aheadDense,
              );
            } catch (error) {
              if (!stepRefused(error)) throw error;
              break;
            }
            if (
              this.#bytesForCols(group, { from: nextFrom, to: nextTo }, keyCols) > this.#target ||
              !this.#prepayCols(group, { from: nextFrom, to: nextTo }, keyCols)
            ) {
              break;
            }
            yield* this.#decode(
              group,
              { from: nextFrom, to: nextTo },
              keyCols,
              columns,
              undefined,
              true,
            );
            let nextSelRows: Uint16Array | null = null;
            let nextCount = nextSpan;
            if (group.deletions !== null) {
              group.deletions.liveRows(nextFrom, nextSpan, null, this.#live);
              nextCount = this.#live.count;
              nextSelRows = this.#live.rows;
            }
            const nextKept =
              nextCount === 0
                ? 0
                : topN.gate.filter(at(columns, topN.column), nextSelRows, nextCount, nextSurvivors);
            if (nextKept >= nextSpan * DENSE_SELECTION) break;
            if (totalCount + nextKept > cap) break;
            for (let k = 0; k < nextKept; k++)
              survivors[totalCount + k] = nextFrom + (nextSurvivors[k] ?? 0);
            if (!group.oneInterval && nextKept > 0 && keyPages !== null && keepKeyPages !== null) {
              for (const p of keyPages.pagesForRows(survivors, totalCount, totalCount + nextKept))
                keepKeyPages.add(p);
            }
            totalCount += nextKept;
            coalescedTo = nextTo;
            releaseEmptyKeyPages(nextTo);
          }
        } finally {
          releaseEmptyKeyPages(null);
        }
      }
      // These are the pending rows from here on: a step that is refused below is taken again for
      // all of them (`#emitPending`).
      positions.set(survivors.subarray(0, totalCount));
      group.pendingCount = totalCount;
      group.pendingAll = false;
      group.pendingFiltered = true;
      group.pendingFrom = from;
      group.pendingTo = coalescedTo;
      group.from = coalescedTo;
      if (!group.oneInterval || totalCount === kept) {
        const spec = specForRows(survivors, totalCount);
        yield* this.#loadPagesFor(group, spec, otherCols, false, aheadDense);
        const fitsTarget = this.#bytesFor(group, spec) <= this.#target;
        if (fitsTarget && (yield* this.#prepay(group, spec))) {
          yield* this.#decode(group, spec, this.#all, columns, owned, true);
          this.stats.gatherBatches += 1;
          return {
            done: true,
            item: {
              batch: this.#withLocators(
                { length: totalCount, columns, selection: null },
                group,
                (k) => survivors[k] ?? 0,
              ),
            },
          };
        }
        if (totalCount > kept) {
          // Several batches: the later pages stay if the first batch has room beside them.
          const first = fitsTarget ? null : this.#workingSet(group, specForRows(survivors, kept));
          if (first === null || !this.#memory.prepay(first.input)) this.#oneInterval(group);
          else this.#memory.settle();
        }
      }
      this.stats.topNFallbacks += 1;
      if (count < span) this.stats.topNFilteredFallbacks += 1;
      return { done: false };
    }
    yield* this.#loadPagesFor(group, { from, to }, otherCols, aheadDense);
    if (
      this.#bytesFor(group, { from, to }) <= this.#target &&
      this.#prepayCols(group, { from, to }, otherCols)
    ) {
      yield* this.#decode(group, { from, to }, otherCols, columns, owned, true);
      this.stats.denseBatches += 1;
      let selection: Selection | null = null;
      if (kept < span) {
        const s = this.#selection;
        s.rows.set(survivors.subarray(0, kept));
        s.count = kept;
        selection = s;
      }
      return {
        done: true,
        item: {
          batch: this.#withLocators({ length: span, columns, selection }, group, (k) => from + k),
        },
      };
    }
    if (group.anyLarge) {
      const keyCol = at(group.columns, topN.column);
      if (keyCol.hasLarge) keyCol.pages?.releaseValues();
    }
    for (let k = 0; k < kept; k++) positions[k] = from + (survivors[k] ?? 0);
    group.pendingCount = kept;
    group.pendingAll = false;
    group.pendingFiltered = true;
    this.stats.topNFallbacks += 1;
    if (count < span) this.stats.topNFilteredFallbacks += 1;
    return { done: false };
  }

  protected *emitReserved(
    group: OpenGroup,
    from: number,
    to: number,
    owned?: OwnedColumn[],
    tryEncoded = false,
  ): Step<SourceItem | null> {
    const span = to - from;
    const all = this.#all;
    const positions = this.#pending;
    // Dense when enough of the range is selected and the whole range fits the byte target.
    const fresh = group.fresh;
    group.fresh = false;
    const wanted = this.#rowsNeeded();
    let dense =
      fresh &&
      span <= (group.oneInterval ? this.#intervalRows : BATCH_ROWS) &&
      group.pendingCount >= span * DENSE_SELECTION &&
      group.pendingCount <= wanted;
    if (
      dense &&
      this.#options.pushdown !== false &&
      this.#residual !== null &&
      group.deferred.length === 0 &&
      !group.owned &&
      this.#residualColList.length > 0 &&
      this.#nonResidualColList.length > 0
    ) {
      const late = yield* this.#tryDenseResidualLate(group, from, to, owned);
      if (late.done) {
        this.#takeAll(group);
        return late.item;
      }
      dense = false;
    } else if (
      dense &&
      this.#topN?.gate.ready === true &&
      this.#residual === null &&
      group.deferred.length === 0 &&
      !group.owned &&
      this.#nonTopNColList.length > 0
    ) {
      const late = yield* this.#tryDenseTopNLate(group, from, to, owned);
      if (late.done) {
        this.#takeAll(group);
        return late.item;
      }
      dense = false;
    }
    const count = group.pendingCount;
    yield* this.#ensureColumnsOpen(group, all);
    if (dense) {
      // Sizing reads page headers: the range's pages first (no values yet).
      yield* this.#loadPages(group, { from, to });
      dense = this.#bytesFor(group, { from, to }) <= this.#target;
    }
    if (dense && tryEncoded) {
      const consumeRows =
        group.pendingAll && to <= LOCATOR_POSITIONS
          ? denseRowsView(from, to)
          : (this.#ensurePending(group), positions);
      if (this.#consumePages(group, consumeRows, count, from, to)) {
        this.#takeAll(group);
        this.stats.denseBatches++;
        return null;
      }
      this.#ensurePending(group);
    }
    if (dense) {
      dense = yield* this.#prepay(group, { from, to });
    }
    if (dense) {
      const columns: Vector[] = new Array<Vector>(this.#defs.length);
      yield* this.#decode(group, { from, to }, all, columns, owned, true);
      let selection: Selection | null = null;
      if (count < span) {
        const s = this.#selection;
        for (let k = 0; k < count; k++) s.rows[k] = (positions[k] ?? 0) - from;
        s.count = count;
        selection = s;
      }
      this.#takeAll(group);
      let batch: Batch = { length: span, columns, selection };
      if (group.deferred.length > 0) {
        const kept = this.#applyDeferred(group, columns, span, batch.selection);
        if (kept !== null) {
          if (kept.count === 0) return null;
          batch = { ...batch, selection: kept.count === span ? null : kept };
        }
      }
      if (this.#residual !== null) {
        const rows = yield* this.#selectResidual(batch);
        this.stats.residualBatches += 1;
        if (rows.count === 0) return null;
        batch = { ...batch, selection: rows.count === span ? null : rows };
      }
      this.stats.denseBatches += 1;
      return { batch: this.#withLocators(batch, group, (k) => from + k) };
    }
    const hasFilter =
      !group.pendingFiltered && (this.#residual !== null || group.deferred.length > 0);
    if (group.pendingAll && !hasFilter) {
      const pendingFrom = group.pendingFrom;
      let take = Math.min(count, wanted);
      let takeSpec: DecodeSpec = { from: pendingFrom, to: pendingFrom + take };
      yield* this.#loadPages(group, takeSpec);
      for (;;) {
        if (take <= 1) break;
        const bytes = this.#bytesFor(group, takeSpec);
        if (bytes <= this.#target) break;
        take = Math.max(1, Math.min(take - 1, Math.floor((take * this.#target) / bytes)));
        takeSpec = { from: pendingFrom, to: pendingFrom + take };
      }
      while (!(yield* this.#prepay(group, takeSpec))) {
        take = Math.max(1, Math.floor(take / 2));
        takeSpec = { from: pendingFrom, to: pendingFrom + take };
      }
      if (take < count) this.stats.splits += 1;
      group.taken += 1;
      group.pendingFrom = pendingFrom + take;
      group.pendingCount = count - take;
      if (group.pendingCount === 0) {
        group.pendingAll = false;
        group.pendingFiltered = false;
      }
      if (tryEncoded && this.#options.pageConsumer !== undefined) {
        let consumeRows: Uint16Array;
        if (pendingFrom + take <= LOCATOR_POSITIONS) {
          consumeRows = denseRowsView(pendingFrom, pendingFrom + take);
        } else {
          consumeRows = this.#survivors;
          for (let k = 0; k < take; k++) consumeRows[k] = pendingFrom + k;
        }
        if (this.#consumePages(group, consumeRows, take, pendingFrom, pendingFrom + take)) {
          this.stats.gatherBatches++;
          return null;
        }
      }
      const columns: Vector[] = new Array<Vector>(this.#defs.length);
      yield* this.#decode(group, takeSpec, all, columns, owned, true);
      this.stats.gatherBatches += 1;
      return {
        batch: this.#withLocators(
          { length: take, columns, selection: null },
          group,
          (k) => pendingFrom + k,
        ),
      };
    }
    this.#ensurePending(group);
    let take = !hasFilter ? Math.min(count, wanted) : count;
    if (group.oneInterval) take = this.#inFirstInterval(take);
    // One contiguity walk per batch: every later prefix reuses the classification.
    let takeSpec = specForRows(positions, take);
    yield* this.#loadPages(group, takeSpec);
    // Gather: a prefix of the positions that fits the byte target (at least one row), then the
    // grant (halving until it holds the prefix's working set, or one row under a loan).
    for (;;) {
      if (take <= 1) break;
      const bytes = this.#bytesFor(group, takeSpec);
      if (bytes <= this.#target) break;
      const fewer = Math.max(1, Math.min(take - 1, Math.floor((take * this.#target) / bytes)));
      takeSpec = specForPrefix(positions, fewer, takeSpec, take);
      take = fewer;
    }
    while (!(yield* this.#prepay(group, takeSpec))) {
      const fewer = Math.max(1, Math.floor(take / 2));
      takeSpec = specForPrefix(positions, fewer, takeSpec, take);
      take = fewer;
    }
    if (take < count) this.stats.splits += 1;
    // The taken positions move to `#survivors` before `pending` is shifted (below).
    const survivors = this.#survivors;
    survivors.set(positions.subarray(0, take));
    let kept = take;
    let consumed = take;
    let keptSpec: DecodeSpec | null = null;
    if (hasFilter) {
      // Deferred + residual columns first, for the candidates; the rest only for the survivors.
      const first = all.filter(
        (c) =>
          this.#residualColumns.has(c) ||
          group.deferred.some((p) => at(this.#pushed, p).column === c),
      );
      const probe: Vector[] = all.map(() => this.#placeholder);
      const survTakeSpec: DecodeSpec =
        "from" in takeSpec ? takeSpec : { rows: survivors, count: take };
      yield* this.#decode(group, survTakeSpec, first, probe, undefined, true);
      let rows: Selection | null =
        group.deferred.length > 0 ? this.#applyDeferred(group, probe, take, null) : null;
      if (this.#residual !== null && (rows === null || rows.count > 0)) {
        rows = yield* this.#selectResidual({ length: take, columns: probe, selection: rows });
        this.stats.residualBatches += 1;
      }
      if (rows !== null) {
        kept = Math.min(rows.count, wanted);
        if (rows.count > kept) consumed = (rows.rows[kept - 1] ?? 0) + 1;
        for (let k = 0; k < kept; k++) survivors[k] = survivors[rows.rows[k] ?? 0] ?? 0;
      } else {
        // Every candidate passed: the rows kept are a prefix of the ones classified above.
        kept = Math.min(take, wanted);
        consumed = kept;
        keptSpec = specForPrefix(survivors, kept, survTakeSpec, take);
      }
    } else {
      keptSpec = "from" in takeSpec ? takeSpec : { rows: survivors, count: take };
    }
    // Consume the taken positions; keep the rest for the next batch.
    positions.copyWithin(0, consumed, count);
    group.taken += 1;
    group.pendingCount = count - consumed;
    if (group.pendingCount === 0) group.pendingFiltered = false;
    if (kept === 0) return null;
    if (tryEncoded && this.#consumePages(group, survivors, kept)) {
      this.stats.gatherBatches++;
      return null;
    }
    const columns: Vector[] = new Array<Vector>(this.#defs.length);
    yield* this.#decode(group, keptSpec ?? specForRows(survivors, kept), all, columns, owned, true);
    this.stats.gatherBatches += 1;
    return {
      batch: this.#withLocators(
        { length: kept, columns, selection: null },
        group,
        (k) => survivors[k] ?? 0,
      ),
    };
  }

  #applyDeferred(
    group: OpenGroup,
    columns: readonly Vector[],
    length: number,
    initial: Selection | null,
  ): Selection | null {
    let current = initial;
    const out = this.#selection;
    for (const p of group.deferred) {
      const hits = at(this.#fallbacks, p).evaluate(at(columns, at(this.#pushed, p).column), length);
      if (current === null) {
        if (hits.count === length) continue;
        out.rows.set(hits.rows.subarray(0, hits.count));
        out.count = hits.count;
        current = out;
      } else {
        const a = current.rows;
        const an = current.count;
        const b = hits.rows;
        const bn = hits.count;
        let i = 0,
          j = 0,
          w = 0;
        while (i < an && j < bn) {
          const av = a[i] ?? 0;
          const bv = b[j] ?? 0;
          if (av === bv) {
            out.rows[w++] = av;
            i++;
            j++;
          } else if (av < bv) i++;
          else j++;
        }
        out.count = w;
        current = out;
      }
      if (current.count === 0) return current;
    }
    return current;
  }

  #withLocators(batch: Batch, group: OpenGroup, position: (slot: number) => number): Batch {
    if (!this.#options.emitLocator) return batch;
    const base = group.segment.index * LOCATOR_POSITIONS;
    for (let k = 0; k < batch.length; k++) this.#locators[k] = base + position(k);
    return { ...batch, columns: [...batch.columns, this.#locatorVector(batch.length)] };
  }

  #closeSegment(): void {
    if (this.#group !== null) {
      const group = this.#group;
      group.retired = true;
      for (const column of group.columns) {
        if (group.retained === 0) column.pages?.close();
        else column.pages?.release(); // Dictionary bytes/charge survive retained batches.
      }
      if (group.retained === 0) this.#endSegment(group.segment);
    }
    this.#group = null;
    this.#memoryScan?.close();
    this.#memoryScan = null;
  }

  /**
   * Gives back everything the scan holds (readers, pages, values, buffers, scratch, staging),
   * then repays an outstanding loan (its bytes are free by then). Once; `#repay` retries.
   */
  #release(): void {
    this.#ahead?.drop();
    if (!this.#released) {
      this.#released = true;
      this.#memoryScan?.abort();
      this.#closeSegment();
      this.#memory.settle();
      if (this.#ownedMemory !== this.#memory) this.#ownedMemory.settle();
      if (this.#targets !== null) for (const target of this.#targets) target.close();
      for (const links of this.#groupLinks.values()) for (const link of links) link.release();
      this.#groupLinks.clear();
      if (this.#memoryOut !== null) this.#memory.give(this.#memoryOut.bytes);
      this.#memoryOut = null;
      this.#memory.give(this.#scratchBytes);
      if (!this.#scratchReleased) {
        this.#scratchReleased = true;
        // Only recycle when no suspended generator step is still in flight on `#scratchBuf`.
        if (this.#inFlight === null && SCAN_SCRATCH_POOL.length < MAX_SCAN_SCRATCH_POOL) {
          SCAN_SCRATCH_POOL.push(this.#scratchBuf);
        }
      }
    }
    // A read still in flight may hold loan-backed bytes until it settles: then the suspended
    // step's unwinding repays (`#settleAborted`).
    this.#settleAborted();
  }

  /**
   * Ends the scan early (cancellation, an error, a LIMIT): everything is released and a loan
   * repaid at once, or, while the scan's own read is in flight, as soon as that read settles; a
   * `next()` still pending then resolves null without reading or decoding more. Never throws.
   */
  abort(): void {
    // A step still reading: what it holds comes back when it unwinds (`retire`).
    if (this.#inFlight !== null && !this.#aborted) this.#options.retire?.(this.#inFlight);
    this.#aborted = true;
    this.#readAbort.abort(scanAbortReason());
    for (const wake of this.#ownedWaiters) wake();
    this.#ownedWaiters.clear();
    this.#release();
  }

  /**
   * Releases every buffer and reader (after the last batch's borrow ended). A loan that cannot be
   * repaid with nothing of the scan in flight (another operator of the grant holds its bytes)
   * throws here.
   */
  close(): void {
    this.abort();
    if (this.#inFlight === null) this.#repay();
  }
}

/**
 * The reason a scan's own reads are cancelled with when it is aborted or closed. One shared
 * `AbortError`: one-row scans (an ON CONFLICT fetch of a group segment's row, exec/point-fetch.ts)
 * open and close a scan per row, and a reasonless `abort()` builds a new DOMException, with its
 * stack, every time.
 */
const scanAbortReason = sharedError(
  () => new DOMException("The table scan was aborted", "AbortError"),
);

function rowsIn(spec: DecodeSpec): number {
  return "from" in spec ? spec.to - spec.from : spec.count;
}

/** A pushed conjunct decided once for a missing column (it held). */
const ALWAYS: PushedColumn = {
  encoded: false,
  mayMatch: () => true,
  prepare: () => undefined,
  prepareRows: () => undefined,
  select: () => 0,
  refine: (_rows, count) => count,
  selectMask: () => 0,
};

function nullOf(type: PhysicalType): FlatVector {
  const flat = allocateFlat(type, 1);
  return { ...flat, length: 1, validity: new Uint32Array(1) };
}

function exprMayBeVolatile(expr: ScalarExpr): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return false;
    case "cast":
      return exprMayBeVolatile(expr.input);
    case "compare":
    case "distinctFrom":
      return exprMayBeVolatile(expr.left) || exprMayBeVolatile(expr.right);
    case "and":
    case "or":
      return expr.args.some(exprMayBeVolatile);
    case "call":
      return (
        VOLATILE_FUNCTIONS.has(expr.fn) ||
        expr.fn === "currval" ||
        expr.fn === "lastval" ||
        expr.fn === "setval" ||
        expr.fn === "clock_timestamp" ||
        expr.args.some(exprMayBeVolatile)
      );
    case "not":
    case "isNull":
      return exprMayBeVolatile(expr.arg);
    case "case":
      return (
        expr.branches.some((b) => exprMayBeVolatile(b.when) || exprMayBeVolatile(b.then)) ||
        (expr.otherwise !== null && exprMayBeVolatile(expr.otherwise))
      );
    case "inList":
      return exprMayBeVolatile(expr.arg) || expr.list.some(exprMayBeVolatile);
    case "like":
      return exprMayBeVolatile(expr.arg) || exprMayBeVolatile(expr.pattern);
  }
}

/** Output columns an expression reads. */
export function columnsOf(expr: ScalarExpr): number[] {
  switch (expr.op) {
    case "column":
      return [expr.index];
    case "literal":
    case "param":
      return [];
    case "cast":
      return columnsOf(expr.input);
    case "compare":
    case "distinctFrom":
      return [...columnsOf(expr.left), ...columnsOf(expr.right)];
    case "and":
    case "or":
    case "call":
      return expr.args.flatMap(columnsOf);
    case "not":
      return columnsOf(expr.arg);
    case "isNull":
      return columnsOf(expr.arg);
    case "case":
      return [
        ...expr.branches.flatMap((b) => [...columnsOf(b.when), ...columnsOf(b.then)]),
        ...(expr.otherwise === null ? [] : columnsOf(expr.otherwise)),
      ];
    case "inList":
      return [...columnsOf(expr.arg), ...expr.list.flatMap(columnsOf)];
    case "like":
      return [...columnsOf(expr.arg), ...columnsOf(expr.pattern)];
  }
}

/** The planner selects this class once for an eligible reduction. Ordinary scans
 * execute the predecessor's emission loop, with no encoded dispatch per batch.
 */
export class EncodedTableScan extends TableScan {
  protected override consumeLoadedDense(group: OpenGroup, end: number): boolean | Promise<unknown> {
    return this.consumeEncodedDense(group, end);
  }
  protected override emitReserved(
    group: OpenGroup,
    from: number,
    to: number,
    owned?: OwnedColumn[],
  ): Step<SourceItem | null> {
    return super.emitReserved(group, from, to, owned, true);
  }
}
