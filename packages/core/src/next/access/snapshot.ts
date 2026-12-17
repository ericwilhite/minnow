/**
 * Snapshots: what a reader sees, and for how long (owner: write path + key index, track B3).
 *
 * This is the executor's only read contract (ruling R1): it builds its scan operators and its
 * `RowFetcher` (exec/fetch.ts) over these segments and the format track's chunk readers. The
 * write path implements it; lowering reads the catalog; the owner manages pin lifetime. Nothing
 * here is durable.
 *
 * ## What a snapshot is
 * A `Snapshot` is a pinned, immutable view: one manifest root (held by an extent-space pin, so
 * nothing it reaches is reclaimed: B1's two-generation reclaim) plus the in-memory tail of every
 * table (memtables, deletions and key-index deltas) bounded by a **visibility bound** (below). It
 * is O(1) to pin: nothing is copied. Everything reachable from it reads the same until
 * `release()`.
 *
 * **Exception: Statement.readOwn() is a current-write-prefix phase pin, not an immutable
 * data snapshot.** Fully consume and spool its input before any further statement mutation.
 * Once mutation begins, do not reread the pin or its cached table/index/segment handles.
 * It remains alive only to translate already-spooled locators through writer inputView, until
 * writer borrows drain. A new body obtains a new phase pin; end/rollback invalidates all of them.
 *
 * ## Visibility bound (`Snapshot.bound`)
 * Every in-memory change carries a sequence number `seq`; a change is visible iff
 * `seq ≤ bound` (`isVisible`). One comparison serves readers and the writer:
 * - A committed change has its transaction's LSN (1 … `MAX_LSN`).
 * - A change of the open write transaction (there is at most one: one writer at a time) has
 *   `pendingSeq(statement)`, which is above every LSN. It is restamped to the commit LSN when
 *   the transaction commits, and removed when it (or its statement, or a savepoint) rolls back.
 * - A **read snapshot** (`WritePath.pin`) has bound = an LSN, so it never sees pending changes.
 * - A **statement view** (`Statement.view`) of statement s has bound = `pendingSeq(s) − 1`: every
 *   committed change plus the transaction's changes from earlier statements, never its own. That
 *   is SQL's statement-level snapshot (and Halloween protection: an UPDATE never meets the rows it
 *   writes).
 * - Durable structures (groups, deletion bitmaps, index runs) in a pinned root are visible to
 *   every bound that can pin that root: a root checkpoints only LSNs ≤ the durable LSN at its
 *   publication, and no bound is below the durable LSN of its pin time (`WritePath.pin`). Rows a
 *   root holds as staged (format/replay.ts "Large transactions") are visible only once their
 *   `publishedRows` commit is (and, before that, to their own transaction's later statements).
 *
 * ## Segments and locators
 * `TableSnapshot.segments` lists every row the view can see, **in row-id order**, as segments of
 * at most 65,536 positions: durable groups (`kind: "group"`) and rows still in memory
 * (`kind: "memory"`). The open transaction's rows come last (a large transaction's memory
 * segments may read from groups it staged but has not committed). A locator (vector/locator.ts) is
 * `segment index × 65,536 + position`. A position names a stored row whether or not the view
 * considers it deleted: scans filter with `Segment.deletions()`; `fetch` reads whatever a locator
 * names.
 *
 * A memory segment of a statement view may hold positions past its `rowCount`: rows the current
 * statement wrote. Scans never see them; `fetch` serves locators that `TableWriter.conflicts`
 * returned for them (ON CONFLICT reads the row the statement inserted).
 *
 * ## Scanning (what the executor builds on)
 * - **Pruning.** `Segment.statistics(columnId)` and `Segment.pages(columnId)` give sound bounds:
 *   every stored value of the range (deleted rows included) lies within `[min, max]`, and
 *   `nullCount` counts its stored nulls exactly. `min`/`max` are exact for fixed-width types; text
 *   and bytes bounds may be truncated (min a prefix, max rounded up), still sound. Unknown is null,
 *   never a guess. So they can prune and prove the int64 f64 fast path (vector/int64.ts
 *   `provenSafe`). Approximate values (distinct sketches) are never here.
 * - **Groups.** Pages are read through `Snapshot.pages` (B1's verified cache) with the format
 *   track's chunk readers over `GroupSegment.chunk(columnId)`: dictionary pages decode to
 *   dictionary vectors (codes kept), and decoded dictionaries are charged to the query that
 *   decoded them (R5), never to the cache.
 * - **Memory.** Legacy `MemorySegment.chunk` borrows one `MEMORY_CHUNK_ROWS`-row chunk.
 *   Bounded calls first use `readHint` to size a publication-stable logical prefix, then fill
 *   caller-owned, precharged outputs, without replacing output buffers. Ordinary hints do not
 *   borrow a chunk. An explicit query-owned admission recipe may retain one existing chunk,
 *   charged to the write owner, until that recipe closes.
 * - **Live rows.** `Segment.deletions()` gives the view's deletion vector; `liveRows` turns a
 *   position range into a selection. Deletion bitmaps of groups are blobs read through the cache.
 *
 * ## Memory segments: borrowing, retention, re-pointing (ruling R16.3)
 * - **Borrow.** A table snapshot borrows at most one chunk index per memory segment: the vectors
 *   `chunk()` returned for that chunk index (every column) stay valid until `chunk()` is called on
 *   the same segment with another chunk index, or the snapshot is released. The write path keeps
 *   their bytes and charges them to itself meanwhile (`WritePathStats.borrowedChunkBytes`).
 * - **Retention until publication.** A frozen memtable stays resident, charged to the write path,
 *   until its flush publishes; that is flush debt, bounded by `FROZEN_MEMTABLE_CAP_BYTES` with
 *   backpressure on writers, never by readers.
 * - **Re-point at publication.** When the flush's publish resolves, the write path, in the same
 *   synchronous step and before anything else can publish or retire, takes one extent-space pin
 *   on the publishing generation for the readers it re-points, and re-points every table snapshot
 *   still reading that memtable to the published group holding the same rows at the same
 *   positions. Then the memtable is freed (except each reader's one borrowed chunk, until its
 *   borrow ends). A re-pointed segment keeps its index, `rowCount`, deletions and summaries;
 *   its `chunk()` decodes into the caller's `out` through the page cache, leases charged to
 *   `MemoryReadContext.budget` (legacy: `TableReadOptions.budget`), and may return a Promise. That pin is released when the last
 *   re-pointed reader of that publication is released.
 * So a slow reader never blocks a writer and never pins more than one chunk per memory segment.
 *
 * ## Pin lifetime and ownership
 * - The owner pins one snapshot per query (or read transaction / snapshot scope), passes it to
 *   the executor, and releases it after the execution settles, or when the client's Web Lock is
 *   released. `release` is idempotent and synchronous. A statement view belongs to its statement
 *   and is released by `Statement.end()` / `rollback()`, never by the executor.
 * - **Release** (on close, on cancellation, on error alike: a cancelled execution settles, then
 *   the owner releases) ends every borrow of every table snapshot taken from it, drops its
 *   references to memtables, releases its extent-space pin and its share of any re-point pin, and
 *   frees nothing a newer snapshot still uses. A `chunk()` or index call in flight at release
 *   rejects with `SnapshotReleasedError` and releases its lease; vectors borrowed from it must not
 *   be used after release (the executor's aborted pipeline never touches them again).
 * - After release every method throws `SnapshotReleasedError` (defined here; exec/fetch.ts uses
 *   it). Locators die with the pin.
 * - Closing the write path stops writers, not caller-owned read pins. Existing pins retain
 *   the native row account and resident storage until their release fence drains. No reader
 *   may keep using vectors after it releases its pin; a query closes its source recipe after
 *   native work settles, returning its chunk borrow before the pin itself is released.
 * - Memory: a pin costs O(1) owner heap; what it retains is the write path's, reported as debt
 *   (`WritePathStats`), and bounded as above. Buffers it hands out are immutable: never write to
 *   them.
 */
import type { TaskWork } from "../task.js";
import type { ColumnChunk, GroupRef, GroupRoot } from "../format/manifest.js";
import type { Layout } from "../types.js";
import type { ColumnStatistics } from "../types.js";
import type { VarlenBuilder } from "../vector/varlen.js";
import type { FlatVector, Selection, Vector } from "../vector/vector.js";
import type { CatalogView, ColumnDef } from "./catalog.js";
import type { IndexReader, MaybePromise } from "./key-index.js";
import type { ReaderMemo } from "./reader-memo.js";
import type { ByteBudget, SpaceReader } from "./space.js";
import type { PinSet } from "../memory/governor.js";

/** Largest LSN; LSNs are safe integers below the pending range. */
export const MAX_LSN = 2 ** 52 - 1;
/** Sequence numbers of the open write transaction's changes: `PENDING_BASE + statement`. */
export const PENDING_BASE = 2 ** 52;
/** Statements per transaction (pending sequence numbers stay safe integers). */
export const MAX_STATEMENTS = 2 ** 52 - 2;

/** Sequence number of a change made by statement `statement` (1, 2, …) of the open transaction. */
export function pendingSeq(statement: number): number {
  if (!(Number.isInteger(statement) && statement >= 1 && statement <= MAX_STATEMENTS))
    throw new RangeError("Statement ordinals run from 1");
  return PENDING_BASE + statement;
}

/** The bound of a read snapshot at `lsn` (sees committed changes with LSN ≤ lsn, nothing pending). */
export function readBound(lsn: number): number {
  if (!(Number.isInteger(lsn) && lsn >= 0 && lsn <= MAX_LSN)) throw new RangeError("Bad LSN");
  return lsn;
}

/** The bound of statement `statement`'s view: everything committed, earlier statements' changes. */
export function statementBound(statement: number): number {
  return pendingSeq(statement) - 1;
}

/** The visibility rule: a change with `seq` is visible under `bound`. */
export function isVisible(seq: number, bound: number): boolean {
  return seq <= bound;
}

/** A pinned immutable read view, with one phase-pin exception: Statement.readOwn().
 * Fully consume/spool that view before a further statement mutation. After mutation begins,
 * neither the pin nor cached table/index/segment/cursor handles may read data again. Keep it
 * alive only for TableWriteOptions.inputView locator resolution until writer work drains;
 * then release it. Statement end/rollback invalidates remaining phase pins. See the module
 * contract for ordinary immutable read and statement views. */
export interface Snapshot {
  /** The pinned root's sequence (diagnostics). */
  readonly rootSequence: number;
  readonly released: boolean;
  /** The visibility bound (see the module comment). */
  readonly bound: number;
  /**
   * The newest commit this view can observe: `bound` for a read snapshot, the transaction's base
   * LSN for a statement view. Under strict durability nothing derived from this view reaches a
   * client before `WritePath.durable(observedLsn)` resolves (write-path.ts "Delivery").
   */
  readonly observedLsn: number;
  /** The catalog this view reads (a statement view sees its transaction's own DDL). */
  readonly catalog: CatalogView;
  /** Verified, cached reads of this pin's blobs (group roots, directories, pages, bitmaps). */
  readonly pages: SpaceReader;
  /**
   * One table as this view sees it. Synchronous when its group directory is cached (always for a
   * warm point read); otherwise reads it once. Throws `UnknownTableError` for a table the catalog
   * lacks. Each call returns a new table snapshot (its own borrows and budget).
   */
  table(tableId: number, options: TableReadOptions): MaybePromise<TableSnapshot>;
  /** An index of `tableId` (the primary key, a unique or a secondary index), read in this view. */
  index(tableId: number, indexId: number): IndexReader;
  /** Idempotent. Not allowed on a statement view (its statement releases it). */
  release(): void;
  /**
   * Memory this view keeps from release while it is open: what a publication or drop left for
   * readers older than it (write/state.ts `ReaderRegistry.blockedBytes`) and what its state pin
   * keeps, whichever other views keep it too: none of it returns while this view stays open, so
   * a statement waiting while it holds this view keeps all of it.
   */
  blockedBytes?(): number;
  /**
   * The same memory by identity (`WaitingHoldings.pins`): the views of one write engine count
   * together, each held object once. Keeps nothing once the view's pin is released.
   */
  pinSet?(): PinSet;
}

export interface TableReadOptions {
  /** The query's grant: charged for the page leases of re-pointed memory segments' reads. */
  readonly budget: ByteBudget;
}

/** Query-owned admission recipe. Drain native reads, close it, then release the owner pin. */
export interface TableReadRecipe {
  readonly table: TableSnapshot;
  close(): void;
}

export interface TableReadRecipeOptions {
  readonly budget: ByteBudget;
  /** Only this locator's memory chunk needs publication-stable retention. Other
   * chunks keep their ordinary read contract; no payload escapes the recipe. */
  readonly locator?: number;
}

export interface TableSnapshot {
  readonly tableId: number;
  /** The schema version this view reads the table under. */
  readonly schemaVersion: number;
  /** The catalog definition this view reads the table under. */
  readonly columns: readonly ColumnDef[];
  /** Rows visible and not deleted in this view, exactly. */
  readonly liveRowCount: number;
  /** In row-id order; `segments[i].index === i` is the locator segment. */
  readonly segments: readonly Segment[];
  /** Export-only traversal: at most one temporary segment/root alive, released on advance/close.
   * Never materializes segments or pins metadata for the whole table. Missing means unsupported. */
  portableSegments?(work?: TaskWork): AsyncIterable<Segment>;
  /** Optional admission retry. Existing owner-charged storage may stay resident through
   * publication. It never changes visibility, and close releases the retention.
   * Multiple small native tails require a prepaid budget for recipe metadata. */
  prepareRead?(options?: TableReadRecipeOptions): TableReadRecipe | null;
  /**
   * What `prepareRead({ budget, locator })` allocates from its budget (its retained-column
   * references, close token, and the segment wrappers it builds), or null when the locator names no
   * unpublished memory chunk (a stored group): then it builds and retains nothing. Never builds
   * the segments itself.
   */
  readRecipeBytes?(locator: number): number | null;
  /**
   * What `prepareRead()` without options keeps while it lives, for a one-segment table: a
   * resident memtable's retained-column references (its physical columns, not the catalog's), or
   * a published one's replacement group reader. Not the runtime's bookkeeping of the installed
   * recipe (`RECIPE_INSTALL_BYTES`).
   */
  wholeRecipeBytes?(): number;
  /** How many segments `segments` lists, without building them (#82 round 3 review: deciding
   * on the one-segment strategy built every wrapper). */
  readonly segmentCount?: number;
  /** The segment at `index` alone, without building the others (#82 round 5 review, P2: sizing
   * and a stored point read built every wrapper through `segments`). */
  segmentAt?(index: number): Segment | undefined;
  /** How many of those segments are in memory with rows, without building them. */
  readonly residentSegmentCount?: number;
  /** Exact prepaid metadata bytes for `prepareRead({ budget })` over all resident memory segments. */
  residentRecipeBytes?(): number;
}

export type Segment = GroupSegment | MemorySegment;

/** One page (or memory chunk) of one column: its row range in the segment and its bounds. */
export interface PageSummary extends ColumnStatistics {
  readonly firstRow: number;
  readonly rowCount: number;
}

interface SegmentBase {
  /** Position of this segment in `TableSnapshot.segments` (the locator's segment number). */
  readonly index: number;
  /** Positions 0 … rowCount − 1 are the rows this view scans (≤ 65,536). */
  readonly rowCount: number;
  /** Positions not deleted in this view, exactly. */
  readonly liveRowCount: number;
  /**
   * The rows this view considers deleted, or null when none is. Synchronous for memory segments
   * and for groups whose bitmap is cached; otherwise reads the group's bitmap once. Immutable,
   * shared, charged to the cache (bitmaps) or the write path (memory deletions).
   */
  deletions(budget?: ByteBudget): MaybePromise<DeletionVector | null>;
  /**
   * Sound bounds of a column over the whole segment ("Scanning"), or null when unknown.
   * Groups: from the group root (`root()` must have resolved).
   */
  statistics(columnId: number): ColumnStatistics | null;
  /**
   * Bounds per page (groups: from the chunk's page directory, read once through the cache) or per
   * `MEMORY_CHUNK_ROWS` chunk (memory), in row order, covering 0 … rowCount − 1 without gaps. A
   * column the group predates is one summary of every row with `ColumnDef.missing`'s bounds.
   */
  pages(columnId: number): MaybePromise<readonly PageSummary[]>;
}

/** A durable/staged group, or an old memory snapshot's visible prefix of that group.
 * The group ref/statistics cover all stored rows; rowCount bounds the visible prefix. */
export interface GroupSegment extends SegmentBase {
  readonly kind: "group";
  readonly group: GroupRef;
  /** True for rows of the open transaction written as a group (visible to it alone). */
  readonly staged: boolean;
  /** The group root (decoded once, cached, checksum verified when read), its first read charged
   * to `budget` when given (a replay read's: write/engine.ts `#replayRead`). */
  root(budget?: ByteBudget): MaybePromise<GroupRoot>;
  /** End this scan step's metadata borrow after its chunk readers close. */
  releaseRoot?(): void;
  /**
   * The chunk of `columnId` for the format track's chunk reader, or null when the group predates
   * the column (ALTER TABLE ADD COLUMN): every row then has `ColumnDef.missing`. Requires `root()`
   * to have resolved.
   */
  chunk(columnId: number): ColumnChunk | null;
}

/** The caller's complete bounded read admission; every read uses these pages and signal. */
export interface MemoryReadContext {
  readonly budget: ByteBudget;
  readonly pages: SpaceReader;
  readonly signal: AbortSignal;
  /** A one-pass read (exec/table-scan.ts `directoryOnce`): it borrows cached metadata and admits
   * none of what it parses (page/reader.ts `ChunkReadOptions.once`). */
  readonly once?: boolean;
  /** A statement-owned memo of opened published readers for repeated point reads
   * (access/reader-memo.ts). `signal` must be the memo's own signal (`===`): a memo read builds
   * no per-read composite, so it cannot honour another one. */
  readonly readers?: ReaderMemo;
}

export interface MemoryReadRequest {
  readonly columns: readonly number[];
  readonly chunk: number;
  readonly startRow: number;
  readonly maxRows: number;
  /** Whole decoded output target across the selected columns. */
  readonly targetBytes: number;
}

/** No payload, lease, chunk borrow or charge escapes sizing in this immutable descriptor. */
export interface MemoryReadHint {
  readonly request: MemoryReadRequest;
  readonly rowCount: number;
  readonly outputBytes: number;
  /** Prepared capacities and stable layouts, in request column order; no value payload. */
  readonly outputs: readonly MemoryOutputNeed[];
  /** Query-owned reader state; an explicit retained input stays charged to its write owner. */
  readonly residentBytes: number;
  readonly scratchBytes: number;
  readonly ioBytes: number;
  readonly oversized: boolean;
  readonly token: object;
}

/** One-row sizing of a run of rows (`MemorySegment.readSummary`). */
export interface MemorySummaryRequest {
  readonly columns: readonly number[];
  /** The first chunk of the run. */
  readonly chunk: number;
  /** Rows the caller sizes, from the chunk's first row on; they may span later chunks. */
  readonly rows: number;
}

/**
 * Upper bounds on what one-row `readHint`s over a run of rows would report, without visiting a
 * row. Read from the memtable's sizing summaries (write/memtable.ts `valueSummary`).
 */
export interface MemoryReadSummary {
  /** At least the largest one-row `outputBytes` of the run. */
  readonly rowBytes: number;
  /** At least the sum of the one-row `outputBytes` of the sized rows. */
  readonly totalBytes: number;
  /** At least every reader term of a one-row hint of the run. */
  readonly residentBytes: number;
  readonly scratchBytes: number;
  readonly ioBytes: number;
}

export interface MemoryChunkStep {
  readonly hint: MemoryReadHint;
  readonly context: MemoryReadContext;
}

/** A prepared output layout. Stronger integer tiers/more lanes are also acceptable. */
export interface MemoryOutputLayout {
  readonly layout: Layout;
  readonly validity: boolean;
  readonly integer: "safe" | "int64" | "int128" | null;
  readonly scales: boolean;
  readonly scale: number | null;
  readonly specials: boolean;
}

/** A row that was NOT written: re-prepare all buffers, then resume at `row`. No value payload. */
export interface MemoryOutputNeed {
  readonly columnId: number;
  readonly row: number;
  /** Capacities for the already written prefix plus this row. */
  readonly rows: number;
  readonly varlenBytes: number;
  readonly bytes: number;
  readonly shape: MemoryOutputLayout;
}

/** Portable exporter borrow: resident chunk or immutable published storage, never both. */
export type PortableChunk =
  | { readonly kind: "resident"; readonly vector: Vector; readonly firstRow: number }
  | { readonly kind: "stored"; readonly chunk: ColumnChunk; readonly firstRow: number };

/** Rows in memory, stored as immutable chunks of `MEMORY_CHUNK_ROWS` rows. */
export interface MemorySegment extends SegmentBase {
  readonly kind: "memory";
  /** Internal snapshot exporter: same borrow lifetime as chunk(), without decoding large values.
   * Missing on alternate readers means unsupported; it must never fall back to an empty chunk. */
  portableChunk?(columnId: number, chunk: number): MaybePromise<PortableChunk>;
  /**
   * Sizes a common logical prefix before allocation. Bounds remain sufficient after publication;
   * identical requests keep their prefix and may only shrink byte bounds. No sizing borrow.
   */
  readHint(request: MemoryReadRequest, context: MemoryReadContext): MaybePromise<MemoryReadHint>;
  /**
   * One-row sizing of a run of rows in one step: bounds at least as large as the one-row
   * `readHint`s of its rows would give, or null when this segment cannot summarize (callers then
   * size row by row). Optional: alternate readers size row by row.
   */
  readSummary?(
    request: MemorySummaryRequest,
    context: MemoryReadContext,
  ): MaybePromise<MemoryReadSummary | null>;
  /**
   * One row in one step: the `readHint` of `request` (`maxRows` 1), then `prepare` with its
   * output needs (the caller allocates and charges the outputs, as for `chunk`'s bounded path),
   * then the bounded `chunk` of each requested column into them, under one read context. Returns
   * the columns' results in request order, or null when the row is gone (the hint's `rowCount`
   * is 0). Optional: callers otherwise call `readHint` and `chunk` themselves.
   */
  readRow?(
    request: MemoryReadRequest,
    context: MemoryReadContext,
    prepare: (needs: readonly MemoryOutputNeed[]) => readonly ChunkOutput[],
  ): MaybePromise<readonly ChunkResult[] | null>;
  /**
   * Rows of chunk `chunk` (rows `chunk × MEMORY_CHUNK_ROWS …`, at most `rowCount`) of `columnId`,
   * in its exact physical type, from chunk-relative row `startRow` (default 0) on.
   * - **Resident** (the normal case): a borrowed, immutable flat or dictionary vector of the whole
   *   chunk, synchronously: `firstRow` 0, `complete` true, `out` unused (see "Borrow" for how long
   *   it stays valid). It covers `startRow` like any result; the caller offsets by `firstRow`.
   * - **Re-pointed:** decodes rows `startRow …` into `out` (slot k = chunk row `startRow + k`),
   *   and may return a Promise. If `out.varlen` answers `full` (the batch reached its byte target)
   *   or `denied` (its grant refused), it stops: `firstRow` = `startRow`, slots `0 … rowCount − 1`
   *   are complete, `complete` false and `reason` says why. The caller emits (or, for `denied`,
   *   borrows a progress loan), resets the builder, and calls again with
   *   `startRow = resumeRow(result)`. `full` always carries at least one row (a builder admits one
   *   oversized value into an empty batch), so resuming always progresses.
   * `startRow` outside `0 … chunk length − 1` is a `RangeError`.
   */
  chunk(
    columnId: number,
    chunk: number,
    out: ChunkOutput,
    startRow?: number,
    /**
     * Bounded path: fills ONLY caller-owned, precharged buffers over the hinted prefix. Never
     * replaces output buffers. A first null, unsafe int64, wide decimal or full varlen arena
     * stops before the row with reason "need" and its required layout and exact byte capacity.
     * The caller re-prepares/resumes; a whole-cap refusal belongs to its admission, not B3.
     * Calls without step retain the legacy borrowing/decoding behavior described above.
     */
    step?: MemoryChunkStep,
  ): MaybePromise<ChunkResult>;
}

/**
 * Caller-owned and caller-charged output buffers, including validity, all integer tiers,
 * scales/specials, varlen bytes/offsets and codes. A bounded call fills without replacing them;
 * its capacity need only cover the hinted prefix. Stronger decimal `bigint[]` destinations
 * also reserve their array header/pointers and per-slot BigInt capacity before the call
 * (up to 32 bytes per stored int128 coefficient). Hint outputBytes describes the advertised
 * native tier; choosing a stronger destination can require more caller-owned capacity.
 * `varlen` is used only by legacy calls.
 */
export interface ChunkOutput {
  readonly flat: FlatVector;
  readonly codes: Int32Array;
  readonly varlen: VarlenBuilder | null;
}

/** What `MemorySegment.chunk` produced: chunk rows `firstRow … firstRow + rowCount − 1`. */
export interface ChunkResult {
  /** Slot k holds chunk row `firstRow + k`. */
  readonly vector: Vector;
  readonly firstRow: number;
  readonly rowCount: number;
  /** True when the vector reaches the chunk's last row. */
  readonly complete: boolean;
  /** Why an incomplete result stopped; null when complete. */
  readonly reason: "full" | "denied" | "need" | null;
  /** Present exactly when reason is "need"; the next row has not been written. */
  readonly need?: MemoryOutputNeed;
}

/** The `startRow` to resume an incomplete chunk read from, or null when it is complete. */
export function resumeRow(result: ChunkResult): number | null {
  return result.complete ? null : result.firstRow + result.rowCount;
}

/** Memory segments store rows in chunks of this many rows (= `BATCH_ROWS`). */
export const MEMORY_CHUNK_ROWS = 2048;

/** Frozen memtable bytes awaiting their flush's publication before writers wait (two memtables). */
export const FROZEN_MEMTABLE_CAP_BYTES = 2 * 8 * 1024 * 1024;

/** The deleted positions of one segment, as one view sees them. Immutable; synchronous. */
export interface DeletionVector {
  readonly deletedCount: number;
  isDeleted(position: number): boolean;
  /**
   * Writes into `out` the rows of the batch covering positions `[from, from + length)` that are
   * live: batch row k is position `from + k`. Only rows of `input` (or every row when null) are
   * considered; `out.rows` must hold `length` entries. `out` may be `input` (filters in place).
   */
  liveRows(from: number, length: number, input: Selection | null, out: Selection): void;
}

export class UnknownTableError extends Error {
  readonly code = "MINNOW_UNKNOWN_TABLE";
  constructor(readonly tableId: number) {
    super(`Table ${String(tableId)} is not in this snapshot's catalog`);
    this.name = "UnknownTableError";
  }
}

/** Thrown by every method of a released snapshot, and by fetches through it (exec/fetch.ts). */
export class SnapshotReleasedError extends Error {
  readonly code = "MINNOW_SNAPSHOT_RELEASED";
  constructor() {
    super("The snapshot these locators belong to has been released");
    this.name = "SnapshotReleasedError";
  }
}

/**
 * What a whole-table recipe of a one-segment resident table keeps while it lives (`prepareRead()`
 * without options): its retained-column references, close callbacks, the recipe and its snapshot
 * borrow entry. Measured with V8 over 4,096 live recipes (#82 round 5 review): about 804 B for two
 * physical columns, 1,044 B for 32 and 1,812 B for 128, 788 B plus 8 B a column. The columns are
 * the memtable's physical ones, which a catalog-only ALTER leaves as they were (#82 round 6
 * review, P2: 126 columns dropped left 128 retained and a price of two).
 */
export function wholeRecipeBytes(columns: number): number {
  return 660 + 8 * columns;
}

/**
 * What a whole recipe over a published memtable keeps: the replacement group, its `GroupRead`,
 * the replacement map, closures and the segment facade (#82 round 6 review, P2: about 3,107 B at
 * any column count, charged 804 B). Measured with V8 over 1,024 installed recipes:
 * `whole-recipe-bytes.test.ts`.
 */
export const PUBLISHED_RECIPE_BYTES = 3120;

/**
 * What a query's runtime keeps for each installed source recipe beside the recipe itself: its
 * grant, the grant's meter, the close wrapper and the runtime's map and set entries (#82 round 6
 * review, P2: 1,988 B installed for a two-column recipe charged 804 B). Measured with V8 over
 * 1,024 installed recipes: about 1,216 B at any column count, but a round may keep more (#82
 * round 9 review, P2: two columns charged 2,068 B kept up to 2,117 B on Node 22 and 2,159 B on
 * Node 26, over 32 rounds each). Charged so the whole two-column recipe is 2,180 B, above both;
 * its lowest highest round of eight was 2,003 B, which `whole-recipe-bytes.test.ts` holds within
 * 10%.
 */
export const RECIPE_INSTALL_BYTES = 1376;

/**
 * What a query's runtime keeps beside `RECIPE_INSTALL_BYTES` for its first source recipe: the
 * first entries of its grant list, recipe map and grant set allocate their backing stores. #82
 * round 7 review (an earlier reviewer's probe): one whole recipe per runtime kept 2,195-2,322 B for
 * 2,036 B charged (published, 4,369-4,391 B for 4,352 B); `RECIPE_INSTALL_BYTES` was measured with
 * 1,024 recipes sharing one runtime. Round 8 review (P3): charged 2,324 B, one kept 2,209-2,325 B
 * over 8 rounds (median 2,211), so 64 B more covers the highest round with a margin. Measured:
 * `testing/whole-recipe-bytes.test.ts`.
 */
export const RECIPE_RUNTIME_BYTES = 448;
