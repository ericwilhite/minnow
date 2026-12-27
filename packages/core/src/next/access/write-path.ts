import { MinnowError } from "../../minnow-error.js";
import type { StatementHoldings } from "../memory/governor.js";
import type { ChangeFeed } from "./changes.js";
/**
 * The write path as the owner composes it: transactions, group commit, durability and delivery,
 * sequences, backpressure, memory, startup (consumed by the owner, which maps client requests
 * onto it, and the executor, which runs statements in it).
 *
 * ## One writer at a time
 * `begin()` hands out the writer slot in FIFO order (today's "turns"). A transaction holds it
 * until `commit()` resolves or `rollback()`; nothing else commits meanwhile, so a transaction
 * never meets a write conflict and its reads need no validation. Readers never take the slot.
 * DDL takes it too. Maintenance (memtable flushes, merges) runs beside it and publishes by root
 * swap; it never changes what any view sees. Sequence block frames do not take it either.
 *
 * ## Commit: the irreversible boundary
 * The `commit()` call is the boundary. Before it, the owner may cancel (it calls `rollback()`);
 * `commit` takes no signal, and once called the transaction commits unless the write path fails,
 * in which case its outcome is unknown until reopen (the client retries; the ledger answers).
 * `commit(request)`:
 * 1. encodes the transaction's ordered effects (catalog changes, row changes per table and schema
 *    version, the request) as log frames of at most `MAX_FRAME_BYTES` (1 MiB) each, multipart
 *    when bigger (format/log-frame.ts);
 * 2. a **large transaction** (pending rows past the memtable bounds, already written as staged
 *    groups with their index runs: snapshot.ts "Segments") first publishes a root that stages
 *    those groups and runs under the transaction's id (`TableRoot.staged`), and its frame carries
 *    a `publishedRows` effect naming that root and the indexes it built runs for, instead of the
 *    rows (format/replay.ts "Large transactions"); the frame is still the commit point.
 *    What stages (memtable.ts "Staged"): a frozen memtable of the open transaction's rows alone,
 *    in a table whose catalog entry the transaction did not change, once a root can carry the
 *    table, and only after every earlier memtable of its rows is staged (the commit's effects
 *    stay in row-id order). It stages at the next admission boundary, including between chunks
 *    of one oversized input call. Its own index
 *    puts become the staged runs; other entries (tombstones of older rows) stay resident. A
 *    rollback truncates; at commit the staging is made exact first (emptied memtables dropped,
 *    truncated tails deleted and filtered from their runs), and the commit's live tail freezes so
 *    the next flush folds the staged groups into the table. No flush ever takes a memtable
 *    holding uncommitted rows (C1's forced tail freeze included).
 *    **Limit (quadratic metadata, follow-up):** each stage publication rewrites the staging's
 *    whole directory and its root lists every staged run again (`TableRoot.staged` names one
 *    directory blob, so true append-only needs a format change). Over a transaction that stages
 *    G groups that is G(G+1)/2 directory entries (about 30 B each) and the same number of run
 *    references per index in roots (about 46 B each). Measured: 1M narrow rows at 65,536-row
 *    memtables stage 15 groups: 120 entries, about 3.6 KB of directories and 5.5 KB of root per
 *    index over the whole load; 100M rows stage 1,526 groups: 1.17M entries, about 35 MB of
 *    directories and 54 MB of roots per index (a few percent of the rows' bytes). Follow-up:
 *    a chained staged directory (append a page per stage) and run lists held by reference;
 * 3. appends the frames, makes the transaction's changes committed in memory (restamping its
 *    pending seqs to its LSN), and releases the writer slot. `commit` resolves here;
 * 4. the frames become durable with the next log flush: if none is running one starts at once;
 *    commits appended while one runs share the next (one flush per group). That flush also writes
 *    the header slot acknowledging the previous group. The idle acknowledgement targets
 *    100 ms from the last append (commit) when idle, or up to 200 ms when an active write
 *    transaction is already in flight so its commit flush can piggyback the acknowledgement. Its
 *    45 ms timer budget includes the initial flush:
 *    if that flush consumes the budget, the idle timer is armed immediately when it completes.
 *    The target assumes the initial flush, timer dispatch and acknowledging I/O fit the deadline;
 *    slow storage or a suspended worker can exceed it. Continuous execution can delay timers
 *    about 50 ms plus one slice, so the timer leaves that allowance instead of waiting 100 ms.
 *    While commits continue each group's flush acknowledges the previous group. `receipt.durable`
 *    resolves after the commit's own flush, before the idle acknowledgement.
 * **No-effect transactions** (nothing written, or everything rolled back) write no frame:
 * `receipt.wrote` is false, `lsn` is the base LSN. The owner then settles the request without an
 * outcome (format/ledger.ts `settle`); a retry runs again, which is correct for a no-op.
 * `receipt.durable` resolves once the base LSN is stored: under strict durability "nothing to do"
 * is an answer about commits that may not be yet.
 *
 * Reads of published or staged chunks, including recovered lazy groups, load pages and then
 * their out-of-line values before decoding (page/large-value.ts). The fold reuses group metadata;
 * index-run merges read keys and row ids, without decoding row chunks.
 *
 * Standalone recovery schedules the staging fold in a later task so open can return first.
 * The real owner composition additionally defers initial flush/merge/recycle work until its
 * ready message is acknowledged, then resumes it through the concrete write-path lifecycle.
 * No group-root read is needed for recovery itself.
 *
 * Retirement of unclaimed staging runs in task slices, checks close and the open signal,
 * and deduplicates extent identities in a set. It runs at the first publication after open.
 * Its conservative task-start bound is retained across tables and publications, advancing only
 * after a real task yield.
 *
 * Closing cancels in-flight staging at write boundaries and waits for its writer to settle
 * before rolling back or releasing the memtables and grants it uses.
 *
 * ## Ledger
 * The owner admits every request (`ledger.admit`), records failures and the session-scoped
 * `statement` outcomes of statements inside an open transaction, and settles requests that changed
 * nothing. Standalone queries, `SELECT nextval(…)` included, are at-least-once. The write path records **committed** outcomes (`ledger.record`, with the frame's LSN
 * and counts): under strict durability when `receipt.durable` resolves, under relaxed when
 * `commit` resolves. Replay re-records the outcomes of frames past the root's `globalLsn`.
 *
 * ## Durability and visibility
 * - `appliedLsn`: the last committed transaction in memory. `durableLsn`: the last one whose
 *   frames are flushed. `durableLsn ≤ appliedLsn`.
 * - **Strict** (default): the owner acknowledges a commit after `receipt.durable`. A read snapshot
 *   (`pin`) sees exactly the durable commits, so no reader observes a commit a crash could lose.
 *   A write transaction reads at `appliedLsn` (to serialize after the previous writer).
 * - **Relaxed:** the owner acknowledges after `commit` resolves; `pin` sees `appliedLsn`. A crash
 *   can lose the newest acknowledged commits (never reorder them).
 * - `pin({ atLeastLsn })` raises a read snapshot's bound to the last commit a client's answers
 *   rested on, so a client never sees less than before: its own commits, and those its writes met.
 *
 * ## Delivery (the rule the owner and executor follow)
 * Under strict durability, nothing derived from a view (rows, RETURNING, counts, sequence values)
 * reaches a client before every commit the view observed and every sequence block it drew from
 * is durable: await `durable(lsn)` for `view.observedLsn` and for the largest LSN `sequences`
 * returned. Both are ordinary group flushes that never wait on an open transaction, so a
 * statement inside an explicit transaction waits at most one flush, never for COMMIT. `durable`
 * returns null when nothing is pending: the common case costs no await. RETURNING of DML is
 * additionally held by the executor until the owner acknowledges the commit.
 *
 * ## Failure
 * If a log flush or append, or a publish, fails (`OwnershipLostError`, I/O, the space's
 * `SpaceFailedError`), the affected commits reject `durable` with `WritePathFailedError`, and so
 * does every later call: later transactions may already depend on the lost group in memory, so
 * the only recovery is to close and reopen. The write path never pretends a failed group happened.
 *
 * ## Full storage
 * The browser refusing space (`StoreQuotaError` from the store) is not such a failure: its outcome
 * is known. The first refusal, whatever work met it (a commit's log bytes, a flush, a merge, a log
 * recycle, a scratch page), **freezes** the path for good:
 * - Nothing is written, published or freed any more. What is stored is what a crash at that moment
 *   leaves, so recovery needs nothing it does not already handle.
 * - Reads go on: `pin`, the snapshots already pinned, `checkIntegrity` (without the audit of free
 *   space, which needs scratch pages of its own). A strict pin stays at `durableLsn`: refused
 *   commits are above it in memory and no reader ever sees them.
 * - Every call that writes is refused with the `StoreQuotaError`: `begin`, open transactions, and
 *   commits not yet durable. Those last are refused only once the log was cut back to its durable
 *   end, so nothing refused can come back at a reopen. If that cut fails, the outcome is unknown
 *   and the path fails as above (`WritePathFailedError`).
 * - Relaxed commits acknowledged before the refusal stay visible and are kept in memory until they
 *   can be stored (`probeStorage`, or a last try at close).
 * - The path keeps only the memory that this and its readers need, and registers it with the
 *   governor (`registerPermanent`), so nothing waits for memory it will not give back.
 * The path cannot be thawed: rows of refused commits are mixed into its memory. `probeStorage`
 * says when a reopen will be able to write again, and the owner reopens then.
 *
 * ## Backpressure (no dials)
 * `begin()` and statement calls wait, never fail, while debt is over its bound: log bytes not yet
 * recyclable (every table and the global state must be checkpointed past the log's end before the
 * log is recycled, so a cold table with memtable rows is flushed for that), memtable bytes,
 * frozen memtables awaiting flush, level-0 index runs and overlapping groups, and garbage (dead
 * rows; space held for the next publish or an old pin: `Space.stats.waitingBytes`).
 * Maintenance runs only while debt exists, yields to foreground work between batches, and stops
 * when within bounds.
 *
 * ## Log recycling
 * The log is reset (`StoreSession.resetLog`, new salt) only after the publish of the root that
 * covers it has **resolved**: that root checkpoints global state and every table through the old
 * log's last LSN and names the new incarnation (format/manifest.ts). Until it resolves, the old
 * log is what recovery replays.
 *
 * ## Idle maintenance
 * The extent space reuses retired space only after the *next* publish, so a quiet database could strand garbage.
 * When the database is idle (no transaction, no commit for the idle-flush interval, no maintenance
 * due) and `Space.stats.awaitingPublishBytes > max(16 MiB, 5% of stats.dataBytes)`, the write
 * path publishes one no-change root (same content, next sequence, nothing retired) so the waiting
 * space becomes reusable. The space never publishes on its own. Then it is quiet again: no timers
 * until the next commit (zero wakeups when idle). Space an older pin still holds is not counted:
 * no publish frees it, and it is reclaimed when the pin goes.
 *
 * ## Memory
 * Copied input is borrowed only for the synchronous column append. Source scratch must release
 * that reference on success and failure; charged chunks and their retained views own copies,
 * not an uncharged reference to a producer's prior batch (vector/vector.ts ownership rule 1).
 * - Memtables and retained index deltas/ranges use the write-path grant (memory/governor.ts).
 *   Run-encoding traversal workspaces use the retrying metadata budget. Their order/chain
 *   capacities include old/new growth overlap and stay charged through the last use, including
 *   task suspension. Releasing a delta defers its source-array refund until traversals settle.
 *   Commit codec/log buffers and bounded codec workspaces use a separate admitted grant. Resident
 *   directories, roots, fences and Bloom filters use its separate metadata grant. Every byte is
 *   charged before allocation. Freeing buffers returns allocations to a grant; unused growth
 *   reservations yield to governor reclaim requests, retaining the working minimum and every
 *   allocated or loan-backed byte. This lets a bounded merge admission progress beside a writer.
 * - The write owner atomically admits native row/I/O, commit, metadata and merge accounts before
 *   starting. Metadata headroom follows the current schema/root, not the format-wide maximum;
 *   it grows before larger work. One merge's credit stays admitted between steps. Idle row
 *   estimates can transfer directly into metadata or an active merge without rejoining global
 *   admission; native storage takeovers keep each account's allocated count exact.
 * - Directory construction, run-reader opens, root/statistics charges and synchronous state
 *   pins use the prepaid metadata account. An asynchronous owner unwinds provisional work
 *   before waiting for additional headroom, with close/abort cancellation. A protected reader's
 *   admitted minimum cannot be the source of a write step's progress. Temporary pressure never
 *   poisons the writer; only an individual allocation larger than the whole cap reports
 *   MetadataAllocationTooLargeError. Row admission separately freezes committed memtables
 *   and waits for their flush at a writer boundary.
 *   Oversized insert calls admit at most one memory chunk (2,048 rows) at a time, allowing
 *   eligible pending chunks to stage within the call while preserving statement atomicity.
 * - The write path charges log frame/join buffers until `StoreSession.appendLog()` resolves.
 *   Storage owns and charges any copies it retains after that point. In particular, IndexedDB's
 *   queued copies (currently up to a 4 MiB batch) require storage-side accounting/backpressure;
 *   they are not part of the write path's encoding-buffer charge.
 * - Frozen memtables awaiting their flush's publication are charged to the write path,
 *   non-spillable, up to `FROZEN_MEMTABLE_CAP_BYTES` (writers wait past it). Once the flush
 *   publishes, readers still on that memtable are re-pointed to the published group and the
 *   memtable is freed; each reader keeps at most one borrowed chunk per memory segment, charged to
 *   the write path until the borrow ends (snapshot.ts). No pin holds unbounded memory
 *   and none blocks a writer.
 * - Durable bytes are read through the extent space's verified cache only (`Space`), with leases bounded per
 *   call. Target: ≤ 4 B of resident heap per keyed row (fences + Bloom ≈ 1.4 B/row; the rest is
 *   bounded by the memtable thresholds, ~64k rows or ~8 MB per table).
 *
 * ## Startup order (storage/contract.ts and format/manifest.ts)
 * 1. acquire the fence (storage/fence.ts); 2. open the store session; 3. open the extent space
 * (it walks the two roots it keeps, current and previous, and builds the free map: the write path
 * keeps no free-space map of its own); 4. `openWritePath` performs the **single** log scan
 * (format/log-frame.ts `scanLogIncremental`, under its admitted `RECOVERY_SCAN_BYTES`, validated
 * against the durable root), truncates the log to `validEnd`, and replays the same scan into
 * memtables, catalog, sequences and the ledger (format/replay.ts rules, `publishedRows` staging
 * included: one frame plus the memtables it rebuilds in memory, flushing through the space when
 * they fill); it drops staging no frame claimed (rows and index runs together, retired at its first
 * publish) and admits its grant; 5. the owner sweeps the spill space (`SpillService.sweep`);
 * 6. ready.
 */
import type { MaybePromise } from "./key-index.js";
import type { KeyChanges } from "./key-changes.js";
import type { CommitFrameBody } from "../format/log-frame.js";
import type { RequestLedger } from "../format/ledger.js";
import type { HolderChain, LentHoldings, MemoryGovernor } from "../memory/governor.js";
import type { StoreSession } from "../storage/contract.js";
import type { StoreQuotaError } from "../storage-errors.js";
import type { StatValue } from "../types.js";
import type { Int64Values } from "../vector/vector.js";
import type { CatalogView } from "./catalog.js";
import type { Statement, StatementOptions } from "./modify.js";
import type { KeyForwards } from "./key-forwards.js";
import type { Snapshot } from "./snapshot.js";
import type { ExtentList } from "../storage/extent-list.js";
import type { ExtentRef } from "../storage/extents.js";
import type { Space, SpaceWriter } from "./space.js";

export type Durability = "strict" | "relaxed";

/** The request a commit answers (exactly-once: format/ledger.ts). */
export type CommitRequest = NonNullable<CommitFrameBody["request"]>;

export interface PinOptions {
  /** Diagnostic label (client and query), reported with old pins in `stats()`. */
  readonly label?: string;
  /** Raise the bound to at least this LSN (≤ `appliedLsn`): the last commit a client saw. */
  readonly atLeastLsn?: number;
}

export interface BeginOptions {
  readonly label?: string;
  /** Cancels the wait for the writer slot or for backpressure (rejects with its reason). */
  readonly signal?: AbortSignal;
  /**
   * The caller keeps credit while it waits for the turn (a transaction's read pin, ROLLBACK TO
   * restoring a read-write transaction): it does not wait at the governor's turnstile, which
   * waits for requests that may need that credit.
   */
  readonly holdsCredit?: boolean;
}

export interface WritePath {
  /** Native committed effects; optional only for legacy test doubles. */
  readonly changes?: ChangeFeed;
  /** Rekeys and merges with a stored forward; absent on test doubles without them. */
  readonly keyChanges: KeyChanges;
  /** Durable database incarnation. Ordinary owner changes/checkpoints preserve it. */
  readonly databaseId: bigint;
  /** Owner installs renderer2; missing capability makes writes invalidate, never reinterpret cells. */
  installFtsRenderer?(renderer: import("./fts-write.js").FtsWriteRenderer): void;
  readonly durability: Durability;
  /** The owner registers a permanent grant it keeps beside the write path (scratch control),
   * so write growth's complete minimum includes it. Returns the unregistration. */
  retainOwnerHoldings(bytes: () => number): () => void;
  /** The write owner's holdings by its one figure (`LentHoldings`): what a session keeps while
   * its transaction holds the turn, and what owner work waiting beside the open path (native
   * boot's scratch control) keeps. */
  writerHoldings(): LentHoldings;
  /** True when the write path holds idle forecasts or committed unflushed memtables that can be
   * reclaimed once the writer slot is free. */
  hasReclaimableIdleState?(): boolean;
  /** True while a flush or a merge runs: it returns the memory it holds without anyone's help. */
  maintenanceRunning?(): boolean;
  /** Retires idle forecasts and flushes committed memtables while the writer slot is free (or held
   * by a clean transaction with zero uncommitted writes) so a rolled-back statement can retry once
   * on a clean cap. */
  reclaimIdleForRetry?(signal?: AbortSignal, cleanTx?: WriteTransaction): Promise<boolean>;
  /**
   * Flushes the live memtables that hold only committed rows, when they hold much of the cap.
   * Called between two statements of an open transaction: the rows it writes next would share
   * those memtables, which then stay in memory, committed rows and all, until it ends.
   */
  flushCommittedRows?(signal: AbortSignal): Promise<void>;
  readonly appliedLsn: number;
  readonly durableLsn: number;
  /** The latest committed catalog; under strict durability, the latest stored one. */
  readonly catalog: CatalogView;
  /** The catalog of `pin({ atLeastLsn })`: a statement is planned against what it will read. */
  catalogFor(atLeastLsn: number): CatalogView;
  /** See "Ledger": the owner admits, records failures and settles; the write path records commits. */
  readonly ledger: RequestLedger;
  /** Sequences, for every caller (inside a transaction or not: they are not transactional). */
  readonly sequences: SequenceAccess;
  /** Null while healthy; the `WritePathFailedError` once failed. */
  readonly failure: Error | null;
  /** The refusal every writer gets once storage is full (see "Full storage"); null before. */
  readonly storageFull?: StoreQuotaError | null;
  /** `storageFull`, while relaxed commits it acknowledged are not stored (see "Full storage"). */
  readonly unsavedCommits?: StoreQuotaError | null;
  /** Calls `listener` once, when storage becomes full (at once if it already is). */
  onStorageFull?(listener: (refusal: StoreQuotaError) => void): void;
  /** Resolves when the browser has room again and a reopen can go on writing; else rejects. */
  probeStorage?(): Promise<void>;

  /** A read snapshot (synchronous, O(1)). The caller releases it. */
  pin(options?: PinOptions): Snapshot;
  /**
   * The forwards stored at a snapshot of this write path; null when there are none, or this owner
   * follows none (`keyForwardRetentionMs` 0).
   */
  keyForwards(snapshot: Snapshot): KeyForwards | null;
  /** Whether it follows old keys at all (`keyForwardRetentionMs` above 0). */
  readonly followsKeys: boolean;
  /** Whether a snapshot may have some: false in a database that never changed a key. */
  readonly hasKeyForwards: boolean;
  /** Waits for the writer slot (FIFO) and for backpressure. */
  begin(options?: BeginOptions): Promise<WriteTransaction>;
  /** Resolves when every frame with LSN ≤ `lsn` is durable; null if that is already so. */
  durable(lsn: number): Promise<void> | null;
  /**
   * Starts a log flush now if anything is unflushed (the owner calls it on `hidden` / `pagehide`);
   * resolves when what was appended before the call is durable.
   */
  flush(): Promise<void>;
  stats(): WritePathStats;
  /**
   * Verifies storage, catalog/index validity, and (by default) logical agreement between live
   * table rows and valid indexes using O(N) bounded, governor-charged streaming reads. Returns a
   * structured report without mutating durable state. Resource/admission refusals and aborts are
   * rethrown rather than reported as corruption.
   */
  checkIntegrity?(options?: CheckIntegrityOptions): Promise<IntegrityReport>;
  /**
   * Rebuilds standalone secondary indexes in one atomic DDL write transaction (drop + recreate
   * with fresh id and bounded backfill), clearing `index.invalid` when all rows satisfy key
   * limits. Primary-key, unique-constraint, and FK-support indexes are refused with SQLSTATE
   * `2BP01`. Like `CREATE INDEX`, concurrent statements on other connections may observe
   * `PlanStaleError`, and calling inside an active transaction on the same connection waits behind
   * that transaction.
   */
  reindex?(options?: ReindexOptions): Promise<ReindexReport>;
  /**
   * Drops dead row groups, compacts sparse/fragmented groups into dense groups, refreshes table
   * planning statistics, merges index runs, and relocates tail extents into lower free space so
   * backing files (e.g. OPFS `data`) can physically shrink back toward live data size.
   */
  compact?(options?: CompactOptions): Promise<CompactReport>;
  /**
   * The planning summary of a committed table, synchronously, or null for a table
   * the committed catalog lacks. Maintained at flush (from the chunks' exact statistics) plus the
   * memtables' row counts; lowering's `PlanningStatistics` reads it (lower/statistics.ts).
   */
  statistics(tableId: number): TableSummary | null;
  /**
   * Flushes, writes the final header, and releases writer-owned pins and buffers. Rejects open
   * transactions (rolled back) and pending begins with `WritePathClosedError`. Idempotent.
   * Existing read snapshots remain caller-owned: their resident rows and native row account
   * stay charged until those callers release the last pin after execution settles. Close
   * transfers that lifetime without copying or waiting on the readers themselves. Rejects, once
   * all is released, when it loses relaxed commits: full storage or a failed log never took them.
   */
  close(): Promise<void>;
}

export interface WriteTransaction {
  /** The LSN this transaction's statements read from (`appliedLsn` at begin). */
  readonly baseLsn: number;
  /** The writer's holder chain: growth inside this transaction while it holds credit it cannot
   * release is holder growth from it (GOVERNOR-WAIT-POLICY point 6, checked by the governor). */
  readonly holderChain: HolderChain;
  /** Committed catalog plus this transaction's DDL. */
  readonly catalog: CatalogView;
  /** True when this transaction has recorded zero uncommitted writes/DDL so far. */
  readonly isClean?: boolean;
  /** Sequence access bound to this transaction (sees this transaction's uncommitted RESTART IDENTITY resets). */
  readonly sequences?: SequenceAccess;
  readonly state: "open" | "committing" | "committed" | "rolledBack" | "failed";
  /** Starts the next statement. One statement at a time: the previous one must have ended. */
  statement(options: StatementOptions): Statement;
  /** A rollback point after every ended statement so far. */
  savepoint(): Savepoint;
  /** Undoes statements after `savepoint` (it stays usable); later savepoints are discarded. */
  rollbackTo(savepoint: Savepoint): void;
  /** Cooperative sliced savepoint rollback so large undos do not stall the event loop. */
  rollbackToAsync?(savepoint: Savepoint): Promise<void>;
  /** Forgets `savepoint` and every later one. */
  release(savepoint: Savepoint): void;
  /**
   * The irreversible boundary ("Commit"). `TransactionStateError` (nothing committed) if a
   * statement is open or the transaction is not open.
   */
  commit(request: CommitRequest | null, holdings?: () => StatementHoldings): Promise<CommitReceipt>;
  /** Undoes everything and frees the writer slot. Idempotent; a no-op after commit. */
  rollback(): void;
  /** Cooperative sliced transaction rollback; safe alongside a concurrent sync `rollback()`. */
  rollbackAsync?(): Promise<void>;
}

export interface Savepoint {
  readonly statement: number;
}

export interface CommitReceipt {
  /** False for a no-effect transaction: no frame, nothing recorded (the owner settles). */
  readonly wrote: boolean;
  /** The commit's LSN, or the base LSN when nothing was written. */
  readonly lsn: number;
  /**
   * Resolves when the commit, or with nothing written the base LSN, is durable. Rejects when a close
   * lost it, also when first asked after that close.
   */
  readonly durable: Promise<void>;
}

/**
 * Sequences, PostgreSQL's CACHE semantics: not transactional, gaps allowed, never
 * handed out twice. Values come from in-memory blocks. A block is reserved by a **standalone
 * sequence frame** (a one-effect transaction of its own: format/log-frame.ts `sequence`), appended
 * between other frames, independent of any open transaction (it does not take the writer slot and
 * a rollback does not return it), and made durable by the ordinary group flush. Block sizes adapt:
 * the first block of a sequence holds 1 value; a block used up within a second of its reservation
 * doubles the next, up to 1,024; a sequence idle for a second shrinks back. A crash skips the unused
 * rest of the newest block. currval / lastval are the owner's session state, passed to the
 * executor per session.
 *
 * A standalone `SELECT nextval(…)` is **at-least-once**: no outcome is recorded, so
 * a retry after a lost reply runs again and draws new values; the lost ones are a gap, which
 * PostgreSQL allows. Only commits are exactly-once.
 */
export interface SequenceAccess {
  /**
   * Writes the next `count` values of `sequenceId` into `out` at `offset …`. Synchronous when the
   * bounded log queue has room; otherwise waits for its storage drain (or a multipart commit).
   * A returned Promise must settle before reading `out` or consuming the values. Returns the
   * LSN of the newest block frame the values came from: under strict durability, deliver them after
   * `durable(lsn)`. With `out.repr === "safe"`, a value outside ±(2^53 − 1) throws `RangeError`
   * before anything is consumed: widen to `int64` and call again. Past the bound of a non-cycling
   * sequence it throws `SequenceExhaustedError` (2200H) and consumes nothing.
   */
  next(
    sequenceId: number,
    count: number,
    out: Int64Values,
    offset: number,
    signal?: AbortSignal,
  ): MaybePromise<number>;
  /** setval(): a standalone frame too; returns its LSN. */
  set(
    sequenceId: number,
    value: bigint,
    isCalled: boolean,
    signal?: AbortSignal,
  ): MaybePromise<number>;
  /**
   * Whether a call for `sequenceId` from outside the writing transaction waits for that
   * transaction to end now: it restarted the sequence (TRUNCATE … RESTART IDENTITY). What the
   * caller holds meanwhile comes back only after the transaction, so the caller reports it
   * (`MemoryGovernor.waitForCaller`): the transaction must not wait for it.
   */
  waitsForTransaction?(sequenceId: number): boolean;
}

/** A table's planning summary (shape of lower/statistics.ts `TablePlanningStatistics`). */
export interface TableSummary {
  /** Live rows, approximately (published groups plus memtables, minus deletions). */
  readonly rowCount: number;
  column(columnId: number): ColumnSummary | null;
}

export interface ColumnSummary {
  readonly nullCount: number;
  /** Estimated distinct non-null values, or null when unknown. */
  readonly distinct: number | null;
  /** Sound bounds over the published groups (types.ts `StatValue`), or null when unknown. */
  readonly min: StatValue | null;
  readonly max: StatValue | null;
  /** Average stored bytes per non-null value. */
  readonly averageWidth: number;
}

/** Storage and write-path accounting, as `storageStats()` returns it. */
export interface WritePathStats {
  readonly appliedLsn: number;
  readonly durableLsn: number;
  readonly logBytes: number;
  readonly memtableBytes: number;
  readonly frozenMemtables: number;
  /** Bytes of frozen memtables awaiting publication (≤ `FROZEN_MEMTABLE_CAP_BYTES`). */
  readonly frozenMemtableBytes: number;
  /** Bytes of chunks readers still borrow from freed memtables (one per memory segment each). */
  readonly borrowedChunkBytes: number;
  /** Readers currently re-pointed to published groups, and the re-point pins held for them. */
  readonly repointedReaders: number;
  readonly repointPins: number;
  readonly levelZeroRuns: number;
  readonly garbageBytes: number;
  readonly pins: number;
  readonly oldestPin: { readonly label: string; readonly ageMs: number } | null;
  /** True while any debt is over its bound (writers are being slowed). */
  readonly backpressure: boolean;
  /** Memory held for storage metadata: the free-space map, roots and pins. */
  readonly retainedBytes?: number;
  /** Bytes of stored pages held in the read cache. */
  readonly cacheResidentBytes?: number;
}

export interface CheckIntegrityOptions {
  readonly signal?: AbortSignal;
  /** Verify logical agreement between live table rows and valid indexes (default true). */
  readonly verifyIndexes?: boolean;
}

export interface InvalidIndexReport {
  readonly table: string;
  readonly index: string;
  readonly tableId: number;
  readonly indexId: number;
}

export interface CorruptIndexReport extends InvalidIndexReport {
  /** Missing live entries, or `null` when damaged pages ended verification before it was complete. */
  readonly missingEntries: number | null;
  /** Orphan/mismatched entries, or `null` when damaged pages ended verification before it was complete. */
  readonly orphanEntries: number | null;
}

/** Broken key forwards of one table (a forward leads from a rekeyed row's old key to its current one). */
export interface BrokenKeyForwardReport {
  /** The table whose keys are forwarded, or null when the catalog has no such table. */
  readonly table: string | null;
  readonly tableId: number;
  /**
   * `live-key`: a stored row holds the retired key, so the key names two rows. `unknown-table`: the
   * table was dropped. `unreadable`: the stored keys do not fit the table's primary key, or a
   * forward leads to itself.
   */
  readonly problem: "live-key" | "unknown-table" | "unreadable";
  /** How many forwards of the table have this problem. */
  readonly forwards: number;
}

export interface IntegrityReport {
  /**
   * True when no defect was found: in the storage audit, if it ran (`storageChecked`), the catalog,
   * the indexes or the key forwards.
   */
  readonly ok: boolean;
  /** Physical and extent-space audit result (`space.audit()`). */
  readonly storageOk: boolean;
  /**
   * False when the storage audit did not run, because storage is full: it sorts in temporary space.
   * `storageOk` then speaks only for the pages of rows, whose checksums are verified without it.
   */
  readonly storageChecked: boolean;
  /** Error message when `storageOk` is false, else null. */
  readonly storageError: string | null;
  /** Secondary indexes marked invalid in the catalog (e.g. oversized non-unique key). */
  readonly invalidIndexes: readonly InvalidIndexReport[];
  /** Valid indexes whose entries disagree with live table rows, or whose pages are damaged. */
  readonly corruptIndexes: readonly CorruptIndexReport[];
  /** Stored key forwards that contradict their table; any makes `ok` false. */
  readonly brokenKeyForwards: readonly BrokenKeyForwardReport[];
  /** Human-readable summary of every detected issue (empty when `ok` is true). */
  readonly issues: readonly string[];
  readonly checkedTables: number;
  readonly checkedIndexes: number;
}

export interface ReindexOptions {
  readonly tableName?: string;
  readonly indexName?: string;
  readonly signal?: AbortSignal;
}

export interface ReindexReport {
  /** Indexes rebuilt cleanly (fresh index id, backfilled from live rows). */
  readonly rebuilt: readonly InvalidIndexReport[];
  /** Target indexes that remained invalid after rebuild (e.g. oversized key still present). */
  readonly stillInvalid: readonly InvalidIndexReport[];
  /** Table IDs whose catalog changed. */
  readonly changedTableIds: readonly number[];
}

export interface CompactOptions {
  /** Compact only this table (by name). Omit to compact the entire database. */
  readonly tableName?: string;
  readonly signal?: AbortSignal;
}

export interface CompactReport {
  /** Tables that had row groups dropped/rewritten/relocated or index runs merged. */
  readonly tablesCompacted: number;
  /** Empty (100% deleted) row groups dropped. */
  readonly groupsDropped: number;
  /** Sparse or fragmented row groups rewritten into dense groups. */
  readonly groupsRewritten: number;
  /** New dense row groups created by compaction. */
  readonly groupsCreated: number;
  /** High-offset row groups relocated verbatim into lower free space. */
  readonly groupsRelocated: number;
  /** Index run merge passes executed. */
  readonly indexRunsMerged: number;
  /** Tables whose planning statistics were refreshed. */
  readonly statisticsRefreshed: number;
  /** Allocated data space high-water mark (`dataBytes`) before compaction. */
  readonly bytesBefore: number;
  /** Allocated data space high-water mark (`dataBytes`) after compaction. */
  readonly bytesAfter: number;
}

export interface WritePathOptions {
  readonly durability: Durability;
  /** Device clock in ms (the ledger's and the key forwards' clock); injectable for tests. */
  readonly now?: () => number;
  /**
   * How long the old key of a rekeyed or merged row leads to it, in ms. 0 (the default): no key is
   * followed and none is recorded; stored forwards still keep up with their rows.
   */
  readonly keyForwardRetentionMs?: number;
  readonly signal?: AbortSignal;
}

export interface OpenWritePathInput {
  /** The session the owner opened under its fence (step 2): the log is read and cut through it. */
  readonly session: StoreSession;
  /** The extent space over that session (step 3): every data-space read, write and publish. */
  readonly space: Space;
  readonly governor: MemoryGovernor;
  readonly options: WritePathOptions;
  /** Told each publication's extent delta (see `PublishDelta`). */
  readonly extentDeltas?: ExtentDeltaSink;
  /**
   * The open's own cancellation (the owner open's signal): aborting it stops recovery where it
   * waits for memory (log replay and its metadata). It is not kept once the open returns;
   * `options.signal` is the write path's lifetime signal.
   */
  readonly openSignal?: AbortSignal;
}

/**
 * One publication attempt's change to the set of extents its root reaches (each root
 * references a paged, offset-sorted list of the extents it reaches, maintained by storage, so
 * startup rebuilds free space from the two roots' lists instead of walking them).
 *
 * Exact by construction: the extents the new root reaches are those the previous root reaches,
 * minus `released`, plus `added`. The write path builds every root this way and never publishes
 * one otherwise.
 */
export interface PublishDelta {
  /** Extents the new root reaches and the previous one does not: every extent `writer` sealed. */
  readonly added: readonly ExtentRef[];
  /** Additional immutable additions, caller-owned through publication and observers. */
  readonly addedInventory?: import("../storage/retirement-contract.js").RetirementInventory;
  /**
   * Extents the previous root reaches and the new one does not: exactly the publish's `retired`.
   * They leave the new root's list at once, but stay protected by the previous root's list and
   * older pins (two-generation reclaim): not reusable yet.
   */
  readonly released: readonly ExtentRef[];
  /** Additional exact releases, read through fixed windows; caller retains until settlement. */
  readonly releasedInventory?: import("../storage/retirement-contract.js").RetirementInventory;
  /** The attempt's writer, still open. */
  readonly writer: SpaceWriter;
}

/**
 * A prepared keeper result. The write path owns the keeper and consumes its list. Optional
 * `extentDeltas` observers must return null or empty `list`/`pages`, not replace that list.
 */
export interface ExtentDeltaResult {
  /** Prepared list whose pages were written through the publication's writer. */
  readonly list: ExtentList;
  /** Always empty: the keeper writes its pages before returning their references. */
  readonly pages: readonly Uint8Array[];
  /** List pages of the sink's own the new root no longer reaches: retired in the same publish. */
  readonly retire: readonly ExtentRef[];
}

/**
 * Storage's side of extent-delta publication, a two-phase protocol per
 * publication attempt, in publish order:
 * 1. `prepare(attempt, delta)`: after the root's contents are fixed, before metadata admission,
 *    encoding and the publish. `attempt` is unique and increasing within one open write path.
 *    The keeper builds a provisional list from its last committed one and returns
 *    `ExtentDeltaResult.list`;
 * 2. exactly one of
 *    - `commit(attempt, sequence)`: the root is durable and current; `sequence` is its root
 *      sequence. Sequences belong to committed publications only, and are consecutive;
 *    - `abort(attempt)`: any failure after `prepare` and before the root is durable (admission,
 *      encoding, a refused or rejected publish, close): the provisional list is discarded. After
 *      an aborted attempt the next attempt builds on the same committed list (a merge retries).
 * The sink treats everything prepared as provisional until `commit`. A `prepare` that throws is
 * aborted too, and fails the write path (a merge does not retry it): the list is storage's
 * reachability record, and a sink that cannot keep it must not be published around. A publish
 * that is rejected leaves the space failed (its root may or may not be durable): the owner
 * reopens, and startup rebuilds from the durable roots' own lists, never from the last callback.
 *
 * A durable publication is a fact: the write path installs its root and runs
 * first, then calls `commit`. If `commit` throws, the publication stays installed, nothing is
 * retried, and the write path fails (`MINNOW_EXTENT_SINK`; reopen to continue). If `abort` throws,
 * the publication's cleanup (its lock, grants, roots) still runs, then the write path fails the
 * same way. Neither callback is called twice for one attempt.
 *
 * `retire` (from `prepare`) is retired by that publication together with `released`: the same
 * two-generation hold applies (neither durable root nor any pin reaches it) before the space
 * reuses it.
 */
export interface ExtentDeltaSink {
  prepare(
    attempt: number,
    delta: PublishDelta,
  ): Promise<ExtentDeltaResult | null> | ExtentDeltaResult | null;
  commit(attempt: number, sequence: number): void;
  abort(attempt: number): void;
}

/**
 * Step 4 of "Startup order": scan, truncate and replay the log, then serve. Throws
 * `LogCorruptionError` / `StoreCorruptionError` rather than open a damaged database (replay rule
 * violations included), and a typed refusal for a pre-reset layout. Recovery memory is admitted
 * from `governor` before anything is read.
 */
export type OpenWritePath = (input: OpenWritePathInput) => Promise<WritePath>;

export class WritePathFailedError extends MinnowError {
  readonly code = "MINNOW_WRITE_PATH_FAILED";
  constructor(options?: ErrorOptions) {
    super("A commit or publish could not be made durable; close and reopen the database", options);
    this.name = "WritePathFailedError";
  }
}

export class WritePathClosedError extends MinnowError {
  readonly code = "MINNOW_WRITE_PATH_CLOSED";
  constructor() {
    super("The write path is closed");
    this.name = "WritePathClosedError";
  }
}

/** A call on a transaction that is no longer open, or out of order (a statement still open). */
export class TransactionStateError extends MinnowError {
  readonly code = "MINNOW_TRANSACTION_STATE";
  constructor(message: string) {
    super(message);
    this.name = "TransactionStateError";
  }
}

/** 2200H: a non-cycling sequence reached its bound. */
export class SequenceExhaustedError extends MinnowError {
  readonly code = "MINNOW_SEQUENCE_EXHAUSTED";
  override readonly sqlState = "2200H";
  constructor(readonly sequenceId: number) {
    super(`Sequence ${String(sequenceId)} reached its limit`);
    this.name = "SequenceExhaustedError";
  }
}
