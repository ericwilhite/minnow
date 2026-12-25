/**
 * The write owner's native accounts. A step receives already admitted credit, not a wrapper
 * allocation counter: storage may transfer a real buffer out through native takeFrom.
 */
import type {
  Grant,
  HolderChain,
  LentHoldings,
  MemoryGovernor,
  WaitingHoldings,
} from "../memory/governor.js";
import { RETRY_GUARD_LIMIT, retryGuard } from "../memory/retry-guard.js";
import {
  BEHIND_OWN_WORK,
  GrantClosedError,
  MemoryAdmissionError,
  waitOnly,
} from "../memory/governor.js";
import type { MaybePromise } from "../access/key-index.js";
import { type MetadataFunding, releaseIdle } from "./budget.js";
import { linkSignals, ownedController, ownedOrNone, sharedSignal } from "../signals.js";

/** Fixed bookkeeping for the one prepared native row step. */
export const WRITE_ROW_STEP_BYTES = 256;
export interface PreparedWriteCredit {
  /** Fails after consumption/owner cancellation; it never requests admission. */
  check(): void;
  /** Return only the reservation. Accepted native buffers keep their own charge. */
  release(): void;
}

export interface WriteMinimum {
  readonly rows: number;
  readonly metadata: number;
  readonly commits: number;
  readonly merge: number;
}

/** One complete-minimum decision: the bytes a step needs held at once, against its capacity. */
export interface CompleteMinimumStep {
  readonly label: string;
  readonly complete: number;
  readonly capacity: number;
}

const withSignal = (signal: AbortSignal | undefined) => (signal === undefined ? {} : { signal });

/** How the owner minimum's wait is bounded by its caller (`EngineInput.ownerKept`, `waitSignal`). */
export interface OwnerMinimumWait {
  /** Grants the caller keeps through the wait: counted by the precheck, named by the bound. */
  readonly kept?: () => readonly Grant[];
  /** Ends the wait when it aborts; an admission that fits at once is served all the same. */
  readonly waitSignal?: AbortSignal;
}

/** The owner's own growth waiting in the governor (`WriteCredits.#growTo`), until it leaves the
 * queue: served, or withdrawn (`onLeave`). */
interface OwnWait {
  readonly grant: Grant;
  readonly wanted: number;
  readonly metadata: number;
  readonly liveWanted?: () => number;
  readonly liveMetadata?: () => number;
  readonly nativeMinimum: boolean;
  /** The bytes it asks the governor for, and whether it may use the progress reserve. */
  readonly ask: number;
  readonly includesProgress: boolean;
  /** Withdraws it from the governor's queue once the owner's own idle credit funds it. */
  readonly withdraw: AbortController;
  /** Above what the cap admits beside an open transaction: decided again once that ends. */
  readonly besideTransaction: boolean;
  /** The refused attempt it funds, when no statement awaits it: a commit may park it. */
  readonly funding: MetadataFunding | undefined;
  /** When it began to wait (`performance.now()`). */
  readonly since: number;
  left: boolean;
}

export class WriteCredits {
  /** Test observation only: each complete-minimum decision, before it refuses or waits.
   * Boundary tests size real holdings from it; production never sets it. */
  static observeComplete: ((step: CompleteMinimumStep) => void) | null = null;
  readonly rows: Grant;
  readonly metadata: Grant;
  readonly commits: Grant;
  readonly merge: Grant;
  readonly #stop = ownedController();
  readonly #abort: () => void;
  #closed = false;
  #mergeActive: Grant | null = null;
  #mergeFloor = 0;
  #commitFunding = 0;
  #commitMetadataFunding = 0;
  #mergeMetadataFunding = 0;
  #metadataHeadroom = 0;
  #rowMinimum: number;
  #rowFloor = 0;
  /** Rows a waiting write step keeps from reclaim (`holdRowsWhileWaiting`); 0 when none waits. */
  #rowWait = 0;
  /** The hold `#rowWait` belongs to (`holdRowsWhileWaiting`). */
  #rowWaitHold: object | null = null;
  /** What reclaim, idle funding and merge exchange leave of the row account beyond the minimum:
   * a prepared step's floor, or a waiting step's. */
  get #rowsKept(): number {
    return Math.max(this.#rowFloor, this.#rowWait);
  }
  #rowStep = 0;
  #nextRowStep = 0;
  /** Credit `fundFromIdle` moved from `commits` into `rows` while a native row step prepares and
   * executes (`protectRows.release()` returns unused row credit to `commits` and clears this). */
  #borrowedFromCommits = 0;
  #changed: ((growth?: boolean) => void) | null = null;

  /** One write-owner controller, not a listener or account per row. */
  onNativeStepChange(changed: ((growth?: boolean) => void) | null): void {
    this.#changed = changed;
  }

  /** Non-reclaimable metadata headroom held across open write transactions (`#metadataHeadroom`). */
  get openMetadataFloorBytes(): number {
    const floor = Math.max(
      this.metadata.allocated + this.#metadataHeadroom,
      this.#commitMetadataFunding,
    );
    return Math.max(
      0,
      Math.min(this.metadata.held, floor) - this.metadata.allocated - this.metadata.loaned,
    );
  }

  /**
   * Non-reclaimable writer metadata bytes during a row read (beyond `#lifetimeBytes`, which
   * `permanentBytes` already deducts): staying metadata allocations and `openMetadataFloorBytes`.
   * Resident memtables in `this.rows` can flush, and idle commit/merge credit is transferable via
   * `fundFromIdle`, so neither is deducted as permanent.
   */
  readRetainedBytes(stayingMetadata = 0): number {
    return (
      Math.max(0, Math.min(stayingMetadata, this.metadata.allocated)) + this.openMetadataFloorBytes
    );
  }

  /** Potential next safe step. Its metadata headroom must be funded before publication
   * as a boundary; a provisional publication can temporarily make it exceed holdings.
   * The active merge and its remaining prepaid credit form ONE working minimum. */
  protectedBytes(
    mergeMinimum = this.minimum.merge,
    metadataHeadroom = this.#metadataHeadroom,
  ): number {
    const active = this.#mergeActive?.held ?? 0;
    return (
      Math.max(this.#rowMinimum, this.rows.allocated + this.rows.loaned, this.#rowsKept) +
      this.metadata.allocated +
      Math.max(
        this.metadata.loaned,
        metadataHeadroom,
        this.#commitMetadataFunding - this.metadata.allocated,
        this.#mergeMetadataFunding - this.metadata.allocated,
      ) +
      Math.max(this.minimum.commits, this.commits.held) +
      // Ordinary steps keep the merge minimum (the default); a native step passes 0, since it
      // never merges: a later merge admits its own credit when it runs.
      Math.max(mergeMinimum, this.#mergeFloor, active + this.merge.allocated + this.merge.loaned)
    );
  }

  /**
   * What a native step protects (writer floors, steps 1-3): live allocations and loans; the
   * funded row step (`protectRows`), not the writer's row minimum; the metadata step and its
   * headroom; the commit window (`nativeCommitBytes`); an active merge's own floor. No merge
   * minimum: a native step never merges, and a merge admits its own credit when it runs.
   */
  nativeProtectedBytes(metadataHeadroom = this.#metadataHeadroom): number {
    return (
      Math.max(this.rows.allocated + this.rows.loaned, this.nativeRowFloorBytes) +
      this.metadata.allocated +
      Math.max(
        this.metadata.loaned,
        metadataHeadroom,
        this.#commitMetadataFunding - this.metadata.allocated,
        this.#mergeMetadataFunding - this.metadata.allocated,
      ) +
      this.nativeCommitBytes +
      this.activeMergeBytes
    );
  }

  /** The funded row step a native step keeps (and recovery's scan, while recovering). */
  get nativeRowFloorBytes(): number {
    return Math.max(this.#rowsKept, this.#workingMinimum().rows ?? 0);
  }

  /**
   * Commit credit a native step keeps: the commit window (`minimum.commits`) and anything more it
   * holds, never reclaimed between native steps (as before writer floors). A native statement's
   * commit and log frames then never grow while a competitor retains the rest of the cap
   * (testing/referential-pressure.test.ts). Steps 2-3 first dropped it and funded the window at
   * commit time; that regressed three referential laws, and holding it per transaction instead
   * (the "pin") broke write-query-reclaim and writer-holder-growth. Idle reclaim between
   * statements still returns it (`reclaimIdleForecasts`).
   */
  get nativeCommitBytes(): number {
    return Math.max(
      this.minimum.commits,
      this.commits.held,
      this.commits.allocated + this.commits.loaned,
      this.#commitFunding,
      this.#workingMinimum().commits ?? 0,
    );
  }

  /** Commit credit no reclaim may return: an active step's window, a funded commit's, and what
   * logs a sequence reservation beside any statement (`sequenceLogBytes`). */
  #commitFloor(): number {
    const { held, allocated, loaned } = this.commits;
    return Math.max(
      this.#workingMinimum().commits ?? 0,
      this.#commitFunding,
      Math.min(held, allocated + loaned + this.#sequenceLog),
    );
  }

  /** What of the idle commit credit stays for sequence reservations (`keepSequenceLog`). */
  #sequenceLog = 0;

  /**
   * Keeps `bytes` of commit credit from here to close, beyond what is allocated there, for the
   * reservations a statement logs beside all it holds (commit-buffers.ts `SEQUENCE_LOG_BYTES`).
   * Taken from the owner's other idle credit, so it neither waits nor grows what the owner holds:
   * called when the open ends, with the log scan's buffer returned and its credit still held.
   */
  keepSequenceLog(bytes: number): void {
    this.#sequenceLog = bytes;
    for (const source of [this.rows, this.merge, this.metadata]) {
      const missing = this.commits.allocated + this.commits.loaned + bytes - this.commits.held;
      const idle = source.held - source.allocated - source.loaned;
      if (missing <= 0) return;
      if (idle <= 0) continue;
      if (!this.governor.transferCredit(source, this.commits, Math.min(missing, idle)))
        throw new Error("Idle native phase credit was not transferred");
    }
  }

  /** The idle commit credit that stays with the writer until close (`keepSequenceLog`), beside
   * `resident` bytes of buffers it keeps there: a lifetime holding, like those. */
  sequenceLogBytes(resident: number): number {
    return Math.max(0, Math.min(this.#sequenceLog, this.commits.held - resident));
  }

  /** A native step's own workspace is funded: its row step and the commit window (no row or
   * merge minimum). */
  #nativeReady(): boolean {
    return this.rows.held >= this.nativeRowFloorBytes && this.commits.held >= this.minimum.commits;
  }

  /** Merge credit a native step must keep: an active merge's holdings and prepaid floor only. */
  get activeMergeBytes(): number {
    return Math.max(
      this.#mergeFloor,
      (this.#mergeActive?.held ?? 0) + this.merge.allocated + this.merge.loaned,
    );
  }

  /** Recovery-only buffers are not part of a later native producer's minimum. */
  get rowMinimum(): number {
    return this.#rowMinimum;
  }

  /** Admit the native producer's entire companion workspace together. Idle query
   * reclaim may have donated any account since the previous statement. */
  prepareNativeMinimum(
    headroom: number,
    signal?: AbortSignal,
    includesProgress = false,
    statementWaits = false,
  ): MaybePromise<void> {
    const metadata = this.metadata.allocated + headroom;
    // Inside an active prepared native row step (`#rowStep !== 0`), `fundFromIdle` may have
    // borrowed part of the commit window into `rows` for this row's worst-case growth floor;
    // `protectRows.release()` returns the unused credit right back to `commits` once the row
    // finishes. Refilling `commits` mid-row would force `#growTo` to dump the rest of the commit
    // window and wait behind readers on every row.
    const commitCovered =
      this.commits.held >= this.minimum.commits ||
      (this.#rowStep !== 0 &&
        this.commits.held + this.#borrowedFromCommits >= this.minimum.commits);
    if (
      this.rows.held >= this.nativeRowFloorBytes &&
      commitCovered &&
      this.metadata.held >= metadata
    ) {
      return this.prepareMetadata(headroom, signal, includesProgress, undefined, statementWaits);
    }
    return this.#growTo(
      this.metadata,
      () => this.metadata.allocated + headroom,
      signal,
      0,
      includesProgress,
      undefined,
      true,
      undefined,
      statementWaits,
    );
  }

  get hasLoans(): boolean {
    return !!(
      this.rows.loaned ||
      this.metadata.loaned ||
      this.commits.loaned ||
      this.merge.loaned ||
      this.#mergeActive?.loaned
    );
  }
  get hasActiveMerge(): boolean {
    return this.#mergeActive !== null;
  }

  /** Returns idle credit above active native floors back to `commits` up to its window. */
  #returnBorrowedCommitCredit(): void {
    if (this.commits.held < this.minimum.commits) {
      for (const [source, floor] of [
        [this.rows, this.nativeRowFloorBytes],
        [this.merge, this.#mergeFloor],
      ] as const) {
        const want = this.minimum.commits - this.commits.held;
        if (want <= 0) break;
        const spare = Math.max(0, source.held - Math.max(source.allocated + source.loaned, floor));
        const returned = Math.min(want, spare);
        if (returned > 0 && !this.governor.transferCredit(source, this.commits, returned))
          throw new Error("Idle native step credit was not returned to commit window");
      }
    }
    if (this.#rowStep === 0) this.#borrowedFromCommits = 0;
  }

  /** Return high-water estimates between native steps without using a live primary or a
   * merge's progress: down to what a native step protects (`nativeProtectedBytes`). Commit
   * credit is never returned here (`nativeCommitBytes`). */
  reclaimNativeStep(): void {
    this.#returnBorrowedCommitCredit();
    const released =
      releaseIdle(this.rows, this.nativeRowFloorBytes) + releaseIdle(this.merge, this.#mergeFloor);
    this.reclaimMetadata();
    if (released) this.#changed?.();
  }

  #workingMinimum: () => Partial<WriteMinimum> = () => ({});
  #relief: (() => MaybePromise<void>) | null = null;
  #ownerHoldings: () => number = () => 0;

  /** Permanent native-owner holdings outside these four accounts (non-evictable storage,
   * scratch control): held for as long as this owner works, so every complete step's
   * feasibility includes them. Independently releasable query memory is not one of them. */
  bindOwnerHoldings(holdings: () => number): void {
    this.#ownerHoldings = holdings;
  }

  #owner: (() => LentHoldings) | null = null;
  /**
   * The owner's holdings as it lends them to a statement holding its turn (the engine's
   * `writerHoldings`): its own queued growth names them (`NativeGrantGroupOptions.owner`), so a
   * statement without the turn counts them by the same figure, beyond the owner's lifetime holding
   * and the statement's pins (#71 r3 P1). Unbound, the growth names its accounts only.
   */
  bindOwner(owner: () => LentHoldings): void {
    this.#owner = owner;
    // Every holder growth of its chain holds them (a range cursor, a native root's growth).
    this.holderChain.holdings = owner;
  }

  /** The bound permanent owner holdings, now (observation). */
  get ownerHoldingsBytes(): number {
    return this.#ownerHoldings();
  }

  /** The owner's spill/unwind of dependent live state (rows it could write out or rebuild).
   * Growth calls it before it would wait, so a waiting owner never keeps live state another
   * owner's complete step needs. Whatever stays allocated afterwards is a required input and
   * counts toward the waiting step's complete minimum. */
  bindLiveRelief(relieve: (() => MaybePromise<void>) | null): void {
    this.#relief = relieve;
  }

  /** Live bytes this owner keeps across a growth wait: allocations, loans and an active merge. */
  get retainedBytes(): number {
    return (
      this.rows.allocated +
      this.rows.loaned +
      this.metadata.allocated +
      this.metadata.loaned +
      this.commits.allocated +
      this.commits.loaned +
      this.merge.allocated +
      this.merge.loaned +
      (this.#mergeActive?.held ?? 0)
    );
  }

  /** Actual suspended native steps, not forecasts for a later phase. */
  bindWorkingMinimum(work: () => Partial<WriteMinimum>): void {
    this.#workingMinimum = work;
  }

  /**
   * The owner's own work served and running now (a merge holding its credit, a flush writing),
   * beyond the work whose growth is queued (`queuedOwnWork`): the engine reports it. While any
   * runs, what this owner holds is finite: that work ends and returns it, and its end wakes the
   * queue, so every bound is decided again then, exactly (R* PR 2, per-work release).
   */
  bindRunningWork(running: () => number): void {
    this.#runningWork = running;
  }
  #runningWork: () => number = () => 0;
  /** The background work (no statement awaits it) whose growth waits in the governor now. */
  get queuedBackground(): number {
    let waiting = 0;
    for (const item of this.#queuedWork) if (!item.statement) waiting += 1;
    return waiting;
  }
  /** The owner's work whose growth waits in the governor now (one record each). */
  get queuedOwnWork(): number {
    return this.#queuedWork.size;
  }
  /** Whether the owner's own work is running (`bindRunningWork`). */
  get workRunning(): boolean {
    return this.#runningWork() > 0;
  }

  /** Includes the funded handoff before the private account is returned. */
  /**
   * The bytes this owner's growth waits for in the governor, by whether it may use the progress
   * reserve (`#growTo`: a merge's credit, a
   * flush's or merge's metadata, a native step), 0 when none waits. Holder growth is served
   * before any admission: a statement holding the writer turn waits behind it (the governor's
   * `servableNow` runs that queue). Each item leaves with its request (`onLeave`).
   */
  get queuedGrowth(): { readonly ordinary: number; readonly progress: number } {
    let ordinary = 0,
      progress = 0;
    for (const item of this.#queuedWork)
      if (item.progress) progress += item.ask;
      else ordinary += item.ask;
    return { ordinary, progress };
  }
  readonly #queuedListeners = new Set<() => void>();
  /** Calls `listener` whenever the owner's work queues growth in the governor; returns the
   * unsubscription. */
  onQueuedGrowth(listener: () => void): () => void {
    this.#queuedListeners.add(listener);
    return () => this.#queuedListeners.delete(listener);
  }
  /** The owner's work queued as holder growth (`queuedGrowth`): ordinary growth may not use the
   * progress reserve (`includesProgress`); progress growth may. Each item leaves in the drain
   * step in which its request leaves the governor's queue (`onLeave`), never a microtask later. */
  readonly #queuedWork = new Set<{
    readonly ask: number;
    readonly progress: boolean;
    readonly statement: boolean;
  }>();

  get hasMergeStep(): boolean {
    return this.#mergeFloor !== 0 || this.#mergeActive !== null;
  }

  /**
   * The last running commit ended. One refused or cancelled between its funded wait and the
   * recheck that takes the funding up (`prepareCommit`) leaves the funding behind: no reclaim
   * could return the commit window from an idle writer, and the safety order, which counts an
   * idle writer's credit as finite, let a statement wait for it without end.
   */
  dropCommitFunding(): void {
    if (this.#commitFunding === 0 && this.#commitMetadataFunding === 0) return;
    this.#commitFunding = this.#commitMetadataFunding = 0;
    if (this.#ownWaits.size !== 0) this.#ownCreditFreed();
  }

  /** Commit encoding and visibility installation use one atomic prepayment. */
  prepareCommit(signal?: AbortSignal, holdings?: () => WaitingHoldings): MaybePromise<void> {
    if (this.commits.held >= this.minimum.commits) {
      // The consumer has resumed. Encoding/append starts synchronously after
      // this return; its live allocations and the owner's working floor take over.
      if (this.#commitFunding !== 0) {
        this.#commitFunding = this.#commitMetadataFunding = 0;
        // The funded commit's floor is gone; its window protects it while the commit runs.
        if (this.#ownWaits.size !== 0) this.#ownCreditFreed();
      }
      return undefined;
    }
    const headroom = this.#metadataHeadroom;
    return this.#growTo(
      this.commits,
      this.minimum.commits,
      signal,
      () => this.metadata.allocated + headroom,
      false,
      "commit",
      false,
      holdings,
    );
  }

  private constructor(
    readonly governor: MemoryGovernor,
    readonly minimum: WriteMinimum,
    readonly signal: AbortSignal | undefined,
    grants: readonly Grant[],
    /** The governor's one writer holder chain: every growth of this owner is holder growth from
     * it (GOVERNOR-WAIT-POLICY point 6, checked by the governor). Closed with these accounts. */
    readonly holderChain: HolderChain,
    readonly ownsHolderChain = true,
  ) {
    const [rows, metadata, commits, merge] = grants;
    if (!rows || !metadata || !commits || !merge)
      throw new Error("Incomplete native write admission");
    this.rows = rows;
    this.metadata = metadata;
    this.commits = commits;
    this.merge = merge;
    this.#rowMinimum = minimum.rows;
    // A free on the commit or merge account may leave the credit the owner's queued growth waits
    // for idle in its own accounts (`#ownCreditFreed`). Watched only while such growth waits
    // (`#watchFrees`): otherwise `free` is the grant's own, called directly. It is set as an own
    // property here, so watching swaps its value and never changes the grant's shape.
    for (const account of [metadata, commits, merge]) {
      // eslint-disable-next-line @typescript-eslint/unbound-method -- the method itself, re-installed
      const free = account.free;
      account.free = free;
      this.#frees.push({
        account,
        free,
        watched: (bytes: number) => {
          free.call(account, bytes);
          this.#ownCreditFreed();
        },
      });
    }
    this.#abort = () => this.cancel(signal?.reason);
    ownedOrNone(signal)?.addEventListener("abort", this.#abort, { once: true });
    if (signal?.aborted) this.#abort();
  }

  /**
   * Admits the owner minimum. The accounts open the governor's writer holder chain and close it
   * with themselves, unless the caller passes `chain`, which it keeps owning (credits-level
   * tests that model several owners on one governor register one owner chain each; the engine's
   * owner claim allows one writer).
   */
  static async open(
    governor: MemoryGovernor,
    minimum: WriteMinimum,
    signal?: AbortSignal,
    holdings?: () => number,
    chain?: HolderChain,
    wait: OwnerMinimumWait = {},
  ): Promise<WriteCredits> {
    minimum = { ...minimum };
    if (chain !== undefined)
      return WriteCredits.#open(governor, minimum, chain, false, signal, holdings, wait);
    if (governor.openHolderChain === undefined)
      throw new TypeError("Write credits need a governor that checks holder chains");
    const own = governor.openHolderChain("write engine", "writer");
    try {
      return await WriteCredits.#open(governor, minimum, own, true, signal, holdings, wait);
    } catch (error) {
      own.close();
      throw error;
    }
  }

  static async #open(
    governor: MemoryGovernor,
    minimum: WriteMinimum,
    chain: HolderChain,
    ownsChain: boolean,
    signal?: AbortSignal,
    holdings?: () => number,
    wait: OwnerMinimumWait = {},
  ): Promise<WriteCredits> {
    // What the caller keeps through this wait beside the owner's holdings (an import's funding,
    // held until its reopen ends): counted here and named in the bound (#71 r6 P1).
    const kept = () => wait.kept?.() ?? [];
    let keptBytes = 0;
    for (const grant of kept()) keptBytes += grant.held;
    // The owner's permanent holdings stay beside this minimum: above capacity together,
    // the admission could never be served.
    if (holdings !== undefined) {
      const total =
        minimum.rows + minimum.metadata + minimum.commits + minimum.merge + holdings() + keptBytes;
      const capacity = governor.capBytes - governor.reserveBytes;
      WriteCredits.observeComplete?.({ label: "write owner minimum", complete: total, capacity });
      if (total > capacity) throw new MemoryAdmissionError("write owner minimum", total, capacity);
    }
    const waitSignal = wait.waitSignal;
    const grants = await governor.admitGroup({
      label: "write owner minimum",
      // The owner keeps its permanent holdings (scratch control) through this wait: holder
      // growth. They are registered permanent holdings, which every bound counts already: the
      // wait keeps nothing else but what its caller keeps (memory/README.md "Holder inventory").
      ...((holdings !== undefined && holdings() > 0) || keptBytes > 0
        ? { holdsCredit: chain, holdings: () => ({ grants: kept() }) }
        : {}),
      grants: [
        { label: "write path", minimumBytes: minimum.rows, spillable: true },
        { label: "write path metadata", minimumBytes: minimum.metadata, spillable: true },
        { label: "write commit buffers", minimumBytes: minimum.commits, spillable: false },
        { label: "write merge credit", minimumBytes: minimum.merge, spillable: false },
      ],
      // The wait signal ends only a wait (`waitOnly`: an import's reopen after its caller
      // cancelled); the owner's own signal ends it outright. The import passes only the first.
      ...(signal === undefined
        ? waitOnly(waitSignal)
        : withSignal(waitSignal === undefined ? signal : AbortSignal.any([signal, waitSignal]))),
    });
    try {
      signal?.throwIfAborted();
      const credits = new WriteCredits(governor, minimum, signal, grants, chain, ownsChain);
      if (holdings !== undefined) credits.bindOwnerHoldings(holdings);
      return credits;
    } catch (error) {
      for (const grant of grants) grant.close();
      throw error;
    }
  }

  /** Every grant the owner holds now: its four accounts and an active merge step. */
  grants(): readonly Grant[] {
    // One array while the merge step stays (#71 r10 perf: the governor reads it on every walk).
    if (this.#grantList === null) {
      const grants = [this.rows, this.metadata, this.commits, this.merge];
      if (this.#mergeActive !== null) grants.push(this.#mergeActive);
      this.#grantList = grants;
    }
    return this.#grantList;
  }
  #grantList: readonly Grant[] | null = null;

  /**
   * The bytes this owner keeps, beyond its registered lifetime holding, however long a writable
   * statement holding the writer turn waits (`MemoryGovernor.servableNow`). Nothing returns
   * them before the statement ends: reclaim leaves the row and metadata accounts at their floors
   * while the turn is held (`reclaimRows`, `reclaimMetadata`; idle forecasts retire only once it
   * is free, `reclaimIdleForecasts`), and no reclaim returns the commit and merge accounts.
   *
   * - Rows: the row floor (the row minimum or a prepared row step) beyond the lifetime controls
   *   charged there (`rowsLifetime`), or the memtable rows (`stayingRows`) if more: while the
   *   turn is held no idle spill runs, and with no work of the owner's own no flush runs. While
   *   a step waits for rows (`holdRowsWhileWaiting`), what a snapshot returns when it closes
   *   (`returningRows`, a flushed memtable it still reads) is taken out: the snapshot's pins count
   *   it, and it becomes that step's credit. Counted twice, a write that fits once a cursor closes
   *   was refused as one that never can. For any other request those bytes stay, under the floor.
   * - Metadata: the prepaid metadata step, a refused attempt's credit until the attempt settles,
   *   and any commit or merge funding beyond allocations,
   *   and the allocations that stay (`stayingMetadata`, `WritePathImpl.#stayingMetadataBytes`),
   *   as `stayingRows` for the memtable rows. That figure is conservative: every allocation
   *   except the lifetime holding (the current state's) and what returns (an older snapshot's go
   *   when it closes, covered FTS records when the metadata is reclaimed, listener cells with
   *   their subscribers), named or not; a flush's go when it ends, and none counts while one runs.
   *   Left out, the FTS records a checkpoint had not covered, then a transaction's rollback pin,
   *   were counted as finite: a write path row read asked for the last bytes the order said would
   *   come back, and waited forever beside its own writer (60 rows of 5 MiB at the default cap).
   * - Commits and merge: all they hold, less allocations and the sequence log's room (that and the
   *   resident commit writers are lifetime; merge buffers end with their merge). Their forecasts,
   *   minimum or grown, return only through `reclaimIdleForecasts`, which needs the turn free.
   *   Returning the idle merge
   *   forecast to a statement's own query was measured (review #51): it admits queries while
   *   another holder still holds memory, whose progress lanes are then sized from what is left
   *   and whose step loans refuse (the result lane's sizing, statement-sizing PR 2), turning
   *   writes that waited and succeeded into 53200. Revisit with those lanes.
   *
   * Each account counts at most what it holds now: the owner never grows while it waits.
   *
   * While the owner runs work of its own (`ownWorkIdle` false: a flush, merge, commit or log
   * append), that work may take idle credit from any account (`growTo` moves unused forecasts
   * before it waits), free memtable rows, retire the prepaid metadata step and release all of it
   * when it ends: what stays is not known until then, and none counts. Never more than stays:
   * nothing that could fit is refused on the owner's account; the owner wakes the queue when its
   * work ends, and a waiting request is decided then.
   */
  retainedWhileOpen(
    rowsLifetime = 0,
    stayingRows = 0,
    ownWorkIdle = true,
    stayingMetadata = 0,
    returningRows = 0,
  ): number {
    if (!ownWorkIdle) return 0;
    const rows = Math.max(0, Math.min(stayingRows, this.rows.held - rowsLifetime));
    const idle = (grant: Grant, floor: number) =>
      Math.max(0, Math.min(grant.held, floor) - grant.allocated - grant.loaned);
    const rowFloor = Math.min(this.rows.held, Math.max(this.#rowMinimum, this.#rowsKept));
    return (
      Math.max(rowFloor - rowsLifetime - (this.#rowWait > 0 ? returningRows : 0), rows) +
      // Allocated, so never beside the idle term's bytes: the account holds both.
      Math.max(0, Math.min(stayingMetadata, this.metadata.allocated)) +
      idle(this.metadata, this.#metadataFloor()) +
      Math.max(0, idle(this.commits, this.commits.held) - this.#sequenceLog) +
      idle(this.merge, this.merge.held)
    );
  }

  #check(): void {
    this.#stop.signal.throwIfAborted();
    if (this.#closed) throw new GrantClosedError("write owner minimum");
  }

  /** Return idle estimates only; live buffers, public loans and the row working minimum stay. */
  reclaimRows(): number {
    const released = releaseIdle(this.rows, Math.max(this.#rowMinimum, this.#rowsKept));
    if (released) this.#changed?.();
    return released;
  }

  /** Retire a completed phase's row forecast; allocations, loans and an admitted
   * row step remain owned. This never asks another owner for credit. */
  retireRowsMinimum(bytes: number): number {
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new RangeError("Row working minimum must be a nonnegative safe integer");
    this.#rowMinimum = Math.min(this.#rowMinimum, bytes);
    return this.reclaimRows();
  }

  /** Exact idle forecast bytes that `reclaimIdleForecasts()` would release above active floors. */
  reclaimableIdleForecastBytes(): number {
    const working = this.#workingMinimum();
    const idleAbove = (grant: Grant, floor: number): number =>
      Math.max(0, grant.held - Math.max(grant.allocated + grant.loaned, floor));
    return (
      idleAbove(this.rows, Math.max(this.#rowsKept, working.rows ?? 0)) +
      idleAbove(
        this.metadata,
        Math.max(working.metadata ?? 0, this.#commitMetadataFunding, this.#mergeMetadataFunding),
      ) +
      idleAbove(this.commits, this.#commitFloor()) +
      idleAbove(this.merge, Math.max(this.#mergeFloor, working.merge ?? 0))
    );
  }

  /** The owner calls this only between native steps. Future phase estimates are
   * revocable; live allocations, loans and a prepared row still belong to us. */
  reclaimIdleForecasts(): number {
    const working = this.#workingMinimum();
    this.#metadataHeadroom = 0;
    this.#borrowedFromCommits = 0;
    const released =
      releaseIdle(this.rows, Math.max(this.#rowsKept, working.rows ?? 0)) +
      releaseIdle(
        this.metadata,
        Math.max(working.metadata ?? 0, this.#commitMetadataFunding, this.#mergeMetadataFunding),
      ) +
      releaseIdle(this.commits, this.#commitFloor()) +
      releaseIdle(this.merge, Math.max(this.#mergeFloor, working.merge ?? 0));
    if (released) this.#changed?.();
    return released;
  }

  /** Return idle credit above the owner's fixed floors (row minimum, commit window, merge floor,
   * and funded metadata headroom) once a flush settles and the writer turn is free. Keeps the
   * commit and merge floors intact (review #51) while releasing multi-MiB post-flush spikes back
   * to the governor before `#room` evicts hot page caches. Pass `reclaimRows = false` to trim
   * only commit/merge/metadata excess without disturbing a small row buffer. */
  reclaimIdleAboveFloors(includeRows = true): number {
    const working = this.#workingMinimum();
    const released =
      (includeRows
        ? releaseIdle(this.rows, Math.max(this.#rowMinimum, this.#rowsKept, working.rows ?? 0))
        : 0) +
      releaseIdle(this.metadata, this.#metadataFloor()) +
      releaseIdle(this.commits, Math.max(this.minimum.commits, this.#commitFloor())) +
      releaseIdle(this.merge, Math.max(this.minimum.merge, this.#mergeFloor, working.merge ?? 0));
    if (released) this.#changed?.();
    return released;
  }

  /** Phase settlement may expose idle credit without freeing a live buffer. Wake
   * already queued admissions so they can ask our cooperative reclaimer again. */
  notifyReclaimable(): void {
    // A phase settled: credit the owner's own queued growth waits beside may be idle now, with no
    // free (a commit window closing, its log drained; `#ownCreditFreed`).
    if (this.#ownWaits.size !== 0) this.#ownCreditFreed();
    // A live loan can back allocations above an account's ordinary holdings.
    // Even release(0) is forbidden there: notify through a non-loan-backed
    // account without moving ownership. If every account is loan-backed, its
    // eventual repayment will itself wake the governor.
    for (const account of [this.rows, this.metadata, this.commits, this.merge]) {
      if (account.held >= account.allocated + account.loaned) {
        account.release(0);
        return;
      }
    }
  }

  /** Protect already admitted writer progress BEFORE opening the root's image lease.
   * No admission/loan here. One primary step at a time; producers have released their
   * progress before the caller funds this headroom. Reclaim/metadata/merge transfers
   * may use other idle rows, never this step's floor. Release before owner close. */
  protectRows(bytes: number): PreparedWriteCredit {
    this.#check();
    if (
      this.#rowStep !== 0 ||
      !Number.isSafeInteger(bytes) ||
      bytes < 0 ||
      !Number.isSafeInteger(this.#nextRowStep + 1) ||
      this.rows.held - this.rows.allocated - this.rows.loaned < bytes + WRITE_ROW_STEP_BYTES
    )
      throw new RangeError("Prepared row progress must already be admitted");
    if (!this.rows.allocate(WRITE_ROW_STEP_BYTES))
      throw new RangeError("Row progress metadata must be admitted");
    const id = ++this.#nextRowStep;
    this.#rowStep = id;
    this.#rowFloor = this.rows.allocated + this.rows.loaned + bytes;
    this.#changed?.();
    let released = false;
    return {
      check: () => {
        this.#check();
        if (released || this.#rowStep !== id) throw new GrantClosedError("prepared row progress");
      },
      release: () => {
        if (released) return;
        released = true;
        this.#rowStep = this.#rowFloor = 0;
        this.rows.free(WRITE_ROW_STEP_BYTES);
        this.#returnBorrowedCommitCredit();
        this.#changed?.();
      },
    };
  }

  /** Raises a prepared row step's floor (`protectRows`) by `bytes` when the row account holds
   * them or grows by them at once; false, unchanged, otherwise or with no prepared step. */
  extendRowStep(bytes: number): boolean {
    this.#check();
    if (this.#rowStep === 0) return false;
    const idle = this.rows.held - this.rows.allocated - this.rows.loaned;
    const need = this.#rowFloor - this.rows.allocated - this.rows.loaned + bytes;
    if (idle < need && !this.rows.tryGrow(need - idle)) return false;
    this.#rowFloor += bytes;
    this.#changed?.();
    return true;
  }

  /**
   * Keeps the row credit a write step waits beside (`WritePathImpl.#waitForRows`): `bytes`
   * beyond the account's live allocations and loans stay while it waits, as a prepared step's
   * floor does, so the governor's reclaim for the step's own admission never returns the rows the
   * step will use (it did, and the wait asked again forever). Counted in what the owner keeps
   * while a statement waits (`retainedWhileOpen`). Returns the release.
   */
  holdRowsWhileWaiting(bytes: number): () => void {
    this.#check();
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new RangeError("Waiting row credit must be a nonnegative safe integer");
    const floor = this.rows.allocated + this.rows.loaned + bytes;
    // The newest hold is the floor; a release clears it only while it is still that hold (by
    // identity: two holds may have equal floors, and an older one's release must not clear it).
    const hold = {};
    const lowered = floor < this.#rowWait;
    this.#rowWait = floor;
    this.#rowWaitHold = hold;
    // Woken only when the floor drops (here, or by its own release): a write step replaces its
    // hold several times, and each wake costs a drain (#89 r2 review P3-3).
    if (lowered) this.#changed?.();
    let released = false;
    return () => {
      if (released) return;
      released = true;
      if (this.#rowWaitHold === hold) {
        this.#rowWait = 0;
        this.#rowWaitHold = null;
        this.#changed?.();
      }
    };
  }

  /** The newest waiting hold's floor on the row account (`holdRowsWhileWaiting`); 0 when none. */
  get rowWaitFloor(): number {
    return this.#rowWait;
  }

  /**
   * Keep the next metadata step prepaid in addition to actual native live allocations.
   * `statementWaits`: an executing statement awaits this growth (`#growTo`).
   */
  prepareMetadata(
    bytes: number,
    signal?: AbortSignal,
    includesProgress = false,
    holdings?: () => WaitingHoldings,
    statementWaits = false,
  ): MaybePromise<void> {
    const before = this.#metadataHeadroom;
    // The complete simultaneous workspace, before any of its allocations or waits.
    // Existing reader/cache allocations are temporary ownership, not this step's minimum.
    if (bytes > this.governor.capBytes)
      throw new MemoryAdmissionError("write metadata step", bytes, this.governor.capBytes);
    const wanted = this.metadata.allocated + bytes;
    if (this.metadata.held >= wanted) {
      this.#metadataHeadroom = bytes;
      if (before !== bytes) this.#changed?.();
      return undefined;
    }
    // A pending or cancelled request owns no forecast. Retain only workspace
    // already funded; install the larger requirement when admission succeeds.
    this.#metadataHeadroom = Math.min(this.#metadataHeadroom, bytes);
    if (before !== this.#metadataHeadroom) this.#changed?.();
    return this.#growTo(
      this.metadata,
      () => this.metadata.allocated + bytes,
      signal,
      0,
      includesProgress,
      undefined,
      false,
      holdings,
      statementWaits,
    );
  }

  /** The prepaid next metadata step beyond live allocations (observation only). */
  get metadataHeadroom(): number {
    return this.#metadataHeadroom;
  }

  get metadataReady(): boolean {
    return this.metadata.held >= this.metadata.allocated + this.#metadataHeadroom;
  }

  /** The metadata credit a reclaim leaves, which therefore stays while a statement waits. */
  #metadataFloor(): number {
    return Math.max(
      this.metadata.allocated + this.#metadataHeadroom,
      // A refused attempt's, until it settles (`MetadataBudget.fundedBytes`).
      this.#workingMinimum().metadata ?? 0,
      this.#commitMetadataFunding,
      this.#mergeMetadataFunding,
    );
  }

  reclaimMetadata(): number {
    const released = releaseIdle(this.metadata, this.#metadataFloor());
    if (released) this.#changed?.();
    return released;
  }

  /** A reclaim callout must not wake its own drain when it returns no credit. */
  reclaimIdleMetadata(): number {
    this.#metadataHeadroom = 0;
    return this.reclaimMetadata();
  }

  /** Cancelled provisional work can lower its forecast without attempting fresh admission.
   * Existing allocations, loans and a newer/higher live minimum remain owned. */
  retireMetadataHeadroom(bytes: number): number {
    this.#metadataHeadroom = Math.min(this.#metadataHeadroom, bytes);
    const returned = this.reclaimMetadata();
    this.notifyReclaimable();
    return returned;
  }

  /** Fund a next step after its provisional state has unwound. Only actual live
   * bytes and the complete minimum of an already-running step survive the wait.
   * `statementWaits`: an executing statement awaits this growth (`#growTo`). `attempt`: the
   * refused metadata attempt it funds, which a commit may go before (`#parkWaiting`). */
  growTo(
    grant: Grant,
    wanted: number,
    signal?: AbortSignal,
    includesProgress = false,
    statementWaits = false,
    holdings?: () => WaitingHoldings,
    attempt?: MetadataFunding,
  ): Promise<void> {
    return this.#growTo(
      grant,
      wanted,
      signal,
      0,
      includesProgress,
      undefined,
      false,
      holdings,
      statementWaits,
      attempt,
    );
  }

  /**
   * Takes the metadata grant towards `wanted` for an attempt that keeps finding it needs more
   * (`MetadataBudget.retry`): from the owner's own unused forecasts, then from memory that is
   * free. As much as there is, at once: it never waits, evicts or refuses. Past a queued request it
   * takes no free memory; growth that waits there itself asks for both together (`#growTo`).
   */
  growAhead(wanted: number, attempt: MetadataFunding): void {
    const { desired } = this.#desired(this.metadata, wanted, 0, false);
    for (let pass = 0; pass < 2 && this.metadata.held < wanted; pass++)
      this.#moveIdle(desired, pass, null);
    const free = this.governor.capBytes - this.governor.reserveBytes - this.governor.usedBytes;
    const more = Math.min(wanted - this.metadata.held, free);
    if (more > 0) this.metadata.tryGrow(more);
    attempt.bytes = Math.max(attempt.bytes, Math.min(wanted, this.metadata.held));
    this.#rememberFundedMetadata(this.metadata, attempt.bytes, 0, undefined, attempt);
  }

  async #growTo(
    grant: Grant,
    wantedInput: number | (() => number),
    signal?: AbortSignal,
    metadataInput: number | (() => number) = 0,
    includesProgress = false,
    funding?: "commit" | "merge",
    nativeMinimum = false,
    holdings?: () => WaitingHoldings,
    /**
     * An executing statement awaits this growth (a commit's preparation always does): the
     * governor refuses it at once, transient, rather than leaving it waiting for an outside event
     * (`NativeGrantGroupOptions.statementWaits`). Only the owner's own background work (a flush,
     * a merge, recovery) leaves it unset.
     */
    statementWaits = false,
    attempt?: MetadataFunding,
  ): Promise<void> {
    const accounts = [this.rows, this.metadata, this.commits, this.merge];
    const target = accounts.indexOf(grant);
    if (target < 0) throw new Error("Growth must belong to the native write owner");
    let relieved = false;
    const guard = retryGuard(`complete grow ${grant.label}`);
    for (;;) {
      // The owner's cancellation (`#check`), then the statement's: each read from its own signal.
      this.#check();
      signal?.throwIfAborted();
      const wanted = typeof wantedInput === "function" ? wantedInput() : wantedInput;
      const metadata = typeof metadataInput === "function" ? metadataInput() : metadataInput;
      if (this.#grown(grant, wanted, metadata, nativeMinimum)) {
        this.#rememberFundedMetadata(grant, wanted, metadata, funding, attempt);
        return;
      }
      // Progress: the credit the owner's accounts hold minus live demand (each served wait raises
      // holdings; freeing a concurrent metadata allocation lowers live demand).
      if (RETRY_GUARD_LIMIT !== null) {
        guard.round(accounts.reduce((sum, account) => sum + account.held, 0) - wanted - metadata);
      }
      this.#changed?.(true);
      const { floors, desired } = this.#desired(grant, wanted, metadata, nativeMinimum);
      // First preserve warm WAL/merge windows when immediate credit can fund
      // this step. Before ANY wait, retry with every unused forecast available;
      // retaining a warm window must never turn into hold-and-wait.
      for (let pass = 0; pass < 2; pass++) {
        this.#moveIdle(desired, pass, null);
        if (this.#grown(grant, wanted, metadata, nativeMinimum)) {
          this.#rememberFundedMetadata(grant, wanted, metadata, funding, attempt);
          return;
        }
        if (
          (!nativeMinimum || this.#nativeReady()) &&
          this.metadata.held >= metadata &&
          (pass === 1 ||
            wanted - grant.held <=
              this.governor.capBytes - this.governor.reserveBytes - this.governor.usedBytes) &&
          grant.tryGrow(Math.max(0, wanted - grant.held))
        ) {
          this.#changed?.(true);
          this.#rememberFundedMetadata(grant, wanted, metadata, funding, attempt);
          return;
        }
      }
      this.#changed?.(true);
      // Before any wait, spill or unwind dependent live state, then re-evaluate:
      // relief may fund the step at once, change the floors, or abort the owner.
      if (!relieved && this.#relief !== null && this.retainedBytes > 0) {
        relieved = true;
        const relief = this.#relief();
        if (relief instanceof Promise) await relief;
        continue;
      }
      // The complete simultaneous minimum is every byte held through the wait plus the
      // deficit: retained inputs, protected floors and the active merge are not free for
      // this step. Above capacity the wait could never be served; refuse it (53200).
      // Loan-backed bytes come from the shared reserve, as in the governor's own room check.
      // A merge a statement's growth waits beside is another matter: it runs without the statement
      // and returns its window, and one that cannot run is told by the wait's watch.
      const awaited = statementWaits || funding === "commit" || holdings !== undefined;
      const beside = awaited && this.workRunning;
      const complete =
        desired.reduce((sum, bytes) => sum + bytes, 0) +
        (beside ? 0 : (this.#mergeActive?.held ?? 0)) +
        this.#ownerHoldings();
      const loaned =
        accounts.reduce((sum, account) => sum + account.loaned, 0) +
        (beside ? 0 : (this.#mergeActive?.loaned ?? 0));
      const ordinary = this.governor.capBytes - this.governor.reserveBytes;
      WriteCredits.observeComplete?.(
        includesProgress
          ? { label: `complete grow ${grant.label}`, complete, capacity: this.governor.capBytes }
          : {
              label: `complete grow ${grant.label}`,
              complete: complete - loaned,
              capacity: Math.min(ordinary, this.governor.capBytes - loaned),
            },
      );
      const above =
        complete > this.governor.capBytes || (!includesProgress && complete - loaned > ordinary);
      // An open transaction's end frees what it keeps (its rows, a step's hold, its undo records):
      // the owner's background work waits for that, and a statement that waits for the work is
      // refused (`MemoryGovernor.watchQuiet`, `ownerWorkBlocked`). Refused here instead, the work
      // failed the write path, and with it every later statement.
      const besideTransaction = above && !awaited && this.holderChain.transactionOpen;
      // A commit goes before a flush or merge that waits for memory (`#parkWaiting`): counted
      // together, a COMMIT each of them left room for was refused as too large for good.
      if (above && funding === "commit" && this.#parkWaiting()) continue;
      if (above && !besideTransaction) {
        // A statement's step that fits without what a waiting flush is to get is no batch too
        // large: run again once that flush has had its turn, it fits.
        const sum = (bytes: readonly number[]) => bytes.reduce((a, b) => a + b, 0);
        if (awaited) {
          const beyond =
            sum(desired) -
            sum(
              this.#beforeWaiting(() => this.#desired(grant, wanted, metadata, nativeMinimum))
                .desired,
            );
          if (complete - beyond <= this.governor.capBytes && complete - beyond - loaned <= ordinary)
            throw new MemoryAdmissionError(
              `complete grow ${grant.label}`,
              complete,
              this.governor.capBytes,
              BEHIND_OWN_WORK,
            );
        }
        if (complete > this.governor.capBytes)
          throw new MemoryAdmissionError(
            `complete grow ${grant.label}`,
            complete,
            this.governor.capBytes,
          );
        throw new MemoryAdmissionError(`complete grow ${grant.label}`, complete - loaned, ordinary);
      }
      // Dormant row, WAL, metadata and merge forecasts are all revocable. Release them before a
      // wait so the writer never waits while holding another owner's progress hostage. When no
      // higher-priority or prior holder work is queued and the deficit already fits free memory,
      // holder growth is served synchronously without dumping warm windows to a queued admission.
      const deficitNow = desired.reduce(
        (sum, bytes, i) => sum + Math.max(0, bytes - (accounts[i]?.held ?? 0)),
        0,
      );
      const limitNow = includesProgress ? this.governor.capBytes : ordinary;
      const queues = this.governor.queueLengths;
      const servedAtOnce =
        this.#ownWaits.size === 0 &&
        queues?.loans === 0 &&
        queues.reads === 0 &&
        queues.holders === 0 &&
        (queues.session > 0 || queues.admissions > 0) &&
        this.governor.usedBytes + deficitNow <= limitNow;
      if (!servedAtOnce) {
        for (let i = 0; i < accounts.length; i++) {
          const account = accounts[i];
          if (account) releaseIdle(account, floors[i] ?? 0);
        }
        this.#trimMetadataHeadroom();
      }
      // What the attempt can use ahead goes along, as much as is free when the growth is asked for: the
      // growth is served before the reads that wait for this work, and small steps keep them waiting.
      const deficit = desired.reduce(
        (sum, bytes, i) => sum + Math.max(0, bytes - (accounts[i]?.held ?? 0)),
        0,
      );
      const ahead = Math.min(attempt?.ahead ?? 0, ordinary - this.governor.usedBytes - deficit);
      if (ahead > 0) desired[target] = (desired[target] ?? 0) + ahead;
      const parts = accounts.map((account, i) => ({
        label: `write growth ${account.label}`,
        minimumBytes: Math.max(0, (desired[i] ?? 0) - account.held),
        spillable: false,
      }));
      // The owner's queued growth (`queuedGrowth`) while it waits, by capacity class: its own
      // work's (a flush's, a merge's). A statement's step carries the statement's holdings
      // instead: the governor bounds it by them, and it is not growth queued ahead of it.
      const queued =
        holdings === undefined ? parts.reduce((sum, part) => sum + part.minimumBytes, 0) : 0;
      const item = { ask: queued, progress: includesProgress, statement: awaited };
      // Withdrawn once the owner's own idle credit funds it (`#ownCreditFreed`): credit freed on
      // its commit or merge account while it waits stayed idle there, and it waited beside it
      // for memory only another holder's release gave (OWN_CREDIT_HOLD_AND_WAIT). It leaves the
      // queue once, served or withdrawn: the first to happen marks it `left`, and the other does
      // nothing (`onLeave` runs as the governor serves or withdraws it).
      const own: OwnWait = {
        grant,
        wanted,
        metadata,
        ...(typeof wantedInput === "function" ? { liveWanted: wantedInput } : {}),
        ...(typeof metadataInput === "function" ? { liveMetadata: metadataInput } : {}),
        nativeMinimum,
        ask: parts.reduce((sum, part) => sum + part.minimumBytes, 0),
        includesProgress,
        withdraw: ownedController(),
        besideTransaction,
        funding: awaited ? undefined : attempt,
        since: performance.now(),
        left: false,
      };
      const leave = () => {
        this.#queuedWork.delete(item);
        own.left = true;
        // Served: kept for the attempt before the governor's drain runs a reclaim.
        if (attempt !== undefined) attempt.parked = false;
        if (this.#ownWaits.delete(own) && this.#ownWaits.size === 0) this.#watchFrees(false);
      };
      let credits: readonly Grant[];
      let linked: ReturnType<typeof linkSignals> | null = null;
      // Listed inside the `try` whose `finally` unlists it: a throw before the wait (a listener,
      // the signals' join) leaves nothing listed and the grants' own `free` installed (#131 gate
      // P3-3).
      try {
        if (this.#ownWaits.size === 0) this.#watchFrees(true);
        this.#ownWaits.add(own);
        if (queued > 0) {
          this.#queuedWork.add(item);
          this.#changed?.();
          for (const listener of [...this.#queuedListeners]) listener();
        }
        linked = linkSignals([
          signal === undefined ? this.#stop.signal : sharedSignal([this.#stop.signal, signal]),
          own.withdraw.signal,
        ]);
        credits = await this.governor.admitGroup({
          label: `complete grow ${grant.label}`,
          ...(includesProgress ? { includesProgress: true } : {}),
          // The writer holds its floors (and, inside a native step, the root its retained base)
          // through this wait and cannot release them: holder growth (GOVERNOR-WAIT-POLICY).
          holdsCredit: this.holderChain,
          // Growth a statement waits for (a commit's preparation, a statement's metadata, rows
          // or catalog step): refused, transient, rather than left waiting for a cursor's caller
          // or a live query's close (Fable P1: a statement's metadata minimum waited 29-45 s, or
          // forever under a liveness lock, beside parked cursors).
          ...(funding === "commit" || statementWaits ? { statementWaits: true as const } : {}),
          grants: parts,
          ...(holdings === undefined ? {} : { holdings }),
          // Joined only for the wait: most growth is served at once, and a statement's signal is
          // new each statement, so a composite made up front was one per statement
          // (next/signals.ts `sharedSignal`; an `AbortSignal.any` per growth on a long-lived
          // signal costs Node a cleanup pass over every earlier one). The owner first: both
          // cancelled since the checks above, the join answers with the first aborted in argument
          // order, and the owner's reason is the one those checks give.
          // The owner's (and the statement's) linked with its withdrawal (`linkSignals`: the
          // withdrawal's controller is made per wait).
          signal: linked.signal,
          // The owner's own work holds its accounts while it waits and, once served and finished,
          // returns what they hold above the floors the owner keeps (`servableNow` credits each
          // account once across the owner's queued work). A statement's step keeps what it grows:
          // it names nothing.
          ...(holdings === undefined
            ? {
                ...(this.#owner === null ? {} : { owner: this.#owner() }),
                // While other work of the owner runs, what it holds is finite (`bindRunningWork`).
                returns: () =>
                  this.workRunning
                    ? []
                    : accounts.map((account, i) => ({
                        grant: account,
                        bytes: Math.max(0, account.held - (floors[i] ?? 0)),
                      })),
              }
            : {}),
          onLeave: leave,
        });
      } catch (error) {
        // Withdrawn for its own idle credit: the passes above now move it.
        if (own.withdraw.signal.aborted && error === own.withdraw.signal.reason) continue;
        throw error;
      } finally {
        leave();
        linked?.release();
      }
      try {
        this.#check();
        signal?.throwIfAborted();
        for (let i = 0; i < accounts.length; i++) {
          const account = accounts[i],
            credit = credits[i];
          if (!account || !credit) throw new Error("Incomplete native growth admission");
          const missing = Math.max(0, (desired[i] ?? 0) - account.held);
          if (!this.governor.transferCredit(credit, account, Math.min(credit.held, missing)))
            throw new Error("Admitted write credit was not transferred");
        }
        // Kept for the attempt before the credits close and a reclaim may run.
        if (attempt !== undefined && ahead > 0)
          attempt.bytes = Math.max(attempt.bytes, Math.min(wanted + ahead, grant.held));
        this.#rememberFundedMetadata(grant, wanted, metadata, funding, attempt);
      } finally {
        for (const credit of credits) credit.close();
      }
    }
  }

  /**
   * Parks the metadata attempts of the owner's own work whose growth waits: refused, they have
   * unwound and use none of the credit kept for them, and they ask again for what a commit takes.
   * Returns false when none was left. Never one that waits for the transaction to end
   * (`besideTransaction`): the rows a COMMIT keeps stay in memory until a flush writes them, so
   * after it that work may never fit, and its refusal ends the write path. That COMMIT is refused
   * instead, which only rolls it back.
   */
  #parkWaiting(): boolean {
    let parked = false;
    for (const { funding, besideTransaction, left } of this.#ownWaits)
      if (!left && !besideTransaction && funding !== undefined && !funding.parked)
        parked = funding.parked = true;
    return parked;
  }

  /** What `read` finds with every waiting attempt of the owner's own work parked. */
  #beforeWaiting<T>(read: () => T): T {
    const parked: MetadataFunding[] = [];
    for (const { funding, left } of this.#ownWaits)
      if (!left && funding !== undefined && !funding.parked) {
        funding.parked = true;
        parked.push(funding);
      }
    try {
      return read();
    } finally {
      for (const funding of parked) funding.parked = false;
    }
  }

  /** The floors each account keeps, and what each must hold for `grant` to reach `wanted` with
   * `metadata` beside them (`#growTo`). */
  #desired(
    grant: Grant,
    wanted: number,
    metadata: number,
    nativeMinimum: boolean,
  ): { floors: number[]; desired: number[] } {
    const accounts = [this.rows, this.metadata, this.commits, this.merge];
    const target = accounts.indexOf(grant);
    const working = this.#workingMinimum();
    const floors = [
      // A waiting step keeps the rows it holds; what it still lacks is its own request's.
      Math.max(this.#rowFloor, Math.min(this.#rowWait, this.rows.held), working.rows ?? 0),
      Math.max(working.metadata ?? 0, this.#commitMetadataFunding, this.#mergeMetadataFunding),
      this.#commitFloor(),
      Math.max(this.#mergeFloor, working.merge ?? 0),
    ];
    const desired = accounts.map((account, i) =>
      Math.max(account.allocated + account.loaned, floors[i] ?? 0),
    );
    // A native step's commit window (`#nativeReady`); its row step is already `#rowFloor`.
    if (nativeMinimum) desired[2] = Math.max(desired[2] ?? 0, this.minimum.commits);
    desired[target] = Math.max(desired[target] ?? 0, wanted);
    desired[1] = Math.max(desired[1] ?? 0, metadata);
    return { floors, desired };
  }

  /**
   * One of `#growTo`'s passes before a wait: moves the owner's unused forecasts toward `desired`,
   * the first pass keeping the warm commit and merge windows. With `held` (the accounts'
   * holdings, updated in place) it only computes the moves (`#fundable`), else it transfers.
   */
  #moveIdle(desired: readonly number[], pass: number, held: number[] | null): void {
    const accounts = [this.rows, this.metadata, this.commits, this.merge];
    for (let i = 0; i < accounts.length; i++) {
      const targetAccount = accounts[i];
      if (!targetAccount) continue;
      for (const j of [0, 2, 3, 1]) {
        const source = accounts[j];
        if (!source || i === j) continue;
        const missing = Math.max(0, (desired[i] ?? 0) - (held?.[i] ?? targetAccount.held));
        if (missing === 0) break;
        let retained = desired[j] ?? 0;
        if (pass === 0 && j === 2) retained = Math.max(retained, this.minimum.commits);
        if (pass === 0 && j === 3)
          retained = Math.max(retained, this.minimum.merge - (this.#mergeActive?.held ?? 0));
        const spare = Math.max(0, (held?.[j] ?? source.held) - retained);
        const moved = Math.min(missing, spare);
        if (moved <= 0) continue;
        if (held !== null) {
          held[i] = (held[i] ?? 0) + moved;
          held[j] = (held[j] ?? 0) - moved;
          continue;
        }
        if (!this.governor.transferCredit(source, targetAccount, moved))
          throw new Error("Idle native phase credit was not transferred");
        if (source === this.metadata) this.#trimMetadataHeadroom();
      }
    }
  }

  /** Whether the owner's own idle credit funds a queued growth now: `#growTo`'s passes, computed
   * only, reach its target. */
  #fundable(wait: OwnWait): boolean {
    const { grant, wanted, metadata, nativeMinimum } = wait;
    const accounts = [this.rows, this.metadata, this.commits, this.merge];
    const { desired } = this.#desired(grant, wanted, metadata, nativeMinimum);
    const held = accounts.map((account) => account.held);
    this.#moveIdle(desired, 0, held);
    this.#moveIdle(desired, 1, held);
    return (
      (held[accounts.indexOf(grant)] ?? 0) >= wanted &&
      (held[1] ?? 0) >= metadata &&
      (!nativeMinimum ||
        ((held[0] ?? 0) >= this.nativeRowFloorBytes && (held[2] ?? 0) >= this.minimum.commits))
    );
  }

  /** The owner's own growth waiting in the governor (`#growTo`), until it leaves the queue. Credit
   * of its own going idle then checks it (`#ownCreditFreed`). */
  readonly #ownWaits = new Set<OwnWait>();
  /** How long the owner's growth that has waited longest has waited; 0 when none waits. Not
   * counted: growth that only a transaction's end lets go on, whatever else gives memory back. */
  get waitedMs(): number {
    for (const { since, besideTransaction } of this.#ownWaits)
      if (!besideTransaction) return performance.now() - since;
    return 0;
  }
  #ownRecheck = false;
  /** The commit and merge accounts' `free`, and its watched form (`#watchFrees`). */
  readonly #frees: Array<{ account: Grant; free: Grant["free"]; watched: Grant["free"] }> = [];

  /** Installs the watched `free` on the commit and merge accounts while the owner's own growth
   * waits, and the grant's own once none does. */
  #watchFrees(on: boolean): void {
    for (const { account, free, watched } of this.#frees) account.free = on ? watched : free;
  }

  /**
   * Credit of the owner's own gone idle while its own growth waits: the passes `#growTo` runs
   * before a wait move unused credit, so each queued growth it now funds is withdrawn and runs them
   * again (OWN_CREDIT_HOLD_AND_WAIT), and one it funds only with free memory gets what it lacks
   * through the governor (`#surrender`). Checked on each transition that leaves commit or merge
   * credit idle: a free on either account (`#watchFrees`), a phase settling
   * (`notifyReclaimable`: a commit's window closing, its log drained, a commit or metadata step
   * ended), a commit's funding taken up (`prepareCommit`) and a merge step or its preparation
   * ending (`releaseMerge`, `acquireMerge`). Without it, a flush's
   * metadata growth waited beside 10.9 MB of the writer's own idle commit and merge credit for
   * memory only another holder's release gave, and beside a holder that kept it, for good
   * (#growTo's contract: retaining a warm window must never turn into hold-and-wait). Checked
   * after the caller's turn (a free may run inside the caller's own bookkeeping), once per turn
   * however many frees; a growth the governor served meanwhile has left and is not checked.
   */
  #ownCreditFreed(): void {
    if (this.#ownRecheck) return;
    this.#ownRecheck = true;
    queueMicrotask(() => {
      this.#ownRecheck = false;
      if (this.#closed) return;
      for (const wait of [...this.#ownWaits]) {
        if (wait.left) continue;
        const shrunk =
          (wait.liveMetadata !== undefined && wait.liveMetadata() < wait.metadata) ||
          (wait.liveWanted !== undefined && wait.liveWanted() < wait.wanted);
        if (wait.besideTransaction && !this.holderChain.transactionOpen)
          wait.withdraw.abort(new Error("The transaction this growth waited beside ended"));
        else if (shrunk || this.#fundable(wait))
          wait.withdraw.abort(new Error("The owner's own idle credit funds this growth"));
        else this.#surrender(wait);
      }
    });
  }

  /**
   * Short of funding a queued growth alone, the owner's idle commit and merge credit may fund it
   * with free memory (OWN_CREDIT_WITH_FREE). The passes before a wait surrender dormant credit to
   * the governor down to the floors (`releaseIdle`) for this, so credit gone idle since is
   * surrendered too: only what the queued request needs beyond free memory, and only when that
   * serves it. The request stays queued in the holder tier, which the governor serves before any
   * statement, and the release's drain serves it. Otherwise nothing moves and the warm windows stay.
   */
  #surrender(wait: OwnWait): void {
    const { capBytes, reserveBytes, usedBytes } = this.governor;
    let short = wait.ask - (capBytes - (wait.includesProgress ? 0 : reserveBytes) - usedBytes);
    if (short <= 0) return;
    const { desired } = this.#desired(wait.grant, wait.wanted, wait.metadata, wait.nativeMinimum);
    const spare = [
      Math.max(0, this.commits.held - (desired[2] ?? 0)),
      Math.max(0, this.merge.held - (desired[3] ?? 0)),
    ];
    if ((spare[0] ?? 0) + (spare[1] ?? 0) < short) return;
    for (const [i, source] of [this.commits, this.merge].entries()) {
      const bytes = Math.min(short, spare[i] ?? 0);
      if (bytes === 0) continue;
      short -= bytes;
      source.release(bytes);
    }
    this.#changed?.();
  }

  /**
   * Moves this owner's unused commit and merge credit into `grant` until it holds `wanted`,
   * without waiting, and returns whether it does. Each keeps what `#growTo` keeps before a wait
   * (its allocations, loans and floor: a running commit's window, a prepared merge), so this
   * takes only the forecasts an idle owner may revoke. The caller first grows
   * from free memory, so warm commit and merge windows stay while memory is free (`#growTo`'s
   * first pass).
   */
  fundFromIdle(grant: Grant, wanted: number): boolean {
    const accounts = [this.rows, this.metadata, this.commits, this.merge];
    if (!accounts.includes(grant)) throw new Error("Growth must belong to the native write owner");
    if (grant.held >= wanted) return true;
    const working = this.#workingMinimum();
    const floors = new Map<Grant, number>([
      [this.commits, this.#commitFloor()],
      [this.merge, Math.max(this.#mergeFloor, working.merge ?? 0)],
    ]);
    // Commit and merge forecasts only: the metadata step is a running phase's workspace, which
    // must not have to grow again while that phase's writer is open (governor rules 4/5/7).
    for (const source of [this.commits, this.merge]) {
      if (source === grant) continue;
      const retained = Math.max(source.allocated + source.loaned, floors.get(source) ?? 0);
      const moved = Math.min(wanted - grant.held, Math.max(0, source.held - retained));
      if (moved <= 0) continue;
      if (!this.governor.transferCredit(source, grant, moved))
        throw new Error("Idle native phase credit was not transferred");
      if (source === this.commits && grant === this.rows) this.#borrowedFromCommits += moved;
      if (grant.held >= wanted) break;
    }
    if (grant.held < wanted) return false;
    this.#changed?.(true);
    return true;
  }

  /**
   * Growth is complete: the grant reached `wanted`, the metadata step is funded, and a native
   * step's own workspace is ready. The exits of `#growTo` share this one check: callers
   * re-prepare until a request is immediate, so an exit that resolved short would spin them.
   */
  #grown(grant: Grant, wanted: number, metadata: number, nativeMinimum: boolean): boolean {
    return (
      grant.held >= wanted &&
      this.metadata.held >= metadata &&
      (!nativeMinimum || this.#nativeReady())
    );
  }

  #rememberFundedMetadata(
    grant: Grant,
    wanted: number,
    metadata: number,
    funding?: "commit" | "merge",
    attempt?: MetadataFunding,
  ): void {
    if (attempt !== undefined) attempt.parked = false;
    const nextMetadata = Math.max(grant === this.metadata ? wanted : 0, metadata);
    const before = this.#metadataHeadroom;
    if (nextMetadata > 0)
      this.#metadataHeadroom = Math.max(
        this.#metadataHeadroom,
        nextMetadata - this.metadata.allocated,
      );
    // These are already funded next steps, not estimates for a later phase. Pin
    // the handoff before returning a promise (and before closing temporary grants
    // can reenter admission), so concurrent funding cannot trade it back and forth.
    if (funding === "commit") {
      this.#commitFunding = Math.max(this.#commitFunding, wanted);
      this.#commitMetadataFunding = Math.max(this.#commitMetadataFunding, metadata);
    } else if (funding === "merge") {
      this.#mergeFloor = Math.max(this.#mergeFloor, wanted);
      this.#mergeMetadataFunding = Math.max(this.#mergeMetadataFunding, metadata);
    }
    if (before !== this.#metadataHeadroom || funding !== undefined) this.#changed?.();
  }

  #trimMetadataHeadroom(): void {
    // A later phase cannot reserve a forecast whose credit was already donated.
    // Active metadata steps are protected by workingMinimum and cannot donate it.
    this.#metadataHeadroom = Math.min(
      this.#metadataHeadroom,
      Math.max(0, this.metadata.held - this.metadata.allocated - this.metadata.loaned),
    );
  }

  prepareMerge(bytes: number, signal?: AbortSignal): MaybePromise<void> {
    return this.#prepareMerge(bytes, signal, false);
  }

  #prepareMerge(
    bytes: number,
    signal: AbortSignal | undefined,
    complete: boolean,
    headroom = this.#metadataHeadroom,
    statementWaits = false,
  ): MaybePromise<void> {
    const wanted = Math.max(0, bytes - (this.#mergeActive?.held ?? 0));
    const metadata = this.metadata.allocated + headroom;
    return this.merge.held >= wanted && this.metadata.held >= metadata
      ? undefined
      : this.#growTo(
          this.merge,
          wanted,
          signal,
          () => this.metadata.allocated + headroom,
          complete,
          complete ? "merge" : undefined,
          false,
          undefined,
          statementWaits,
        );
  }

  async acquireMerge(
    label: string,
    bytes: number,
    signal?: AbortSignal,
    statementWaits = false,
  ): Promise<Grant> {
    if (this.#mergeActive || this.#mergeFloor !== 0)
      throw new Error("Merge credit is already in use");
    const headroom = this.#metadataHeadroom;
    const guard = retryGuard(`merge credit ${label}`);
    try {
      for (;;) {
        // Progress: the merge and metadata credit funded so far.
        guard.round(this.merge.held + this.metadata.held);
        // mergeRuns consumes a ByteBudget: its entire I/O/encoder workspace is
        // prepaid here and never borrows the shared legacy reserve (rules2/3/5).
        const ready = this.#prepareMerge(bytes, signal, true, headroom, statementWaits);
        if (ready instanceof Promise) await ready;
        this.#check();
        signal?.throwIfAborted();
        // A foreign admission can reclaim idle forecasts while preparation awaits.
        // Pin only funded credit, synchronously with its last check.
        if (this.merge.held >= bytes && this.metadata.held >= this.metadata.allocated + headroom)
          break;
      }
      this.#mergeFloor = bytes;
      return await this.#takeMerge(label, bytes);
    } finally {
      this.#mergeFloor = 0;
      // A preparation that ended without a merge step leaves its credit idle in the merge account.
      if (this.#ownWaits.size !== 0) this.#ownCreditFreed();
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- #takeMerge installs the active grant across its await.
      if (this.#mergeActive === null) {
        this.#mergeMetadataFunding = 0;
        // A cancelled or failed preparation ends the merge step: its forecast may be retired.
        this.#changed?.();
      }
    }
  }

  async #takeMerge(label: string, bytes: number): Promise<Grant> {
    const [grant] = await this.governor.admitGroup({
      label,
      grants: [{ label, minimumBytes: 0, spillable: false }],
      signal: this.#stop.signal,
    });
    if (!grant) throw new Error("Missing native merge target");
    try {
      this.#check();
      // Prefer idle write estimates. Exchange the same prepaid amount back to the writer,
      // then return all remaining idle estimates globally. The active merge keeps its minimum.
      const idle = Math.max(
        0,
        this.rows.held -
          Math.max(this.#rowMinimum, this.rows.allocated + this.rows.loaned, this.#rowsKept),
      );
      const returned = Math.min(bytes, idle);
      if (returned > 0) {
        if (!this.governor.transferCredit(this.rows, grant, returned))
          throw new Error("Idle write credit did not fund the merge");
        if (!this.governor.transferCredit(this.merge, this.rows, returned))
          throw new Error("Prepaid merge credit did not replace the write estimate");
      }
      if (!this.governor.transferCredit(this.merge, grant, bytes - returned))
        throw new Error("Prepaid merge credit did not fund the step");
      this.#mergeActive = grant;
      this.#grantList = null;
      this.reclaimRows();
      this.#changed?.();
      return grant;
    } catch (error) {
      const idle = grant.held - grant.allocated - grant.loaned;
      if (idle > 0) this.governor.transferCredit(grant, this.merge, idle);
      grant.close();
      throw error;
    }
  }

  releaseMerge(grant: Grant): void {
    if (this.#mergeActive !== grant) throw new Error("Wrong native merge owner");
    if (grant.allocated !== 0 || grant.loaned !== 0)
      throw new Error("Merge buffers remain live at release");
    if (!this.governor.transferCredit(grant, this.merge, grant.held))
      throw new Error("Native merge credit was not returned");
    this.#mergeActive = null;
    this.#grantList = null;
    this.#mergeMetadataFunding = 0;
    grant.close();
    // A completed step cannot keep an oversized future forecast while another
    // complete execution waits. The next merge prepares its full step anew.
    releaseIdle(this.merge, this.minimum.merge);
    if (this.#ownWaits.size !== 0) this.#ownCreditFreed();
    this.#changed?.();
  }

  cancel(reason: unknown): void {
    this.#commitFunding = this.#commitMetadataFunding = this.#mergeMetadataFunding = 0;
    this.#stop.abort(reason);
  }

  /** Closing readers may inherit the existing row account, without re-admission/copying. */
  close({ keepRowsForReaders = false }: { readonly keepRowsForReaders?: boolean } = {}): void {
    if (this.#closed) return;
    if (this.#mergeActive || this.#mergeFloor !== 0 || this.#rowStep !== 0)
      throw new Error("Native write steps must settle before their accounts close");
    this.#closed = true;
    this.#changed = null;
    this.cancel(new GrantClosedError("write owner minimum"));
    ownedOrNone(this.signal)?.removeEventListener("abort", this.#abort);
    for (const grant of [this.metadata, this.commits, this.merge]) grant.close();
    if (!keepRowsForReaders) this.rows.close();
    if (this.ownsHolderChain) this.holderChain.close();
  }
}
