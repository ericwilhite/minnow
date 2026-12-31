/**
 * One owner-wide memory cap. See memory/README.md for the bounded read-step contract/proof.
 *
 * Rules:
 * 1. Held bytes include cache, leases, operator/input/result buffers and resize overlap.
 * 2. Complete executions atomically admit their whole minimum FIFO, holding nothing while
 *    waiting. `includesProgress` includes their private I/O and per-operator progress credit.
 *    Admissions before that minimum (query preparation: retained source recipes, sizing
 *    scratch, planning probes) come from one preparation credit (`carve`, `adopt`:
 *    released bytes return to it), grown only by immediate admissions (`canAdmitNow`), or wait
 *    only while the query holds nothing. Otherwise the query releases everything and waits,
 *    holding nothing, for a credit covering its peak need, up to the usable capacity, then prepares
 *    again (exec/preparation.ts).
 * 3. Only a complete minimum above the whole cap is a typed admission-size refusal. An
 *    incomplete legacy operator minimum leaves the shared reserve for its isolated step loans.
 * 4. Held and allocated differ: allocate/free suballocate an existing grant. Allocation and
 *    growth never wait; spillable operators spill or continue at their admitted minimum.
 * 5. Compiled executions use private StepLoans and never wait for another execution's pinned
 *    or minimum memory. Legacy isolated loans use the reserve and must repay without asking
 *    for another memory resource. A grant has at most one outstanding legacy loan.
 * 6. Evict unused caches before requesting spill; choose the oldest unused entry across caches.
 * 7. Cooperative spill callbacks are serialized per holder. A fresh compatibility read can
 *    wait/reclaim, with cancellation. Retained inputs must use the bounded read-step contract,
 *    rather than enter a hold-and-wait cycle through makeRoom.
 * 8. Close returns every holding, rejects queued requests, and leaves later calls inert. Abort
 *    listeners are removed when requests settle. The drain is not reentrant.
 *    Cache takeFrom transfers ordinary allocated/held credit atomically; loan credit cannot transfer.
 *
 * Accounting: ArrayBuffer capacity plus OBJECT_OVERHEAD_BYTES per retained object and
 * bigintBytes per retained BigInt; collation-fallback strings use stringBytes. Managed memory
 * only; browser RSS is measured separately.
 */
import { MinnowError } from "../../minnow-error.js";
import { ownedOrNone } from "../signals.js";
import { BATCH_TARGET_BYTES } from "../vector/vector.js";
import { RETRY_GUARD_LIMIT, retryGuard } from "./retry-guard.js";
import { deterministicAdmissionError, MemoryAdmissionError } from "../memory-values.js";

export {
  MemoryAdmissionError,
  OBJECT_OVERHEAD_BYTES,
  bigintBytes,
  stringBytes,
} from "../memory-values.js";
/** The progress reserve: one eighth of the cap, at least 1 MiB. */
export const reserveFor = (capBytes: number): number => Math.max(1 << 20, Math.floor(capBytes / 8));

/** The batch byte target for a pipeline of `operators` operators under `capBytes` (rule 3). */
export function batchTargetFor(capBytes: number, operators: number): number {
  return Math.max(
    4096,
    Math.min(BATCH_TARGET_BYTES, Math.floor(capBytes / (8 * Math.max(1, operators)))),
  );
}

export interface AdmitOptions {
  /** Diagnostic label, e.g. "query#12/pipeline#2". */
  readonly label: string;
  /** Bytes the pipeline needs before it starts (rule 3). */
  readonly minimumBytes: number;
  /** Can its operators spill when refused growth? */
  readonly spillable: boolean;
  /** Cancels a pending admission (rejects with the signal's reason; nothing is held). */
  readonly signal?: AbortSignal;
  /**
   * The signal ends a wait only (for example, an import's reopen after its caller cancelled): an
   * admission that fits when it is made is served even when the signal has already
   * aborted, one served before the abort arrives is kept, and one still queued when it arrives is
   * withdrawn with its reason, at that moment. The governor decides which, not a timer.
   */
  readonly endsWaitOnly?: true;
  /** The caller holds credit it cannot release until this is served: holder growth from this
   * chain (see NativeGrantGroupOptions.holdsCredit). */
  readonly holdsCredit?: HolderChain;
  /** What the requesting statement keeps held while this waits (see
   * NativeGrantGroupOptions.holdings): its bound, and what the safety order counts it keeping. */
  readonly holdings?: () => WaitingHoldings;
  /** Holder growth that reports nothing of what it keeps (see NativeGrantGroupOptions.nameless). */
  readonly nameless?: true;
}

/**
 * A registered holder chain (GOVERNOR-WAIT-POLICY point 6, checked): the only source of holder
 * growth. Holder priority is deadlock-free because holder chains never wait on each other: the
 * write engine is the one `"writer"` chain per governor (a native root, the write index range
 * cursor and an identity migration grow inside it), and an `"owner"` chain is exclusive owner
 * work (startup, reopen, snapshot import) that runs while no writing transaction is open. The
 * governor enforces both: holder growth names an open chain of this governor, and an owner
 * chain's growth while the writer chain has a writing transaction open is an invariant error
 * (`HolderChainInvariantError`), never a queued wait.
 */
export interface HolderChain {
  readonly label: string;
  readonly kind: "writer" | "owner";
  /** Writer chain only: a writing transaction is open (set by the write engine). */
  transactionOpen: boolean;
  /**
   * The owner's holdings its holder growth holds while it waits, by the one figure it lends them
   * by (`LentHoldings`; the write engine binds its `writerHoldings`). A queued holder of this chain
   * that names no `owner` of its own counts them (a range cursor, a native root's or a statement
   * step's growth); unbound, such a holder holds credit nobody named.
   */
  holdings?: () => LentHoldings;
  /** Ends the chain; its later holder growth is an invariant error. Idempotent. */
  close(): void;
}

/**
 * Makes a spillable budget grant return all its idle credit when the governor asks it to reclaim.
 * For a storage space's structural budget (`OpenSpaceOptions.budget`: its startup reads, audits
 * and the transfers they make), which keeps the credit its work grew it by after that work frees
 * it, until its next charge grows it again. The governor counts a spillable grant's credit as
 * finite (it asks it back when a request does not fit), but this one had no reclaim callback, so
 * the ask returned nothing: after `checkIntegrity` its 76,731 B of idle credit were counted as
 * coming back, a bulk UPDATE's write path row read clamped its ask to them and waited forever
 * beside its own writer (60 rows of 5 MiB at the default cap). Its next charge grows it again.
 */
export function returnIdleOnReclaim(grant: Grant): void {
  grant.onReclaimRequest(() => {
    const idle = grant.held - grant.allocated - grant.loaned;
    if (idle > 0) grant.release(idle);
  });
}

/** Opens an owner holder chain on `governor`, which must check holder chains (a `Governor`). */
export function holderChain(governor: MemoryGovernor, label: string): HolderChain {
  if (governor.openHolderChain === undefined)
    throw new TypeError(`Holder growth "${label}" needs a governor that checks holder chains`);
  return governor.openHolderChain(label, "owner");
}

/**
 * Whether holder growth must report what it keeps (`NativeGrantGroupOptions.nameless`): test
 * builds, `MINNOW_REQUIRE_HOLDER_REPORTS=1` in a Node environment (vitest.config.ts), or
 * `globalThis.__MINNOW_REQUIRE_HOLDER_REPORTS__ === true`. Read once, at module load.
 */
const REQUIRE_HOLDER_REPORTS =
  (globalThis as { __MINNOW_REQUIRE_HOLDER_REPORTS__?: unknown })
    .__MINNOW_REQUIRE_HOLDER_REPORTS__ === true ||
  (globalThis as { process?: { env?: Record<string, string | undefined> } }).process?.env
    ?.MINNOW_REQUIRE_HOLDER_REPORTS === "1";

/**
 * Whether every hit of the knot check's cache (`Governor.#knotInputs`) also runs the whole safety
 * order and throws `KnotCacheInvariantError` when the order finds what the cache skipped: test
 * builds, `MINNOW_VERIFY_KNOT_CACHE=1` in a Node environment (vitest.config.ts), or
 * `globalThis.__MINNOW_VERIFY_KNOT_CACHE__ === true` (the browser lanes). A wrong cached "no knot"
 * is a stall; this makes every suite prove the cache's inputs are all the order reads. Read once,
 * at module load.
 */
const VERIFY_KNOT_CACHE =
  (globalThis as { __MINNOW_VERIFY_KNOT_CACHE__?: unknown }).__MINNOW_VERIFY_KNOT_CACHE__ ===
    true ||
  (globalThis as { process?: { env?: Record<string, string | undefined> } }).process?.env
    ?.MINNOW_VERIFY_KNOT_CACHE === "1";

/**
 * Test builds hold every owner's figure to `LentHoldings.retained`'s contract (never more than its
 * grants hold): `MINNOW_VERIFY_CACHED_BYTES=1` (every Vitest suite) or
 * `globalThis.__MINNOW_VERIFY_CACHED_BYTES__`.
 */
const VERIFY_OWNER_FIGURES =
  (globalThis as { __MINNOW_VERIFY_CACHED_BYTES__?: unknown }).__MINNOW_VERIFY_CACHED_BYTES__ ===
    true ||
  (globalThis as { process?: { env?: Record<string, string | undefined> } }).process?.env
    ?.MINNOW_VERIFY_CACHED_BYTES === "1";

/** Why a statement that has the room is refused: the owner's own work comes first and waits. */
export const BEHIND_OWN_WORK =
  "waits behind a flush or merge that waits for memory: retry once open transactions end and open cursors close";

/** A request that has the room, refused because it queues behind such work, which waits. */
export class BehindOwnWorkError extends MemoryAdmissionError {
  constructor(label: string, bytes: number, capacity: number) {
    super(label, bytes, capacity, BEHIND_OWN_WORK);
  }
}

/** A refusal beside what other statements hold, which fits once they end. */
export class BesideOthersError extends MemoryAdmissionError {
  constructor(label: string, bytes: number, capacity: number, reason: string = OTHER_WORK_HOLDS) {
    super(label, bytes, capacity, reason);
  }
}

/** An owner's figure above what its grants hold (test builds only): `LentHoldings.retained`. */
export class OwnerFigureContractError extends Error {
  readonly code = "MINNOW_OWNER_FIGURE_CONTRACT";
  constructor(figure: number, held: number) {
    super(
      `An owner's figure keeps ${String(figure)} bytes, above the ${String(held)} its grants hold`,
    );
    this.name = "OwnerFigureContractError";
  }
}

/** `owner.retained(pinned)`, held to its contract in test builds (`OwnerFigureContractError`). */
function retainedOf(owner: LentHoldings, pinned: number): number {
  const value = owner.retained(pinned);
  if (VERIFY_OWNER_FIGURES) {
    let held = 0,
      placed = 0;
    for (const grant of new Set(owner.grants))
      if (grant instanceof GrantImpl && !grant.closed) {
        held += grant.held;
        if (owner.retainedIn !== undefined)
          placed += Math.min(grant.held, Math.max(0, owner.retainedIn(grant, pinned)));
      }
    if (value > held) throw new OwnerFigureContractError(value, held);
    // Placed (`retainedIn`): its amounts sum to the figure.
    if (owner.retainedIn !== undefined && placed !== Math.max(0, value))
      throw new OwnerFigureContractError(value, placed);
  }
  return value;
}

/**
 * The knot ledger's opening state differs from the safety order's own (`VERIFY_KNOT_CACHE`): a
 * member's part kept past a change, or a total the order counts differently.
 */
export class StaleKnotLedgerError extends Error {
  readonly code = "MINNOW_STALE_KNOT_LEDGER";
  constructor(ledger: { used: number; loaned: number }, order: { used: number; loaned: number }) {
    super(
      `The knot ledger's state is stale: ${String(ledger.used)} used and ${String(ledger.loaned)} loaned kept, ${String(order.used)} and ${String(order.loaned)} from the order`,
    );
    this.name = "StaleKnotLedgerError";
  }
}

/**
 * The knot check's cache said "no knot" where the whole order finds one (`VERIFY_KNOT_CACHE`):
 * an input the order reads is missing from `#knotInputs`. A programming error, never a refusal.
 */
export class KnotCacheInvariantError extends Error {
  readonly code = "MINNOW_KNOT_CACHE_INVARIANT";
  constructor(blocked: readonly string[]) {
    super(
      `The knot check skipped a knot the safety order finds read eagerly (blocked: ${blocked.join(", ")}): an input it reads is not cached, or an owner's figure breaks LentHoldings.retained's contract`,
    );
    this.name = "KnotCacheInvariantError";
  }
}

/** Holder growth outside the checked holder-chain invariant (GOVERNOR-WAIT-POLICY point 6): a
 * programming error in the caller, raised before anything queues. */
export class HolderChainInvariantError extends Error {
  readonly code = "MINNOW_HOLDER_CHAIN_INVARIANT";
  readonly sqlState = "XX000";
  constructor(
    readonly label: string,
    reason: string,
  ) {
    super(`Holder growth "${label}" ${reason} (GOVERNOR-WAIT-POLICY point 6)`);
    this.name = "HolderChainInvariantError";
  }
}

/**
 * A progress loan (rule 5). `repay` returns its bytes; `free` them first: if they are still
 * allocated, `repay` throws and changes nothing, so it can be retried.
 */
export interface Loan {
  readonly bytes: number;
  repay(): void;
}

export interface Grant {
  readonly label: string;
  readonly spillable: boolean;
  /** Bytes held from the governor: minimum + growth + loan. */
  readonly held: number;
  /** Bytes allocated by the holder's buffers (≤ `held`). */
  readonly allocated: number;
  /** Bytes of the outstanding loan (0 when none): they leave only through `repay`. */
  readonly loaned: number;
  /** Rule 4. Never waits. */
  allocate(bytes: number): boolean;
  free(bytes: number): void;
  /** Adds held bytes (spillable grants only). Never waits. */
  tryGrow(bytes: number): boolean;
  /**
   * Compatibility admission for a read: evict cache, request reclaim, then wait for temporary
   * holders with cancellation. A fresh account may admit a complete step from the whole cap.
   * Retained input must use ReadStep, rather than wait here for another pinned minimum.
   * Does not allocate buffers; false only for a closed/synthetic account.
   */
  makeRoom?(bytes: number, signal?: AbortSignal): Promise<boolean>;
  /** Breaker growth at a boundary: await reclaimable holders only; false means spill.
   * Never waits for another execution's pinned/minimum memory, and never allocates.
   *
   * `required`: the statement fails without it (one row's expression, one value's bytes), so it
   * takes room that is free although other requests are queued. Work that can spill or take fewer
   * rows leaves it out: it stays behind them.
   */
  reclaimRoom?(bytes: number, signal?: AbortSignal, required?: boolean): Promise<boolean>;
  /**
   * Returns held bytes to the governor: only holdings beyond what is allocated and beyond the
   * outstanding loan. Loan-backed bytes leave only through `repay` (else `LoanBackedReleaseError`,
   * and nothing changes). Zero bytes can always be returned: that wakes who waits.
   */
  release(bytes: number): void;
  /** Rule 5. */
  borrow(bytes: number, signal?: AbortSignal): Promise<Loan>;
  /** The most a loan taken now could be: more is refused at once, however long it waited. */
  readonly lendable?: number | undefined;
  /**
   * Rule 7. Memory that comes back later is awaited only through the promise `callback` returns.
   * What it has not released when it returns anything else counts as kept. `required`: a running
   * statement fails without it (`reclaimRoom`), so it may also take what the holder keeps ready
   * for later work.
   */
  onReclaimRequest(callback: (bytes: number, required?: boolean) => unknown): void;
  /**
   * Memory the holder keeps while it does nothing (the write path between statements): asked for
   * whenever the growth (`tryGrow`) of a grant that `takesIdle` is refused, as the caches are, so
   * no sort, join or group goes to disk beside it. Synchronous: it returns what it can at once,
   * never waits, and never touches memory a running statement needs.
   */
  onIdleRequest?(callback: (bytes: number) => void): void;
  /**
   * The idle memory is not asked back until the task that runs now has ended: a step took or waited
   * for it and allocates it as soon as its promise is seen. A request that comes meanwhile asks
   * again after that. It is an end of its own, so a step that fails first keeps nothing.
   */
  keepForStep?(): void;
  /**
   * Its growth may take other holders' idle memory. Only for work that ends by itself: a cursor
   * keeps what it holds until its caller reads on, and a write beside it would then be refused.
   */
  takesIdle?: boolean;
  /** Rule 8. Idempotent. */
  close(): void;
}

/** A cache's side of the governor (rule 6). */
export interface EvictableCache {
  readonly evictableBytes: number;
  /** Names the cache in a stall report (test builds). */
  readonly label?: string;
  /** Evicts at least `bytes` if possible, releasing them through its handle (possibly at once). */
  evict(bytes: number): number;
  /**
   * When the entry `evict` would take next was last used (`performance.now()` milliseconds), so
   * the governor can evict across caches oldest first. Absent (or undefined): the cache is asked
   * before any cache that reports a time.
   */
  readonly oldestUnusedAt?: number | undefined;
  /**
   * Bytes the cache holds that no eviction returns and that nothing running here releases: only
   * an event from outside the governor does (a client closing its live query frees the records
   * its subscription keeps). The safety order (`Governor.#bank`) counts them as staying, never as
   * finite, so a wait only their release could serve is refused at once (GOVERNOR-WAIT-POLICY
   * point 5), and transient (`overCap` false): it fits once they are released. Never anything a
   * registered lifetime holding (`registerPermanent`) already counts. Absent: none.
   */
  readonly pinnedBytes?: number;
}

export interface MemoryGovernor {
  readonly capBytes: number;
  /**
   * Optional: the capacity a query should size its working set for, when less than the cap is
   * available to it (a native body query's root beside the writer). Sizing only; admission
   * and refusal use the cap.
   */
  readonly sizingBytes?: number;
  readonly reserveBytes: number;
  readonly usedBytes: number;
  readonly peakBytes: number;
  /**
   * Optional: the registered lifetime holdings (`registerPermanent`), held for good beside every
   * request (`Governor.usableCapacity`). Without it, a caller counts none.
   */
  readonly permanentBytes?: number;
  /** Subset of `permanentBytes` held only while browser storage is full (`LifetimeInGrants.passing`). */
  readonly passingBytes?: number;
  readonly loanedBytes?: number;
  readonly evictableCacheBytes?: number;
  /** What the registered caches hold until an outside event (`EvictableCache.pinnedBytes`). */
  readonly pinnedCacheBytes?: number;
  /** What parked cursors and other outside callers hold (`waitForCaller`). */
  readonly callerHeldBytes?: number;
  /** Bytes held by other active grants, parked cursors, and pinned caches outside `holdings`. */
  otherWorkHeldBytes?(holdings: WaitingHoldings): number;
  /** Bytes held by the unique open underlying grants in `grants` (never double-counting wrappers). */
  grantsHeldBytes?(grants: readonly Grant[]): number;
  admit(options: AdmitOptions): Promise<Grant>;
  /** One FIFO admission, then an atomic split. A zero-total group needs no shared capacity. */
  admitGroup(options: NativeGrantGroupOptions): Promise<readonly Grant[]>;
  /**
   * Registers holdings an owner keeps for its lifetime (non-spillable, never released on a
   * reclaim request: the native owner's scratch control). An admission whose need exceeds the
   * capacity less every registered permanent holding can never be served while they persist,
   * so it is refused at once with 53200, never left waiting; queued requests are re-checked when
   * registrations change. `label` names the holding in a stall report. Returns the
   * unregistration. Optional for wrapping governors.
   */
  registerPermanent?(
    bytes: () => number,
    label?: string,
    grant?: Grant,
    grantHoldings?: LifetimeInGrants,
  ): () => void;
  /**
   * The no-progress backstop. The governor refuses a wait that no finite holder's release could
   * ever serve (`#breakKnots`), which is only as exact as every holder's figure: a byte held for
   * good that some figure leaves out counts as finite, and the wait would never end. So while
   * requests wait, the governor also watches itself: when nothing moves for `QUIET_TICKS` ticks,
   * and nothing that runs could free memory for a waiting statement, that statement is refused
   * (53200). `owner` is the write path, the one holder whose work runs without a grant of its own.
   * Returns the unregistration. Optional for wrapping governors.
   */
  watchQuiet?(owner: QuietOwner): () => void;
  /**
   * Registers a statement's wait for something in this worker that is no request here: the
   * writer's own flush, or older readers to leave. What it waits for may wait for memory, so the
   * quiet watch must know of it: while it is registered, the statement that holds the writer's
   * turn waits too. It asks for nothing, so it is refused only when no request can be (`refuse`
   * gets a typed 53200). Returns the unregistration. Optional for wrapping governors.
   */
  waitForWork?(wait: WorkWait): () => void;
  /**
   * Registers work parked on an outside caller: a streaming result whose window of frames is full
   * (or whose last frames are posted) waits for its client to take them, and nothing running here
   * makes it go on. While registered, the open grants `grants` lists (read live) hold credit no
   * finite holder's release returns: the safety order counts them as staying, like a cache's
   * pinned bytes (`EvictableCache.pinnedBytes`), so a wait only their release could serve is
   * refused at once (GOVERNOR-WAIT-POLICY point 5), transient (`overCap` false: it fits once the
   * caller reads or closes the result), never left waiting for the abandoned-stream sweep; and
   * the quiet watch (`watchQuiet`) does not count them as running work. So does what its snapshot keeps from
   * release (`pins`, by identity, joined to the waiting statements' pins of its space): old row
   * versions a flush or rewrite left for it, which would otherwise look like finite memory beside
   * a paused cursor. Returns the unregistration
   * (idempotent). Optional for wrapping governors.
   */
  waitForCaller?(holdings: () => CallerHoldings): () => void;
  /**
   * A number that changes whenever the governor makes progress: credit taken or returned, a
   * request queued, served or withdrawn, or any grant allocated, freed or moved (what the test
   * builds' stall detector watches, `Governor.stallAfterMs`). Optional for wrapping governors.
   */
  readonly progressStamp?: number;
  /** Monotonic count of non-blocking growths refused for lack of room (observational only). */
  readonly refusedGrowths?: number;
  /**
   * Registers a holder chain (`HolderChain`): at most one `"writer"` chain is open per governor.
   * Optional for wrapping governors, which forward holder growth to the governor that checks it.
   */
  openHolderChain?(label: string, kind: HolderChain["kind"]): HolderChain;
  /**
   * GOVERNOR-WAIT-POLICY point 5: the most a request could ever be served while its statement
   * waits. Every finite holder is taken to have released (they return what they hold however long
   * the statement waits); what stays is the registered lifetime holdings and what the statement
   * keeps (`WaitingHoldings`). The holder growth queued ahead of the request is then run as the
   * drain runs it, in FIFO order with the drain's own room rule: each that fits is served and
   * returns the credit it names (`NativeGrantGroupOptions.returns`); one that never fits blocks
   * the request (0 or less). The result is the most that room rule then gives the request (the
   * cap, less the reserve for an ordinary request beside any loan). A waiting group carries it as
   * `NativeGrantGroupOptions.holdings`. With `unasked`, the statement's own spillable grants
   * count nothing: their reclaim, not yet asked, may return all they hold. Optional for wrapping
   * governors that never wait (a prepaid native body's).
   */
  servableNow?(own: WaitingHoldings, includesProgress?: boolean, unasked?: boolean): number;
  /** Whether any request waits in a queue (`Governor.queued`). */
  readonly queued?: boolean;
  /** Whether `bytes` could be admitted at once, without waiting (`Governor.canAdmitNow`). */
  canAdmitNow?(bytes: number, includesProgress: boolean): boolean;
  /** The turnstile before a credit-free writer takes the writer turn (`Governor.turnstile`). */
  turnstile?(signal?: AbortSignal): Promise<void> | null;
  /** A writer turn ended (`Governor.writerTurnEnded`). */
  writerTurnEnded?(idle: boolean): void;
  /** A facade's governor (a wrapper adding options to a session's admissions): per-governor
   * state, such as the phase idle pool, belongs to it (exec/preparation.ts `baseGovernor`). */
  readonly fronts?: MemoryGovernor;
  /** Moves idle ordinary credit within this owner. No allocation or global admission occurs. */
  transferCredit(source: Grant, target: Grant, bytes: number): boolean;
  /**
   * Synchronous admission for the point-read fast path: the grant when nothing is queued and the
   * minimum fits now (after evicting cache), else null; the caller then uses `admit`. It never
   * jumps a queued admission or loan and never asks other grants to reclaim.
   */
  tryAdmit(options: Omit<AdmitOptions, "signal">): Grant | null;
  /** Atomic fast-path pair admission (equivalent to admitting total and splitting credit). */
  tryAdmitPair?(
    first: Omit<AdmitOptions, "signal">,
    second: Omit<AdmitOptions, "signal">,
  ): readonly [Grant, Grant] | null;
  /**
   * Checks holder growth (`holdsCredit`) as an admission would, before a facade serves it from
   * credit of its own: the holder-chain invariant and, in test builds, that it reports what it
   * keeps (`REQUIRE_HOLDER_REPORTS`). Throws `HolderChainInvariantError`.
   */
  checkHolderGrowth?(options: {
    readonly label: string;
    readonly holdsCredit?: HolderChain;
    readonly holdings?: unknown;
    readonly returns?: unknown;
    readonly owner?: unknown;
    readonly nameless?: true;
  }): void;
  registerCache(cache: EvictableCache): {
    /**
     * False when there is no room, or while a request waits for memory. `ahead` takes what is free
     * even then: for a small, bounded charge that finishes work and is given back soon.
     */
    charge(bytes: number, ahead?: boolean): boolean;
    release(bytes: number): void;
    /** Transfers existing ordinary allocated bytes from this governor's live grant; no admission. */
    takeFrom?(source: unknown, bytes: number): boolean;
    /**
     * Stops asking this cache to evict (a cache that closes; release its bytes first). Optional:
     * a cache that lives as long as its governor need not call it.
     */
    unregister?(): void;
  };
  /**
   * Calls `listener` whenever memory was given back, whoever held it: for work that was refused and
   * waits in no queue here. A release of zero bytes gives none back. It runs inside the release, so
   * it may only take note. Returns the unregistration. Optional for wrapping governors.
   */
  watchFreed?(listener: () => void): () => void;
  /**
   * Notifies `onBlocked` with a transient `MemoryAdmissionError` whenever a queued holder-growth
   * request on `chain` (background owner work without `statementWaits`) cannot be served because
   * outside events (parked cursors, pinned cache) hold memory it needs and would fit once they
   * release. Checked immediately on registration and on each knot-check pass. Does not reject the
   * queued background request itself. Returns an unsubscribe callback.
   */
  watchOutsideBlock?(
    chain: HolderChain,
    onBlocked: (error: MemoryAdmissionError) => void,
  ): () => void;
  /**
   * The refusal for a statement that waits, holding `holdings`, for work of `chain`'s owner (a
   * flush), when that work's queued growth can never be served while the statement keeps them: the
   * two would wait for each other for good. Null while every such growth may still be served. Asked
   * without side effects; the queued growth stays, and is served once the statement unwinds.
   */
  ownerWorkBlocked?(chain: HolderChain, holdings: WaitingHoldings): MemoryAdmissionError | null;
}

/** What the quiet watch asks of the write path (`MemoryGovernor.watchQuiet`). */
export interface QuietOwner {
  /** Whether none of its storage operations is in flight. Its work holds no grant while it runs;
   * work that neither computes (`moved`) nor waits for storage waits for something here. */
  still(): boolean;
  /** A number that changes while work goes on that the governor does not see: a storage operation
   * started or settled, or long work resumed after a yield. */
  moved(): number;
  /** What stays held while the statement that holds the writer's turn waits; the writer's own when
   * none does. */
  keeps(): WaitingHoldings;
  /** Whether a statement or an open transaction holds the writer's turn. */
  taken(): boolean;
  /** Whether an open transaction holds it and runs no statement that writes: its caller's turn. */
  idleTransaction(): boolean;
}

/** A statement's wait that is no request (`MemoryGovernor.waitForWork`). */
export interface WorkWait {
  readonly label: string;
  /** Whether it waits for work in this worker now, not for another client's open transaction. */
  applies(): boolean;
  /** The bytes the work it waits for asks for, 0 when none is known. */
  bytes(): number;
  refuse(error: MemoryAdmissionError): void;
}

/** What a statement keeps held while one of its requests waits (`servableNow`). */
export interface WaitingHoldings {
  /** The statement's own grants: they stay held while it waits. */
  readonly grants: readonly Grant[];
  /** Another owner's holdings kept for the statement: its writer's, while it holds the turn. */
  readonly lent?: LentHoldings;
  /** Memory the statement's own snapshots keep from release (`Snapshot.blockedBytes`): none of
   * it returns while they stay open, so it stays while the statement waits. A figure: two
   * statements' figures count as disjoint. Not read when `pins` is given: the set's own union is
   * its figure then. For holders outside the engine and tests: an engine statement reports its
   * snapshots by identity (`StatementHoldings`). */
  readonly pinned?: () => number;
  /**
   * Bytes the statement keeps outside any grant and any snapshot that no other statement shares
   * (a portable snapshot load's exclusive retained input): counted on their own, in no owner.
   */
  readonly retainedInput?: () => number;
  /**
   * The same memory by identity (`PinSet`): pins of one space count together, each held object
   * once, however many waiting statements keep it (e.g. two snapshots keeping one hold).
   */
  readonly pins?: () => PinSet;
}

/**
 * What an engine statement keeps while it waits (`StatementImpl.waitingHoldings`,
 * `QueryRuntime.waitingHoldings`): its snapshots' pins by identity only, never a figure, so the
 * governor counts a hold two statements keep once.
 */
export interface StatementHoldings extends WaitingHoldings {
  readonly pinned?: never;
  readonly retainedInput?: never;
}

/**
 * What a set of snapshots keeps from release, by identity: the governor counts the sets of one
 * space together (`PinSpace.union`), so a hold that several waiting statements keep counts once.
 */
export interface PinSet {
  readonly space: PinSpace;
}

/** The part of a registered lifetime holding that lies in shared grants (`registerPermanent`). */
export interface LifetimeInGrants {
  readonly grants?: readonly Grant[];
  readonly bytes: () => number;
  /**
   * Of the registered bytes, those that stay only until an event outside this page: rows that full
   * browser storage cannot take. Nothing running here returns them, so they are lifetime holdings,
   * but a request that fits without them is refused as transient (`overCap` false).
   */
  readonly passing?: () => number;
}

/** What work parked on an outside caller holds (`MemoryGovernor.waitForCaller`), read live. */
export interface CallerHoldings {
  /** Its grants (closed and foreign grants are skipped). */
  readonly grants: Iterable<Grant>;
  /** What its snapshot keeps from release, by identity (as `WaitingHoldings.pins`). */
  readonly pins?: () => PinSet;
}

/** Where pins lie: a write engine's readers and state pins (`LentHoldings.pins`). */
export interface PinSpace {
  /**
   * What `sets` (all of this space) keep from release together, each held object once: never
   * more than the sum of each set alone, never less than the largest. Read only; no side effects.
   */
  union(sets: readonly PinSet[]): number;
  /**
   * A number that changes whenever any union of this space may answer differently: of any sets,
   * not only of each alone (the knot check's cache keys on it with each member's set by identity,
   * so a change in overlap alone invalidates a cached "no knot"). Without it, the
   * knot check is never cached while a statement waits with a pin of this space.
   */
  version?(): number;
}

/** An owner's holdings kept for the statement that holds its turn (the writer's). */
export interface LentHoldings {
  /**
   * The space whose pins lie in these grants (the writer's: its readers' holds and state pins
   * are retired rows, run readers and roots it keeps): a waiting statement's pins of this space
   * leave this owner's figure, wherever the statement waits.
   */
  readonly pins?: PinSpace;
  readonly grants: readonly Grant[];
  /**
   * The bytes of `grants`, beyond the owner's registered lifetime holding and beyond `pinned`
   * (the statement's `WaitingHoldings.pinned`, which these grants hold too: retired rows and run
   * readers kept for its snapshots), that stay held however long the statement waits. The rest is
   * finite: a flush, a snapshot's close or the owner's reclaim frees it. Never more than stays,
   * and never more than `grants` hold (test builds throw `OwnerFigureContractError` on a figure
   * above them).
   * The owner's own work queued as holder growth (a flush's, a merge's) is not finite by itself:
   * `servableNow` runs the queue, and that work returns credit only once served
   * (`NativeGrantGroupOptions.returns`).
   *
   * In `pinned` it is either constant or `max(0, A − pinned)` for one `A` while nothing else
   * changes (the engine's writer figure is one or the other). The safety order relies on it: a
   * statement leaving lowers the pins in the figure, and pins plus figure never grow then; and the
   * knot check's cache reads it only at 0 and at all the pins that lie in it, which then decide
   * it at every other pin.
   */
  retained(pinned: number): number;
  /**
   * The same figure, placed: how many bytes of `grant`
   * stay, at the same `pinned`. The amounts over `grants` sum to `retained(pinned)` (test builds
   * throw `OwnerFigureContractError` otherwise). With it, the bound counts the owner's figure less
   * its share in grants a statement or a queued holder keeps (counted whole there): exact. Without
   * it, no figure says where it lies, and it counts beside those grants as far as the owner's other
   * grants hold it (`min(figure, outside)`): never above what can come back, sometimes early.
   *
   * Its amounts have no stated shape in `pinned` (unlike `retained`'s): no two reads decide them
   * at the pins the safety order reads as members leave, so the knot check never caches an order
   * beside an owner that places (a placement can change between 0 and the full pins).
   */
  retainedIn?(grant: Grant, pinned: number): number;
}

/** One grant queued holder growth holds, and what of it its work returns (`returns`). */
export interface WorkReturn {
  readonly grant: Grant;
  /** At most what the grant holds. */
  readonly bytes: number;
}

/** Named parts of one complete minimum. Each part remains a normal native grant. */
export interface NativeGrantGroupOptions {
  /** Shared idle native credit, usable by every earlier FIFO admission head. */
  readonly idleCredit?: Grant;
  readonly label: string;
  readonly grants: ReadonlyArray<{
    readonly label: string;
    readonly minimumBytes: number;
    readonly spillable: boolean;
  }>;
  readonly signal?: AbortSignal;
  /**
   * The signal ends a wait only (for example, an import's reopen after its caller cancelled): an
   * admission that fits when it is made is served even when the signal has already
   * aborted, one served before the abort arrives is kept, and one still queued when it arrives is
   * withdrawn with its reason, at that moment. The governor decides which, not a timer.
   */
  readonly endsWaitOnly?: true;
  /** The total includes private progress credit; its consumers never need the shared reserve. */
  readonly includesProgress?: boolean;
  /**
   * What the requesting statement keeps held while this group waits: its bound is
   * `servableNow(holdings)` (GOVERNOR-WAIT-POLICY point 5). A group above its bound is refused
   * with 53200 wherever it sits in its queue, never left waiting. Every queued group is checked on
   * every drain, the one that queues it included (before it waits), with its own spillable grants
   * counting nothing (their reclaim is not asked yet); at the head, after that drain's reclaim
   * requests have completed, it is checked against all its holdings. The bound grows as finite
   * holders release and shrinks when an owner's own work ends and its holdings become exactly
   * known (a writer's flush or merge: `LentHoldings.retained`); the owner wakes the queue then.
   * Groups within their bound keep their FIFO order.
   */
  readonly holdings?: () => WaitingHoldings;
  /**
   * The caller holds credit it cannot release until this is served (a native root's retained
   * base; the writer's floors inside a native step): holder growth from this registered chain.
   * It is served before every queued new admission, as soon as it fits (FIFO among holders), so a
   * holder never waits behind a request that only its own release could serve. Set explicitly;
   * never inferred. The chain is checked (`HolderChain`).
   */
  readonly holdsCredit?: HolderChain;
  /**
   * Holder growth only: the grants this growth's work holds while it waits (it cannot release
   * them before it is served) and, of each, the bytes it returns once it is served and finishes
   * (a flush's or merge's accounts, above the floors the owner keeps). `servableNow` counts what
   * a queued holder holds as kept until it is served, and credits each grant once however many
   * queued requests name it. A holder that names neither this nor an owner (its own `owner`, or
   * its chain's `HolderChain.holdings`) holds credit nobody named: it is served in the safety
   * order only once it fits beside what is held now.
   */
  readonly returns?: () => readonly WorkReturn[];
  /**
   * Holder growth that reports nothing of what it keeps, on purpose (an external holder): it holds
   * credit nobody named, counted conservatively. Test builds (`MINNOW_REQUIRE_HOLDER_REPORTS=1`,
   * set for every suite) refuse holder growth that reports nothing without saying so, as an
   * invariant error, so the suite proves every engine holder reports (memory/README.md "Holder
   * inventory").
   */
  readonly nameless?: true;
  /**
   * Holder growth only: owner work a statement waits for (its commit's preparation). Like all
   * owner work it is not a member of a knot. But when it cannot be served even once every finite
   * holder has released, and it would fit without the memory held for outside events (cursors
   * waiting for their caller, `waitForCaller`; the caches' pinned bytes), it is refused at once,
   * transient (`overCap: false`), rather than left waiting for those events: the statement fails
   * and its caller can read its cursor on. Other owner work (a flush, a merge) waits for them.
   */
  readonly statementWaits?: true;
  /**
   * Holder growth only: the owner's holdings its work holds while it waits, as the owner lends
   * them to a statement holding its turn (`LentHoldings`: its grants, and `retained(pinned)`, what
   * they keep beyond the owner's registered lifetime holding and a waiting statement's pins
   * inside them). Waiting statements count each owner once by that one figure, whether the owner
   * is lent to them or holds it only through its queued growth.
   */
  readonly owner?: LentHoldings;
  /**
   * Called synchronously when the request leaves its queue (served, cancelled, refused or its
   * grant closed), before the drain goes on and before its promise settles: an owner's record of
   * its queued work leaves with it. If it throws when the request is served, the request is
   * refused, typed (`GovernorCallbackError`; nothing was taken) and the drain goes on; when it
   * leaves otherwise, the request's own reason stands.
   */
  readonly onLeave?: () => void;
}

/**
 * A caller's governor callback (`holdings`, `returns`, `onLeave`) threw inside the drain: its own
 * request is refused with this (SQLSTATE XX000, the error it threw as `cause`), unless what it
 * threw already carries a SQLSTATE, which is kept. The drain goes on.
 */
export class GovernorCallbackError extends Error {
  readonly code = "MINNOW_GOVERNOR_CALLBACK";
  readonly sqlState = "XX000";
  constructor(label: string, callback: string, cause: unknown) {
    super(`The ${callback} callback of "${label}" threw`, { cause });
    this.name = "GovernorCallbackError";
  }
}

function callbackFault(label: string, callback: string, error: unknown): unknown {
  return typeof (error as { sqlState?: unknown } | null)?.sqlState === "string"
    ? error
    : new GovernorCallbackError(label, callback, error);
}

/** A grant's identity as a number, for keying an owner by its set of grants (`ownerKey`). */
const grantIds = new WeakMap<Grant, number>();
let nextGrantId = 0;
function grantId(grant: Grant): number {
  let id = grantIds.get(grant);
  if (id === undefined) grantIds.set(grant, (id = nextGrantId++));
  return id;
}

/**
 * One owner is one set of grants, whichever object reports it and in whatever order: two owners
 * that share a grant are still two (keying by only the first grant would collapse two owners
 * sharing a bookkeeping grant into one figure). A value compared with `===`
 * across drains (the ledger's `lentKey`).
 */
function ownerKey(owner: LentHoldings): unknown {
  const grants = owner.grants;
  if (grants.length === 0) return owner instanceof OwnerAsRead ? owner.source : owner;
  const first = grants[0];
  if (grants.length === 1 && first !== undefined) return grantId(first);
  const ids = [...new Set(grants)].map(grantId);
  return ids.length === 1 ? ids[0] : ids.sort((x, y) => x - y).join();
}

/**
 * An owner as one pass of the order reads it: its grant list read once,
 * guarded, where it is first read (`guardedHoldings`, `#ownerOf`, `#allFit`); every later reader
 * (the order, the ledger, the knot check's inputs, `ownerKey`) sees that list, never the getter
 * again. A list that throws on a later read cannot escape through an unrelated release.
 */
class OwnerAsRead implements LentHoldings {
  readonly pins?: PinSpace;
  readonly retainedIn?: (grant: Grant, pinned: number) => number;
  constructor(
    readonly source: LentHoldings,
    readonly grants: readonly Grant[],
  ) {
    if (source.pins !== undefined) this.pins = source.pins;
    if (source.retainedIn !== undefined)
      this.retainedIn = (grant, pinned) => source.retainedIn?.(grant, pinned) ?? 0;
  }
  retained(pinned: number): number {
    return this.source.retained(pinned);
  }
}

/** The last wrapper of each owner, reused while its grant list is the same array. */
const ownersAsRead = new WeakMap<LentHoldings, OwnerAsRead>();

/** `owner` with `grants` (just read from it, guarded) as its list for this pass. */
function asRead(owner: LentHoldings, grants: readonly Grant[]): OwnerAsRead {
  if (owner instanceof OwnerAsRead) return owner;
  const last = ownersAsRead.get(owner);
  if (last?.grants === grants) return last;
  const read = new OwnerAsRead(owner, grants);
  ownersAsRead.set(owner, read);
  return read;
}

/**
 * An owner whose grant a waiting statement or a queued holder also keeps reported only its figure:
 * it must place it (`LentHoldings.retainedIn`), or the
 * bound can only guess. Test builds (`REQUIRE_HOLDER_REPORTS`) refuse the requests that keep its
 * grants with this; production counts the figure beside the kept grants (never above what can
 * come back). SQLSTATE XX000.
 */
export class OwnerPlacementRequiredError extends Error {
  readonly code = "MINNOW_OWNER_PLACEMENT_REQUIRED";
  readonly sqlState = "XX000";
  constructor(label: string) {
    super(
      `"${label}" is judged beside an owner that lists a grant kept elsewhere and does not place ` +
        "its figure by account (LentHoldings.retainedIn)",
    );
    this.name = "OwnerPlacementRequiredError";
  }
}

/** An owner's share of its figure in `grants` (each kept by a member), at `pinned`; null when it
 * does not place its figure (`LentHoldings.retainedIn`) or the placement threw. With grants kept
 * elsewhere, bytes outside them and no placement, test builds throw
 * `OwnerPlacementRequiredError` (the contract). */
function placedShare(
  owner: LentHoldings,
  grants: readonly Grant[],
  pinned: number,
  label: string,
  /** Bytes in the owner's other open grants: with none, the figure can only lie in `grants`. */
  outside: number,
): number | null {
  if (owner.retainedIn === undefined) {
    // Ambiguous only beside a kept grant that holds bytes: with none, the figure lies outside.
    if (REQUIRE_HOLDER_REPORTS && outside > 0 && grants.some((grant) => grant.held > 0))
      throw new OwnerPlacementRequiredError(label);
    return null;
  }
  // A placement that throws refuses, typed, as every other callback does rather than counting
  // unplaced silently.
  try {
    let share = 0;
    for (const grant of grants)
      share += Math.min(grant.held, Math.max(0, owner.retainedIn(grant, pinned)));
    return share;
  } catch (error) {
    throw callbackFault(label, "owner retainedIn", error);
  }
}

/** What an owner keeps beside the grants members keep: its figure less its placed share there,
 * else as far as its other open grants hold it (`min(figure, outside)`). */
function keptBeside(figure: number, share: number | null, outside: number): number {
  return share === null
    ? Math.min(figure, outside)
    : Math.max(0, Math.min(figure - share, outside));
}

export class ValueTooLargeError extends MinnowError {
  readonly code = "MINNOW_VALUE_TOO_LARGE";
  constructor(bytes: number, reserve: number) {
    super(`A ${String(bytes)}-byte value exceeds the memory reserve of ${String(reserve)} bytes`);
    this.name = "ValueTooLargeError";
  }
}

export class LoanBackedReleaseError extends Error {
  readonly code = "MINNOW_LOAN_BACKED_RELEASE";
  constructor(label: string, bytes: number, releasable: number) {
    super(
      `${label} cannot release ${String(bytes)} bytes: only ${String(releasable)} are not allocated or loan-backed (repay the loan instead)`,
    );
    this.name = "LoanBackedReleaseError";
  }
}

export class GrantClosedError extends Error {
  readonly code = "MINNOW_GRANT_CLOSED";
  constructor(label: string) {
    super(`Memory grant ${label} is closed`);
    this.name = "GrantClosedError";
  }
}

/**
 * What `sets` (all of `space`) keep together, each held object once; a union that throws counts
 * each set alone (never less than the union). Each set's own union was read when its
 * statement joined (`guardedHoldings`: one that threw was refused, typed); one that throws only
 * now counts as more than any cap, never as nothing (counting 0 would give a larger bound and
 * allow a stall).
 */
function unionValue(space: PinSpace, sets: readonly PinSet[]): number {
  try {
    return Math.max(0, space.union(sets));
  } catch {
    let sum = 0;
    for (const set of sets)
      try {
        sum += Math.max(0, space.union([set]));
      } catch {
        return Infinity;
      }
    return sum;
  }
}

/** What a room check reads: held bytes, the loans among them, unused private idle credit. */
interface RoomState {
  readonly used: number;
  readonly loaned: number;
  readonly idle: number;
}

/**
 * The drain's room rule (`Governor.#missing`), over a state: the bytes missing for `bytes` more
 * from `used`, with `loaned` out on loans and `idle` unused private idle credit. Every request
 * must fit the cap; one that is not `whole` (a loan or a private-progress group is) must also fit
 * `cap − reserve`, where loans and idle credit do not count. `servableNow` applies the same rule
 * to the state a waiting statement could reach, so its bound and the drain cannot disagree.
 */
function roomShortfall(
  governor: { readonly capBytes: number; readonly reserveBytes: number },
  state: RoomState,
  bytes: number,
  whole: boolean,
): number {
  const total = state.used + bytes - governor.capBytes;
  if (whole) return total;
  return Math.max(
    total,
    state.used - state.loaned - state.idle + bytes - (governor.capBytes - governor.reserveBytes),
  );
}

/** The most `roomShortfall` lets one request of that class take from `state`. */
function roomMost(
  governor: { readonly capBytes: number; readonly reserveBytes: number },
  state: RoomState,
  whole: boolean,
): number {
  const physical = governor.capBytes - state.used;
  if (whole) return physical;
  return Math.min(
    physical,
    governor.capBytes - governor.reserveBytes - (state.used - state.loaned - state.idle),
  );
}

/** The tiers, in serving order below loans and reads (GOVERNOR-WAIT-POLICY). */
const TIER_MAINTENANCE = 0,
  TIER_SESSION = 1,
  TIER_ADMISSION = 2;

/** A waiting statement in the safety order (`Governor.#bank`). */
interface Member {
  readonly request: Request | null;
  readonly holdings: WaitingHoldings;
  readonly demand: number;
  readonly whole: boolean;
  readonly unasked: boolean;
  readonly tier: number;
  /** Arrival order: the youngest member of a knot is refused. */
  readonly seq: number;
  /**
   * Grants its own work names in `returns` (a queued holder that also reports its statement's
   * holdings): held by it while it waits, as a job holds what it names.
   */
  readonly named?: readonly Grant[];
}

/** The key a parked work's pins join a union under in the safety order (copied per set). */
const PARKED_MEMBER: Member = {
  request: null,
  holdings: { grants: [] },
  demand: 0,
  whole: false,
  unasked: false,
  tier: TIER_SESSION,
  seq: -1,
};

/**
 * A waiting statement's holdings as the safety order reads them: its pin read once,
 * its lent owner's figure guarded. A throw is reported (`fault`) and the holdings are not used.
 */
function guardedHoldings(
  holdings: WaitingHoldings,
): { readonly holdings: WaitingHoldings } | { readonly fault: unknown; readonly callback: string } {
  let pinned: number, input: number;
  let set: PinSet | undefined;
  // By identity (`pins`): the set read once and its own union as its figure. A throwing `pins` or
  // union is this request's typed refusal (never an escape or 0), and every reader of the figure
  // (`#keeps` included) sees the identity pin.
  let callback = "pins";
  try {
    set = holdings.pins?.();
    if (set === undefined) callback = "pinned";
    pinned = set === undefined ? (holdings.pinned?.() ?? 0) : Math.max(0, set.space.union([set]));
    callback = "retainedInput";
    input = Math.max(0, holdings.retainedInput?.() ?? 0);
  } catch (fault) {
    return { fault, callback };
  }
  const source = holdings.lent;
  let lent: LentHoldings | undefined;
  if (source !== undefined) {
    // Its grant list may be computed when read (the engine's writer reads its accounts live): a
    // throw is this request's typed refusal, never an escape through an unrelated release.
    // Read once so every later reader sees this list (`OwnerAsRead`).
    let read: LentHoldings;
    try {
      read = asRead(source, source.grants);
    } catch (fault) {
      return { fault, callback: "owner grants" };
    }
    lent = read;
    try {
      // Only whether it throws matters here: its readers ask for it at the pins they count.
      read.retained(pinned);
    } catch (fault) {
      return { fault, callback: "lent retained" };
    }
  }
  return {
    holdings:
      set === undefined
        ? new GuardedHoldings(holdings.grants, lent, pinned, input)
        : new GuardedPinHoldings(holdings.grants, lent, pinned, input, set),
  };
}

/**
 * `guardedHoldings`' result: the values read once, behind methods on the prototype, avoiding a
 * spread and three closures per waiting member per drain.
 */
class GuardedHoldings implements WaitingHoldings {
  readonly lent?: LentHoldings;
  constructor(
    readonly grants: readonly Grant[],
    lent: LentHoldings | undefined,
    readonly figure: number,
    readonly input: number,
  ) {
    if (lent !== undefined) this.lent = lent;
  }
  pinned(): number {
    return this.figure;
  }
  retainedInput(): number {
    return this.input;
  }
}

/** The same, with a pin reported by identity (its set read once). */
class GuardedPinHoldings extends GuardedHoldings {
  constructor(
    grants: readonly Grant[],
    lent: LentHoldings | undefined,
    figure: number,
    input: number,
    readonly set: PinSet,
  ) {
    super(grants, lent, figure, input);
  }
  pins(): PinSet {
    return this.set;
  }
}

/** Whether two `#knotInputs` are the same, number by number. */
function sameInputs(a: readonly number[], b: readonly number[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

/** What the knot check's ledger (`KnotLedger`) reads of the governor. */
interface LedgerContext {
  /** Open and of this governor. */
  readonly open: (grant: Grant) => grant is GrantImpl;
  /** Idle credit any request may adopt (never kept). */
  readonly idle: (grant: GrantImpl) => boolean;
}

/** One member's part of the ledger: what it keeps, by identity. */
interface LedgerEntry {
  epoch: number;
  /** Its kept grants, as `#bank`'s `join` counts them (each once). */
  grants: readonly GrantImpl[];
  set: PinSet | undefined;
  /** Its pin reported as a figure (`pinned`, without a set). */
  pinned: number;
  input: number;
  /** Its lent owner's key (`ownerKey`). */
  lentKey: unknown;
  tier: number;
}

/**
 * The knot check's per-member reuse: what every
 * waiting member keeps, kept across drains by identity. A member whose inputs (its kept grants, pin
 * set, figure pin, retained input, lent owner and tier) are the same as at the last check is not
 * read into the totals again; one that changed is taken out and added again. Values are read at
 * every check: each kept grant's `held` and `loan`, each pin space's union (again only when its
 * members or its `PinSpace.version` changed, or it has no version), and each owner's figure.
 * `state` is then `#bank`'s opening state (every job still queued), from which the knot check
 * decides that everyone fits beside everything kept at once (`Governor.#allFit`).
 */
class KnotLedger {
  readonly #entries = new Map<Request, LedgerEntry>();
  readonly #refs = new Map<GrantImpl, number>();
  readonly #spaces = new Map<
    PinSpace,
    { readonly sets: Map<Request, PinSet>; version: number | undefined; value: number | null }
  >();
  readonly #plainIn = new Map<unknown, number>();
  #plain = 0;
  #inputs = 0;
  #epoch = 0;
  readonly #scratch: GrantImpl[] = [];
  readonly #unions = new Map<PinSpace, number>();
  /** Members read into the totals at the last `sync` (new or changed). */
  rejudged = 0;

  constructor(private readonly ctx: LedgerContext) {}

  /** Lets go of every member (nothing waits). */
  clear(): void {
    if (this.#entries.size === 0 && this.#unions.size === 0) return;
    this.#entries.clear();
    this.#refs.clear();
    this.#spaces.clear();
    // Clear the last check's unions so their spaces are not retained past the clear.
    this.#unions.clear();
    this.#plainIn.clear();
    this.#plain = 0;
    this.#inputs = 0;
  }

  /** Brings the totals to `members` (`#members`), re-reading only those whose inputs changed. */
  sync(members: readonly Member[]): void {
    const epoch = ++this.#epoch;
    this.rejudged = 0;
    for (const member of members) {
      const request = member.request;
      if (request === null) continue;
      const scratch = this.#counted(member);
      const set = member.holdings.pins?.();
      const pinned = set === undefined ? (member.holdings.pinned?.() ?? 0) : 0;
      const input = Math.max(0, member.holdings.retainedInput?.() ?? 0);
      const lent = member.holdings.lent;
      const lentKey = lent === undefined ? null : ownerKey(lent);
      const entry = this.#entries.get(request);
      if (
        entry !== undefined &&
        entry.set === set &&
        entry.pinned === pinned &&
        entry.input === input &&
        entry.lentKey === lentKey &&
        entry.tier === member.tier &&
        sameGrants(entry.grants, scratch)
      ) {
        entry.epoch = epoch;
        continue;
      }
      if (entry !== undefined) this.#remove(request, entry);
      this.#add(request, {
        epoch,
        grants: [...scratch],
        set,
        pinned,
        input,
        lentKey,
        tier: member.tier,
      });
      this.rejudged += 1;
    }
    for (const [request, entry] of this.#entries)
      if (entry.epoch !== epoch) this.#remove(request, entry);
  }

  /** A member's kept grants, as `#bank`'s `join` counts them, into the scratch array. */
  #counted(member: Member): readonly GrantImpl[] {
    const out = this.#scratch;
    out.length = 0;
    const { open, idle } = this.ctx;
    for (const grant of member.holdings.grants) {
      if (
        open(grant) &&
        !(member.unasked && grant.spillable) &&
        !idle(grant) &&
        !out.includes(grant)
      )
        out.push(grant);
    }
    const named = member.named;
    if (named !== undefined) {
      const own = member.holdings.lent?.grants;
      for (const grant of named)
        if (open(grant) && !idle(grant) && !(own?.includes(grant) ?? false) && !out.includes(grant))
          out.push(grant);
    }
    return out;
  }

  #attribute(entry: LedgerEntry, sign: 1 | -1): void {
    if (entry.pinned === 0) return;
    if (entry.lentKey !== null)
      this.#plainIn.set(
        entry.lentKey,
        (this.#plainIn.get(entry.lentKey) ?? 0) + sign * entry.pinned,
      );
  }

  #add(request: Request, entry: LedgerEntry): void {
    this.#entries.set(request, entry);
    for (const grant of entry.grants) this.#refs.set(grant, (this.#refs.get(grant) ?? 0) + 1);
    if (entry.set !== undefined) {
      let space = this.#spaces.get(entry.set.space);
      if (space === undefined)
        this.#spaces.set(
          entry.set.space,
          (space = { sets: new Map(), version: undefined, value: null }),
        );
      space.sets.set(request, entry.set);
      space.value = null;
    }
    this.#plain += entry.pinned;
    this.#inputs += entry.input;
    this.#attribute(entry, 1);
  }

  #remove(request: Request, entry: LedgerEntry): void {
    this.#entries.delete(request);
    for (const grant of entry.grants) {
      const refs = (this.#refs.get(grant) ?? 1) - 1;
      if (refs > 0) this.#refs.set(grant, refs);
      else this.#refs.delete(grant);
    }
    if (entry.set !== undefined) {
      const space = this.#spaces.get(entry.set.space);
      if (space?.sets.delete(request) === true) {
        space.value = null;
        if (space.sets.size === 0) this.#spaces.delete(entry.set.space);
      }
    }
    this.#plain -= entry.pinned;
    this.#inputs -= entry.input;
    this.#attribute(entry, -1);
  }

  /** Whether a grant is kept by a member (counted with it, never in an owner's figure too). */
  kept(grant: Grant): boolean {
    return grant instanceof GrantImpl && this.#refs.has(grant);
  }

  /** The members' pin sets of `space` (`sync`ed). */
  setsOf(space: PinSpace): readonly PinSet[] {
    const entry = this.#spaces.get(space);
    return entry === undefined ? [] : [...entry.sets.values()];
  }

  /**
   * What the members keep, values read now: their grants (each once), figure pins, retained input
   * and unions (`members`' spaces); and the figure pins in each lent owner.
   */
  totals(): {
    used: number;
    loaned: number;
    readonly unions: ReadonlyMap<PinSpace, number>;
    readonly plainIn: ReadonlyMap<unknown, number>;
  } {
    let used = this.#plain + this.#inputs,
      loaned = 0;
    for (const grant of this.#refs.keys())
      if (this.ctx.open(grant)) {
        used += grant.held;
        loaned += grant.loan;
      }
    const unions = this.#unions;
    unions.clear();
    for (const [space, entry] of this.#spaces) {
      const version = space.version?.();
      if (entry.value === null || version === undefined || version !== entry.version) {
        entry.value = unionValue(space, [...entry.sets.values()]);
        entry.version = version;
      }
      unions.set(space, entry.value);
      used += entry.value;
    }
    return { used, loaned, unions, plainIn: this.#plainIn };
  }
}

/** Two kept-grant lists, element by element. */
function sameGrants(a: readonly GrantImpl[], b: readonly GrantImpl[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

/**
 * Times a session request may be served past a waiting new admission that does not need the
 * session's credit, before that admission goes first (bounded fairness, GOVERNOR-WAIT-POLICY).
 */
export const SESSION_BYPASS_LIMIT = 2;

/**
 * Writer turns that may complete while a new admission waits at the head of its queue before new
 * credit-free writers wait at the turnstile (`Governor.turnstile`; bounded fairness).
 */
export const WRITER_TURN_LIMIT = 2;

/**
 * The admission options under which `signal` ends only a wait (`AdmitOptions.endsWaitOnly`): to
 * spread into an admission (an import's reopen after its caller cancelled).
 */
export function waitOnly(signal: AbortSignal | undefined): {
  readonly signal?: AbortSignal;
  readonly endsWaitOnly?: true;
} {
  return signal === undefined ? {} : { signal, endsWaitOnly: true };
}

function abortReason(signal: AbortSignal | undefined): Error {
  const reason: unknown = signal?.reason;
  return reason instanceof Error ? reason : new Error("Aborted", { cause: reason });
}

function checkSignal(signal: AbortSignal | undefined): void {
  if (signal?.aborted === true) throw abortReason(signal);
}

/** `Governor.#leave`'s result when `onLeave` did not throw. */
const NO_FAULT = Symbol("no fault");

interface Request {
  readonly bytes: number;
  /** Null for an admission (a new grant is made). */
  readonly grant: GrantImpl | null;
  readonly label: string;
  readonly spillable: boolean;
  readonly loan: boolean;
  readonly resolve: (grant: GrantImpl) => void;
  readonly reject: (reason: unknown) => void;
  readonly detach: () => void;
  readonly asked: Set<GrantImpl>;
  /** Whether a reclaim pass for this request has completed (`#members`, `unasked`). */
  reclaimTried: boolean;
  readonly readRoom: number | null;
  readonly pending: Set<Promise<void>>;
  readonly includesProgress: boolean;
  readonly parts: NativeGrantGroupOptions["grants"] | null;
  /** `NativeGrantGroupOptions.holdings`: its bound is checked while it waits. */
  readonly holdings: (() => WaitingHoldings) | null;
  /** `NativeGrantGroupOptions.returns`. */
  readonly returns?: () => readonly WorkReturn[];
  /** `NativeGrantGroupOptions.owner`. */
  readonly owner?: LentHoldings;
  /** The holder chain of holder growth (`holdsCredit`). */
  readonly chain?: HolderChain;
  /** `NativeGrantGroupOptions.statementWaits`. */
  readonly statementWaits?: true;
  /** `NativeGrantGroupOptions.onLeave`. */
  readonly onLeave?: () => void;
  /** Its signal aborted, outside the first attempt an `endsWaitOnly` admission gets. */
  readonly aborted: () => boolean;
  /** Withdraws it with its signal's reason. */
  readonly withdraw: () => void;
  /** Arrival order (`Governor.#bank`: the youngest member of a knot is refused). */
  readonly seq: number;
  /** At the head of the admissions: session requests served past it (`SESSION_BYPASS_LIMIT`). */
  bypassed: number;
  /** Session tier: times a younger session request was served past it (aging). */
  passed: number;
  /** At the head of the admissions: writer turns completed while it waited (`WRITER_TURN_LIMIT`). */
  turns: number;
}

/** A growth observer (Governor.observeGrowth) tried to change grant or governor state. */
export class GrowthObserverReentryError extends Error {
  readonly code = "MINNOW_GROWTH_OBSERVER_REENTRY";
  constructor() {
    super("A growth observer may only read: it called a grant or governor mutator");
    this.name = "GrowthObserverReentryError";
  }
}

/**
 * Test builds only (`Governor.observeHoldings` set when the grant is created): turns the grant's
 * `held` field into an accessor that reports every change. `held` already includes an outstanding
 * loan (a served loan raises it, repaying lowers it), so `loan` is not observed: reporting both
 * would count a loan twice. Production grants keep plain fields: the governor's allocate, free,
 * growth and release paths pay nothing for the hook.
 */
function observeHoldings(grant: GrantImpl): void {
  let value = grant.held;
  Object.defineProperty(grant, "held", {
    configurable: true,
    enumerable: true,
    get: () => value,
    set: (bytes: number) => {
      const delta = bytes - value;
      value = bytes;
      if (delta !== 0) Governor.observeHoldings?.(grant, delta);
    },
  });
}

/** Serial numbers of grants (`GrantImpl.serial`): never reused. */
let grantSerials = 0;

class GrantImpl implements Grant {
  /** Its identity as a number (the knot check's inputs, `Governor.#knotInputs`). */
  readonly serial = ++grantSerials;
  group: readonly GrantImpl[] | null = null;
  /** A grant carved from held credit returns its bytes there while that credit is open. */
  parent: GrantImpl | null = null;
  /** Called after this grant's holdings grow (Governor.observeGrowth). */
  grown: (() => void) | null = null;
  /** Holdings grew during the current operation; the observer runs once it completes. */
  pendingGrowth = false;
  /** Credit this grant holds. */
  held = 0;
  allocated = 0;
  /** Bytes lent from the reserve. */
  loan = 0;
  loanPending = false;
  closed = false;
  reclaim: ((bytes: number, required?: boolean) => unknown) | null = null;
  reclaiming: Promise<void> | null = null;
  idleRequest: ((bytes: number) => void) | null = null;
  takesIdle = false;
  /** `keepForStep` until its timer runs: whether a request asked for the idle bytes meanwhile. */
  stepKeep: { asked: boolean } | null = null;
  constructor(
    readonly governor: Governor,
    readonly label: string,
    readonly spillable: boolean,
  ) {
    if (Governor.observeHoldings !== null) observeHoldings(this);
  }

  allocate(bytes: number): boolean {
    this.governor.assertMutable();
    if (this.closed || this.governor.isIdleCredit(this)) return false;
    const shortfall = this.allocated + bytes - this.held;
    if (shortfall > 0 && !this.#grow(shortfall)) return false;
    this.allocated += bytes;
    this.governor.activity++;
    this.settleGrowth();
    return true;
  }

  /** Runs the growth observer once, after a complete operation grew this grant. */
  settleGrowth(): void {
    if (!this.pendingGrowth) return;
    this.pendingGrowth = false;
    this.governor.notifyGrowth(this);
  }

  free(bytes: number): void {
    this.governor.assertMutable();
    if (this.closed) return;
    if (bytes > this.allocated) throw new RangeError(`${this.label} freed more than it allocated`);
    this.allocated -= bytes;
    this.governor.activity++;
    // Freed bytes are idle credit an owner keeps (`LentHoldings.retained`): a waiter's bound may
    // have dropped below what it asks, judged again now (it was left waiting until an unrelated
    // wake, or the stall detector).
    if (bytes > 0) this.governor.creditMoved(this);
  }

  tryGrow(bytes: number): boolean {
    this.governor.assertMutable();
    const grew = this.#grow(bytes);
    this.settleGrowth();
    return grew;
  }
  #grow(bytes: number, required = false): boolean {
    if (this.closed || !this.spillable || this.governor.isIdleCredit(this)) return false;
    return this.governor.grow(this, bytes, required);
  }

  makeRoom(bytes: number, signal?: AbortSignal): Promise<boolean> {
    this.governor.assertMutable();
    return this.governor.makeRoom(this, bytes, signal);
  }

  reclaimRoom(bytes: number, signal?: AbortSignal, required = false): Promise<boolean> {
    this.governor.assertMutable();
    return this.governor.reclaimRoom(this, bytes, signal, required);
  }

  /** `reclaimRoom`'s `required` growth. */
  growRequired(bytes: number): boolean {
    this.governor.assertMutable();
    const grew = this.#grow(bytes, true);
    if (grew) this.keepForStep();
    this.settleGrowth();
    // A waiter that keeps this grant keeps these bytes too: its bound is judged again.
    if (grew) this.governor.creditMoved(this);
    return grew;
  }

  get loaned(): number {
    return this.loan;
  }
  get lendable(): number {
    return this.governor.reserveBytes;
  }

  release(bytes: number): void {
    this.governor.assertMutable();
    if (this.closed) return;
    // Less than nothing while the loan's bytes are in use: `release(0)`, a wake, still succeeds.
    const releasable = Math.max(0, this.held - this.allocated - this.loan);
    if (bytes > releasable) throw new LoanBackedReleaseError(this.label, bytes, releasable);
    this.held -= bytes;
    this.#giveBack(bytes);
    this.parent?.settleGrowth();
  }

  /** Returned bytes go back to an open parent credit, else to the governor. */
  #giveBack(bytes: number): void {
    const parent = this.parent;
    if (parent !== null && !parent.closed) {
      parent.held += bytes;
      if (bytes > 0) parent.pendingGrowth = true;
      // Credit moved between grants: holder activity for the stall guard.
      this.governor.activity++;
      // A waiter that keeps the parent keeps these bytes now: its bound may have dropped below
      // what it asks, so check immediately instead of waiting for an unrelated wake.
      if (bytes > 0) this.governor.creditMoved(parent);
    } else this.governor.give(bytes);
  }

  borrow(bytes: number, signal?: AbortSignal): Promise<Loan> {
    this.governor.assertMutable();
    if (this.closed || this.governor.isIdleCredit(this))
      return Promise.reject(new GrantClosedError(this.label));
    if (this.loan > 0 || this.loanPending)
      return Promise.reject(
        new MemoryAdmissionError(this.label, bytes, 0, "must repay its loan before borrowing"),
      );
    this.loanPending = true;
    return this.governor.lend(this, bytes, signal).then(
      () => {
        // The loan was installed (and charged) when it was served; a close since then returned it.
        if (this.closed) throw new GrantClosedError(this.label);
        let repaid = false;
        return {
          bytes,
          repay: () => {
            if (repaid || this.closed) return;
            if (bytes > this.held - this.allocated)
              throw new RangeError(`${this.label} must free its loaned bytes before repaying`);
            repaid = true;
            this.loan = 0;
            this.governor.repaid(bytes);
            // Loan bytes came from the governor: they never join a parent credit.
            this.held -= bytes;
            this.governor.give(bytes);
          },
        };
      },
      (error: unknown) => {
        this.loanPending = false;
        throw error;
      },
    );
  }

  onReclaimRequest(callback: (bytes: number, required?: boolean) => unknown): void {
    this.reclaim = callback;
  }

  keepForStep(): void {
    if (this.closed || this.stepKeep !== null) return;
    const keep: { asked: boolean } = { asked: false };
    this.stepKeep = keep;
    setTimeout(() => {
      this.stepKeep = null;
      if (keep.asked) this.release(0);
    }, 0);
  }

  onIdleRequest(callback: (bytes: number) => void): void {
    this.idleRequest = callback;
    this.governor.idleHolders.add(this);
  }

  close(): void {
    this.governor.assertMutable();
    if (this.closed) return;
    this.closed = true;
    // Profiles may retain closed grant handles across passes; they must not keep
    // the retired operator graph alive through its cooperative spill callback.
    this.reclaim = null;
    this.governor.forget(this);
    const held = this.held,
      loan = this.loan;
    this.held = 0;
    this.allocated = 0;
    if (loan > 0) this.governor.repaid(loan);
    this.loan = 0;
    // Loan bytes return to the governor; the rest to an open parent credit.
    if (loan > 0) this.governor.give(loan);
    this.#giveBack(held - loan);
    this.parent?.settleGrowth();
  }
}

/** One grant, reported synchronously at the moment the governor makes it (`observeGrants`). */
export interface GrantEvent {
  readonly label: string;
  /** The queue it was served from, or the synchronous fast path that granted it. */
  readonly source:
    "loan" | "read" | "holder" | "session" | "admission" | "tryAdmit" | "grow" | "charge";
  readonly bytes: number;
  /** Requests still queued in each class at that moment, this one excluded. */
  readonly queued: {
    readonly loans: number;
    readonly reads: number;
    readonly holders: number;
    readonly session: number;
    readonly admissions: number;
  };
}

/** One holder in a stall report: the grants of one label, summed. */
export interface StallHolder {
  readonly label: string;
  readonly held: number;
  readonly allocated: number;
  readonly spillable: boolean;
}

/** The rest of a stall report: every byte `usedBytes` counts outside the grant holders. */
export interface StallAccounts {
  /** Registered caches and the bytes each holds, evictable or not. */
  readonly caches: ReadonlyArray<{ readonly label: string; held: number; evictable: number }>;
  /** Registered lifetime holdings (`registerPermanent`). They are held inside the grants and
   * caches above (or outside the governor), so they are listed, not added to the total. */
  readonly permanent: ReadonlyArray<{ readonly label: string; readonly bytes: number }>;
  /** Used bytes no grant or cache holds. Zero unless the governor's accounting is broken. */
  readonly unattributed: number;
}

/**
 * Thrown (test builds only, `Governor.stallAfterMs`) at a waiter that saw no governor progress
 * for that long: no credit taken or returned, no request queued, served or withdrawn, and no
 * grant anywhere allocated, freed or moved. Every waiter is then waiting on something no holder
 * will release; this names the waiter and every holder instead of hanging.
 */
export class GovernorStallError extends Error {
  readonly code = "MINNOW_GOVERNOR_STALL";
  constructor(
    readonly waiter: {
      readonly label: string;
      readonly bytes: number;
      readonly includesProgress: boolean;
    },
    readonly capacity: number,
    readonly usedBytes: number,
    readonly queued: readonly string[],
    readonly holders: readonly StallHolder[],
    readonly afterMs: number,
    /** Where the waiter queued (stack at admission). */
    readonly waiterStack: string,
    /** Which rule fired: no governor progress for `afterMs`, or queued past the hard deadline
     * (`Governor.stallDeadlineWindows` windows) whatever unrelated activity continued. */
    readonly rule: "no progress" | "deadline" = "no progress",
    readonly accounts: StallAccounts = { caches: [], permanent: [], unattributed: 0 },
  ) {
    super(
      `Governor stall (${rule}): "${waiter.label}" waited ` +
        `${String(rule === "deadline" ? afterMs * Governor.stallDeadlineWindows : afterMs)} ms ` +
        `for ${String(waiter.bytes)}B (capacity ${String(capacity)}B, used ${String(usedBytes)}B) ` +
        `${rule === "deadline" ? "queued past its deadline" : "with no progress"}; holders: ` +
        holders
          .map(
            (holder) =>
              `${holder.label} ${String(holder.held)}B held/${String(holder.allocated)}B allocated`,
          )
          .join(", ") +
        `; caches: ` +
        (accounts.caches
          .map(
            (cache) =>
              `${cache.label} ${String(cache.held)}B held/${String(cache.evictable)}B evictable`,
          )
          .join(", ") || "none") +
        `; unattributed ${String(accounts.unattributed)}B; lifetime holdings: ` +
        (accounts.permanent
          .map((holding) => `${holding.label} ${String(holding.bytes)}B`)
          .join(", ") || "none") +
        `; queued at:\n${waiterStack}`,
    );
    this.name = "GovernorStallError";
  }
}

/** The quiet watch's tick (`MemoryGovernor.watchQuiet`). */
export const QUIET_TICK_MS = 100;
/** Ticks in a row without progress before a wait is refused. They give an outside release already
 * under way (a live result's acknowledgement crossing the port) time to land. */
export const QUIET_TICKS = 3;

/** The refusal's reason when other work holds the memory: it may be the database's own. */
export const OTHER_WORK_HOLDS =
  "needs memory that other queries, live queries, open cursors or background work hold: retry once they finish or close";

/** The way out of a shortage that lasts while the browser's storage is full. */
export const STORAGE_FULL_HOLDS =
  "needs memory that holds rows full browser storage cannot take: retry once there is room";

/** The reference governor: rules 1–8. */
export class Governor implements MemoryGovernor {
  /**
   * Test builds only; null in production. When set, a queued request that sees no governor
   * progress for this many milliseconds is rejected with a `GovernorStallError` naming every
   * holder, so a wait nothing will ever release fails fast instead of hanging. Progress is any
   * credit taken or returned, any request queued, served or withdrawn, and any allocation, free
   * or credit move on any grant: a holder working inside memory it was granted is progress.
   * It is a no-progress window, not a proof: a holder computing without touching any grant for
   * longer than the window would also be reported.
   */
  static stallAfterMs: number | null = null;
  /**
   * Test and benchmark observation only (null in production): how often the knot check found
   * its inputs unchanged and skipped the safety order (`hits`), and how often it ran the order
   * (`misses`: an input changed, or nothing was cached).
   */
  static knotCacheStats: {
    hits: number;
    misses: number;
    /** Checks decided by the ledger: everyone fits beside everything kept (`#allFit`). */
    fits?: number;
    /** Members read into the ledger again (new or changed), over those checks. */
    rejudged?: number;
    /** Checks decided by the order over the members left once those that fit are served
     * (`#rest`). */
    rest?: number;
  } | null = null;
  /**
   * Test builds only: called after every change to the holdings (its `held` credit, which
   * includes any outstanding reserve loan) of a grant created while this is set, by `delta` bytes:
   * growth, transfers, carving, releases, loans and close all pass here. Suites install it before the grants they
   * measure exist, and sum it per owner for exact peak holdings. Grants created while it is null
   * keep plain fields and never call it.
   */
  static observeHoldings: ((grant: Grant, delta: number) => void) | null = null;
  /** Test builds: a waiter queued for this many windows is reported whatever other activity
   * continues, so unrelated grant activity cannot mask a stalled waiter indefinitely. */
  static stallDeadlineWindows = 6;
  readonly #grantObservers = new Set<(event: GrantEvent) => void>();
  readonly #outsideBlockWatchers = new Map<
    HolderChain,
    Set<(error: MemoryAdmissionError) => void>
  >();

  watchOutsideBlock(
    chain: HolderChain,
    onBlocked: (error: MemoryAdmissionError) => void,
  ): () => void {
    const unsubscribe = (): void => {
      const current = this.#outsideBlockWatchers.get(chain);
      if (current === undefined) return;
      current.delete(onBlocked);
      if (current.size === 0) this.#outsideBlockWatchers.delete(chain);
    };
    let watchers = this.#outsideBlockWatchers.get(chain);
    if (watchers === undefined) {
      watchers = new Set();
      this.#outsideBlockWatchers.set(chain, watchers);
    }
    watchers.add(onBlocked);
    const immediate = this.#outsideBlockErrorFor(chain, this.#members());
    if (immediate !== null) {
      try {
        onBlocked(immediate);
      } catch (error) {
        unsubscribe();
        throw error;
      }
    }
    return unsubscribe;
  }

  /** Reports every grant synchronously, with the queues as they stand at that moment, so a
   * suite checks the serving order itself rather than promise resolution, which lags the grant
   * (GOVERNOR-WAIT-POLICY). For tests and diagnostics; returns the unsubscription. */
  observeGrants(observer: (event: GrantEvent) => void): () => void {
    this.assertMutable();
    this.#grantObservers.add(observer);
    return () => this.#grantObservers.delete(observer);
  }

  #observeGrant(label: string, source: GrantEvent["source"], bytes: number): void {
    if (this.#grantObservers.size === 0) return;
    const event: GrantEvent = {
      label,
      source,
      bytes,
      queued: {
        loans: this.#loans.length,
        reads: this.#reads.length,
        holders: this.#holders.length,
        session: this.#session.length,
        admissions: this.#admissions.length,
      },
    };
    for (const observer of this.#grantObservers) observer(event);
  }

  readonly capBytes: number;
  readonly reserveBytes: number;
  usedBytes = 0;
  peakBytes = 0;
  /** Counts governor progress for `stallAfterMs`: credit taken or returned, requests queued,
   * served or withdrawn. */
  #progress = 0;
  /** Counts holders' activity on held grants for `stallAfterMs`: allocations, frees and credit
   * moved between grants or into a cache. A holder working inside memory it was granted is
   * progress: a waiter has stalled only if no grant anywhere changed during the window. */
  activity = 0;
  readonly #permanent = new Map<() => number, string>();
  /** Bytes each registered cache holds (charged or taken from a grant, less released). */
  readonly #cacheHeld = new Map<EvictableCache, number>();
  readonly #chains = new Set<HolderChain>();
  #writerChain: HolderChain | null = null;

  openHolderChain(label: string, kind: HolderChain["kind"]): HolderChain {
    this.assertMutable();
    if (kind === "writer" && this.#writerChain !== null)
      throw new HolderChainInvariantError(label, "opens a second writer chain on this governor");
    const chains = this.#chains;
    const chain: HolderChain = {
      label,
      kind,
      transactionOpen: false,
      close: () => {
        chains.delete(chain);
        chain.transactionOpen = false;
        if (this.#writerChain === chain) this.#writerChain = null;
      },
    };
    chains.add(chain);
    if (kind === "writer") this.#writerChain = chain;
    return chain;
  }

  /** The checked holder-chain invariant (GOVERNOR-WAIT-POLICY point 6). */
  #checkHolder(
    options: {
      readonly label: string;
      readonly holdings?: unknown;
      readonly returns?: unknown;
      readonly owner?: unknown;
      readonly nameless?: true;
    },
    chain: HolderChain,
  ): void {
    const label = options.label;
    if (!this.#chains.has(chain))
      throw new HolderChainInvariantError(label, "names no open holder chain of this governor");
    if (chain.kind !== "writer" && this.#writerChain?.transactionOpen === true)
      throw new HolderChainInvariantError(
        label,
        `grows in ${chain.kind} chain "${chain.label}" while the writer chain ` +
          `"${this.#writerChain.label}" has a writing transaction open`,
      );
    if (
      REQUIRE_HOLDER_REPORTS &&
      options.holdings === undefined &&
      options.returns === undefined &&
      options.owner === undefined &&
      options.nameless !== true
    )
      throw new HolderChainInvariantError(
        label,
        "reports nothing of what it keeps (holdings, or owner and returns); an external holder says `nameless`",
      );
  }

  servableNow(own: WaitingHoldings, includesProgress = false, unasked = false): number {
    // The caller's own callbacks: a throw is its own error, typed.
    const guarded = guardedHoldings(own);
    if ("fault" in guarded) throw callbackFault("servableNow", guarded.callback, guarded.fault);
    const self: Member = {
      request: null,
      holdings: guarded.holdings,
      demand: Infinity,
      whole: includesProgress,
      unasked,
      tier: TIER_SESSION,
      seq: Infinity,
    };
    // No side effects: a throwing callback counts as naming nothing, and only the drain refuses.
    const faulted: Request[] = [];
    const members = this.#members(false, faulted);
    const { state, jobsLeft } = this.#bank([...members, self], false, faulted);
    const most = roomMost(this, state, includesProgress);
    // Behind maintenance that never fits beside it: nothing it asks can be served.
    return jobsLeft > 0 ? Math.min(0, most) : most;
  }

  /**
   * Every waiting request that carries its statement's holdings (`NativeGrantGroupOptions
   * .holdings`) and has no reclaim pending, as a member of the safety order (`#bank`). Its own
   * spillable grants count only once a reclaim was asked of them (`unasked`).
   */
  #members(refuse = true, faulted?: Request[]): Member[] {
    const members: Member[] = [];
    for (const [queue, tier] of [
      [this.#holders, TIER_MAINTENANCE],
      [this.#session, TIER_SESSION],
      [this.#admissions, TIER_ADMISSION],
    ] as const)
      for (const request of [...queue]) {
        if (request.holdings === null || request.pending.size > 0) continue;
        const raw = this.#holdingsOf(request, refuse);
        const guarded = raw === null ? null : guardedHoldings(raw);
        if (guarded === null || "fault" in guarded) {
          // Refused (the drain), or, in `servableNow` (no side effects), a holder that reports
          // nothing: its credit is nobody's named credit (`#bank`'s `faulted`).
          if (refuse && guarded !== null)
            this.#refuseFaulted(request, guarded.fault, guarded.callback);
          else if (!refuse && tier === TIER_MAINTENANCE) faulted?.push(request);
          continue;
        }
        const holdings = guarded.holdings;
        const named = this.#returnsOf(request, refuse);
        // Its `returns` threw: refused in the drain (`#returnsOf`); it left its queue.
        if (refuse && !queue.includes(request)) continue;
        members.push({
          request,
          holdings,
          demand: request.bytes,
          whole: request.includesProgress,
          unasked: !request.reclaimTried,
          // A keeper still in the admissions queue (promotion waits for an empty maintenance
          // tier) is judged as the session tier because the drain promotes it before serving any
          // statement.
          tier: tier === TIER_ADMISSION && this.#keeps(holdings) ? TIER_SESSION : tier,
          seq: request.seq,
          ...(named === null || named.length === 0
            ? {}
            : { named: named.map(({ grant }) => grant) }),
        });
      }
    return members;
  }

  /**
   * The safety order (a banker's, GOVERNOR-WAIT-POLICY point 5) over waiting statements and the
   * maintenance tier's own work, from the state they could reach: every finite holder released,
   * and held only the lifetime holdings and what each waiting statement keeps (its grants, its
   * snapshots' pins, the lent writer's holdings beyond them), each object once. Repeatedly, any
   * member that fits by the drain's room rule (`roomShortfall`) is served and finishes: a
   * statement returns what it keeps (a lent owner's holdings with the last statement that keeps
   * them), and maintenance work returns the lent credit it names (`returns`, each grant once).
   * The tiers are served as the drain serves them: a session or admission member only once no
   * maintenance remains, an admission member only once no session member remains; within a tier
   * in any order (the drain scans). What is never reached is `blocked`: a knot no finite holder's
   * release can untie. A few members, each looked at until none moves: bounded by members².
   */
  #bank(
    members: readonly Member[],
    refuse = true,
    /** Holders whose holdings threw (`servableNow`): jobs that report nothing. */
    faulted: readonly Request[] = [],
    /**
     * The knot check only asks whether anything is blocked: when every job and every member fits
     * beside everything the members and jobs keep at once, nothing is, in any order, and the
     * order stops there (its `state` is then that state, not the one after everyone finished).
     */
    knotOnly = false,
    /**
     * Without the shortcuts `LentHoldings.retained`'s contract allows (a sweep judged against its
     * opening state; the all-fit stop): the state read again after every member that leaves. Test
     * builds check the shortcuts against it (`VERIFY_KNOT_CACHE`).
     */
    eager = false,
  ): {
    state: RoomState;
    blocked: Member[];
    jobsLeft: number;
    /** The jobs never served, oldest first (`jobsLeft` of them). */
    left: readonly Request[];
    /** Jobs whose owner's figure threw were refused here (`refuse`): `blocked` is stale. */
    refusedJobs: boolean;
    /**
     * The same state once every outside event has released what it keeps (`#outsideState`): the
     * caches' pinned bytes, and the grants and pins of work parked on its caller
     * (`waitForCaller`), each exactly as `state` counts it, loans as loans. Read on refusal only.
     */
    without: () => RoomState;
  } {
    const live = new Set(members);
    const jobs = new Set(this.#holders.filter((request) => request.holdings === null));
    // A holder whose holdings threw (`servableNow`): counted as a job, by what else it reports.
    for (const request of faulted) jobs.add(request);
    // What each queued job holds while it waits and returns once served (`returns`), and its
    // owner (its own, or its chain's), read once. A job that names neither holds credit nobody
    // named.
    const returnsOf = new Map<Request, readonly WorkReturn[] | null>();
    const ownerOfJob = new Map<Request, LentHoldings>();
    for (const job of jobs) {
      returnsOf.set(job, this.#returnsOf(job, refuse));
      const owner = this.#ownerOf(job, refuse);
      if (owner !== null)
        try {
          owner.retained(0);
          ownerOfJob.set(job, owner);
        } catch (fault) {
          // Its owner's figure throws: refused in the drain; counted as naming
          // nothing in `servableNow`.
          if (refuse) this.#refuseFaulted(job, fault, "owner retained");
        }
      // Refused for a throwing callback: it left its queue.
      if (!this.#holders.includes(job)) jobs.delete(job);
    }
    // A job that reports nothing of its own (no `returns`, no own `owner`; its chain's owner does
    // not say what it holds) holds credit nobody named: served in this order only once
    // it fits beside what is held now. The drain serves the maintenance tier work-conserving, so
    // one still queued does not fit now: it stays, and nothing below it is reached.
    const unnamedJob = (job: Request) => returnsOf.get(job) === null && job.owner === undefined;
    // What is held now, less the members' own spillable grants whose reclaim is not asked yet:
    // that reclaim returns them.
    const now = this.#heldNow(members);
    // Of each grant, the most any served job returns (never the sum: two jobs naming one account
    // return it once).
    const credited = new Map<Grant, number>();
    const open = (grant: Grant): grant is GrantImpl =>
      grant instanceof GrantImpl && grant.governor === this && !grant.closed;
    // What the live members keep, kept as running totals: a member leaving updates them, so
    // judging a member costs a few objects, not a walk over every member.
    // Grants each object once (counted per member that keeps it).
    const grantRefs = new Map<GrantImpl, number>();
    let grantsUsed = 0,
      grantsLoaned = 0;
    // Pins: a member reporting a figure (`pinned`) adds its own; one reporting by identity
    // (`pins`) joins its space's union (recomputed only when that space's members change).
    let plainPins = 0;
    const unions = new Map<
      PinSpace,
      { readonly members: Map<Member, PinSet>; value: number | null }
    >();
    // Owners, each once by its one figure (`retained`): lent to live members, or held by queued
    // jobs only until its last job is served. Which pins leave its figure: `state`.
    interface OwnerEntry {
      readonly owner: LentHoldings;
      /** Live members lent it. */
      readonly members: Set<Member>;
      /** Queued jobs holding it. */
      jobs: number;
    }
    const owners = new Map<unknown, OwnerEntry>();
    const retainedBy = new Map<LentHoldings, Map<number, number>>();
    const figureFaults = new Map<LentHoldings, unknown>();
    // Owners whose placement cannot be counted (`placementFault`: the contract broken in test
    // builds, or `retainedIn` threw): the grants members keep of each, and the error; counted
    // unplaced meanwhile, then refused or thrown below.
    const placementFaults = new Map<
      unknown,
      { readonly error: unknown; readonly kept: readonly Grant[] }
    >();
    const retainedAt = (owner: LentHoldings, pin: number) => {
      let byPin = retainedBy.get(owner);
      if (byPin === undefined) retainedBy.set(owner, (byPin = new Map<number, number>()));
      let bytes = byPin.get(pin);
      if (bytes === undefined) {
        let figure: number;
        try {
          figure = retainedOf(owner, pin);
        } catch (fault) {
          // A broken contract is a test-build invariant, never a refusal.
          if (fault instanceof OwnerFigureContractError) throw fault;
          // Probed at 0 when its job joined; a throw at the pins in it keeps everything it holds
          // here (never a larger bound), and the drain refuses its queued jobs, typed.
          figure = owner.grants.reduce((sum, grant) => sum + grant.held, 0);
          if (!figureFaults.has(owner)) figureFaults.set(owner, fault);
        }
        byPin.set(pin, (bytes = Math.max(0, figure)));
      }
      return bytes;
    };
    // The state is read for each member judged, and changes only when a member joins or leaves
    // or a job is served (`state`): kept until then.
    let stateCache: RoomState | null = null;
    const counted = new Map<Member, readonly GrantImpl[]>();
    // The pins that lie in each owner, kept as running totals as members join and
    // leave: a member's in the owner it lends. A figure pin of a statement that lends none lies in
    // no owner the order can name, so it counts on its own (placing it in another counted owner
    // would hide that owner's account). Engine statements pin by identity (their space's owner).
    // Pins in a union are added in `state`, from the unions' values.
    const plainPinsIn = new Map<unknown, number>();
    const attribute = (member: Member, bytes: number) => {
      if (bytes === 0) return;
      const lent = member.holdings.lent;
      if (lent !== undefined) {
        const key = ownerKey(lent);
        plainPinsIn.set(key, (plainPinsIn.get(key) ?? 0) + bytes);
      }
    };
    const plainOf = new Map<Member, number>();
    // Retained input outside any grant and any snapshot (a portable load's): each member's own,
    // in no owner, until it leaves.
    let inputs = 0;
    const inputOf = new Map<Member, number>();
    const join = (member: Member) => {
      stateCache = null;
      const input = Math.max(0, member.holdings.retainedInput?.() ?? 0);
      inputOf.set(member, input);
      inputs += input;
      const grants: GrantImpl[] = [];
      for (const grant of member.holdings.grants)
        if (
          open(grant) &&
          !(member.unasked && grant.spillable) &&
          // Idle credit is not kept: the drain lets any request adopt it.
          !this.#idleCredit.has(grant)
        )
          grants.push(grant);
      // What its own work names in `returns` and its own lent owner does not cover: it holds
      // that until it is served, each grant once whatever role names it. Another
      // owner's account it names leaves that owner's figure meanwhile (`computeState`).
      const own = member.holdings.lent?.grants;
      for (const grant of member.named ?? [])
        if (open(grant) && !this.#idleCredit.has(grant) && !(own?.includes(grant) ?? false))
          grants.push(grant);
      counted.set(member, grants);
      for (const [i, grant] of grants.entries()) {
        // Each grant once per member (a member's few grants: no set to build).
        if (grants.indexOf(grant) !== i) continue;
        const refs = grantRefs.get(grant) ?? 0;
        grantRefs.set(grant, refs + 1);
        if (refs === 0) {
          grantsUsed += grant.held;
          grantsLoaned += grant.loan;
        }
      }
      const set = member.holdings.pins?.();
      if (set === undefined) {
        const pinned = member.holdings.pinned?.() ?? 0;
        plainPins += pinned;
        plainOf.set(member, pinned);
        attribute(member, pinned);
      } else {
        let union = unions.get(set.space);
        if (union === undefined)
          unions.set(set.space, (union = { members: new Map(), value: null }));
        union.members.set(member, set);
        union.value = null;
      }
      const owner = member.holdings.lent;
      if (owner !== undefined) {
        const key = ownerKey(owner);
        let entry = owners.get(key);
        if (entry === undefined) owners.set(key, (entry = { owner, members: new Set(), jobs: 0 }));
        entry.members.add(member);
      }
    };
    const leave = (member: Member) => {
      stateCache = null;
      inputs -= inputOf.get(member) ?? 0;
      inputOf.delete(member);
      attribute(member, -(plainOf.get(member) ?? 0));
      const kept = counted.get(member) ?? [];
      for (const [i, grant] of kept.entries()) {
        if (kept.indexOf(grant) !== i) continue;
        const refs = (grantRefs.get(grant) ?? 1) - 1;
        if (refs > 0) grantRefs.set(grant, refs);
        else {
          grantRefs.delete(grant);
          grantsUsed -= grant.held;
          grantsLoaned -= grant.loan;
        }
      }
      plainPins -= plainOf.get(member) ?? 0;
      for (const [key, union] of unions)
        if (union.members.delete(member)) {
          union.value = null;
          if (union.members.size === 0) unions.delete(key);
        }
      for (const [key, entry] of owners) {
        if (entry.members.delete(member) && entry.members.size === 0 && entry.jobs === 0)
          owners.delete(key);
      }
    };
    // What work parked on an outside caller keeps (`waitForCaller`), read once: its pins join
    // their space's union under keys of their own, which no member's leaving removes; its grants
    // count in `computeState`, beside everything else counted.
    const parkedNow = this.#parkedReads();
    const parkedKeys = new Set<Member>();
    for (const set of parkedNow.pins) {
      let union = unions.get(set.space);
      if (union === undefined) unions.set(set.space, (union = { members: new Map(), value: null }));
      const key = { ...PARKED_MEMBER };
      parkedKeys.add(key);
      union.members.set(key, set);
    }
    for (const member of live) join(member);
    // Queued jobs' owners (each once, with any live member that is lent it).
    for (const owner of ownerOfJob.values()) {
      const key = ownerKey(owner);
      let entry = owners.get(key);
      if (entry === undefined) owners.set(key, (entry = { owner, members: new Set(), jobs: 0 }));
      entry.jobs += 1;
    }
    const entryOf = (owner: LentHoldings) => owners.get(ownerKey(owner));
    let jobsHeld: { used: number; loaned: number } | null = null;
    let jobsGrants: Set<GrantImpl> | null = null;
    const state = (): RoomState => (stateCache ??= computeState());
    /**
     * `outside`: with what only an outside event releases (the caches' pinned bytes, the parked
     * works' grants and pins). Without it (`without`), each owner's figure is read at the pins
     * that then remain, so nothing it keeps (including a parked work's progress loan) is credited
     * twice or to the wrong pool.
     */
    const computeState = (outside = true): RoomState => {
      let used = (outside ? this.#staying : this.permanentBytes) + grantsUsed + plainPins + inputs,
        loaned = grantsLoaned;
      const values = new Map<PinSpace, number>();
      for (const [space, union] of unions) {
        let value: number;
        if (outside) value = union.value ??= unionValue(space, [...union.members.values()]);
        else {
          const sets: PinSet[] = [];
          for (const [member, set] of union.members) if (!parkedKeys.has(member)) sets.push(set);
          value = sets.length === 0 ? 0 : unionValue(space, sets);
        }
        values.set(space, value);
        used += value;
      }
      const lentGrants = new Set<Grant>();
      // Where each pin lies (`plainPinsIn`, `unionIn`): a member's figure pin in the owner it
      // lends (`LentHoldings.retained`: its grants "hold too" what the statement's snapshots pin);
      // a figure pin of a member that lends none counts on its own, in no owner; pins by
      // identity in the owner of their space (`LentHoldings.pins`), else in none, never in
      // another space's owner. Each owner's figure leaves out the pins counted in it, so
      // each counts once; a member that leaves takes its pin out of both.
      let unionIn: Map<unknown, number> | null = null;
      if (unions.size > 0) {
        unionIn = new Map();
        for (const space of unions.keys())
          for (const entry of owners.values())
            if (entry.owner.pins === space) {
              const key = ownerKey(entry.owner);
              unionIn.set(key, (unionIn.get(key) ?? 0) + (values.get(space) ?? 0));
              break;
            }
      }
      for (const entry of owners.values()) {
        const key = ownerKey(entry.owner);
        const pins = (plainPinsIn.get(key) ?? 0) + (unionIn?.get(key) ?? 0);
        let loans = 0,
          outside = 0,
          credit = 0;
        const keptHere: Grant[] = [];
        for (const grant of new Set(entry.owner.grants)) {
          lentGrants.add(grant);
          // A grant a live member holds is counted with it, whole (never double-counted with an
          // owner that also lists it), its loans as its own. The owner's figure counts beside such
          // grants: less its share in them when it places it (`retainedIn`), else as far as its
          // other open grants hold it (never subtracting from kept grants as if that room came
          // back), less what served maintenance returned of them.
          if (!open(grant)) continue;
          if (grantRefs.has(grant)) {
            keptHere.push(grant);
            continue;
          }
          outside += grant.held;
          credit += credited.get(grant) ?? 0;
          loans += grant.loan;
        }
        let share: number | null = null;
        try {
          share = placedShare(entry.owner, keptHere, pins, "the safety order", outside);
        } catch (error) {
          // `placedShare` throws only these: the contract broken, or the placement's own fault.
          placementFaults.set(key, { error, kept: keptHere });
        }
        const kept = Math.max(
          0,
          keptBeside(retainedAt(entry.owner, pins), share, outside) - credit,
        );
        used += kept;
        // Loans inside lent grants are loans: the drain leaves them out of the ordinary limit.
        loaned += Math.min(loans, kept);
      }
      // What queued maintenance holds while it waits (hold-and-wait), whoever the statement is:
      // kept until the last queued job holding it is served, less what served jobs returned.
      // Read again only when a member leaves, a job is served or an owner goes.
      if (jobsHeld === null) {
        const held = new Set<GrantImpl>();
        for (const job of jobs)
          for (const { grant } of returnsOf.get(job) ?? [])
            if (open(grant) && !grantRefs.has(grant) && !lentGrants.has(grant)) held.add(grant);
        jobsGrants = held;
        jobsHeld = { used: 0, loaned: 0 };
        for (const grant of held) {
          jobsHeld.used += Math.max(0, grant.held - (credited.get(grant) ?? 0));
          jobsHeld.loaned += grant.loan;
        }
      }
      // What work parked on an outside caller holds stays (`waitForCaller`), each grant once
      // beside everything counted above.
      const parked = outside
        ? this.#callerHeld(
            (grant) =>
              grantRefs.has(grant) || lentGrants.has(grant) || (jobsGrants?.has(grant) ?? false),
            parkedNow.grants,
          )
        : { used: 0, loaned: 0 };
      return {
        used: used + jobsHeld.used + parked.used,
        loaned: loaned + jobsHeld.loaned + parked.loaned,
        idle: 0,
      };
    };
    // Members of each tier still live: a tier is reached once every tier above it is empty.
    const tiers = [0, 0, 0];
    for (const member of live) tiers[member.tier] = (tiers[member.tier] ?? 0) + 1;
    const reached = (tier: number) => {
      if (tier > TIER_MAINTENANCE && jobs.size > 0) return false;
      for (let above = 0; above < tier; above++) if ((tiers[above] ?? 0) > 0) return false;
      return true;
    };
    // Everyone fits beside everything kept at once (`knotOnly`): no knot, whatever the order
    // (common case, decided without simulating serves).
    // Reading the state reads owners' figures, and may record one that throws (`figureFaults`):
    // asked again after, never stopping on a state that leaves a fault unrefused.
    const faultless = () => figureFaults.size === 0 && placementFaults.size === 0;
    if (knotOnly && !eager && faultless()) {
      const full = state();
      let all = faultless();
      for (const job of jobs)
        if (
          roomShortfall(this, full, job.bytes, job.includesProgress) > 0 ||
          (unnamedJob(job) && roomShortfall(this, now, job.bytes, job.includesProgress) > 0)
        ) {
          all = false;
          break;
        }
      if (all)
        for (const member of live)
          if (roomShortfall(this, full, member.demand, member.whole) > 0) {
            all = false;
            break;
          }
      if (all && faultless())
        return {
          state: full,
          blocked: [],
          jobsLeft: 0,
          left: [],
          refusedJobs: false,
          without: () => computeState(false),
        };
    }
    for (let moved = true; moved;) {
      moved = false;
      for (const job of jobs) {
        if (roomShortfall(this, state(), job.bytes, job.includesProgress) > 0) continue;
        // It holds credit nobody named: served only once it fits beside what is held now.
        if (unnamedJob(job) && roomShortfall(this, now, job.bytes, job.includesProgress) > 0)
          continue;
        jobs.delete(job);
        for (const { grant, bytes } of returnsOf.get(job) ?? [])
          if (open(grant))
            credited.set(
              grant,
              Math.max(credited.get(grant) ?? 0, Math.min(Math.max(0, bytes), grant.held)),
            );
        // Its owner's last queued job served, and no live member lent it: the rest is free.
        const owner = ownerOfJob.get(job);
        const entry = owner === undefined ? undefined : entryOf(owner);
        if (entry !== undefined && --entry.jobs === 0 && entry.members.size === 0)
          owners.delete(ownerKey(entry.owner));
        jobsHeld = null;
        stateCache = null;
        moved = true;
      }
      // Judged against the state at the sweep's start rather than re-reading every union after
      // each member leaves (avoids O(members²) union reads). A member leaving only
      // lowers it (each grant, union and owner's figure, by `LentHoldings.retained`'s contract),
      // so whoever fits then fits after; the next sweep reads it again, and the order ends only
      // after a sweep in which nobody moved: the same members are served.
      const sweep = eager ? null : state();
      for (const member of live) {
        if (!reached(member.tier)) continue;
        if (roomShortfall(this, sweep ?? state(), member.demand, member.whole) > 0) continue;
        live.delete(member);
        leave(member);
        jobsHeld = null;
        stateCache = null;
        tiers[member.tier] = (tiers[member.tier] ?? 1) - 1;
        moved = true;
      }
    }
    // What the blocked keep stays; maintenance never served keeps the tiers below it waiting.
    const result = {
      state: state(),
      blocked: [...live],
      jobsLeft: jobs.size,
      left: [...jobs],
      refusedJobs: false,
      without: () => computeState(false),
    };
    // An owner that broke the placement contract: the members keeping its grants are refused,
    // typed (the drain), or the caller's own check throws (`servableNow`); in a check with no
    // side effects otherwise, counted unplaced.
    for (const { error, kept } of placementFaults.values())
      for (const [member, grants] of counted) {
        if (!grants.some((grant) => kept.includes(grant))) continue;
        if (member.request === null) throw error;
        if (refuse && this.#queueOf(member.request) !== null) {
          this.#refuseFaulted(member.request, error, "owner placement");
          result.refusedJobs = true;
        }
      }
    if (refuse && figureFaults.size > 0)
      for (const [job, owner] of ownerOfJob) {
        const key = ownerKey(owner);
        for (const [faulty, fault] of figureFaults)
          if (ownerKey(faulty) === key && this.#holders.includes(job)) {
            this.#refuseFaulted(job, fault, "owner retained");
            result.refusedJobs = true;
            break;
          }
      }
    return result;
  }

  /**
   * A holder's `returns`, contained: null when it names none or its callback threw (then, with
   * `refuse`, the drain's, that request is refused, typed; `servableNow` has no side effects).
   */
  #returnsOf(holder: Request, refuse = true): readonly WorkReturn[] | null {
    if (holder.returns === undefined) return null;
    try {
      return holder.returns();
    } catch (error) {
      if (refuse) this.#refuseFaulted(holder, error, "returns");
      return null;
    }
  }

  /** A holder's owner: its own, else its chain's (`HolderChain.holdings`); contained as above. */
  #ownerOf(holder: Request, refuse = true): LentHoldings | null {
    let owner: LentHoldings | undefined = holder.owner;
    if (owner === undefined) {
      const holdings = holder.chain?.holdings;
      if (holdings === undefined) return null;
      try {
        owner = holdings();
      } catch (error) {
        if (refuse) this.#refuseFaulted(holder, error, "holder chain's holdings");
        return null;
      }
    }
    // Its grant list must be readable: a throw refuses the job, typed. Read
    // once so the order reads this list (`OwnerAsRead`).
    try {
      return asRead(owner, owner.grants);
    } catch (error) {
      if (refuse) this.#refuseFaulted(holder, error, "owner grants");
      return null;
    }
  }

  /** A request's `holdings`, contained: a throw refuses that request (typed, with `refuse`). */
  #holdingsOf(request: Request, refuse = true): WaitingHoldings | null {
    if (request.holdings === null) return null;
    try {
      return request.holdings();
    } catch (error) {
      if (refuse) this.#refuseFaulted(request, error, "holdings");
      return null;
    }
  }

  /** A caller's callback threw inside the drain: that request is refused with a typed error, the
   * drain goes on, and nothing escapes through whichever release ran the drain. */
  #refuseFaulted(request: Request, error: unknown, callback: string): void {
    const queue = this.#queueOf(request);
    if (queue !== null) this.#reject(queue, request, callbackFault(request.label, callback, error));
  }

  registerPermanent(
    bytes: () => number,
    label = "owner lifetime holdings",
    /** The grant that holds it, when one does (the quiet watch leaves it out). */
    grant?: Grant,
    /**
     * Optional breakdown for lifetime bytes held inside shared grants outside `#permanentGrants`
     * (e.g. the write path's accounts) so `otherWorkHeldBytes` does not count them as releasable
     * concurrent work. When `grants` is omitted, the bytes are assumed to live on the lent owner's
     * grants and are subtracted only when `holdings.lent === undefined` (e.g. `LiveRuntime`'s
     * `CHANGE_LISTENER_BYTES` on the write path's metadata account).
     */
    grantHoldings?: LifetimeInGrants,
  ): () => void {
    this.assertMutable();
    this.#permanent.set(bytes, label);
    const held = grant instanceof GrantImpl && grant.governor === this ? grant : null;
    if (held !== null) this.#permanentGrants.add(held);
    if (grantHoldings !== undefined) this.#permanentGrantHoldings.set(bytes, grantHoldings);
    this.#drain();
    return () => {
      this.assertMutable();
      this.#permanent.delete(bytes);
      if (held !== null) this.#permanentGrants.delete(held);
      this.#permanentGrantHoldings.delete(bytes);
      this.#drain();
    };
  }

  /** Grants that hold a registered lifetime holding (`registerPermanent`'s `grant`). */
  readonly #permanentGrants = new Set<GrantImpl>();

  /** Shared-grant lifetime holdings subtracted by `otherWorkHeldBytes`. */
  readonly #permanentGrantHoldings = new Map<() => number, LifetimeInGrants>();

  /** Registered lifetime bytes that lie in `grants` (`registerPermanent`'s `grantHoldings`). */
  #lifetimeIn(grants: readonly Grant[]): number {
    let total = 0;
    for (const { grants: holding, bytes } of this.#permanentGrantHoldings.values())
      if (holding?.some((grant) => grants.includes(grant)) === true) total += Math.max(0, bytes());
    return total;
  }

  /** Work parked on an outside caller (`waitForCaller`): each registration's holdings. */
  readonly #callerWaits = new Set<() => CallerHoldings>();

  waitForCaller(holdings: () => CallerHoldings): () => void {
    this.assertMutable();
    // Its own function object: one callback registered twice is two parked works.
    const entry = () => holdings();
    this.#callerWaits.add(entry);
    this.#progress++;
    this.#drain();
    return () => {
      if (!this.#callerWaits.delete(entry)) return;
      this.#progress++;
      this.#drain();
    };
  }

  /**
   * What work parked on an outside caller holds, read once: its open grants of this governor
   * (each once) and its snapshots' pin sets. Holdings that throw name nothing (they then count as
   * finite, as before the work parked).
   */
  #parkedReads(): { readonly grants: Set<GrantImpl>; readonly pins: readonly PinSet[] } {
    const grants = new Set<GrantImpl>();
    const pins: PinSet[] = [];
    for (const read of this.#callerWaits)
      try {
        const holdings = read();
        const own: GrantImpl[] = [];
        for (const grant of holdings.grants)
          if (grant instanceof GrantImpl && grant.governor === this && !grant.closed)
            own.push(grant);
        const set = holdings.pins?.();
        for (const grant of own) grants.add(grant);
        if (set !== undefined) pins.push(set);
      } catch {
        // Names nothing.
      }
    return { grants, pins };
  }

  /** The parked works' open grants (`#parkedReads`). */
  #callerGrants(): Set<GrantImpl> {
    return this.#callerWaits.size === 0 ? new Set() : this.#parkedReads().grants;
  }

  /**
   * What the parked works' grants hold (`waitForCaller`), each grant once, leaving out the grants
   * `skip` says are counted already (a member's own, a lent owner's, a queued job's). Staying,
   * beside `#staying`.
   */
  #callerHeld(
    skip?: (grant: GrantImpl) => boolean,
    grants: Set<GrantImpl> = this.#callerGrants(),
  ): { used: number; loaned: number } {
    let used = 0,
      loaned = 0;
    for (const grant of grants) {
      if (skip?.(grant) === true) continue;
      used += grant.held;
      loaned += grant.loan;
    }
    return { used, loaned };
  }

  /**
   * Each space's union over `sets` (the waiting statements' pins of it, as given) and the parked
   * works' pins of it (`#parkedReads`): every space either names. Each held object once.
   */
  static #withParkedPins(
    sets: ReadonlyMap<PinSpace, readonly PinSet[]>,
    parked: readonly PinSet[],
  ): Map<PinSpace, readonly PinSet[]> {
    const out = new Map<PinSpace, readonly PinSet[]>(sets);
    for (const set of parked) out.set(set.space, [...(out.get(set.space) ?? []), set]);
    return out;
  }

  /**
   * What work parked on an outside caller holds (`waitForCaller`): its grants, each once, and what
   * its snapshots keep from release (each space's union of their pins). Observation only.
   */
  get callerHeldBytes(): number {
    if (this.#callerWaits.size === 0) return 0;
    const { grants, pins } = this.#parkedReads();
    let total = this.#callerHeld(undefined, grants).used;
    for (const [space, sets] of Governor.#withParkedPins(new Map(), pins))
      total += unionValue(space, sets);
    return total;
  }

  #refusedGrowths = 0;

  /** `MemoryGovernor.progressStamp`: what the stall detector watches (`#watchStall`). */
  get progressStamp(): number {
    return this.#progress + this.activity;
  }

  #quietOwner: QuietOwner | null = null;
  #quietTimer: ReturnType<typeof setInterval> | null = null;

  /** `MemoryGovernor.watchQuiet`. */
  watchQuiet(owner: QuietOwner): () => void {
    const outer = this.#quietOwner;
    this.#quietOwner = owner;
    return () => {
      if (this.#quietOwner === owner) this.#quietOwner = outer;
    };
  }

  readonly #workWaits = new Set<WorkWait>();

  /**
   * Who was waiting when the watch last refused one of them: the last request in line, and the
   * waits for work. While one of these waits, a request that came later is not refused before it:
   * a client that asks again after every refusal would be refused for ever, and they never.
   */
  #stuck: { readonly last: number; readonly works: ReadonlySet<WorkWait> } = {
    last: 0,
    works: new Set(),
  };

  /** `MemoryGovernor.waitForWork`. */
  waitForWork(wait: WorkWait): () => void {
    this.#workWaits.add(wait);
    this.#watchQueues();
    return () => {
      this.#workWaits.delete(wait);
    };
  }

  /** Starts the watch with the first wait; the first tick that finds none ends it. */
  #watchQueues(): void {
    if (this.#quietTimer !== null || this.#quietOwner === null) return;
    const read = (owner: QuietOwner | null) => this.progressStamp + (owner?.moved() ?? 0);
    let stamp = read(this.#quietOwner),
      quiet = 0;
    const timer = setInterval(() => {
      const owner = this.#quietOwner;
      if (
        owner === null ||
        this.#holders.length +
          this.#session.length +
          this.#admissions.length +
          this.#workWaits.size ===
          0
      ) {
        clearInterval(timer);
        this.#quietTimer = null;
        return;
      }
      const last = stamp;
      stamp = read(owner);
      const refuse = stamp === last ? this.#stuckWait(owner) : null;
      if (refuse === null) quiet = 0;
      else if (++quiet >= QUIET_TICKS) {
        quiet = 0;
        refuse();
      }
    }, QUIET_TICK_MS);
    this.#quietTimer = timer;
    (timer as { unref?: () => void }).unref?.();
  }

  /** `MemoryGovernor.refusedGrowths`: observational count of refused non-blocking growths. */
  get refusedGrowths(): number {
    return this.#refusedGrowths;
  }

  /**
   * Refuses the youngest waiting request that nothing running could serve, or null while something
   * could. Structural only: it never says how long things stay so.
   *
   * Only requests a statement waits for: background growth (a flush, a merge, recovery) waits, and
   * is served once the statement it waits for is refused. Running work (another statement, a
   * flush, a merge, an export) holds a grant while it runs, and nothing is refused beside it. A
   * grant that keeps only idle credit counts as running too (a query between batches keeps its
   * minimum). Four kinds of holder are not running:
   * - the statement itself and the writer it holds: it waits (`QuietOwner.keeps`);
   * - every other waiting request, and what it keeps: it frees nothing while it waits (so a
   *   reader queued behind a bulk write beside a live query is not counted as running work);
   * - what only an outside caller frees: a cursor whose client has not taken its frames
   *   (`waitForCaller`), and the caches' pinned bytes (live queries).
   * - idle credit that the queries running in phases share: the head of the queue has it already.
   *
   * One wait is left: a statement without the writer's turn waits for an open transaction whose
   * caller has the next move, since its idle timeout ends it.
   */
  #stuckWait(owner: QuietOwner): (() => void) | null {
    if (this.#loans.length > 0) return null;
    // Growth is served in order: the head's reclaim was asked, and none is pending.
    const ahead = this.#holders[0];
    if (ahead !== undefined && (ahead.pending.size > 0 || !ahead.reclaimTried)) return null;
    try {
      if (!owner.still()) return null;
      const writer = owner.keeps();
      const waiting = [...this.#holders, ...this.#session, ...this.#admissions];
      if (waiting.length > 0)
        for (const cache of this.#caches) if (cache.evictableBytes > 0) return null;
      const keeps = new Set<Grant>([...writer.grants, ...(writer.lent?.grants ?? [])]);
      const holdsTurn = (request: Request) =>
        request.statementWaits === true || request.holdings?.().lent !== undefined;
      const works = [...this.#workWaits].filter((wait) => wait.applies());
      for (const request of waiting) {
        if (request.pending.size > 0) return null;
        for (const grant of request.holdings?.().grants ?? []) keeps.add(grant);
      }
      const parked = this.#callerGrants();
      // The open transaction's caller has the next move: it runs no statement that writes, or its
      // cursor waits to be read.
      const callersTransaction =
        owner.idleTransaction() || writer.grants.some((grant) => parked.has(grant as GrantImpl));
      for (const grant of this.#grants) {
        if (grant.closed || grant.held === 0 || this.#idleCredit.has(grant)) continue;
        if (!keeps.has(grant) && !this.#permanentGrants.has(grant) && !parked.has(grant))
          return null;
      }
      // One that has room waits only for its place in line: it is served once the one it waits
      // behind is refused, so one that lacks room goes first.
      const lacksRoom = (request: Request) =>
        this.#missing(request.bytes, request.includesProgress) > 0;
      const candidates = waiting.filter((request) => {
        if (request.chain !== undefined && !request.statementWaits && request.holdings === null)
          return false;
        if (!holdsTurn(request) && callersTransaction) return false;
        // The drain asks the reclaim when it reaches a statement, which it never does while a read
        // step or growth waits ahead of it. Those wait for memory nothing frees, and the statement
        // for them: only refusing it unties them.
        return request.reclaimTried || this.#reads.length > 0 || ahead !== undefined;
      });
      const before = this.#stuck;
      const earlier = candidates.filter((request) => request.seq <= before.last);
      const stillWorks = works.filter((wait) => before.works.has(wait));
      const newRound = earlier.length === 0 && stillWorks.length === 0;
      const round = newRound
        ? {
            last: waiting.reduce((most, request) => Math.max(most, request.seq), 0),
            works: new Set(works),
          }
        : before;
      const refuses = (refuse: () => void) => () => {
        this.#stuck = round;
        refuse();
      };
      let youngest: Request | null = null;
      for (const request of newRound ? candidates : earlier) {
        const short = lacksRoom(request);
        if (
          youngest === null ||
          (short === lacksRoom(youngest) ? request.seq > youngest.seq : short)
        )
          youngest = request;
      }
      const lent = writer.lent === undefined ? {} : { lent: writer.lent };
      if (youngest === null) {
        // A wait that asks for nothing goes last: refusing a request may be all it waits for.
        const wait = (newRound ? works : stillWorks).at(-1);
        if (wait === undefined) return null;
        return refuses(() => {
          wait.refuse(this.#quietRefusal(wait.label, wait.bytes(), writer));
        });
      }
      const request = youngest;
      return refuses(() => {
        const queue = this.#queueOf(request);
        if (queue === null) return;
        // What the statement with the turn keeps comes back when it ends, for any other.
        const holdings =
          holdsTurn(request) || !owner.taken()
            ? { ...(request.holdings?.() ?? writer), ...lent }
            : (request.holdings?.() ?? { grants: [] });
        this.#reject(
          queue,
          request,
          this.#quietRefusal(request.label, request.bytes, holdings, request.includesProgress),
        );
      });
    } catch {
      return null;
    }
  }

  /** Transient (`overCap: false`) when closing the open cursors and live queries would make room,
   * or what a cache holds and cannot give back yet (a live result its page has not acknowledged),
   * or room in a full browser storage (`#passingBytes`), deterministic (`overCap`) otherwise. */
  #quietRefusal(
    label: string,
    bytes: number,
    holdings: WaitingHoldings,
    includesProgress = false,
  ): MemoryAdmissionError {
    const room = (freed: number) =>
      Math.max(
        0,
        roomMost(this, { used: this.usedBytes - freed, loaned: 0, idle: 0 }, includesProgress),
      );
    const free = room(0);
    const otherWork = this.otherWorkHeldBytes(holdings) + this.#parkedPinsBeside(holdings);
    let cached = -this.pinnedCacheBytes;
    for (const held of this.#cacheHeld.values()) cached += held;
    if (
      otherWork + cached > 0 &&
      room(otherWork + cached) >= bytes &&
      bytes <= this.usableCapacity(includesProgress)
    )
      return new BesideOthersError(label, bytes, free);
    const passing = this.#passingBytes;
    return passing > 0 && room(otherWork + passing) >= bytes
      ? new MemoryAdmissionError(label, bytes, free, STORAGE_FULL_HOLDS)
      : deterministicAdmissionError(
          label,
          bytes,
          free,
          "needs memory that nothing running beside it will free: plan smaller batches",
        );
  }

  /** What the lent owner in `holdings` keeps only for parked works' snapshots: it comes back once
   * their callers read or close them. */
  #parkedPinsBeside(holdings: WaitingHoldings): number {
    const space = holdings.lent?.pins;
    if (space === undefined || this.#callerWaits.size === 0) return 0;
    const parked = this.#parkedReads().pins.filter((set) => set.space === space);
    const own = holdings.pins?.();
    const kept = own?.space === space ? [own] : [];
    return Math.max(0, unionValue(space, [...parked, ...kept]) - unionValue(space, kept));
  }

  /**
   * Bytes held by work outside `holdings` that closing or finishing other statements, live queries,
   * or open cursors could release: other non-permanent grants (including parked cursors), plus
   * cache-pinned bytes (live queries). Excludes lifetime holdings (`#permanentGrants` and
   * shared-grant lifetime portions registered via `registerPermanent`) and `holdings`'s own grants
   * (and lent writer grants).
   */
  otherWorkHeldBytes(holdings: WaitingHoldings): number {
    const keeps = new Set<Grant>([...holdings.grants, ...(holdings.lent?.grants ?? [])]);
    let grantsTotal = 0;
    for (const grant of this.#grants) {
      if (
        !grant.closed &&
        grant.held > 0 &&
        !keeps.has(grant) &&
        !this.#permanentGrants.has(grant)
      ) {
        grantsTotal += grant.held;
      }
    }
    let permanentInOtherGrants = 0;
    for (const entry of this.#permanentGrantHoldings.values()) {
      const permanentBytes = Math.max(0, entry.bytes());
      if (permanentBytes === 0) continue;
      if (entry.grants === undefined) {
        if (holdings.lent === undefined && grantsTotal > 0) {
          permanentInOtherGrants += permanentBytes;
        }
        continue;
      }
      let included = 0;
      for (const grant of entry.grants) {
        if (
          grant instanceof GrantImpl &&
          grant.governor === this &&
          !grant.closed &&
          grant.held > 0 &&
          !keeps.has(grant) &&
          !this.#permanentGrants.has(grant)
        ) {
          included += grant.held;
        }
      }
      if (included > 0) permanentInOtherGrants += Math.min(included, permanentBytes);
    }
    return this.pinnedCacheBytes + Math.max(0, grantsTotal - permanentInOtherGrants);
  }

  /** Sum of `grant.held` across unique open underlying grants belonging to this governor. */
  grantsHeldBytes(grants: readonly Grant[]): number {
    const seen = new Set<GrantImpl>();
    let total = 0;
    for (const grant of grants) {
      if (
        grant instanceof GrantImpl &&
        grant.governor === this &&
        !grant.closed &&
        !seen.has(grant)
      ) {
        seen.add(grant);
        total += grant.held;
      }
    }
    return total;
  }

  /** Evictable bytes currently held across all registered caches. */
  get evictableCacheBytes(): number {
    let total = 0;
    for (const cache of this.#caches) {
      const held = this.#cacheHeld.get(cache) ?? 0;
      let evictable: number;
      try {
        evictable = cache.evictableBytes;
      } catch {
        evictable = 0;
      }
      total += Math.min(held, Math.max(0, Number.isFinite(evictable) ? evictable : 0));
    }
    return total;
  }

  /** Subset of `permanentBytes` held only while browser storage is full (`LifetimeInGrants.passing`). */
  get passingBytes(): number {
    return this.#passingBytes;
  }

  get #passingBytes(): number {
    let total = 0;
    for (const { passing } of this.#permanentGrantHoldings.values()) total += passing?.() ?? 0;
    return total;
  }

  /** Lifetime holdings registered by owners (`registerPermanent`). */
  get permanentBytes(): number {
    let total = 0;
    for (const bytes of this.#permanent.keys()) total += bytes();
    return total;
  }

  /**
   * What the registered caches hold that only an outside event releases (`EvictableCache
   * .pinnedBytes`), each no more than it holds. A cache whose figure throws counts what it holds.
   */
  get pinnedCacheBytes(): number {
    let total = 0;
    for (const cache of this.#caches) {
      const held = this.#cacheHeld.get(cache) ?? 0;
      let pinned: number;
      try {
        pinned = cache.pinnedBytes ?? 0;
      } catch {
        pinned = held;
      }
      total += Math.min(held, Math.max(0, Number.isFinite(pinned) ? pinned : held));
    }
    return total;
  }

  /**
   * What stays however long a waiting statement waits, beside what each keeps: the registered
   * lifetime holdings and the caches' pinned bytes (`pinnedCacheBytes`). The safety order's floor.
   */
  get #staying(): number {
    return this.permanentBytes + this.pinnedCacheBytes;
  }

  /** The most one request may ever be granted while the registered lifetime holdings persist:
   * the cap (with `includesProgress`) or `cap - reserve`, less every registered permanent
   * holding (GOVERNOR-WAIT-POLICY). A request above it is refused with 53200 at once; one at or
   * below it is served once the holder chains ahead of it finish. */
  usableCapacity(includesProgress = false): number {
    return (
      (includesProgress ? this.capBytes : this.capBytes - this.reserveBytes) - this.permanentBytes
    );
  }

  /** The inputs of the last knot check that found no knot (`#knotInputs`); null: none kept. */
  #noKnotAt: readonly number[] | null = null;
  /** Numbers standing for objects in `#knotInputs` (identity, never reused while held). */
  readonly #inputIds = new WeakMap<object, number>();
  #nextInputId = 1;
  #inputId(of: object): number {
    let id = this.#inputIds.get(of);
    if (id === undefined) this.#inputIds.set(of, (id = this.#nextInputId++));
    return id;
  }

  /**
   * Everything `#bank` reads, as numbers, for the knot check's cache: the permanent
   * holdings and the cap; each member's request, demand, class, tier, unasked, pin, pin membership
   * and grants (each by identity, with what it holds and lends, whether it is open, spillable or
   * idle credit), what its work names in `returns`, and its pin set by identity with its space's
   * version (`PinSpace.version`: every union of subsets the order reads); each queued job's request,
   * size, class, returns (grant, bytes) and owner; each owner's grants, pin space, and its figure
   * at the pins that lie in it and at 0 (`LentHoldings.retained`'s contract makes those decide it);
   * each union of pins; and, beside a job naming nothing, what is held now. Not what finite holders
   * hold otherwise: the order releases them. Null when a callback throws (then the order runs, and
   * refuses it), or a pin space has no version (then it always runs).
   */
  #knotInputs(members: readonly Member[]): number[] | null {
    const out: number[] = [
      this.permanentBytes,
      this.pinnedCacheBytes,
      this.capBytes,
      this.reserveBytes,
      members.length,
    ];
    // Work parked on an outside caller: each grant by identity, with what it holds and lends, and
    // each pin set by identity with its space's version (a space without one: never cached).
    const parked = this.#parkedReads();
    out.push(parked.grants.size, parked.pins.length);
    for (const g of parked.grants) out.push(g.serial, g.held, g.loan);
    for (const set of parked.pins) {
      const version = set.space.version?.();
      if (version === undefined) return null;
      out.push(this.#inputId(set.space), this.#inputId(set), version);
    }
    const grant = (g: Grant) => {
      const live = g instanceof GrantImpl && g.governor === this && !g.closed;
      out.push(
        g instanceof GrantImpl ? g.serial : this.#inputId(g),
        live ? 1 : 0,
        live ? g.held : 0,
        live ? g.loan : 0,
        live && g.spillable ? 1 : 0,
        live && this.#idleCredit.has(g) ? 1 : 0,
      );
    };
    // Each owner by its place in this check (its grants are pushed with it below): a different
    // set of owners, or another order, is another input.
    const owners = new Map<unknown, { owner: LentHoldings; pins: number; at: number }>();
    const ownerOf = (owner: LentHoldings) => {
      const key = ownerKey(owner);
      let entry = owners.get(key);
      if (entry === undefined) owners.set(key, (entry = { owner, pins: 0, at: owners.size + 1 }));
      return entry;
    };
    // The parked works' pins join their space's union, as `#bank` joins them: an owner's figure
    // is read at that union even when no waiting member pins in its space.
    const unions = new Map<PinSpace, PinSet[]>();
    for (const set of parked.pins) {
      let union = unions.get(set.space);
      if (union === undefined) unions.set(set.space, (union = []));
      union.push(set);
    }
    try {
      for (const m of members) {
        const pinned = m.holdings.pinned?.() ?? 0;
        out.push(
          m.request === null ? 0 : m.request.seq,
          m.demand,
          m.whole ? 1 : 0,
          m.unasked ? 1 : 0,
          m.tier,
          pinned,
          m.holdings.retainedInput?.() ?? 0,
          m.holdings.grants.length,
        );
        for (const g of m.holdings.grants) grant(g);
        // What its own work names in `returns`.
        out.push(m.named?.length ?? 0);
        for (const g of m.named ?? []) grant(g);
        const set = m.holdings.pins?.();
        if (set !== undefined) {
          // The set by identity, and its space's version: every union over these sets is then
          // the same (`PinSpace.version`). A space without one: never cached.
          const version = set.space.version?.();
          if (version === undefined) return null;
          out.push(this.#inputId(set.space), this.#inputId(set), version);
          let union = unions.get(set.space);
          if (union === undefined) unions.set(set.space, (union = []));
          union.push(set);
        } else out.push(0);
        const lent = m.holdings.lent;
        if (lent !== undefined) {
          const entry = ownerOf(lent);
          out.push(entry.at);
          if (set === undefined) entry.pins += pinned;
        } else out.push(0);
      }
      let unnamed = false;
      for (const job of this.#holders) {
        if (job.holdings !== null) continue;
        out.push(job.seq, job.bytes, job.includesProgress ? 1 : 0);
        const returns = job.returns?.() ?? null;
        out.push(returns === null ? -1 : returns.length);
        for (const { grant: g, bytes } of returns ?? []) {
          grant(g);
          out.push(bytes);
        }
        const owner = job.owner ?? job.chain?.holdings?.() ?? null;
        if (owner !== null) {
          const entry = ownerOf(owner);
          out.push(entry.at);
        } else out.push(0);
        if (returns === null && job.owner === undefined) unnamed = true;
      }
      // Each union's value, and each owner's figure at the pins the order counts in it (its
      // members' figures and the unions of its space) and at 0.
      const unionValues = new Map<PinSpace, number>();
      for (const [space, sets] of unions) {
        const value = unionValue(space, sets);
        unionValues.set(space, value);
        out.push(this.#inputId(space), value);
      }
      for (const entry of owners.values()) {
        out.push(
          entry.owner.grants.length,
          entry.owner.pins === undefined ? 0 : this.#inputId(entry.owner.pins),
        );
        for (const g of entry.owner.grants) grant(g);
        const spaced =
          entry.owner.pins === undefined ? 0 : (unionValues.get(entry.owner.pins) ?? 0);
        out.push(retainedOf(entry.owner, entry.pins + spaced));
        out.push(retainedOf(entry.owner, 0));
        // Placed (`retainedIn`): its amounts have no stated shape in the pins, so no two reads
        // decide them at the pins the order reads as members leave: never cached.
        if (entry.owner.retainedIn !== undefined) return null;
      }
      if (unnamed) out.push(this.usedBytes, this.#loaned);
    } catch {
      return null;
    }
    return out;
  }

  /** `#allFit`'s owners, in the order's order (cleared at each check). */
  readonly #allFitOwners = new Map<unknown, LentHoldings>();
  /** What every waiting member keeps, kept across drains (`KnotLedger`). */
  readonly #ledger = new KnotLedger({
    open: (grant): grant is GrantImpl =>
      grant instanceof GrantImpl && grant.governor === this && !grant.closed,
    idle: (grant) => this.#idleCredit.has(grant),
  });

  /**
   * `#bank`'s opening state (every job still queued), from the ledger, and whether every job and
   * every member fits beside it (`#bank`'s `knotOnly` stop): then nothing is blocked, in any order.
   * Null when a callback throws: the order runs, and refuses it.
   */
  #allFit(members: readonly Member[]): { fits: boolean; state: RoomState } | null {
    const open = (grant: Grant): grant is GrantImpl =>
      grant instanceof GrantImpl && grant.governor === this && !grant.closed;
    const ledger = this.#ledger;
    ledger.sync(members);
    const totals = ledger.totals();
    let used = this.#staying + totals.used,
      loaned = totals.loaned;
    // What work parked on an outside caller keeps (`waitForCaller`): its pins join their space's
    // union (as `#bank` joins them), its grants count below.
    const parkedNow = this.#parkedReads();
    let unionValues: ReadonlyMap<PinSpace, number> = totals.unions;
    if (parkedNow.pins.length > 0) {
      const merged = new Map(totals.unions);
      const bySpace = new Map<PinSpace, PinSet[]>();
      for (const set of parkedNow.pins) {
        let sets = bySpace.get(set.space);
        if (sets === undefined) bySpace.set(set.space, (sets = []));
        sets.push(set);
      }
      for (const [space, sets] of bySpace) {
        const value = unionValue(space, [...ledger.setsOf(space), ...sets]);
        used += value - (totals.unions.get(space) ?? 0);
        merged.set(space, value);
      }
      unionValues = merged;
    }
    // Owners in the order's order: the members' lent owners, then the queued jobs' owners.
    const owners = this.#allFitOwners;
    owners.clear();
    const jobs: Array<{ readonly job: Request; readonly returns: readonly WorkReturn[] | null }> =
      [];
    // An owner's grant list may be computed when read (the engine's writer): one that throws
    // sends the check to the order, which refuses its request, typed.
    try {
      for (const member of members) {
        const lent = member.holdings.lent;
        if (lent !== undefined) {
          const key = ownerKey(lent);
          if (!owners.has(key)) owners.set(key, lent);
        }
      }
      for (const job of this.#holders) {
        if (job.holdings !== null) continue;
        const returns = job.returns === undefined ? null : job.returns();
        const raw = job.owner ?? job.chain?.holdings?.() ?? null;
        // Its list read once (`OwnerAsRead`).
        const owner = raw === null ? null : asRead(raw, raw.grants);
        if (owner !== null) {
          owner.retained(0);
          const key = ownerKey(owner);
          if (!owners.has(key)) owners.set(key, owner);
        }
        jobs.push({ job, returns });
      }
    } catch {
      this.#boundReads = null;
      return null;
    }
    // What the order reads (`#boundReads`): from what was just read, with no callback read again.
    const reads = new Set<Grant>();
    for (const member of members) {
      for (const grant of member.holdings.grants) reads.add(grant);
      for (const grant of member.named ?? []) reads.add(grant);
    }
    for (const owner of owners.values()) for (const grant of owner.grants) reads.add(grant);
    for (const { returns } of jobs) for (const { grant } of returns ?? []) reads.add(grant);
    // Work parked on its caller keeps its grants beside every member (`#callerHeld` below): bytes
    // moved into one change what stays and must trigger `#refuseDropped`.
    for (const grant of parkedNow.grants) reads.add(grant);
    this.#boundReads = reads;
    // Pins by identity lie in the owner of their space (the first counted), else in none.
    const unionIn = new Map<unknown, number>();
    for (const [space, value] of unionValues)
      for (const [key, owner] of owners)
        if (owner.pins === space) {
          unionIn.set(key, (unionIn.get(key) ?? 0) + value);
          break;
        }
    const lentGrants = new Set<Grant>();
    for (const [key, owner] of owners) {
      const pins = (totals.plainIn.get(key) ?? 0) + (unionIn.get(key) ?? 0);
      let kept: number;
      try {
        kept = Math.max(0, retainedOf(owner, pins));
      } catch (fault) {
        if (fault instanceof OwnerFigureContractError) throw fault;
        return null;
      }
      let loans = 0,
        outside = 0;
      const keptHere: Grant[] = [];
      for (const grant of new Set(owner.grants)) {
        lentGrants.add(grant);
        // A grant a member keeps counts with it, whole, its loans its own; the owner's figure
        // counts beside it, placed or as far as its other open grants hold it (as `#bank`).
        if (!open(grant)) continue;
        if (ledger.kept(grant)) {
          keptHere.push(grant);
          continue;
        }
        outside += grant.held;
        loans += grant.loan;
      }
      let share: number | null;
      try {
        share = placedShare(owner, keptHere, pins, "the safety order", outside);
      } catch {
        // The contract broken, or the placement threw (all `placedShare` throws): the order
        // refuses its members, typed.
        return null;
      }
      kept = keptBeside(kept, share, outside);
      used += kept;
      loaned += Math.min(loans, kept);
    }
    // What queued maintenance holds while it waits, each grant once.
    const held = new Set<GrantImpl>();
    for (const { returns } of jobs)
      for (const { grant } of returns ?? [])
        if (open(grant) && !ledger.kept(grant) && !lentGrants.has(grant)) held.add(grant);
    for (const grant of held) {
      used += grant.held;
      loaned += grant.loan;
    }
    // What work parked on an outside caller holds stays, each grant once (as `#bank`).
    const parked = this.#callerHeld(
      (grant) => ledger.kept(grant) || lentGrants.has(grant) || held.has(grant),
      parkedNow.grants,
    );
    used += parked.used;
    loaned += parked.loaned;
    const state: RoomState = { used, loaned, idle: 0 };
    let now: RoomState | null = null;
    for (const { job, returns } of jobs) {
      if (roomShortfall(this, state, job.bytes, job.includesProgress) > 0)
        return { fits: false, state };
      // A job naming nothing is served only once it fits beside what is held now.
      if (returns === null && job.owner === undefined) {
        now ??= this.#heldNow(members);
        if (roomShortfall(this, now, job.bytes, job.includesProgress) > 0)
          return { fits: false, state };
      }
    }
    for (const member of members)
      if (roomShortfall(this, state, member.demand, member.whole) > 0)
        return { fits: false, state };
    return { fits: true, state };
  }

  /**
   * The members the order must still judge once those it may serve first are gone, or null when
   * none may go first (`#breakKnots`). A member that fits beside everything every member and job
   * keeps (`opening`, `#allFit`'s state) fits after anyone leaves, a member leaving only lowering
   * the state (`LentHoldings.retained`'s contract); so it goes first, in any order, when the order
   * reaches its tier then: no member left to judge is in a tier before it, and, beyond the
   * maintenance tier, no job is (a job that does not fit at once keeps every later tier waiting).
   * The order over the rest then gives the same answer as the whole order.
   */
  #rest(members: readonly Member[], opening: RoomState): Member[] | null {
    let jobWaits = false;
    let now: RoomState | null = null;
    for (const job of this.#holders) {
      if (job.holdings !== null) continue;
      const unnamed = job.returns === undefined && job.owner === undefined;
      if (roomShortfall(this, opening, job.bytes, job.includesProgress) > 0) jobWaits = true;
      else if (unnamed) {
        now ??= this.#heldNow(members);
        if (roomShortfall(this, now, job.bytes, job.includesProgress) > 0) jobWaits = true;
      }
      if (jobWaits) break;
    }
    // The first tier with a member that does not fit at once (or the maintenance tier's jobs).
    let first = jobWaits ? TIER_MAINTENANCE : Infinity;
    for (const member of members)
      if (member.tier < first && roomShortfall(this, opening, member.demand, member.whole) > 0)
        first = member.tier;
    if (first === Infinity) return null;
    // A later tier than `first` stays (with a job waiting, `first` is the maintenance tier, so
    // that covers every statement tier).
    const rest: Member[] = [];
    for (const member of members)
      if (member.tier > first || roomShortfall(this, opening, member.demand, member.whole) > 0)
        rest.push(member);
    return rest.length < members.length ? rest : null;
  }

  /** What is held now, less the members' own spillable grants whose reclaim is not asked yet. */
  #heldNow(members: readonly Member[]): RoomState {
    let ownSpillable = 0;
    const seen = new Set<Grant>();
    for (const member of members)
      if (member.unasked)
        for (const grant of member.holdings.grants)
          if (
            grant instanceof GrantImpl &&
            grant.governor === this &&
            !grant.closed &&
            grant.spillable &&
            !seen.has(grant)
          ) {
            seen.add(grant);
            ownSpillable += grant.held;
          }
    return { used: this.usedBytes - ownSpillable, loaned: this.#loaned, idle: 0 };
  }

  /**
   * GOVERNOR-WAIT-POLICY point 5 over every waiting statement at once (`#bank`): when a knot
   * remains that no finite holder's release can untie, its youngest member (the request queued
   * last) is refused with 53200, never left waiting, and the order is run again without it. One
   * statement alone in its knot is the single-request bound. A refused request may have blocked
   * others: the drain serves again then.
   *
   * Only a member of the knot is refused, never a bystander that waits behind it:
   * a request of a lower tier, or one that needs only the credit of a member whose transaction
   * ends (a finite holder once that member is refused). A blocked member is in the knot when it
   * cannot be served even with every other blocked member gone (it alone can never fit), or when
   * its going lets another blocked member or queued maintenance proceed.
   */
  #breakKnots(): boolean {
    // No knot without a waiting statement; clear the ledger so no member is retained.
    if (this.#session.length === 0 && this.#admissions.length === 0 && this.#holders.length === 0) {
      this.#ledger.clear();
      this.#allFitOwners.clear();
      return false;
    }
    let refused = false;
    for (;;) {
      const members = this.#members();
      if (this.#refuseBesideOutside(members)) {
        refused = true;
        continue;
      }
      if (this.#outsideBlockWatchers.size > 0) this.#notifyOutsideBlockWatchers(members);
      if (members.length === 0) {
        this.#ledger.clear();
        this.#allFitOwners.clear();
        return refused;
      }
      // Everyone fits beside everything every member and job keeps at once: no knot, in any order.
      // Decided from the ledger, which re-reads only the members whose inputs changed.
      // A callback that changed a queue while the ledger was read (an owner's figure that
      // cancels work): its answer is not this queue's; the order decides.
      const progress = this.#progress;
      const stats = Governor.knotCacheStats;
      const quick = this.#allFit(members);
      if (quick?.fits === true && this.#progress === progress) {
        // Test builds: the order's own opening state must be the ledger's, and the order read
        // eagerly must find no knot (`VERIFY_KNOT_CACHE`).
        if (VERIFY_KNOT_CACHE) {
          const order = this.#bank(members, false, [], true);
          if (order.state.used !== quick.state.used || order.state.loaned !== quick.state.loaned)
            throw new StaleKnotLedgerError(quick.state, order.state);
          const eager = this.#bank(members, false, [], false, true).blocked;
          if (eager.length > 0)
            throw new KnotCacheInvariantError(
              eager.map((member) => member.request?.label ?? "servableNow"),
            );
        }
        if (stats !== null) {
          stats.fits = (stats.fits ?? 0) + 1;
          stats.rejudged = (stats.rejudged ?? 0) + this.#ledger.rejudged;
        }
        return refused;
      }
      // Not everyone fits at once. Those that fit beside everything kept, and that the order may
      // serve before the rest (`#rest`), are served first in any order; what is left is the order
      // over the rest alone, usually a member or two, avoiding re-checking the whole order on
      // every drain.
      if (quick !== null && this.#progress === progress) {
        const rest = this.#rest(members, quick.state);
        if (rest !== null) {
          const order = this.#bank(rest, true, [], true);
          if (order.refusedJobs) {
            this.#noKnotAt = null;
            refused = true;
            continue;
          }
          if (order.blocked.length === 0 && this.#progress === progress) {
            // Test builds: the whole order read eagerly must find no knot either.
            if (VERIFY_KNOT_CACHE) {
              const eager = this.#bank(members, false, [], false, true).blocked;
              if (eager.length > 0)
                throw new KnotCacheInvariantError(
                  eager.map((member) => member.request?.label ?? "servableNow"),
                );
            }
            if (stats !== null) stats.rest = (stats.rest ?? 0) + 1;
            return refused;
          }
        }
      }
      // The order depends only on its inputs (`#knotInputs`), never on what finite holders hold:
      // with the same inputs as the last check that found no knot, it finds none again.
      const inputs = this.#knotInputs(members);
      const hit = inputs !== null && this.#noKnotAt !== null && sameInputs(inputs, this.#noKnotAt);
      if (stats !== null) {
        if (hit) stats.hits += 1;
        else stats.misses += 1;
      }
      if (hit) {
        // Test builds: the whole order, with no side effects and no shortcut, must agree
        // (`VERIFY_KNOT_CACHE`).
        if (VERIFY_KNOT_CACHE) {
          const { blocked } = this.#bank(members, false, [], false, true);
          if (blocked.length > 0)
            throw new KnotCacheInvariantError(
              blocked.map((member) => member.request?.label ?? "servableNow"),
            );
        }
        return refused;
      }
      const { blocked, state, refusedJobs, without } = this.#bank(members, true, [], true);
      // Jobs whose owner's figure threw were just refused: what was blocked was judged with them
      // still queued. Judge again without them rather than refusing a statement on that.
      if (refusedJobs) {
        this.#noKnotAt = null;
        refused = true;
        continue;
      }
      if (blocked.length === 0) {
        // Test builds: the order's shortcuts (`LentHoldings.retained`'s contract) must agree with
        // the order read eagerly: a figure that breaks the contract throws here, never a stall.
        if (VERIFY_KNOT_CACHE) {
          const eager = this.#bank(members, false, [], false, true).blocked;
          if (eager.length > 0)
            throw new KnotCacheInvariantError(
              eager.map((member) => member.request?.label ?? "servableNow"),
            );
        }
        this.#noKnotAt = inputs;
        return refused;
      }
      this.#noKnotAt = null;
      if (this.#refuseHopelessGrowth(blocked)) {
        refused = true;
        continue;
      }
      const core = this.#knotCore(members, blocked);
      const request = core[0]?.request;
      if (request === null || request === undefined) return refused;
      const queue = this.#queueOf(request);
      if (queue === null) return refused;
      // The room left beside what stays, unclamped: a negative room is a shortfall the external
      // bytes must cover too before the request could fit (clamping to 0 would misclassify a
      // request that cannot fit even after external bytes are released as transient).
      const rawRoom = roomMost(this, state, request.includesProgress);
      const available = Math.max(0, rawRoom);
      const pinned = this.pinnedCacheBytes + this.callerHeldBytes;
      // The room once every outside event has released what it keeps, by the same rule: what
      // those events keep, taken out of the state exactly as it was counted, loans as loans (a
      // parked cursor's progress loan cannot be added to an ordinary request's room).
      const freed = pinned > 0 ? roomMost(this, without(), request.includesProgress) : rawRoom;
      this.#reject(
        queue,
        request,
        this.#refusal(
          request.label,
          request.bytes,
          request.includesProgress,
          available,
          // Alone, it cannot be served even once every other waiting statement has finished and
          // every finite holder has released: what remains is what it keeps, the caches' pinned
          // bytes and the lifetime holdings. Those are named only when it would fit without them;
          // else what it keeps is the cause. The pinned bytes come first: an outside event (such
          // as a client closing its live query) releases them, so a request that fits without them
          // is refused as transient.
          core.length > 1
            ? "knot"
            : // It has the room and is not reached: it queues behind the owner's own work, which
              // waits (a flush for an open transaction's end). Told "held for good" and `overCap`,
              // a 64 KiB read was named impossible for as long as that transaction was open.
              request.bytes <= rawRoom
              ? "behind"
              : pinned > 0 && request.bytes <= freed
                ? "external"
                : this.permanentBytes > 0 && request.bytes <= freed + this.permanentBytes
                  ? "lifetime"
                  : "own",
        ),
      );
      refused = true;
    }
  }

  /**
   * Growth a statement awaits that could not be served with every waiting statement gone either:
   * those behind it are bystanders, so it is refused, not they. (Refused at once, they ask again,
   * so the quiet watch never saw a quiet tick, and the statement kept its memory for good.) Not
   * while the owner's storage is at work, which may give something back.
   */
  #refuseHopelessGrowth(blocked: readonly Member[]): boolean {
    const candidate = (request: Request) =>
      request.statementWaits === true &&
      request.holdings === null &&
      request.pending.size === 0 &&
      request.reclaimTried;
    if (!this.#holders.some(candidate)) return false;
    if (blocked.some((member) => member.tier === TIER_MAINTENANCE)) return false;
    const progress = this.#progress;
    if (this.#quietOwner?.still() === false) return false;
    const { state, left } = this.#bank([], false);
    const job = left.find(candidate);
    if (job === undefined || this.#progress !== progress) return false;
    const room = roomMost(this, state, job.includesProgress);
    // It is left for want of room, not only because it names nothing it holds.
    if (job.bytes <= room) return false;
    const cause = job.bytes <= room + this.permanentBytes ? "lifetime" : "own";
    this.#reject(
      this.#holders,
      job,
      this.#refusal(job.label, job.bytes, job.includesProgress, Math.max(0, room), cause),
    );
    return true;
  }

  #findOutsideBlocked(
    members: readonly Member[],
    candidate: (request: Request) => boolean,
  ): { readonly job: Request; readonly error: MemoryAdmissionError } | null {
    if (!this.#holders.some(candidate)) return null;
    const outside = this.pinnedCacheBytes + this.callerHeldBytes;
    if (outside <= 0) return null;
    const progress = this.#progress;
    const { state, left, without } = this.#bank(members, false);
    if (this.#progress !== progress) return null;
    let freed: RoomState | null = null;
    for (const job of left) {
      if (!candidate(job)) continue;
      const rawRoom = roomMost(this, state, job.includesProgress);
      // Fits once the outside events release what they keep, counted as the state counts it (a
      // parked cursor's progress loan frees no ordinary room).
      freed ??= without();
      if (job.bytes > roomMost(this, freed, job.includesProgress)) continue;
      return {
        job,
        error: this.#refusal(
          job.label,
          job.bytes,
          job.includesProgress,
          Math.max(0, rawRoom),
          "external",
        ),
      };
    }
    return null;
  }

  /**
   * `NativeGrantGroupOptions.statementWaits`: the oldest such job the safety order never serves
   * (judged beside every waiting member, every finite holder released) that would fit without the
   * memory held for outside events is refused, transient. A job that would not fit even without
   * them is left as other owner work is. Read only while such a job waits beside such memory.
   */
  #refuseBesideOutside(members: readonly Member[]): boolean {
    const hit = this.#findOutsideBlocked(
      members,
      (request) =>
        request.statementWaits === true &&
        request.holdings === null &&
        request.pending.size === 0 &&
        request.reclaimTried,
    );
    if (hit === null) return false;
    const queue = this.#queueOf(hit.job);
    if (queue === null) return false;
    this.#reject(queue, hit.job, hit.error);
    return true;
  }

  #outsideBlockErrorFor(
    chain: HolderChain,
    members: readonly Member[],
  ): MemoryAdmissionError | null {
    return (
      this.#findOutsideBlocked(
        members,
        (request) =>
          request.chain === chain &&
          request.holdings === null &&
          request.pending.size === 0 &&
          request.reclaimTried,
      )?.error ?? null
    );
  }

  ownerWorkBlocked(chain: HolderChain, holdings: WaitingHoldings): MemoryAdmissionError | null {
    const blocked = (job: Request) =>
      job.chain === chain && job.holdings === null && job.pending.size === 0 && job.reclaimTried;
    if (!this.#holders.some(blocked)) return null;
    const guarded = guardedHoldings(holdings);
    if ("fault" in guarded)
      throw callbackFault("ownerWorkBlocked", guarded.callback, guarded.fault);
    // The statement, as a member that never finishes: what it keeps stays through the order.
    const self: Member = {
      request: null,
      holdings: guarded.holdings,
      demand: Infinity,
      whole: false,
      unasked: false,
      tier: TIER_SESSION,
      seq: Infinity,
    };
    const { state, left, without } = this.#bank([...this.#members(false), self], false);
    const job = left.find(blocked);
    if (job === undefined) return null;
    const room = Math.max(0, roomMost(this, state, job.includesProgress));
    const outside = job.bytes <= roomMost(this, without(), job.includesProgress);
    return this.#refusal(
      job.label,
      job.bytes,
      job.includesProgress,
      room,
      outside ? "external" : "own",
    );
  }

  #notifyOutsideBlockWatchers(members: readonly Member[]): void {
    const outside = this.pinnedCacheBytes + this.callerHeldBytes;
    if (outside <= 0) return;
    for (const [chain, watchers] of [...this.#outsideBlockWatchers]) {
      const error = this.#outsideBlockErrorFor(chain, members);
      if (error === null) continue;
      for (const notify of [...watchers]) {
        try {
          notify(error);
        } catch {
          // Isolate watcher failures so knot breaking and ledger cleanup cannot be aborted.
        }
      }
    }
  }

  /**
   * A minimal knot, youngest first (`#breakKnots`): starting from every
   * blocked member, youngest first, a member is dropped when the members that are not blocked
   * and the rest of the blocked still leave a knot without it; what remains is a core no smaller
   * set of the blocked forms, and its youngest is refused. A request that only waits behind the
   * knot (a lower tier, a chain of requests hanging off it, a keeper it frees nothing for) is
   * dropped, never refused. One run of the safety order per blocked member, and only when a knot
   * remains, never on a drain that makes progress.
   */
  #knotCore(members: readonly Member[], blocked: readonly Member[]): readonly Member[] {
    const blockedSet = new Set(blocked);
    const others = members.filter((other) => !blockedSet.has(other));
    let core = [...blocked].sort((a, b) => b.seq - a.seq);
    for (const member of [...core]) {
      const without = core.filter((other) => other !== member);
      if (without.length > 0 && this.#bank([...others, ...without]).blocked.length > 0)
        core = without;
    }
    return core;
  }

  #queueOf(request: Request): Request[] | null {
    for (const queue of [this.#loans, this.#reads, this.#holders, this.#session, this.#admissions])
      if (queue.includes(request)) return queue;
    return null;
  }

  /**
   * Every grant the last knot check's order read (`#allFit`, as it reads them): the members' own
   * grants and what their work names, their lent owners' accounts, and what queued jobs return and
   * their owners hold. A move of bytes into another grant changes no member's or job's room
   * (`#refuseDropped`), so it can skip the check. A grant joins these only
   * through the governor (an admission, a carve or an adoption), each of which drains and lists
   * them again. Null: unknown, judged in full.
   */
  #boundReads: Set<Grant> | null = null;

  /** A queued request that can never be served while the permanent holdings persist: 53200. */
  #refuseUnservable(): void {
    for (const queue of [this.#holders, this.#session, this.#admissions])
      for (const request of [...queue]) {
        const usable = this.usableCapacity(request.includesProgress);
        if (request.bytes > usable)
          this.#reject(
            queue,
            request,
            this.#refusal(request.label, request.bytes, request.includesProgress, usable),
          );
      }
  }

  /** Classifies a lifetime-capacity refusal using the governor's own `#refusal` rules. */
  refusalFor(
    label: string,
    bytes: number,
    includesProgress: boolean,
    capacity: number,
  ): MemoryAdmissionError {
    return this.#refusal(label, bytes, includesProgress, capacity);
  }

  /**
   * A refusal (53200), with its cause: a minimum above what the cap admits is a batch too large;
   * one within it was refused beside the registered lifetime holdings (on entry, queued by
   * `#refuseUnservable`, or a knot of one: memory held for good, the engine's own included) or in
   * a knot of waiting statements (`#breakKnots`), or, a knot of one that the lifetime holdings
   * are not the cause of, beside what it keeps itself.
   */
  #refusal(
    label: string,
    bytes: number,
    includesProgress: boolean,
    capacity: number,
    cause: "knot" | "behind" | "external" | "lifetime" | "own" = "lifetime",
  ): MemoryAdmissionError {
    const bound = includesProgress ? this.capBytes : this.capBytes - this.reserveBytes;
    // Deterministic (`overCap`): above the cap, or beside what it keeps itself or what is held for
    // good, it fails the same way on every retry, on an idle database too. Only a knot of several
    // waiting statements, or memory an outside event releases (a cache's pinned bytes: open live
    // queries), is transient: it unties once one of them finishes or closes. (A refusal beside its
    // own holdings or the lifetime holdings was reported retryable, and a client retried a SQL
    // INSERT of a 64 MiB value or a bulk UPDATE that could never fit.)
    if (bytes > bound) return deterministicAdmissionError(label, bytes, capacity);
    if (cause === "knot")
      return new BesideOthersError(
        label,
        bytes,
        capacity,
        "needs memory other waiting statements keep: retry once they finish",
      );
    if (cause === "behind") return new BehindOwnWorkError(label, bytes, capacity);
    if (cause === "external") {
      // Who keeps it: open live queries (a cache's pinned bytes), open cursors waiting for their
      // caller (`waitForCaller`), or both.
      const live = this.pinnedCacheBytes > 0,
        cursors = this.callerHeldBytes > 0;
      return new MemoryAdmissionError(
        label,
        bytes,
        capacity,
        cursors && !live
          ? "needs memory that open cursors keep until they are read, or queries until this transaction ends: read or close the cursors, or retry once they finish"
          : cursors
            ? "needs memory open live queries and cursors waiting for their caller keep: close unused live queries, read or close open cursors, or retry once they finish"
            : "needs memory open live queries keep: close unused live queries, or retry once they close",
      );
    }
    if (cause === "lifetime" && bytes <= capacity + this.#passingBytes)
      return new MemoryAdmissionError(label, bytes, capacity, STORAGE_FULL_HOLDS);
    return deterministicAdmissionError(
      label,
      bytes,
      capacity,
      cause === "lifetime"
        ? "needs memory held for good beside it"
        : "needs memory its own statement keeps beside it: plan smaller batches",
    );
  }
  readonly #caches: EvictableCache[] = [];
  readonly #grants = new Set<GrantImpl>();
  readonly #idleCredit = new Set<GrantImpl>();
  /** Grants with an `onIdleRequest` callback. */
  readonly idleHolders = new Set<GrantImpl>();
  isIdleCredit(grant: GrantImpl): boolean {
    return this.#idleCredit.has(grant);
  }
  readonly #loans: Request[] = [];
  readonly #reads: Request[] = [];
  readonly #admissions: Request[] = [];
  /** Holder growth (`holdsCredit`), the maintenance tier: served before any statement request. */
  readonly #holders: Request[] = [];
  /**
   * The session tier: requests of statements that keep credit while they wait (their holdings
   * keep more than nothing: grants, pins, a lent writer's credit). Served before new admissions,
   * so none waits behind a request that waits on the credit it keeps.
   */
  readonly #session: Request[] = [];
  #seq = 0;

  #draining = false;
  #again = false;
  /** Bytes out on loans: they count against the cap, never against the admission limit. */
  #loaned = 0;

  constructor(capBytes: number) {
    this.capBytes = capBytes;
    this.reserveBytes = reserveFor(capBytes);
  }

  #take(bytes: number): void {
    this.#progress++;
    this.usedBytes += bytes;
    this.peakBytes = Math.max(this.peakBytes, this.usedBytes);
  }

  /**
   * Bytes missing for a request: loans and complete private-progress groups may use the whole
   * cap; ordinary admissions and growth must also fit `cap − reserve` excluding shared loans.
   */
  #missing(bytes: number, loan: boolean, idle = 0): number {
    return roomShortfall(this, { used: this.usedBytes, loaned: this.#loaned, idle }, bytes, loan);
  }

  /** Room for a request, evicting the caches first (rule 6). */
  #room(bytes: number, loan: boolean, idle = 0): boolean {
    const missing = this.#missing(bytes, loan, idle);
    if (missing <= 0) return true;
    this.#evict(missing);
    return this.#missing(bytes, loan, idle) <= 0;
  }

  /** Evicts up to `bytes` across the registered caches, the entry unused longest first. */
  #evict(bytes: number): void {
    const only = this.#caches.length === 1 ? this.#caches[0] : undefined;
    if (only !== undefined) {
      if (only.evictableBytes > 0) only.evict(bytes);
      return;
    }
    let remaining = bytes;
    // A cache that frees nothing when asked is not asked again in this call.
    const stuck = new Set<EvictableCache>();
    while (remaining > 0) {
      let victim: EvictableCache | null = null;
      let oldest = Number.POSITIVE_INFINITY;
      for (const cache of this.#caches) {
        if (cache.evictableBytes <= 0 || stuck.has(cache)) continue;
        const at = cache.oldestUnusedAt ?? Number.NEGATIVE_INFINITY;
        if (victim === null || at < oldest) {
          victim = cache;
          oldest = at;
        }
      }
      if (victim === null) return;
      // One entry at a time (`evict` takes at least one): the next one may be in another cache.
      const freed = victim.evict(1);
      if (freed <= 0) stuck.add(victim);
      else remaining -= freed;
    }
  }

  repaid(bytes: number): void {
    this.#loaned -= bytes;
  }

  /** Bytes out on loans (for invariant checks). */
  get loanedBytes(): number {
    return this.#loaned;
  }

  /**
   * Growth that waits for nothing: refused while anything is queued, so growth its owner can do
   * without never takes the room a waiter is due. `required` growth may (`Grant.reclaimRoom`): a
   * running statement only holds it until it ends, which is what the waiters wait for.
   */
  grow(grant: GrantImpl, bytes: number, required = false): boolean {
    if (!required && this.queued) return false;
    if (!this.#room(bytes, false) && !(grant.takesIdle && this.#idleRoom(grant, bytes))) {
      this.#refusedGrowths++;
      return false;
    }
    this.#take(bytes);
    grant.held += bytes;
    this.#observeGrant(grant.label, "grow", bytes);
    grant.pendingGrowth = true;
    return true;
  }

  /** Room for a growth from what other holders keep idle (`onIdleRequest`). */
  #idleRoom(grant: GrantImpl, bytes: number): boolean {
    for (const holder of this.idleHolders) {
      if (holder === grant || holder.closed) continue;
      holder.idleRequest?.(this.#missing(bytes, false));
      if (this.#room(bytes, false)) return true;
    }
    return false;
  }

  /** Reclaim is serialized per holder; two readers must never spill the same store concurrently. */
  #ask(grant: GrantImpl, bytes: number, required = false): void | Promise<void> {
    if (grant.reclaiming !== null) return grant.reclaiming;
    if (grant.stepKeep !== null) {
      grant.stepKeep.asked = true;
      return;
    }
    const work = grant.reclaim?.(bytes, required);
    if (!(work instanceof Promise)) return;
    const pending = work.then(
      () => {
        grant.reclaiming = null;
      },
      (error: unknown) => {
        grant.reclaiming = null;
        throw error;
      },
    );
    grant.reclaiming = pending;
    return pending;
  }

  /** Optional breaker growth never joins admission while retaining its state. A failed
   * reclamation returns to the breaker, which must spill before making another request.
   * Native minima/progress accounts are not spillable and are never waited upon here.
   */
  async reclaimRoom(
    grant: GrantImpl,
    bytes: number,
    signal?: AbortSignal,
    required = false,
  ): Promise<boolean> {
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new RangeError("nonnegative byte count required");
    const check = () => {
      checkSignal(signal);
      if (grant.closed) throw new GrantClosedError(grant.label);
    };
    const grow = () => {
      check();
      const missing = grant.allocated + bytes - grant.held;
      if (missing > 0) return required ? grant.growRequired(missing) : grant.tryGrow(missing);
      if (required) grant.keepForStep();
      return true;
    };
    if (grow()) return true;
    for (const holder of [...this.#grants]) {
      if (holder === grant || holder.closed || !holder.spillable) continue;
      const work = this.#ask(holder, grant.allocated + bytes - grant.held, required);
      if (work !== undefined) {
        // Reclaim owns its buffers until it drains; cancellation stops this caller's
        // wait without pretending the other holder's outstanding operation finished.
        await new Promise<void>((resolve, reject) => {
          const abort = () => reject(abortReason(signal));
          ownedOrNone(signal)?.addEventListener("abort", abort, { once: true });
          void work
            .then(resolve, reject)
            .finally(() => ownedOrNone(signal)?.removeEventListener("abort", abort));
          if (signal?.aborted) abort();
        });
      }
      if (grow()) return true;
    }
    return false;
  }

  /** Fresh-read admission: cache eviction precedes cooperative spill or a whole-cap step. */
  async makeRoom(grant: GrantImpl, bytes: number, signal?: AbortSignal): Promise<boolean> {
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new RangeError("nonnegative byte count required");
    const check = () => {
      checkSignal(signal);
      if (grant.closed) throw new GrantClosedError(grant.label);
    };
    check();
    if (bytes > this.capBytes) throw new MemoryAdmissionError(grant.label, bytes, this.capBytes);
    const missing = grant.allocated + bytes - grant.held;
    if (missing <= 0) return true;
    if (grant.tryGrow(missing)) return true;
    if (grant.allocated === 0) {
      if (grant.loan > 0 || grant.loanPending) throw new ReadStepBoundaryError();
      // A fresh compatibility read must not hold an unused partial minimum while
      // waiting for the complete step. Two half-cap accounts would otherwise cycle.
      if (grant.held > 0) grant.release(grant.held);
    }
    await this.#enqueue(
      this.#reads,
      {
        bytes: missing,
        loan: false,
        grant,
        label: grant.label,
        spillable: grant.spillable,
        includesProgress: false,
      },
      signal,
      bytes,
    );
    check();
    return true;
  }

  give(bytes: number): void {
    this.#progress++;
    this.usedBytes -= bytes;
    // A zero release is an owner's wake (`release(0)`, the writer's `notifyReclaimable`): its
    // reclaimers may return more now (a publication covered what they keep), so a queued
    // admission asks each of them once more. A read still asks one holder at a time.
    if (bytes === 0)
      for (const queue of [this.#holders, this.#session, this.#admissions])
        for (const request of queue)
          if (request.readRoom === null) {
            request.asked.clear();
            request.reclaimTried = false;
          }
    this.#drain();
    if (bytes > 0) for (const listener of this.#freedWatchers) listener();
  }

  readonly #freedWatchers = new Set<() => void>();
  watchFreed(listener: () => void): () => void {
    this.#freedWatchers.add(listener);
    return () => {
      this.#freedWatchers.delete(listener);
    };
  }

  forget(grant: GrantImpl): void {
    this.#idleCredit.delete(grant);
    this.idleHolders.delete(grant);
    this.#grants.delete(grant);
    for (const queue of [this.#loans, this.#reads, this.#holders, this.#session, this.#admissions])
      for (const request of [...queue])
        if (request.grant === grant) {
          this.#progress++;
          queue.splice(queue.indexOf(request), 1);
          this.#leave(request);
          request.reject(new GrantClosedError(grant.label));
        }
  }

  /** Whether a release reentered the drain while it ran (then it runs again). */
  #releasedDuringDrain(): boolean {
    return this.#again;
  }

  /** Serves loans first (they may use the reserve), then admissions. Never reentrant. */
  #drain(): void {
    if (this.#draining) {
      this.#again = true;
      return;
    }
    // Nothing queued (the write path's every release): nothing to serve, refuse or check.
    if (
      this.#loans.length === 0 &&
      this.#reads.length === 0 &&
      this.#holders.length === 0 &&
      this.#session.length === 0 &&
      this.#admissions.length === 0
    ) {
      // The last waiter left by cancellation or refusal: release its holdings from the ledger and
      // owner cache immediately. Both are empty already on a release with nothing ever queued.
      this.#ledger.clear();
      if (this.#allFitOwners.size > 0) this.#allFitOwners.clear();
      if (this.#turnstile.size > 0) this.#openTurnstile();
      return;
    }
    this.#draining = true;
    // A round that serves, refuses and withdraws nothing, yet goes round again, is a spin.
    const guard = retryGuard("governor drain");
    const queued = () =>
      this.#loans.length +
      this.#reads.length +
      this.#holders.length +
      this.#session.length +
      this.#admissions.length;
    let progress = -1,
      waiting = -1,
      served: number;
    try {
      do {
        if (RETRY_GUARD_LIMIT !== null) {
          if (this.#progress === progress && queued() === waiting) guard.retry();
          progress = this.#progress;
          waiting = queued();
        }
        this.#again = false;
        served = this.#progress;
        if (this.#permanent.size > 0) this.#refuseUnservable();
        this.#serve(this.#loans, true);
        if (this.#loans.length === 0) {
          this.#serve(this.#reads, false);
          if (this.#reads.length === 0) {
            // The maintenance tier first (GOVERNOR-WAIT-POLICY): statement requests wait while
            // any holder growth is queued, so none can take room it needs. Scanned: work that
            // fits is served though earlier work waits.
            this.#serve(this.#holders, false, true);
            if (this.#holders.length === 0) this.#serveStatements();
            else this.#askBehindHolders();
          }
        }
        // After serving: only a group still waiting is checked, so none that fits now is refused.
        // A pass that served something goes round again first; the knot check (a few runs of the
        // safety order) runs only on a pass that served nothing. A refused group
        // may have blocked the ones behind it: serve again then.
      } while (this.#progress !== served || this.#breakKnots() || this.#releasedDuringDrain());
    } finally {
      this.#draining = false;
    }
    if (this.#turnstile.size > 0) this.#openTurnstile();
  }

  /**
   * Holder growth that waits after asking every grant may need what a statement queued behind it
   * keeps. That statement is not served, so it would never ask its own spillable grants, and the
   * knot check would count them as still coming back (`#members`, `unasked`): the two would wait
   * for each other without end. So it asks them here, once, as `#serve` would.
   */
  #askBehindHolders(): void {
    if (!this.#holders.some((job) => job.reclaimTried && job.pending.size === 0)) return;
    for (const queue of [this.#session, this.#admissions])
      for (const request of [...queue]) {
        if (request.holdings === null || request.reclaimTried || request.pending.size > 0) continue;
        const holdings = this.#holdingsOf(request);
        if (holdings === null || !queue.includes(request)) continue;
        for (const grant of holdings.grants)
          if (
            grant instanceof GrantImpl &&
            grant.governor === this &&
            !grant.closed &&
            grant.spillable &&
            grant !== request.grant &&
            !request.asked.has(grant)
          )
            this.#askFor(queue, request, grant, request.bytes);
        request.reclaimTried = true;
      }
  }

  /** Asks `grant` to give `bytes` back for `request`. True when `request` now waits for that. */
  #askFor(queue: Request[], request: Request, grant: GrantImpl, bytes: number): boolean {
    try {
      const work = this.#ask(grant, bytes);
      if (!(work instanceof Promise)) return false;
      request.asked.add(grant);
      request.pending.add(work);
      void work.then(
        () => {
          request.pending.delete(work);
          this.#drain();
        },
        (error: unknown) => {
          request.pending.delete(work);
          this.#reject(queue, request, error);
        },
      );
      return true;
    } catch (error) {
      this.#reject(queue, request, error);
      return false;
    }
  }

  /**
   * The session tier, then new admissions. A request whose statement now keeps credit moves from
   * the admissions to the session tier, in arrival order. The session tier is scanned and goes
   * before the admissions, except that once it has been served past the admissions' head
   * `SESSION_BYPASS_LIMIT` times while that head does not need the session tier's credit (it fits
   * beside everything waiting session requests keep), the head goes first: served when it fits,
   * and until then nothing of the session tier is (bounded fairness; no knot, since the head
   * waits only for finite holders). A holder whose figure leaves out a byte it keeps would make
   * that wait endless: the quiet watch then refuses the head, which lacks room (`#stuckWait`).
   */
  #serveStatements(): void {
    for (const request of [...this.#admissions]) {
      if (request.holdings === null) continue;
      const raw = this.#holdingsOf(request);
      if (raw === null || !this.#admissions.includes(request)) continue;
      // Guard its callbacks so a throw refuses it cleanly.
      const guarded = guardedHoldings(raw);
      if ("fault" in guarded) {
        this.#refuseFaulted(request, guarded.fault, guarded.callback);
        continue;
      }
      if (!this.#keeps(guarded.holdings)) continue;
      this.#admissions.splice(this.#admissions.indexOf(request), 1);
      let at = this.#session.findIndex((other) => other.seq > request.seq);
      if (at < 0) at = this.#session.length;
      this.#session.splice(at, 0, request);
    }
    const head = this.#admissions[0];
    if (
      head !== undefined &&
      this.#session.length > 0 &&
      head.bypassed >= SESSION_BYPASS_LIMIT &&
      !this.#needsSession(head)
    ) {
      // The head alone, not the admissions behind it.
      this.#serve(this.#admissions, false, false, true, head);
      if (this.#admissions[0] === head) return;
    }
    // Aging within the session tier: its oldest request, once younger
    // ones have been served past it `SESSION_BYPASS_LIMIT` times, goes first while it does not need
    // the credit the session tier keeps (it waits only for finite holders, so no knot): served when
    // it fits, and until then nothing younger of the session tier is.
    const oldest = this.#session[0];
    if (
      oldest !== undefined &&
      oldest.passed >= SESSION_BYPASS_LIMIT &&
      !this.#needsSession(oldest)
    ) {
      this.#serve(this.#session, false, false, false, oldest);
      if (this.#session[0] === oldest) return;
    }
    const before = this.#progress;
    const waiting = [...this.#session];
    this.#serve(this.#session, false, true);
    const served = waiting.filter((request) => !this.#session.includes(request));
    const now = this.#admissions[0];
    if (now !== undefined && served.length > 0 && this.#progress !== before)
      now.bypassed += served.length;
    // Each session request still waiting is passed by every younger one served.
    for (const request of this.#session)
      for (const other of served) if (other.seq > request.seq) request.passed += 1;
    if (this.#session.length === 0) this.#serve(this.#admissions, false);
  }

  /** Whether any request waits in a queue. */
  get queued(): boolean {
    return (
      this.#loans.length > 0 ||
      this.#reads.length > 0 ||
      this.#holders.length > 0 ||
      this.#session.length > 0 ||
      this.#admissions.length > 0
    );
  }

  /** Requests waiting in each queue now (tests observe a request queued, never by timing). */
  get queueLengths(): {
    readonly loans: number;
    readonly reads: number;
    readonly holders: number;
    readonly session: number;
    readonly admissions: number;
  } {
    return {
      loans: this.#loans.length,
      reads: this.#reads.length,
      holders: this.#holders.length,
      session: this.#session.length,
      admissions: this.#admissions.length,
    };
  }

  /** Credit-free writers waiting at the turnstile (`turnstile`). */
  readonly #turnstile = new Set<() => void>();

  /** Writers waiting at the turnstile now (tests observe it, never by timing). */
  get turnstileWaiters(): number {
    return this.#turnstile.size;
  }

  /**
   * The turnstile before a credit-free writer takes the writer turn (a new transaction, an
   * autocommit write): null when open, else a cancellable wait. It closes once `WRITER_TURN_LIMIT`
   * writer turns have completed while the same statement request waited longest (`#turnstileHead`:
   * of the session tier and the admissions, since a real query's prepared grants promote it), so
   * continuous writers cannot starve it; it opens when that request leaves its queue, or when
   * the writer goes idle and the request still cannot be served (the writer's turns are not what
   * it waits for: another batch of turns may go). A writer at the turnstile holds nothing, so no
   * request waits on it (a writer that keeps credit, `BeginOptions.holdsCredit`, skips it).
   */
  turnstile(signal?: AbortSignal): Promise<void> | null {
    const head = this.#turnstileHead();
    if (head === undefined || head.turns < WRITER_TURN_LIMIT) {
      this.#writerIdle = false;
      return null;
    }
    return new Promise<void>((resolve, reject) => {
      const open = () => {
        ownedOrNone(signal)?.removeEventListener("abort", abort);
        resolve();
      };
      const abort = () => {
        this.#turnstile.delete(open);
        reject(abortReason(signal));
      };
      if (signal?.aborted === true) {
        abort();
        return;
      }
      ownedOrNone(signal)?.addEventListener("abort", abort, { once: true });
      this.#turnstile.add(open);
    });
  }

  /**
   * A writer turn ended (`idle`: no writer holds or waits for it now). It counts against the
   * statement request waiting longest (`turnstile`).
   */
  writerTurnEnded(idle: boolean): void {
    // Nothing waits and nobody is at the turnstile: keep the writer's hot path free of extra work.
    if (
      this.#turnstile.size === 0 &&
      this.#session.length === 0 &&
      this.#admissions.length === 0 &&
      this.#holders.length === 0
    ) {
      this.#writerIdle = idle;
      return;
    }
    const head = this.#turnstileHead();
    if (head !== undefined) head.turns += 1;
    this.#writerIdle = idle;
    this.#drain();
    this.#openTurnstile();
  }

  /** No writer holds or waits for the turn since the last one ended (`writerTurnEnded`). */
  #writerIdle = false;

  /** The statement request waiting longest, of the session tier and the admissions. */
  #turnstileHead(): Request | undefined {
    const session = this.#session[0],
      admission = this.#admissions[0];
    if (session === undefined) return admission;
    if (admission === undefined) return session;
    return session.seq < admission.seq ? session : admission;
  }

  #openTurnstile(): void {
    const head = this.#turnstileHead();
    // The writer is idle and the head still waits with no reclaim pending: what the writer's turns
    // keep is not what it waits for. Another batch of turns may go.
    if (
      head !== undefined &&
      head.turns >= WRITER_TURN_LIMIT &&
      this.#writerIdle &&
      head.pending.size === 0
    )
      head.turns = 0;
    if (head !== undefined && head.turns >= WRITER_TURN_LIMIT) return;
    const waiting = [...this.#turnstile];
    this.#turnstile.clear();
    for (const open of waiting) open();
  }

  /** Whether a statement keeps any credit while it waits (the session tier). */
  #keeps(holdings: WaitingHoldings): boolean {
    for (const grant of holdings.grants)
      if (grant instanceof GrantImpl && grant.governor === this && !grant.closed && grant.held > 0)
        return true;
    const pinned = holdings.pinned?.() ?? 0;
    if ((holdings.retainedInput?.() ?? 0) > 0) return true;
    if (pinned > 0) return true;
    // No pin here (`pinned` is 0): all its owner holds counts.
    return holdings.lent !== undefined && this.#lentAtMost(holdings.lent, 0).used > 0;
  }

  /**
   * The most `owner` may keep while its statement waits, beyond its lifetime holdings and
   * `pinned`, what waiting statements' pins keep in it: everything it holds, less `except`, grants
   * counted already. Its figure (`LentHoldings.retained`) is never more than stays, so it can only
   * say what is refused. It says little while a release waits for older readers
   * (`#unknownReleases`, write/engine.ts), and they may be waiting here too. The statement ends
   * only once it is served, so who goes before whom is decided by this.
   */
  #lentAtMost(
    owner: LentHoldings,
    pinned: number,
    except?: ReadonlySet<GrantImpl>,
  ): { readonly used: number; readonly loaned: number } {
    let held = 0,
      loaned = 0;
    for (const grant of new Set(owner.grants))
      if (
        grant instanceof GrantImpl &&
        grant.governor === this &&
        !grant.closed &&
        except?.has(grant) !== true
      ) {
        held += grant.held;
        loaned += grant.loan;
      }
    return { used: Math.max(0, held - this.#lifetimeIn(owner.grants) - pinned), loaned };
  }

  /**
   * Whether `request` could not fit beside what waiting session requests keep: each grant once,
   * pins by identity as one union per space, a figure on its own, as the safety order counts them
   * (`#bank`), and each lent owner once by everything it holds beside the pins in it. Never too
   * little: the fairness exceptions this decides may only serve a request that needs none of the
   * session tier's credit (counting shared pins once rather than per waiter keeps the bound
   * sound).
   */
  #needsSession(request: Request): boolean {
    let used = this.#staying,
      loaned = 0;
    const grants = new Set<GrantImpl>();
    const unions = new Map<PinSpace, PinSet[]>();
    const owners = new Map<unknown, { readonly owner: LentHoldings; pins: number }>();
    for (const waiting of [...this.#session]) {
      const raw = waiting.holdings === null ? null : this.#holdingsOf(waiting);
      if (raw === null) continue;
      const guarded = guardedHoldings(raw);
      if ("fault" in guarded) {
        this.#refuseFaulted(waiting, guarded.fault, guarded.callback);
        continue;
      }
      const holdings = guarded.holdings;
      for (const grant of holdings.grants)
        if (grant instanceof GrantImpl && grant.governor === this && !grant.closed)
          grants.add(grant);
      used += Math.max(0, holdings.retainedInput?.() ?? 0);
      const set = holdings.pins?.();
      const pinned = holdings.pinned?.() ?? 0;
      if (set === undefined) used += pinned;
      else {
        let sets = unions.get(set.space);
        if (sets === undefined) unions.set(set.space, (sets = []));
        sets.push(set);
      }
      const lent = holdings.lent;
      if (lent !== undefined) {
        const key = ownerKey(lent);
        let entry = owners.get(key);
        if (entry === undefined) owners.set(key, (entry = { owner: lent, pins: 0 }));
        if (set === undefined) entry.pins += pinned;
      }
    }
    // What work parked on an outside caller keeps (`waitForCaller`): its pins join their space's
    // union, its grants count below.
    const parkedNow = this.#parkedReads();
    for (const set of parkedNow.pins) {
      let sets = unions.get(set.space);
      if (sets === undefined) unions.set(set.space, (sets = []));
      sets.push(set);
    }
    const unionOf = new Map<PinSpace, number>();
    for (const [space, sets] of unions) {
      const value = unionValue(space, sets);
      unionOf.set(space, value);
      used += value;
    }
    for (const { owner, pins } of owners.values()) {
      const spaced = owner.pins === undefined ? 0 : (unionOf.get(owner.pins) ?? 0);
      const lent = this.#lentAtMost(owner, pins + spaced, grants);
      used += lent.used;
      loaned += lent.loaned;
    }
    for (const grant of grants) {
      used += grant.held;
      loaned += grant.loan;
    }
    // What work parked on an outside caller holds stays (never too little).
    const parked = this.#callerHeld((grant) => grants.has(grant), parkedNow.grants);
    used += parked.used;
    loaned += parked.loaned;
    return (
      roomShortfall(this, { used, loaned, idle: 0 }, request.bytes, request.includesProgress) > 0
    );
  }

  /** Whether a queue served before `queue` holds a request: loans, then reads, then holder
   * growth, then new admissions (GOVERNOR-WAIT-POLICY). */
  #preempted(queue: Request[]): boolean {
    for (const higher of [this.#loans, this.#reads, this.#holders, this.#session]) {
      if (higher === queue) return false;
      if (higher.length > 0) return true;
    }
    return false;
  }

  /**
   * Serves `queue`. FIFO (`scan` false): a head that does not fit waits, and so does every request
   * behind it. Work-conserving (`scan`): a request that does not fit waits and the next is tried,
   * in arrival order (the maintenance and session tiers: none of them waits behind another that
   * fits only later).
   */
  #serve(
    queue: Request[],
    loan: boolean,
    scan = false,
    ahead = false,
    /** Only this request, FIFO: it is served when it is the head and fits, nothing after it. */
    only?: Request,
  ): void {
    const waiting = new Set<Request>();
    const next = () => (scan ? queue.find((request) => !waiting.has(request)) : queue[0]);
    // Whether any grant could be asked to spill: read once per pass, not once per waiting
    // request (avoids copying every grant for each request in a scanned tier).
    let spillable: boolean | null = null;
    const anySpillable = () => {
      if (spillable === null) {
        spillable = false;
        for (const grant of this.#grants)
          if (grant.spillable) {
            spillable = true;
            break;
          }
      }
      return spillable;
    };
    for (let head = next(); head !== undefined; head = next()) {
      if (only !== undefined && head !== only) return;
      const request = head;
      let wholeMinimum = loan || request.includesProgress;
      // Parallel column reads may share a grant. Re-evaluate its missing room after another
      // request was served, and after callbacks that can surrender unused holdings.
      const pooled = () => [...this.#idleCredit].reduce((sum, pool) => sum + pool.held, 0);
      const demand = () =>
        request.readRoom === null || request.grant === null
          ? request.bytes
          : Math.max(0, request.grant.allocated + request.readRoom - request.grant.held);
      const bytes = () => Math.max(0, demand() - pooled());
      // Unused private idle credit is not an ordinary allocation. It still counts
      // against the physical cap, but cannot make an earlier ordinary head wait.
      const room = (whole: boolean) => {
        const credit = pooled(),
          needed = demand();
        const fits = this.#room(Math.max(0, needed - credit), whole, Math.max(0, credit - needed));
        // Eviction is a callout: it may close/donate a pool or change a read's
        // allocation. Never serve using the deficit from before that callback.
        return fits && pooled() === credit && demand() === needed;
      };
      if (!room(wholeMinimum)) {
        for (const grant of anySpillable() ? [...this.#grants] : []) {
          if (
            !grant.spillable ||
            (grant === request.grant && request.readRoom === null) ||
            request.asked.has(grant)
          )
            continue;
          if (request.readRoom !== null) request.asked.add(grant);
          const waits = this.#askFor(queue, request, grant, bytes());
          // One read asks one holder at a time; a small lease must not spill every query.
          if (waits && request.readRoom !== null) break;
          if (request.readRoom !== null && room(wholeMinimum)) break;
        }
        request.reclaimTried = true;
        if (
          request.readRoom !== null &&
          request.pending.size === 0 &&
          request.grant?.allocated === 0 &&
          room(true)
        )
          wholeMinimum = true;
        if (!room(wholeMinimum)) {
          // A new minimum may wait while holding nothing. A caller retaining allocated
          // input must use its admitted read step or surrender/spill that input first;
          // waiting here would create hold-and-wait on another execution's minimum.
          if (
            request.readRoom !== null &&
            request.pending.size === 0 &&
            (request.grant?.allocated ?? 0) > 0
          ) {
            this.#reject(queue, request, new ReadStepBoundaryError());
            continue;
          }
          // GOVERNOR-WAIT-POLICY point 5 for a waiting request is the drain's knot check
          // (`#breakKnots`), after this round: its spillable grants count once its reclaim asks
          // have settled.
          if (scan) {
            waiting.add(request);
            continue;
          }
          return;
        }
      }
      // A callback may have cancelled or served it while we asked for room.
      const at = queue.indexOf(request);
      if (at < 0 || (!scan && at !== 0)) continue;
      // Or queued a higher-priority request (reclaim and eviction callouts can enqueue): grant
      // nothing from this queue then; the drain serves the higher queue first. (`ahead`: the
      // admissions' head served before the session tier, `#serveStatements`.)
      if (ahead ? this.#preempted(this.#session) : this.#preempted(queue)) return;
      // Its signal aborted, and its own listener has not run yet (an earlier listener of that
      // signal released what it waited for, and this drain ran inside it): withdraw rather than
      // serve. An already-aborted `endsWaitOnly` admission's first attempt is not.
      if (request.aborted()) {
        request.withdraw();
        continue;
      }
      this.#progress++;
      queue.splice(at, 1);
      // Its owner's record leaves in this drain. A throwing hook refuses this request only: nothing
      // was taken yet, and the error (its SQLSTATE) is the request's, never the drain's caller's.
      const fault = this.#leave(request);
      if (fault !== NO_FAULT) {
        request.reject(callbackFault(request.label, "onLeave", fault));
        continue;
      }
      const wanted = demand();
      const taken = bytes();
      this.#take(taken);
      if (loan) this.#loaned += wanted;
      let grant = request.grant;
      if (grant === null) {
        grant = new GrantImpl(this, request.label, request.spillable);
        this.#grants.add(grant);
      }
      grant.held += taken;
      if (request.grant !== null) grant.pendingGrowth = true;
      {
        let remaining = wanted - taken;
        for (const pool of this.#idleCredit) {
          const adopted = Math.min(remaining, pool.held);
          pool.held -= adopted;
          grant.held += adopted;
          remaining -= adopted;
          if (remaining === 0) break;
        }
        if (remaining !== 0) throw new Error("Idle credit changed during admission");
      }
      if (request.parts !== null) {
        // Native adoption and named ownership install are one synchronous drain step.
        grant.group = request.parts.map((part) => {
          const named = new GrantImpl(this, part.label, part.spillable);
          grant.held -= part.minimumBytes;
          named.held = part.minimumBytes;
          this.#grants.add(named);
          return named;
        });
      }
      if (request.loan) {
        grant.loan = wanted;
        grant.loanPending = false;
      }
      this.#observeGrant(
        request.label,
        loan
          ? "loan"
          : queue === this.#reads
            ? "read"
            : queue === this.#holders
              ? "holder"
              : queue === this.#session
                ? "session"
                : "admission",
        wanted,
      );
      // Idle credit and any loan are installed: the holdings are complete.
      grant.settleGrowth();
      request.resolve(grant);
    }
  }

  #enqueue(
    queue: Request[],
    request: Omit<
      Request,
      | "resolve"
      | "reject"
      | "detach"
      | "asked"
      | "reclaimTried"
      | "readRoom"
      | "pending"
      | "includesProgress"
      | "parts"
      | "bound"
      | "holdings"
      | "seq"
      | "bypassed"
      | "passed"
      | "turns"
      | "aborted"
      | "withdraw"
    > & { includesProgress?: boolean; holdings?: (() => WaitingHoldings) | null },
    signal?: AbortSignal,
    readRoom: number | null = null,
    parts: NativeGrantGroupOptions["grants"] | null = null,
    /** `AdmitOptions.endsWaitOnly`: an abort withdraws it only while it is queued. */
    endsWaitOnly = false,
  ): Promise<GrantImpl> {
    if (signal?.aborted === true && !endsWaitOnly) return Promise.reject(abortReason(signal));
    return new Promise((resolve, reject) => {
      // The one attempt an already-aborted `endsWaitOnly` admission gets (below).
      let first = false;
      const cancel = () => {
        // Its queue now: promotion may have moved it to the session tier (`#serveStatements`).
        const current = this.#queueOf(entry) ?? queue;
        const index = current.indexOf(entry);
        if (index >= 0) current.splice(index, 1);
        this.#progress++;
        // Withdrawn before the drain below: its owner's record must not outlive it there.
        this.#leave(entry);
        reject(abortReason(signal));
        this.#drain();
      };
      const entry: Request = {
        ...request,
        seq: ++this.#seq,
        bypassed: 0,
        passed: 0,
        turns: 0,
        includesProgress: request.includesProgress ?? false,
        holdings: request.holdings ?? null,
        asked: new Set(),
        reclaimTried: false,
        pending: new Set(),
        readRoom,
        parts,
        resolve,
        reject,
        detach: () => {
          ownedOrNone(signal)?.removeEventListener("abort", cancel);
        },
        aborted: () => signal?.aborted === true && !first,
        withdraw: cancel,
      };
      queue.push(entry);
      this.#progress++;
      if (signal?.aborted === true) {
        // Already aborted (`endsWaitOnly`): served only if it fits now, else withdrawn at once.
        first = true;
        try {
          this.#drain();
        } finally {
          first = false;
        }
        if (this.#queueOf(entry) !== null) cancel();
        return;
      }
      ownedOrNone(signal)?.addEventListener("abort", cancel, { once: true });
      this.#watchStall(entry);
      this.#drain();
      if (this.#queueOf(entry) !== null) this.#watchQueues();
    });
  }

  /** Test builds: rejects `entry` once it has waited `stallAfterMs` with no progress. */
  #watchStall(entry: Request): void {
    const afterMs = Governor.stallAfterMs;
    if (afterMs === null) return;
    const queuedAt = new Error().stack?.split("\n").slice(3, 16).join("\n") ?? "";
    const moved = () => this.#progress + this.activity;
    const deadline = Date.now() + afterMs * Governor.stallDeadlineWindows;
    let seen = moved(),
      since = Date.now();
    const timer = setInterval(
      () => {
        const current = this.#queueOf(entry);
        if (current === null) {
          clearInterval(timer);
          return;
        }
        const now = Date.now();
        if (moved() !== seen) {
          seen = moved();
          since = now;
        }
        const rule = now - since >= afterMs ? "no progress" : now >= deadline ? "deadline" : null;
        if (rule === null) return;
        clearInterval(timer);
        const holders = new Map<string, { held: number; allocated: number; spillable: boolean }>();
        for (const grant of this.#grants) {
          const holder = holders.get(grant.label) ?? {
            held: 0,
            allocated: 0,
            spillable: grant.spillable,
          };
          holder.held += grant.held;
          holder.allocated += grant.allocated;
          holders.set(grant.label, holder);
        }
        this.#reject(
          current,
          entry,
          new GovernorStallError(
            { label: entry.label, bytes: entry.bytes, includesProgress: entry.includesProgress },
            entry.includesProgress ? this.capBytes : this.capBytes - this.reserveBytes,
            this.usedBytes,
            [
              ...this.#loans,
              ...this.#reads,
              ...this.#holders,
              ...this.#session,
              ...this.#admissions,
            ].map((request) => request.label),
            [...holders]
              .filter(([, holder]) => holder.held > 0)
              .map(([label, holder]) => ({ label, ...holder })),
            afterMs,
            queuedAt,
            rule,
            this.#accounts(),
          ),
        );
      },
      Math.max(10, afterMs / 4),
    );
    (timer as { unref?: () => void }).unref?.();
  }

  /** Every byte `usedBytes` counts outside the grants, for a stall report. */
  #accounts(): StallAccounts {
    let grants = 0;
    for (const grant of this.#grants) grants += grant.held;
    let unnamed = 0;
    const caches = [...this.#cacheHeld]
      .filter(([, held]) => held !== 0)
      .map(([cache, held]) => ({
        label:
          cache.label ??
          (cache.constructor === Object ? `cache ${String(++unnamed)}` : cache.constructor.name),
        held,
        evictable: cache.evictableBytes,
      }));
    return {
      caches,
      permanent: [...this.#permanent]
        .map(([bytes, label]) => ({ label, bytes: bytes() }))
        .filter((holding) => holding.bytes !== 0),
      unattributed: this.usedBytes - grants - caches.reduce((sum, cache) => sum + cache.held, 0),
    };
  }

  #reject(queue: Request[], request: Request, error: unknown): void {
    const at = queue.indexOf(request);
    if (at < 0) return;
    this.#progress++;
    queue.splice(at, 1);
    this.#leave(request);
    request.reject(error);
    this.#drain();
  }

  /** A request leaves its queue: its abort listener goes and its `onLeave` runs, contained (the
   * error it threw, else `NO_FAULT`). */
  #leave(request: Request): unknown {
    request.detach();
    try {
      request.onLeave?.();
      return NO_FAULT;
    } catch (error) {
      return error;
    }
  }

  async admit(options: AdmitOptions): Promise<Grant> {
    this.assertMutable();
    if (options.holdsCredit !== undefined) this.#checkHolder(options, options.holdsCredit);
    if (options.minimumBytes > this.usableCapacity(false))
      throw this.#refusal(options.label, options.minimumBytes, false, this.usableCapacity(false));
    return this.#enqueue(
      options.holdsCredit !== undefined ? this.#holders : this.#admissions,
      {
        bytes: options.minimumBytes,
        loan: false,
        grant: null,
        label: options.label,
        spillable: options.spillable,
        holdings: options.holdings ?? null,
        ...(options.holdsCredit === undefined ? {} : { chain: options.holdsCredit }),
      },
      options.signal,
      null,
      null,
      options.endsWaitOnly === true,
    );
  }

  async admitGroup(options: NativeGrantGroupOptions): Promise<readonly Grant[]> {
    this.assertMutable();
    if (options.holdsCredit !== undefined) this.#checkHolder(options, options.holdsCredit);
    const { label, signal, includesProgress } = options;
    // A signal that ends only a wait never refuses an admission made, or served, before its abort.
    const waitOnlyAbort = options.endsWaitOnly === true;
    // Copy before waiting: the caller cannot change the named minima after admission queues.
    const parts = options.grants.map(({ label, minimumBytes, spillable }) => ({
      label,
      minimumBytes,
      spillable,
    }));
    let total = 0;
    const labels = new Set<string>();
    for (const part of parts) {
      if (!Number.isSafeInteger(part.minimumBytes) || part.minimumBytes < 0)
        throw new RangeError("A native grant minimum must be a nonnegative safe integer");
      if (labels.has(part.label)) throw new RangeError("Native grant labels must be unique");
      labels.add(part.label);
      total += part.minimumBytes;
      if (!Number.isSafeInteger(total)) throw new RangeError("Native grant total overflow");
    }
    if (!waitOnlyAbort) signal?.throwIfAborted();
    // The cap less every registered permanent holding: above it, this can never be served.
    const capacity = this.usableCapacity(includesProgress === true);
    if (total > capacity) throw this.#refusal(label, total, includesProgress === true, capacity);
    const pool = options.idleCredit;
    if (pool !== undefined) {
      if (
        !(pool instanceof GrantImpl) ||
        pool.governor !== this ||
        pool.closed ||
        pool.allocated !== 0 ||
        pool.loaned !== 0 ||
        pool.loanPending
      )
        throw new TypeError("Idle credit requires this owner's live, unallocated native grant");
      this.#idleCredit.add(pool);
      this.#drain();
    }
    if (!waitOnlyAbort) signal?.throwIfAborted();
    if (total === 0) {
      const grants = parts.map((part) => new GrantImpl(this, part.label, part.spillable));
      for (const grant of grants) this.#grants.add(grant);
      return grants;
    }
    const admitted = await this.#enqueue(
      options.holdsCredit !== undefined ? this.#holders : this.#admissions,
      {
        bytes: total,
        loan: false,
        grant: null,
        label,
        spillable: false,
        includesProgress: includesProgress === true,
        holdings: options.holdings ?? null,
        ...(options.returns === undefined ? {} : { returns: options.returns }),
        ...(options.owner === undefined ? {} : { owner: options.owner }),
        ...(options.holdsCredit === undefined ? {} : { chain: options.holdsCredit }),
        ...(options.statementWaits === true ? { statementWaits: true } : {}),
        ...(options.onLeave === undefined ? {} : { onLeave: options.onLeave }),
      },
      signal,
      null,
      parts,
      waitOnlyAbort,
    );
    try {
      // Served before the abort reached it: unwound unless the signal ends only a wait.
      if (!waitOnlyAbort) signal?.throwIfAborted();
      const grants = admitted.group;
      if (grants === null || admitted.held !== 0)
        throw new Error("Native group was not split atomically in the drain");
      return grants;
    } catch (error) {
      for (const grant of admitted.group ?? []) grant.close();
      throw error;
    } finally {
      admitted.close();
    }
  }

  /**
   * Whether an admission of `bytes` would be served at once: nothing is queued and it fits now,
   * after evicting caches (a private-progress group may use the reserve). Takes no credit; an
   * `admitGroup` of that size called next, synchronously, is served without waiting.
   */
  canAdmitNow(bytes: number, includesProgress: boolean): boolean {
    // Any queued request, holder growth included (GOVERNOR-WAIT-POLICY): never "at once" past it.
    if (this.#draining || this.queued) return false;
    return this.#room(bytes, includesProgress);
  }

  /**
   * Carves a new ordinary grant of `bytes` from `source`'s idle credit, synchronously. Nothing is
   * admitted: the bytes were already held by the same owner, so no queued admission is passed.
   * The carved grant returns what it releases or closes to `source` while `source` is open (then
   * to the governor). Null when `source` cannot spare the bytes.
   */
  carve(source: Grant, label: string, spillable: boolean, bytes: number): Grant | null {
    this.assertMutable();
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new RangeError("Carved bytes must be a nonnegative safe integer");
    if (
      !(source instanceof GrantImpl) ||
      source.governor !== this ||
      source.closed ||
      this.#idleCredit.has(source) ||
      bytes > source.held - source.allocated - source.loaned
    )
      return null;
    const grant = new GrantImpl(this, label, spillable);
    grant.parent = source;
    this.#grants.add(grant);
    source.held -= bytes;
    grant.held += bytes;
    this.activity++;
    return grant;
  }

  /** Whether `grant` is an open grant of this governor. Read-only: safe inside an observer. */
  isOpen(grant: Grant): boolean {
    return grant instanceof GrantImpl && grant.governor === this && !grant.closed;
  }

  /**
   * Calls `observer` after `grant`'s holdings grow (growth, a read's room, a credit transfer in),
   * or stops with null. Preparation tracks its peak with it. False for a foreign grant.
   */
  observeGrowth(grant: Grant, observer: (() => void) | null): boolean {
    this.assertMutable();
    if (!(grant instanceof GrantImpl) || grant.governor !== this) return false;
    grant.grown = observer;
    return true;
  }

  #observing = false;
  /** Runs `grant`'s growth observer, read-only: any mutator it calls throws. */
  notifyGrowth(grant: Grant): void {
    if (!(grant instanceof GrantImpl) || grant.grown === null) return;
    this.#observing = true;
    try {
      grant.grown();
    } finally {
      this.#observing = false;
    }
  }
  /** Grant and governor mutators refuse while a growth observer runs. */
  assertMutable(): void {
    if (this.#observing) throw new GrowthObserverReentryError();
  }

  /**
   * From now on `child` returns the bytes it releases to `parent` while `parent` is open, exactly
   * as if it had been carved from it. False (nothing changes) for a closed, foreign, idle or
   * already parented grant.
   */
  adopt(parent: Grant, child: Grant): boolean {
    this.assertMutable();
    if (
      !(parent instanceof GrantImpl) ||
      !(child instanceof GrantImpl) ||
      parent === child ||
      parent.governor !== this ||
      child.governor !== this ||
      parent.closed ||
      child.closed ||
      child.parent !== null ||
      this.#idleCredit.has(parent) ||
      this.#idleCredit.has(child)
    )
      return false;
    child.parent = parent;
    this.activity++;
    return true;
  }

  transferCredit(source: Grant, target: Grant, bytes: number): boolean {
    this.assertMutable();
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new RangeError("Credit transfer bytes must be a nonnegative safe integer");
    if (
      !(source instanceof GrantImpl) ||
      !(target instanceof GrantImpl) ||
      source.governor !== this ||
      target.governor !== this ||
      source.closed ||
      target.closed ||
      (bytes > 0 && bytes > source.held - source.allocated - source.loaned)
    )
      return false;
    if (source !== target) {
      source.held -= bytes;
      target.held += bytes;
      this.activity++;
      if (bytes > 0) target.pendingGrowth = true;
    }
    target.settleGrowth();
    if (bytes > 0 && source !== target) {
      // Idle credit that moved changes what a head can be served from.
      if (this.#idleCredit.has(source) || this.#idleCredit.has(target)) this.#drain();
      // Bytes that moved into a grant a waiter keeps lower its bound.
      else this.#refuseDropped(target);
    }
    return true;
  }

  /**
   * Credit moved into an open grant (a carved or adopted grant gave back to its parent), or freed
   * in one (`Grant.free`: idle now, kept by its owner): every waiter's bound is judged again, so
   * one that can no longer be served is refused now (`NativeGrantGroupOptions.holdings`: never
   * left waiting). Nothing queued, or no waiter's bound reads the grant: nothing to do.
   */
  creditMoved(target: Grant): void {
    this.#refuseDropped(target);
  }

  /**
   * Bytes moved between grants (`transferCredit`, `creditMoved`): nothing new fits, since what is
   * used is unchanged, but a waiter keeping the grant they moved into may now be one the order can
   * never serve. The knot check runs now (`#breakKnots`: it refuses, never serves), and only after
   * a refusal are the ones behind it served.
   * Nothing is served otherwise: credit one owner moves between its accounts mid-step stays that
   * owner's. A full drain here handed a writer's just-moved credit to queued holder growth, and
   * the writer's step went round without progress.
   */
  #refuseDropped(target: Grant): void {
    if (this.#draining) {
      this.#again = true;
      return;
    }
    if (this.#holders.length === 0 && this.#session.length === 0 && this.#admissions.length === 0)
      return;
    // A grant no member's or job's room reads: nothing changed for the order.
    if (this.#boundReads?.has(target) === false) return;
    this.#draining = true;
    let refused: boolean;
    try {
      refused = this.#breakKnots();
    } finally {
      this.#draining = false;
    }
    if (refused || this.#again) this.#drain();
  }

  checkHolderGrowth(
    options: Parameters<NonNullable<MemoryGovernor["checkHolderGrowth"]>>[0],
  ): void {
    if (options.holdsCredit !== undefined) this.#checkHolder(options, options.holdsCredit);
  }

  tryAdmit(options: Omit<AdmitOptions, "signal">): Grant | null {
    this.assertMutable();
    // Immediate holder growth is checked as queued growth is.
    if (options.holdsCredit !== undefined) this.#checkHolder(options, options.holdsCredit);
    if (options.minimumBytes > this.capBytes - this.reserveBytes)
      throw this.#refusal(
        options.label,
        options.minimumBytes,
        false,
        this.capBytes - this.reserveBytes,
      );
    if (this.#draining || this.queued) return null;
    if (!this.#room(options.minimumBytes, false)) return null;
    this.#take(options.minimumBytes);
    this.#observeGrant(options.label, "tryAdmit", options.minimumBytes);
    const grant = new GrantImpl(this, options.label, options.spillable);
    this.#grants.add(grant);
    grant.held += options.minimumBytes;
    return grant;
  }

  tryAdmitPair(
    first: Omit<AdmitOptions, "signal">,
    second: Omit<AdmitOptions, "signal">,
  ): readonly [Grant, Grant] | null {
    this.assertMutable();
    if (first.holdsCredit !== undefined) this.#checkHolder(first, first.holdsCredit);
    if (second.holdsCredit !== undefined) this.#checkHolder(second, second.holdsCredit);
    const total = first.minimumBytes + second.minimumBytes;
    if (total > this.capBytes - this.reserveBytes)
      throw this.#refusal(first.label, total, false, this.capBytes - this.reserveBytes);
    if (this.#draining || this.queued) return null;
    if (!this.#room(total, false)) return null;
    this.#take(total);
    this.#observeGrant(first.label, "tryAdmit", first.minimumBytes);
    this.#observeGrant(second.label, "tryAdmit", second.minimumBytes);
    const g1 = new GrantImpl(this, first.label, first.spillable);
    const g2 = new GrantImpl(this, second.label, second.spillable);
    this.#grants.add(g1);
    this.#grants.add(g2);
    g1.held += first.minimumBytes;
    g2.held += second.minimumBytes;
    return [g1, g2];
  }

  async lend(grant: GrantImpl, bytes: number, signal?: AbortSignal): Promise<void> {
    if (bytes > this.reserveBytes) throw new ValueTooLargeError(bytes, this.reserveBytes);
    await this.#enqueue(
      this.#loans,
      { bytes, loan: true, grant, label: grant.label, spillable: grant.spillable },
      signal,
    );
  }

  /** Registers one more cache (rule 6); every registered cache is evicted before anything waits. */
  registerCache(cache: EvictableCache) {
    this.assertMutable();
    if (!this.#caches.includes(cache)) this.#caches.push(cache);
    if (!this.#cacheHeld.has(cache)) this.#cacheHeld.set(cache, 0);
    let active = true;
    const held = (bytes: number): void => {
      const now = (this.#cacheHeld.get(cache) ?? 0) + bytes;
      // Drop an unregistered cache once it holds nothing so retired per-query root caches and
      // their preparation governors are not retained for the governor's lifetime.
      if (!active && now === 0) this.#cacheHeld.delete(cache);
      else this.#cacheHeld.set(cache, now);
    };
    return {
      takeFrom: (source: unknown, bytes: number): boolean => {
        this.assertMutable();
        if (!Number.isSafeInteger(bytes) || bytes < 0) throw new RangeError("Bad transfer size");
        if (
          !active ||
          !(source instanceof GrantImpl) ||
          source.governor !== this ||
          source.closed ||
          source.allocated < bytes ||
          source.held - source.loan < bytes
        )
          return false;
        // No give/take/drain, eviction or callback between the two ownership changes. Existing
        // ordinary capacity changes owner; it cannot serve a queued admission in between.
        source.allocated -= bytes;
        source.held -= bytes;
        held(bytes);
        this.activity++;
        return true;
      },
      charge: (bytes: number, ahead = false): boolean => {
        this.assertMutable();
        // An unregistered cache takes nothing because no eviction could return it.
        if (!active) return false;
        if (!ahead && this.queued) return false;
        if (this.#missing(bytes, false) > 0) return false;
        this.#take(bytes);
        held(bytes);
        this.#observeGrant("cache", "charge", bytes);
        return true;
      },
      release: (bytes: number): void => {
        this.assertMutable();
        held(-bytes);
        this.give(bytes);
      },
      unregister: (): void => {
        this.assertMutable();
        active = false;
        const at = this.#caches.indexOf(cache);
        if (at >= 0) this.#caches.splice(at, 1);
        // Gone with its bytes released: forget it so retired per-query root caches and everything
        // they reach can be collected. One that still holds bytes stays named in a stall report.
        if ((this.#cacheHeld.get(cache) ?? 0) === 0) this.#cacheHeld.delete(cache);
      },
    };
  }
}

/**
 * Progress-backed input crossed a downstream memory request: an internal protocol violation. With
 * `bytes`, ordinary pressure instead: a finished read's lease of that size did not fit the account
 * it moves to (exec/read-step.ts). A reader with a smaller step takes it (`readRefused`,
 * page/read-ahead.ts); a statement without one ends with SQLSTATE 53200 (`exec/run.ts`).
 */
export class ReadStepBoundaryError extends Error {
  readonly code = "MINNOW_READ_STEP_BOUNDARY";
  constructor(readonly bytes: number | null = null) {
    super(
      bytes === null
        ? "A read-step lease crossed a downstream memory request"
        : `A finished read of ${String(bytes)} bytes does not fit its reader's memory`,
    );
    this.name = "ReadStepBoundaryError";
  }
}
