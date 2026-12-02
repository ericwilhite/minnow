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
 * only; browser RSS is measured separately at Gate D.
 */
import { BATCH_TARGET_BYTES } from "../vector/vector.js";
import { RETRY_GUARD_LIMIT, retryGuard } from "./retry-guard.js";
import { MemoryAdmissionError } from "../memory-values.js";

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
   * The signal ends a wait only (an import's reopen after its caller cancelled; lead ruling
   * 2026-11-30): an admission that fits when it is made is served even when the signal has already
   * aborted, one served before the abort arrives is kept, and one still queued when it arrives is
   * withdrawn with its reason, at that moment. The governor decides which, not a timer.
   */
  readonly endsWaitOnly?: true;
  /** The caller holds credit it cannot release until this is served: holder growth from this
   * chain (see NativeGrantGroupOptions.holdsCredit). */
  readonly holdsCredit?: HolderChain;
  /** What the requesting statement keeps held while this waits (see
   * NativeGrantGroupOptions.holdings): its bound, and what a request queued behind it counts. */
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
   */
  reclaimRoom?(bytes: number, signal?: AbortSignal): Promise<boolean>;
  /**
   * Returns held bytes to the governor: only holdings beyond what is allocated and beyond the
   * outstanding loan. Loan-backed bytes leave only through `repay` (else `LoanBackedReleaseError`,
   * and nothing changes).
   */
  release(bytes: number): void;
  /** Rule 5. */
  borrow(bytes: number, signal?: AbortSignal): Promise<Loan>;
  /** Rule 7. */
  onReclaimRequest(callback: (bytes: number) => unknown): void;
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
  registerPermanent?(bytes: () => number, label?: string): () => void;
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
  /** Whether `bytes` could be admitted at once, without waiting (`Governor.canAdmitNow`). */
  canAdmitNow?(bytes: number, includesProgress: boolean): boolean;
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
    charge(bytes: number): boolean;
    release(bytes: number): void;
    /** Transfers existing ordinary allocated bytes from this governor's live grant; no admission. */
    takeFrom?(source: unknown, bytes: number): boolean;
    /**
     * Stops asking this cache to evict (a cache that closes; release its bytes first). Optional:
     * a cache that lives as long as its governor need not call it.
     */
    unregister?(): void;
  };
}

/** What a statement keeps held while one of its requests waits (`servableNow`). */
export interface WaitingHoldings {
  /** The statement's own grants: they stay held while it waits. */
  readonly grants: readonly Grant[];
  /** Another owner's holdings kept for the statement: its writer's, while it holds the turn. */
  readonly lent?: LentHoldings;
  /** Memory the statement's own snapshots keep from release (`Snapshot.blockedBytes`): none of
   * it returns while they stay open, so it stays while the statement waits. A figure: two
   * statements' figures count as disjoint. Not read when `pins` is given. For holders outside the
   * engine and tests: an engine statement reports its snapshots by identity
   * (`StatementHoldings`). */
  readonly pinned?: () => number;
  /**
   * Bytes the statement keeps outside any grant and any snapshot that no other statement shares
   * (a portable snapshot load's exclusive retained input): counted on their own, in no owner.
   */
  readonly retainedInput?: () => number;
  /**
   * The same memory by identity (`PinSet`): pins of one space count together, each held object
   * once, however many waiting statements keep it (#71 r6: two snapshots keeping one hold).
   */
  readonly pins?: () => PinSet;
}

/**
 * What an engine statement keeps while it waits (`StatementImpl.waitingHoldings`,
 * `QueryRuntime.waitingHoldings`): its snapshots' pins by identity only, never a figure, so the
 * governor counts a hold two statements keep once (#71 r7: a figure there could not say so).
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

/** Where pins lie: a write engine's readers and state pins (`LentHoldings.pins`). */
export interface PinSpace {
  /**
   * What `sets` (all of this space) keep from release together, each held object once: never
   * more than the sum of each set alone, never less than the largest. Read only; no side effects.
   */
  union(sets: readonly PinSet[]): number;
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
   */
  retained(pinned: number): number;
  /**
   * The same figure, placed (#71 r11 review, lead ruling 2026-12-01): how many bytes of `grant`
   * stay, at the same `pinned`. The amounts over `grants` sum to `retained(pinned)` (test builds
   * throw `OwnerFigureContractError` otherwise). With it, the bound counts the owner's figure less
   * its share in grants a statement or a queued holder keeps (counted whole there): exact. Without
   * it, no figure says where it lies, and it counts beside those grants as far as the owner's other
   * grants hold it (`min(figure, outside)`): never above what can come back, sometimes early.
   */
  retainedIn?(grant: Grant, pinned: number): number;
}

/** A queued holder as `Governor.#servable` reads it (`#holderSnapshot`). */
interface HolderView {
  readonly request: Request;
  /** null: it named no `returns` (or its callback threw). */
  readonly returns: readonly WorkReturn[] | null;
  /** Its own owner, else its chain's (`HolderChain.holdings`). */
  readonly owner: LentHoldings | null;
  /** What its statement keeps while it waits (`holdings`), read once: null when it has none. */
  readonly keeps: {
    readonly grants: readonly GrantImpl[];
    readonly pin: PinEntry | null;
    /** `WaitingHoldings.retainedInput`, read once. */
    readonly input: number;
  } | null;
  /**
   * It reports nothing of its own (no `returns`, no own `owner`, no `holdings`): it holds credit
   * nobody named, whatever its chain carries (#71 r4 P1).
   */
  readonly nameless: boolean;
}

interface HolderSnapshot {
  readonly holders: readonly HolderView[];
  /** Each holder's place in `holders`. */
  readonly index: ReadonlyMap<Request, number>;
  /** Grants named by queued holders that no holder's owner covers: how many holders hold each. */
  readonly named: ReadonlyMap<Grant, number>;
  /**
   * The last owner figure read in this pass (`retained(pinned)`; `{ error }`: it threw): waiting
   * statements that share a pin read it once. One entry, not a map by pin: with distinct pins a
   * map only grew, and cost a fifth of the drain (#71 r9 perf).
   */
  readonly figure: {
    owner: LentHoldings | null;
    pinned: number;
    value: number | { readonly error: unknown };
  };
  /** Each queued holder's owner's grants, read once, guarded (`#holderSnapshot`): the walk reads
   * these, never the owner's getter again (#71 r11 review P3). */
  readonly ownerGrants: ReadonlyMap<LentHoldings, readonly Grant[]>;
  /** Every grant a queued holder names or its owner holds. */
  readonly covered: ReadonlySet<Grant>;
  /** The walks of the queue (`Governor.#walk`) for statements that add only their own grants. */
  readonly walks: Map<number, HolderWalk>;
  /** The same, for statements lending one owner (by identity) and keeping none of its grants. */
  readonly lentWalks: Map<LentHoldings, Map<number, HolderWalk>>;
  /** Whether a throwing callback refuses its holder (the drain) or only counts it as unnamed. */
  readonly refuse: boolean;
}

/** One statement's pins as a walk reads them: by identity (`set`), or a figure (`set` null). */
interface PinEntry {
  readonly set: PinSet | null;
  /** What it keeps alone. */
  readonly bytes: number;
}

/**
 * The pins that lie in one owner's accounts during a walk, or in none (`owner` null). A queued
 * holder's pin is retired once it is served (its statement goes on and closes its snapshot); a
 * waiting statement's own pin never is.
 */
interface PinBucket {
  readonly owner: LentHoldings | null;
  /** The loans inside the owner's grants. */
  readonly loans: number;
  /** Queued holders' pins in it, in queue order (`at`: the holder's place in the snapshot). */
  readonly pins: ReadonlyArray<{ readonly at: number; readonly entry: PinEntry }>;
}

/** One bucket before a step of a walk. */
interface BucketState {
  /** Its first live holder pin (`PinBucket.pins`). */
  readonly from: number;
  /** What its live pins keep, each held object once. */
  readonly union: number;
  /** The owner's figure at `union` (`retained`): 0 with no owner, or one whose figure threw. */
  readonly figure: number;
  /** Credit its owner's served work returned so far: per grant, the most any served work names. */
  readonly credit: number;
  /**
   * What its owner's open grants hold outside those kept elsewhere (by the statement, or a queued
   * holder, counted whole there): the most of its figure that can lie outside them (#71 r10
   * review P1 3: a figure is no evidence of which grants it lies in, so it may lie in none of
   * those, and taking it from them counted room that never returns).
   */
  readonly outside: number;
  /** The loans inside those grants: only they can be loans in what the owner keeps (a loan in a
   * grant kept elsewhere is that one's; #71 r11 review P1: counted twice, a request waited for
   * room that never came back). */
  readonly loansOut: number;
  /** Its owner's share of its figure in the grants kept elsewhere, at `union` (`placedShare`),
   * null when it does not place it. */
  readonly share: number | null;
  /** The same share at another union (the statement's own pin added: `#stepBound`). */
  readonly shareAt: ((pinned: number) => number | null) | null;
  /** The owner still keeps its figure: lent to the statement, or a queued holder of it is left. */
  readonly live: boolean;
}

/** The state before one queued holder in a walk of the queue, without the statement's grants. */
interface HolderStep {
  readonly used: number;
  readonly loaned: number;
  readonly bytes: number;
  readonly whole: boolean;
  /**
   * It is at or ahead of a holder that names nothing (#71 r4 P2): it must also fit beside what is
   * held now, since what that holder keeps may be what it needs.
   */
  readonly judgedNow: boolean;
  /** Each bucket here (`HolderWalk.bins`). */
  readonly buckets: readonly BucketState[];
}

/** A walk of the holder queue ahead of one request (`Governor.#walk`). */
interface HolderWalk {
  readonly steps: readonly HolderStep[];
  /** After the last holder ahead. */
  readonly used: number;
  readonly loaned: number;
  readonly buckets: readonly BucketState[];
  /** Where pins lie: each counted owner's bucket, then the bucket of no owner (the last). */
  readonly bins: readonly PinBucket[];
  /** The bucket of each owner's pin space (`LentHoldings.pins`). */
  readonly bySpace: ReadonlyMap<PinSpace, number>;
  /** The one owner's bucket when only one is counted, else null. */
  readonly only: number | null;
  /** A step is judged beside what is held now (`HolderStep.judgedNow`). */
  readonly judged: boolean;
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
   * The signal ends a wait only (an import's reopen after its caller cancelled; lead ruling
   * 2026-11-30): an admission that fits when it is made is served even when the signal has already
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
   * queued requests name it. A holder that names neither this nor `owner` holds credit nobody
   * named: `servableNow` lets nothing behind it count until it fits beside what is held now.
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
   * Holder growth only: the owner's holdings its work holds while it waits, as the owner lends
   * them to a statement holding its turn (`LentHoldings`: its grants, and `retained(pinned)`, what
   * they keep beyond the owner's registered lifetime holding and a waiting statement's pins
   * inside them). A waiting statement counts each owner once by that one figure, whether the
   * owner is lent to it or holds it only through its queued growth (#71 r3 P1: the whole grants
   * counted the lifetime holding and the pin twice).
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

/**
 * An owner's grants (`LentHoldings.grants`, which an owner may compute when read: the engine's
 * writer reads its accounts live), its throw a fault of `label`'s callback: that request is
 * refused, typed, and the drain goes on (#71 r10 review P2: the throw escaped through an unrelated
 * release).
 */
function grantsOf(owner: LentHoldings, label: string): readonly Grant[] {
  try {
    return owner.grants;
  } catch (error) {
    throw callbackFault(label, "owner grants", error);
  }
}

export class ValueTooLargeError extends Error {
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

/** A statement's pins (`WaitingHoldings.pins`, else `pinned`); null when they keep nothing. */
function pinEntry(holdings: WaitingHoldings): PinEntry | null {
  if (holdings.pins !== undefined) {
    const set = holdings.pins();
    const bytes = set.space.union([set]);
    // A set that keeps nothing alone adds nothing to a union (each space's union is monotone).
    return bytes > 0 ? { set, bytes } : null;
  }
  const bytes = holdings.pinned?.() ?? 0;
  return bytes > 0 ? { set: null, bytes } : null;
}

/**
 * What `pins` from `from` on, with `extra`, keep together: the sets of one space by its union,
 * each figure on its own. A union that throws counts each set alone (never less than the union).
 */
function unionOf(
  pins: ReadonlyArray<{ readonly entry: PinEntry }>,
  from: number,
  extra: PinEntry | null,
): number {
  let bytes = 0;
  let spaces: Map<PinSpace, { sets: PinSet[]; sum: number }> | undefined;
  for (let i = from; i <= pins.length; i++) {
    const entry = i < pins.length ? pins[i]?.entry : extra;
    if (entry === undefined || entry === null) continue;
    if (entry.set === null) {
      bytes += entry.bytes;
      continue;
    }
    spaces ??= new Map();
    const space = spaces.get(entry.set.space);
    if (space === undefined) spaces.set(entry.set.space, { sets: [entry.set], sum: entry.bytes });
    else {
      space.sets.push(entry.set);
      space.sum += entry.bytes;
    }
  }
  if (spaces === undefined) return bytes;
  for (const [space, { sets, sum }] of spaces) {
    if (sets.length === 1) {
      bytes += sum;
      continue;
    }
    let union: number;
    try {
      union = space.union(sets);
    } catch {
      union = sum;
    }
    bytes += Math.min(sum, Math.max(0, union));
  }
  return bytes;
}

/** A grant's identity as a number, for keying an owner by its set of grants (`#walk`). */
const grantIds = new WeakMap<Grant, number>();
let nextGrantId = 0;
function grantId(grant: Grant): number {
  let id = grantIds.get(grant);
  if (id === undefined) grantIds.set(grant, (id = nextGrantId++));
  return id;
}

/** What a bucket's owner keeps beside what is kept elsewhere: its figure, while live, as far as
 * its grants outside those can hold it, less the credit its served work returned. */
function ownerKeeps(s: BucketState, figure: number, share: number | null = s.share): number {
  if (!s.live) return 0;
  // Placed by the owner (`LentHoldings.retainedIn`): its figure less its share in grants kept
  // elsewhere. Else as far as its other grants can hold it.
  const beside = share === null ? Math.min(figure, s.outside) : Math.min(figure - share, s.outside);
  return Math.max(0, beside - s.credit);
}

/**
 * An owner whose grant a waiting statement or a queued holder also keeps reported only its figure
 * (lead ruling 2026-12-01, #71 r11 review): it must place it (`LentHoldings.retainedIn`), or the
 * bound can only guess. Test builds (`REQUIRE_HOLDER_REPORTS`) refuse the request being judged
 * with this; production counts the figure beside the kept grants (never above what can come
 * back). SQLSTATE XX000.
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

/** An owner's share of its figure in `grants` (each kept elsewhere), at `pinned`; null when it
 * does not place its figure (`LentHoldings.retainedIn`) or the placement threw. With grants kept
 * elsewhere and no placement, test builds throw `OwnerPlacementRequiredError` (the contract). */
function placedShare(
  owner: LentHoldings,
  grants: readonly Grant[],
  pinned: number,
  label: string,
  /** Bytes in the owner's other open grants: with none, the figure can only lie in `grants`. */
  outside: number,
): number | null {
  if (owner.retainedIn === undefined) {
    // Ambiguous only beside a kept grant that holds bytes: with none, the figure lies outside
    // (#71 r12 review nit).
    if (REQUIRE_HOLDER_REPORTS && outside > 0 && grants.some((grant) => grant.held > 0))
      throw new OwnerPlacementRequiredError(label);
    return null;
  }
  // A placement that throws refuses the request judged, typed, as every other callback does
  // (#71 r12 review nit: counted unplaced, silently).
  try {
    let share = 0;
    for (const grant of grants)
      share += Math.min(grant.held, Math.max(0, owner.retainedIn(grant, pinned)));
    return share;
  } catch (error) {
    throw callbackFault(label, "owner retainedIn", error);
  }
}

/** What a bucket holds in a state (`#walk`): what its owner keeps (`ownerKeeps`), the loans inside
 * that as loans, and the union of its pins. */
function bucketHolds(
  s: BucketState,
  union: number,
  figure: number,
  loans: number,
): { used: number; loaned: number } {
  const kept = ownerKeeps(s, figure);
  return { used: kept + union, loaned: Math.min(s.loansOut, loans, kept) };
}

/**
 * The drain's room rule (`Governor.#missing`), over a state: the bytes missing for `bytes` more
 * from `used`, with `loaned` out on loans and `idle` unused private idle credit. Every request
 * must fit the cap; one that is not `whole` (a loan or a private-progress group is) must also fit
 * `cap − reserve`, where loans and idle credit do not count. `servableNow` applies the same rule
 * to the state a waiting statement could reach, so its bound and the drain cannot disagree.
 */
/** What a room check reads: held bytes, the loans among them, unused private idle credit. */
interface RoomState {
  readonly used: number;
  readonly loaned: number;
  readonly idle: number;
}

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
  /** `NativeGrantGroupOptions.onLeave`. */
  readonly onLeave?: () => void;
  /** Its last bound (`#servable`), reused while every input to it is unchanged. */
  bound: BoundMemo | null;
  /** Its signal aborted, outside the first attempt an `endsWaitOnly` admission gets. */
  readonly aborted: () => boolean;
  /** Withdraws it with its signal's reason. */
  readonly withdraw: () => void;
}

/**
 * A waiting statement's last bound (`Governor.#servable`) and every input it was read from (#71 r9
 * perf: a stationary queue re-read every waiter on every drain). The walk is compared by identity:
 * a pass's walk equal by value to the last one is replaced by it (`sameWalk`).
 */
interface BoundMemo {
  readonly walk: HolderWalk;
  readonly bucket: number;
  readonly single: boolean;
  readonly union: number;
  readonly figure: number;
  readonly ownUsed: number;
  readonly ownLoaned: number;
  readonly ownSpillable: number;
  readonly includesProgress: boolean;
  readonly capBytes: number;
  readonly most: number;
}

/**
 * Test builds re-read every memoized bound and throw on a difference: `MINNOW_VERIFY_CACHED_BYTES=1`
 * (every Vitest suite) or `globalThis.__MINNOW_VERIFY_CACHED_BYTES__`, as storage/verify-cached.ts
 * reads it (this layer imports no storage).
 */
const VERIFY_BOUND_MEMO =
  (globalThis as { __MINNOW_VERIFY_CACHED_BYTES__?: unknown }).__MINNOW_VERIFY_CACHED_BYTES__ ===
    true ||
  (globalThis as { process?: { env?: Record<string, string | undefined> } }).process?.env
    ?.MINNOW_VERIFY_CACHED_BYTES === "1";

/** A memoized bound that no longer matches the bound read again (test builds only). */
export class StaleBoundError extends Error {
  readonly code = "MINNOW_STALE_BOUND";
  constructor(label: string, memoized: number, actual: number) {
    super(
      `A memoized bound is stale for ${label}: ${String(memoized)} bytes memoized, ${String(actual)} read again`,
    );
    this.name = "StaleBoundError";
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

/** Two pin entries keep the same: one set by identity at the same bytes, or the same figure. */
function samePin(a: PinEntry | null, b: PinEntry | null): boolean {
  return a === b || (a !== null && b !== null && a.set === b.set && a.bytes === b.bytes);
}

function sameBuckets(a: readonly BucketState[], b: readonly BucketState[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    const x = a[i],
      y = b[i];
    if (x === y) continue;
    if (x === undefined || y === undefined) return false;
    if (
      x.from !== y.from ||
      x.union !== y.union ||
      x.figure !== y.figure ||
      x.credit !== y.credit ||
      x.outside !== y.outside ||
      x.loansOut !== y.loansOut ||
      x.share !== y.share ||
      x.live !== y.live
    )
      return false;
  }
  return true;
}

/**
 * Whether two walks give every statement the same bound: equal in every figure, with the same
 * owners and pin sets by identity. Owners that report a new object each pass never compare equal
 * (the memo then only misses).
 */
function sameWalk(a: HolderWalk, b: HolderWalk): boolean {
  if (
    a.used !== b.used ||
    a.loaned !== b.loaned ||
    a.only !== b.only ||
    a.steps.length !== b.steps.length ||
    a.bins.length !== b.bins.length ||
    a.bySpace.size !== b.bySpace.size ||
    !sameBuckets(a.buckets, b.buckets)
  )
    return false;
  for (const [space, at] of a.bySpace) if (b.bySpace.get(space) !== at) return false;
  for (let i = 0; i < a.bins.length; i++) {
    const x = a.bins[i],
      y = b.bins[i];
    if (x === undefined || y === undefined) return false;
    if (x.owner !== y.owner || x.loans !== y.loans || x.pins.length !== y.pins.length) return false;
    for (let j = 0; j < x.pins.length; j++) {
      const p = x.pins[j],
        q = y.pins[j];
      if (p === undefined || q === undefined) return false;
      if (p.at !== q.at || !samePin(p.entry, q.entry)) return false;
    }
  }
  for (let i = 0; i < a.steps.length; i++) {
    const x = a.steps[i],
      y = b.steps[i];
    if (x === undefined || y === undefined) return false;
    if (
      x.used !== y.used ||
      x.loaned !== y.loaned ||
      x.bytes !== y.bytes ||
      x.whole !== y.whole ||
      x.judgedNow !== y.judgedNow ||
      !sameBuckets(x.buckets, y.buckets)
    )
      return false;
  }
  return true;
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

class GrantImpl implements Grant {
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
  reclaim: ((bytes: number) => unknown) | null = null;
  reclaiming: Promise<void> | null = null;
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
  }

  tryGrow(bytes: number): boolean {
    this.governor.assertMutable();
    const grew = this.#grow(bytes);
    this.settleGrowth();
    return grew;
  }
  #grow(bytes: number): boolean {
    if (this.closed || !this.spillable || this.governor.isIdleCredit(this)) return false;
    return this.governor.grow(this, bytes);
  }

  makeRoom(bytes: number, signal?: AbortSignal): Promise<boolean> {
    this.governor.assertMutable();
    return this.governor.makeRoom(this, bytes, signal);
  }

  reclaimRoom(bytes: number, signal?: AbortSignal): Promise<boolean> {
    this.governor.assertMutable();
    return this.governor.reclaimRoom(this, bytes, signal);
  }

  get loaned(): number {
    return this.loan;
  }

  release(bytes: number): void {
    this.governor.assertMutable();
    if (this.closed) return;
    const releasable = this.held - this.allocated - this.loan;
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
      // what it asks (#71 r11 review P2: left waiting until an unrelated wake refused it).
      if (bytes > 0) this.governor.creditMoved(parent);
    } else this.governor.give(bytes);
  }

  borrow(bytes: number, signal?: AbortSignal): Promise<Loan> {
    this.governor.assertMutable();
    if (this.closed || this.governor.isIdleCredit(this))
      return Promise.reject(new GrantClosedError(this.label));
    if (this.loan > 0 || this.loanPending)
      return Promise.reject(new RangeError(`${this.label} must repay its loan before borrowing`));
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

  onReclaimRequest(callback: (bytes: number) => unknown): void {
    this.reclaim = callback;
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

/** The reference governor: rules 1–8. */
/** One holder in a stall report: the grants of one label, summed. */
/** One grant, reported synchronously at the moment the governor makes it (`observeGrants`). */
export interface GrantEvent {
  readonly label: string;
  /** The queue it was served from, or the synchronous fast path that granted it. */
  readonly source: "loan" | "read" | "holder" | "admission" | "tryAdmit" | "grow" | "charge";
  readonly bytes: number;
  /** Requests still queued in each class at that moment, this one excluded. */
  readonly queued: {
    readonly loans: number;
    readonly reads: number;
    readonly holders: number;
    readonly admissions: number;
  };
}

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
   * Test builds only: called after every change to the holdings (its `held` credit, which
   * includes any outstanding reserve loan) of a grant created while this is set, by `delta` bytes:
   * growth, transfers, carving, releases, loans and close all pass here. Suites install it before the grants they
   * measure exist, and sum it per owner for exact peak holdings. Grants created while it is null
   * keep plain fields and never call it.
   */
  static observeHoldings: ((grant: Grant, delta: number) => void) | null = null;
  /** Test builds: a waiter queued for this many windows is reported whatever other activity
   * continues (review 10): unrelated grant activity cannot mask a stalled waiter indefinitely. */
  static stallDeadlineWindows = 6;
  readonly #grantObservers = new Set<(event: GrantEvent) => void>();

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
  /** The last walk shared by every request behind all holders (`BoundMemo`). */
  #lastWalk: HolderWalk | null = null;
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

  /** The checked holder-chain invariant (GOVERNOR-WAIT-POLICY point 6), and, in test builds, that
   * holder growth reports what it keeps (`REQUIRE_HOLDER_REPORTS`). */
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

  /**
   * Has no side effects: a holder callback (`returns`, `owner.retained`) that throws here counts
   * that holder as one that named nothing (conservative); the drain refuses it, typed.
   */
  servableNow(own: WaitingHoldings, includesProgress = false, unasked = false): number {
    return this.#servable(own, includesProgress, unasked, null, this.#holderSnapshot(false));
  }

  /**
   * The queued holders as `#servable` reads them, once per pass over the waiting statements
   * (#71 r3: reading every holder's callbacks again for each waiter cost the drain ten times
   * more). `refuse`: a throwing callback refuses its holder (typed), as in the drain; else it
   * counts as naming nothing.
   */
  #holderSnapshot(refuse: boolean): HolderSnapshot {
    const holders: HolderView[] = [];
    const ownerGrantLists = new Map<LentHoldings, readonly Grant[]>();
    for (const request of [...this.#holders]) {
      if (!this.#holders.includes(request)) continue;
      let returns: readonly WorkReturn[] | null = null;
      if (request.returns !== undefined)
        try {
          returns = request.returns();
        } catch (error) {
          if (refuse) {
            this.#refuseFaulted(request, error, "returns");
            continue;
          }
        }
      // Its own owner, else its chain's (`HolderChain.holdings`).
      let owner: LentHoldings | null = request.owner ?? null;
      if (owner === null && request.chain?.holdings !== undefined)
        try {
          owner = request.chain.holdings();
        } catch (error) {
          if (refuse) {
            this.#refuseFaulted(request, error, "holder chain's holdings");
            continue;
          }
        }
      // What its statement keeps while it waits (a range cursor's, a native root's, a
      // migration's statement): kept until it is served (#71 r4).
      let keeps: HolderView["keeps"] = null;
      let unknown = false;
      if (request.holdings !== null) {
        const holdings = this.#holdingsOf(request, refuse);
        if (holdings === null) {
          if (refuse) continue;
        } else {
          let pin: PinEntry | null = null;
          let input = 0;
          try {
            pin = pinEntry(holdings);
            input = Math.max(0, holdings.retainedInput?.() ?? 0);
          } catch (error) {
            if (refuse) {
              this.#refuseFaulted(request, error, "pinned");
              continue;
            }
            // What it keeps is unknown (#71 r6 P3): it counts as naming nothing, never as 0.
            unknown = true;
          }
          keeps = {
            grants: holdings.grants.filter((grant) => this.#open(grant)),
            pin,
            input,
          };
          // Its lent owner (the writer whose turn its statement holds) counts as its owner.
          if (owner === null && holdings.lent !== undefined) owner = holdings.lent;
        }
      }
      // Its owner's grants must be readable: a throw refuses the holder (typed), and in
      // `servableNow` it names no owner.
      if (owner !== null)
        try {
          if (!ownerGrantLists.has(owner)) ownerGrantLists.set(owner, owner.grants);
        } catch (error) {
          if (refuse) {
            this.#refuseFaulted(request, error, "owner grants");
            continue;
          }
          owner = null;
          unknown = true;
        }
      // Its holdings threw (`servableNow`, refuse off): it reports nothing either (#71 r5 X5).
      const nameless =
        unknown || (returns === null && request.owner === undefined && keeps === null);
      holders.push({ request, returns, owner, keeps, nameless });
    }
    const ownerGrants = new Set<Grant>();
    for (const list of ownerGrantLists.values()) for (const grant of list) ownerGrants.add(grant);
    // Grants named by queued holders that no owner covers, with the number of holders holding each.
    const named = new Map<Grant, number>();
    for (const { returns } of holders)
      for (const { grant } of returns ?? [])
        if (!ownerGrants.has(grant)) named.set(grant, (named.get(grant) ?? 0) + 1);
    const covered = new Set<Grant>([...named.keys(), ...ownerGrants]);
    for (const { keeps } of holders) for (const grant of keeps?.grants ?? []) covered.add(grant);
    const index = new Map(holders.map((view, at) => [view.request, at]));
    return {
      holders,
      index,
      named,
      ownerGrants: ownerGrantLists,
      covered,
      figure: { owner: null, pinned: 0, value: 0 },
      walks: new Map(),
      lentWalks: new Map(),
      refuse,
    };
  }

  /**
   * `servableNow` for `request` (null: a request not queued yet, behind every queued holder).
   * One pass over the holder growth queued ahead of it, in the drain's order and by the drain's
   * room rule (`roomShortfall`), from the state the statement could reach: every finite holder
   * released, and only the lifetime holdings and what the statement keeps still held.
   *
   * An owner's holdings (lent to the statement, or held by its queued growth: `owner`) count once,
   * by the one figure the owner gives, `retained(pinned)`: its grants beyond its registered
   * lifetime holding and beyond the pins inside them, the loans inside it as loans, with the pins
   * themselves counted by identity (`#walk`). A served holder's work returns what it names of
   * them; once the last queued holder of an owner the statement does not hold the turn of is
   * served, the rest is free but the pins still in it. A queued holder that names neither
   * `returns` nor `owner` holds credit nobody named: nothing behind it counts until it fits
   * beside what is held now (#71 r3 P2; a statement may be refused that would have been served,
   * never left waiting).
   */
  #servable(
    own: WaitingHoldings,
    includesProgress: boolean,
    unasked: boolean,
    request: Request | null,
    snapshot: HolderSnapshot,
  ): number {
    let ownUsed = 0,
      ownLoaned = 0,
      ownSpillable = 0;
    const grants = own.grants;
    for (let i = 0; i < grants.length; i++) {
      const grant = grants[i];
      // Each grant once (a statement's few grants: no set to build).
      if (grant === undefined || grants.indexOf(grant) !== i) continue;
      if (this.#open(grant) && !this.#idleCredit.has(grant)) {
        // Its spillable grants count once their reclaim was asked (`unasked`): until then that
        // reclaim would return them, here and beside what is held now (#71 r4 F1).
        if (unasked && grant.spillable) {
          ownSpillable += grant.held;
          continue;
        }
        ownUsed += grant.held;
        ownLoaned += grant.loan;
      }
    }
    // The statement's own callbacks, guarded as every other (#71 r4 H2): a throw is this
    // request's typed refusal (`GovernorCallbackError`), never an escape through the drain.
    // Its pin, read into locals (#71 r9 perf: an entry object per waiter per pass was most of the
    // drain's garbage); an entry is built only where a walk or a union needs one.
    let pinSet: PinSet | null = null,
      pinBytes: number;
    try {
      if (own.pins !== undefined) {
        pinSet = own.pins();
        pinBytes = pinSet.space.union([pinSet]);
      } else pinBytes = own.pinned?.() ?? 0;
      // Retained input outside any grant and any snapshot: its own, in no owner.
      ownUsed += Math.max(0, own.retainedInput?.() ?? 0);
    } catch (error) {
      throw callbackFault(request?.label ?? "servableNow", "pinned", error);
    }
    // A statement lending an owner, with no queued holder and no named grant (a query inside a
    // writable transaction waiting beside finite work alone): the walk has no step, and its total
    // is the lent owner's bucket and the pin (#71 r10 perf). One lending none keeps the shared walk
    // and its memoized bound. Test builds walk too and compare.
    if (own.lent !== undefined && snapshot.holders.length === 0 && snapshot.named.size === 0) {
      const entry = pinBytes > 0 ? { set: pinSet, bytes: pinBytes } : null;
      const quiet = this.#quietTotals(snapshot, entry, own.lent, grants, request);
      if (VERIFY_BOUND_MEMO) {
        const walked = this.#walk(snapshot, entry, own.lent, grants, request);
        // Compared and reported as counted bytes (used less loaned): a loan counted on one side
        // only shows there.
        if (walked.used !== quiet.used || walked.loaned !== quiet.loaned)
          throw new StaleBoundError(
            request?.label ?? "servableNow",
            quiet.used - quiet.loaned,
            walked.used - walked.loaned,
          );
      }
      return this.#most(
        { used: quiet.used + ownUsed, loaned: quiet.loaned + ownLoaned, idle: 0 },
        includesProgress,
      );
    }
    // Without a lent owner, and keeping no grant a queued holder names, a statement only adds its
    // own grants and its pin to the one walk of the queue: walked once per pass, without its pin.
    // Its pin enters one bucket (`#walk`), so each step changes by that bucket's difference: one
    // union and one figure per live set of that bucket's pins, not a walk (#71 r4 and r5 perf).
    let walk: HolderWalk | null = null;
    let shared = false;
    let covered = false;
    for (const grant of grants)
      if (snapshot.covered.has(grant)) {
        covered = true;
        break;
      }
    // A statement lending an owner shares the walk of every statement lending that owner (one
    // object while its holdings are: the engine's writer), unless it keeps one of the owner's own
    // grants (#71 r10 perf: 100 queries in writable transactions each walked on every drain).
    const lent = own.lent;
    let ownInLent = false;
    if (lent !== undefined)
      for (const grant of grants)
        if (grantsOf(lent, request?.label ?? "servableNow").includes(grant)) {
          ownInLent = true;
          break;
        }
    if (!covered && !ownInLent) {
      // Only queued holders have a place in the holder walk; every other request is behind all.
      const at = request?.chain === undefined ? -1 : (snapshot.index.get(request) ?? -1);
      let walks = snapshot.walks;
      if (lent !== undefined) {
        const byOwner = snapshot.lentWalks.get(lent);
        if (byOwner === undefined)
          snapshot.lentWalks.set(lent, (walks = new Map<number, HolderWalk>()));
        else walks = byOwner;
      }
      let known = walks.get(at);
      if (known === undefined) {
        known = this.#walk(snapshot, null, lent, [], request);
        // The walk every request behind all holders shares: the last pass's when equal by value,
        // so a waiter's memoized bound (`BoundMemo`) is found by identity.
        if (at === -1 && lent === undefined) {
          const last = this.#lastWalk;
          if (last !== null && sameWalk(last, known)) known = last;
          else this.#lastWalk = known;
        }
        walks.set(at, known);
      }
      walk = known;
      shared = true;
    }
    // The pin's bucket in a shared walk, and its union and its owner's figure per live set of
    // the bucket's holder pins (`BucketState.from`), read before any step so a throw is seen
    // first (#71 r7 perf: no map, no closure, no object per step).
    let b = -1,
      loans = 0;
    let unions: number[] | null = null,
      figures: number[] | null = null;
    // No holder pin in its bucket (the common case): one union, this pin, and one figure.
    let single = false,
      singleUnion = 0,
      singleFigure = 0;
    // A set that keeps nothing alone adds nothing to a union (each space's union is monotone).
    const hasPin = pinBytes > 0;
    if (walk !== null && hasPin) {
      const loose = walk.bins.length - 1;
      // By identity: in its space's owner, else in none (never in another space's owner). A
      // figure lies in the lent owner (the walk's first bucket), else in the one owner counted,
      // else in none.
      b =
        pinSet === null
          ? lent !== undefined
            ? 0
            : (walk.only ?? loose)
          : (walk.bySpace.get(pinSet.space) ?? loose);
      const bin = walk.bins[b];
      if (bin === undefined) shared = false;
      else if (bin.pins.length === 0) {
        loans = bin.loans;
        const owner = bin.owner;
        single = true;
        singleUnion = pinBytes;
        let live = false;
        for (let i = 0; i <= walk.steps.length && !live; i++)
          live =
            (i < walk.steps.length ? walk.steps[i]?.buckets[b] : walk.buckets[b])?.live === true;
        if (owner !== null && live) {
          const value = this.#figure(snapshot, owner, singleUnion);
          if (typeof value !== "number") shared = false;
          else singleFigure = value;
        }
      } else {
        loans = bin.loans;
        const owner = bin.owner;
        unions = [];
        figures = [];
        for (let i = 0; i <= walk.steps.length && shared; i++) {
          const state = i < walk.steps.length ? walk.steps[i]?.buckets[b] : walk.buckets[b];
          if (state === undefined || unions[state.from] !== undefined) continue;
          const union =
            bin.pins.length === 0
              ? pinBytes
              : unionOf(bin.pins, state.from, { set: pinSet, bytes: pinBytes });
          let figure = 0;
          if (owner !== null && state.live) {
            const value = this.#figure(snapshot, owner, union);
            // A figure that threw at this statement's pin: the walk with its pin reads it.
            if (typeof value !== "number") shared = false;
            else figure = value;
          }
          unions[state.from] = union;
          figures[state.from] = figure;
        }
      }
    }
    if (walk === null || !shared) {
      walk = this.#walk(
        snapshot,
        hasPin ? { set: pinSet, bytes: pinBytes } : null,
        own.lent,
        grants,
        request,
      );
      b = -1;
    }
    // Every input unchanged since its last pass: its last bound (#71 r9 perf). Only on the walk
    // shared by every request behind all holders, with its pin alone in its bucket or none, and
    // no step judged beside what is held now (that changes with every grant: not kept).
    const memoizable =
      request !== null && shared && walk === this.#lastWalk && !walk.judged && (b < 0 || single);
    // A memo hit in test builds: computed again below, and the full walk checked as on a miss
    // (#71 r10 review P3: the hit returned before the full walk).
    let hit: number | undefined;
    if (memoizable) {
      const memo = request.bound;
      if (
        memo !== null &&
        memo.walk === walk &&
        memo.bucket === b &&
        memo.single === single &&
        memo.union === singleUnion &&
        memo.figure === singleFigure &&
        memo.ownUsed === ownUsed &&
        memo.ownLoaned === ownLoaned &&
        memo.ownSpillable === ownSpillable &&
        memo.includesProgress === includesProgress &&
        memo.capBytes === this.capBytes
      ) {
        if (!VERIFY_BOUND_MEMO) return memo.most;
        hit = memo.most;
      }
    }
    const most = this.#stepBound(
      walk,
      b,
      single,
      singleUnion,
      singleFigure,
      loans,
      unions,
      figures,
      ownUsed,
      ownLoaned,
      ownSpillable,
      includesProgress,
    );
    if (hit !== undefined && request !== null && hit !== most)
      throw new StaleBoundError(request.label, hit, most);
    if (memoizable)
      request.bound = {
        walk,
        bucket: b,
        single,
        union: singleUnion,
        figure: singleFigure,
        ownUsed,
        ownLoaned,
        ownSpillable,
        includesProgress,
        capBytes: this.capBytes,
        most,
      };
    // Test builds walk with the statement's pin and grants too: a shared walk (its pin added to one
    // bucket) gives the bound of the walk it stands for, or throws.
    if (VERIFY_BOUND_MEMO && shared) {
      const full = this.#walk(
        snapshot,
        hasPin ? { set: pinSet, bytes: pinBytes } : null,
        own.lent,
        grants,
        request,
      );
      const again = this.#stepBound(
        full,
        -1,
        false,
        0,
        0,
        0,
        null,
        null,
        ownUsed,
        ownLoaned,
        ownSpillable,
        includesProgress,
      );
      if (again !== most) throw new StaleBoundError(request?.label ?? "servableNow", most, again);
    }
    return most;
  }

  /**
   * `#walk`'s total when no holder is queued and no grant is named: what the permanent holdings
   * and the statement's lent owner keep (its figure, as far as its grants the statement does not keep hold it, beside
   * the pin in it), and a pin in no owner whole.
   */
  #quietTotals(
    snapshot: HolderSnapshot,
    pin: PinEntry | null,
    lent: LentHoldings | undefined,
    ownGrants: readonly Grant[],
    request: Request | null,
  ): { used: number; loaned: number } {
    let used = this.permanentBytes,
      loaned = 0;
    // Where the pin lies: by identity in the lent owner's space, or a figure (in the lent owner,
    // the one owner counted); else in none.
    const inLent =
      pin !== null && lent !== undefined && (pin.set === null || lent.pins === pin.set.space);
    if (pin !== null && !inLent) used += pin.bytes;
    if (lent !== undefined) {
      const union = inLent ? pin.bytes : 0;
      let held = 0,
        loans = 0,
        outside = 0;
      for (const grant of new Set(grantsOf(lent, request?.label ?? "servableNow")))
        if (this.#open(grant)) {
          held += grant.held;
          // A loan in a grant the statement keeps is the statement's (`ownLoaned`).
          if (!ownGrants.includes(grant)) {
            outside += grant.held;
            loans += grant.loan;
          }
        }
      const value = this.#figure(snapshot, lent, union);
      if (typeof value !== "number")
        throw callbackFault(request?.label ?? "servableNow", "lent retained", value.error);
      if (VERIFY_BOUND_MEMO && value > held) throw new OwnerFigureContractError(value, held);
      // Placed by the owner: its figure less its share in the grants the statement keeps. Else at
      // most what its grants the statement does not keep hold (`ownerKeeps`).
      const share = placedShare(
        lent,
        [...new Set(grantsOf(lent, request?.label ?? "servableNow"))].filter(
          (grant) => this.#open(grant) && ownGrants.includes(grant),
        ),
        union,
        request?.label ?? "servableNow",
        outside,
      );
      const kept =
        share === null ? Math.min(value, outside) : Math.max(0, Math.min(value - share, outside));
      used += kept + union;
      loaned += Math.min(loans, kept);
    }
    return { used, loaned };
  }

  /** `#servable`'s pass over the steps of `walk`, with the statement's pin in bucket `b`. */
  #stepBound(
    walk: HolderWalk,
    b: number,
    single: boolean,
    singleUnion: number,
    singleFigure: number,
    loans: number,
    unions: number[] | null,
    figures: number[] | null,
    ownUsed: number,
    ownLoaned: number,
    ownSpillable: number,
    includesProgress: boolean,
  ): number {
    // What is held now, less this statement's own reclaimable grants (read only if a step must
    // also fit beside it).
    let now: RoomState | null = null;
    const state = { used: 0, loaned: 0, idle: 0 };
    const steps = walk.steps;
    for (let i = 0; i <= steps.length; i++) {
      const step = i < steps.length ? steps[i] : undefined;
      state.used = (step === undefined ? walk.used : step.used) + ownUsed;
      state.loaned = (step === undefined ? walk.loaned : step.loaned) + ownLoaned;
      if (b >= 0 && (single || (unions !== null && figures !== null))) {
        const s = step === undefined ? walk.buckets[b] : step.buckets[b];
        if (s !== undefined) {
          const union = single ? singleUnion : (unions?.[s.from] ?? s.union),
            figure = single ? singleFigure : (figures?.[s.from] ?? s.figure);
          const before = ownerKeeps(s, s.figure),
            after = ownerKeeps(s, figure, s.shareAt === null ? s.share : s.shareAt(union));
          state.used += after + union - (before + s.union);
          state.loaned += Math.min(s.loansOut, loans, after) - Math.min(s.loansOut, loans, before);
        }
      }
      if (step === undefined) break;
      if (roomShortfall(this, state, step.bytes, step.whole) > 0)
        return Math.min(0, this.#most(state, includesProgress));
      if (step.judgedNow) {
        now ??= { used: this.usedBytes - ownSpillable, loaned: this.#loaned, idle: 0 };
        if (roomShortfall(this, now, step.bytes, step.whole) > 0)
          return Math.min(0, this.#most(state, includesProgress));
      }
    }
    return this.#most(state, includesProgress);
  }

  /** The most one request may get beside `state` (the drain's room rule, `roomShortfall`). */
  #most(state: RoomState, includesProgress: boolean): number {
    const free = this.capBytes - state.used;
    return includesProgress
      ? free
      : Math.min(free, this.capBytes - this.reserveBytes - (state.used - state.loaned));
  }

  /** An owner's figure at `pinned` (`{ error }`: it threw); read again only at another pin. */
  #figure(
    snapshot: HolderSnapshot,
    owner: LentHoldings,
    pinned: number,
  ): number | { readonly error: unknown } {
    const last = snapshot.figure;
    if (last.owner === owner && last.pinned === pinned) return last.value;
    let kept: number | { readonly error: unknown };
    try {
      kept = Math.max(0, owner.retained(pinned));
    } catch (error) {
      kept = { error };
    }
    last.owner = owner;
    last.pinned = pinned;
    last.value = kept;
    return kept;
  }

  #open(grant: Grant): grant is GrantImpl {
    return grant instanceof GrantImpl && grant.governor === this && !grant.closed;
  }

  /**
   * The walk of the holder queue ahead of `request` (`#servable`), without the statement's own
   * grants (`ownGrants` are only left out of what the holders hold), with its pin (`pin`, null in
   * a walk shared by statements that add only their own grants and pin): the state before each
   * holder, whether it must also fit beside what is held now, and the state after the last one.
   *
   * What each queued holder keeps counts until it is served: its owner, once, by the owner's one
   * figure (lent to the statement, or the holder's own, its chain's, or its statement's lent
   * owner); the grants it names that no owner covers, whole until their last holder is served;
   * and its statement's grants and pin, until it is served.
   *
   * Pins (#71 r6): every pin lies in an owner's accounts ("which these grants hold too"), in a
   * bucket: a pin by identity in the owner of its space (`LentHoldings.pins`); else a queued
   * holder's in the owner it reports, the statement's own in its lent owner, else, lending none,
   * in the one owner counted (#71 r4 E3: beside two, no figure can say); else in no owner. Each
   * bucket counts its live pins once, as a union (two snapshots keeping one hold count it once),
   * and its owner's figure at that union, so each byte counts once. A holder's pin is retired
   * when it is served, and its owner's figure is read again at the pins left: what the owner
   * still keeps for queued work stays, a hold only the served holder's snapshot kept goes (the
   * review's A2 and retired-pin cases). An owner freed keeps only the pins still in it.
   */
  #walk(
    snapshot: HolderSnapshot,
    pin: PinEntry | null,
    lent: LentHoldings | undefined,
    ownGrants: readonly Grant[],
    request: Request | null,
  ): HolderWalk {
    const open = (grant: Grant): grant is GrantImpl => this.#open(grant);
    const label = request?.label ?? "servableNow";
    // A queued holder's owner as the snapshot read it; the statement's lent owner, read guarded.
    const grantsOfOwner = (owner: LentHoldings): readonly Grant[] =>
      snapshot.ownerGrants.get(owner) ?? grantsOf(owner, label);
    let used = this.permanentBytes,
      loaned = 0;
    // One owner is one set of grants, whichever object reports it and in whatever order: two
    // owners that share a grant are still two (#71 r10 review P2: keyed by the first grant, two
    // owners sharing a bookkeeping grant listed first were counted as one figure).
    const keys = new Map<LentHoldings, unknown>();
    const keyOf = (owner: LentHoldings): unknown => {
      let key = keys.get(owner);
      if (key === undefined) {
        const ids = [...new Set(grantsOfOwner(owner))].map(grantId);
        key =
          ids.length === 0 ? owner : ids.length === 1 ? ids[0] : ids.sort((x, y) => x - y).join();
        keys.set(owner, key);
      }
      return key;
    };
    // Each owner counted once, in a bucket of its own; the bucket of no owner last.
    interface Bin {
      readonly owner: LentHoldings | null;
      readonly loans: number;
      readonly pins: Array<{ readonly at: number; readonly entry: PinEntry }>;
      readonly lent: boolean;
      /** Its queued holders whose owner's figure is known (they keep it live). */
      holders: number;
      /** Its figure threw (what it threw): its holders name nothing. */
      unknown: { readonly error: unknown } | null;
      from: number;
      readonly raw: Map<Grant, number>;
      credit: number;
    }
    const bins: Bin[] = [];
    const binOf = new Map<unknown, number>();
    const ownerOfGrant = new Map<Grant, number>();
    const bySpace = new Map<PinSpace, number>();
    const addOwner = (owner: LentHoldings, isLent: boolean) => {
      const key = keyOf(owner);
      if (binOf.has(key)) return;
      let loans = 0;
      for (const grant of new Set(grantsOfOwner(owner))) if (open(grant)) loans += grant.loan;
      const at = bins.length;
      bins.push({
        owner,
        loans,
        pins: [],
        lent: isLent,
        holders: 0,
        unknown: null,
        from: 0,
        raw: new Map(),
        credit: 0,
      });
      binOf.set(key, at);
      for (const grant of grantsOfOwner(owner)) ownerOfGrant.set(grant, at);
      if (owner.pins !== undefined && !bySpace.has(owner.pins)) bySpace.set(owner.pins, at);
    };
    if (lent !== undefined) addOwner(lent, true);
    for (const view of snapshot.holders)
      if (view.owner !== null && view.request !== request) addOwner(view.owner, false);
    const owners = bins.length;
    const only = owners === 1 ? 0 : null;
    const loose = bins.length;
    bins.push({
      owner: null,
      loans: 0,
      pins: [],
      lent: false,
      holders: 0,
      unknown: null,
      from: 0,
      raw: new Map(),
      credit: 0,
    });
    const spaceOf = (entry: PinEntry) =>
      entry.set === null ? undefined : bySpace.get(entry.set.space);
    // A pin by identity lies in its space's owner, else in none: never in another space's owner
    // (the writer's account keeps its readers' holds even when only another owner is counted).
    for (const [at, view] of snapshot.holders.entries()) {
      const entry = view.keeps?.pin ?? null;
      if (entry === null || view.request === request) continue;
      const b =
        entry.set !== null
          ? (spaceOf(entry) ?? loose)
          : view.owner === null
            ? loose
            : (binOf.get(keyOf(view.owner)) ?? loose);
      bins[b]?.pins.push({ at, entry });
    }
    // The statement's own pin: never retired in its walk.
    const waiter =
      pin === null
        ? null
        : pin.set !== null
          ? (spaceOf(pin) ?? loose)
          : ((lent !== undefined ? binOf.get(keyOf(lent)) : undefined) ?? only ?? loose);
    const unionAt = (bin: Bin, b: number) => unionOf(bin.pins, bin.from, b === waiter ? pin : null);
    // Each owner's figure at every live set of its pins, read before the walk: one that throws
    // leaves its owner unknown, its holders naming nothing (refused in the drain); the lent one's
    // is the statement's own fault.
    const figures = bins.map(() => new Map<number, number>());
    for (const [b, bin] of bins.entries()) {
      if (bin.owner === null) continue;
      const owner = bin.owner;
      for (let from = 0; from <= bin.pins.length; from++) {
        bin.from = from;
        const value = this.#figure(snapshot, owner, unionAt(bin, b));
        if (typeof value !== "number") {
          // The figure throws for this statement's own lent owner: its typed refusal.
          if (bin.lent)
            throw callbackFault(request?.label ?? "servableNow", "lent retained", value.error);
          bin.unknown = value;
          break;
        }
        // Test builds hold every owner to `LentHoldings.retained`'s contract: never more than its
        // grants hold.
        if (VERIFY_BOUND_MEMO) {
          let held = 0;
          for (const grant of new Set(grantsOfOwner(owner)))
            if (this.#open(grant)) held += grant.held;
          if (value > held) throw new OwnerFigureContractError(value, held);
          // Placed: its amounts sum to the figure.
          const placed =
            owner.retainedIn === undefined
              ? null
              : placedShare(owner, [...new Set(grantsOfOwner(owner))], unionAt(bin, b), label, 0);
          if (placed !== null && placed !== value)
            throw new OwnerFigureContractError(value, placed);
        }
        figures[b]?.set(from, value);
      }
      bin.from = 0;
    }
    const holderBin = new Map<Request, number>();
    // A holder whose owner's figure threw: counted as one that named nothing.
    const unnamed = new Set<Request>();
    const faulted = new Set<number>();
    for (const { request: holder, owner } of snapshot.holders) {
      if (owner === null || holder === request) continue;
      const b = binOf.get(keyOf(owner));
      const bin = b === undefined ? undefined : bins[b];
      if (b === undefined || bin === undefined) continue;
      if (bin.unknown !== null) {
        // The drain refuses the first queued holder of it (typed); every other names nothing.
        if (snapshot.refuse && !faulted.has(b)) {
          faulted.add(b);
          this.#refuseFaulted(holder, bin.unknown.error, "owner");
        }
        unnamed.add(holder);
        continue;
      }
      bin.holders += 1;
      holderBin.set(holder, b);
    }
    // Each grant counts once, by identity, whichever roles name it (#71 r8 P2, #71 r9). The
    // statement's own grants count with it, for the whole walk. A grant a queued holder holds
    // beside its owner's figure counts whole with the last such holder, until it is served:
    // - one its statement keeps;
    // - one its work names in `returns` that its own owner does not cover: another owner's
    //   account (when it has an owner), or a grant of no owner another holder's statement keeps.
    // An owner leaves such a grant out of its figure while a holder holds it (`keptElsewhere`),
    // and a served job's return of it frees nothing then.
    const counted = new Set<Grant>(ownGrants);
    const own = new Set<Grant>(ownGrants);
    const kept = new Set<Grant>();
    for (const { request: holder, keeps } of snapshot.holders)
      if (keeps !== null && holder !== request) for (const grant of keeps.grants) kept.add(grant);
    const lastHolder = new Map<Grant, Request>();
    const holdersLeft = new Map<Grant, number>();
    const holds = new Map<Request, Grant[]>();
    for (const { request: holder, keeps, returns, owner } of snapshot.holders) {
      if (holder === request) continue;
      const mine = owner === null ? undefined : binOf.get(keyOf(owner));
      const grants = new Set<Grant>(keeps?.grants ?? []);
      for (const { grant } of returns ?? []) {
        const b = ownerOfGrant.get(grant);
        // Another owner's account, named by a holder with an owner of its own (a holder of no
        // owner returns what it names to the owner that covers it); or a grant of no owner
        // another holder's statement keeps.
        if (b !== undefined ? mine !== undefined && b !== mine : kept.has(grant)) grants.add(grant);
      }
      if (grants.size === 0) continue;
      holds.set(holder, [...grants]);
      for (const grant of grants) {
        lastHolder.set(grant, holder);
        holdersLeft.set(grant, (holdersLeft.get(grant) ?? 0) + 1);
      }
    }
    const keptElsewhere = (grant: Grant) => own.has(grant) || (holdersLeft.get(grant) ?? 0) > 0;
    // Named grants of no owner that no holder holds so: held whole until the last queued holder
    // naming them is served, partly returned before (`credited`).
    const named = new Set<Grant>();
    let holding: Map<Grant, number> | null = null;
    for (const [grant] of snapshot.named) {
      if (ownerOfGrant.has(grant) || counted.has(grant) || lastHolder.has(grant) || !open(grant))
        continue;
      counted.add(grant);
      named.add(grant);
      used += grant.held;
      loaned += grant.loan;
    }
    const keptBy = new Map<Request, { used: number; loaned: number }>();
    for (const { request: holder, keeps } of snapshot.holders) {
      if (holder === request) continue;
      // Its retained input goes with it when it is served.
      let u = keeps?.input ?? 0,
        l = 0;
      for (const grant of holds.get(holder) ?? [])
        if (lastHolder.get(grant) === holder && !counted.has(grant) && open(grant)) {
          counted.add(grant);
          u += grant.held;
          l += grant.loan;
        }
      if (keeps === null && u === 0 && l === 0) continue;
      used += u;
      loaned += l;
      keptBy.set(holder, { used: u, loaned: l });
    }
    // Every holder up to the last one that names nothing is judged beside what is held now too.
    let lastNameless = -1;
    for (const [at, view] of snapshot.holders.entries())
      if (view.request === request) break;
      else if (view.nameless || unnamed.has(view.request)) lastNameless = at;
    // Each owner's open grants, each once: its figure lies at most in those not kept elsewhere
    // (`outside`).
    const binGrants = bins.map((bin) =>
      bin.owner === null
        ? []
        : [...new Set(grantsOfOwner(bin.owner))].filter((grant) => open(grant)),
    );
    const outside = (b: number) => {
      let bytes = 0;
      for (const grant of binGrants[b] ?? []) if (!keptElsewhere(grant)) bytes += grant.held;
      return bytes;
    };
    const loansOut = (b: number) => {
      let bytes = 0;
      for (const grant of binGrants[b] ?? []) if (!keptElsewhere(grant)) bytes += grant.loan;
      return bytes;
    };
    // Each bucket's state now, and what it holds (`bucketHolds`).
    const bucketsNow = (): BucketState[] =>
      bins.map((bin, b) => {
        const union = unionAt(bin, b);
        const owner = bin.owner;
        // The grants kept elsewhere now, for the owner's placement (`LentHoldings.retainedIn`); an
        // owner that places nothing is checked for the contract (`placedShare`).
        const keptHere = (binGrants[b] ?? []).filter((grant) => keptElsewhere(grant));
        const kept =
          owner === null
            ? null
            : owner.retainedIn === undefined
              ? (placedShare(owner, keptHere, union, label, outside(b)), null)
              : keptHere;
        return {
          from: bin.from,
          union,
          figure: bin.unknown !== null ? 0 : (figures[b]?.get(bin.from) ?? 0),
          credit: bin.credit,
          outside: outside(b),
          loansOut: loansOut(b),
          share:
            owner === null || kept === null
              ? null
              : placedShare(owner, kept, union, label, outside(b)),
          shareAt:
            owner === null || kept === null
              ? null
              : (pinned: number) => placedShare(owner, kept, pinned, label, outside(b)),
          live: owner !== null && bin.unknown === null && (bin.lent || bin.holders > 0),
        };
      });
    const total = (buckets: readonly BucketState[]) => {
      let u = used,
        l = loaned;
      for (const [b, s] of buckets.entries()) {
        const held = bucketHolds(s, s.union, s.figure, bins[b]?.loans ?? 0);
        u += held.used;
        l += held.loaned;
      }
      return { used: u, loaned: l };
    };
    // Holder growth is served before any admission, FIFO (GOVERNOR-WAIT-POLICY): a head that
    // never fits blocks every request behind it, this one included. One that fits is served and
    // its work finishes, returning of each grant it holds the bytes it names: per grant the most
    // any served work names, never their sum (two jobs naming one account return it once).
    const steps: HolderStep[] = [];
    const credited = new Map<Grant, number>();
    for (const [at, { request: ahead, returns }] of snapshot.holders.entries()) {
      if (ahead === request) break;
      if (!this.#holders.includes(ahead)) continue;
      const buckets = bucketsNow();
      const sum = total(buckets);
      steps.push({
        used: sum.used,
        loaned: sum.loaned,
        bytes: ahead.bytes,
        whole: ahead.includesProgress,
        judgedNow: at <= lastNameless,
        buckets,
      });
      for (const { grant, bytes } of returns ?? []) {
        // Held by the statement or another queued holder still: that one holds it.
        if (!open(grant) || keptElsewhere(grant)) continue;
        const b = ownerOfGrant.get(grant);
        const bin = b === undefined ? undefined : bins[b];
        if (bin !== undefined) {
          const before = bin.raw.get(grant) ?? 0;
          const most = Math.max(before, Math.min(Math.max(0, bytes), grant.held));
          bin.raw.set(grant, most);
          bin.credit += most - before;
          continue;
        }
        // Only a grant counted as named: one a holder held is freed with its last holder.
        if (!named.has(grant)) continue;
        const so = credited.get(grant) ?? 0;
        let add = Math.max(0, Math.min(bytes, grant.held) - so);
        holding ??= new Map(snapshot.named);
        const left = (holding.get(grant) ?? 0) - 1;
        holding.set(grant, left);
        // The last queued holder of it is served: the rest of it is free too, its loan with it.
        if (left === 0) {
          add = grant.held - so;
          loaned -= grant.loan;
        }
        credited.set(grant, so + add);
        used -= add;
      }
      // Its statement goes on once it is served: what that statement keeps is finite now, its
      // pin with it.
      const kept = keptBy.get(ahead);
      if (kept !== undefined) {
        used -= kept.used;
        loaned -= kept.loaned;
      }
      for (const grant of holds.get(ahead) ?? [])
        holdersLeft.set(grant, (holdersLeft.get(grant) ?? 1) - 1);
      for (const bin of bins)
        while (bin.from < bin.pins.length && (bin.pins[bin.from]?.at ?? Infinity) <= at)
          bin.from += 1;
      // The last queued holder of an owner the statement does not hold the turn of is served:
      // the rest of what it keeps is free, but the pins still in it.
      const b = holderBin.get(ahead);
      const bin = b === undefined ? undefined : bins[b];
      if (bin !== undefined) bin.holders -= 1;
    }
    const buckets = bucketsNow();
    const sum = total(buckets);
    return {
      steps,
      used: sum.used,
      loaned: sum.loaned,
      buckets,
      bins,
      bySpace,
      only,
      judged: steps.some((step) => step.judgedNow),
    };
  }

  /** A request's `holdings`, contained: a throw refuses that request (typed); null then. */
  #holdingsOf(request: Request, refuse = true): WaitingHoldings | null {
    if (request.holdings === null) return null;
    try {
      return request.holdings();
    } catch (error) {
      if (refuse) this.#refuseFaulted(request, error, "holdings");
      return null;
    }
  }

  /** `#servable` for a queued request: its own callbacks' faults refuse it, typed (#71 r4 H2). */
  #servableOf(
    queue: Request[],
    request: Request,
    holdings: WaitingHoldings,
    unasked: boolean,
    snapshot: HolderSnapshot,
  ): number | null {
    try {
      return this.#servable(holdings, request.includesProgress, unasked, request, snapshot);
    } catch (error) {
      if (
        !(error instanceof GovernorCallbackError) &&
        typeof (error as { sqlState?: unknown } | null)?.sqlState !== "string"
      )
        throw error;
      if (queue.includes(request)) this.#reject(queue, request, error);
      return null;
    }
  }

  /** A caller's callback threw inside the drain: that request is refused with a typed error, the
   * drain goes on, and nothing escapes through whichever release ran the drain. */
  #refuseFaulted(request: Request, error: unknown, callback: string): void {
    for (const queue of [this.#loans, this.#reads, this.#holders, this.#admissions])
      if (queue.includes(request)) {
        this.#reject(queue, request, callbackFault(request.label, callback, error));
        return;
      }
  }

  registerPermanent(bytes: () => number, label = "owner lifetime holdings"): () => void {
    this.assertMutable();
    this.#permanent.set(bytes, label);
    this.#drain();
    return () => {
      this.assertMutable();
      this.#permanent.delete(bytes);
      this.#drain();
    };
  }

  /** Lifetime holdings registered by owners (`registerPermanent`). */
  get permanentBytes(): number {
    let total = 0;
    for (const bytes of this.#permanent.keys()) total += bytes();
    return total;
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

  /**
   * Every queued group above its bound (`NativeGrantGroupOptions.holdings`), wherever it sits:
   * 53200 now, never a wait. Its own spillable grants count nothing here (their reclaim is not
   * asked yet), so this refuses no more than the head check after reclaim would.
   */
  #refuseAboveBound(): boolean {
    let refused = false;
    // Read once, when a waiter with holdings is checked.
    let snapshot: HolderSnapshot | null = null;
    // Every grant a bound read this pass (`#boundReads`); null once one could not be listed.
    let reads: Set<Grant> | null = new Set<Grant>();
    for (const queue of [this.#holders, this.#admissions])
      for (const request of [...queue]) {
        if (request.holdings === null || request.pending.size > 0) continue;
        // Every change to a queue counts progress: unchanged, the request is still queued (no
        // scan of the queue per waiter, #71 r9 perf).
        const progress = this.#progress;
        const holdings = this.#holdingsOf(request);
        if (holdings === null) {
          refused = true;
          // A refusal changes the queue: the walks are read again.
          snapshot = null;
          continue;
        }
        if (reads !== null) {
          for (const grant of holdings.grants) reads.add(grant);
          const lent = holdings.lent;
          if (lent !== undefined)
            try {
              for (const grant of lent.grants) reads.add(grant);
            } catch {
              // Its bound refuses it below (`grantsOf`); a move is judged in full meanwhile.
              reads = null;
            }
        }
        if (snapshot === null) {
          snapshot = this.#holderSnapshot(true);
          if (reads !== null) for (const grant of snapshot.covered) reads.add(grant);
        }
        const most = this.#servableOf(queue, request, holdings, true, snapshot);
        if (most === null) {
          refused = true;
          snapshot = null;
          continue;
        }
        if (this.#progress !== progress && !queue.includes(request)) continue;
        if (request.bytes <= most) continue;
        this.#reject(
          queue,
          request,
          new MemoryAdmissionError(request.label, request.bytes, Math.max(0, most)),
        );
        refused = true;
        snapshot = null;
      }
    this.#boundReads = reads;
    return refused;
  }

  /**
   * Every grant the last pass's bounds read (`#refuseAboveBound`): the waiters' own grants, their
   * lent owners' accounts, and what queued holders keep, name or own. A move of bytes into
   * another grant changes no bound (`#refuseDropped`). A grant joins these only through the
   * governor (an admission, a carve or an adoption), each of which drains and lists them again.
   * Null: unknown, judged in full.
   */
  #boundReads: Set<Grant> | null = null;

  /** A queued request that can never be served while the permanent holdings persist: 53200. */
  #refuseUnservable(): void {
    for (const queue of [this.#holders, this.#admissions])
      for (const request of [...queue]) {
        const usable = this.usableCapacity(request.includesProgress);
        if (request.bytes > usable)
          this.#reject(
            queue,
            request,
            new MemoryAdmissionError(request.label, request.bytes, usable),
          );
      }
  }
  readonly #caches: EvictableCache[] = [];
  readonly #grants = new Set<GrantImpl>();
  readonly #idleCredit = new Set<GrantImpl>();
  isIdleCredit(grant: GrantImpl): boolean {
    return this.#idleCredit.has(grant);
  }
  readonly #loans: Request[] = [];
  readonly #reads: Request[] = [];
  readonly #admissions: Request[] = [];
  /** Holder growth (`holdsCredit`): served before any queued new admission. */
  readonly #holders: Request[] = [];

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

  grow(grant: GrantImpl, bytes: number): boolean {
    if (
      this.#loans.length > 0 ||
      this.#reads.length > 0 ||
      this.#holders.length > 0 ||
      this.#admissions.length > 0
    )
      return false;
    if (!this.#room(bytes, false)) return false;
    this.#take(bytes);
    grant.held += bytes;
    this.#observeGrant(grant.label, "grow", bytes);
    grant.pendingGrowth = true;
    return true;
  }

  /** Reclaim is serialized per holder; two readers must never spill the same store concurrently. */
  #ask(grant: GrantImpl, bytes: number): void | Promise<void> {
    if (grant.reclaiming !== null) return grant.reclaiming;
    const work = grant.reclaim?.(bytes);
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
  async reclaimRoom(grant: GrantImpl, bytes: number, signal?: AbortSignal): Promise<boolean> {
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new RangeError("nonnegative byte count required");
    const check = () => {
      checkSignal(signal);
      if (grant.closed) throw new GrantClosedError(grant.label);
    };
    const grow = () => {
      check();
      const missing = grant.allocated + bytes - grant.held;
      return missing <= 0 || grant.tryGrow(missing);
    };
    if (grow()) return true;
    for (const holder of [...this.#grants]) {
      if (holder === grant || holder.closed || !holder.spillable) continue;
      const work = this.#ask(holder, grant.allocated + bytes - grant.held);
      if (work !== undefined) {
        // Reclaim owns its buffers until it drains; cancellation stops this caller's
        // wait without pretending the other holder's outstanding operation finished.
        await new Promise<void>((resolve, reject) => {
          const abort = () => reject(abortReason(signal));
          signal?.addEventListener("abort", abort, { once: true });
          void work
            .then(resolve, reject)
            .finally(() => signal?.removeEventListener("abort", abort));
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
      for (const queue of [this.#holders, this.#admissions])
        for (const request of queue) if (request.readRoom === null) request.asked.clear();
    this.#drain();
  }

  forget(grant: GrantImpl): void {
    this.#idleCredit.delete(grant);
    this.#grants.delete(grant);
    for (const queue of [this.#loans, this.#reads, this.#holders, this.#admissions])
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
    this.#draining = true;
    // A round that serves, refuses and withdraws nothing, yet goes round again, is a spin.
    const guard = retryGuard("governor drain");
    const queued = () =>
      this.#loans.length + this.#reads.length + this.#holders.length + this.#admissions.length;
    let progress = -1,
      waiting = -1;
    try {
      do {
        if (RETRY_GUARD_LIMIT !== null) {
          if (this.#progress === progress && queued() === waiting) guard.retry();
          progress = this.#progress;
          waiting = queued();
        }
        this.#again = false;
        if (this.#permanent.size > 0) this.#refuseUnservable();
        this.#serve(this.#loans, true);
        if (this.#loans.length === 0) {
          this.#serve(this.#reads, false);
          if (this.#reads.length === 0) {
            // Holder growth first (GOVERNOR-WAIT-POLICY): new admissions wait while any holder
            // request is queued, so none can take room a waiting holder needs.
            this.#serve(this.#holders, false);
            if (this.#holders.length === 0) this.#serve(this.#admissions, false);
          }
        }
        // After serving: only a group still waiting is checked, so none that fits now is refused.
        // A refused group may have blocked the ones behind it: serve again then.
      } while (this.#refuseAboveBound() || this.#releasedDuringDrain());
      // Nothing waits: no walk is kept for later (#71 r9 review P3, the last walk kept a finished
      // owner's graph alive).
      if (this.#holders.length === 0 && this.#admissions.length === 0) {
        this.#lastWalk = null;
      }
    } finally {
      this.#draining = false;
    }
  }

  /** Whether a queue served before `queue` holds a request: loans, then reads, then holder
   * growth, then new admissions (GOVERNOR-WAIT-POLICY). */
  #preempted(queue: Request[]): boolean {
    for (const higher of [this.#loans, this.#reads, this.#holders]) {
      if (higher === queue) return false;
      if (higher.length > 0) return true;
    }
    return false;
  }

  #serve(queue: Request[], loan: boolean): void {
    for (let head = queue[0]; head !== undefined; head = queue[0]) {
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
        for (const grant of [...this.#grants]) {
          if (
            !grant.spillable ||
            (grant === request.grant && request.readRoom === null) ||
            request.asked.has(grant)
          )
            continue;
          if (request.readRoom !== null) request.asked.add(grant);
          try {
            const work = this.#ask(grant, bytes());
            if (work instanceof Promise) {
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
              // One read asks one holder at a time; a small lease must not spill every query.
              if (request.readRoom !== null) break;
            }
          } catch (error) {
            this.#reject(queue, request, error);
          }
          if (request.readRoom !== null && room(wholeMinimum)) break;
        }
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
          // GOVERNOR-WAIT-POLICY point 5, again as holdings settle: never served while it waits.
          // Not while a reclaim it asked for is pending: its own holdings may still shrink.
          const holdings =
            request.pending.size === 0 && request.holdings !== null
              ? this.#holdingsOf(request)
              : undefined;
          if (holdings === null) continue;
          const most =
            holdings === undefined
              ? undefined
              : this.#servableOf(queue, request, holdings, false, this.#holderSnapshot(true));
          if (most === null) continue;
          if (most !== undefined && demand() > most) {
            this.#reject(
              queue,
              request,
              new MemoryAdmissionError(request.label, demand(), Math.max(0, most)),
            );
            continue;
          }
          return;
        }
      }
      // A callback may have cancelled or served the head while we asked for room.
      if (queue[0] !== request) continue;
      // Or queued a higher-priority request (reclaim and eviction callouts can enqueue): grant
      // nothing from this queue then; the drain serves the higher queue first.
      if (this.#preempted(queue)) return;
      // Its signal aborted, and its own listener has not run yet (an earlier listener of that
      // signal released what it waited for, and this drain ran inside it): withdrawn, never served
      // (#71 r9 review P2). An already-aborted `endsWaitOnly` admission's first attempt is not.
      if (request.aborted()) {
        request.withdraw();
        continue;
      }
      this.#progress++;
      queue.shift();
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
      | "readRoom"
      | "pending"
      | "includesProgress"
      | "parts"
      | "bound"
      | "holdings"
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
        const index = queue.indexOf(entry);
        if (index >= 0) queue.splice(index, 1);
        this.#progress++;
        // Withdrawn before the drain below: its owner's record must not outlive it there.
        this.#leave(entry);
        reject(abortReason(signal));
        this.#drain();
      };
      const entry: Request = {
        ...request,
        includesProgress: request.includesProgress ?? false,
        holdings: request.holdings ?? null,
        asked: new Set(),
        pending: new Set(),
        readRoom,
        parts,
        bound: null,
        resolve,
        reject,
        detach: () => {
          signal?.removeEventListener("abort", cancel);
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
        if (queue.includes(entry)) cancel();
        return;
      }
      signal?.addEventListener("abort", cancel, { once: true });
      this.#watchStall(queue, entry);
      this.#drain();
    });
  }

  /** Test builds: rejects `entry` once it has waited `stallAfterMs` with no progress. */
  #watchStall(queue: Request[], entry: Request): void {
    const afterMs = Governor.stallAfterMs;
    if (afterMs === null) return;
    const queuedAt = new Error().stack?.split("\n").slice(3, 16).join("\n") ?? "";
    const moved = () => this.#progress + this.activity;
    const deadline = Date.now() + afterMs * Governor.stallDeadlineWindows;
    let seen = moved(),
      since = Date.now();
    const timer = setInterval(
      () => {
        if (!queue.includes(entry)) {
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
          queue,
          entry,
          new GovernorStallError(
            { label: entry.label, bytes: entry.bytes, includesProgress: entry.includesProgress },
            entry.includesProgress ? this.capBytes : this.capBytes - this.reserveBytes,
            this.usedBytes,
            [...this.#loans, ...this.#reads, ...this.#holders, ...this.#admissions].map(
              (request) => request.label,
            ),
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
      throw new MemoryAdmissionError(
        options.label,
        options.minimumBytes,
        this.usableCapacity(false),
      );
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
    if (total > capacity) throw new MemoryAdmissionError(label, total, capacity);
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
    if (
      this.#draining ||
      this.#loans.length > 0 ||
      this.#reads.length > 0 ||
      this.#holders.length > 0 ||
      this.#admissions.length > 0
    )
      return false;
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
      // Bytes that moved into a grant a waiter keeps lower its bound (#71 r11 review P2).
      else this.#refuseDropped(target);
    }
    return true;
  }

  /**
   * Credit moved into an open grant (a carved or adopted grant gave back to its parent): every
   * waiter's bound is judged again, so one that can no longer be served is refused now
   * (`NativeGrantGroupOptions.holdings`: never left waiting). Nothing queued: nothing to do.
   */
  creditMoved(target: Grant): void {
    this.#refuseDropped(target);
  }

  /**
   * Bytes moved between grants (`transferCredit`, `creditMoved`): nothing new fits, since what is
   * used is unchanged, but a waiter keeping the grant they moved into may now be above its bound.
   * Such a waiter is refused now (#71 r11 review P2), and only then are the ones behind it served.
   * Nothing is served otherwise: credit one owner moves between its accounts mid-step stays that
   * owner's. A full drain here handed a writer's just-moved credit to queued holder growth, and
   * the writer's step went round without progress.
   */
  #refuseDropped(target: Grant): void {
    if (this.#draining) {
      this.#again = true;
      return;
    }
    if (this.#holders.length === 0 && this.#admissions.length === 0) return;
    // A grant no waiter's bound reads: no bound changed (#71 r12 review P3: every move judged
    // every waiter, 10–25 µs at 100 waiters).
    if (this.#boundReads?.has(target) === false) return;
    this.#draining = true;
    let refused: boolean;
    try {
      refused = this.#refuseAboveBound();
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
    // Immediate holder growth is checked as queued growth is (#71 r7 P3).
    if (options.holdsCredit !== undefined) this.#checkHolder(options, options.holdsCredit);
    if (options.minimumBytes > this.capBytes - this.reserveBytes)
      throw new MemoryAdmissionError(
        options.label,
        options.minimumBytes,
        this.capBytes - this.reserveBytes,
      );
    if (
      this.#draining ||
      this.#loans.length > 0 ||
      this.#reads.length > 0 ||
      this.#holders.length > 0 ||
      this.#admissions.length > 0
    )
      return null;
    if (!this.#room(options.minimumBytes, false)) return null;
    this.#take(options.minimumBytes);
    this.#observeGrant(options.label, "tryAdmit", options.minimumBytes);
    const grant = new GrantImpl(this, options.label, options.spillable);
    this.#grants.add(grant);
    grant.held += options.minimumBytes;
    return grant;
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
    const held = (bytes: number) =>
      this.#cacheHeld.set(cache, (this.#cacheHeld.get(cache) ?? 0) + bytes);
    let active = true;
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
      charge: (bytes: number): boolean => {
        this.assertMutable();
        // An unregistered cache takes nothing: no eviction could return it (#71 r7 P3).
        if (!active) return false;
        if (
          this.#loans.length > 0 ||
          this.#reads.length > 0 ||
          this.#holders.length > 0 ||
          this.#admissions.length > 0
        )
          return false;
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
        // Gone with its bytes released: forget it (a query's root cache unregisters at the end
        // of every query; kept, each one and all it reaches stayed alive, #71 r6 perf). One that
        // still holds bytes stays named in a stall report.
        if ((this.#cacheHeld.get(cache) ?? 0) === 0) this.#cacheHeld.delete(cache);
      },
    };
  }
}

/** Internal protocol violation: progress-backed input crossed a downstream memory request. */
export class ReadStepBoundaryError extends Error {
  readonly code = "MINNOW_READ_STEP_BOUNDARY";
  constructor() {
    super("A read-step lease crossed a downstream memory request");
    this.name = "ReadStepBoundaryError";
  }
}
