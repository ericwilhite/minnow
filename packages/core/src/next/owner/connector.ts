import { ownedController, ownedOrNone, ownedSignal } from "../signals.js";
import { validateStoreName } from "../store-name.js";
/**
 * The client side of election (election.ts): keeps one `ProtocolClient` connected to the
 * database's owner, electing this context when there is none.
 *
 * ## Connecting
 * A page's first connection claims the host lock if it is free (`ifAvailable`) and starts an owner,
 * without waiting for the broker's SharedWorker to load. Otherwise, and on every later connection:
 * 1. Ask the broker for a port. `port`: connect (the first time) or reconnect (resending what is
 *    unanswered).
 * 2. `noOwner`: if this context may host (`canHost`), take the host lock if it is free, start an
 *    owner (a page spawns the owner worker; a dedicated worker hosts in place) and connect to it
 *    over a MessageChannel. If another context has the lock, wait for its end, for a `registered`
 *    announcement from the broker, or for the owner's own on the BroadcastChannel (its broker may
 *    be another), and go to step 1. A context that may not host waits for `registered`. With no
 *    broker, step 1 asks the owner itself, over a BroadcastChannel (`#askOwner`), and its `owner`
 *    announcement stands for `registered`. A context that holds the host lock and does not answer
 *    is waited for `NO_BROKER_HOST_WAIT_MS`, then `OwnerUnreachableError`.
 * 3. `unreachable` (a live host registered with another broker, or still starting): ask on the
 *    skew channel who owns, supersede it if it is older. An owner that names another broker than
 *    ours is asked for a connection itself, as in step 2 without a broker. Else retry.
 * 4. An owner of an older build, or one that shares no protocol with this newer client: ask it to
 *    step aside (`supersede`), and retry until it has; meanwhile it answers `superseded`, naming
 *    its successor. An older client connects to the successor, or, if it shares no protocol with
 *    it, is superseded (`onSuperseded`) and stops. See election.ts "Version skew".
 *
 * ## The handshake
 * Bounded and watched: it is abandoned when the owner's own lock is granted to a watch (it died
 * before it answered) or after `HANDSHAKE_TIMEOUT_MS`, and the connector starts again from step 1.
 * A welcomed connection re-announces the liveness lock before its resends (client.ts).
 *
 * ## Losing the owner
 * - While requests are in flight it watches the owner's own lock (web-locks.ts `watchHost`): a grant
 *   means the owner died (a closed tab, a terminated or crashed worker, this page's own worker
 *   included). The connector reconnects, electing itself if it may, and the client resends.
 * - `stepDown` from the owner: reconnect, or stop when superseded by a build this one cannot
 *   talk to.
 * - A watch only sees an owner's absence, not its replacement: a client whose owner died while
 *   it was idle (no watch) keeps a dead port, and its next request's watch waits for the
 *   successor's end. So a new owner announces itself, with its fence epoch, on the
 *   database's BroadcastChannel. A connected client acts on an epoch above its owner's, once the
 *   host lock confirms its owner no longer holds it, and reconnects at once, idle or not.
 * - Rediscovery that finds the very owner it is still connected to resumes that connection: a
 *   new generation would end the old one and roll its transactions back.
 * - Backstop (a missed announcement, a hung port): with requests in flight and nothing heard for
 *   `SILENCE_DEADLINE_MS`, the connector probes the connection (`ping`, answered by `alive` at
 *   once). Answered: alive and only slow (throttled, or a WebKit owner running a long statement
 *   sends no `alive` of its own); the count restarts. Unanswered: it compares the host lock's
 *   holder with its owner's (`Welcome.lockHolder`). Another or none: reconnect and resend. Hidden:
 *   rediscover (the same owner resumes). The same: wait. Per-round wait doubles (`× 1, 2, 4`) only
 *   below `MAX_SILENCE_BACKOFF_MS` (2.5 s), so at defaults production probes every 2.5 s (pings at
 *   2.5, 6.0 and 9.5 s; dead at 10.5 s). After `SILENT_PROBES_LIMIT` unanswered probes the
 *   connection is dead whatever the lock or the broker says (a live owner is not a live
 *   connection): if this page hosts that worker, it terminates the worker and releases its host
 *   lock immediately without step-down, and tells the other tabs (`terminated`): every tab's
 *   give-up then counts from the termination and is twice as long, because the browser may free
 *   the worker's locks seconds later (`#unresponsiveMs`). Otherwise it starts a new generation, resolved through the
 *   ledger. Any message from the owner resets the count.
 *
 * ## Liveness
 * The client's liveness lock is held while it has requests in flight or pins (open transactions,
 * cursors), plus `LIVENESS_IDLE_RELEASE_MS` of idle time; holding it is announced with
 * `liveness { held: true }` and its release with `liveness { held: false }` first.
 *
 * ## Lifecycle
 * The host's page relays its lifecycle events here (`lifecycle`): `freeze`/`pagehide` start a
 * bounded owner step-down before termination; `hidden` flushes (desktop) or steps down (mobile).
 *
 * ## Closing
 * `close()` ends everything this context started, wherever it is: a queued host-lock request is
 * withdrawn, an owner still starting is stepped down before termination and host-lock release,
 * and a liveness grant that arrives later is released at once.
 *
 * It reports no success while commits acknowledged under relaxed durability may be lost: the
 * owner this context hosts gets the time its storage needs for them (`OwnerHandle.stepDown`).
 * With an owner elsewhere there is nothing to wait for: it goes on without this context.
 */
import type { HeldLock } from "../storage/fence.js";
import type { ProtocolClient } from "./client.js";
import {
  BROKER_PROTOCOL,
  BROKER_REQUEST_BOUND_MS,
  BROKER_REQUEST_TIMEOUT_MS,
  DEAD_OWNER_HANDSHAKE_MS,
  HANDOVER_BOUND_MS,
  HANDOVER_RETRY_MS,
  HANDOVER_YIELD_MS,
  HANDSHAKE_TIMEOUT_MS,
  LIVENESS_IDLE_RELEASE_MS,
  LONGEST_FIRST_WORD,
  NO_BROKER_HOST_WAIT_MS,
  OTHER_BROKER_WAIT_MS,
  STEP_DOWN_BOUND_MS,
  WORKER_STARTED,
  brokerMismatchReason,
  canHost,
  clientLockName,
  compareProtocol,
  compareProtocolRanges,
  hostLockName,
  openChannel,
  ownerAliveLockName,
  startLockName,
  startLockPrefix,
  randomId,
  sharedWorkerHarmful,
  sharedWorkerMissing,
  skewChannelName,
  type BrokerMessage,
  type HostContext,
  type LifecycleEvent,
  type LinkAnswer,
  type SkewSignal,
} from "./election.js";
import { ChannelPort } from "./channel-port.js";
import { leave, type ProtocolPort } from "./local-port.js";
import { SilenceWatch } from "../silence.js";
import {
  ClientClosedError,
  ConnectionRefusedError,
  DurableFormatError,
  OutcomeUnknownError,
  OwnerUnreachableError,
  OwnerUnresponsiveError,
  StoreLockedError,
  StoreQuotaError,
  SupersededError,
  fromWireError,
  ownerErrorRegistry,
} from "./errors.js";
import { fullStorageTiming, RestartPace } from "./full-storage-timing.js";
import { isTerminalStartupError } from "./startup-errors.js";
import type { OwnerHostCommand, OwnerHostInit, OwnerHostStatus } from "./host.js";
import {
  ALIVE_INTERVAL_MS,
  DEFAULT_UNRESPONSIVE_AFTER_MS,
  MAX_SILENCE_BACKOFF_MS,
  SILENCE_DEADLINE_MS,
  SILENT_PROBES_LIMIT,
  type StepDown,
  type Welcome,
} from "./protocol.js";
import { ownLocks, watchHost, watchLock } from "./web-locks.js";
import { LockTakenError, webLocks, type WebLockManager } from "../web-locks.js";

/** A started owner, as the connector controls it. */
export interface OwnerHandle {
  /** Resolves with the owner id once it serves; rejects if it could not start. */
  readonly ready: Promise<string>;
  /** Resolves when the owner stopped (stepped down, superseded, lock lost, terminated). */
  readonly stopped: Promise<StepDown["reason"]>;
  /** Relays a lifecycle event (the owner decides: flush, step down, terminate). */
  lifecycle(event: LifecycleEvent): void;
  /**
   * Calls `listener` each time startup reaches a new phase (worker started, storage acquired,
   * database opened). Without it, startup reports no progress: it must be ready within one bound.
   */
  progress?(listener: (phase: string) => void): void;
  /**
   * Fetches the worker's file too, as a worker tells nothing about its download. True: the file is
   * there. False: no more came for `quietMs`, or this page cannot fetch it. Null: not even a first
   * byte came for `firstMs`. `enough` ends it.
   */
  file?(enough: AbortSignal, quietMs: number, firstMs: number): Promise<boolean | null>;
  /** Connects `port` to the running owner: how its own page reaches it again without a broker. */
  attachClient?(port: MessagePort): void;
  /** Sends a fresh broker port to the running owner worker (after a first-connection host-lock
   * claim whose broker answered in parallel, or on WebKit 26.6 SharedWorker replacement). */
  reattachBroker?(brokerPort: MessagePort): void;
  /** Calls `listener` when the owner worker asks for a fresh broker port for `instance`. */
  onReattachBroker?(listener: (instance: string) => void): void;
  /** Stops it now, synchronously as far as the platform allows. */
  terminate(): void;
  /**
   * Steps it down gracefully, then stops it: the owner stops starting storage work, lets what is in
   * flight finish, closes its session and releases its lease; only then is the worker terminated,
   * or after `STEP_DOWN_BOUND_MS` regardless. Without it (an owner that cannot step down),
   * `terminate`.
   *
   * With `untilStored` it waits longer while commits acknowledged under relaxed durability may not
   * be durable: for as long as the worker says that it goes on, and it gives up on silent storage
   * itself. The bound counts from when nothing is owed any more.
   *
   * Rejects if such commits are lost, or may be; also for an owner that has ended already.
   */
  stepDown?(reason: StepDown["reason"], untilStored?: boolean): Promise<void>;
}

/** `fileHangs`: the last worker did not get its file, so a browser may let the next one wait for it. */
export type StartOwner = (init: Omit<OwnerHostInit, "t">, fileHangs?: boolean) => OwnerHandle;

/**
 * `StartOwner` factories whose handles implement `reattachBroker`, so a page's first connection
 * can claim a free host lock and start the owner with `brokerPort: null` while the broker loads
 * in parallel. Custom `StartOwner`s that omit the optional `reattachBroker` keep asking the
 * broker first so their owners always receive `init.brokerPort`.
 */
const deferredBrokerOwners = new WeakSet<StartOwner>();

/** Marks `start` as supporting deferred broker attachment via `OwnerHandle.reattachBroker`. */
export function markDeferredBrokerOwner(start: StartOwner): StartOwner {
  deferredBrokerOwners.add(start);
  return start;
}

/** Whether `start` supports starting with `brokerPort: null` and attaching via `reattachBroker`. */
export function supportsDeferredBroker(start: StartOwner | null): boolean {
  return start !== null && deferredBrokerOwners.has(start);
}

export interface ConnectorOptions {
  readonly database: string;
  readonly client: ProtocolClient;
  readonly locks: WebLockManager;
  /**
   * A fresh port to the broker SharedWorker, or null for none. In a browser that has no
   * SharedWorker, `() => new SharedWorker(…).port` counts as null (`sharedWorkerMissing`).
   * `connectClient` never calls it in WebKit (`sharedWorkerHarmful`).
   * Without a broker, tabs reach the owner over a BroadcastChannel, which is slower.
   */
  readonly openBroker: (() => MessagePort) | null;
  /** Starts an owner here, or null where this context never hosts. */
  readonly startOwner: StartOwner | null;
  readonly context: () => HostContext;
  /** Owner settings when this context hosts (structured-clone data). */
  readonly settings?: Readonly<Record<string, unknown>>;
  readonly build?: string;
  /** Called once when a newer build owns the database: this context must reload. */
  readonly onSuperseded?: () => void;
  /** Whether the page then reloads by itself: until it has, its live queries keep their result. */
  readonly reloads?: (error: SupersededError) => boolean;
  /** How long to wait for a `registered` announcement before trying again. */
  readonly retryMs?: number;
  /** Bound on the handshake (default `HANDSHAKE_TIMEOUT_MS`). */
  readonly handshakeTimeoutMs?: number;
  /** The silence deadline (default protocol.ts `SILENCE_DEADLINE_MS`; shorter in tests). */
  readonly silenceDeadlineMs?: number;
  /** Listen for owner announcements (default true; tests turn it off to reach the backstop). */
  readonly announcements?: boolean;
  /** One broker request attempt's timeout (default election.ts `BROKER_REQUEST_TIMEOUT_MS`). */
  readonly brokerTimeoutMs?: number;
  /**
   * Bound on finding an owner (discovery, waiting for a host lock another context holds), also
   * bounding each ask, and on each step of this context's own owner startup (default 15 s).
   */
  readonly brokerBoundMs?: number;
  /**
   * With no broker, how long to wait for a context that holds the host lock and does not answer
   * (default election.ts `NO_BROKER_HOST_WAIT_MS`).
   */
  readonly noBrokerHostWaitMs?: number;
  /** Called when connecting gives up (`status` becomes `unreachable`); see `ConnectorStatus`. */
  readonly onUnreachable?: (error: OwnerUnreachableError) => void;
  /** How long `unreachable` may last before waiting requests fail (protocol.ts default). */
  readonly unresponsiveAfterMs?: number;
}

/**
 * - `connecting` has one whole-attempt deadline, `brokerBoundMs` (15 s by default), covering
 *   discovery, repeated negative replies, failed hellos and queued election (waiting for a host
 *   lock another context holds). Individual broker retries back off within that budget; a reply
 *   does not renew it. While this context starts its own owner (from the host-lock grant until
 *   this page has connected to it, or the startup failed) that clock pauses: startup is CPU-bound
 *   and slows with load, so instead it must report progress (`OwnerHandle.progress`) at least
 *   every `brokerBoundMs`. An owner that reports none for that long is stepped down. A failed
 *   startup (refused, or ready and then gone before this page connected) counts its whole time
 *   against the wall budget, so one that fails the same way each time ends the attempt at the
 *   bound, naming its cause. Only the current startup's progress counts. Expiry of either
 *   cancels outstanding asks, hellos and startup and rejects start() with OwnerUnreachableError.
 *   Startup reports progress within long phases too (host.ts `OwnerHostDeps.progress`:
 *   recovery's yields and log frames), so a long recovery opens. The worker's file reports none
 *   while it loads: a worker that says no first word in time, and whose file does not come any
 *   more as far as this page can see (`OwnerHandle.file`), is started again with twice the time,
 *   up to `LONGEST_FIRST_WORD`, before the attempt ends. A page that waits for another one's
 *   worker waits on while that page runs (`startLockName`), up to twice that longest time.
 * - `unreachable`: an attempt failed or this context cannot host. onUnreachable is called.
 *   Requests/activity or owner/broker announcements can retry, and after a give-up a timer does
 *   while there are live queries. Waiting SQL has one additional unresponsiveAfterMs deadline
 *   (10 s by default) from the first failure since a successful connection; retries never renew
 *   it. At that deadline waiting requests fail with
 *   OwnerUnreachableError: none only for SQL never posted, unknown for sent unanswered SQL.
 *   Thus a continuously disconnected request waits at most one attempt budget plus that grace,
 *   conditional on event-loop execution. New calls after give-up fail immediately with none.
 *   A successful connection or close cancels the grace. Connected execution is not a query timeout.
 * - `superseded`: pending SQL fails immediately with the same sent/never-sent effect rule;
 *   reloading is required. Reporting a reload prompt must not leave queued calls pending.
 */
export type ConnectorStatus = "connecting" | "connected" | "unreachable" | "superseded" | "closed";

/** An owner this context is starting: the host-lock wait, then the lock and the handle. */
interface Starting {
  handle: OwnerHandle | null;
  lock: HeldLock | null;
}

/** An owner that this context runs; without its id, one that still started. */
interface Hosting {
  readonly id?: string;
  readonly handle: OwnerHandle;
  readonly lock: HeldLock;
}

type OwnerSignal = Extract<SkewSignal, { t: "owner" }>;

/** What discovery found: a port to the live owner, none, or one the broker cannot reach. */
type OwnerAnswer =
  | { readonly t: "port"; readonly port: ProtocolPort; readonly ownerId: string }
  | { readonly t: "noOwner" }
  | { readonly t: "unreachable" };

/** Starts of a worker file that never loaded in this page, before its calls fail. */
const LOAD_TRIES = 3;
/**
 * How long a page that has had an owner tries a worker file that does not load, before it takes
 * itself for out of date: a server that restarts is back by then. Shorter in tests.
 */
export const loadTiming = {
  triesMs: 15_000,
  /**
   * A page that waits for older tabs to close asks the owner so often whether they have. It tries
   * its own worker file, with which it could run the database, after a pause that doubles from
   * this one to `longestMs`.
   */
  olderTabsMs: 5_000,
  longestMs: 60_000,
};
/** So often older tabs leave for a page whose worker then says that it cannot start. */
const VAIN_TAKEOVERS = 3;
/** `OwnerConnector.#holderStopped`. Shorter in tests. */
export const stoppedHostTiming = { ms: 5_000 };
/** How long after its lock is free an owner worker may take to say why it ended. */
const LAST_WORD_MS = 250;
/** Attempts of a request to a broker that never said a word, before the page goes on without it. */
const SILENT_BROKER_TRIES = 2;
/** The longest pause between two starts of this page's own owner. */
const MAX_START_PAUSE_MS = 5_000;

/** The owner worker ended before it said anything: the browser could not load or run its file. */
class WorkerLoadError extends Error {
  constructor() {
    super("The file of the owner worker could not be loaded");
  }
}

/** The owner worker ended without saying why. */
class WorkerEndedError extends Error {}

/** The owner worker did not say its first word in time: its file loads slowly, or it hangs. */
class SilentWorkerError extends OwnerUnreachableError {
  constructor(ms: number) {
    super(
      `this page's database owner made no startup progress within ${String(ms)} ms (last: ` +
        "starting the owner worker); its file may still have been loading",
    );
  }
}

/** A tab is open that is too old for this page, which cannot run the database in its place. */
class OlderTabsError extends OwnerUnreachableError {
  constructor(why: string) {
    super(
      "a tab with an older version of this app is open that this one cannot work with, and it is " +
        `not asked to leave, because ${why}; this page tries again, and works once the older tabs ` +
        "are closed or reloaded",
    );
  }
}

/** The broker's port never said a word: its script does not load, or is no broker. */
class SilentBrokerError extends OwnerUnreachableError {}

/** `configured`: whether the app gave this context a broker. */
const noBrokerError = (configured: boolean): OwnerUnreachableError => {
  const why = sharedWorkerHarmful()
    ? "Minnow uses no broker in this browser (WebKit)"
    : configured
      ? "the broker is of no use here (it does not answer, or is another build's)"
      : "no broker is configured";
  return new OwnerUnreachableError(
    `${why} and the host lock is held by an owner this context cannot reach: another tab's, or ` +
      "one this context started that has not let go yet; retry once it closes" +
      (configured || sharedWorkerHarmful() ? "" : ", or configure a broker"),
  );
};

/** AbortSignal.reason is untyped at the platform boundary; preserve typed owner/close errors. */
function attemptFailure(signal: AbortSignal | undefined): Error {
  const reason: unknown = signal?.reason;
  return reason instanceof Error ? reason : new OwnerUnreachableError("connection attempt stopped");
}

export class OwnerConnector {
  readonly #options: ConnectorOptions;
  readonly #client: ProtocolClient;
  /** `ConnectorOptions.openBroker`; null once it proved to be of no use here. */
  #openBroker: ConnectorOptions["openBroker"];
  #status: ConnectorStatus = "connecting";
  #broker: MessagePort | null = null;
  /** Earlier broker ports, kept open until no request may still be answered on them. */
  readonly #oldBrokers: MessagePort[] = [];
  /** The broker instance id last announced on any of our ports. */
  #brokerInstance: string | null = null;
  /** The last broker instance id for which we pushed a fresh broker port to `#hosting`. */
  #hostingBrokerInstance: string | null = null;
  #nonce = 0;
  readonly #brokerReplies = new Map<
    number,
    {
      readonly reply: (message: BrokerMessage) => void;
      readonly fail: (error: Error) => void;
      /** Sends the request again now on `port` (a replaced broker), its timer untouched. */
      readonly resend: (port: MessagePort) => void;
    }
  >();
  /** Rejected by `close()`: every wait in startup and discovery races it, so none outlives close. */
  readonly #closedWait: Promise<never>;
  #rejectClosed: (error: Error) => void = () => undefined;
  #registered: Array<() => void> = [];
  /** Incremented on every broker `registered` or replacement `instance` announcement. */
  #registeredEpoch = 0;
  #hosting: { readonly id: string; readonly handle: OwnerHandle; readonly lock: HeldLock } | null =
    null;
  #silenceTimer: ReturnType<typeof setTimeout> | null = null;
  /** The unresponsive deadline, armed when connecting first gives up, until a connection. */
  #unresponsiveTimer: ReturnType<typeof setTimeout> | null = null;
  /**
   * The silence backstop's state for the current connection. `rounds`: probes unanswered since the
   * owner last spoke (at `messageAt`, the client's `lastMessageAt`). `roundAt`: when the last
   * round ended, the earliest point the next deadline counts from. `startedAt`: when continuous
   * silence began for the current in-flight stretch. `probeAt`: a `ping`
   * awaiting its answer. The connector measures every wait on the `performance.now()` clock: a
   * wall clock set back must not hide a hung owner.
   */
  #silence = { rounds: 0, messageAt: 0, roundAt: 0, startedAt: 0, probeAt: null as number | null };
  /** The next connection must be a new generation, never a resume (the old one is dead). */
  #fresh = false;
  /** Owner id proven silent past `SILENT_PROBES_LIMIT`, cleared once any owner welcomes us. */
  #deadOwnerId: string | null = null;
  /**
   * When continuous silence began against `#deadOwnerId`, or, once the page
   * hosting it terminated it, when that was: from then on the wait is for a successor.
   */
  #deadOwnerSince: number | null = null;
  /** The last owner known to be terminated by its page (this one or another), and since when. */
  #terminatedOwner: { readonly id: string; readonly at: number } | null = null;
  /** Owner announcements on the database's channel (host.ts), or null without BroadcastChannel. */
  readonly #announcements: BroadcastChannel | null;
  /** An owner this context is starting (not yet ready), or its host lock request before that. */
  #starting: Starting | null = null;
  /** The last older owner this context asked to step aside: one that stays is used as it is. */
  #askedToLeave: string | null = null;
  /** It asked an owner to step aside since its last connection: the election is its own to win. */
  #asked = false;
  /** Since when it waits for an owner that makes way, or null (`#renewAttemptClock`). */
  #handoverSince: number | null = null;
  /** Own starts that failed in a row, and when the next may begin (`#ownStartFailed`). */
  #ownFailures = 0;
  /** Since when this page's worker file does not load, or null. */
  #unloadedSince: number | null = null;
  #ownStartAt = 0;
  /** The broker, or the owner, speaks only a later message format than this build. */
  #brokerNewer = false;
  /** Another client asked the owner to step aside: the next election is that client's to win. */
  #ownerMakesWay = false;
  /** That client, if it said who it is. */
  #successorId: string | null = null;
  /** Until when it leaves the election to that client (`performance.now()`), if that one lives. */
  #yieldUntil = 0;
  /**
   * The host lock's holder without a worker, until when it may be so, and whether it is starting
   * one (`#holderStopped`).
   */
  #idleHolder: { readonly id: string; readonly due: number; readonly starting: boolean } | null =
    null;
  /** How long the next own worker has for its first word, once one was silent (`#firstWordMs`). */
  #patienceMs = 0;
  /** `#loads` runs. */
  #loading = false;
  /** This attempt waited for a first byte of the worker file, and none came. */
  #noByte = false;
  /** The file of the last own worker did not come (`StartOwner`). */
  #fileHangs = false;
  /** The next `#host` takes the lock from that one. */
  #steals = false;
  #connecting: Promise<void> | null = null;
  #attempt: AbortController | null = null;
  #attemptWait: Promise<never> | null = null;
  #attemptTimer: ReturnType<typeof setTimeout> | null = null;
  #attemptSince = 0;
  /** The attempt's budget left, and when its timer was last armed (null: paused). */
  #attemptBudget = { remaining: 0, armedAt: null as number | null };
  /** The attempt's last failed own startup, named by the wall timer when it ends the attempt. */
  #startupFailure: string | null = null;
  /** Whether the last failed #attach saw the owner's host lock released (the owner is gone). */
  #attachOwnerGone = false;
  /** Non-retryable startup refusal hit on the latest attempt: suppress automatic retries. */
  #terminalStartup = false;
  /** When full storage last refused the owner's start, until another outcome. */
  #storageFullAt: number | null = null;
  /** Starts refused in a row by full storage. */
  #fullStarts = 0;
  /** The last attempt ended with an `OlderTabsError`. */
  #olderTabs = false;
  /** Why this page cannot run the database in the place of older tabs. */
  #cannotHost = "";
  /** How often older tabs left for this page, and then its worker said that it cannot start. */
  #vainTakeovers = 0;
  /** Tries of its worker in a row that failed, beside older tabs, and when the next may be. */
  #loadTries = 0;
  #loadAt = 0;
  /** The next attempt without anyone asking (`#retryForLive`). */
  #liveRetryTimer: ReturnType<typeof setTimeout> | null = null;
  /** How long an owner started here serves, if full storage fails it (host.ts `serveForMs`). */
  readonly #pace = new RestartPace();
  /** The owner this page hosts ended this page's connection only (a snapshot import did). */
  #hostedReset = false;
  /** Page is frozen or hiding (`freeze` / `pagehide`): suppress auto-restart until resumed or new activity. */
  #suspended = false;
  /** Since such an event nobody looked whether the page still has its locks (`#checkLiveness`). */
  #left = false;
  /** Page is hidden (`visibilityState === "hidden"`): suppress auto-restart on idle `hidden` step-down. */
  #hidden = false;
  #suspendedPending = 0;
  #suspendedLive = 0;
  readonly #stateListeners = new Set<() => void>();
  #everConnected = false;
  #watch: { readonly gone: AbortSignal; stop(): void } | null = null;
  #watchIdle: ReturnType<typeof setTimeout> | null = null;
  #liveness: {
    lock: HeldLock | null;
    acquiring: Promise<boolean> | null;
    idleTimer: ReturnType<typeof setTimeout> | null;
  } = {
    lock: null,
    acquiring: null,
    idleTimer: null,
  };

  constructor(options: ConnectorOptions) {
    validateStoreName(options.database);
    this.#options = options;
    this.#openBroker = options.openBroker;
    this.#announcements =
      options.announcements === false ? null : openChannel(skewChannelName(options.database));
    if (this.#announcements !== null)
      this.#announcements.onmessage = (event: MessageEvent) => {
        void this.#announced(event.data as SkewSignal | null);
      };
    this.#closedWait = new Promise<never>((_, reject) => {
      this.#rejectClosed = reject;
    });
    this.#closedWait.catch(() => undefined);
    this.#client = options.client;
    // The lock `#updateLiveness` holds is the one the owner must watch.
    this.#client.livenessLock = clientLockName(options.database, options.client.clientId);
    this.#client.onDatabaseReplaced = () => {
      this.close();
    };
    this.#client.onRequestWhileFull = () => {
      if (this.#connecting === null && this.#fullRetryDue())
        void this.start().catch(() => undefined);
      return this.#connecting !== null;
    };
    this.#client.onConnectionReset = () => {
      this.#hostedReset = this.#hosting !== null;
      this.#ownerLeft("closing");
    };
    this.#client.onStepDown = (reason) => {
      this.#ownerLeft(reason);
    };
    this.#client.declines = (welcome) => this.#replaces(welcome);
    this.#client.onActivity = () => {
      this.#activity();
    };
    this.#client.ensureLiveness = () => this.#acquireLiveness();
  }

  get status(): ConnectorStatus {
    return this.#status;
  }

  /** Subscribes to connector status / unresponsiveness transitions; returns an unsubscribe function. */
  subscribeState(listener: () => void): () => void {
    this.#stateListeners.add(listener);
    return () => {
      this.#stateListeners.delete(listener);
    };
  }

  #notifyState(): void {
    for (const listener of [...this.#stateListeners]) {
      try {
        listener();
      } catch {
        // Isolate subscriber errors so one bad listener cannot disrupt the connector or others.
      }
    }
  }

  /** Whether this context runs the owner. */
  get hosting(): boolean {
    return this.#hosting !== null;
  }

  /** Connects (electing this context if needed). Idempotent while a connection attempt runs. */
  start(): Promise<void> {
    if (this.#connecting !== null) return this.#connecting;
    this.#suspended = false;
    this.#clearLiveRetryTimer();
    const attempt = ownedController();
    this.#attempt = attempt;
    this.#attemptWait = new Promise<never>((_, reject) => {
      attempt.signal.addEventListener("abort", () => reject(attemptFailure(attempt.signal)), {
        once: true,
      });
    });
    this.#attemptWait.catch(() => undefined);
    this.#attemptSince = performance.now();
    this.#attemptBudget = { remaining: this.#boundMs, armedAt: null };
    this.#startupFailure = null;
    this.#terminalStartup = this.#noByte = false;
    this.#resumeAttemptClock();
    const previousHosting = this.#hosting;
    this.#connecting = this.#connect()
      .catch((error: unknown) => {
        const starting = this.#starting;
        this.#starting = null;
        if (starting !== null) {
          if (starting.handle !== null && starting.lock !== null)
            this.#stepDown({ handle: starting.handle, lock: starting.lock }, "closing");
          else starting.lock?.release();
        }
        if (this.#hosting !== null && this.#hosting !== previousHosting) {
          const hosting = this.#hosting;
          this.#hosting = null;
          this.#hostingBrokerInstance = null;
          this.#stepDown(hosting, "closing");
        } else if (starting !== null && this.#hosting === null) {
          this.#hostingBrokerInstance = null;
        }
        if (this.#status === "connecting") {
          this.#storageFullAt = error instanceof StoreQuotaError ? performance.now() : null;
          this.#fullStarts = this.#storageFullAt === null ? 0 : this.#fullStarts + 1;
          const superseded =
            error instanceof SupersededError
              ? error
              : error instanceof DurableFormatError && error.writtenBy === "newer"
                ? new SupersededError("storedFormat", { cause: error })
                : this.#brokerNewer && error instanceof OwnerUnreachableError
                  ? new SupersededError("protocol", { cause: error })
                  : null;
          if (superseded !== null) {
            this.#superseded(superseded);
            return;
          }
          const terminal = isTerminalStartupError(error);
          this.#olderTabs = error instanceof OlderTabsError;
          if (terminal || error instanceof OlderTabsError || error instanceof WorkerLoadError) {
            const detail = new OwnerUnreachableError(error.message);
            const cause =
              error instanceof OlderTabsError
                ? new SupersededError("workerUnavailable", { cause: error })
                : error;
            this.#status = "unreachable";
            this.#terminalStartup = terminal;
            this.#disarmUnresponsive();
            this.#lastFailure = detail;
            this.#client.giveUp(error.message, cause);
            this.#retryForLive();
            this.#notifyState();
            this.#options.onUnreachable?.(detail);
            throw cause;
          }
          const failure =
            error instanceof OwnerUnreachableError
              ? error
              : new OwnerUnreachableError(
                  error instanceof Error ? error.message : "discovery or startup failed",
                );
          this.#status = "unreachable";
          this.#lastFailure = failure;
          if (!this.#suspended) this.#armUnresponsive();
          this.#retryForLive();
          this.#notifyState();
          this.#options.onUnreachable?.(failure);
          throw failure;
        }
        if (this.#status === "superseded") return;
        throw error;
      })
      .finally(() => {
        if (this.#attempt === attempt) this.#clearAttemptTimer();
        this.#attempt = null;
        this.#attemptWait = null;
        this.#connecting = null;
      });
    return this.#connecting;
  }

  /** Why the last connection attempt since the last connection failed, for the give-up. */
  #lastFailure: OwnerUnreachableError | null = null;

  #clearAttemptTimer(): void {
    if (this.#attemptTimer !== null) clearTimeout(this.#attemptTimer);
    this.#attemptTimer = null;
  }

  get #boundMs(): number {
    return this.#options.brokerBoundMs ?? BROKER_REQUEST_BOUND_MS;
  }

  /** How long this page's next own worker has to say its first word. */
  #firstWordMs(): number {
    return Math.max(this.#patienceMs, this.#boundMs);
  }

  /** A worker was silent for `ms`: the next one gets twice that. False: it had the longest time. */
  #doublePatience(ms: number): boolean {
    const longest = LONGEST_FIRST_WORD * this.#boundMs;
    this.#patienceMs = Math.max(this.#patienceMs, Math.min(2 * ms, longest));
    return ms < longest;
  }

  /** Runs the attempt's clock again with the budget it had left (discovery, lock waits). */
  #resumeAttemptClock(): void {
    const attempt = this.#attempt;
    if (attempt === null || attempt.signal.aborted) return;
    this.#clearAttemptTimer();
    const ms = this.#boundMs;
    this.#attemptBudget.armedAt = performance.now();
    const expire = () => {
      const failure = this.#startupFailure;
      attempt.abort(
        new OwnerUnreachableError(
          failure ??
            `no database owner was found or reached within ${String(ms)} ms; a tab with a ` +
              "different build of this app may hold the database",
        ),
      );
    };
    // A spent budget ends the attempt now: a 0 ms timer would be cleared by the next startup's
    // arm() when the next host-lock grant comes within microtasks (no broker).
    if (this.#attemptBudget.remaining <= 0) expire();
    else this.#attemptTimer = setTimeout(expire, this.#attemptBudget.remaining);
  }

  /**
   * This context starts its own owner: the wall clock pauses until the page has connected to it,
   * and meanwhile the owner must report progress at least every bound, and first within
   * `#firstWordMs`, or as long as its file still comes (`OwnerHandle.file`). Returns the progress
   * listener to give the handle, what rejects if it says no first word, and `failed`, which charges
   * a failed startup's whole time to the wall budget (a startup that fails the same way each time
   * must not be retried for minutes).
   */
  #awaitOwnStartup(started: () => OwnerHandle | null): {
    progressed: (phase: string) => void;
    readonly silent: Promise<never>;
    /** Charges the wall budget from `since` (default: the startup's start) until now. */
    failed: (since?: number) => void;
  } {
    const attempt = this.#attempt;
    const budget = this.#attemptBudget;
    const startedAt = performance.now();
    if (budget.armedAt !== null)
      budget.remaining = Math.max(0, budget.remaining - (performance.now() - budget.armedAt));
    budget.armedAt = null;
    const arm = (ms: number, expire: () => void) => {
      if (attempt === null || attempt.signal.aborted || this.#attempt !== attempt) return;
      this.#clearAttemptTimer();
      this.#attemptTimer = setTimeout(expire, ms);
    };
    // Handed to `fetch`, code outside the engine: a plain controller.
    const enough = new AbortController();
    const silent = new Promise<never>((_, reject) => {
      const ms = this.#firstWordMs();
      arm(ms, () => {
        void (async () => {
          // A browser may hold this request back until the worker has its file. That long wait comes
          // once in an attempt: a server that never answers must not have it for every worker.
          const bound = this.#boundMs;
          const firstMs = (LONGEST_FIRST_WORD + 1) * bound - ms;
          const there = this.#noByte
            ? false
            : await started()?.file?.(enough.signal, bound, firstMs);
          // A file that just came must still be read and run.
          if (there === true) await this.#nextRegistration(ms / 3);
          if (enough.signal.aborted) return;
          this.#noByte ||= there === null;
          this.#fileHangs = there !== true;
          reject(new SilentWorkerError(ms));
        })();
      });
    });
    silent.catch(() => undefined);
    return {
      silent,
      progressed: (last) => {
        enough.abort();
        const ms = this.#boundMs;
        if (budget.armedAt === null)
          arm(ms, () => {
            attempt?.abort(
              new OwnerUnreachableError(
                `this page's database owner made no startup progress within ${String(ms)} ms (last: ${last})`,
              ),
            );
          });
      },
      failed: (since = startedAt) => {
        enough.abort();
        budget.remaining = Math.max(0, budget.remaining - (performance.now() - since));
      },
    };
  }

  /**
   * The unresponsive deadline: armed once, at the first `unreachable` since the last connection;
   * retries in between do not restart it. When silence probing already proved the sole held owner
   * hung, elapsed silence (since its termination, if its page terminated it) is deducted so waiting requests do not stack another full grace period.
   * A connection clears it (`#attach`), and so does close. So do `freeze` and `pagehide`: the page is
   * away then, and counts anew once it is back.
   */
  #armUnresponsive(): void {
    if (this.#unresponsiveTimer !== null || this.#client.gaveUp) return;
    const ms = this.#unresponsiveMs();
    const elapsed =
      this.#deadOwnerSince === null ? 0 : Math.max(0, performance.now() - this.#deadOwnerSince);
    const wait = Math.max(0, ms - elapsed);
    this.#unresponsiveTimer = setTimeout(() => {
      this.#unresponsiveTimer = null;
      if (this.#status === "closed" || this.#status === "connected") return;
      // Keep why the last attempt failed (no broker, a stalled start): the caller needs it more
      // than the deadline.
      const last = this.#lastFailure;
      this.#client.giveUp(
        `no database owner was reachable for ${String(ms)} ms` +
          (last === null ? "" : `; the last attempt failed: ${last.detail}`),
        new OwnerUnresponsiveError(ms),
      );
      this.#retryForLive();
      this.#notifyState();
    }, wait);
  }

  #disarmUnresponsive(): void {
    this.#lastFailure = null;
    if (this.#unresponsiveTimer !== null) clearTimeout(this.#unresponsiveTimer);
    this.#unresponsiveTimer = null;
  }

  /** Whether full storage refused the last start, long enough ago to try another. */
  #fullRetryDue(): boolean {
    return (
      this.#status === "unreachable" &&
      this.#storageFullAt !== null &&
      performance.now() - this.#storageFullAt >= fullStorageTiming.restartMs
    );
  }

  /**
   * Connecting gave up while live queries wait for an owner: nobody sends anything, so a timer
   * tries again. Full storage that refused an owner's start doubles the wait with each refusal, up
   * to `restartMaxMs`. An owner that hung, or whose page was frozen, comes back without announcing
   * itself: it is asked again every `DEFAULT_UNRESPONSIVE_AFTER_MS`. Nor do older tabs say that
   * they close (`OlderTabsError`): that is asked also without a live query.
   */
  #retryForLive(): void {
    const fullAt = this.#storageFullAt;
    if (this.#status !== "unreachable" || !this.#client.gaveUp) return;
    if (this.#terminalStartup && fullAt === null) return;
    if (this.#client.liveCount === 0 && !this.#olderTabs) {
      this.#clearLiveRetryTimer();
      return;
    }
    if (this.#liveRetryTimer !== null) return;
    const { restartMs, restartMaxMs } = fullStorageTiming;
    const wait = this.#olderTabs
      ? loadTiming.olderTabsMs
      : fullAt === null
        ? DEFAULT_UNRESPONSIVE_AFTER_MS
        : fullAt +
          Math.min(restartMs * 2 ** (this.#fullStarts - 1), restartMaxMs) -
          performance.now();
    this.#liveRetryTimer = setTimeout(
      () => {
        this.#liveRetryTimer = null;
        if (this.#client.liveCount > 0 || this.#olderTabs) this.#retryIfUnreachable();
      },
      Math.max(0, wait),
    );
  }

  #clearLiveRetryTimer(): void {
    if (this.#liveRetryTimer !== null) clearTimeout(this.#liveRetryTimer);
    this.#liveRetryTimer = null;
  }

  /** Connects again if connecting gave up (`unreachable`): something says it may work now. */
  #retryIfUnreachable(): void {
    if (this.#status === "unreachable") void this.start().catch(() => undefined);
  }

  /** Relays a page lifecycle event to the owner this context hosts. */
  lifecycle(event: LifecycleEvent): void {
    if (event === "freeze" || event === "pagehide") {
      this.#suspended = this.#left = true;
      this.#suspendedPending = this.#client.pendingCount;
      this.#suspendedLive = this.#client.liveCount;
      this.#stopWatch();
      this.#clearLiveRetryTimer();
      this.#disarmUnresponsive();
      if (this.#silenceTimer !== null) {
        clearTimeout(this.#silenceTimer);
        this.#silenceTimer = null;
      }
      // A worker can already own storage while its ready message is still pending. Retire the
      // pending election synchronously, then let that worker release before terminating it.
      const starting = this.#starting;
      this.#starting = null;
      if (starting !== null || this.#loading)
        this.#attempt?.abort(new OwnerUnreachableError(`owner startup interrupted by ${event}`));
      let hosting: Hosting | null = this.#hosting;
      if (hosting === null && starting !== null) {
        const { handle, lock } = starting;
        if (handle !== null && lock !== null) hosting = { handle, lock };
      }
      this.#hosting = null;
      this.#hostingBrokerInstance = null;
      if (hosting !== null) this.#stepDown(hosting, event);
      else starting?.lock?.release();
      if (this.#status === "connected") {
        this.#status = "connecting";
        this.#notifyState();
      }
      return;
    }
    if (event === "hidden") {
      this.#hidden = true;
    } else {
      if (event === "visible") this.#hidden = false;
      const wasSuspended = this.#suspended;
      const { lock, acquiring } = this.#liveness;
      const check = this.#left && (lock !== null || acquiring !== null);
      this.#suspended = this.#left = false;
      const connect = () => {
        if (
          (wasSuspended || (event === "visible" && this.#connecting === null)) &&
          !this.#suspended &&
          this.#status !== "closed" &&
          this.#status !== "superseded" &&
          this.#status !== "connected" &&
          !this.#terminalStartup
        )
          void this.start().catch(() => undefined);
        else this.#retryForLive();
      };
      if (check)
        void this.#checkLiveness().then((lost) => (lost ? this.#connectAnew() : connect()));
      else connect();
    }
    const hosting = this.#hosting;
    if (hosting === null) return;
    hosting.handle.lifecycle(event);
  }

  /**
   * Stops a hosted owner: gracefully and bounded where the handle can (WebKit leaves IndexedDB
   * wedged for the browser session when a worker dies with transactions in flight), else at once.
   * The page's own host lock goes after.
   */
  #stepDown(hosting: Hosting, reason: StepDown["reason"]): void {
    const { id, handle, lock } = hosting;
    const stepping = handle.stepDown?.(reason, this.#status === "closed");
    if (stepping === undefined) {
      handle.terminate();
      lock.release();
      return;
    }
    // A worker that the browser ended answers nothing, but its lock is free.
    const { locks, database } = this.#options;
    const watch = id === undefined ? null : watchLock(locks, ownerAliveLockName(database, id));
    watch?.gone.addEventListener("abort", () => {
      setTimeout(() => {
        handle.terminate();
      }, LAST_WORD_MS);
    });
    this.#ends(
      stepping.finally(() => {
        watch?.stop();
        handle.terminate();
        lock.release();
      }),
    );
  }

  /**
   * The owner worker of this context is gone, maybe without a word: then nobody else says that it
   * stopped. One that let go of its locks itself says a moment later what it lost.
   */
  #endHosted(): void {
    const hosting = this.#hosting;
    if (hosting === null) return;
    this.#hosting = null;
    this.#hostingBrokerInstance = null;
    hosting.lock.release();
    const timer = setTimeout(() => {
      hosting.handle.terminate();
    }, LAST_WORD_MS);
    void hosting.handle.stopped.then(() => {
      clearTimeout(timer);
    });
  }

  /** An owner of this context ends, or has: `ending` rejects if it lost commits (`released`). */
  #ends(ending: Promise<void>): void {
    const before = this.#released;
    this.#released = ending.then(
      () => before,
      async (error: unknown) => (await before) ?? (error as Error),
    );
  }

  /**
   * After `close()`: resolves once the owner this context hosted has let go, with the error if
   * relaxed commits are lost or may be (`OwnerHandle.stepDown`), else null. An owner that ended
   * before counts until this context connects to another.
   */
  get released(): Promise<Error | null> {
    return this.#released;
  }
  #released: Promise<Error | null> = Promise.resolve(null);

  close(): void {
    if (this.#status === "closed") return;
    this.#status = "closed";
    this.#clearAttemptTimer();
    this.#clearLiveRetryTimer();
    this.#attempt?.abort(new ClientClosedError());
    this.#announcements?.close();
    if (this.#silenceTimer !== null) clearTimeout(this.#silenceTimer);
    this.#silenceTimer = null;
    this.#deadOwnerId = null;
    this.#deadOwnerSince = null;
    this.#disarmUnresponsive();
    const starting = this.#starting;
    this.#starting = null;
    if (starting !== null) {
      if (starting.handle !== null && starting.lock !== null)
        this.#stepDown({ handle: starting.handle, lock: starting.lock }, "closing");
      else starting.lock?.release();
    }
    this.#stopWatch();
    this.#releaseLiveness();
    // Settle every wait of startup and discovery: start() rejects with ClientClosedError.
    this.#rejectClosed(new ClientClosedError());
    for (const { fail } of this.#brokerReplies.values()) fail(new ClientClosedError());
    this.#brokerReplies.clear();
    for (const wake of this.#registered.splice(0)) wake();
    const hosting = this.#hosting;
    this.#hosting = null;
    this.#hostingBrokerInstance = null;
    this.#client.close();
    if (hosting !== null) this.#stepDown(hosting, "closing");
    this.#broker?.close();
    for (const port of this.#oldBrokers.splice(0)) port.onmessage = null;
    this.#notifyState();
    this.#stateListeners.clear();
  }

  // ---- connecting ----

  /** `promise`, or ClientClosedError as soon as `close()` runs. */
  #untilClosed<T>(promise: Promise<T>): Promise<T> {
    return Promise.race([
      promise,
      this.#closedWait,
      ...(this.#attemptWait === null ? [] : [this.#attemptWait]),
    ]);
  }

  #mayHost(): boolean {
    return this.#options.startOwner !== null && canHost(this.#options.context());
  }

  #throwIfClosed(): void {
    if (this.#status === "closed") throw new ClientClosedError();
    if (this.#attempt?.signal.aborted) throw attemptFailure(this.#attempt.signal);
  }

  async #connect(): Promise<void> {
    const retryMs = this.#options.retryMs ?? 1_000;
    let stale = 0;
    // Once: when this page's own owner supports deferred broker attachment (`reattachBroker`),
    // claim a free host lock and start the owner while the broker boots in parallel.
    let mayClaim =
      this.#openBroker !== null &&
      this.#broker === null &&
      !this.#everConnected &&
      supportsDeferredBroker(this.#options.startOwner);
    for (;;) {
      this.#throwIfClosed();
      if (this.#status === "superseded") return;
      if (this.#status !== "connecting") {
        this.#status = "connecting";
        this.#notifyState();
      }
      if (this.#hostedReset) {
        this.#hostedReset = false;
        // With a broker, asking it finds that owner again.
        if (this.#openBroker === null && (await this.#attachHosted())) return;
        continue;
      }
      if (mayClaim) {
        mayClaim = false;
        if (this.#mayHost()) {
          if (await this.#host(true)) return;
          this.#throwIfClosed();
        }
      }
      const registeredEpoch = this.#registeredEpoch;
      let answer: OwnerAnswer;
      try {
        answer = await this.#untilClosed(
          this.#openBroker === null ? this.#askOwner() : this.#ask(),
        );
      } catch (error) {
        this.#throwIfClosed();
        if (
          this.#openBroker === null ||
          !(this.#brokerNewer || error instanceof SilentBrokerError || sharedWorkerMissing(error))
        )
          throw error;
        this.#openBroker = null;
        continue;
      }
      if (answer.t === "unreachable") {
        this.#deadOwnerId = null;
        this.#deadOwnerSince = null;
        if (this.#registeredEpoch !== registeredEpoch) continue;
        if ((await this.#untilClosed(this.#holderStopped())) && this.#mayHost()) {
          if (await this.#host()) return;
          continue;
        }
        // Whoever has the host lock may let go of it: then there is nothing to wait for.
        const watch = watchHost(this.#options.locks, this.#options.database);
        let elsewhere: boolean;
        try {
          const owner = await this.#untilClosed(this.#settleSkew(watch.gone));
          if (this.#registeredEpoch !== registeredEpoch) continue;
          // Registered with another broker (a build whose broker script has another URL), or,
          // after a broker died without a word, about to register with this one.
          elsewhere = owner?.broker !== undefined && owner.broker !== this.#brokerInstance;
          await this.#untilClosed(
            this.#nextRegistration(
              Math.min(retryMs, elsewhere ? OTHER_BROKER_WAIT_MS : this.#idleHolderDue()),
              [watch.gone],
            ),
          );
        } finally {
          watch.stop();
        }
        if (this.#registeredEpoch !== registeredEpoch) continue;
        if (watch.gone.aborted) {
          // A broker that knows nothing of that says the same again.
          await this.#untilClosed(this.#nextRegistration(Math.min(10 * 2 ** stale++, retryMs)));
          continue;
        }
        if (!elsewhere) continue;
        answer = await this.#untilClosed(this.#askOwner());
        if (answer.t !== "port") continue;
      }
      if (answer.t === "port") {
        // The same live owner we are still connected to: resume, never a new generation,
        // which would end the old one and roll its transactions back.
        if (
          answer.ownerId === this.#client.ownerId &&
          this.#client.connected &&
          !this.#client.gaveUp &&
          !this.#fresh
        ) {
          leave(answer.port);
          this.#status = "connected";
          this.#disarmUnresponsive();
          // The next deadline counts from now, with the backoff the rounds have reached: a resume
          // is not an answer.
          this.#silence.roundAt = performance.now();
          this.#notifyState();
          this.#activity();
          return;
        }
        if (this.#hosting?.id !== answer.ownerId) this.#endHosted();
        const dead = this.#deadOwnerId !== null && answer.ownerId === this.#deadOwnerId;
        if (!dead) {
          this.#deadOwnerId = null;
          this.#deadOwnerSince = null;
        }
        const handshakeMs = dead
          ? Math.min(
              this.#options.handshakeTimeoutMs ?? HANDSHAKE_TIMEOUT_MS,
              DEAD_OWNER_HANDSHAKE_MS,
            )
          : undefined;
        if (await this.#attach(answer.port, handshakeMs, dead)) return;
        // Same hung owner still holds the host lock and ignored a fresh-port handshake probe past
        // the unresponsive budget: fail promptly instead of spinning 3 x 5 s handshakes.
        if (dead && !this.#attachOwnerGone && this.#deadOwnerUnresponsive())
          throw new OwnerUnreachableError("the database owner is not responding");
        continue;
      }
      // No live owner.
      this.#deadOwnerId = null;
      this.#deadOwnerSince = null;
      if (this.#registeredEpoch !== registeredEpoch) continue;
      if (!this.#mayHost()) {
        if (this.#openBroker === null)
          throw new OwnerUnreachableError("this context cannot host and has no broker");
        await this.#untilClosed(this.#nextRegistration(retryMs));
        continue;
      }
      if (this.#ownerMakesWay && !this.#asked)
        this.#yieldUntil = performance.now() + HANDOVER_YIELD_MS;
      this.#ownerMakesWay = false;
      const yields = this.#yieldUntil - performance.now();
      if (yields > 0 && (await this.#untilClosed(this.#successorLives()))) {
        await this.#untilClosed(this.#nextRegistration(Math.min(yields, HANDOVER_RETRY_MS)));
        continue;
      }
      if (await this.#host()) return;
    }
  }

  /**
   * Whether the client that asked the owner to leave still holds its liveness lock: the election is
   * left to it. Looked up, never waited for: that client needs the lock again.
   */
  async #successorLives(): Promise<boolean> {
    if (this.#successorId === null) return true;
    const name = clientLockName(this.#options.database, this.#successorId);
    const held = await ownLocks(this.#options.locks);
    return held?.some((lock) => lock.name === name) ?? true;
  }

  /**
   * How long to go without an owner before giving up. After a hung owner was terminated it is
   * twice as long: its locks come free without anyone doing more, but WebKit took more than 10 s to
   * free them in some runs.
   */
  #unresponsiveMs(): number {
    const ms = this.#options.unresponsiveAfterMs ?? DEFAULT_UNRESPONSIVE_AFTER_MS;
    const terminated =
      this.#deadOwnerId !== null && this.#terminatedOwner?.id === this.#deadOwnerId;
    return terminated ? 2 * ms : ms;
  }

  #deadOwnerUnresponsive(): boolean {
    if (this.#deadOwnerSince === null) return false;
    const ms = this.#unresponsiveMs();
    return performance.now() - this.#deadOwnerSince >= ms;
  }

  /** Connects the client on `port`; false when it must try again (skew handled). */
  async #attach(
    port: ProtocolPort,
    handshakeTimeoutMs?: number,
    abortOnRegistration = false,
  ): Promise<boolean> {
    // An owner may make way for this hello (`minAppVersion`), and the other tabs then wait for this
    // client only while it holds its liveness lock (`#successorLives`).
    if (this.#client.minAppVersion > 0 && !this.#client.waits) await this.#acquireLiveness();
    // Its end means that the owner died mid-handshake.
    const abandon = ownedController();
    const watch = watchHost(this.#options.locks, this.#options.database);
    let registeredWake = false;
    const onGone = () => {
      abandon.abort();
    };
    const onRegistered = () => {
      registeredWake = true;
      onGone();
    };
    ownedSignal(watch.gone).addEventListener("abort", onGone, { once: true });
    if (abortOnRegistration) this.#registered.push(onRegistered);
    const signal = this.#attempt?.signal;
    ownedOrNone(signal)?.addEventListener("abort", onGone, { once: true });
    if (signal?.aborted) onGone();
    const timer = setTimeout(
      onGone,
      handshakeTimeoutMs ?? this.#options.handshakeTimeoutMs ?? HANDSHAKE_TIMEOUT_MS,
    );
    const done = () => {
      clearTimeout(timer);
      ownedSignal(watch.gone).removeEventListener("abort", onGone);
      ownedOrNone(signal)?.removeEventListener("abort", onGone);
      if (abortOnRegistration) {
        this.#registered = this.#registered.filter((wake) => wake !== onRegistered);
      }
      watch.stop();
    };
    try {
      const welcome = this.#everConnected
        ? await this.#client.reconnect(port, abandon.signal)
        : await this.#client.connect(port, abandon.signal);
      done();
      this.#throwIfClosed();
      this.#everConnected = true;
      this.#asked = false;
      this.#ownerMakesWay = false;
      this.#yieldUntil = 0;
      this.#handoverSince = null;
      this.#ownFailures = 0;
      this.#unloadedSince = null;
      this.#ownStartAt = 0;
      this.#client.waits = true;
      this.#loadTries = this.#loadAt = this.#patienceMs = 0;
      this.#fileHangs = false;
      if (this.#hosting !== null) {
        this.#vainTakeovers = 0;
        this.#client.asksNobody = (welcome.engine ?? 0) < this.#client.engine;
      }
      this.#fresh = false;
      this.#deadOwnerId = null;
      this.#deadOwnerSince = null;
      this.#disarmUnresponsive();
      this.#storageFullAt = null;
      this.#fullStarts = 0;
      this.#silence = {
        rounds: 0,
        messageAt: this.#client.lastMessageAt,
        roundAt: 0,
        startedAt: 0,
        probeAt: null,
      };
      this.#status = "connected";
      this.#released = Promise.resolve(null);
      this.#notifyState();
      this.#activity();
      return true;
    } catch (error) {
      this.#attachOwnerGone = watch.gone.aborted || registeredWake;
      done();
      this.#throwIfClosed();
      // The owner died or never answered: start again (a successor is elected).
      if (error instanceof OwnerUnreachableError) return false;
      if (!(error instanceof ConnectionRefusedError)) throw error;
      if (error.reason === "version") {
        // Its own worker file is of another build (a stale cache, or a stale page).
        if (this.#hosting !== null) throw new SupersededError("workerUnavailable");
        if (compareProtocol(this.#client.protocol, error.ownerProtocol) === "clientNewer") {
          await this.#mayReplace();
          this.#supersedeOlderOwner();
          await this.#untilClosed(this.#nextRegistration(HANDOVER_RETRY_MS));
          return false;
        }
        this.#superseded(new SupersededError("protocol"));
        return true;
      }
      if (error.reason === "superseded") {
        if (this.#supersededBySuccessor()) return true;
        await this.#untilClosed(this.#nextRegistration(HANDOVER_RETRY_MS));
        return false;
      }
      if (error.reason === "olderTabs") {
        await this.#mayReplace();
        return false;
      }
      // steppingDown or staleGeneration: try again.
      await this.#untilClosed(this.#nextRegistration(10));
      return false;
    }
  }

  /** Throws if the older tabs, which this page would end, must stay for now. */
  async #mayReplace(): Promise<void> {
    if (this.#client.waits) {
      if (!(await this.#loads())) throw new OlderTabsError(this.#cannotHost);
      // They leave for it: if its start fails again, it must tell them again (`#startEnded`).
      this.#client.asksNobody = false;
    }
    this.#client.waits = false;
  }

  /**
   * Whether this page could run the database in the place of older tabs, as far as that shows
   * before they leave: its worker file loads. The worker is given no name of a database, so it
   * ends without touching one. A page whose own owner did not start tries again on the same schedule,
   * but if older tabs left for that one, only `VAIN_TAKEOVERS` times, or never if it would fail the
   * same way again: they would leave again and again for nothing.
   */
  async #loads(): Promise<boolean> {
    const { startOwner } = this.#options;
    if (startOwner === null || !this.#mayHost()) {
      this.#cannotHost = "this page may not run the database now";
      return false;
    }
    if (this.#vainTakeovers >= VAIN_TAKEOVERS || performance.now() < this.#loadAt) return false;
    for (let again = true; again;) {
      const { port1, port2 } = new MessageChannel();
      let handle: OwnerHandle | null = null;
      const own = this.#awaitOwnStartup(() => handle);
      let loaded = false;
      again = false;
      this.#loading = true;
      try {
        const ports = { clientPort: port2, brokerPort: null };
        const probe = { database: "", build: "", settings: {}, ...ports };
        handle = startOwner(probe, this.#fileHangs);
        handle.progress?.(own.progressed);
        await this.#untilClosed(Promise.race([handle.ready, own.silent]));
      } catch (error) {
        if (error instanceof SilentWorkerError) again = this.#doublePatience(this.#firstWordMs());
        else loaded = handle !== null && !(error instanceof WorkerLoadError);
      } finally {
        this.#loading = false;
        handle?.terminate();
        port1.close();
        own.failed(performance.now());
        this.#resumeAttemptClock();
      }
      this.#throwIfClosed();
      if (loaded) return true;
    }
    this.#loadLater("the file of this page's database worker does not load");
    return false;
  }

  #loadLater(why: string): void {
    const { olderTabsMs, longestMs } = loadTiming;
    this.#loadAt = performance.now() + Math.min(olderTabsMs * 2 ** this.#loadTries++, longestMs);
    this.#cannotHost = why;
  }

  /**
   * Connects again to the owner this page hosts, which still holds the host lock: waiting for that
   * lock would wait for it. False if it cannot be reached: then it is ended, so that `#host`
   * gets the lock.
   */
  async #attachHosted(): Promise<boolean> {
    const hosting = this.#hosting;
    if (hosting === null) return false;
    if (hosting.handle.attachClient !== undefined) {
      const channel = new MessageChannel();
      hosting.handle.attachClient(channel.port2);
      if (await this.#attach(channel.port1)) return true;
    }
    if (this.#hosting === hosting) {
      this.#hosting = null;
      this.#hostingBrokerInstance = null;
      this.#stepDown(hosting, "closing");
    }
    return false;
  }

  /** Waits for whoever has the host lock to end, or an owner to announce itself. */
  async #untilHostEnds(): Promise<void> {
    const watch = watchHost(this.#options.locks, this.#options.database);
    try {
      if ((await this.#untilClosed(this.#waitForHolder([watch.gone]))) && this.#openBroker === null)
        throw noBrokerError(this.#options.openBroker !== null);
    } finally {
      watch.stop();
    }
  }

  /**
   * Waits for one of `signals`, or an owner to announce itself; true: in vain. Without a broker as
   * long as an owner that steps down takes to let go, and before that as long as another page's
   * worker takes to start or to be given up, but not for a page that stopped.
   */
  async #waitForHolder(signals: readonly AbortSignal[]): Promise<boolean> {
    const attempt = this.#attempt?.signal;
    const registeredEpoch = this.#registeredEpoch;
    const retryMs = this.#options.retryMs ?? 1_000;
    const wait = this.#openBroker !== null ? retryMs : this.#noBrokerWaitMs();
    let until = performance.now() + wait;
    for (;;) {
      if ((await this.#holderStopped()) && this.#mayHost()) return false;
      if (this.#openBroker === null && this.#idleHolder?.starting) until = performance.now() + wait;
      const left = until - performance.now();
      if (left <= 0) return true;
      await this.#nextRegistration(Math.min(retryMs, left, this.#idleHolderDue()), signals);
      if (signals.some((signal) => signal.aborted) || attempt?.aborted === true) return false;
      if (this.#registeredEpoch !== registeredEpoch) return false;
    }
  }

  /**
   * Whether the page that has the host lock does nothing with it: for `stoppedHostTiming.ms` it has
   * started no owner worker. The page stopped (an open `alert()`) just as it was granted the lock,
   * so the next `#host` takes the lock from it. While its worker starts it has a lock for that
   * (`startLockName`), under a new name every second as long as the page runs: then this one waits,
   * and gives its own worker more time still, as it has the same network.
   */
  async #holderStopped(): Promise<boolean> {
    const name = hostLockName(this.#options.database);
    const held = (await ownLocks(this.#options.locks)) ?? [];
    const holder = held.find((lock) => lock.name === name)?.clientId;
    if (holder === undefined || held.some((lock) => lock.name?.startsWith(`${name}:`))) {
      this.#idleHolder = null;
      return false;
    }
    const start = startLockPrefix(this.#options.database);
    const starts = held.find(
      (lock) => lock.clientId === holder && lock.name?.startsWith(start) === true,
    )?.name;
    const id = `${holder} ${starts ?? ""}`;
    if (this.#idleHolder?.id !== id) {
      const now = performance.now();
      const { ms } = stoppedHostTiming;
      this.#idleHolder = { id, due: now + ms, starting: starts !== undefined };
      const longest = LONGEST_FIRST_WORD * this.#boundMs;
      // Not without end: after the page before gave up on its worker, the next one may be as slow.
      if (starts !== undefined && now - this.#attemptSince < 2 * longest) {
        this.#doublePatience(Number.parseInt(starts.slice(start.length)) || 0);
        if (this.#attemptBudget.armedAt !== null) {
          this.#attemptBudget.remaining = ms + this.#boundMs;
          this.#resumeAttemptClock();
        }
      }
    }
    this.#steals = performance.now() >= this.#idleHolder.due;
    return this.#steals;
  }

  /** In how many ms `#holderStopped` will say yes, if nothing changes: no use to wait longer. */
  #idleHolderDue(): number {
    if (this.#idleHolder === null || !this.#mayHost()) return Infinity;
    return Math.max(this.#idleHolder.due - performance.now(), 10);
  }

  /** Holds `startLockName`, and shows that this page runs, until the returned function is called. */
  #holdStartLock(ownerId: string): () => void {
    let release: () => void = () => undefined;
    let beat = 0;
    let ended = false;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const next = () => {
      const before = release;
      const over = new Promise<void>((resolve) => (release = resolve));
      // Set from the answer to a lock request: a browser lets a page that is hidden for minutes run
      // a timer that another timer set only once a minute, also those of `setInterval`.
      const answered = () => {
        before();
        if (!ended) timer = setTimeout(next, stoppedHostTiming.ms / 5);
      };
      const name = startLockName(this.#options.database, this.#firstWordMs(), ownerId, beat++);
      this.#options.locks
        .request(name, {}, () => {
          answered();
          return over;
        })
        .catch(answered);
    };
    next();
    return () => {
      ended = true;
      clearTimeout(timer);
      release();
    };
  }

  /** Takes the host lock if it is free, starts an owner and connects. False: someone else has it.
   * When `claim` is true (a page's first connection, before asking the broker), a taken or refused
   * lock falls straight through to the broker without waiting or throwing. */
  async #host(claim = false): Promise<boolean> {
    const database = this.#options.database;
    if (this.#status === "closed") return false;
    const pause = this.#ownStartAt - performance.now();
    if (pause > 0) {
      if (claim) return false;
      await this.#untilClosed(this.#nextRegistration(pause));
      return false;
    }
    const starting: Starting = { handle: null, lock: null };
    this.#starting = starting;
    let lock: HeldLock;
    try {
      const steal = !claim && this.#steals && (await this.#holderStopped());
      if (!claim) this.#steals = false;
      const request = webLocks(this.#options.locks).request(
        hostLockName(database),
        steal ? { steal } : { ifAvailable: true },
      );
      if (claim) {
        try {
          lock = await this.#untilClosed(request);
        } catch (error) {
          // Closed, out of time, or refused: release any grant that arrives later.
          void request.then(
            (late) => {
              late.release();
            },
            () => undefined,
          );
          throw error;
        }
      } else {
        lock = await request;
      }
    } catch (error) {
      if (this.#starting === starting) this.#starting = null;
      this.#throwIfClosed();
      if (claim) return false;
      if (error instanceof LockTakenError) {
        await this.#untilHostEnds();
        return false;
      }
      const detail = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
      throw new OwnerUnreachableError(`host lock request failed (${detail})`);
    }
    const signal = this.#attempt?.signal;
    const start = this.#options.startOwner;
    // Lost already: this page stopped as it was granted the lock, and another one has taken it.
    if (start === null || this.#starting !== starting || signal?.aborted || lock.lost.aborted) {
      lock.release();
      this.#throwIfClosed();
      return false;
    }
    starting.lock = lock;
    // The page may have been hidden while it claimed the lock (or `context()` may fail).
    if (claim) {
      try {
        if (!canHost(this.#options.context())) {
          this.#starting = null;
          lock.release();
          return false;
        }
      } catch (error) {
        this.#starting = null;
        lock.release();
        throw error;
      }
    }
    // Its owner would have had the lock.
    this.#endHosted();
    const channel = new MessageChannel();
    let handle: OwnerHandle;
    // From here until ready or failure, startup is bounded by its progress (`ConnectorStatus`).
    const own = this.#awaitOwnStartup(() => handle);
    let brokerPort: MessagePort | null = null;
    const ownerId = randomId();
    // Asked for in the same turn as the start, so no page can stop between the two.
    const startOver = this.#holdStartLock(ownerId);
    try {
      if (claim && this.#brokerInstance === null && this.#openBroker !== null) {
        // Start the SharedWorker broker on the page's own port in parallel with the owner worker
        // without handing the owner an unverified port: a silent or incompatible broker must not
        // make a healthy owner step down after 15 s. Once the broker announces a compatible
        // instance, `#brokerMessage` attaches a fresh port to the owner via `reattachBroker`.
        try {
          this.#brokerPort();
        } catch (error) {
          if (sharedWorkerMissing(error)) this.#openBroker = null;
          else throw error;
        }
      } else {
        try {
          brokerPort = this.#openBroker?.() ?? null;
        } catch (error) {
          if (sharedWorkerMissing(error)) {
            this.#openBroker = null;
            brokerPort = null;
          } else throw error;
        }
      }
      this.#pace.started();
      const init = {
        database,
        build: this.#options.build ?? "",
        clientPort: channel.port2,
        brokerPort,
        // The no-progress bound, so the worker reports progress well inside it (native-worker.ts).
        // The client's whole range: an owner given only `protocol` would speak that one version
        // and refuse (or supersede) an older tab whose range still overlaps this build's.
        settings: {
          ...this.#options.settings,
          protocol: this.#client.protocol,
          minProtocol: this.#client.minProtocol,
          appVersion: this.#client.appVersion,
          minAppVersion: this.#client.minAppVersion,
          ownerId,
          progressBoundMs: this.#boundMs,
          serveForMs: this.#pace.leastMs,
        },
      };
      handle = start(init, this.#fileHangs);
    } catch (error) {
      // Nothing started: the ports it would have taken are this context's to close.
      channel.port1.close();
      channel.port2.close();
      brokerPort?.close();
      startOver();
      this.#client.asksNobody = this.#client.waits = true;
      throw error; // start() releases the pending election and arms the waiting-SQL deadline.
    }
    starting.handle = handle;
    // Its owner takes the host lock from the page. If that has no lock of its own yet, another page
    // took it, because this one had stopped: the owner would wait for the storage in vain.
    let taken = false as boolean;
    lock.lost.addEventListener("abort", () => {
      void ownLocks(this.#options.locks).then((held) => {
        const own = ownerAliveLockName(database, ownerId);
        taken = held?.some(({ name }) => name === own) === false;
        if (taken && this.#starting === starting) handle.terminate();
      });
    });
    this.#hostingBrokerInstance = null;
    if (brokerPort !== null) {
      this.#hostingBrokerInstance = this.#brokerInstance;
    } else if (this.#brokerInstance !== null && this.#openBroker !== null) {
      this.#hostingBrokerInstance = this.#brokerInstance;
      this.#pushFreshOwnerBroker(handle);
    }
    // Only this startup's progress counts: a failed owner's late report must not renew the next.
    let watch = null as ReturnType<typeof watchLock> | null;
    handle.progress?.((phase) => {
      if (this.#starting !== starting) return;
      own.progressed(phase);
      if (phase === WORKER_STARTED || watch !== null) return;
      // It has its own lock by now. If that is free the worker ended, without a word if the browser
      // took it: then it is ended here too, so that `ready` fails.
      watch = watchLock(this.#options.locks, ownerAliveLockName(database, ownerId));
      watch.gone.addEventListener("abort", () => {
        setTimeout(() => {
          if (this.#starting === starting) handle.terminate();
        }, LAST_WORD_MS);
      });
    });
    handle.onReattachBroker?.((nextInstance) => {
      if (this.#status === "closed") return;
      if (this.#hosting?.handle !== handle && this.#starting?.handle !== handle) return;
      if (this.#hostingBrokerInstance === nextInstance) return;
      this.#hostingBrokerInstance = nextInstance;
      this.#pushFreshOwnerBroker(handle);
    });
    let readyAt: number;
    let id: string;
    try {
      // Raced with close(): an owner that never reports ready must not keep start() pending.
      id = await this.#untilClosed(Promise.race([handle.ready, own.silent]));
      readyAt = performance.now();
      // Ready: the clock stays paused while the page connects to it (#attach has its own
      // bounds: the handshake timeout and the host-lock watch).
      this.#clearAttemptTimer();
    } catch (error) {
      own.failed();
      if (error instanceof SilentWorkerError) handle.terminate();
      const failure =
        taken || this.#starting !== starting ? this.#startEnded() : this.#ownStartFailed(error);
      if (failure !== null) {
        this.#clearAttemptTimer();
        if (this.#starting === starting) {
          this.#starting = null;
          this.#hostingBrokerInstance = null;
          this.#stepDown({ handle, lock }, "closing");
        }
        channel.port1.close();
        this.#throwIfClosed();
        throw failure;
      }
      this.#startupFailure = `this page's database owner could not start: ${
        error instanceof Error ? error.message : String(error)
      }`;
      this.#resumeAttemptClock();
      // close()/lifecycle() already took responsibility for release if they retired this start.
      if (this.#starting === starting) {
        this.#starting = null;
        this.#hostingBrokerInstance = null;
        this.#stepDown({ handle, lock }, "closing");
      }
      channel.port1.close();
      this.#throwIfClosed();
      return false;
    } finally {
      startOver();
      watch?.stop();
    }
    // Closed while it started: `close()` already terminated it and released the lock.
    if (this.#starting !== starting) return false;
    this.#starting = null;
    this.#hosting = { id, handle, lock };
    void handle.stopped.then((reason) => {
      this.#ends(handle.stepDown?.(reason) ?? Promise.resolve());
      if (this.#hosting?.handle !== handle) return;
      this.#hosting = null;
      this.#hostingBrokerInstance = null;
      lock.release();
      this.#ownerLeft(reason);
    });
    const attached = await this.#attach(channel.port1);
    if (!attached) {
      // Ready, then gone before this page connected (a worker that dies on the first hello): the
      // startup failed, and its whole time counts against the wall budget. A live owner that
      // missed a handshake (timeout, steppingDown, staleGeneration) is charged its handshake's
      // time only, as a failed hello in discovery is: the broker may hand this page the same
      // owner, and an owner that is silent and then dies each time still ends at the bound.
      if (this.#attachOwnerGone) {
        own.failed();
        const why = "this page's database owner stopped before this page connected to it";
        this.#ownStartFailed(new WorkerEndedError(why));
        this.#startupFailure = why;
      } else own.failed(readyAt);
      this.#resumeAttemptClock();
    }
    return attached;
  }

  /**
   * A start of this page's own owner is over without one. If the page itself ended it (it froze, or
   * another page has the host lock), that says nothing about its worker.
   */
  #startEnded(): null {
    if (this.#asked && !this.#client.asksNobody)
      this.#announcements?.postMessage({ t: "cannotHost" } satisfies SkewSignal);
    this.#client.waits = true;
    return null;
  }

  /**
   * This page's own owner did not start. Returns the error that ends the attempt, or null to try
   * again: after a pause that doubles, so another tab can host meanwhile. A page that asked an
   * older owner to leave lets that one have the database back. A worker file that does not load is
   * tried for `loadTiming.triesMs` if the page had an owner before: then it is superseded, as only
   * a reload gets it a file that is there. Offline that is not known, so its calls fail instead.
   * A silent worker is tried again at once, with more time.
   */
  #ownStartFailed(error: unknown): Error | null {
    this.#startEnded();
    this.#client.asksNobody = true;
    if (error instanceof SilentWorkerError) {
      this.#attemptBudget.remaining = this.#boundMs;
      return this.#doublePatience(this.#firstWordMs()) ? null : error;
    }
    if (
      this.#asked &&
      !(
        error instanceof WorkerEndedError ||
        error instanceof WorkerLoadError ||
        error instanceof OwnerUnreachableError ||
        error instanceof StoreQuotaError
      )
    )
      // The older owner may still hold what this one asked for.
      this.#vainTakeovers =
        isTerminalStartupError(error) && !(error instanceof StoreLockedError)
          ? VAIN_TAKEOVERS
          : this.#vainTakeovers + 1;
    const unloaded = error instanceof WorkerLoadError;
    if (!unloaded)
      this.#loadLater(
        `this page's own database worker did not start (${error instanceof Error ? error.message : String(error)})`,
      );
    if (isTerminalStartupError(error)) return error;
    const pause = Math.min((unloaded ? 500 : 50) * 2 ** this.#ownFailures++, MAX_START_PAUSE_MS);
    this.#ownStartAt =
      performance.now() + (unloaded && this.#asked ? HANDOVER_YIELD_MS + pause : pause);
    if (!unloaded) return null;
    if (!this.#everConnected && !this.#asked) return this.#ownFailures < LOAD_TRIES ? null : error;
    this.#unloadedSince ??= performance.now();
    if (performance.now() - this.#unloadedSince < loadTiming.triesMs) {
      this.#attemptBudget.remaining = this.#boundMs + pause;
      return null;
    }
    this.#unloadedSince = null;
    if (typeof navigator !== "undefined" && "onLine" in navigator && !navigator.onLine)
      return error;
    return new SupersededError("workerUnavailable", { cause: error });
  }

  // ---- without a shared broker ----

  /** An owner that was silent already has as little time to answer as beside a broker. */
  #noBrokerWaitMs(): number {
    const dead = this.#deadOwnerId;
    return dead !== null && dead !== this.#terminatedOwner?.id
      ? DEAD_OWNER_HANDSHAKE_MS
      : (this.#options.noBrokerHostWaitMs ?? NO_BROKER_HOST_WAIT_MS);
  }

  /**
   * Asks the owner itself for a connection, on the database's channel (election.ts "Without a
   * shared broker"). `noOwner` when nobody holds the host lock, or an owner registered meanwhile
   * (the caller asks again). A holder that does not answer: `OwnerUnreachableError` without a
   * broker, `noOwner` with one.
   */
  async #askOwner(): Promise<OwnerAnswer> {
    const { database, locks } = this.#options;
    if (this.#announcements === null || (await this.#hostHolder()) === null)
      return { t: "noOwner" };
    const signal = this.#attempt?.signal;
    const link = `${skewChannelName(database)}:${randomId()}`;
    const channel = signal?.aborted === true ? null : openChannel(link);
    if (channel === null) return { t: "noOwner" };
    const port = new ChannelPort(channel);
    const watch = watchHost(locks, database);
    const answered = ownedController();
    let answer = null as LinkAnswer | null;
    port.onmessage = (event: MessageEvent) => {
      answer = event.data as LinkAnswer | null;
      if (answer?.t === "linked" || answer?.t === "versionMismatch") answered.abort();
    };
    this.#announcements.postMessage({
      t: "connect",
      v: BROKER_PROTOCOL,
      link,
    } satisfies SkewSignal);
    const silent = await this.#waitForHolder([watch.gone, answered.signal]);
    watch.stop();
    // An owner that opened its end meanwhile ends the connection.
    if (answer?.t !== "linked") leave(port);
    if (answer?.t === "linked") return { t: "port", port, ownerId: answer.ownerId };
    if (answer?.t === "versionMismatch") {
      this.#brokerNewer = answer.supportedMin > BROKER_PROTOCOL;
      throw new OwnerUnreachableError(
        brokerMismatchReason(answer.supportedMin, answer.supportedMax) ??
          "the owner refused this build's connection request",
      );
    }
    if (silent && this.#openBroker === null) throw noBrokerError(this.#options.openBroker !== null);
    return { t: "noOwner" };
  }

  // ---- broker ----

  #brokerPort(): MessagePort {
    return this.#broker ?? this.#freshBrokerPort();
  }

  /** Opens a new broker port and makes it the current one; the old one stays open until idle. */
  #freshBrokerPort(): MessagePort {
    const open = this.#openBroker;
    if (open === null) throw new OwnerUnreachableError("no broker");
    const port = open();
    port.onmessage = (event: MessageEvent) => {
      this.#brokerMessage(port, event.data as BrokerMessage);
    };
    if (this.#broker !== null) this.#oldBrokers.push(this.#broker);
    this.#broker = port;
    return port;
  }

  #pushFreshOwnerBroker(handle: OwnerHandle): void {
    if (handle.reattachBroker === undefined) return;
    const open = this.#openBroker;
    if (open === null) return;
    let fresh: MessagePort;
    try {
      fresh = open();
    } catch {
      return;
    }
    try {
      handle.reattachBroker(fresh);
    } catch {
      fresh.close();
    }
  }

  #brokerMessage(port: MessagePort, message: BrokerMessage): void {
    if (this.#status === "closed") return;
    if (message.t === "versionMismatch") {
      this.#brokerNewer ||= message.supportedMin > BROKER_PROTOCOL;
      this.#brokerIncompatible(
        brokerMismatchReason(message.supportedMin, message.supportedMax) ??
          `the broker refused this build's broker protocol ${String(BROKER_PROTOCOL)}`,
        port,
        typeof message.nonce === "number" ? message.nonce : null,
      );
      return;
    }
    if (message.t === "instance") {
      const reason = brokerMismatchReason(
        message.supportedMin ?? message.v ?? BROKER_PROTOCOL,
        message.v ?? BROKER_PROTOCOL,
      );
      if (reason !== null) {
        this.#brokerNewer ||= (message.supportedMin ?? message.v ?? 0) > BROKER_PROTOCOL;
        this.#brokerIncompatible(reason, port, null);
        return;
      }
      const previous = this.#brokerInstance;
      this.#brokerInstance = message.instance;
      // Only slow, not silent (`SilentBrokerError`): from now on it is used after all.
      const late = this.#openBroker === null;
      this.#openBroker ??= this.#options.openBroker;
      // In WebKit 26.6, when the SharedWorker's creator tab closes and the broker is replaced
      // under existing ports, a surviving tab's reattached port can deliver this `instance`
      // announcement yet silently drop subsequent outbound `postMessage` calls. Rotate to a fresh
      // broker port immediately on replacement so unanswered asks do not stall 3 s waiting for
      // attempt 3, and never call `.close()` on the retired reattached port (see `#ask` finish).
      const replaced = previous !== null && previous !== message.instance && port === this.#broker;
      let resendPort = port;
      if (replaced) {
        try {
          resendPort = this.#freshBrokerPort();
        } catch {
          resendPort = port;
        }
        // Detach retired ports immediately when idle (no asks in flight), without calling `.close()`.
        if (this.#brokerReplies.size === 0) {
          for (const old of this.#oldBrokers.splice(0)) old.onmessage = null;
        }
      }
      // Every request still unanswered goes again to the instance that announced itself here: a
      // port opened while a broker was being replaced may have had its request dropped, and
      // its first announcement is the new instance's, so no id change would show it. The
      // broker answers a request id once, so the repeat costs one message.
      for (const pending of this.#brokerReplies.values()) pending.resend(resendPort);
      const ownerHandle = this.#hosting?.handle ?? this.#starting?.handle ?? null;
      const attachUnregistered =
        ownerHandle !== null && this.#hostingBrokerInstance !== message.instance;
      if (previous === message.instance || (previous === null && !late && !attachUnregistered))
        return;
      // Also refresh the hosted (or starting) owner worker's broker port on replacement, or attach
      // it once a first-connection claim's broker announces its instance.
      if (ownerHandle !== null && this.#hostingBrokerInstance !== message.instance) {
        this.#hostingBrokerInstance = message.instance;
        this.#pushFreshOwnerBroker(ownerHandle);
      }
      // A replaced broker also lost every registration and everyone waiting for one.
      this.#wakeRegistered();
      this.#retryIfUnreachable();
      return;
    }
    if (message.t === "registered") {
      if (message.db !== this.#options.database) return;
      this.#wakeRegistered();
      this.#retryIfUnreachable();
      return;
    }
    if ("nonce" in message) {
      const pending = this.#brokerReplies.get(message.nonce);
      if (pending !== undefined) {
        pending.reply(message);
        return;
      }
      // A second answer to a request already answered: its connection is not wanted.
      if (message.t === "port") {
        leave(message.port);
      }
    }
  }

  /**
   * The broker on `port` cannot serve this build (another build's broker script still runs the
   * SharedWorker): the request `nonce` (or, when null, every unanswered request) fails now with
   * `OwnerUnreachableError` instead of waiting out `BROKER_REQUEST_BOUND_MS`. The port is retired
   * so this context does not keep that broker alive: the next request opens a fresh one, which
   * reaches a compatible broker once the other build's tabs are gone, or fails as fast again.
   */
  #brokerIncompatible(reason: string, port: MessagePort, nonce: number | null): void {
    const error = new OwnerUnreachableError(reason);
    if (port === this.#broker) {
      this.#broker = null;
      this.#oldBrokers.push(port);
    }
    if (nonce !== null) this.#brokerReplies.get(nonce)?.fail(error);
    else for (const pending of [...this.#brokerReplies.values()]) pending.fail(error);
    // Nothing left to answer on retired ports (detach without `.close()`, WebKit 26.6 quirk).
    if (this.#brokerReplies.size === 0)
      for (const old of this.#oldBrokers.splice(0)) old.onmessage = null;
  }

  /**
   * Asks the broker for the owner. Bounded: each attempt waits `brokerTimeoutMs`, doubling; the
   * first retry goes on the same port, later ones on fresh ports; past `brokerBoundMs` it fails
   * with `OwnerUnreachableError`. Every attempt carries the same request id, so the broker
   * answers it once. Every timer ends with the request (answer, failure, `close()`).
   */
  #ask(): Promise<OwnerAnswer> {
    const nonce = ++this.#nonce;
    const timeoutMs = this.#options.brokerTimeoutMs ?? BROKER_REQUEST_TIMEOUT_MS;
    const boundMs = this.#boundMs;
    const request = {
      t: "connect",
      v: BROKER_PROTOCOL,
      db: this.#options.database,
      clientId: this.#client.clientId,
      nonce,
    } satisfies BrokerMessage;
    return new Promise((resolve, reject) => {
      let attempt = 0;
      // When the next attempt is due, from the first one: the schedule, not the clock, decides
      // how many attempts there are (a timer may fire a millisecond early or late).
      let plannedAt = 0;
      let timer: ReturnType<typeof setTimeout> | null = null;
      const signal = this.#attempt?.signal;
      const onAbort = () => {
        finish();
        reject(attemptFailure(signal));
      };
      const finish = () => {
        ownedOrNone(signal)?.removeEventListener("abort", onAbort);
        if (timer !== null) clearTimeout(timer);
        timer = null;
        this.#brokerReplies.delete(nonce);
        // Old ports may still carry an answer only while some request is unanswered.
        // Detach without calling `old.close()`: in WebKit 26.6, closing a retired SharedWorker
        // port while the same page holds a newer SharedWorker port corrupts WebKit's SharedWorker
        // client state and freezes the page's main thread on the next SharedWorker replacement.
        if (this.#brokerReplies.size === 0)
          for (const old of this.#oldBrokers.splice(0)) old.onmessage = null;
      };
      const attemptNow = () => {
        timer = null;
        if (this.#status === "closed") {
          finish();
          reject(new ClientClosedError());
          return;
        }
        if (attempt >= SILENT_BROKER_TRIES && this.#brokerInstance === null) {
          finish();
          reject(new SilentBrokerError("the broker never answered"));
          return;
        }
        if (attempt > 0 && plannedAt >= boundMs) {
          finish();
          reject(
            new OwnerUnreachableError(
              `the broker did not answer within ${String(boundMs)} ms (${String(attempt)} attempts)`,
            ),
          );
          return;
        }
        attempt++;
        let port: MessagePort;
        try {
          port = attempt <= 2 ? this.#brokerPort() : this.#freshBrokerPort();
        } catch (error) {
          finish();
          reject(error instanceof Error ? error : new Error(String(error)));
          return;
        }
        port.postMessage(request);
        const wait = Math.min(timeoutMs * 2 ** (attempt - 1), boundMs - plannedAt);
        plannedAt += wait;
        timer = setTimeout(attemptNow, Math.max(0, wait));
      };
      this.#brokerReplies.set(nonce, {
        reply: (message) => {
          finish();
          if (message.t === "port")
            resolve({ t: "port", port: message.port, ownerId: message.ownerId });
          else if (message.t === "unreachable") resolve({ t: "unreachable" });
          else resolve({ t: "noOwner" });
        },
        fail: (error) => {
          finish();
          reject(error);
        },
        resend: (port) => {
          port.postMessage(request);
        },
      });
      ownedOrNone(signal)?.addEventListener("abort", onAbort, { once: true });
      if (signal?.aborted) onAbort();
      else attemptNow();
    });
  }

  #wakeRegistered(): void {
    this.#registeredEpoch++;
    for (const wake of this.#registered.splice(0)) wake();
  }

  /**
   * Resolves on the next owner registration, after `ms`, or when one of `until` aborts. `ended`
   * runs in the same task, so that `close()` leaves nothing open.
   */
  #nextRegistration(
    ms: number,
    until: readonly AbortSignal[] = [],
    ended?: () => void,
  ): Promise<void> {
    return new Promise((resolve) => {
      // close() aborts the attempt: no timer of it may stay.
      const attempt = this.#attempt?.signal;
      const signals = attempt === undefined ? until : [attempt, ...until];
      const done = () => {
        clearTimeout(timer);
        for (const signal of signals) ownedSignal(signal).removeEventListener("abort", done);
        this.#registered = this.#registered.filter((wake) => wake !== done);
        ended?.();
        resolve();
      };
      const timer = setTimeout(done, ms);
      this.#registered.push(done);
      for (const signal of signals)
        ownedSignal(signal).addEventListener("abort", done, { once: true });
      if (signals.some((signal) => signal.aborted)) done();
    });
  }

  // ---- skew ----

  /** Whether to ask the owner that sent `welcome` to step aside, and not to use it. Asks it. */
  #replaces(welcome: Welcome): boolean {
    if (
      (welcome.engine ?? 0) >= this.#client.engine ||
      welcome.ownerId === this.#askedToLeave ||
      this.#announcements === null ||
      this.#hosting !== null ||
      this.#client.asksNobody ||
      !this.#mayHost()
    )
      return false;
    this.#askedToLeave = welcome.ownerId;
    this.#supersedeOlderOwner();
    return true;
  }

  #supersedeOlderOwner(): void {
    this.#asked = true;
    this.#renewAttemptClock();
    // The others wait for this client only while it holds its liveness lock (`#successorLives`).
    void this.#acquireLiveness().then(() => {
      if (this.#status === "closed" || this.#status === "superseded") return;
      const channel = openChannel(skewChannelName(this.#options.database));
      if (channel === null) return;
      channel.postMessage({
        t: "supersede",
        protocol: this.#client.protocol,
        minProtocol: this.#client.minProtocol,
        engine: this.#client.engine,
        clientId: this.#client.clientId,
      } satisfies SkewSignal);
      channel.close();
    });
  }

  /**
   * The owner makes way for a newer build, or this client is of a version of the app that is too
   * old for it: then it is superseded, and the result is true. Else it waits for the next owner,
   * and leaves the election to whoever asked. That one may turn out not to run, so also a client
   * that is too old for it waits: until the next owner refuses it.
   */
  #supersededBySuccessor(): boolean {
    const { successor } = this.#client;
    const leastApp = successor?.minAppVersion ?? 0;
    if (successor?.clientId === undefined && this.#client.appVersion < leastApp) {
      this.#superseded(new SupersededError("appVersion"));
      return true;
    }
    this.#makesWayFor(successor?.clientId);
    this.#renewAttemptClock();
    return false;
  }

  #makesWayFor(clientId: unknown): void {
    if (clientId === this.#client.clientId) this.#asked = true;
    this.#ownerMakesWay = true;
    this.#successorId = typeof clientId === "string" ? clientId : null;
  }

  /**
   * The owner that makes way answers, so this attempt goes on for as long as what it finishes may
   * take: a full budget again, until `HANDOVER_BOUND_MS` after the first answer.
   */
  #renewAttemptClock(): void {
    this.#handoverSince ??= performance.now();
    if (performance.now() - this.#handoverSince > HANDOVER_BOUND_MS) return;
    if (this.#attemptBudget.armedAt === null) return;
    this.#attemptBudget.remaining = this.#boundMs;
    this.#resumeAttemptClock();
  }

  /**
   * Asks who owns: an owner this client can talk to, or null. Supersedes an older owner, or is
   * superseded by a newer one. Nobody owns once `gone` aborts.
   */
  async #settleSkew(gone: AbortSignal): Promise<OwnerSignal | null> {
    this.#throwIfClosed();
    const signal = this.#attempt?.signal;
    if (signal === undefined || gone.aborted) return null;
    const channel = openChannel(skewChannelName(this.#options.database));
    if (channel === null) return null;
    const answered = ownedController();
    let owner = null as OwnerSignal | null;
    channel.onmessage = ({ data }: MessageEvent<SkewSignal | null>) => {
      if (owner !== null || data?.t !== "owner") return;
      owner = data;
      answered.abort();
    };
    channel.postMessage({
      t: "whoOwns",
      protocol: this.#client.protocol,
      broker: this.#brokerInstance,
    } satisfies SkewSignal);
    await this.#nextRegistration(200, [gone, answered.signal], () => {
      channel.close();
    });
    if (owner === null || signal.aborted || this.#status === "closed") return null;
    // Overlapping ranges can talk (the handshake negotiates): only a disjoint owner is skew.
    const relation = compareProtocolRanges(
      { min: this.#client.minProtocol, max: this.#client.protocol },
      { min: owner.minProtocol ?? owner.protocol, max: owner.protocol },
    );
    if (relation === "compatible") return owner;
    if (relation === "clientNewer") {
      await this.#mayReplace();
      this.#supersedeOlderOwner();
    } else this.#superseded(new SupersededError("protocol"));
    return null;
  }

  #superseded(error: SupersededError): void {
    if (this.#status === "superseded") return;
    this.#status = "superseded";
    // Word of the next owner can come before the old one's: the attempt it began would connect.
    this.#attempt?.abort(error);
    this.#stopWatch();
    if (this.#silenceTimer !== null) clearTimeout(this.#silenceTimer);
    this.#silenceTimer = null;
    this.#disarmUnresponsive();
    // A reload prompt is not completion of queued SQL. Preserve sent/never-sent effects even
    // when no compatible connection can ever be made by this client version.
    this.#client.markSuperseded(error, this.#options.reloads?.(error) === true);
    this.#notifyState();
    this.#options.onSuperseded?.();
  }

  // ---- losing the owner ----

  #ownerLeft(reason: StepDown["reason"]): void {
    if (this.#status === "closed" || this.#status === "superseded") return;
    if (reason === "superseded" && this.#supersededBySuccessor()) return;
    this.#stopWatch();
    if (this.#silenceTimer !== null) {
      clearTimeout(this.#silenceTimer);
      this.#silenceTimer = null;
    }
    this.#status = "connecting";
    this.#notifyState();
    if (this.#suspended) return;
    if (
      reason === "hidden" &&
      this.#hidden &&
      this.#client.pendingCount === 0 &&
      this.#client.liveCount === 0 &&
      !this.#client.hasPins
    )
      return;
    void this.start().catch(() => undefined);
  }

  #activity(): void {
    const pending = this.#client.pendingCount;
    const live = this.#client.liveCount;
    if (this.#suspended) {
      if (pending < this.#suspendedPending) this.#suspendedPending = pending;
      if (live < this.#suspendedLive) this.#suspendedLive = live;
      if (pending > this.#suspendedPending || live > this.#suspendedLive) {
        this.#suspended = false;
        if (
          this.#status !== "closed" &&
          this.#status !== "superseded" &&
          this.#status !== "connected" &&
          !this.#terminalStartup
        )
          void this.start().catch(() => undefined);
      } else {
        this.#updateWatch();
        this.#updateLiveness();
        this.#updateSilence();
        return;
      }
    } else if (
      this.#hidden &&
      this.#status === "connecting" &&
      this.#connecting === null &&
      !this.#terminalStartup &&
      (pending > 0 || live > 0)
    ) {
      void this.start().catch(() => undefined);
    }
    // A new request while connecting had given up: try again (bounded, as always), except after a
    // non-retryable terminal startup refusal where respawning on every request would thrash.
    // Full storage is the exception (`isTerminalStartupError`): a request then asks for itself
    // (`onRequestWhileFull`), live queries have a timer.
    if (!this.#terminalStartup) this.#retryIfUnreachable();
    else this.#retryForLive();
    this.#updateWatch();
    this.#updateLiveness();
    this.#updateSilence();
  }

  /**
   * The page hosting owner `id` terminated it as hung. Only the give-up is affected: it counts
   * from now, once per owner, so a repeated or forged signal cannot keep a client waiting, and no
   * connection is dropped on its word.
   */
  #ownerTerminated(id: string): void {
    if (this.#terminatedOwner?.id === id) return;
    const at = performance.now();
    this.#terminatedOwner = { id, at };
    if (this.#deadOwnerId === id) this.#deadOwnerSince = at;
  }

  /**
   * An owner announced itself (host.ts). A hint, never proof: only an epoch above our owner's
   * counts, and then only once the host lock confirms our owner no longer holds it. A stale,
   * repeated or forged announcement leaves a live connection, and its transactions,
   * alone.
   */
  async #announced(signal: SkewSignal | null): Promise<void> {
    if (signal === null) return;
    if (signal.t === "makesWay") this.#makesWayFor(signal.clientId);
    if (signal.t === "terminated") this.#ownerTerminated(signal.ownerId);
    if (signal.t === "cannotHost") {
      this.#ownerMakesWay = false;
      this.#yieldUntil = 0;
      this.#wakeRegistered();
    }
    // A context that waits for an owner may have no broker, or another one than the owner's: then
    // nothing but this tells it. An answer to `whoOwns` is no news: waking for it would ask again.
    if (signal.t === "owner" && signal.answer !== true) this.#wakeRegistered();
    if (signal.t === "owner" || signal.t === "terminated") this.#retryIfUnreachable();
    if (signal.t !== "owner" || !this.#isConnected()) return;
    const current = this.#client.ownerId;
    if (current === null || signal.ownerId === current) return;
    if ((signal.epoch ?? 0) <= this.#client.ownerEpoch) return;
    const generation = this.#client.generation;
    const owner = this.#client.ownerLockHolder;
    const holder = await this.#hostHolder();
    if (!this.#isConnected() || this.#client.generation !== generation) return;
    // Our owner still holds the host lock: the announcement is stale or forged.
    if (owner !== null && owner !== "" && holder === owner) return;
    this.#ownerLeft("closing");
  }

  /**
   * The backstop for an announcement missed or never sent, or a connection that ended without a
   * word: while requests are in flight, a silence past the deadline sends a `ping`; an unanswered
   * one asks who holds the host lock. See "Losing the owner" for the outcomes and the backoff.
   */
  #updateSilence(): void {
    const needs =
      this.#status === "connected" && (this.#client.pendingCount > 0 || this.#client.liveCount > 0);
    if (!needs) {
      if (this.#silenceTimer !== null) clearTimeout(this.#silenceTimer);
      this.#silenceTimer = null;
      this.#silence.probeAt = null;
      if (this.#client.pendingCount === 0 && this.#client.liveCount === 0)
        this.#silence.startedAt = 0;
      return;
    }
    if (this.#silence.startedAt === 0) this.#silence.startedAt = performance.now();
    if (this.#silenceTimer === null) this.#armSilence(this.#silenceDueAt() - performance.now());
  }

  #silenceDeadlineMs(): number {
    return this.#options.silenceDeadlineMs ?? SILENCE_DEADLINE_MS;
  }

  /**
   * The deadline, doubled per unanswered probe (× 1, 2, 4, capped at `MAX_SILENCE_BACKOFF_MS` or
   * the configured deadline if larger), from the later baseline.
   */
  #silenceDueAt(): number {
    const { rounds, roundAt } = this.#silence;
    const from = Math.max(this.#client.lastHeardAt, roundAt);
    const base = this.#silenceDeadlineMs();
    const cap = Math.max(base, MAX_SILENCE_BACKOFF_MS);
    return from + Math.min(base * 2 ** Math.min(rounds, 2), cap);
  }

  #armSilence(wait: number): void {
    this.#silenceTimer = setTimeout(
      () => {
        void this.#checkSilence();
      },
      Math.max(0, wait),
    );
  }

  async #checkSilence(): Promise<void> {
    this.#silenceTimer = null;
    if (
      this.#status !== "connected" ||
      (this.#client.pendingCount === 0 && this.#client.liveCount === 0)
    ) {
      this.#silence.probeAt = null;
      return;
    }
    // The owner spoke since the count started (a probe answered included): start again.
    if (this.#client.lastMessageAt !== this.#silence.messageAt) {
      this.#silence = {
        rounds: 0,
        messageAt: this.#client.lastMessageAt,
        roundAt: 0,
        startedAt: this.#client.lastHeardAt,
        probeAt: null,
      };
    }
    const state = this.#silence;
    const now = performance.now();
    if (state.probeAt === null) {
      const due = this.#silenceDueAt();
      if (now < due) {
        this.#armSilence(due - now);
        return;
      }
      // Silent past the deadline: is the connection still there?
      state.probeAt = now;
      this.#client.ping();
      this.#armSilence(Math.min(this.#silenceDeadlineMs(), ALIVE_INTERVAL_MS));
      return;
    }
    // The probe went unanswered.
    state.probeAt = null;
    state.rounds++;
    state.roundAt = now;
    if (state.rounds >= SILENT_PROBES_LIMIT) {
      // Dead, whoever holds the lock: a new generation, never a resume.
      this.#fresh = true;
      this.#deadOwnerId = this.#client.ownerId;
      this.#deadOwnerSince = state.startedAt > 0 ? state.startedAt : now;
      const hosting = this.#hosting;
      if (hosting !== null) {
        // This page hosts the hung worker: terminate it at once so hostLock + storage handles are
        // released and this page (or another tab) can elect a fresh owner. The browser may take
        // seconds to end a busy worker and free its locks (`#unresponsiveMs`), so every
        // tab's give-up counts from here, not from when the silence began.
        if (this.#deadOwnerId !== null) {
          this.#announcements?.postMessage({
            t: "terminated",
            ownerId: this.#deadOwnerId,
          } satisfies SkewSignal);
          this.#ownerTerminated(this.#deadOwnerId);
        }
        this.#hosting = null;
        this.#hostingBrokerInstance = null;
        this.#stopWatch();
        try {
          hosting.handle.terminate();
        } finally {
          hosting.lock.release();
          this.#ownerLeft("closing");
        }
        return;
      }
      const terminated = this.#terminatedOwner;
      if (terminated !== null && terminated.id === this.#deadOwnerId)
        this.#deadOwnerSince = Math.max(this.#deadOwnerSince, terminated.at);
      this.#ownerLeft("closing");
      return;
    }
    const owner = this.#client.ownerLockHolder;
    const generation = this.#client.generation;
    const holder = await this.#hostHolder();
    // The connection may have changed while the query ran: same connection only.
    if (!this.#isConnected() || this.#client.generation !== generation) return;
    if (owner !== null && owner !== "" && holder === owner) {
      // The owner still holds the host lock: alive; wait, backing off.
      this.#updateSilence();
      return;
    }
    // Another holder, none, or hidden: rediscover (the same owner resumes, with the backoff).
    this.#ownerLeft("closing");
  }

  #isConnected(): boolean {
    return this.#status === "connected";
  }

  /** Who holds the host lock: a client id, `""` when hidden, null when free or unknown. */
  async #hostHolder(): Promise<string | null> {
    const query = this.#options.locks.query?.bind(this.#options.locks);
    if (query === undefined) return null;
    try {
      const state = await query();
      const held = (state.held ?? []).find(
        (lock) => lock.name === hostLockName(this.#options.database),
      );
      return held === undefined ? null : (held.clientId ?? "");
    } catch {
      return null;
    }
  }

  #stopWatch(): void {
    this.#watch?.stop();
    this.#watch = null;
    if (this.#watchIdle !== null) clearTimeout(this.#watchIdle);
    this.#watchIdle = null;
  }

  /**
   * Watch for the owner's end while requests are in flight: another context's, or this page's own
   * worker.
   */
  #updateWatch(): void {
    const needs =
      this.#status === "connected" && (this.#client.pendingCount > 0 || this.#client.liveCount > 0);
    if (needs) {
      if (this.#watchIdle !== null) clearTimeout(this.#watchIdle);
      this.#watchIdle = null;
      if (this.#watch !== null) return;
      const watch = watchHost(this.#options.locks, this.#options.database);
      this.#watch = watch;
      watch.gone.addEventListener(
        "abort",
        () => {
          if (this.#watch !== watch) return;
          this.#watch = null;
          this.#endHosted();
          this.#ownerLeft("closing");
        },
        { once: true },
      );
      return;
    }
    // Kept for `LIVENESS_IDLE_RELEASE_MS` after the last request: a request loop pays one lock
    // request, not one per request (lock calls cross processes).
    if (this.#watch === null || this.#watchIdle !== null) return;
    this.#watchIdle = setTimeout(() => {
      this.#watchIdle = null;
      if (this.#client.pendingCount > 0 || this.#client.liveCount > 0) return;
      this.#watch?.stop();
      this.#watch = null;
    }, LIVENESS_IDLE_RELEASE_MS);
  }

  #acquireLiveness(): Promise<boolean> {
    const state = this.#liveness;
    if (state.idleTimer !== null) {
      clearTimeout(state.idleTimer);
      state.idleTimer = null;
    }
    if (state.lock !== null) return Promise.resolve(true);
    if (state.acquiring !== null) return state.acquiring;
    if (this.#status === "closed") return Promise.resolve(false);
    const acquiring = webLocks(this.#options.locks)
      .request(clientLockName(this.#options.database, this.#client.clientId), {})
      .then(
        (lock) => {
          const current = state.acquiring === acquiring;
          if (current) state.acquiring = null;
          if (!current || this.#status === "closed") {
            lock.release();
            return false;
          }
          state.lock = lock;
          this.#client.liveness(true);
          // Granted late, after the client went idle: start the idle release now.
          this.#updateLiveness();
          return true;
        },
        () => {
          if (state.acquiring === acquiring) state.acquiring = null;
          return false;
        },
      );
    state.acquiring = acquiring;
    return acquiring;
  }

  /**
   * WebKit drops the locks of a page that it keeps for the back button, and does not say so, nor
   * grants the one it had asked for. The owner took such a page for gone and ended its connection:
   * once the page is back it needs a new one, and its liveness lock again before that. Whether it
   * lost the lock.
   */
  async #checkLiveness(): Promise<boolean> {
    const { locks, database } = this.#options;
    const name = clientLockName(database, this.#client.clientId);
    const held = await ownLocks(locks);
    if (held?.some((lock) => lock.name === name) ?? true) return false;
    this.#releaseLiveness();
    this.#liveness.acquiring = null;
    await this.#acquireLiveness();
    return true;
  }

  /** Connects anew, also if a call as the page left made a connection, or began to. */
  async #connectAnew(): Promise<void> {
    const connecting = this.#connecting;
    this.#attempt?.abort(new OwnerUnreachableError("the page came back without its locks"));
    await connecting?.catch(() => undefined);
    if (this.#suspended || this.#status === "closed" || this.#status === "superseded") return;
    this.#fresh = true;
    this.#status = "connecting";
    this.#notifyState();
    void this.start().catch(() => undefined);
  }

  #updateLiveness(): void {
    const state = this.#liveness;
    const busy =
      this.#asked ||
      this.#client.pendingCount > 0 ||
      this.#client.liveCount > 0 ||
      this.#client.hasPins;
    if (busy) {
      void this.#acquireLiveness();
      return;
    }
    if (state.lock !== null && state.idleTimer === null)
      state.idleTimer = setTimeout(() => {
        state.idleTimer = null;
        if (
          !this.#asked &&
          this.#client.pendingCount === 0 &&
          this.#client.liveCount === 0 &&
          !this.#client.hasPins
        )
          this.#releaseLiveness();
      }, LIVENESS_IDLE_RELEASE_MS);
  }

  #releaseLiveness(): void {
    const state = this.#liveness;
    if (state.idleTimer !== null) clearTimeout(state.idleTimer);
    state.idleTimer = null;
    if (state.lock === null) return;
    this.#client.liveness(false);
    state.lock.release();
    state.lock = null;
  }
}

/**
 * The worker that `create` makes, and the URL of its file if a page can fetch it: a `Worker` does
 * not tell it. So the class is another one for this call, which must be plain to put back. The URL
 * is resolved here, as the page may have another address later.
 */
function created(create: () => Worker): [Worker, string | null] {
  const own = Object.getOwnPropertyDescriptor(globalThis, "Worker");
  if (typeof own?.value !== "function" || !own.writable || !own.configurable)
    return [create(), null];
  let made = null as Worker | null;
  let url = null as string | null;
  const value = new Proxy(own.value as typeof Worker, {
    construct(target, args: ConstructorParameters<typeof Worker>, self) {
      made = Reflect.construct(target, args, self === value ? target : self) as Worker;
      url = null;
      try {
        url = new URL(args[0], "document" in globalThis ? document.baseURI : location.href).href;
      } catch {
        // Not a browser's `Worker`, then.
      }
      return made;
    },
  });
  Object.defineProperty(globalThis, "Worker", { ...own, value });
  try {
    const worker = create();
    return [worker, worker === made && !/^(blob|data):/u.test(url ?? "") ? url : null];
  } finally {
    if (globalThis.Worker === value) Object.defineProperty(globalThis, "Worker", own);
  }
}

/** `OwnerHandle.file` */
async function arrives(
  url: string | null,
  enough: AbortSignal,
  quietMs: number,
  firstMs: number,
): Promise<boolean | null> {
  if (url === null) return false;
  const quiet = new AbortController();
  const end = () => {
    quiet.abort();
  };
  enough.addEventListener("abort", end);
  let late: false | null = null;
  let timer = setTimeout(end, firstMs);
  try {
    // In the default cache mode: it frees a new worker from a download that hangs, in WebKit too.
    const body = (await fetch(url, { signal: quiet.signal })).body?.getReader();
    for (;;) {
      late = false;
      clearTimeout(timer);
      timer = setTimeout(end, quietMs);
      if ((await body?.read())?.done !== false) return true;
    }
  } catch {
    return quiet.signal.aborted && !enough.aborted ? late : false;
  } finally {
    clearTimeout(timer);
  }
}

/**
 * Requests `url` anew, as far as the first byte of the answer. Without this a browser can let every
 * later worker wait for a download that hangs, and ending that worker does not end the download.
 */
async function renew(url: string, enough: AbortSignal): Promise<void> {
  try {
    await (await fetch(url, { cache: "reload", signal: enough })).body?.cancel();
  } catch {
    // This page may not fetch it, or it was enough.
  }
}

/**
 * `StartOwner` for a page: spawns the owner worker (`createWorker`), sends it `minnow:host` and
 * relays lifecycle events; terminating it frees its handles (5–40 ms, storage probe).
 */
export function workerOwner(
  createWorker: () => Worker,
  platform: HostContext["platform"],
): StartOwner {
  let url: string | null = null;
  return markDeferredBrokerOwner((init, fileHangs = false) => {
    // The ports go to the worker only once `minnow:host` is posted. A worker that cannot be
    // created, or a post that throws (a port already transferred, a detached buffer in the
    // settings), leaves no worker running and no port open behind the thrown error.
    const renewal = new AbortController();
    const closeInitPorts = () => {
      init.clientPort.close();
      init.brokerPort?.close();
    };
    let worker: Worker;
    if (fileHangs && url !== null) void renew(url, renewal.signal);
    try {
      [worker, url] = created(createWorker);
    } catch (error) {
      renewal.abort();
      closeInitPorts();
      throw error;
    }
    let file = url;
    let resolveReady: (ownerId: string) => void = () => undefined;
    let rejectReady: (error: Error) => void = () => undefined;
    let resolveStopped: (reason: StepDown["reason"]) => void = () => undefined;
    const ready = new Promise<string>((resolve, reject) => {
      resolveReady = resolve;
      rejectReady = reject;
    });
    ready.catch(() => undefined);
    const stopped = new Promise<StepDown["reason"]>((resolve) => {
      resolveStopped = resolve;
    });
    let heard = false;
    let isReady = false;
    let finished = false;
    let commitsLost: Error | null = null;
    /** The owner may owe commits: it acknowledged some under relaxed durability, or could have. */
    let owes = false;
    /** The worker said whether it owes commits, or has stopped. */
    let told: () => void = () => undefined;
    /** Waits until the worker owes nothing or has stopped; `giveUp` once it shows no more life. */
    const untilPaid = (giveUp: () => void) =>
      new Promise<void>((resolve) => {
        const watch = new SilenceWatch(giveUp);
        watch.start();
        told = () => {
          if (owes && !finished) {
            watch.heard();
            return;
          }
          watch.stop();
          resolve();
        };
        void stopped.then(told);
      });
    let stepping: Promise<void> | null = null;
    const progressListeners: Array<(phase: string) => void> = [];
    const reattachListeners: Array<(instance: string) => void> = [];
    worker.onmessage = (event: MessageEvent) => {
      const status = event.data as OwnerHostStatus | null | undefined;
      // The app's own code in its worker file may say something, too: that tells nothing of ours.
      if (typeof status?.t !== "string" || !status.t.startsWith("minnow:")) return;
      if (status.t === "minnow:loading") {
        // No first word yet: the engine has to come, as it would in the worker's own file.
        url = file = status.url;
        return;
      }
      heard = true;
      renewal.abort();
      switch (status.t) {
        case "minnow:ready":
          isReady = true;
          owes = status.durability !== "strict";
          resolveReady(status.ownerId);
          break;
        case "minnow:closing":
          owes = status.owes;
          told();
          break;
        case "minnow:progress":
          for (const listener of progressListeners) listener(status.phase);
          break;
        case "minnow:reattachBroker":
          for (const listener of reattachListeners) listener(status.instance);
          break;
        case "minnow:failed":
          if (!finished && !isReady) {
            finished = true;
            rejectReady(fromWireError(status.error, ownerErrorRegistry));
            resolveStopped("closing");
            worker.terminate();
          }
          break;
        case "minnow:stopped":
          if (finished) return;
          finished = true;
          if (status.unsettled)
            console.error(
              "The database owner ended before it released its storage; the next one takes over",
            );
          owes = false;
          if (status.commitsLost !== undefined)
            commitsLost = fromWireError(status.commitsLost, ownerErrorRegistry);
          rejectReady(new WorkerEndedError("The owner stopped before it was ready"));
          resolveStopped(status.reason);
          worker.terminate();
      }
    };
    worker.onerror = () => {
      if (!finished) worker.terminate();
      finished = true;
      rejectReady(heard ? new WorkerEndedError("The owner worker failed") : new WorkerLoadError());
      resolveStopped("closing");
    };
    const transfer: Transferable[] = [init.clientPort];
    if (init.brokerPort !== null) transfer.push(init.brokerPort);
    try {
      worker.postMessage({ ...init, t: "minnow:host" } satisfies OwnerHostInit, transfer);
    } catch (error) {
      finished = true;
      worker.onmessage = null;
      worker.onerror = null;
      worker.terminate();
      renewal.abort();
      // A post that throws transfers nothing (the structured clone fails before any transfer).
      closeInitPorts();
      throw error;
    }
    void stopped.then(() => {
      finished = true;
      renewal.abort();
    });
    const terminate = () => {
      if (finished) return;
      finished = true;
      worker.terminate();
      // Terminated before it reported ready: it never will.
      rejectReady(new WorkerEndedError("The owner worker was terminated before it was ready"));
      resolveStopped("pagehide");
    };
    return {
      ready,
      stopped,
      lifecycle: (event) => {
        worker.postMessage({ t: "minnow:lifecycle", event, platform });
      },
      progress: (listener) => {
        progressListeners.push(listener);
      },
      file: (enough, quietMs, firstMs) => arrives(file, enough, quietMs, firstMs),
      attachClient: (clientPort) => {
        if (finished) {
          clientPort.close();
          return;
        }
        worker.postMessage({ t: "minnow:client", clientPort } satisfies OwnerHostCommand, [
          clientPort,
        ]);
      },
      reattachBroker: (brokerPort) => {
        if (finished) {
          brokerPort.close();
          return;
        }
        try {
          worker.postMessage({ t: "minnow:broker", brokerPort } satisfies OwnerHostCommand, [
            brokerPort,
          ]);
        } catch {
          brokerPort.close();
        }
      },
      onReattachBroker: (listener) => {
        reattachListeners.push(listener);
      },
      terminate,
      stepDown: (reason, untilStored = false) => {
        if (stepping !== null) return stepping;
        stepping = (async () => {
          if (!finished) {
            // The worker drains, closes, releases and reports `minnow:stopped` (then terminated
            // above); a worker that does not answer in time is terminated anyway.
            worker.postMessage({ t: "minnow:stepDown", reason } satisfies OwnerHostCommand);
            const giveUp = () => {
              console.error(
                `The database owner did not finish closing and was ended; the next one takes over${owes ? ", but the last relaxed commits may be lost" : ""}`,
              );
              terminate();
            };
            if (untilStored && owes) await untilPaid(giveUp);
            const bound = setTimeout(giveUp, STEP_DOWN_BOUND_MS);
            // A worker whose file still loads has nothing to let go of.
            const unheard = setTimeout(() => {
              if (!heard) terminate();
            }, LAST_WORD_MS);
            await stopped;
            clearTimeout(bound);
            clearTimeout(unheard);
          }
          if (commitsLost !== null) throw commitsLost;
          if (owes) throw new OutcomeUnknownError("unresponsive");
        })();
        return stepping;
      },
    };
  });
}

/** Tells `relay` the page's lifecycle events, until the returned function is called. */
export function relayPageLifecycle(
  relay: (event: LifecycleEvent) => void,
  target: Window & typeof globalThis,
): () => void {
  const freeze = () => {
    relay("freeze");
  };
  const resume = () => {
    relay("resume");
  };
  const pagehide = () => {
    relay("pagehide");
  };
  const pageshow = () => {
    relay("pageshow");
  };
  const visibility = () => {
    relay(target.document.visibilityState === "hidden" ? "hidden" : "visible");
  };
  // Page Lifecycle: `freeze`/`resume` fire on the document, `pagehide`/`pageshow` on the window.
  target.document.addEventListener("freeze", freeze);
  target.document.addEventListener("resume", resume);
  target.addEventListener("pagehide", pagehide);
  target.addEventListener("pageshow", pageshow);
  target.document.addEventListener("visibilitychange", visibility);
  return () => {
    target.document.removeEventListener("freeze", freeze);
    target.document.removeEventListener("resume", resume);
    target.removeEventListener("pagehide", pagehide);
    target.removeEventListener("pageshow", pageshow);
    target.document.removeEventListener("visibilitychange", visibility);
  };
}
