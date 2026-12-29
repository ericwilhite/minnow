/**
 * Who owns a database, how clients reach the owner, when the owner steps down, and how builds of
 * different protocol versions settle who stays.
 *
 * ## Locks (all Web Locks)
 * | Name                         | Held by                                     | While                        |
 * | ---------------------------- | ------------------------------------------- | ---------------------------- |
 * | `minnow:<db>`                | the owner worker (`storage/fence.ts`)       | it holds the store's handles |
 * | `minnow:<db>:host`           | the owner (stolen from the page that won)    | the owner runs               |
 * | `minnow:<db>:host:<ownerId>` | the owner                                   | it has the host lock         |
 * | `minnow:<db>:client:<id>`    | a client                                    | it has pins or `live` requests |
 *
 * - Hosts (`canHost`): a page, which starts a dedicated owner worker (the package's owner entry),
 *   or a dedicated worker, which runs the owner **in place** (sync access handles exist only in
 *   dedicated workers). SharedWorkers never host; they only broker.
 * - The fence lock is taken inside the owner worker so it frees when the worker dies. The handle,
 *   not the lock, is the fence: the lock frees 2 ms–2 s before the handle, so the successor opens
 *   with bounded retry (`acquireFenced`), and a frozen owner blocks takeover until it thaws or is
 *   discarded (`OwnerUnresponsiveError`).
 * - The host lock is the election. It is requested only by a client that is eligible to host
 *   (`canHost`) and currently needs an owner, and only if it is free (`ifAvailable`). Whoever finds
 *   it taken waits for the owner's own lock instead (`:host:<ownerId>`), while it has requests in
 *   flight or is connecting. So nobody waits when there is nothing to do (pages keep bfcache), a
 *   dead host is replaced at once (no silence deadline), and a live host's lock blocks a waiting
 *   page, which exempts it from Chrome's Energy Saver freezing exactly when it matters.
 * - The liveness lock is held only while the client has snapshot pins (cursors, transactions) or
 *   requests sent with `live: true`, plus `LIVENESS_IDLE_RELEASE_MS` of idle hysteresis so a
 *   request loop does not pay a lock round trip per request. A permanent lock would cost Firefox
 *   bfcache, and Safari drops locks on bfcache suspension anyway. The owner watches a client's
 *   lock (a queued request) only while it holds that client's pins or live requests; the grant
 *   means the client is gone: the owner releases at once, cancels its live requests and drops its
 *   pins. A client back from bfcache looks whether it still has the lock before it does anything
 *   else, and starts a new session if not (connector.ts `#checkLiveness`).
 *
 * ### A page that stops
 * An open `alert()`, a debugger or a long task stops a page without a word, for as long as it takes.
 * A lock that it waits for is granted to it all the same, and stays with it. So a page waits for no
 * lock that anyone else needs. Its workers run on, except in WebKit: an owner there is frozen.
 *
 * | Lock                          | Asked for by                             | A grant to a page that stops |
 * | ----------------------------- | ---------------------------------------- | ---------------------------- |
 * | `minnow:<db>`, `minnow-owner:…`, `minnow-gate:…` | the owner, as it opens the store | keeps everyone out; only a page that opens the database without a worker (`MinnowDatabase.open`) can |
 * | `minnow:<db>:host`            | a page, if it is free                    | others take it from the page when no owner has begun for `stoppedHostTiming.ms` |
 * | `minnow:<db>:host`            | the owner worker, from its page (`steal`) | a worker: it runs on        |
 * | `minnow:<db>:host`            | a deletion (queued, bounded)             | taken from it like a page's; it then finds the store in use |
 * | `minnow:<db>:host:<ownerId>`  | that owner, alone                        | a worker: it runs on         |
 * | `minnow:<db>:host:<ownerId>`  | whoever waits for its end (`shared`)     | nobody: the next owner has another id |
 * | `minnow:<db>:start:…`         | the page whose owner worker starts, a new name every second | nobody: the others see that the name stays, and count its time from then |
 * | `minnow:<db>:client:<id>`     | that client, alone                       | nobody                       |
 * | `minnow:<db>:client:<id>`     | the owner worker (`shared`)              | a worker: it runs on         |
 *
 * A shared grant is no sign of life: whoever looks at the locks skips those (web-locks.ts
 * `ownLocks`). A page that stops in the middle of a deletion keeps the others out until it goes on.
 *
 * ## Reaching the owner: the broker
 * - BroadcastChannel cannot carry a MessagePort (probe), so a SharedWorker brokers ports
 *   (`Broker`). It holds a registry of owners and, for each connect, creates a MessageChannel and
 *   transfers one end to the owner and one to the client. Round trip through a brokered port:
 *   ~55–65 µs Chromium, ~140 µs Firefox, ~280 µs WebKit (p95 520 µs).
 * - The broker checks the host lock with `navigator.locks.query()` before handing out a port, so a
 *   registration whose host died is never used. It takes no locks itself.
 * - A broker instance can be replaced under its ports: WebKit 26.6 restarts a SharedWorker on a
 *   cross-origin-isolated page when the page that created it closes, with empty state, the other
 *   pages' ports reattached, and the messages sent during the switch dropped (owner/webkit-sharedworker.md).
 *   So each instance has a random id it announces on every port it accepts (`instance`); an owner
 *   that sees a new id registers again (only while it still holds its locks), and a client sends
 *   every unanswered request again to each instance that announces itself on its ports. Every client request is bounded: `BROKER_REQUEST_TIMEOUT_MS`, retried
 *   with backoff on the same port once, then on fresh ports, up to `BROKER_REQUEST_BOUND_MS`; past
 *   that, `OwnerUnreachableError`. A retry carries the same request id (`nonce`), and the broker
 *   answers a request id once: a duplicate never makes a second connection.
 * - The broker uses its own `BROKER_PROTOCOL` (importing only constants/types from `election.js`), so builds that share it share
 *   one SharedWorker (same script URL). Its `instance` announcement carries `v`, and it answers a
 *   message with no `v` or one it cannot read with `versionMismatch` (its supported range) at
 *   once, never by silence. A client whose broker speaks only later versions goes on as one
 *   without a broker (below); if it finds no owner either, a newer build has the database and the
 *   page is superseded. A broker that never says a word is given up after two attempts, and the
 *   client goes on without one too. One that speaks only earlier versions is an `OwnerUnreachableError` naming
 *   both. The owner tab's own client skips the broker: it talks to its owner worker over a
 *   MessageChannel it creates.
 * - Without a shared broker: no broker at all (`openBroker: null`, a browser with no SharedWorker,
 *   `sharedWorkerMissing`, WebKit, `sharedWorkerHarmful`, or a broker of a later format), or
 *   another one than the owner's. A SharedWorker is found
 *   by its script's URL, and a bundler puts a content hash in it, so tabs of two builds may use
 *   two brokers, and the owner registers only with its own. The client then asks the owner
 *   itself: `SkewSignal` `connect` on the BroadcastChannel, naming a channel made for this
 *   connection. The owner answers there with its id, and that channel carries the protocol
 *   (`ChannelPort`). It needs no file of the other build. Every message is copied, so a brokered
 *   port is faster and stays the first choice: an owner names its broker instance (`owner`), and
 *   a client whose own broker that is waits for the registration instead.
 *   The client asks only while another context holds the host lock, asks again when an owner
 *   announces itself, and elects itself as soon as the lock is free. With no broker, no answer
 *   within `NO_BROKER_HOST_WAIT_MS` (no BroadcastChannel, an owner that hangs or still starts) is
 *   an `OwnerUnreachableError` naming the missing broker. The broker entry is
 *   `owner/entries/broker.ts`. An app may supply its own `Broker` (a service worker works, same
 *   round trip, probe table 3).
 *
 * ## Step-down (`lifecycleAction`)
 * Workers get no lifecycle events (probe table 4). A page host sees them itself; a worker hosting
 * in place gets them relayed by the page that created it (`LifecycleRelay`, a message the client
 * package sends for the app). Without a relay an in-place host never steps down early: it holds
 * the store until its worker ends, documented as the cost of hosting without a relay.
 * - `hidden` on desktop: `flush`: the owner calls `engine.flushPending()` (one flush, ~4 ms), so a
 *   later freeze or pagehide loses at most relaxed commits acknowledged after the page was hidden.
 *   Strict commits are durable before they are acknowledged and lose nothing. No handover: it costs
 *   a close, an open (Firefox ~12 ms each), up to 70 ms of lock-to-handle lag and a rebuild of
 *   in-memory state, so it is not paid per tab switch.
 * - `hidden` on mobile (where hidden pages are suspended): graceful step-down: stop admitting,
 *   finish or cancel running statements up to the commit boundary, flush, send `stepDown`, close
 *   the handles, release the locks, terminate.
 *   Not while full storage keeps commits it acknowledged in its memory only (host.ts "Full
 *   storage"): stepping down would lose them.
 * - `freeze` and `pagehide`: start bounded step-down in the event handler, then terminate the
 *   worker after release (or at STEP_DOWN_BOUND_MS). A page in bfcache would otherwise
 *   keep it (Firefox, verified) or lose only the lock (Safari). An in-place host, on the relayed
 *   event, follows the same release protocol. Abrupt destruction may leave no time for it; relaxed
 *   commits acknowledged since the last flush may then be lost, as on power loss. Clients resend
 *   unanswered requests to the next owner (exactly-once through the ledger).
 * - A host returning (`pageshow`, `resume`, `visible`) is a client again, and elects lazily on its
 *   next request. An owner that lost its locks without a word (WebKit) writes nothing more: the
 *   store checks the epoch in each publication (IndexedDB), or its handles are exclusive (OPFS).
 *
 * ## Version skew (`compareProtocolRanges`)
 * - The owner refuses a `hello` whose protocol range shares no version with its own
 *   (protocol.ts "Version skew"); overlapping ranges negotiate the highest common version.
 * - The newest build hosts. A client that may host and finds an owner with a lower
 *   `ENGINE_VERSION`, or one it shares no protocol with, asks it to step aside (`SkewSignal`
 *   `supersede` on the BroadcastChannel `minnow:<db>`), once per owner. Only a strictly newer build
 *   asks, so builds never hand the database back and forth.
 * - The asked owner finishes what it started (server.ts `handOver`), holds everything else for the
 *   next owner, and steps down with reason `superseded`, naming its `Successor`. A client that
 *   shares a protocol with the successor connects again, and leaves the election to the client
 *   that asked for `HANDOVER_YIELD_MS`. One that does not waits too: the next owner refuses it, and
 *   only then it is superseded and never hosts again in that page. If the client that asked cannot
 *   host after all (`cannotHost`), the older tabs take the database back.
 * - A client that would end older tabs (they share no protocol, or `minAppVersion`) asks only once
 *   its own worker file has loaded and run (connector.ts `#mayReplace`).
 * - When the newest build's last tab closes, an older one hosts again.
 * - The app's own versions work the same way (server.ts `tooOldFor`): a `hello` whose
 *   `minAppVersion` the host page or a connected tab does not meet makes the owner hand over, and
 *   the next owner refuses the tabs below it. Nothing an old version of the app started is left running
 *   when the new one's first statement runs. The number is not stored: once every tab that sends
 *   it has closed, an old one can use the database again.
 * - A newer client whose broker cannot see a live owner (the older build uses another broker
 *   script) finds it by asking on the BroadcastChannel (`whoOwns`), then sends `supersede`.
 */

import type { Successor } from "./protocol.js";

/** One attempt of a client's broker request waits this long before it is sent again. */
export const BROKER_REQUEST_TIMEOUT_MS = 1_000;
/**
 * A client's broker request, retried with doubling timeouts (1, 2, 4, 8 s), fails with
 * `OwnerUnreachableError` after this long.
 */
export const BROKER_REQUEST_BOUND_MS = 15_000;

/** A random 64-bit id, hex (owner ids, broker instance ids). */
export const randomId = (): string => {
  const bytes = new Uint8Array(8);
  crypto.getRandomValues(bytes);
  return [...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join("");
};

/** A client that asked an older owner to step aside looks this often whether it has. */
export const HANDOVER_RETRY_MS = 100;
/**
 * How long the other clients leave the election to the one that asked the owner to leave, unless it
 * says before that it `cannotHost`, or is gone (`Successor.clientId`).
 */
export const HANDOVER_YIELD_MS = 2_000;
/**
 * What an owner that hands over waits for: a transaction or cursor whose caller asks nothing of
 * it, `idleMs`; anything that runs, `runningMs` (a large batch write must not be lost to a
 * deploy); a commit past its commit point, always. Shorter in tests.
 */
export const handoverTiming = { idleMs: 3_000, runningMs: 10_000 };
/** How long clients wait for an owner that is handing over before they report it unreachable. */
export const HANDOVER_BOUND_MS = 60_000;

/** The broker message format version, independent of `PROTOCOL_VERSION`. */
export const BROKER_PROTOCOL = 1;
/** The oldest broker message format this build still reads (its range ends at `BROKER_PROTOCOL`). */
export const MIN_BROKER_PROTOCOL = 1;

/** Whether a broker message's `v` is within this build's supported range. */
export function brokerVersionSupported(v: unknown): boolean {
  return (
    typeof v === "number" &&
    Number.isSafeInteger(v) &&
    v >= MIN_BROKER_PROTOCOL &&
    v <= BROKER_PROTOCOL
  );
}

/**
 * Why this build cannot use a broker that reads formats `[supportedMin, supportedMax]`, or null
 * when the ranges overlap. Malformed bounds are incompatible.
 */
export function brokerMismatchReason(supportedMin: unknown, supportedMax: unknown): string | null {
  const valid = (value: unknown): value is number =>
    typeof value === "number" && Number.isSafeInteger(value) && value >= 1;
  if (
    valid(supportedMin) &&
    valid(supportedMax) &&
    supportedMin <= supportedMax &&
    supportedMin <= BROKER_PROTOCOL &&
    supportedMax >= MIN_BROKER_PROTOCOL
  )
    return null;
  return `the broker reads broker protocol ${String(supportedMin)}–${String(supportedMax)}, this build ${String(MIN_BROKER_PROTOCOL)}–${String(BROKER_PROTOCOL)}: another build of this app still runs the shared broker; reload or close its other tabs`;
}

/**
 * How long a page waits for its owner worker to step down gracefully (drain, close its session,
 * release its lease) before it terminates the worker anyway; `close()` counts from when no relaxed
 * commit is owed any more (connector.ts `OwnerHandle`). One OPFS flush can block the worker for
 * seconds while other work keeps the disk busy, and it cannot say so: to the page it looks like a
 * worker that hangs. So this is as long as other contexts can wait (`BROKER_REQUEST_BOUND_MS`), and
 * longer than an owner that does run takes: `STEP_DOWN_DRAIN_MS`, `STEP_DOWN_CLOSE_MS`, and the
 * 1.5 s that the storage backend gives transactions to settle.
 */
export const STEP_DOWN_BOUND_MS = 10_000;
/**
 * How long a context with no broker waits while another context holds the host lock and does not
 * answer, before it fails with `OwnerUnreachableError`. A live owner answers at once, so the wait
 * helps while a holder steps down, or while it starts; the rest is scheduling margin.
 * It never bounds this context's own owner startup after the grant.
 */
export const NO_BROKER_HOST_WAIT_MS = STEP_DOWN_BOUND_MS + 3_000;
/**
 * How long a client waits for an owner that is registered with another broker instance to register
 * with the client's own (one that replaced a broker that died without a word), before it asks the
 * owner itself. With two builds, whose brokers have different URLs, that never comes.
 */
export const OTHER_BROKER_WAIT_MS = 200;
/** How long an owner that steps down lets running tasks go on before it proceeds to lease release. */
export const STEP_DOWN_DRAIN_MS = 500;
/**
 * How long an owner that makes way keeps its locks once it told its clients for whom: one that sees
 * them free first would host again, and so on for each new owner.
 */
export const MAKES_WAY_NOTICE_MS = 20;
/** How long its engine may then take to close, before it releases the lease all the same. */
export const STEP_DOWN_CLOSE_MS = 6_000;
/** How long a client waits for `welcome` before abandoning the connection and starting over. */
export const HANDSHAKE_TIMEOUT_MS = 5_000;
/**
 * How long an owner keeps a connection that has not said `hello`: longer than its client waits for
 * the answer. A tab that closed, or gave up, before the port reached it says nothing. Shorter in tests.
 */
export const helloTiming = { boundMs: 2 * HANDSHAKE_TIMEOUT_MS };
/**
 * Short handshake probe timeout when the broker hands back a port to an owner already proven
 * silent past `SILENT_PROBES_LIMIT`: lets a live owner whose old port dropped welcome at once,
 * without spinning 3 × `HANDSHAKE_TIMEOUT_MS` (15 s) against a remote hung owner. It does not
 * bound how long a terminated worker takes to free `hostLock` (Chromium: ~2 s,
 * `WorkerThread::kForcibleTerminationDelay`; WebKit: up to 3 s and more): after a `terminated`
 * signal the probe repeats until the give-up, which then counts from the termination.
 */
export const DEAD_OWNER_HANDSHAKE_MS = 3_000;
/** Idle time after which a client releases its liveness lock. */
export const LIVENESS_IDLE_RELEASE_MS = 1_000;
/** A live subscription whose update is unacknowledged this long is dropped (`liveEnded`). */
export { LIVE_UNACKED_DROP_MS } from "../live/constants.js";

/** The phase that an owner worker reports first, before it has its own lock. */
export const WORKER_STARTED = "worker started";
/**
 * Until then a page cannot tell a file that loads slowly from a worker that hangs, or that the
 * browser ended, unless it can fetch the file too (connector.ts `OwnerHandle.file`). To end it is to
 * load the file from its first byte again, so each try gets twice the time of the one before: from
 * `BROKER_REQUEST_BOUND_MS` up to this many times that.
 */
export const LONGEST_FIRST_WORD = 8;

/** Lock and channel names. `db` is the database name the app opened. */
export const ownerLockName = (db: string): string => `minnow:${db}`;
export const hostLockName = (db: string): string => `minnow:${db}:host`;
/** Held by one owner for as long as it lives, and asked for by those who wait for its end. */
export const ownerAliveLockName = (db: string, ownerId: string): string =>
  `${hostLockName(db)}:${ownerId}`;
/**
 * Held by the page that has the host lock while its owner worker starts, `beat` by beat: a page that
 * stopped has the same one for long. It also names how many ms the worker has for its first word.
 */
export const startLockName = (
  db: string,
  firstWordMs: number,
  ownerId: string,
  beat: number,
): string => `${startLockPrefix(db)}${String(firstWordMs)}:${ownerId}:${String(beat)}`;
export const startLockPrefix = (db: string): string => `minnow:${db}:start:`;
export const clientLockName = (db: string, clientId: string): string =>
  `minnow:${db}:client:${clientId}`;
export const skewChannelName = (db: string): string => `minnow:${db}`;

/**
 * The database's BroadcastChannel, or null where there is none: no `BroadcastChannel`, or a
 * constructor that throws (restricted contexts). Without it, announcements and skew signals are
 * off and clients rely on the silence deadline.
 */
export function openChannel(name: string): BroadcastChannel | null {
  if (typeof BroadcastChannel === "undefined") return null;
  try {
    return new BroadcastChannel(name);
  } catch {
    return null;
  }
}

/**
 * An owner's first message on the channel a client named (`connect`): it serves the client there,
 * or it cannot read the client's `v` and names what it reads.
 */
export type LinkAnswer =
  | { readonly t: "linked"; readonly v: number; readonly ownerId: string }
  | Extract<BrokerMessage, { readonly t: "versionMismatch" }>;

/**
 * Whether opening the broker failed only because this browser has no SharedWorker (Samsung
 * Internet, Opera Mobile, Safari on iOS 15): then this context works without a broker. Any other
 * failure, a bad script URL included, is the application's to see.
 */
export function sharedWorkerMissing(error: unknown): boolean {
  return (
    typeof SharedWorker === "undefined" &&
    error instanceof Error &&
    (error.name === "ReferenceError" || error.name === "TypeError") &&
    error.message.includes("SharedWorker")
  );
}

/**
 * Whether this is WebKit (Safari, and every browser on iOS), where a page must not use a
 * SharedWorker: when the tab that opened it first closes, WebKit can freeze every other tab that
 * uses it, or start their pages again (webkit-sharedworker.md). No code in those tabs can help.
 */
export function sharedWorkerHarmful(): boolean {
  // eslint-disable-next-line @typescript-eslint/no-deprecated -- Tells WebKit by any browser's name.
  return typeof navigator !== "undefined" && navigator.vendor === "Apple Computer, Inc.";
}

// --- Broker ------------------------------------------------------------------------------------

/** A client's view of the broker. */
export interface Broker {
  /**
   * A port to the live owner of `db`, or `noOwner` when no live host is registered (the caller
   * may elect itself), or `unreachable` when a live host exists but registered elsewhere (skew, or
   * a broker of another script URL).
   */
  connect(
    db: string,
    clientId: string,
  ): Promise<
    | { readonly kind: "port"; readonly port: MessagePort; readonly ownerId: string }
    | { readonly kind: "noOwner" }
    | { readonly kind: "unreachable" }
  >;
  /** Called whenever an owner registers for `db`. Returns an unsubscribe function. */
  onOwnerRegistered(db: string, listener: (ownerId: string) => void): () => void;
}

/** The owner worker's view of the broker. */
export interface BrokerRegistration {
  /** Registers this owner. Each connect delivers a fresh port. */
  register(
    db: string,
    owner: { readonly ownerId: string; readonly protocol: number; readonly build: string },
    onClient: (port: MessagePort, clientId: string) => void,
  ): Promise<void>;
  /** Removes the registration (step-down); later connects get `noOwner` until a new owner. */
  unregister(db: string, ownerId: string): void;
}

/** Messages on a port to the broker SharedWorker. */
export type BrokerMessage =
  | {
      readonly t: "connect";
      readonly v: number;
      readonly db: string;
      readonly clientId: string;
      /**
       * The request id, unique per client: every retry of one request carries the same one, and
       * the broker answers it once (a duplicate makes no second connection).
       */
      readonly nonce: number;
    }
  | {
      readonly t: "register";
      /** Target instance; absent only for legacy senders that do not await acknowledgement. */
      readonly instance?: string;
      readonly v: number;
      readonly db: string;
      readonly ownerId: string;
      readonly protocol: number;
      readonly build: string;
      /**
       * The Web Locks client id holding the host lock (from `navigator.locks.query()`), or null
       * where the platform does not report it: the broker hands out this registration only while
       * that very holder still holds the lock.
       */
      readonly lockHolder: string | null;
    }
  | { readonly t: "unregister"; readonly v: number; readonly db: string; readonly ownerId: string }
  /** Broker → client (the port is in the transfer list). */
  | {
      readonly t: "port";
      readonly nonce: number;
      readonly ownerId: string;
      readonly port: MessagePort;
    }
  | { readonly t: "noOwner" | "unreachable"; readonly nonce: number }
  /** Broker → owner: a new client connection. */
  | { readonly t: "client"; readonly clientId: string; readonly port: MessagePort }
  /** Broker → owner: registration was installed by this exact instance. */
  | {
      readonly t: "registrationAck";
      readonly db: string;
      readonly ownerId: string;
      readonly instance: string;
    }
  /** Broker → every connected context. */
  | { readonly t: "registered"; readonly db: string; readonly ownerId: string }
  /**
   * Broker → every port it accepts, first: the instance's random id. A new id on a port means the
   * broker was replaced and lost its registrations and pending requests. `v` is the broker's
   * message format; a context that cannot read it fails at once instead of waiting for answers
   * that will never come (an announcement without `v` is read as `BROKER_PROTOCOL`).
   */
  | {
      readonly t: "instance";
      /** The broker's newest format; absent (an older shape) means `BROKER_PROTOCOL`. */
      readonly v?: number;
      /** The broker's oldest readable format; absent means `v`. */
      readonly supportedMin?: number;
      readonly instance: string;
    }
  /**
   * Broker → a port whose message carried no `v` or a `v` outside
   * `[MIN_BROKER_PROTOCOL, BROKER_PROTOCOL]`: the broker's own range, sent at once so the sender
   * fails instead of retrying into silence (a mixed deploy where an older tab's broker script
   * serves a newer page, or the reverse). `nonce` echoes the refused message's, when it had one.
   */
  | {
      readonly t: "versionMismatch";
      readonly v: number;
      readonly supportedMin: number;
      readonly supportedMax: number;
      readonly nonce?: number;
    }
  /** Diagnostics: a bare round trip to the broker (the latency lane's platform baseline). */
  | { readonly t: "ping"; readonly v: number; readonly nonce: number }
  | { readonly t: "pong"; readonly nonce: number };

// --- Skew --------------------------------------------------------------------------------------

/** Messages on the BroadcastChannel `skewChannelName(db)`. */
export type SkewSignal =
  | {
      readonly t: "whoOwns";
      readonly protocol: number;
      /**
       * The broker instance that just told this client the owner is not registered with it. A
       * broker that died without a word (a crashed or terminated SharedWorker) never announces its
       * successor on the owner's old port, so this is how a live owner learns of the new one.
       */
      readonly broker?: string | null;
    }
  | {
      readonly t: "owner";
      /** The newest protocol the owner speaks. */
      readonly protocol: number;
      /** The oldest protocol the owner speaks; absent means `protocol`. */
      readonly minProtocol?: number;
      readonly build: string;
      /** The owner's `ENGINE_VERSION`; absent means 0. */
      readonly engine?: number;
      readonly ownerId: string;
      /**
       * The owner's fence epoch (storage/contract.ts `OwnerLease.epoch`: strictly increasing
       * across acquisitions of one database). A client acts only on an epoch above its own
       * owner's; an older build that sends none is treated as epoch 0.
       */
      readonly epoch?: number;
      /** The broker instance the owner registers with, null without a broker, absent if not known yet. */
      readonly broker?: string | null;
      /** The oldest version of the app that it welcomes; absent means any. */
      readonly minAppVersion?: number;
      /** This answers a `whoOwns`: no news to anyone else. */
      readonly answer?: true;
    }
  /**
   * From a client of a newer build: an owner with a lower `engine`, or whose newest protocol is
   * below the client's oldest, steps aside. Any other owner keeps owning.
   */
  | ({ readonly t: "supersede" } & Successor)
  /**
   * From an owner that begins to step aside: its locks may be free before its `stepDown` arrives,
   * and the election is `clientId`'s to win.
   */
  | { readonly t: "makesWay"; readonly clientId?: string }
  /**
   * From a client that shares no broker with the owner: the owner answers on the BroadcastChannel
   * `link` (`LinkAnswer`) and serves it there. `v` is the client's `BROKER_PROTOCOL`, which
   * covers the messages that make a connection, by a broker or by a channel, and the numbering
   * of `ChannelPort`; the protocol's own range is in `hello`, as on any port.
   */
  | { readonly t: "connect"; readonly v: number; readonly link: string }
  /**
   * From the page hosting a hung owner: it terminated that worker, so a successor can start once
   * the browser has freed the worker's locks. Older builds ignore it.
   */
  | { readonly t: "terminated"; readonly ownerId: string }
  /**
   * From a client that asked the owner to step aside and whose own owner then did not start: the
   * others need not leave the election to it any longer (`HANDOVER_YIELD_MS`).
   */
  | { readonly t: "cannotHost" };

export function compareProtocol(
  client: number,
  owner: number,
): "same" | "clientNewer" | "clientOlder" {
  if (client === owner) return "same";
  return client > owner ? "clientNewer" : "clientOlder";
}

/**
 * How a client's protocol range relates to an owner's: `compatible` when they overlap (the
 * handshake negotiates a version both speak), otherwise which side is entirely newer.
 */
export function compareProtocolRanges(
  client: { readonly min: number; readonly max: number },
  owner: { readonly min: number; readonly max: number },
): "compatible" | "clientNewer" | "clientOlder" {
  if (client.min > owner.max) return "clientNewer";
  if (client.max < owner.min) return "clientOlder";
  return "compatible";
}

// --- Lifecycle ---------------------------------------------------------------------------------

/** Page lifecycle events. Workers get none (probe table 4); the page relays them. */
export type LifecycleEvent = "freeze" | "resume" | "pagehide" | "pageshow" | "hidden" | "visible";

/** The message a page posts to a dedicated worker hosting in place, for each lifecycle event. */
export interface LifecycleRelay {
  readonly t: "minnow:lifecycle";
  readonly event: LifecycleEvent;
  readonly platform: Platform;
}

export interface Platform {
  /** Hidden pages get suspended (iOS, Android). */
  readonly mobile: boolean;
}

/**
 * What the host does on `event` (module comment, "Step-down"):
 * - `terminate`: begin the bounded release/termination protocol inside the event handler.
 * - `stepDown`: graceful step-down, then terminate.
 * - `flush`: `engine.flushPending()`; keep owning.
 * - `none`.
 */
export function lifecycleAction(
  event: LifecycleEvent,
  platform: Platform,
): "terminate" | "stepDown" | "flush" | "none" {
  switch (event) {
    case "freeze":
    case "pagehide":
      return "terminate";
    case "hidden":
      return platform.mobile ? "stepDown" : "flush";
    case "resume":
    case "pageshow":
    case "visible":
      return "none";
  }
}

export interface HostContext {
  /**
   * `page`: starts an owner worker. `dedicatedWorker`: hosts in place. `sharedWorker` and
   * `serviceWorker`: never host (no sync access handles).
   */
  readonly kind: "page" | "dedicatedWorker" | "sharedWorker" | "serviceWorker";
  /** The page's visibility (for a dedicated worker: as last relayed; true if never relayed). */
  readonly visible: boolean;
  readonly platform: Platform;
  /** This page was superseded by a newer build; it never hosts again. */
  readonly superseded: boolean;
}

/**
 * Whether a context may request the host lock: pages and dedicated workers, unless superseded, and
 * not while hidden on mobile, where the host would be suspended.
 */
export function canHost(context: HostContext): boolean {
  if (context.superseded) return false;
  if (context.kind !== "page" && context.kind !== "dedicatedWorker") return false;
  return context.visible || !context.platform.mobile;
}
