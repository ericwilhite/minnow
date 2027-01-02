import { onProgress } from "../task.js";
import { followAbort } from "../signals.js";
import {
  failedForSpace,
  forRequest,
  quotaRefusal,
  type StoreQuotaError,
} from "../storage-errors.js";
import { silenceTiming } from "../silence.js";
import { validateStoreName } from "../store-name.js";
/**
 * The owner runtime: what runs inside the owner worker (a dedicated worker a page started, or a
 * dedicated worker hosting in place). It takes the fence, opens the engine, serves clients and
 * steps down (election.ts).
 *
 * ## Startup
 * 0. The owner's own lock (`ownerAliveLockName`): the others wait for the end of this one.
 * 1. `acquireFenced`: the fence lock `minnow:<db>`, then the engine's sync handles with bounded
 *    retry (the lock frees before a dead owner's handles).
 * 2. `factory.open(fence)`: store session → extent space → write path (one log scan and replay)
 *    → spill sweep. With stand-ins it loads their durable file.
 * 3. The host lock, stolen from the page that won the election: from now on the owner holds it.
 * 4. The protocol server; the host page's own client connects on `clientPort`.
 * 5. Arm registration with the broker (its instance announcement starts the acknowledged retry
 *    loop); answer on the skew channel, serve the clients that share no broker with it and ask there
 *    (`connect`), and send an `owner` announcement there,
 *    so clients of a previous owner reconnect at once. The registration is repeated whenever the
 *    broker port announces an instance id other than the last one seen (a replaced broker starts
 *    empty, election.ts "Reaching the owner"), but only while this owner holds both its locks and
 *    has not stopped: a stale owner never registers again. Each send awaits an acknowledgement
 *    for that instance; retries back off within 15 s. Terminal failure is reported and steps the
 *    owner down. Repeated same-instance announcements cannot reset this budget.
 * 6. `minnow:ready` to the page (local service is ready; broker confirmation is asynchronous).
 *
 * A newer owner may steal the fence lock while startup awaits (steps 2 and 3, and the lock query
 * that names the holder for the broker). After every await the host checks; a lost fence tears
 * everything down (handles, locks, engine) and startup fails with `OwnershipLostError` before
 * anything is served. Steps 4 to 6 run with no await between them.
 *
 * ## Stepping down
 * Deliberate shutdown (freeze, pagehide, replacement, close, mobile hidden) refuses new work,
 * drains active tasks within STEP_DOWN_DRAIN_MS, closes their sessions/engine within
 * STEP_DOWN_CLOSE_MS, then awaits closeFence (the lease.release adapter). Only then may the page
 * terminate the worker.
 * Release failure or a drain timeout is logged and reported as SessionLostError(effect unknown).
 * A stolen fence forces release immediately. Hidden on desktop only flushes. Abrupt page
 * destruction can still kill the worker before this protocol finishes.
 *
 * Relaxed durability: commits acknowledged and not yet durable are flushed as the engine closes,
 * for as long as storage takes; storage that stops answering ends the flush (silence.ts).
 * Meanwhile `minnow:closing` tells the page that this owner goes on, and when nothing is owed any
 * more. An owner that ends owing commits says so (`commitsLost`).
 *
 * Full storage: commits acknowledged under relaxed durability may then be in this owner's memory
 * only. Its last act is one more try to store them; if storage still refuses, they are lost, which
 * is reported as such (`COMMITS_LOST_CONTEXT`, `commitsLost`), not as `unsettled`: the release
 * itself was clean. A mobile owner does not step down for being hidden while it holds
 * such commits. It must for a freeze, a pagehide, a close or a lost fence.
 */
import { OwnershipLostError, type OwnerLease } from "../storage/contract.js";
import { acquireFenced, type HeldLock } from "../storage/fence.js";
import {
  BROKER_PROTOCOL,
  MIN_BROKER_PROTOCOL,
  brokerMismatchReason,
  brokerVersionSupported,
  BROKER_REQUEST_TIMEOUT_MS,
  BROKER_REQUEST_BOUND_MS,
  STEP_DOWN_DRAIN_MS,
  MAKES_WAY_NOTICE_MS,
  STEP_DOWN_CLOSE_MS,
  hostLockName,
  ownerAliveLockName,
  lifecycleAction,
  openChannel,
  ownerLockName,
  randomId,
  skewChannelName,
  type BrokerMessage,
  type LifecycleEvent,
  type LinkAnswer,
  type Platform,
  type SkewSignal,
} from "./election.js";
import { ChannelPort } from "./channel-port.js";
import { ENGINE_VERSION } from "./engine-version.js";
import type { OwnerEngine } from "./engine.js";
import { OwnerUnreachableError, isFatalWriteFailure, toWireError } from "./errors.js";
import {
  COMMITS_LOST_CONTEXT,
  MIN_PROTOCOL_VERSION,
  PROTOCOL_VERSION,
  type StepDown,
  type Successor,
} from "./protocol.js";
import { OwnerServer } from "./server.js";
import { watchLock } from "./web-locks.js";
import { webLocks, type WebLockManager } from "../web-locks.js";

/** The first message a page posts to the owner worker. */
export interface OwnerHostInit {
  readonly t: "minnow:host";
  readonly database: string;
  readonly build: string;
  /** The host page's own client connection. */
  readonly clientPort: MessagePort;
  /** A port to the broker SharedWorker, or null without one. */
  readonly brokerPort: MessagePort | null;
  /** Engine settings (durability, idle timeout; stand-in knobs in tests). Structured-clone data. */
  readonly settings: Readonly<Record<string, unknown>>;
}

/** What an owner tells its host while the origin's storage is full. */
export interface StorageFullWatch {
  /** Storage became full: writes are refused from now on, reads go on. */
  full(refusal: StoreQuotaError): void;
  /** There is room again: an owner started now can write. */
  room(): void;
}

/** Messages the host posts to its page. */
export type OwnerHostStatus =
  | {
      readonly t: "minnow:ready";
      readonly ownerId: string;
      readonly durability: OwnerEngine["durability"];
    }
  /** Startup reached `phase`: the page bounds startup by progress, not by its total time. */
  | { readonly t: "minnow:progress"; readonly phase: string }
  /**
   * The engine is a file of its own and still loads (split-worker.ts): the page watches `url`
   * instead of the worker's file. Null if the worker does not know the address.
   */
  | { readonly t: "minnow:loading"; readonly url: string | null }
  /** Requests a fresh broker port from the host page after a SharedWorker replacement (WebKit 26.6). */
  | { readonly t: "minnow:reattachBroker"; readonly instance: string }
  | { readonly t: "minnow:failed"; readonly error: ReturnType<typeof toWireError> }
  /**
   * This owner steps down and goes on doing so. Repeated until `owes` is false: from then on,
   * nothing it acknowledged can be lost.
   */
  | { readonly t: "minnow:closing"; readonly owes: boolean }
  | {
      readonly t: "minnow:stopped";
      readonly reason: StepDown["reason"];
      /** From the start of the step-down to the fence released (measurement). */
      readonly stepDownMs: number;
      /** Release did not settle cleanly. */
      readonly unsettled?: boolean;
      /** Relaxed commits were lost, or may be: storage did not take them before the owner ended. */
      readonly commitsLost?: ReturnType<typeof toWireError>;
    };

/** Messages the page posts to its owner worker after `minnow:host`. */
export type OwnerHostCommand =
  | { readonly t: "minnow:lifecycle"; readonly event: LifecycleEvent; readonly platform: Platform }
  /** Step down gracefully: the page terminates the worker on `stopped`. */
  | { readonly t: "minnow:stepDown"; readonly reason?: StepDown["reason"] }
  /** A new connection for the page that hosts this owner, where no broker brings one. */
  | { readonly t: "minnow:client"; readonly clientPort: MessagePort }
  /** Replaces the owner's broker port after a SharedWorker replacement (WebKit 26.6). */
  | { readonly t: "minnow:broker"; readonly brokerPort: MessagePort };

/** The public lease's result, also allowing adapters with no asynchronous work. */
type FenceRelease = Awaited<ReturnType<OwnerLease["release"]>>;

/** How the host opens the engine on the fence; the composition root supplies it. */
export interface OwnerEngineFactory<F> {
  /** Opens the fence: the store's sync handles. Busy errors are retried by `acquireFenced`. */
  openFence(database: string, options?: { readonly timeoutMs?: number }): F | Promise<F>;
  /**
   * Closes the fence: the store's handles, or the IndexedDB connection. A graceful step-down
   * awaits it (the real backend's `lease.release()` drains in-flight transactions first); a
   * forced one does not. A returned report carrying `unsettled > 0` is also a failed release.
   */
  closeFence(fence: F): FenceRelease | Promise<FenceRelease>;
  /**
   * Closes a storage StoreSession the factory owns, after engine close and before lease release.
   * Omit only if there is no separate store session or engine.close() already closes it.
   */
  closeSession?(fence: F): Promise<void>;
  /** Opens the engine on the fence (recovery runs here). */
  open(fence: F, settings: Readonly<Record<string, unknown>>): OwnerEngine | Promise<OwnerEngine>;
  /**
   * The fence's epoch: strictly increasing across acquisitions of one database (storage/contract.ts
   * `OwnerLease.epoch`). Announced to clients, which act only on a newer one. Absent: 1.
   */
  epochOf?(fence: F): number;
  /**
   * Optional sticky fatal storage/write-path failure check for this opened fence (background
   * flush, merge, recycle, or extent-space failure). Returns the fatal error or null if healthy.
   */
  healthError?(fence: F): Error | null;
  /**
   * Optional asynchronous notification fired when a background storage/write-path failure wedges
   * this opened fence while no request is reporting it directly. Returns an unsubscribe callback.
   */
  onFatalFailure?(fence: F, listener: (error: Error) => void): () => void;
  /** Optional reports about full storage (one watch per opened fence). Returns its end. */
  watchFullStorage?(fence: F, watch: StorageFullWatch): () => void;
  /**
   * The refusal, while commits acknowledged under relaxed durability are in this owner's memory
   * only because storage refused them; null otherwise. Closing the fence then loses them, unless
   * its last try to store them finds room.
   */
  unsavedCommits?(fence: F): StoreQuotaError | null;
  /** Whether commits acknowledged under relaxed durability are not durable, for any reason. */
  owesCommits?(fence: F): boolean;
}

export interface OwnerHost {
  readonly ownerId: string;
  readonly server: OwnerServer;
  readonly engine: OwnerEngine;
  /** Confirmation/failure for the current broker instance; null instance when no broker is used. */
  readonly registration: {
    readonly instance: string | null;
    readonly confirmed: boolean;
    readonly error: OwnerUnreachableError | null;
  };
  /** Handles a lifecycle event the page relayed. */
  lifecycle(event: LifecycleEvent, platform: Platform): void;
  /** Attaches a fresh broker port (e.g. after WebKit 26.6 SharedWorker replacement). */
  attachBroker?(port: MessagePort): void;
  /** Steps down; `graceful` flushes and closes the engine first. */
  stop(reason: StepDown["reason"], graceful: boolean): Promise<void>;
}

export interface OwnerHostDeps {
  readonly locks: WebLockManager;
  /** Posts a status message to the page (`self.postMessage` in the worker). */
  readonly post: (status: OwnerHostStatus) => void;
  /**
   * Reports startup progress: each phase as it begins, and while a phase runs, each report of
   * forward progress (task.ts `onProgress`), named by the phase. Called often (per log frame);
   * the worker throttles what it posts (native-worker.ts).
   */
  readonly progress?: (phase: string) => void;
  /** Bound for taking the fence (default `acquireFenced`'s). */
  readonly acquireTimeoutMs?: number;
  /** Registration retry interval and whole per-instance budget (default 1 s and 15 s). */
  readonly registrationTimeoutMs?: number;
  readonly registrationBoundMs?: number;
}

export async function startOwnerHost<F>(
  init: OwnerHostInit,
  factory: OwnerEngineFactory<F>,
  deps: OwnerHostDeps,
): Promise<OwnerHost> {
  // Refuse an invalid name before touching anything the caller passed (store-name.test.ts).
  validateStoreName(init.database);
  const report = deps.progress;
  if (report === undefined) return startHost(init, factory, deps);
  // Startup is bounded by its progress (connector.ts `ConnectorStatus`): each phase as it
  // begins, and within a phase every report of forward progress (task.ts `onProgress`: recovery's
  // yields and log frames), so a long recovery keeps reporting while one that waits does not.
  let phase = "acquiring storage";
  const stop = onProgress(() => {
    report(phase);
  });
  try {
    return await startHost(init, factory, {
      ...deps,
      progress: (next) => {
        phase = next;
        report(next);
      },
    });
  } finally {
    stop();
  }
}

async function startHost<F>(
  init: OwnerHostInit,
  factory: OwnerEngineFactory<F>,
  deps: OwnerHostDeps,
): Promise<OwnerHost> {
  const database = init.database;
  const protocol =
    typeof init.settings.protocol === "number" ? init.settings.protocol : PROTOCOL_VERSION;
  // A test overriding only `protocol` hosts a single-version owner (server.ts `minProtocol`).
  const minProtocol =
    typeof init.settings.minProtocol === "number"
      ? init.settings.minProtocol
      : typeof init.settings.protocol === "number"
        ? protocol
        : MIN_PROTOCOL_VERSION;
  const engineVersion =
    typeof init.settings.engine === "number" ? init.settings.engine : ENGINE_VERSION;
  const { appVersion, minAppVersion } = init.settings;
  // From the page, which watches the lock below while the owner starts.
  const ownerId = typeof init.settings.ownerId === "string" ? init.settings.ownerId : randomId();
  // Before anything that takes long: it also says that the page's lock is in use (election.ts).
  const aliveLock = await webLocks(deps.locks).request(ownerAliveLockName(database, ownerId), {});
  let acquired: Awaited<ReturnType<typeof acquireFenced<F>>>;
  let engine: OwnerEngine;
  deps.progress?.("acquiring storage");
  try {
    acquired = await acquireFenced(
      webLocks(deps.locks),
      ownerLockName(database),
      (remainingMs) => factory.openFence(database, { timeoutMs: remainingMs }),
      (fence) => {
        void Promise.resolve(factory.closeFence(fence)).catch((error: unknown) => {
          console.error("Owner acquisition release failed", error);
        });
      },
      {
        storeName: database,
        ...(deps.acquireTimeoutMs === undefined ? {} : { timeoutMs: deps.acquireTimeoutMs }),
      },
    );
  } catch (error) {
    aliveLock.release();
    deps.post({ t: "minnow:failed", error: toWireError(error) });
    throw error;
  }
  const { lock, fence } = acquired;
  // Startup awaits three times (engine open, host-lock steal, lock query). A newer owner may steal
  // the fence lock during any of them: after each, check, and if it was lost tear everything
  // down before serving anything (the handles first: only closing them stops this owner).
  let engineOpened: OwnerEngine | null = null;
  let hostLock: HeldLock | null = null;
  // Signals may change across the startup awaits; a fresh read avoids a stale flow narrowing.
  const fenceLost = () => lock.lost.aborted;
  const abandon = async (error: unknown): Promise<never> => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    let releasing = false;
    const mayCloseSession = () => !releasing;
    try {
      const closing = (async () => {
        if (engineOpened !== null) await engineOpened.close();
        if (mayCloseSession()) await factory.closeSession?.(fence);
      })();
      if (lock.lost.aborted) void closing.catch(() => undefined);
      else
        await Promise.race([
          closing,
          new Promise<void>((resolve) => {
            timer = setTimeout(resolve, STEP_DOWN_DRAIN_MS);
          }),
        ]);
    } catch (closeError) {
      console.error("Owner startup close failed", closeError);
    } finally {
      clearTimeout(timer);
    }
    releasing = true;
    try {
      // Reporting failure lets the connector stop this worker. Its lease must have completed
      // release first, including the abort-settle window on a failed engine open.
      await factory.closeFence(fence);
    } catch (releaseError) {
      console.error("Owner startup release failed", releaseError);
    }
    lock.release();
    aliveLock.release();
    hostLock?.release();
    deps.post({ t: "minnow:failed", error: toWireError(forRequest(error, "none")) });
    throw error;
  };
  deps.progress?.("opening the database");
  try {
    engine = await factory.open(fence, init.settings);
  } catch (error) {
    return abandon(error);
  }
  engineOpened = engine;
  if (fenceLost()) return abandon(new OwnershipLostError(0));

  // The host lock moves to the owner itself: the page held it only to serialize the election.
  // Held here, any death of the owner (terminate, crash, closed tab) frees it at once, so waiting
  // clients elect a successor (election.ts "Locks").
  deps.progress?.("taking the host lock");
  try {
    hostLock = await webLocks(deps.locks).request(hostLockName(database), { steal: true });
  } catch (error) {
    return abandon(error);
  }
  if (fenceLost()) return abandon(new OwnershipLostError(0));

  // The context id the platform gives this owner's host lock, for the broker's liveness check.
  const lockHolder =
    (await deps.locks.query?.().then(
      (state) =>
        (state.held ?? []).find((held) => held.name === hostLockName(database))?.clientId ?? null,
      () => null,
    )) ?? null;
  if (fenceLost()) return abandon(new OwnershipLostError(0));
  const heldHostLock = hostLock;

  // No await from here to `minnow:ready`: the lock checks above cover the whole startup.
  const epoch = factory.epochOf?.(fence) ?? 1;
  const idle = init.settings.transactionIdleTimeoutMs;
  // An owner that full storage fails serves at least this long, so owners that all fail the same
  // way do not replace each other in a loop. Meanwhile it answers each request with the failure,
  // typed. The page that starts the owners counts them (full-storage-timing.ts `RestartPace`).
  const serveForMs = typeof init.settings.serveForMs === "number" ? init.settings.serveForMs : 0;
  const server = new OwnerServer(engine, {
    onFatal: (error) => {
      const stepDown = () => {
        console.error("Owner fatal storage/write-path failure; stepping down", error);
        void stop("closing", true, true);
      };
      const wait = failedForSpace(error) ? readyAt + serveForMs - performance.now() : 0;
      if (wait <= 0) stepDown();
      else if (stopped === null) spaceStepDown = setTimeout(stepDown, wait);
    },
    healthError: () => factory.healthError?.(fence) ?? null,
    ownerId,
    epoch,
    build: init.build,
    protocol,
    minProtocol,
    engineVersion,
    ...(typeof appVersion === "number" ? { appVersion } : {}),
    ...(typeof minAppVersion === "number" ? { minAppVersion } : {}),
    makeWay: (successor) => {
      makeWay(successor);
    },
    ...(typeof idle === "number" ? { transactionIdleTimeoutMs: idle } : {}),
    ...(typeof init.settings.aliveIntervalMs === "number"
      ? { aliveIntervalMs: init.settings.aliveIntervalMs }
      : {}),
    watchLiveness: (name) => watchLock(deps.locks, name),
    lockHolder,
  });
  server.accept(init.clientPort);

  const readyAt = performance.now();
  let spaceStepDown: ReturnType<typeof setTimeout> | undefined;
  let stopped: Promise<void> | null = null;
  let broker: MessagePort | null = init.brokerPort;
  let retiringBroker: MessagePort | null = null;
  let instance: string | null = null;
  let confirmedInstance: string | null = null;
  let registrationError: OwnerUnreachableError | null = null;
  let registrationTimer: ReturnType<typeof setTimeout> | null = null;
  let registrationDeadline: ReturnType<typeof setTimeout> | null = null;
  /** Fails the registration in progress now (a broker this build cannot read), if any. */
  let failRegistration: ((reason: string) => void) | null = null;
  const clearRetiringBroker = () => {
    if (retiringBroker !== null) {
      // Detach without calling `.close()` (WebKit 26.6 SharedWorker quirk).
      retiringBroker.onmessage = null;
      retiringBroker = null;
    }
  };
  const cancelRegistration = () => {
    if (registrationTimer !== null) clearTimeout(registrationTimer);
    registrationTimer = null;
    if (registrationDeadline !== null) clearTimeout(registrationDeadline);
    registrationDeadline = null;
  };
  const fenced = () => stopped === null && !lock.lost.aborted && !heldHostLock.lost.aborted;
  const sendRegister = (port: MessagePort, target: string) => {
    try {
      port.postMessage({
        t: "register",
        v: BROKER_PROTOCOL,
        instance: target,
        db: database,
        ownerId,
        protocol,
        build: init.build,
        lockHolder,
      } satisfies BrokerMessage);
    } catch {
      // Detached/closed broker port: the retry timer or a replacement port handles recovery.
    }
  };
  const beginRegistration = (target: string, mismatch: string | null = null) => {
    cancelRegistration();
    instance = target;
    confirmedInstance = null;
    registrationError = null;
    const timeout = Math.max(1, deps.registrationTimeoutMs ?? BROKER_REQUEST_TIMEOUT_MS);
    const bound = Math.max(1, deps.registrationBoundMs ?? BROKER_REQUEST_BOUND_MS);
    let attempts = 0;
    const fail = (reason?: string) => {
      if (instance !== target || confirmedInstance === target || stopped !== null) return;
      if (!fenced()) {
        void stop("lockLost", false);
        return;
      }
      cancelRegistration();
      registrationError = new OwnerUnreachableError(
        reason ??
          `broker ${target} did not acknowledge registration within ${String(bound)} ms; reload if it is an older broker`,
      );
      console.error("Owner broker registration failed", registrationError);
      deps.post({ t: "minnow:failed", error: toWireError(registrationError) });
      // Do not strand a live, unreachable owner holding both locks after terminal failure.
      void stop("closing", true);
    };
    failRegistration = fail;
    if (mismatch !== null) {
      fail(mismatch);
      return;
    }
    // Independent of retries and repeated announcements, including a lost acknowledgement.
    registrationDeadline = setTimeout(fail, bound);
    const attempt = () => {
      registrationTimer = null;
      if (instance !== target || confirmedInstance === target || stopped !== null) return;
      // No await separates either fence check from register, on EVERY retry.
      if (!fenced()) {
        void stop("lockLost", false);
        return;
      }
      const wait = Math.min(timeout * 2 ** attempts++, bound);
      registrationTimer = setTimeout(attempt, wait);
      if (broker !== null) sendRegister(broker, target);
    };
    attempt();
  };
  const wireBroker = (port: MessagePort) => {
    port.onmessage = (event: MessageEvent) => {
      if (port !== broker) return;
      const message = event.data as BrokerMessage;
      if (message.t === "client") {
        if (stopped === null) server.accept(message.port);
        else message.port.close();
      } else if (message.t === "versionMismatch") {
        // The broker cannot read our register: fail now, not at the registration bound.
        failRegistration?.(
          brokerMismatchReason(message.supportedMin, message.supportedMax) ??
            `the broker refused this build's broker protocol ${String(BROKER_PROTOCOL)}`,
        );
      } else if (message.t === "instance") {
        if (!fenced()) return;
        const mismatch = brokerMismatchReason(
          message.supportedMin ?? message.v ?? BROKER_PROTOCOL,
          message.v ?? BROKER_PROTOCOL,
        );
        if (message.instance !== instance) {
          const replaced = instance !== null;
          // A broker this build cannot read would never acknowledge: fail at once without registering.
          beginRegistration(message.instance, mismatch);
          // In WebKit 26.6, when the SharedWorker is replaced under existing ports, the reattached
          // port can deliver this `instance` announcement yet drop subsequent outbound `register`
          // posts. Ask the host page for a fresh broker port immediately so registration settles
          // instead of timing out at 15 s.
          if (replaced && mismatch === null)
            deps.post({ t: "minnow:reattachBroker", instance: message.instance });
        } else if (mismatch === null && confirmedInstance !== instance) {
          // Freshly attached broker port announced the replacement instance we are registering
          // with: send immediately on the live port without resetting the registration deadline.
          sendRegister(port, message.instance);
        }
      } else if (
        message.t === "registrationAck" &&
        message.instance === instance &&
        message.db === database &&
        message.ownerId === ownerId &&
        fenced()
      ) {
        confirmedInstance = message.instance;
        cancelRegistration();
        clearRetiringBroker();
      }
    };
  };
  if (broker !== null) {
    wireBroker(broker);
    // The instance announcement precedes registration; an unacknowledged send proves nothing.
    // A broker announces its instance first on every port it accepts (broker.ts). One that never
    // does (a wedged SharedWorker, a port to nothing) would leave this owner holding both locks
    // while no other context can find it: that silence is bounded as a registration is, and ends
    // the same way (`minnow:failed`, then a step-down that releases both locks).
    const announceBound = Math.max(1, deps.registrationBoundMs ?? BROKER_REQUEST_BOUND_MS);
    registrationDeadline = setTimeout(() => {
      registrationDeadline = null;
      if (instance !== null || stopped !== null) return;
      if (!fenced()) {
        void stop("lockLost", false);
        return;
      }
      registrationError = new OwnerUnreachableError(
        `the broker did not announce itself within ${String(announceBound)} ms; reload if it is an older broker`,
      );
      console.error("Owner broker registration failed", registrationError);
      deps.post({ t: "minnow:failed", error: toWireError(registrationError) });
      void stop("closing", true);
    }, announceBound);
  }

  const skew = openChannel(skewChannelName(database));
  const brokersNamed = new Set<string>();

  let fenceClosing: Promise<FenceRelease> | null = null;
  const closeFence = () => {
    if (fenceClosing !== null) return fenceClosing;
    try {
      fenceClosing = Promise.resolve(factory.closeFence(fence));
    } catch (error) {
      fenceClosing = Promise.reject(error instanceof Error ? error : new Error(String(error)));
    }
    // A forced release may begin before the graceful path gets to await it.
    fenceClosing.catch(() => undefined);
    return fenceClosing;
  };
  const isReleasing = () => fenceClosing !== null;
  /** Only full storage ends an owner with its release clean. */
  const reportRelease = (message: string, error: unknown) => {
    console.error(quotaRefusal(error) === null ? message : COMMITS_LOST_CONTEXT, error);
  };
  const forceRelease = () => {
    void closeFence().catch((error: unknown) => {
      reportRelease("Forced owner release failed", error);
    });
  };
  /** Removes the locks' loss listeners when the owner lets them go. */
  const lossWatches: Array<() => void> = [];
  const stop = (reason: StepDown["reason"], graceful: boolean, fatal = false): Promise<void> => {
    if (stopped !== null) {
      if (!graceful) forceRelease();
      return stopped;
    }
    cancelRegistration();
    clearTimeout(spaceStepDown);
    const started = performance.now();
    const quiescence = graceful ? server.quiesce(reason) : null;
    if (!graceful) {
      const lost = factory.unsavedCommits?.(fence) ?? null;
      if (lost !== null) server.broadcastDiagnostic("maintenance", COMMITS_LOST_CONTEXT, lost);
      server.stepDown(reason);
    }
    const owes = () => factory.owesCommits?.(fence) ?? false;
    let telling: ReturnType<typeof setTimeout> | undefined;
    /** Only once no request can commit any more: `owes` stays false from then on. */
    const tellPage = () => {
      clearTimeout(telling);
      const owing = owes();
      deps.post({ t: "minnow:closing", owes: owing });
      if (owing) telling = setTimeout(tellPage, silenceTiming.tickMs);
    };
    stopped = (async () => {
      let failure: unknown;
      if (quiescence !== null) {
        let timer: ReturnType<typeof setTimeout> | undefined;
        let expire: () => void = () => undefined;
        const arm = (ms: number) => {
          clearTimeout(timer);
          timer = setTimeout(expire, ms);
        };
        try {
          await Promise.race([
            // A timed-out drain or a stolen fence may already have begun release. A late
            // continuation must not start another storage flush on that released lease.
            quiescence.drained.then(async () => {
              if (isReleasing()) return;
              tellPage();
              arm(STEP_DOWN_CLOSE_MS);
              try {
                await engine.close();
              } catch (error) {
                if (!fatal || !isFatalWriteFailure(error)) throw error;
                console.error("Owner fatal close reported write-path failure", error);
              }
              if (!isReleasing()) await factory.closeSession?.(fence);
            }),
            new Promise<never>((_, reject) => {
              expire = () => {
                reject(new Error("Owner drain did not settle"));
              };
              arm(STEP_DOWN_DRAIN_MS);
            }),
          ]);
        } catch (error) {
          failure = error;
          tellPage();
        } finally {
          clearTimeout(timer);
        }
      }
      // closeFence is the public lease.release adapter. In particular, do not swallow
      // ReleaseUnsettledError or terminate before its bounded abort-settle wait completes.
      try {
        if (graceful) {
          const report = await closeFence();
          if (
            report !== undefined &&
            "unsettled" in report &&
            typeof report.unsettled === "number" &&
            report.unsettled > 0
          )
            failure = new Error(
              `Lease release reported ${String(report.unsettled)} unsettled transaction(s)`,
            );
        } else forceRelease();
      } catch (error) {
        failure = error;
      }
      clearTimeout(telling);
      const refused = quotaRefusal(failure);
      const lost =
        refused ??
        (owes()
          ? forRequest(
              factory.healthError?.(fence) ?? failure ?? new OwnershipLostError(epoch),
              "unknown",
            )
          : null);
      if (failure !== undefined) reportRelease("Owner release failed", failure);
      if (fatal) {
        // Let queued error and maintenance diagnostic frames on client MessagePorts deliver before
        // stepDown / lock release / minnow:stopped trigger immediate host replacement.
        await new Promise<void>((resolve) => setTimeout(resolve, 0));
      }
      try {
        quiescence?.finish(failure);
      } catch (error) {
        failure = error;
        console.error("Owner could not report release", error);
      }
      if (reason === "superseded")
        await new Promise((resolve) => setTimeout(resolve, MAKES_WAY_NOTICE_MS));
      // The providers may keep their loss signals alive: the watches go with the locks.
      for (const unwatch of lossWatches.splice(0)) unwatch();
      lock.release();
      // First: a later owner in this context must not be taken for this one.
      aliveLock.release();
      heldHostLock.release();
      skew?.close();
      clearRetiringBroker();
      if (broker !== null) {
        try {
          broker.postMessage({
            t: "unregister",
            v: BROKER_PROTOCOL,
            db: database,
            ownerId,
          } satisfies BrokerMessage);
        } catch {
          // Ignore if the broker port is already detached/closed.
        }
        broker.close();
      }
      deps.post({
        t: "minnow:stopped",
        reason,
        stepDownMs: Math.round(performance.now() - started),
        ...(lost === null ? {} : { commitsLost: toWireError(lost) }),
        ...(failure === undefined || refused !== null ? {} : { unsettled: true }),
      });
    })();
    return stopped;
  };
  const makeWay = (successor: Successor): void => {
    const { clientId } = successor;
    skew?.postMessage({
      t: "makesWay",
      ...(clientId === undefined ? {} : { clientId }),
    } satisfies SkewSignal);
    void server.handOver(successor).then(() => stop("superseded", true));
  };

  /** Serves a client that shares no broker with this owner, on the channel it named. */
  const serveLink = ({ v, link }: Extract<SkewSignal, { t: "connect" }>) => {
    if (stopped !== null || typeof link !== "string") return;
    const channel = openChannel(link);
    if (channel === null) return;
    const port = new ChannelPort(channel, ownerId);
    if (!brokerVersionSupported(v)) {
      port.postMessage({
        t: "versionMismatch",
        v: BROKER_PROTOCOL,
        supportedMin: MIN_BROKER_PROTOCOL,
        supportedMax: BROKER_PROTOCOL,
      } satisfies LinkAnswer);
      port.close();
      return;
    }
    server.accept(port);
    port.postMessage({ t: "linked", v: BROKER_PROTOCOL, ownerId } satisfies LinkAnswer);
  };

  if (skew !== null)
    skew.onmessage = (event: MessageEvent) => {
      // Any page of the origin can post here: a message of another shape is not for this owner.
      const signal = event.data as SkewSignal | null;
      if (signal?.t === "connect") serveLink(signal);
      else if (signal?.t === "whoOwns") {
        // One that makes way is nobody's owner any more: the next one announces itself.
        if (server.successor !== null) return;
        skew.postMessage({
          t: "owner",
          protocol,
          minProtocol,
          build: init.build,
          engine: engineVersion,
          ownerId,
          epoch,
          minAppVersion: server.minAppVersion,
          answer: true,
          ...(broker === null ? { broker: null } : instance === null ? {} : { broker: instance }),
        } satisfies SkewSignal);
        // A client that a broker this owner never registered with turned away: this owner's own
        // broker may have died without a word (a crashed SharedWorker announces nothing on its
        // old ports). Ask the host page for a fresh port; whichever broker answers on it
        // announces itself and gets a registration. Once per instance named: a client of
        // another build names a broker this page's URL never reaches, each time it asks.
        if (
          typeof signal.broker === "string" &&
          instance !== null &&
          signal.broker !== instance &&
          !brokersNamed.has(signal.broker) &&
          fenced()
        ) {
          brokersNamed.add(signal.broker);
          deps.post({ t: "minnow:reattachBroker", instance: signal.broker });
        }
      } else if (
        signal?.t === "supersede" &&
        stopped === null &&
        server.successor === null &&
        [signal.protocol, signal.minProtocol, signal.engine].every(Number.isSafeInteger) &&
        (signal.engine > engineVersion || signal.minProtocol > protocol)
      ) {
        makeWay({
          protocol: signal.protocol,
          minProtocol: signal.minProtocol,
          engine: signal.engine,
          ...(typeof signal.clientId === "string" ? { clientId: signal.clientId } : {}),
        });
      }
    };

  lossWatches.push(
    followAbort(lock.lost, () => void stop("lockLost", false)),
    followAbort(heldHostLock.lost, () => void stop("lockLost", false)),
  );
  const unwatchHealth = factory.onFatalFailure?.(fence, (error) => {
    server.reportFatal(error, "write-path: background storage failure; stepping down");
  });
  if (unwatchHealth !== undefined) lossWatches.push(unwatchHealth);
  const unwatchFull = factory.watchFullStorage?.(fence, {
    full: (refusal) => server.reportStorageFull(refusal),
    // Its successor replays the log and writes again; this owner's memory holds refused rows.
    room: () => void stop("closing", true, true),
  });
  if (unwatchFull !== undefined) lossWatches.push(unwatchFull);

  // Announce this owner, now registered: a client connected to a previous owner (idle, its port
  // dead without a word) learns of the change at once and reconnects (connector.ts "Losing the
  // owner").
  // With its whole range, as `whoOwns` is answered: a tab whose range overlaps it must not read
  // the announcement as a newer, disjoint owner and supersede itself.
  skew?.postMessage({
    t: "owner",
    protocol,
    minProtocol,
    build: init.build,
    engine: engineVersion,
    ownerId,
    epoch,
    minAppVersion: server.minAppVersion,
  } satisfies SkewSignal);

  /**
   * A hidden page may be suspended, so its owner makes way for another page's. Not while it alone
   * has commits that storage refuses: it stays, and leaves as soon as there is room (`room`).
   */
  let hidden = false;
  const stepAside = async () => {
    await engine.flushPending().catch(() => undefined);
    if (hidden && (factory.unsavedCommits?.(fence) ?? null) === null) await stop("hidden", true);
  };

  const host: OwnerHost = {
    ownerId,
    server,
    engine,
    get registration() {
      return {
        instance,
        confirmed: stopped === null && instance !== null && confirmedInstance === instance,
        error: registrationError,
      };
    },
    lifecycle(event, platform) {
      if (stopped !== null) return;
      hidden = event === "hidden";
      const action = lifecycleAction(event, platform);
      if (action === "flush") void engine.flushPending().catch(() => undefined);
      else if (action === "stepDown") {
        if (factory.unsavedCommits === undefined) void stop("hidden", true);
        else void stepAside();
      } else if (action === "terminate")
        void stop(event === "freeze" ? "freeze" : "pagehide", true);
    },
    attachBroker(nextPort) {
      if (stopped !== null) {
        nextPort.close();
        return;
      }
      clearRetiringBroker();
      const previous = broker;
      broker = nextPort;
      confirmedInstance = null;
      if (previous !== null) {
        // Keep accepting forwarded client ports on the previous broker port until the new port
        // receives `registrationAck`, so clients routed during reattach are never dropped.
        // Never call `previous.close()` (WebKit 26.6 SharedWorker quirk).
        retiringBroker = previous;
        previous.onmessage = (event: MessageEvent) => {
          if (retiringBroker !== previous) return;
          const message = event.data as BrokerMessage;
          if (message.t === "client") {
            if (stopped === null) server.accept(message.port);
            else message.port.close();
          }
        };
      }
      wireBroker(nextPort);
      if (instance !== null && fenced()) {
        beginRegistration(instance);
      } else if (instance === null && fenced()) {
        // Bound the wait for the attached port's first `instance` announcement. If this port is
        // dead (for example a SharedWorker died between the page's port and the owner's port),
        // detach it without stepping a healthy owner down: other tabs then see `broker: null` in
        // `whoOwns` and connect over BroadcastChannel instead of waiting forever.
        cancelRegistration();
        const announceBound = Math.max(1, deps.registrationBoundMs ?? BROKER_REQUEST_BOUND_MS);
        registrationDeadline = setTimeout(() => {
          registrationDeadline = null;
          if (instance !== null || stopped !== null || broker !== nextPort) return;
          nextPort.onmessage = null;
          broker = null;
        }, announceBound);
      }
    },
    stop,
  };
  deps.post({ t: "minnow:ready", ownerId, durability: engine.durability });
  return host;
}

/**
 * The owner worker's entry: waits for `minnow:host`, starts the host, then relays the page's
 * lifecycle commands. `scope` is the worker's global scope.
 */
export function serveOwnerWorker<F>(
  scope: {
    onmessage: ((event: MessageEvent) => void) | null;
    postMessage(message: unknown): void;
  },
  factory: OwnerEngineFactory<F>,
  locks: WebLockManager,
): void {
  let host: Promise<OwnerHost> | null = null;
  let reported = false;
  const post = (status: OwnerHostStatus) => {
    if (status.t === "minnow:failed") reported = true;
    scope.postMessage(status);
  };
  scope.onmessage = (event: MessageEvent) => {
    const message = event.data as OwnerHostInit | OwnerHostCommand;
    if (message.t === "minnow:host") {
      host = startOwnerHost(message, factory, { locks, post });
      host.catch((error: unknown) => {
        if (!reported) post({ t: "minnow:failed", error: toWireError(error) });
      });
      return;
    }
    void host
      ?.then((started) => {
        if (message.t === "minnow:lifecycle") started.lifecycle(message.event, message.platform);
        else if (message.t === "minnow:broker") {
          if (started.attachBroker !== undefined) started.attachBroker(message.brokerPort);
          else message.brokerPort.close();
        } else if (message.t === "minnow:client") started.server.accept(message.clientPort);
        else void started.stop(message.reason ?? "closing", true);
      })
      .catch(() => {
        if (message.t === "minnow:broker") message.brokerPort.close();
        else if (message.t === "minnow:client") message.clientPort.close();
      }); // Startup already reported failure after releasing its lease.
  };
}
