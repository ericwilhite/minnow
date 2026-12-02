/**
 * Signals that end when any of several end, without an `AbortSignal.any` per read, step or row.
 *
 * Node links every `AbortSignal.any` result to its sources as a dependant and drops it through a
 * FinalizationRegistry whose callback walks all of a source's dependants each time one is
 * collected: on one long-lived source (a statement's signal) that is quadratic in the number of
 * composites, and it runs as a task of its own. One composite per read made a 24 MiB GROUP BY run
 * tasks of 2-6 s (401,034 composites on one signal; PR #81's review, A-1). Two forms replace it:
 *
 * - `sharedSignal(sources)`: the native composite's follower (`Follower`), made once per distinct
 *   tuple of sources and reused while they live. It aborts with the reason of the source that
 *   aborted first, once the sources' listeners have run, and work holds no listener on the
 *   sources. For sources that outlive the work: a statement's, a root's, a registry's.
 * - `linkSignals(sources)`: for a tuple with a source made per call (a controller the work owns
 *   for that call), where a shared composite would be one per call again. An ordinary controller
 *   with one listener per source, removed by `release()` when the work ends. A listener can be
 *   kept from running (an earlier listener of the source stops the event's propagation), so the
 *   work does not depend on it: `check()` reads the sources themselves, and the work calls it at
 *   each await boundary and before it returns (#84 review, P1).
 *
 * Neither ever listens on a signal that code outside the engine also listens on (#84 round 2
 * review, P1: a caller's listener, or an I/O's, that stops the event's propagation kept an engine
 * listener on the same signal from running, so a read or an admission stayed queued and a
 * cancelled preparation reported success). Main never did: it listened on its own
 * `AbortSignal.any` composites, separate event targets, which the native abort marks aborted
 * before any listener of their source runs. So:
 *
 * - A source the engine did not make (a caller's) is followed by one engine-owned signal,
 *   `ownedSignal`, made once per such signal (so once per statement), and every engine listener
 *   goes on that. It follows a native composite, on which the engine never listens (`Follower`).
 *   Signals the engine makes for itself are owned already (`ownedController`).
 * - I/O and other foreign code get `ioLink`: a target of its own for each consumer (an ordinary
 *   controller, not a native composite), which the engine never listens on. An owned signal is
 *   never handed out itself: owned marks who may listen, so a reader handed one could stop a
 *   later engine listener on it (#84 round 3 review, P1: a page reader stopped its read's own
 *   signal and borrowed through a scoped grant with it, which then never woke). An engine wait
 *   given such a target back follows the owned signal it came from (`ownedSignal`), with no
 *   composite. One target per consumer, not one per signal: two readers handed the same target,
 *   one stopping the event, kept the other's cancellation from running (#84 round 3 review, P2).
 */

const NONE = (): void => undefined;

/** Signals only engine code listens on: those it made (`ownedController`, `ownedSignal`). */
const OWNED = new WeakSet<AbortSignal>();
/** The owned follower of each foreign signal (`ownedSignal`), and what aborts it. */
const ownedOf = new WeakMap<AbortSignal, Follower>();
/** The owned follower of each I/O target (`ioLink`): aborted exactly when the target is. */
const followed = new WeakMap<AbortSignal, AbortSignal>();
/** The owned signal each I/O target was linked to (`signalIdentity`). */
const parents = new WeakMap<AbortSignal, AbortSignal>();

/** An `AbortController` whose signal only engine code listens on (see the module doc). */
export function ownedController(): AbortController {
  const controller = new AbortController();
  OWNED.add(controller.signal);
  return controller;
}

/**
 * An owned signal that follows a native composite (`AbortSignal.any`), and the composite. The
 * engine never listens on a composite: Node keeps a composite with an abort listener in a
 * module-level set (`gcPersistentSignals`) while its sources may still abort, so a listener there
 * whose closure reaches a source (a lease holds its lock, whose loss signal is the source; a
 * client holds its request, which holds the caller's signal) keeps itself, the source and all it
 * reaches alive for good once its holder is abandoned (#84 round 8 review, P1: abandoned
 * simulated leases kept 3.16 GB in `crash-sweep-native`, 24/24 abandoned protocol clients were
 * kept). The composite's one listener reaches the follower's controller only weakly, so engine
 * listeners sit on the follower, a plain signal nothing global keeps: an abandoned graph is
 * collected, its source with it, and Node then drops the composite. The follower is aborted with
 * the composite's reason when the composite's abort event runs, after the sources' listeners: a
 * source's listener that stops the event's propagation cannot keep it from running, as the
 * composite is a separate event target. Its controller lives as long as it does (`controllers`),
 * and once it is collected its listener leaves the composite (`unfollow`).
 *
 * So a follower lives only while every signal it follows, or the follower itself, is reachable
 * (`ownedOf` and the `sharedSignal` slots are keyed by the sources). Hold one of them for as long
 * as a listener on the follower must run: one that holds neither is never aborted, where Node
 * kept a listened-on composite while its sources could abort. Every engine site keeps the
 * followed signal, or removes its listener through the same signal (#84 round 9 review, P3;
 * `testing/cancel-after-gc.test.ts`).
 */
interface Follower {
  readonly signal: AbortSignal;
  /** Keeps the composite while the follower lives (its sources and Node keep it too). */
  readonly composite: AbortSignal;
}

/** Each follower's controller, kept while the follower is: the composite reaches it weakly. */
const controllers = new WeakMap<AbortSignal, AbortController>();

/**
 * Removes a collected follower's listener from its composite, which Node then lets go: with the
 * listener left, Node kept every composite while its sources lived (#84 round 4 review: 32
 * retired transactions over 32 call signals kept 1,024 pairs). It reaches the composite only
 * weakly: a registry keeps what it holds until its target is collected, and an aborted
 * composite's reason may reach the follower (a write path's `WritePathClosedError` reaches the
 * path, its session, its lease and the cached follower of its own signal), which then was never
 * collected, and every abandoned database with it (`rstar-sessions-generated` grew past 5.9 GB,
 * r8 1.7 GB). Unaborted, the composite stays alive while it has the listener (Node's
 * `gcPersistentSignals`); aborted, Node has removed the listener already.
 */
const unfollow = new FinalizationRegistry<{
  readonly composite: WeakRef<AbortSignal>;
  readonly listener: (event: Event) => void;
}>(({ composite, listener }) => {
  composite.deref()?.removeEventListener("abort", listener);
});

function follower(sources: readonly AbortSignal[]): Follower {
  const controller = ownedController();
  controllers.set(controller.signal, controller);
  const composite = AbortSignal.any([...sources]);
  if (composite.aborted) controller.abort(composite.reason);
  else {
    // Reaches the controller weakly and nothing else: not `composite`'s sources, not the work.
    const ref = new WeakRef(controller);
    const listener = (event: Event): void => {
      ref.deref()?.abort((event.target as AbortSignal).reason);
    };
    composite.addEventListener("abort", listener, { once: true });
    unfollow.register(controller.signal, { composite: new WeakRef(composite), listener });
  }
  return { signal: controller.signal, composite };
}

/**
 * An engine-owned signal that aborts with `signal`: `signal` itself when the engine made it, else
 * one follower per signal, reused (`Follower`). A listener of `signal` that stops the event's
 * propagation cannot keep it from ending (see the module doc). Keep `signal` or the result
 * reachable while a listener on the result must run (`Follower`).
 */
export function ownedSignal(signal: AbortSignal): AbortSignal {
  if (OWNED.has(signal)) return signal;
  // An I/O target the engine handed out, given back: the owned signal it follows.
  const source = followed.get(signal);
  if (source !== undefined) return source;
  let owned = ownedOf.get(signal);
  if (owned === undefined) {
    owned = follower([signal]);
    ownedOf.set(signal, owned);
  }
  return owned.signal;
}

/**
 * Runs `listener` once when `signal` aborts, from its owned signal (`ownedSignal`), and returns
 * what removes it. For a loss signal a provider hands the engine: the provider may keep that
 * signal alive after a voluntary release, so the holder removes its listener when it lets go, or
 * the listener keeps the closed holder reachable (#84 round 5 review, P2).
 */
export function followAbort(signal: AbortSignal, listener: () => void): () => void {
  const owned = ownedSignal(signal);
  owned.addEventListener("abort", listener, { once: true });
  return () => {
    owned.removeEventListener("abort", listener);
  };
}
/**
 * The work a signal belongs to: for an I/O target (`ioLink`), the owned signal it was linked to;
 * otherwise its owned signal. Targets handed to sibling consumers of one piece of work (the
 * readers of a stored group's columns) have the same identity, so batching that compares signals
 * keeps them together while each keeps a target of its own (#84 round 6 review, P2).
 */
export function signalIdentity(signal: AbortSignal | undefined): AbortSignal | undefined {
  if (signal === undefined) return undefined;
  return parents.get(signal) ?? ownedSignal(signal);
}
/** An I/O target (`ioLink`): pass `signal` to the consumer, `release()` once it is done. */
export interface IoLink {
  readonly signal: AbortSignal;
  /** Removes the engine's listener that forwards the abort (idempotent). */
  readonly release: () => void;
}

/** `ownedSignal(signal)`, or undefined without a signal: for an optional caller's signal. */
export function ownedOrNone(signal: AbortSignal | null | undefined): AbortSignal | undefined {
  return signal === undefined || signal === null ? undefined : ownedSignal(signal);
}

/**
 * The signal to hand to one consumer outside the engine (I/O, a page reader, a hook) for work
 * under `signal`: an ordinary controller of its own, aborted with `signal`'s reason by one engine
 * listener on `signal`'s owned signal, removed by `release()`. The engine never listens on it, so
 * whatever the consumer does with its abort event (stopping its propagation included) cannot keep
 * an engine listener from running, nor another consumer's. Handed back to the engine, it is
 * followed through the owned signal (`ownedSignal`).
 */
export function ioLink(signal: AbortSignal): IoLink {
  const owned = ownedSignal(signal);
  const controller = new AbortController();
  // The engine's view of this target: an owned signal of its own that aborts exactly when the
  // target does (both by `forward`), so a consumer that keeps the target and hands it back is
  // followed as the target behaves: with `owned` while linked, never once released (#84 round 6
  // review, P2: a target bound while linked followed `owned` after its release, and one bound
  // after its release was looked up again at cleanup, leaving its listener behind).
  const follower = ownedController();
  followed.set(controller.signal, follower.signal);
  parents.set(controller.signal, owned);
  // The target first, then its follower: an engine listener on the follower that reads the
  // target (`linkSignals`' check of its sources) finds it aborted. The target's own listeners
  // cannot keep the follower's from running: they are separate event targets.
  // Released, it no longer coalesces with its parent's other readers, and keeps no reference to
  // the parent or a later abort reason (#84 round 7 review, P2: 64 released targets kept their
  // former parents and those parents' 64 KiB reasons alive).
  const unparent = (): void => {
    parents.delete(controller.signal);
  };
  if (owned.aborted) {
    controller.abort(owned.reason);
    follower.abort(owned.reason);
    return { signal: controller.signal, release: unparent };
  }
  const forward = (): void => {
    controller.abort(owned.reason);
    follower.abort(owned.reason);
  };
  owned.addEventListener("abort", forward, { once: true });
  let released = false;
  return {
    signal: controller.signal,
    release: () => {
      if (released) return;
      released = true;
      owned.removeEventListener("abort", forward);
      unparent();
    },
  };
}

export interface LinkedSignal {
  /**
   * Aborted when a source aborts and its listener runs, or when `check()` finds a source aborted,
   * with the reason of the first aborted source in `sources` order. Pass it to waits and I/O.
   */
  readonly signal: AbortSignal;
  /** Throws the first aborted source's reason (in `sources` order), read from the sources. */
  readonly check: () => void;
  /** Removes the listeners on the sources (idempotent). Call it when the work ends. */
  readonly release: () => void;
}

/** The first aborted source in order, or undefined. */
function firstAborted(signals: readonly AbortSignal[]): AbortSignal | undefined {
  for (const source of signals) if (source.aborted) return source;
  return undefined;
}

/** `signals` joined (see the module doc); one signal is followed by its owned signal. */
export function linkSignals(signals: readonly AbortSignal[]): LinkedSignal {
  const [only] = signals;
  if (only !== undefined && signals.length === 1)
    return { signal: ownedSignal(only), check: () => only.throwIfAborted(), release: NONE };
  const controller = ownedController();
  const abort = (): void => {
    const source = firstAborted(signals);
    if (source !== undefined && !controller.signal.aborted) controller.abort(source.reason);
  };
  const check = (): void => {
    const source = firstAborted(signals);
    if (source === undefined) return;
    abort();
    throw source.reason;
  };
  if (firstAborted(signals) !== undefined) {
    abort();
    return { signal: controller.signal, check, release: NONE };
  }
  // Each listener goes on the source's owned signal, never on a foreign source itself.
  const listening: AbortSignal[] = [];
  let released = false;
  const listener = (): void => {
    abort();
    release();
  };
  function release(): void {
    if (released) return;
    released = true;
    for (const source of listening) source.removeEventListener("abort", listener);
    listening.length = 0;
  }
  try {
    for (const source of signals) {
      const owned = ownedSignal(source);
      owned.addEventListener("abort", listener, { once: true });
      listening.push(owned);
    }
  } catch (error) {
    release();
    throw error;
  }
  return { signal: controller.signal, check, release };
}

/** Runs `work` under `signals` linked (`linkSignals`) and releases the link once its result
 * settles or `work` throws. The outcome is checked against the sources before it is returned: a
 * value that arrives after a source aborted is given to `dispose` (a loan repaid) and the first
 * aborted source's reason is thrown. */
export function withLinkedSignal<T>(
  signals: readonly AbortSignal[],
  work: (signal: AbortSignal) => Promise<T>,
  dispose?: (value: T) => void,
): Promise<T> {
  const linked = linkSignals(signals);
  let result: Promise<T>;
  try {
    linked.check();
    result = work(linked.signal);
  } catch (error) {
    linked.release();
    // A source's reason passes through unchanged, whatever it is (a primitive included).
    // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors
    return Promise.reject(error);
  }
  return result.then(
    (value) => {
      linked.release();
      try {
        linked.check();
      } catch (error) {
        dispose?.(value);
        throw error;
      }
      return value;
    },
    (error: unknown) => {
      linked.release();
      linked.check();
      throw error;
    },
  );
}

/** A tuple's slot: its composite's follower once made, and the slots of the tuples it is a
 * prefix of. */
interface SharedSlot {
  composite?: Follower;
  deeper?: WeakMap<AbortSignal, SharedSlot>;
}

/** Composites by their sources, in order (`sharedSignal`). Weak: a tuple's composite lives while
 * all its sources do, and while the cache does. */
export type SharedSignalCache = WeakMap<AbortSignal, SharedSlot>;

/** A cache of composites of its own, for work with a shorter life than its sources (a
 * transaction's pairs of its signal and its calls' signals). */
export function sharedSignalCache(): SharedSignalCache {
  return new WeakMap();
}

/** The module's cache: composites of sources that outlive the work. */
const shared: SharedSignalCache = new WeakMap();

/**
 * The native composite of `signals` (`AbortSignal.any`), made once per distinct tuple and reused
 * while its sources live (see the module doc). Only for sources that outlive the work: a source
 * made per call makes a composite per call. One signal is followed by its owned signal
 * (`ownedSignal`), so an engine wait on the result never listens on a foreign signal.
 */
export function sharedSignal(
  signals: readonly AbortSignal[],
  cache: SharedSignalCache = shared,
): AbortSignal {
  const [first] = signals;
  if (first === undefined) throw new RangeError("sharedSignal needs a source");
  // Already aborted: the first aborted source's reason, in argument order, whatever a cached
  // composite of the tuple recorded earlier (#84 round 2 review, P2: a pair reused after both its
  // sources aborted gave the reason of the one that aborted first in time).
  const aborted = firstAborted(signals);
  if (aborted !== undefined) {
    const ended = AbortSignal.abort(aborted.reason);
    OWNED.add(ended);
    return ended;
  }
  if (signals.length === 1) return ownedSignal(first);
  let slot: SharedSlot | undefined = cache.get(first);
  if (slot === undefined) {
    slot = {};
    cache.set(first, slot);
  }
  for (let k = 1; k < signals.length; k++) {
    const source = signals[k];
    if (source === undefined) throw new RangeError("sharedSignal needs every source");
    const level: WeakMap<AbortSignal, SharedSlot> = (slot.deeper ??= new WeakMap());
    let next: SharedSlot | undefined = level.get(source);
    if (next === undefined) {
      next = {};
      level.set(source, next);
    }
    slot = next;
  }
  slot.composite ??= follower(signals);
  return slot.composite.signal;
}

/** `sharedSignal` as a `LinkedSignal`, for code written against links: nothing to release. */
export function sharedLink(signals: readonly AbortSignal[]): LinkedSignal {
  const signal = sharedSignal(signals);
  return { signal, check: () => signal.throwIfAborted(), release: NONE };
}
