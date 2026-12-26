/**
 * A lock's loss signal belongs to the lock's provider and holder, code outside the engine: the
 * built-in adapters hand out plain signals the engine follows through their owned signals, and an
 * engine holder that lets its lock go removes its loss listener (#84 round 5 review, P2: the
 * simulated and Web Locks adapters handed out owned loss signals, so a provider wrapper's
 * listener and the engine's shared a target; the connector's host watch gave the Web Locks
 * service an owned signal; and 24 voluntary releases of a memory lease or a native authority left
 * 24 listeners on a provider's still-live loss signal and 24 closed holders reachable). Law:
 * next/signals.ts (no engine listener on a signal code outside the engine holds; work releases its
 * links when it ends) and storage/fence.ts `HeldLock`.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only listener count.
import { getEventListeners } from "node:events";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the lifetime check.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the lifetime check.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { watchLock } from "../owner/web-locks.js";
import { webLocks, type WebLockManager } from "../web-locks.js";
import { ownedSignal, sharedSignal } from "../signals.js";
import type { HeldLock, LockManagerLike } from "../storage/fence.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { NativeAuthority } from "../storage/native-fence.js";
import { EMPTY_IDENTITY, nextIdentity } from "../storage/owner-identity.js";
import { SimBackend, SimDisk, SimLocks } from "../storage/sim-disk.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;

/** Whether the engine may listen on `signal` (it is its own owned signal). */
const owned = (signal: AbortSignal): boolean => ownedSignal(signal) === signal;

it("the host watch gives the Web Locks service a signal of its own", () => {
  let observed: AbortSignal | undefined;
  const locks = {
    request(_name: string, options: { signal?: AbortSignal }) {
      observed = options.signal;
      return Promise.resolve();
    },
  } as unknown as WebLockManager;
  const watch = watchLock(locks, "host");
  watch.stop();
  if (observed === undefined) throw new Error("the watch's request");
  expect(observed.aborted, "stopped").toBe(true);
  expect(owned(observed), "an owned signal handed to the service").toBe(false);
});

it.each(["simulation", "web"] as const)(
  "a %s lock's loss signal is the holder's: a provider wrapper's target gets no engine listener",
  async (mode) => {
    const service: LockManagerLike =
      mode === "simulation"
        ? new SimLocks()
        : webLocks({
            request: (_name: string, _options: unknown, granted: () => Promise<void>) =>
              Promise.resolve().then(granted),
          } as unknown as WebLockManager);
    const held = await service.request("demo", {});
    expect(owned(held.lost), "an owned loss signal handed out").toBe(false);
    const before = getEventListeners(held.lost, "abort").length;
    const authority = new NativeAuthority(
      service,
      "demo",
      nextIdentity(EMPTY_IDENTITY, true),
      held,
    );
    try {
      expect(getEventListeners(held.lost, "abort").length - before, "engine listeners").toBe(0);
    } finally {
      authority.release();
    }
  },
);

const HOLDERS = ["memory lease", "simulated lease", "native authority"] as const;

it.each(HOLDERS)("a %s let go voluntarily leaves its provider's loss signal", async (holder) => {
  // The provider keeps its loss signal alive after a voluntary release, as it may.
  const provider = new AbortController();
  let released = 0;
  const locks = {
    request: () =>
      Promise.resolve<HeldLock>({
        lost: provider.signal,
        release: () => {
          released++;
        },
      }),
    query: () => Promise.resolve([]),
  } as unknown as SimLocks;
  const memory = new MemoryBackend({ locks });
  const sim = new SimBackend(new SimDisk(), "handle", { locks });
  const refs: Array<WeakRef<object>> = [];
  const cycle = async (): Promise<void> => {
    const lease =
      holder === "memory lease"
        ? await memory.acquire({})
        : holder === "simulated lease"
          ? await sim.acquire({})
          : new NativeAuthority(
              locks,
              "demo",
              nextIdentity(EMPTY_IDENTITY, true),
              await locks.request("demo", {}),
            );
    refs.push(new WeakRef(lease));
    await lease.release();
  };
  for (let i = 0; i < 24; i++) await cycle();
  for (let i = 0; i < 12; i++) {
    await new Promise((resolve) => setImmediate(resolve));
    gc();
  }
  expect(released, "locks released").toBe(24);
  expect(getEventListeners(provider.signal, "abort"), "listeners on the provider's signal").toEqual(
    [],
  );
  expect(
    getEventListeners(ownedSignal(provider.signal), "abort").length,
    "engine listeners left on its follower",
  ).toBe(0);
  expect(refs.filter((ref) => ref.deref() !== undefined).length, "holders reachable").toBe(0);
});

it.each(HOLDERS)("a %s abandoned without a release is collected", async (holder) => {
  // #84 round 8 review, P1: a holder follows its lock's loss signal (`followAbort`), and its
  // listener reaches that signal (the holder keeps its lock). On a native composite Node kept
  // such a listener for good (`gcPersistentSignals`), and with it every holder abandoned at a
  // simulated power loss: `crash-sweep-native` reached 3.16 GB (main 0.3 GB). Each lock's loss
  // signal here is one only its holder keeps, as an abandoned owner's is.
  const locks = {
    request: () =>
      Promise.resolve<HeldLock>({ lost: new AbortController().signal, release: () => undefined }),
    query: () => Promise.resolve([]),
  } as unknown as SimLocks;
  const refs: Array<WeakRef<object>> = [];
  // A backend refuses a second lease while one is held: each abandoned lease has its own.
  const abandon = async (): Promise<void> => {
    const lease =
      holder === "memory lease"
        ? await new MemoryBackend({ locks }).acquire({})
        : holder === "simulated lease"
          ? await new SimBackend(new SimDisk(), "handle", { locks }).acquire({})
          : new NativeAuthority(
              locks,
              "demo",
              nextIdentity(EMPTY_IDENTITY, true),
              await locks.request("demo", {}),
            );
    refs.push(new WeakRef(lease));
  };
  for (let i = 0; i < 24; i++) await abandon();
  for (let i = 0; i < 12; i++) {
    await new Promise((resolve) => setImmediate(resolve));
    gc();
  }
  expect(refs.filter((ref) => ref.deref() !== undefined).length, "holders reachable").toBe(0);
});

it.each(["owned", "shared"] as const)(
  "a follower (%s) whose source aborts with a reason that reaches the source is collected",
  async (kind) => {
    // #84 round 9: the registry that removes a collected follower's listener held its composite
    // strongly, and an aborted composite holds its reason. A write path's signal ends with a
    // `WritePathClosedError` that reaches the path, its session and lease, and the cached
    // follower of that signal, so the follower was never collected and every closed database
    // stayed (`rstar-sessions-generated` past 5.9 GB). Each reason here reaches its source.
    const refs: Array<WeakRef<object>> = [];
    // In a function of its own, so the test's suspended frame keeps no case alive.
    const follow = (): void => {
      const source = new AbortController(),
        other = new AbortController();
      const reason = { payload: new Uint8Array(1 << 20), source, other };
      refs.push(new WeakRef(reason));
      if (kind === "owned") ownedSignal(source.signal);
      else sharedSignal([source.signal, other.signal]);
      source.abort(reason);
    };
    for (let i = 0; i < 24; i++) follow();
    for (let i = 0; i < 12; i++) {
      await new Promise((resolve) => setImmediate(resolve));
      gc();
    }
    expect(refs.filter((ref) => ref.deref() !== undefined).length, "reasons reachable").toBe(0);
  },
);
