/**
 * A queued writer's listener goes when the slot is handed to it (#84 round 3 review, P2: a
 * successful hand-off left it on the caller's signal, which kept every closed write path
 * reachable while the signal lived: 32 paths and 256 listeners on one caller). Law: the
 * listener's lifetime is the wait's (write/engine.ts `#takeSlot`).
 *
 * Round 4 (#84 round 4 review): every way out of the wait removes it, a close's rejection too
 * (eight closes with eight queued writers each left 56 listeners and all eight closed paths
 * reachable), and a write path whose open fails after it registered its commit listener removes
 * it from the signal it was added to (eight failed opens left eight on the caller's follower).
 *
 * #122 round 3: a Harness open joins its caller's signal (`Harness.signal`) with its own abort, and
 * releases that join when the open is refused and when its engine closes.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only listener count.
import { getEventListeners } from "node:events";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { runInNewContext } from "node:vm";
import { expect, it, vi } from "vitest";
import { ownedSignal } from "../signals.js";
import { StorageCore } from "./storage-core.js";
import { Harness } from "../write/test-support.js";
import { WritePathImpl } from "../write/engine.js";

it("closed writer paths collect across successful handoffs on one long-lived caller", async () => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const caller = new AbortController();
  const refs: Array<WeakRef<object>> = [];
  async function session(): Promise<void> {
    const core = await new StorageCore().open();
    refs.push(new WeakRef(core.harness.path));
    try {
      for (let i = 0; i < 8; i++) {
        const tx = await core.harness.path.begin();
        // Queued behind `tx`, then handed the slot when it rolls back.
        const pending = core.harness.path.begin({ signal: caller.signal });
        tx.rollback();
        (await pending).rollback();
      }
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }
  for (let i = 0; i < 32; i++) await session();
  const sample = async () => {
    for (let i = 0; i < 12; i++) {
      await new Promise((resolve) => setImmediate(resolve));
      gc();
    }
    return {
      // The engine listens on the caller's owned signal (next/signals.ts), not on the caller's.
      listeners:
        getEventListeners(caller.signal, "abort").length +
        getEventListeners(ownedSignal(caller.signal), "abort").length,
      paths: refs.filter((ref) => ref.deref() !== undefined).length,
    };
  };
  expect(await sample(), "while the caller's signal lives").toEqual({ listeners: 0, paths: 0 });
  caller.abort();
  expect(await sample()).toEqual({ listeners: 0, paths: 0 });
}, 120_000);

/** Forced collections, a turn apart. */
async function collect(gc: () => void): Promise<void> {
  for (let i = 0; i < 12; i++) {
    await new Promise((resolve) => setImmediate(resolve));
    gc();
  }
}

it("closed writer paths collect after a close rejects their queued writers", async () => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const caller = new AbortController();
  const refs: Array<WeakRef<object>> = [];
  async function session(): Promise<void> {
    const core = await new StorageCore().open();
    const path = core.harness.path;
    refs.push(new WeakRef(path));
    await path.begin();
    const waits = Promise.allSettled(
      Array.from({ length: 8 }, () => path.begin({ signal: caller.signal })),
    );
    await core.close();
    const outcomes = await waits;
    expect(outcomes.every((outcome) => outcome.status === "rejected")).toBe(true);
    expect(core.harness.governor.usedBytes).toBe(0);
  }
  for (let i = 0; i < 8; i++) await session();
  const sample = async () => {
    await collect(gc);
    return {
      listeners:
        getEventListeners(caller.signal, "abort").length +
        getEventListeners(ownedSignal(caller.signal), "abort").length,
      paths: refs.filter((ref) => ref.deref() !== undefined).length,
    };
  };
  expect(await sample(), "while the caller's signal lives").toEqual({ listeners: 0, paths: 0 });
  caller.abort();
  expect(await sample()).toEqual({ listeners: 0, paths: 0 });
}, 120_000);

it("a write path whose open fails late leaves no listener on its signal", async () => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const caller = new AbortController();
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const original = WritePathImpl.open;
  const open = vi.spyOn(WritePathImpl, "open").mockImplementation((input) =>
    original.call(WritePathImpl, {
      ...input,
      options: { ...input.options, signal: caller.signal },
    }),
  );
  try {
    for (let i = 0; i < 8; i++) {
      const h = new Harness();
      const failure = new Error("registration failed");
      // Refused after the engine is made (its commit listener added): the late failure path.
      vi.spyOn(h.governor, "registerPermanent").mockImplementation(() => {
        throw failure;
      });
      await expect(h.open()).rejects.toBe(failure);
      expect(h.governor.usedBytes).toBe(0);
    }
  } finally {
    open.mockRestore();
  }
  await collect(gc);
  expect({
    listeners:
      getEventListeners(caller.signal, "abort").length +
      getEventListeners(ownedSignal(caller.signal), "abort").length,
  }).toEqual({ listeners: 0 });
  caller.abort();
});

it("a harness open takes its caller's signal, and lets go of it however the open ends", async () => {
  const listeners = (signal: AbortSignal) =>
    getEventListeners(signal, "abort").length +
    getEventListeners(ownedSignal(signal), "abort").length;
  // A caller that has already given up: the open is refused with its reason, holding nothing.
  const stopped = new AbortController();
  const reason = new Error("open cancelled");
  stopped.abort(reason);
  const cancelled = new Harness();
  cancelled.signal = stopped.signal;
  await expect(cancelled.open()).rejects.toBe(reason);
  expect(cancelled.governor.usedBytes).toBe(0);
  // A live caller: refused late (after the engine listens), and opened then closed.
  const caller = new AbortController();
  for (let i = 0; i < 8; i++) {
    const h = new Harness();
    h.signal = caller.signal;
    const failure = new Error("registration failed");
    vi.spyOn(h.governor, "registerPermanent").mockImplementationOnce(() => {
      throw failure;
    });
    await expect(h.open()).rejects.toBe(failure);
    expect(listeners(caller.signal), "after a refused open").toBe(0);
    await h.open();
    expect(listeners(caller.signal), "while the engine is open").toBeGreaterThan(0);
    await h.close();
    expect(listeners(caller.signal), "after its close").toBe(0);
  }
  expect(caller.signal.aborted).toBe(false);
});
