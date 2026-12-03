/**
 * Cancellation through linked and shared signals (next/signals.ts), from the #84 review.
 *
 * Laws (next/signals.ts, R23's pipeline contract):
 * - cancellation does not depend on a link's listener running: an earlier listener of the source
 *   that stops the event's propagation, or aborts another source first, still ends the work with
 *   the first source's own reason (in the read-step, which shares the native composite, at once);
 * - a link leaves no listener on its sources on any exit path, a synchronous refusal included;
 * - work that recurs within a statement (a wait, an admission, a window refill, a page read)
 *   composes no native signal per recurrence.
 */
import { expect, it } from "vitest";
import type { ByteBudget, ReadLease, SpaceReader } from "../access/space.js";
import { scopedGrant } from "../exec/late-fetch.js";
import { ReadStep } from "../exec/read-step.js";
import { Governor, GrowthObserverReentryError, type Grant } from "../memory/governor.js";
import { PrepaidQueryGovernor } from "../owner/prepaid-query.js";
import { RegistryImages } from "../owner/registry-images.js";
import {
  ioLink,
  linkSignals,
  ownedSignal,
  sharedSignal,
  signalIdentity,
  withLinkedSignal,
} from "../signals.js";
import { DATA_ALIGN } from "../storage/contract.js";
import {
  makeRetirementInventory,
  RETIREMENT_OWNER_BYTES,
} from "../storage/retirement-inventory.js";
import { ReaderMemo } from "../access/reader-memo.js";
import { MemoryReads } from "../write/memory-read.js";
import { StatementImpl } from "../write/transaction.js";
import { countListeners } from "./abort-listeners.test-support.js";

/** The abort listeners now on each signal `tracked` has seen (`countListeners`). */
const counters = new WeakMap<AbortSignal, () => number>();
function tracked(controller: AbortController): AbortController {
  counters.set(controller.signal, countListeners(controller.signal));
  return controller;
}
const listeners = (signal: AbortSignal): number => {
  const count = counters.get(signal);
  if (count === undefined) throw new Error("an untracked signal");
  return count();
};

/** Counts `AbortSignal.any` while `work` runs. */
async function composites(work: () => Promise<void> | void): Promise<number> {
  const any = AbortSignal.any.bind(AbortSignal);
  let count = 0;
  AbortSignal.any = (signals: AbortSignal[]) => {
    count++;
    return any(signals);
  };
  try {
    await work();
  } finally {
    AbortSignal.any = any;
  }
  return count;
}

const unlimited: ByteBudget = { allocate: () => true, free: () => undefined };

it.each(["ordinary", "stopped", "nested"] as const)(
  "a read-step page read ends with the caller's reason at once (%s)",
  async (mode) => {
    const a = tracked(new AbortController()),
      b = tracked(new AbortController()),
      reason = new Error("caller"),
      other = new Error("cleanup");
    // An earlier listener of the step's signal that stops propagation, or aborts the read's own
    // signal first (#84 review, P1: the read then returned its lease, or the cleanup's reason).
    if (mode === "stopped")
      a.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), {
        once: true,
      });
    if (mode === "nested") a.signal.addEventListener("abort", () => b.abort(other), { once: true });
    const step = new ReadStep(unlimited, a.signal);
    let io: AbortSignal | undefined;
    let end!: () => void;
    const gate = new Promise<void>((resolve) => (end = resolve));
    const pages = {
      peek: () => null,
      read: async (_refs: unknown, options: { signal?: AbortSignal }) => {
        io = options.signal;
        await gate;
        return { bytes: [], release: () => undefined } as unknown as ReadLease;
      },
    } as unknown as SpaceReader;
    const pending = step
      .reader(pages)
      .read([], { budget: unlimited, signal: b.signal })
      .then(
        () => "resolved",
        (error: unknown) => error,
      );
    a.abort(reason);
    expect(io?.aborted, "the I/O's signal is aborted at once").toBe(true);
    const first = await Promise.race([
      pending,
      new Promise((resolve) => setImmediate(() => resolve("still pending"))),
    ]);
    end();
    expect(first, "the caller's own reason, before a task turn").toBe(reason);
    expect(await pending).toBe(reason);
    await step.closed;
    expect(listeners(a.signal) + listeners(b.signal), "nothing left on the sources").toBe(0);
  },
);

it("a link aborts when an earlier listener of its source stops the abort event", () => {
  const a = tracked(new AbortController()),
    b = tracked(new AbortController()),
    reason = new Error("first");
  a.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), {
    once: true,
  });
  const linked = linkSignals([a.signal, b.signal]);
  a.abort(reason);
  // Its listener is on the source's owned signal, a target of the engine's own, which the native
  // abort marks before the source's listeners run (#84 round 2 review, P1).
  expect(linked.signal.aborted, "the link aborted").toBe(true);
  expect(linked.signal.reason).toBe(reason);
  expect(() => linked.check()).toThrow(reason);
  linked.release();
  expect(listeners(a.signal) + listeners(b.signal)).toBe(0);
});

it("a link takes the first aborted source's reason when one aborts another", () => {
  const a = tracked(new AbortController()),
    b = tracked(new AbortController()),
    reason = new Error("first"),
    other = new Error("cleanup");
  a.signal.addEventListener("abort", () => b.abort(other), { once: true });
  const linked = linkSignals([a.signal, b.signal]);
  a.abort(reason);
  expect(linked.signal.reason).toBe(reason);
  linked.release();
});

it("withLinkedSignal checks the sources before it returns and gives back a late value", async () => {
  const a = tracked(new AbortController()),
    reason = new Error("late");
  a.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), {
    once: true,
  });
  let disposed = 0;
  let release!: (value: number) => void;
  const pending = withLinkedSignal(
    [a.signal, tracked(new AbortController()).signal],
    () => new Promise<number>((resolve) => (release = resolve)),
    () => {
      disposed++;
    },
  ).catch((error: unknown) => error);
  a.abort(reason);
  release(1);
  expect(await pending).toBe(reason);
  expect(disposed, "the late value is given back").toBe(1);
  expect(listeners(a.signal)).toBe(0);
});

it("each I/O consumer gets a target of its own, which stopping cannot keep from another", () => {
  // #84 round 3 review, P2: two readers handed one target, the first stopping its abort event,
  // kept the second's cancellation from running (its lane stayed busy, 4,096 B charged).
  const caller = new AbortController();
  const first = ioLink(caller.signal);
  const second = ioLink(caller.signal);
  expect(first.signal, "two consumers, two targets").not.toBe(second.signal);
  expect(first.signal, "never the engine's own signal").not.toBe(ownedSignal(caller.signal));
  first.signal.addEventListener("abort", (event) => {
    event.stopImmediatePropagation();
  });
  let firstHeard = 0;
  let secondHeard = 0;
  first.signal.addEventListener("abort", () => firstHeard++);
  second.signal.addEventListener("abort", () => secondHeard++);
  // An engine wait given a target back follows its owned follower, which aborts exactly when the
  // target does; the work it belongs to is the owned signal it came from (#84 round 6 review, P2:
  // following the parent itself outlived the target's link).
  expect(signalIdentity(first.signal)).toBe(ownedSignal(caller.signal));
  expect(ownedSignal(first.signal), "an owned follower of its own").not.toBe(
    ownedSignal(caller.signal),
  );
  const reason = new Error("caller");
  caller.abort(reason);
  expect([first.signal.reason, second.signal.reason]).toEqual([reason, reason]);
  expect(firstHeard, "stopped on the first target").toBe(0);
  expect(secondHeard, "the second consumer heard the abort").toBe(1);
  first.release();
  second.release();
  // Released before the abort: the engine's forwarding listener is gone.
  const later = new AbortController();
  const released = ioLink(later.signal);
  released.release();
  later.abort(reason);
  expect(released.signal.aborted, "a released target is no longer forwarded").toBe(false);
});

it("a shared composite is one per tuple and has the native semantics", () => {
  const a = tracked(new AbortController()),
    b = tracked(new AbortController()),
    c = tracked(new AbortController());
  expect(sharedSignal([a.signal, b.signal])).toBe(sharedSignal([a.signal, b.signal]));
  expect(sharedSignal([a.signal, c.signal])).not.toBe(sharedSignal([a.signal, b.signal]));
  expect(sharedSignal([a.signal, b.signal, c.signal])).toBe(
    sharedSignal([a.signal, b.signal, c.signal]),
  );
  a.signal.addEventListener("abort", (event) => event.stopImmediatePropagation(), {
    once: true,
  });
  const reason = new Error("shared");
  const shared = sharedSignal([a.signal, b.signal]);
  a.abort(reason);
  expect(shared.reason).toBe(reason);
  expect(listeners(a.signal) + listeners(b.signal), "no listener on the sources").toBe(0);
});

it("a scoped sort grant's repeated waits compose nothing and leave no listener", async () => {
  const a = tracked(new AbortController()),
    other = tracked(new AbortController());
  const grant = scopedGrant(
    {
      makeRoom: (_bytes: number, signal?: AbortSignal) => {
        signal?.throwIfAborted();
        return Promise.resolve(true);
      },
      borrow: (_bytes: number, signal?: AbortSignal) => {
        signal?.throwIfAborted();
        return Promise.resolve({ repay: () => undefined });
      },
    } as unknown as Grant,
    0,
  );
  const count = await composites(async () => {
    for (let i = 0; i < 128; i++) {
      await grant.makeRoom?.(1, a.signal);
      (await grant.borrow(1, a.signal)).repay();
    }
  });
  other.abort(17);
  await expect(grant.borrow(1, other.signal)).rejects.toBe(17);
  // One: the caller signal's owned signal, made once (next/signals.ts `ownedSignal`).
  expect(count, "composites over 256 waits").toBeLessThanOrEqual(1);
  expect(listeners(a.signal)).toBe(0);
});

it("a scoped sort grant's synchronous refusals leave no listener", async () => {
  const a = tracked(new AbortController()),
    governor = new Governor(4 << 20),
    base = await governor.admit({ label: "growth", minimumBytes: 0, spillable: true });
  const scoped = scopedGrant(base, 0),
    reasons: unknown[] = [],
    pending: Array<Promise<unknown>> = [];
  // The real grant refuses a mutator inside a read-only growth observer, synchronously.
  governor.observeGrowth(base, () => {
    for (const wait of [() => scoped.makeRoom?.(1, a.signal), () => scoped.borrow(1, a.signal)]) {
      try {
        pending.push(
          Promise.resolve(wait()).catch((error: unknown) => {
            reasons.push(error);
          }),
        );
      } catch (error) {
        reasons.push(error);
      }
    }
  });
  try {
    for (let i = 0; i < 32; i++) expect(base.tryGrow(1)).toBe(true);
    await Promise.all(pending);
    expect(reasons).toHaveLength(64);
    expect(reasons.every((error) => error instanceof GrowthObserverReentryError)).toBe(true);
    expect(listeners(a.signal), "listeners left by 64 refusals").toBe(0);
  } finally {
    governor.observeGrowth(base, null);
    scoped.close();
    base.close();
  }
  expect(governor.usedBytes).toBe(0);
});

it("overlapping image reads refused at once leave no listener", async () => {
  const parent = tracked(new AbortController()),
    caller = tracked(new AbortController());
  let end!: () => void;
  const gate = new Promise<void>((resolve) => (end = resolve));
  let held = 0;
  const images = new RegistryImages({
    rootId: 1,
    signal: parent.signal,
    charge: {
      allocate: (bytes: number) => ((held += bytes), true),
      free: (bytes: number) => {
        held -= bytes;
      },
    },
    catalog: { table: () => ({ id: 1, schemaVersion: 1, columns: [] }) },
    directory: {
      put: () => Promise.resolve(),
      get: async () => {
        await gate;
        return false;
      },
    },
  } as never);
  const ref = await images.append(1, null, { batch: { length: 1, columns: [] }, row: 0 } as never);
  const first = images.readRowImages(ref, caller.signal).catch(() => undefined);
  try {
    for (let i = 0; i < 64; i++)
      await expect(
        Promise.resolve().then(() => images.readRowImages(ref, caller.signal)),
      ).rejects.toThrow();
    expect(listeners(caller.signal), "listeners left by 64 refused reads").toBeLessThanOrEqual(1);
  } finally {
    end();
    await first;
  }
  await images.close();
  expect(held).toBe(0);
  expect(listeners(caller.signal)).toBe(0);
});

it("a memo entry whose snapshot watch fails leaves no listener", async () => {
  let used = 0,
    attempts = 0;
  const a = tracked(new AbortController()),
    budget: ByteBudget = {
      allocate: (bytes) => ((used += bytes), true),
      free: (bytes) => {
        used -= bytes;
      },
    },
    memo = new ReaderMemo(budget, a.signal);
  const fault = new Error("snapshot was released during registration");
  const reads = new MemoryReads({
    rowCount: 1,
    column: () => ({ type: { kind: "int32" } }),
    resident: () => null,
    publishedRoot: () => ({ offset: 0, length: 10 }),
    check: () => undefined,
    watch: () => {
      attempts++;
      throw fault;
    },
  } as never);
  try {
    for (let i = 0; i < 32; i++)
      await expect(
        Promise.resolve().then(() =>
          reads.hint(
            { columns: [1], chunk: 0, startRow: 0, maxRows: 1, targetBytes: 1024 },
            { budget, pages: {} as never, signal: a.signal, readers: memo },
          ),
        ),
      ).rejects.toBe(fault);
  } finally {
    memo.close();
  }
  expect(used).toBe(0);
  expect(attempts).toBe(32);
  expect(listeners(a.signal), "listeners left by 32 failed watches").toBe(0);
});

it("a statement's memory waits compose once per pair of its signals", async () => {
  const a = tracked(new AbortController()),
    b = tracked(new AbortController()),
    c = tracked(new AbortController()),
    reason = { done: true };
  const statement = new StatementImpl({ undo: [], catalog: {} } as never, 1, {
    signal: a.signal,
  } as never);
  let waited: AbortSignal | undefined;
  const count = await composites(() => {
    // Alternating executors: the pair changes back and forth (#84 review: the last-pair cache
    // composed on every switch).
    for (let i = 0; i < 130; i++) {
      statement.waitSignal = i % 2 === 0 ? b.signal : c.signal;
      waited = statement.memoryWait()?.signal;
    }
  });
  c.abort(reason);
  expect(waited?.reason).toBe(reason);
  expect(count, "composites over 130 waits and two pairs").toBeLessThanOrEqual(2);
});

it("a native query's repeated admissions compose no signal per admission", async () => {
  const governor = new Governor(4 << 20),
    root = tracked(new AbortController()),
    caller = tracked(new AbortController());
  const metadata = await governor.admit({ label: "meta", minimumBytes: 65536, spillable: true }),
    source = await governor.admit({ label: "source", minimumBytes: 0, spillable: true });
  const query = new PrepaidQueryGovernor({
    governor,
    metadata,
    source,
    signal: root.signal,
  } as never);
  try {
    const count = await composites(async () => {
      for (let i = 0; i < 64; i++) {
        const share = await query.admit({
          label: "recipe",
          minimumBytes: 16,
          spillable: false,
          signal: caller.signal,
        });
        expect(share.allocate(16)).toBe(true);
        share.free(16);
        share.close();
      }
    });
    expect(count, "composites over 64 admissions").toBeLessThanOrEqual(1);
    expect(listeners(caller.signal)).toBe(0);
  } finally {
    await query.close();
    metadata.close();
    source.close();
  }
  expect(governor.usedBytes).toBe(0);
});

it("a retirement cursor's window refills compose once, not per refill", async () => {
  let held = RETIREMENT_OWNER_BYTES,
    reads = 0;
  const budget: ByteBudget = {
    allocate: (bytes) => ((held += bytes), true),
    free: (bytes) => {
      held -= bytes;
    },
  };
  const inventory = makeRetirementInventory(
    {
      owner: {},
      read: (_handle: unknown, _position: unknown, window: Uint8Array) => {
        const view = new DataView(window.buffer);
        view.setFloat64(0, DATA_ALIGN * reads, true);
        view.setFloat64(8, 1, true);
        reads++;
        return Promise.resolve({ bytes: 16, position: { remaining: 32 - reads } });
      },
      dispose: () => Promise.resolve(),
      finished: () => undefined,
    } as never,
    1,
    32,
    budget,
  );
  const a = tracked(new AbortController()),
    cursor = inventory.cursor({ budget, signal: a.signal });
  try {
    const count = await composites(async () => {
      while (await cursor.next({ signal: a.signal })) {
        // Every refill reads one window.
      }
    });
    expect(reads).toBe(32);
    expect(count, "composites over 32 refills").toBeLessThanOrEqual(1);
  } finally {
    await cursor.close();
    await inventory.release();
  }
  expect(held).toBe(0);
});
