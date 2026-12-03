/**
 * Code outside the engine gets a signal of its own, never one the engine listens on, and the
 * engine never listens on a signal such code was handed (next/signals.ts: `ioLink`, owned
 * signals). #84 round 4 review: a live decoder, an injected page-provider factory, a read and its
 * fallback (and their tasks), a replayable snapshot's `readInto` and an injected lock manager
 * were given owned signals; an injected lock holder's loss signal was listened on directly; the
 * simulated lock manager granted a request already aborted.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only listener count.
import { getEventListeners } from "node:events";
import { expect, it } from "vitest";
import { ownedController, ownedSignal } from "../signals.js";
import { ReadStep } from "../exec/read-step.js";
import { pauseIfDue, type TaskWork } from "../task.js";
import { ReadDeniedError, type SpaceReader } from "../access/space.js";
import { countingBudget } from "../storage/space-test-support.js";
import { ChunkReader } from "../page/reader.js";
import { SnapshotReplay, SnapshotSourcePrefix } from "../write/snapshot-source.js";
import { requestUntil } from "../storage/fence.js";
import { NativeAuthority } from "../storage/native-fence.js";
import { EMPTY_IDENTITY, nextIdentity } from "../storage/owner-identity.js";
import { SimLocks } from "../storage/sim-disk.js";
import type { HeldLock, LockManagerLike } from "../storage/fence.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { NativeLiveStore } from "../owner/live-store.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";
import type { ChunkReads } from "../exec/scan.js";

/** A promise and its resolve (`Promise.withResolvers` is past this build's lib). */
function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

/** An engine-owned signal: one the engine may listen on. */
const owned = (signal: AbortSignal | undefined): boolean =>
  signal !== undefined && ownedSignal(signal) === signal;

it("a live decoder's signal is its own: a nested read leaves no engine listener on it", async () => {
  const owner = await publicOwner(),
    waiting = new ProtocolClient();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const pending = new MinnowDatabaseClient(waiting, { ready: Promise.resolve() });
  const started = deferred();
  let listeners = -1,
    ended = false,
    exact = false;
  const store = db.liveQuery("SELECT 1 AS id", [], {
    async decode(result, signal) {
      const read = pending.query("SELECT 2", [], { signal }).catch((e: unknown) => {
        exact = e === signal.reason;
      });
      listeners = getEventListeners(signal, "abort").length;
      started.resolve();
      await read;
      ended = signal.aborted;
      return result.rows();
    },
  });
  try {
    const unsubscribe = store.subscribe(() => undefined);
    await started.promise;
    unsubscribe();
    await store.close();
    expect(ended, "the decoder's signal aborted at teardown").toBe(true);
    expect(exact, "the nested read ended with its reason").toBe(true);
    expect(listeners, "engine listeners on the decoder's signal").toBe(0);
  } finally {
    waiting.close();
    await store.close();
    await owner.close();
  }
  expect(NativeLiveStore.clientUsedBytes(owner.client)).toBe(0);
  expect(owner.core.harness.governor.usedBytes).toBe(0);
});

it("a decoder's signal kept past its decode is followed as itself by a later query", async () => {
  // #84 round 5 review, P2: once decode returned, its target no longer aborted with the live
  // query, yet a query given that target was cancelled with the live query's statement, with the
  // target itself live (no reason). Outward state and the engine's reading must agree.
  const owner = await publicOwner(),
    waiting = new ProtocolClient();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const pending = new MinnowDatabaseClient(waiting, { ready: Promise.resolve() });
  let kept: AbortSignal | null = null;
  const decoded = deferred();
  const store = db.liveQuery("SELECT 1 AS id", [], {
    decode(result, signal) {
      kept = signal;
      decoded.resolve();
      return result.rows();
    },
  });
  try {
    const unsubscribe = store.subscribe(() => undefined);
    await decoded.promise;
    // The decoder has returned and its result is installed.
    await new Promise((resolve) => setImmediate(resolve));
    const signal = kept as AbortSignal | null;
    if (signal === null) throw new Error("decoded");
    const later = pending.query("SELECT 2", [], { signal }).then(
      () => "served",
      (error: unknown) => error,
    );
    expect(waiting.pendingCount, "the later query waits for a connection").toBe(1);
    unsubscribe();
    await store.close();
    await new Promise((resolve) => setImmediate(resolve));
    const outcome = await Promise.race([later, Promise.resolve("pending")]);
    if (signal.aborted) expect(outcome, "the signal's own reason").toBe(signal.reason);
    else expect(outcome, "a live signal's query is not cancelled").toBe("pending");
    expect(waiting.pendingCount, "still waiting").toBe(signal.aborted ? 0 : 1);
  } finally {
    waiting.close();
    await store.close();
    await owner.close();
  }
  expect(NativeLiveStore.clientUsedBytes(owner.client)).toBe(0);
  expect(owner.core.harness.governor.usedBytes).toBe(0);
});

it("a read and its fallback each get a target of their own, their tasks' too", async () => {
  const budget = countingBudget(Infinity),
    caller = ownedController();
  const targets: AbortSignal[] = [],
    taskTargets: Array<AbortSignal | undefined> = [];
  const step = new ReadStep(budget, new AbortController().signal);
  const pages = {
    read(
      _refs: unknown,
      options: { signal: AbortSignal; once?: boolean; task?: { signal?: AbortSignal } },
    ) {
      targets.push(options.signal);
      taskTargets.push(options.task?.signal);
      if (options.once === true) return Promise.reject(new ReadDeniedError(16));
      return Promise.resolve({ bytes: [], release: () => undefined });
    },
  } as unknown as SpaceReader;
  (
    await step.reader(pages).read([], {
      once: true,
      budget,
      signal: caller.signal,
      task: { signal: caller.signal },
    })
  ).release();
  await step.closed;
  expect(targets, "the read, then its fallback").toHaveLength(2);
  expect(new Set(targets).size, "one target per call").toBe(2);
  expect(targets.filter(owned), "owned targets handed out").toEqual([]);
  expect(taskTargets.filter((signal) => signal === caller.signal || owned(signal))).toEqual([]);
});

it.each(["primary", "fallback"])(
  "a read whose pacing task alone is cancelled fails with the task's reason (%s)",
  async (mode) => {
    // #84 round 5 review, P2: the task's target followed only the step's and the caller's
    // signals, so both reads succeeded; main rejected them with the task's reason.
    const budget = countingBudget(Infinity);
    const step = new ReadStep(budget, new AbortController().signal);
    const task = new AbortController();
    const reason = new Error("pacing task ended");
    let reads = 0;
    const pages = {
      async read(_refs: unknown, options: { task?: TaskWork }) {
        reads++;
        if (mode === "fallback" && reads === 1) throw new ReadDeniedError(1);
        task.abort(reason);
        await pauseIfDue(options.task);
        return { bytes: [], release: () => undefined };
      },
    } as unknown as SpaceReader;
    const result = await step
      .reader(pages)
      .read([], { task: { signal: task.signal }, budget, once: true })
      .then(
        (lease) => {
          lease.release();
          return "served";
        },
        (error: unknown) => error,
      );
    await step.closed;
    expect(reads).toBe(mode === "fallback" ? 2 : 1);
    expect(result, "the task's reason").toBe(reason);
    expect(budget.used, "held after the read").toBe(0);
  },
);

it("an injected page-provider factory gets a target per stored group, released with it", async () => {
  // #84 round 5 review, P2: a target per open, kept until the scan's teardown, left 128
  // listeners on the scan's signal in a 16,384-row scan with at most two readers open.
  const core = await new StorageCore(256).open();
  let snapshot: { release(): void } | undefined;
  try {
    await core.execute("CREATE TABLE t(id int PRIMARY KEY, v text)");
    await core.execute("INSERT INTO t SELECT i, 'row' || i FROM generate_series(1, 16384) i");
    await core.harness.path.quiesce();
    const pin = core.harness.path.pin();
    snapshot = pin;
    const targets: AbortSignal[] = [];
    let opens = 0,
      closes = 0,
      openPeak = 0,
      listenerPeak = 0,
      scanSignal: AbortSignal | undefined;
    const reads: ChunkReads = {
      async open(pages, chunk, options) {
        opens++;
        if (options.signal !== undefined) {
          targets.push(options.signal);
          // The scan's own signal, which each target follows.
          scanSignal = ownedSignal(options.signal);
          listenerPeak = Math.max(listenerPeak, getEventListeners(scanSignal, "abort").length);
        }
        if (options.task?.signal !== undefined) targets.push(options.task.signal);
        openPeak = Math.max(openPeak, opens - closes);
        const reader = await ChunkReader.open(pages, chunk, options);
        const close = reader.close.bind(reader);
        reader.close = () => {
          closes++;
          close();
        };
        return reader;
      },
    };
    const run = core.prepare("SELECT id, v FROM t ORDER BY v").execute({
      snapshot: pin,
      statement: null,
      parameters: [],
      statementTime: 0n,
      governor: core.harness.governor,
      spill: core.spill,
      queryId: 20,
      sequences: null,
      sequenceSession: null,
      returning: "atExecuted",
      reads,
    } as never);
    let rows = 0;
    for (let frame; (frame = await run.results.next()) !== null;) {
      rows += frame.payload.rowCount;
      frame.release();
    }
    await run.delivered;
    expect(rows).toBe(16384);
    expect(targets.length).toBeGreaterThan(0);
    expect(targets.filter(owned), "owned targets handed to the factory").toEqual([]);
    expect(closes, "every reader closed").toBe(opens);
    expect(opens, "readers over several groups").toBeGreaterThan(8);
    // One target per open group: never more than the readers open at once.
    expect(listenerPeak, "targets alive on the scan's signal").toBeLessThanOrEqual(openPeak);
    if (scanSignal === undefined) throw new Error("the scan's signal");
    expect(getEventListeners(scanSignal, "abort").length, "after the scan").toBe(0);
  } finally {
    snapshot?.release();
    await core.close();
  }
  expect(core.harness.governor.usedBytes).toBe(0);
});

it("a snapshot source's read gets a target of its own and keeps its destination charged until it settles", async () => {
  const started = deferred(),
    finish = deferred();
  const budget = countingBudget(Infinity),
    caller = new AbortController();
  let observed: AbortSignal | undefined;
  const replay = new SnapshotReplay(
    {
      byteLength: 1,
      async readInto(_offset: number, destination: Uint8Array, signal: AbortSignal) {
        observed = signal;
        started.resolve();
        await finish.promise;
        destination[0] = 1;
      },
    },
    budget,
    caller.signal,
  );
  const next = replay.next().catch((e: unknown) => e);
  await started.promise;
  caller.abort(new Error("source closed"));
  const held = budget.used;
  const close = replay.close();
  finish.resolve();
  expect(await next).toBe(caller.signal.reason);
  await close;
  expect(owned(observed), "an owned target handed to readInto").toBe(false);
  expect(held, "the destination stays charged while the read runs").toBe(130);
  expect(budget.used).toBe(0);
});

it("verifying a snapshot's prefix again gives each read a target of its own", async () => {
  // #84 round 5 review, P2: a retried load's prefix verification handed the source the load's
  // own signal; the replay's reads already got targets of their own.
  const prefix = new SnapshotSourcePrefix(64),
    budget = countingBudget(Infinity);
  const scope = ownedController(),
    targets: AbortSignal[] = [];
  const input = {
    byteLength: 64,
    readInto(_offset: number, destination: Uint8Array, signal: AbortSignal) {
      targets.push(signal);
      destination.fill(4);
      return Promise.resolve();
    },
  };
  const replay = new SnapshotReplay(input, budget, scope.signal, prefix);
  try {
    await replay.next();
  } finally {
    await replay.close();
  }
  await prefix.verify(input, budget, scope.signal);
  await prefix.verify(input, budget, scope.signal);
  expect(targets, "the replay's read, then one per verification").toHaveLength(3);
  expect(new Set(targets).size, "one target per read").toBe(3);
  expect(targets.filter(owned), "owned targets handed out").toEqual([]);
  expect(budget.used, "held after").toBe(0);
});

it("an injected lock manager's request gets a target of its own", async () => {
  const caller = new AbortController();
  let target: AbortSignal | undefined;
  const lock: HeldLock = { lost: new AbortController().signal, release: () => undefined };
  const locks: LockManagerLike = {
    request(_name, options) {
      target = options.signal;
      return Promise.resolve(lock);
    },
  };
  expect(await requestUntil(locks, "test", Date.now() + 60_000, 60_000, false, caller.signal)).toBe(
    lock,
  );
  expect(owned(target)).toBe(false);
});

it("an injected holder's loss is observed without a listener on its signal", () => {
  const provider = new AbortController();
  const lock: HeldLock = { lost: provider.signal, release: () => undefined };
  const authority = new NativeAuthority(
    { request: () => Promise.resolve(lock) },
    "test",
    nextIdentity(EMPTY_IDENTITY, true),
    lock,
  );
  const listeners = getEventListeners(provider.signal, "abort").length;
  // A listener of the provider's that stops the event cannot hide the loss.
  provider.signal.addEventListener("abort", (event) => event.stopImmediatePropagation());
  provider.abort();
  expect(authority.lost.aborted).toBe(true);
  expect(() => authority.guard()).toThrow();
  authority.release();
  expect(listeners, "engine listeners on the provider's signal").toBe(0);
});

it.each([false, true])(
  "the simulated lock manager refuses a request already aborted (contended: %s)",
  async (contended) => {
    const locks = new SimLocks();
    const holder = contended ? await locks.request("test", {}) : undefined;
    const work = locks.request("test", { signal: AbortSignal.abort(new Error("cancelled")) }).then(
      (lock) => {
        lock.release();
        return "granted";
      },
      (e: unknown) => (e as Error).name,
    );
    const early = await Promise.race([
      work,
      new Promise((resolve) => setImmediate(() => resolve("pending"))),
    ]);
    holder?.release();
    expect(early).toBe("AbortError");
    expect(await work).toBe("AbortError");
  },
);
