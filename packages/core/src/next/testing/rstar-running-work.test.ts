/**
 * A statement holding the writer turn waits beside the writer's own running work while other work
 * of the writer is queued for growth, and is decided once that running work ends.
 *
 * Law (R* PR 2, per-work release; lead ruling 2026-11-24; GOVERNOR-WAIT-POLICY point 5,
 * next/memory/README.md "Running work"): what the writer holds is finite while its own work runs
 * (that work ends and returns it, and its end wakes the queue), so a request beside it is not
 * refused for what the writer keeps then; once the running work ends, the request is decided
 * exactly (served, or 53200), never left waiting for an unrelated event.
 *
 * A merge holds the publish lock (its root's write is
 * held back, inside its running window). A
 * flush, still writing its groups, waits in the governor for metadata growth
 * (`tuning.flushMetadataBytes`) that cannot fit beside the statement's memory.
 */
import { afterEach, expect, it } from "vitest";
import { Governor, GovernorStallError, type Grant } from "../memory/governor.js";
import { WriteCredits } from "../write/credits.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rules,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";
import { gatedBackend } from "./gated-storage.fixture.js";

const MiB = 1 << 20;
const PENDING = Symbol("pending");
const within = <T>(work: Promise<T>, ms: number) =>
  Promise.race([
    work,
    new Promise<typeof PENDING>((resolve) => {
      setTimeout(() => {
        resolve(PENDING);
      }, ms);
    }),
  ]);
function resolvable(): { promise: Promise<void>; resolve: () => void } {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((settle) => {
    resolve = settle;
  });
  return { promise, resolve };
}

afterEach(() => {
  Governor.stallAfterMs = null;
  WriteCredits.observeComplete = null;
});

it("waits beside the writer's running merge while its flush's growth is queued, then decides", async () => {
  Governor.stallAfterMs = 4_000;
  const paused = resolvable();
  const resume = resolvable();
  let holdMerge = false;
  let flushExtra = 0;
  const h = new Harness("strict", "memory", 2, undefined, {
    merges: { mode: "manual", fanIn: 2 },
    flushMetadataBytes: () => flushExtra,
  });
  // Its root's publication is slow: a merge that waits for storage is work that runs.
  Object.defineProperty(h, "backend", {
    value: gatedBackend(h.backend, "publish", () => {
      if (!holdMerge) return Promise.resolve();
      holdMerge = false;
      paused.resolve();
      return resume.promise;
    }),
  });
  const governor = new Governor(32 * MiB);
  Object.defineProperty(h, "governor", { value: governor });
  let watching = false;
  const waits: string[] = [];
  WriteCredits.observeComplete = (step) => {
    if (watching) waits.push(step.label);
  };
  const path = await h.open();
  const held: Grant[] = [];
  let merge: Promise<void> | null = null;
  const writes: Array<Promise<unknown>> = [];
  try {
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
          })
        ).id ?? 0;
    });
    let id = 0;
    // Two level-0 runs: a merge is due.
    for (let k = 0; k < 6; k++)
      await autocommit(path, (s) =>
        s.table(t).insert(batch(ints([id++]), texts(["w".repeat(1000)])), null),
      );
    await path.quiesce();
    // The merge runs and is held with the publish lock (running work).
    holdMerge = true;
    merge = path.runMaintenance();
    await paused.promise;
    expect(path.maintenanceState.merging, "the merge is running").toBe(true);
    // Memory the statement will hold: all that is free now.
    held.push(
      await governor.admit({
        label: "statement query",
        minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
        spillable: false,
      }),
    );
    // The statement takes the writer turn at once: no other writer holds it.
    const begun = await within(path.begin(), 1_000);
    if (begun === PENDING) throw new Error("the writer turn is not free at once");
    const tx = begun;
    const statement = tx.statement({ rules });
    // The statement's rows freeze the live memtable of committed rows, so its flush starts and,
    // writing its groups, waits in the governor for 14 MiB of metadata (more than the writer's
    // idle credit, and more than the statement leaves). (The flush was started by autocommit
    // inserts before: each insert's commit then waited for its buffers behind that flush with the
    // writer turn held, so `begin()` got the turn only once the test-only stall watcher rejected
    // the commit's wait, and the flush's own wait raced the same watcher: #86 r4 CI.)
    flushExtra = 14 * MiB;
    watching = true;
    for (let k = 0; k < 8 && waits.length === 0; k++) {
      const wrote = statement.table(t).insert(batch(ints([id++]), texts(["f".repeat(1000)])), null);
      writes.push(Promise.resolve(wrote).catch((error: unknown) => error));
      // One write at a time: a row that waits ends the loop (the expectations below say why).
      if ((await within(Promise.resolve(wrote), 200)) === PENDING) break;
    }
    flushExtra = 0;
    expect(waits, "the flush waits in the governor").toContain("complete grow write path metadata");
    expect(path.maintenanceState.flushes, "while writing its groups").toBeGreaterThan(0);

    try {
      const lent = statement.writerHoldings();
      if (lent === null) throw new Error("a writable statement holds the writer turn");
      const request = governor
        .admitGroup({
          label: "statement request",
          includesProgress: true,
          grants: [{ label: "statement request", minimumBytes: MiB, spillable: false }],
          holdings: () => ({ grants: [...held], lent }),
        })
        .then(
          (grants) => {
            for (const grant of grants) grant.close();
            return "served" as const;
          },
          (error: unknown) => error,
        );
      // The merge is the writer's own work, running: what the writer holds is finite.
      expect(await within(request, 500), "beside running work it waits").toBe(PENDING);
      resume.resolve();
      const decided = await within(request, 3_000);
      expect(decided, "decided by the merge's end, not the stall watcher").not.toBeInstanceOf(
        GovernorStallError,
      );
      // The merge ends; its end decides the request again, exactly: the flush, served first,
      // can never be served beside the statement's memory, and nor can anything it asks.
      expect(decided).toMatchObject({
        name: "MemoryAdmissionError",
        sqlState: "53200",
      });
      for (const grant of held.splice(0)) grant.close();
      expect(await within(merge, 5_000), "the merge completes").not.toBe(PENDING);
      // The statement's rows are written once the flush is served (none ended by the watcher).
      for (const outcome of await Promise.all(writes))
        expect(outcome, "the statement's rows").not.toBeInstanceOf(Error);
    } finally {
      statement.rollback();
      tx.rollback();
    }
    await path.quiesce();
    // No waiter anywhere was ended by the stall watcher: a stalled flush or merge fails the path.
    expect(path.failure).toBeNull();
  } finally {
    resume.resolve();
    for (const grant of held.splice(0)) grant.close();
    await merge;
    await h.close();
  }
  expect(governor.usedBytes).toBe(0);
}, 60_000);

it("refuses at once, never stalls, while a merge waits in preparation beside a writing flush", async () => {
  // Limit of the running count (`flushesWriting + merging − queued`, write/engine.ts): a merge
  // waiting for its credit (before `#merging`) is queued but not counted as running, so beside a
  // flush that writes its groups the count reaches 0 and the writer's holdings count as staying.
  // The request then takes PR 1's answer: refused with 53200 at once, never a wait that stalls.
  Governor.stallAfterMs = 4_000;
  const paused = resolvable();
  const resume = resolvable();
  let holdFlush = false;
  let mergeExtra = 0;
  const h = new Harness("strict", "memory", 2, undefined, {
    merges: { mode: "manual", fanIn: 2 },
    beforeFlushPublish: () => {
      if (!holdFlush) return Promise.resolve();
      holdFlush = false;
      paused.resolve();
      return resume.promise;
    },
    mergeCreditBytes: () => mergeExtra,
  });
  const governor = new Governor(32 * MiB);
  Object.defineProperty(h, "governor", { value: governor });
  let watching = false;
  const waits: string[] = [];
  WriteCredits.observeComplete = (step) => {
    if (watching) waits.push(step.label);
  };
  const path = await h.open();
  const held: Grant[] = [];
  let merge: Promise<void> | null = null;
  const writes: Array<Promise<unknown>> = [];
  try {
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
          })
        ).id ?? 0;
    });
    let id = 0;
    for (let k = 0; k < 6; k++)
      await autocommit(path, (s) =>
        s.table(t).insert(batch(ints([id++]), texts(["w".repeat(1000)])), null),
      );
    await path.quiesce();
    // A flush starts and is held writing its groups (running work, not queued).
    holdFlush = true;
    const flush = { started: false };
    void paused.promise.then(() => {
      flush.started = true;
    });
    for (let k = 0; k < 6 && !flush.started; k++) {
      const wrote = autocommit(path, (s) =>
        s.table(t).insert(batch(ints([id++]), texts(["f".repeat(1000)])), null),
      );
      writes.push(wrote.catch((error: unknown) => error));
      await within(wrote, 200);
    }
    await paused.promise;
    // Memory the statement will hold: all that is free now.
    held.push(
      await governor.admit({
        label: "statement query",
        minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
        spillable: false,
      }),
    );
    // The merge waits in the governor for its credit (more than the writer and the statement
    // leave), in its preparation.
    mergeExtra = 12 * MiB;
    watching = true;
    merge = path.runMaintenance();
    for (let i = 0; i < 300 && waits.length === 0; i++)
      await new Promise((resolve) => setTimeout(resolve, 10));
    mergeExtra = 0;
    expect(waits.some((label) => label.startsWith("complete grow"))).toBe(true);
    expect(path.maintenanceState, "the merge prepares, the flush writes").toMatchObject({
      merging: false,
      flushes: 1,
    });

    const tx = await path.begin();
    const statement = tx.statement({ rules });
    try {
      const lent = statement.writerHoldings();
      if (lent === null) throw new Error("a writable statement holds the writer turn");
      // The count reached 0: the writer's holdings count as staying (the queued branch).
      expect(lent.retained(0), "what the writer keeps counts").toBeGreaterThan(0);
      const request = governor
        .admitGroup({
          label: "statement request",
          includesProgress: true,
          grants: [{ label: "statement request", minimumBytes: MiB, spillable: false }],
          holdings: () => ({ grants: [...held], lent }),
        })
        .then(
          (grants) => {
            for (const grant of grants) grant.close();
            return "served" as const;
          },
          (error: unknown) => error,
        );
      expect(await within(request, 1_000), "refused at once").toMatchObject({
        name: "MemoryAdmissionError",
        sqlState: "53200",
      });
      resume.resolve();
      for (const grant of held.splice(0)) grant.close();
      expect(await within(merge, 5_000), "the merge completes").not.toBe(PENDING);
    } finally {
      statement.rollback();
      tx.rollback();
    }
    await Promise.all(writes);
    await path.quiesce();
    expect(path.failure).toBeNull();
  } finally {
    resume.resolve();
    for (const grant of held.splice(0)) grant.close();
    await merge;
    await h.close();
  }
  expect(governor.usedBytes).toBe(0);
}, 60_000);
