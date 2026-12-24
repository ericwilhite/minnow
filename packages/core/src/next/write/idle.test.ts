/**
 * Idle maintenance (ruling R10) and the level-0 stall. On an idle database whose retired space
 * waits past its bound, one no-change root is published so the space is reusable, then nothing
 * stays armed; an open transaction defers it. Writers wait while an index has `stallRuns`
 * level-0 runs, until merges bring it below.
 */
import { afterAll, describe, expect, it } from "vitest";
import { createReach, POST_LOAD_STALL_REACH } from "../../testing/reach.js";
import type { WritePathImpl } from "./engine.js";
import { autocommit, batch, column, Harness, INT, ints, tableInput } from "./test-support.js";

const postLoadReach = createReach("post-load stalls", POST_LOAD_STALL_REACH);

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function table(path: WritePathImpl): Promise<number> {
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false)]),
        })
      ).id ?? 0;
  });
  return t;
}

async function load(path: WritePathImpl, t: number, from: number, rows: number): Promise<void> {
  for (let start = from; start < from + rows; start += 8) {
    const ids = Array.from({ length: Math.min(8, from + rows - start) }, (_, k) => start + k);
    await autocommit(path, (s) => s.table(t).insert(batch(ints(ids)), null));
  }
}

describe("idle publish (ruling R10)", () => {
  it("publishes one no-change root when merge-retired space waits, then stays quiet", async () => {
    const harness = new Harness("strict", "memory", 8, undefined, {
      merges: { fanIn: 2 },
      idleGarbageBytes: 1,
    });
    const path = await harness.open();
    const t = await table(path);
    await load(path, t, 0, 40);
    await path.quiesce();
    expect(path.maintenance.merges).toBeGreaterThan(0);
    // Retired runs wait for the next publish until the idle publish makes it.
    await pause(400);
    expect(path.maintenance.idlePublishes).toBeGreaterThanOrEqual(1);
    expect(harness.space.stats.waitingBytes).toBe(0);
    const published = path.maintenance.idlePublishes;
    await pause(400);
    expect(path.maintenance.idlePublishes).toBe(published); // no timer left, no wakeup
    await harness.space.audit();
    await harness.close();
  });

  it("settles beside a reader that holds the retired space, which goes with the reader", async () => {
    const harness = new Harness("strict", "memory", 8, undefined, {
      merges: { fanIn: 2 },
      idleGarbageBytes: 1,
    });
    const path = await harness.open();
    const t = await table(path);
    await load(path, t, 0, 40);
    await path.quiesce();
    const reader = path.pin();
    await load(path, t, 40, 40);
    await path.quiesce();
    await pause(400);
    // The merges retired runs the reader's root still reaches. They pass the garbage bound, and no
    // publication frees them.
    const bound = 0.05 * harness.space.stats.dataBytes;
    expect(harness.space.stats.waitingBytes).toBeGreaterThan(bound);
    expect(harness.space.stats.awaitingPublishBytes).toBeLessThanOrEqual(bound);
    const published = path.maintenance.idlePublishes;
    await pause(600);
    expect(path.maintenance.idlePublishes).toBe(published);
    reader.release();
    await harness.space.settled?.();
    expect(harness.space.stats.waitingBytes).toBeLessThanOrEqual(bound);
    expect(path.maintenance.idlePublishes).toBe(published);
    await harness.space.audit();
    await harness.close();
  });

  it("does nothing under the garbage bound, and waits while a transaction is open", async () => {
    const quiet = new Harness("strict", "memory", 8, undefined, { merges: { fanIn: 2 } });
    let path = await quiet.open();
    let t = await table(path);
    await load(path, t, 0, 40);
    await path.quiesce();
    await pause(300);
    expect(path.maintenance.idlePublishes).toBe(0); // 16 MiB floor: far below
    await quiet.close();
    const busy = new Harness("strict", "memory", 8, undefined, {
      merges: { fanIn: 2 },
      idleGarbageBytes: 1,
    });
    path = await busy.open();
    t = await table(path);
    await load(path, t, 0, 40);
    await path.quiesce();
    // A writer holds the slot from before the first idle check until well after it.
    const held = await path.begin();
    await pause(300);
    expect(path.maintenance.idlePublishes).toBe(0);
    held.rollback();
    await pause(400);
    expect(path.maintenance.idlePublishes).toBeGreaterThanOrEqual(1);
    await busy.close();
  });
});

describe("level-0 stall", () => {
  it("makes a writer wait while an index has stallRuns level-0 runs, until a merge lands", async () => {
    const harness = new Harness("relaxed", "memory", 8, undefined, {
      // Slow merges (a task yield per entry) so level 0 reaches the stall bound.
      merges: { fanIn: 3, stallRuns: 3, sliceEntries: 1 },
    });
    const path = await harness.open();
    const t = await table(path);
    let waited = false;
    for (let start = 0; start < 400 && !waited; start += 8) {
      if (path.stats().backpressure) {
        const before = path.maintenance.merges;
        expect(path.stats().levelZeroRuns).toBeGreaterThanOrEqual(3);
        const tx = await path.begin();
        // The writer got the slot only once a merge brought level 0 below the bound.
        expect(path.maintenance.merges).toBeGreaterThan(before);
        expect(path.stats().levelZeroRuns).toBeLessThan(3);
        tx.rollback();
        waited = true;
        continue;
      }
      const ids = Array.from({ length: 8 }, (_, k) => start + k);
      const tx = await path.begin();
      const s = tx.statement({ rules: () => ({ check: () => null, generate: () => undefined }) });
      await s.table(t).insert(batch(ints(ids)), null);
      await s.end();
      await tx.commit(null);
      await path.flush();
      // Let the flush of the frozen memtable publish (merges are slow, flushes are not).
      for (let k = 0; k < 5; k++) await new Promise((resolve) => setImmediate(resolve));
    }
    expect(waited).toBe(true);
    await harness.close();
  });
});

describe("idle publish and close (review B3-p2b-2 B3)", () => {
  async function gated(sim: boolean) {
    const harness = new Harness("strict", sim ? "sim" : "memory", 8, undefined, {
      merges: { fanIn: 2 },
      idleGarbageBytes: 1,
    });
    const path = await harness.open();
    const t = await table(path);
    await load(path, t, 0, 40);
    await path.quiesce();
    let resume!: () => void;
    const gate = new Promise<void>((resolve) => {
      resume = resolve;
    });
    let entered!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const publish = harness.space.publish.bind(harness.space);
    harness.space.publish = async (root, options) => {
      entered();
      await gate;
      return publish(root, options);
    };
    await started; // the idle publication is in flight
    return { harness, path, t, resume, restore: () => (harness.space.publish = publish) };
  }

  it("close waits for an idle publication already in flight (the reviewer's probe)", async () => {
    const { harness, path, t, resume, restore } = await gated(false);
    let closed = false;
    const closing = path.close().then(() => {
      closed = true;
    });
    await pause(30);
    const closedWhilePublishing = closed;
    resume();
    await closing;
    restore();
    expect(closedWhilePublishing).toBe(false);
    expect(path.maintenance.idlePublishes).toBe(1);
    // Reopen: the idle root is the current one, every row is there, the audit passes.
    await harness.reopen();
    const view = harness.path.pin();
    const { rowsOf } = await import("./test-support.js");
    expect((await rowsOf(view, t)).length).toBe(40);
    view.release();
    await harness.space.audit();
    await harness.close();
  }, 30_000);

  it("power loss during an idle publication reopens on the previous root, intact", async () => {
    const { harness, t, restore } = await gated(true);
    restore();
    // The gated publication never reached the disk; the power goes now.
    await harness.crash();
    const view = harness.path.pin();
    const { rowsOf } = await import("./test-support.js");
    expect((await rowsOf(view, t)).length).toBe(40);
    view.release();
    await harness.path.quiesce();
    await harness.space.audit();
    await harness.close();
  }, 30_000);
});

describe("post-load stall prevention and per-step wakeup", () => {
  afterAll(() => {
    postLoadReach.assertReached();
  });

  it("wakes a writer waiting on level-0 stall after one merge step without waiting for later merges", async () => {
    postLoadReach.beginHistory();
    // Auto mode with fanIn=2, stallRuns=3: gate merge #1 while flushes push L0 to 4 runs, then
    // start begin() (stalled on L0 >= 3) and release merge #1 while merge #2 is gated.
    // Merge #1 drops L0 from 4 -> 2 (< 3) and must wake begin() immediately without waiting for #2.
    const { WritePathImpl: WP } = await import("./engine.js");
    let mergeCalls = 0;
    let releaseFirst!: () => void;
    const firstGate = new Promise<void>((r) => {
      releaseFirst = r;
    });
    let releaseSecond!: () => void;
    const secondGate = new Promise<void>((r) => {
      releaseSecond = r;
    });
    let firstEntered!: () => void;
    const firstStarted = new Promise<void>((r) => {
      firstEntered = r;
    });
    let secondEntered!: () => void;
    const secondStarted = new Promise<void>((r) => {
      secondEntered = r;
    });
    WP.nameWork = (kind, _tableId, fn) => {
      if (kind !== "merge") return fn();
      mergeCalls += 1;
      if (mergeCalls === 1) {
        firstEntered();
        return firstGate.then(fn);
      }
      if (mergeCalls === 2) {
        secondEntered();
        return secondGate.then(fn);
      }
      return fn();
    };
    const harness = new Harness("relaxed", "memory", 8, undefined, {
      merges: { mode: "auto", fanIn: 2, stallRuns: 5, sliceEntries: 1 },
    });
    try {
      const path = await harness.open();
      const t = await table(path);
      // Insert 4 full memtables while merge #1 is paused: reaches 4 L0 runs without triggering
      // begin() stall on the 4th insert (L0 was 2 when its begin() ran, then 3rd/4th flushed).
      // Use one transaction per 8 rows until levelZeroRuns === 2 (merge #1 starts and pauses),
      // then insert 16 rows in a single transaction to produce 2 more frozen memtables -> L0 = 4!
      let nextId = 0;
      while (path.stats().levelZeroRuns < 2) {
        const ids = Array.from({ length: 8 }, () => nextId++);
        await autocommit(path, (s) => s.table(t).insert(batch(ints(ids)), null));
        for (let k = 0; k < 10 && path.stats().frozenMemtableBytes > 0; k++) await pause(10);
      }
      await firstStarted;
      // Now L0 === 2 (< stallRuns=5) and merge #1 is paused! One tx of 24 rows produces 3+ more
      // frozen memtables -> flushes push L0 to 6 (>= stallRuns=5) while merge #1 is still paused!
      await autocommit(path, async (s) => {
        for (let b = 0; b < 3; b++) {
          const ids = Array.from({ length: 8 }, () => nextId++);
          await s.table(t).insert(batch(ints(ids)), null);
        }
      });
      for (let k = 0; k < 50 && path.stats().levelZeroRuns < 5; k++) await pause(10);
      expect(path.stats().levelZeroRuns).toBeGreaterThanOrEqual(5);
      expect(path.stats().levelZeroRuns).toBeLessThanOrEqual(6);

      // Start begin(): enters level-0 stall while merge #1 is still paused.
      let began = false;
      const beginPromise = path.begin().then((tx) => {
        began = true;
        return tx;
      });
      await pause(30);
      expect(began).toBe(false);

      // Release merge #1: L0 drops 4 -> 2 (< 3), then merge #2 enters and blocks on secondGate.
      releaseFirst();
      await secondStarted;
      const result = await Promise.race([
        beginPromise.then((tx) => ({ kind: "woke" as const, tx })),
        pause(1500).then(() => ({ kind: "stalled" as const })),
      ]);
      expect(result.kind, "writer must wake after merge #1 while merge #2 is blocked").toBe("woke");
      if (result.kind === "woke") result.tx.rollback();
      postLoadReach.reach("writer woke after one merge step while next merge ran");
      releaseSecond();
      await path.quiesce();
      await harness.close();
    } finally {
      WP.nameWork = null;
      releaseFirst();
      releaseSecond();
    }
  }, 30_000);
});
