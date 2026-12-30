/**
 * A commit spanning memtables can only flush whole. When frozen memtables pass
 * their cap and their commit continues into the live memtable, begin() freezes that committed
 * tail so the commit flushes, instead of waiting on a flush that can never run. The wait yields a
 * task each round and stops if a round changes nothing.
 */
import { describe, expect, it } from "vitest";
import type { WritePathImpl } from "./engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rowsOf,
  TEXT,
  tableInput,
  texts,
} from "./test-support.js";

/**
 * Failure checks without storage or publication progress that count as a stall. A flush of 1,500
 * memtables checks once or more in each time slice, so the count grows as the machine gets slower
 * (about 100 on a fast one, over 1,100 on a loaded one): the bound is far above any of them, and a
 * wait that never ends still reaches it within seconds.
 */
const STALLED_CHECKS = 20_000;
/** A stalled begin makes no read/write progress. Real encoding and merges may check cancellation
 * many times. A task yield alone does not reset the guard. */
async function guardedBegin(path: WritePathImpl, space: Harness["space"]): Promise<unknown> {
  let checks = 0;
  let previous = "";
  const stop = new Error("guard: failure checks went on without the slot");
  Object.defineProperty(path, "failure", {
    configurable: true,
    get: () => {
      // The admitted-minimum walk checks cancellation once per finite metadata item without
      // storage I/O. Those checks are work, not rounds of the writer's backpressure loop;
      // minimum-clock.test.ts separately proves that walk yields and cancels. Keep the
      // guard for the writer/flush wait this probe owns.
      if ((new Error().stack ?? "").includes("/write/minimum.")) return null;
      const stats = space.stats;
      const progress = `${String(stats.dataBytes)}/${String(stats.writerBytes)}/${String(stats.cache.hits)}/${String(path.publications)}`;
      if (progress !== previous) {
        previous = progress;
        checks = 0;
      }
      return ++checks >= STALLED_CHECKS ? stop : null;
    },
  });
  try {
    const tx = await path.begin();
    tx.rollback();
    return null;
  } catch (error) {
    return error;
  } finally {
    Reflect.deleteProperty(path, "failure");
  }
}

async function table(path: WritePathImpl): Promise<number> {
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
  return t;
}

describe("frozen memtables whose commit continues into the live one", () => {
  for (const logRecycleBytes of [8 * 1024 * 1024, 64 * 1024 * 1024])
    it(`one 1,500-row commit over 1-row memtables (log bound ${String(logRecycleBytes >> 20)} MiB)`, async () => {
      const harness = new Harness("strict", "memory", 1, undefined, { logRecycleBytes });
      const path = await harness.open();
      const t = await table(path);
      const ids = Array.from({ length: 1500 }, (_, k) => k);
      await autocommit(path, (s) =>
        s.table(t).insert(batch(ints(ids), texts(ids.map(() => "x"))), null),
      );
      await path.quiesce();
      expect(path.stats().frozenMemtables).toBe(1499);
      expect(path.stats().backpressure).toBe(true);
      // The writer gets the slot: the tail froze and the whole commit flushed.
      expect(await guardedBegin(path, harness.space)).toBeNull();
      expect(path.stats().frozenMemtables).toBe(0);
      expect(path.stats().backpressure).toBe(false);
      const view = path.pin();
      expect((await rowsOf(view, t)).length).toBe(1500);
      view.release();
      await harness.space.audit();
      await harness.close();
    }, 300_000);

  // 1,000,000-byte values span many memtables past the frozen cap; the flush stores them out of
  // line (page/large-value.ts).
  it("21 values of 1,000,000 bytes over 4-row memtables in one commit", async () => {
    const harness = new Harness("strict", "memory", 4, undefined, {
      logRecycleBytes: 256 * 1024 * 1024,
    });
    const path = await harness.open();
    const t = await table(path);
    const ids = Array.from({ length: 21 }, (_, k) => k);
    const big = "y".repeat(1_000_000);
    await autocommit(path, (s) =>
      s.table(t).insert(batch(ints(ids), texts(ids.map(() => big))), null),
    );
    await path.quiesce();
    expect(path.stats().backpressure).toBe(true);
    expect(await guardedBegin(path, harness.space)).toBeNull();
    expect(path.failure).toBeNull();
    expect(path.stats().frozenMemtables).toBe(0);
    const reopened = await harness.reopen();
    const view = reopened.pin();
    expect((await rowsOf(view, t)).length).toBe(21);
    view.release();
    await harness.close();
  }, 300_000);
});
