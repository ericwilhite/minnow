/**
 * Cancelling a range cursor while its index read is still pending fails the cursor with the
 * caller's reason and leaves its output untouched, whether or not an earlier listener stops the
 * abort event (#84 round 3 review).
 */
import { expect, it, vi } from "vitest";
import { Governor } from "../memory/governor.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  tableInput,
} from "../write/test-support.js";
function withResolvers<T>() {
  let resolve!: (value: T) => void, reject!: (reason: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}
function need<T>(value: T | null | undefined): T {
  if (value === undefined || value === null) throw new Error("missing");
  return value;
}
it.each([false, true])(
  "abort of pending index read preserves its output (stopped=%s)",
  async (stopped) => {
    const h = new Harness(),
      path = await h.open();
    let pin, grant, cursor;
    const arrived = withResolvers<undefined>(),
      gate = withResolvers<undefined>();
    try {
      let id: number | null | undefined;
      await autocommit(path, async (s) => {
        id = (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false)]),
          })
        ).id;
      });
      const tableId = need(id);
      await autocommit(path, (s) => s.table(tableId).insert(batch(ints([1, 2, 3, 4])), null));
      await path.recycleLog();
      await path.quiesce();
      pin = path.pin();
      const index = pin.index(tableId, need(need(path.catalog.table(tableId)).primaryKey)),
        plan = index.planRange({ lower: null, upper: null }, "asc");
      const g = new Governor(plan.minimumBytes + (1 << 20)),
        a = new AbortController();
      grant = await g.admit({
        label: "cursor",
        minimumBytes: plan.minimumBytes,
        spillable: false,
      });
      if (stopped)
        a.signal.addEventListener("abort", (e) => e.stopImmediatePropagation(), { once: true });
      const raw = h.space.read.bind(h.space);
      vi.spyOn(h.space, "peek").mockReturnValue(null);
      vi.spyOn(h.space, "read").mockImplementation(async (...args) => {
        const lease = await raw(...args);
        arrived.resolve(undefined);
        await gate.promise;
        return lease;
      });
      cursor = plan.open({ budget: grant, signal: a.signal });
      const out = new Float64Array(2).fill(-1);
      const p = Promise.resolve(cursor.next(out)).catch((e: unknown) => e);
      expect(await Promise.race([p.then(() => false), arrived.promise.then(() => true)])).toBe(
        true,
      );
      a.abort(new Error("caller"));
      const held = grant.allocated;
      gate.resolve(undefined);
      const outcome = await p;
      console.log({
        stopped,
        held,
        out: [...out],
        terminal: outcome === a.signal.reason ? "caller" : outcome,
      });
      expect(outcome).toBe(a.signal.reason);
      expect([...out]).toEqual([-1, -1]);
    } finally {
      gate.resolve(undefined);
      cursor?.close();
      grant?.close();
      pin?.release();
      vi.restoreAllMocks();
      await h.close();
      expect(h.governor.usedBytes).toBe(0);
    }
  },
);
