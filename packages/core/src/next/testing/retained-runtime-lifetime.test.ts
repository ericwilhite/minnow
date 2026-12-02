/**
 * A read-only transaction keeps its snapshot pinned, but not the runtimes of the queries it has
 * finished. #82 round 3 review (P1): the table views a query opened to choose a key read's
 * retention kept that query's runtime and parameters alive for as long as the transaction stayed
 * open, so 80 of 80 completed point-read runtimes survived collection. Law: the ownership rule
 * (memory/governor.ts: what a query holds is its own and goes when it closes; access/snapshot.ts
 * "Pin lifetime and ownership": a pin costs O(1) owner heap), so at most 2 completed runtimes stay
 * alive while the transaction is open.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { QueryRuntime } from "../exec/run.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

it("lets completed statement runtimes go while the read-only transaction remains pinned", async () => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const owner = await publicOwner({ capBytes: 32 << 20 });
  const db = new MinnowDatabaseClient(owner.client, {
    ready: Promise.resolve(),
  });
  const g = owner.core.harness.governor;
  const refs: Array<WeakRef<QueryRuntime>> = [];
  /* eslint-disable @typescript-eslint/unbound-method -- restored in finally */
  const original = QueryRuntime.prototype.retainSourceRow;
  /* eslint-enable @typescript-eslint/unbound-method */
  const alive = async () => {
    await new Promise((resolve) => setImmediate(resolve));
    gc();
    gc();
    return refs.filter((r) => r.deref() !== undefined).length;
  };
  let during: number | undefined;
  try {
    await db.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT)");
    await db.execute("INSERT INTO t VALUES(1,42)");
    await db.transaction(
      async (tx) => {
        const read = async () =>
          expect((await tx.query("SELECT v FROM t WHERE id=1")).rows()).toEqual([{ v: 42 }]);
        await read();
        QueryRuntime.prototype.retainSourceRow = function (
          this: QueryRuntime,
          tableId: number,
          locator: number,
        ) {
          refs.push(new WeakRef(this));
          return original.call(this, tableId, locator);
        };
        for (let i = 0; i < 80; i++) await read();
        during = await alive();
      },
      { readOnly: true },
    );
    await db.query("SELECT 1");
    expect(refs).toHaveLength(80);
    if (during === undefined) throw new Error("the transaction body did not count runtimes");
    expect(during, "completed point-read runtimes retained").toBeLessThanOrEqual(2);
  } finally {
    QueryRuntime.prototype.retainSourceRow = original;
    await db.close();
    await owner.close();
    expect(g.usedBytes).toBe(0);
  }
});
