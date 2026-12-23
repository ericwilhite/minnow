/**
 * A read-only transaction keeps its snapshot pinned, but not the table views its finished point
 * reads were handed. #82 round 3 review: the snapshot kept every handed-out table view until its
 * release, so a transaction's views (and what they hold) grew with every read. Law: the snapshot's
 * borrow contract in access/snapshot.ts (a pin costs O(1) owner heap; release ends the borrows of
 * the table snapshots taken from it), so at most 2 handed-out views stay alive after collections.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { SnapshotImpl, type TableSnapshotImpl } from "../write/view.js";
import { publicOwner } from "./public-owner.test.fixture.js";

it.each(["stored", "resident"])(
  "counts the %s point read's handed-out views inside a transaction",
  async (mode) => {
    setFlagsFromString("--expose-gc");
    const gc = runInNewContext("gc") as () => void;
    // A view a finished read's own turns still reach is not kept by the snapshot: collected again
    // after more turns, up to a bound that a kept view outlives (a loaded machine left 4 once).
    const settle = async () => {
      for (let round = 0; round < 20; round++) {
        await new Promise((resolve) => setTimeout(resolve, round));
        gc();
        if (alive() <= 2) return;
      }
    };
    const owner = await publicOwner({ capBytes: 32 << 20 });
    const db = new MinnowDatabaseClient(owner.client, {
      ready: Promise.resolve(),
    });
    const path = owner.core.harness.path,
      g = owner.core.harness.governor;
    /* eslint-disable @typescript-eslint/unbound-method -- restored in finally */
    const table = SnapshotImpl.prototype.table;
    /* eslint-enable @typescript-eslint/unbound-method */
    const refs: Array<WeakRef<TableSnapshotImpl>> = [];
    const alive = () => refs.filter((r) => r.deref() !== undefined).length;
    const during: number[] = [];
    try {
      await db.execute("CREATE TABLE t(id INT PRIMARY KEY,v INT)");
      await db.execute("INSERT INTO t VALUES(1,42)");
      if (mode === "stored") {
        await path.recycleLog();
        await path.quiesce();
      }
      const read = async (c: Pick<MinnowDatabaseClient, "query">) =>
        expect((await c.query("SELECT v FROM t WHERE id=1")).rows()).toEqual([{ v: 42 }]);
      for (let j = 0; j < 25; j++) await read(db);
      await db.transaction(
        async (tx) => {
          await read(tx);
          SnapshotImpl.prototype.table = function (this: SnapshotImpl, ...args) {
            const v = table.apply(this, args);
            refs.push(new WeakRef(v));
            return v;
          };
          for (let j = 1; j <= 320; j++) {
            await read(tx);
            if (j % 80 === 0) {
              await settle();
              during.push(alive());
            }
          }
        },
        { readOnly: true },
      );
      await db.query("SELECT 1");
      expect(during).toHaveLength(4);
      for (const [sample, count] of during.entries())
        expect(
          count,
          `handed-out views alive after ${String((sample + 1) * 80)} reads in the open transaction`,
        ).toBeLessThanOrEqual(2);
    } finally {
      SnapshotImpl.prototype.table = table;
      await db.close();
      await owner.close();
      expect(g.usedBytes).toBe(0);
    }
  },
);
