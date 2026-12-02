/**
 * A retained key read's recipe (write/view.ts `TableSnapshotImpl.prepareRead`, #82) pays for the
 * wrappers it builds, builds only the ones a point read needs, keeps none past its charge, and
 * retains nothing for a key already published to a stored group. Law: memory/governor.ts rule 2
 * (every buffer is charged before it exists, and an owner keeps a charge for as long as it keeps
 * the memory) and access/snapshot.ts `readRecipeBytes` (null when the locator names no unpublished
 * memory chunk). The round 2 review's cases, through the public client:
 *
 * - a point read beside 2,048 stored groups built a wrapper for every group: a 28 MiB owner refused
 *   four copies of a resident 3 MiB value (53200) that main returns;
 * - a read-only transaction kept every point recipe's wrapper list after the query freed its
 *   charge: 320 reads, 48.7 MB of heap, 0 B held;
 * - a transaction pinned before its key's memtable published still made a recipe for the key:
 *   40 reads, 20,520 wrappers, nothing lent.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the lifetime check.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the lifetime check.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { Harness } from "../write/test-support.js";
import { TableSnapshotImpl } from "../write/view.js";
import { publicOwner } from "./public-owner.test.fixture.js";

/** A public owner whose memtables hold two rows each (many small stored groups). */
async function owner(capBytes: number) {
  /* eslint-disable @typescript-eslint/unbound-method -- restored below */
  const open = Harness.prototype.open;
  /* eslint-enable @typescript-eslint/unbound-method */
  Harness.prototype.open = function (this: Harness) {
    Object.defineProperty(this, "memtableRows", { value: 2 });
    return open.call(this);
  };
  const opened = await publicOwner({ capBytes }).finally(() => {
    Harness.prototype.open = open;
  });
  const db = new MinnowDatabaseClient(opened.client, { ready: Promise.resolve() });
  return { opened, db, governor: opened.core.harness.governor, path: opened.core.harness.path };
}

/** Wraps `prepareRead`: `seen` gets each recipe a key read made (its table and locator). */
function watchRecipes(
  seen: (
    table: TableSnapshotImpl,
    recipe: { table: { segments: readonly unknown[] } },
    locator: number,
  ) => void,
) {
  /* eslint-disable @typescript-eslint/unbound-method -- restored by the returned function */
  const prepare = TableSnapshotImpl.prototype.prepareRead;
  /* eslint-enable @typescript-eslint/unbound-method */
  TableSnapshotImpl.prototype.prepareRead = function (this: TableSnapshotImpl, options) {
    const recipe = prepare.call(this, options);
    if (recipe !== null && options?.locator !== undefined) seen(this, recipe, options.locator);
    return recipe;
  };
  return () => {
    TableSnapshotImpl.prototype.prepareRead = prepare;
  };
}

it("returns four copies of a resident 3 MiB value beside 2,048 stored groups at 28 MiB", async () => {
  const { opened, db, governor, path } = await owner(28 * 1024 * 1024);
  const value = "x".repeat(3 << 20);
  let recipes = 0;
  const restore = watchRecipes(() => recipes++);
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)");
    for (let i = 0; i < 4096; i += 16) {
      await opened.core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: 16 }, (_, j) => ({ id: i + j, v: "x" })),
      );
      await path.quiesce();
    }
    await path.recycleLog();
    await path.quiesce();
    await opened.core.writeBatch("insertBatch", "t", [{ id: 4096, v: value }]);
    const result = await db.query(
      "SELECT v AS x0, v AS x1, v AS x2, v AS x3 FROM t WHERE id = 4096",
    );
    const [row] = result.rows();
    expect(Object.values(row ?? {}), "four copies of the value").toEqual([
      value,
      value,
      value,
      value,
    ]);
    expect(recipes, "the resident key was read through a recipe").toBeGreaterThan(0);
  } finally {
    restore();
    await db.close();
    await opened.close();
  }
  expect(governor.usedBytes).toBe(0);
});

it("keeps no point recipe's wrappers past its query in a read-only transaction", async () => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const { opened, db, governor, path } = await owner(32 * 1024 * 1024);
  const probes: Array<WeakRef<object>> = [];
  /* eslint-disable @typescript-eslint/unbound-method -- restored below */
  const build = TableSnapshotImpl.prototype.buildSegments;
  /* eslint-enable @typescript-eslint/unbound-method */
  let tableLists = 0;
  const restore = watchRecipes((_table, recipe, locator) => {
    const segment = recipe.table.segments[Math.floor(locator / 65536)];
    if (typeof segment === "object" && segment !== null) probes.push(new WeakRef(segment));
  });
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    for (let i = 0; i < 1024; i += 64)
      await opened.core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: 64 }, (_, j) => ({ id: i + j, v: i + j })),
      );
    await path.recycleLog();
    await path.quiesce();
    await opened.core.writeBatch("insertBatch", "t", [{ id: 1024, v: 1024 }]);
    TableSnapshotImpl.prototype.buildSegments = function (this: TableSnapshotImpl) {
      tableLists++;
      return build.call(this);
    };
    await db.transaction(
      async (tx) => {
        for (let i = 0; i < 160; i++)
          expect((await tx.query("SELECT v FROM t WHERE id = 1024")).rows()).toEqual([{ v: 1024 }]);
        // Still inside the transaction, which keeps every table view it handed out. The last
        // queries' closures may need a few turns to unwind under load (the #82 r7 review saw 3
        // alive after 160 reads, and 1, 0, 0 after 160, 480, 960): collection timing, not growth.
        let alive = probes.length;
        for (let turn = 0; turn < 8 && alive > 2; turn++) {
          await new Promise((resolve) => setImmediate(resolve));
          gc();
          gc();
          alive = probes.filter((probe) => probe.deref() !== undefined).length;
        }
        expect(probes.length, "every read made a recipe").toBe(160);
        expect(alive, "recipes' wrappers still alive in the transaction").toBeLessThanOrEqual(2);
        // No read built the table's own list either (it would live as long as the transaction).
        expect(tableLists, "table segment lists built by the point reads").toBe(0);
      },
      { readOnly: true },
    );
  } finally {
    restore();
    TableSnapshotImpl.prototype.buildSegments = build;
    await db.close();
    await opened.close();
  }
  expect(governor.usedBytes).toBe(0);
});

it("makes no recipe for a key whose memtable published after the transaction's pin", async () => {
  const { opened, db, governor, path } = await owner(32 * 1024 * 1024);
  let recipes = 0;
  let restore: (() => void) | null = null;
  try {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    for (let i = 0; i < 1024; i += 64)
      await opened.core.writeBatch(
        "insertBatch",
        "t",
        Array.from({ length: 64 }, (_, j) => ({ id: i + j, v: i + j })),
      );
    await path.recycleLog();
    await path.quiesce();
    await opened.core.writeBatch("insertBatch", "t", [{ id: 1024, v: 19 }]);
    await db.transaction(
      async (tx) => {
        const read = async () =>
          expect((await tx.query("SELECT v FROM t WHERE id = 1024")).rows()).toEqual([{ v: 19 }]);
        await read(); // The transaction's view, before the key's memtable publishes.
        await path.recycleLog();
        await path.quiesce();
        restore = watchRecipes((table, _recipe, locator) => {
          const memtable =
            table.tableView.memtables[Math.floor(locator / 65536) - table.tableView.groups.count];
          expect(memtable?.published, "the key's memtable has published").not.toBeNull();
          recipes++;
        });
        for (let i = 0; i < 40; i++) await read();
      },
      { readOnly: true },
    );
    expect(recipes, "recipes for a published key").toBe(0);
    expect(path.stats().borrowedChunkBytes, "nothing lent").toBe(0);
  } finally {
    (restore as (() => void) | null)?.();
    await db.close();
    await opened.close();
  }
  expect(governor.usedBytes).toBe(0);
});
