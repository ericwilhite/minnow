import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { StorageCore } from "./storage-core.js";
import { publicOwner } from "./public-owner.test.fixture.js";

/**
 * A DELETE or UPDATE opens a live memtable for its tombstones, and undoing the statement leaves
 * that memtable behind, empty. Compaction gives rewritten rows new row ids from the table's
 * counter, so the empty memtable must move past them: the next insert would otherwise reuse those
 * ids, breaking every index and leaving a log that no longer replays.
 */
const undone: Record<string, (db: MinnowDatabaseClient) => Promise<unknown>> = {
  "a rolled-back DELETE": (db) =>
    expect(
      db.transaction(async (tx) => {
        await tx.execute("DELETE FROM t WHERE id = 299");
        throw new Error("application rollback");
      }),
    ).rejects.toThrow("application rollback"),
  "an UPDATE that breaks the primary key": (db) =>
    expect(db.execute("UPDATE t SET id = 299 WHERE id = 297")).rejects.toMatchObject({
      code: "MINNOW_UNIQUE_VIOLATION",
    }),
  "a savepoint rollback": (db) =>
    db.transaction(async (tx) => {
      await tx.execute("SAVEPOINT a");
      await tx.execute("UPDATE t SET v = 'x' WHERE id = 299");
      await tx.execute("ROLLBACK TO SAVEPOINT a");
    }),
};

for (const [name, undo] of Object.entries(undone)) {
  it(`keeps new row ids apart from compacted ones after ${name}`, async () => {
    let owner = await publicOwner({ core: new StorageCore() });
    let db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
    await db.insert(
      "t",
      Array.from({ length: 1_000 }, (_, id) => ({ id, v: `row ${String(id)}` })),
    );
    await db.execute("DELETE FROM t WHERE id % 2 = 0");
    await db.compact();
    await db.execute("DELETE FROM t WHERE id < 100");
    await owner.core.harness.path.recycleLog();
    await undo(db);
    const before = owner.core.harness.path.maintenance.compactions;
    await db.compact();
    expect(owner.core.harness.path.maintenance.compactions).toBeGreaterThan(before);

    await db.execute("INSERT INTO t VALUES (6000, 'new'), (6001, 'newer')");
    const rows = [
      ...Array.from({ length: 450 }, (_, i) => ({
        id: 101 + 2 * i,
        v: `row ${String(101 + 2 * i)}`,
      })),
      { id: 6_000, v: "new" },
      { id: 6_001, v: "newer" },
    ];
    const check = async () => {
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
      expect((await db.query("SELECT id, v FROM t ORDER BY id")).rows()).toEqual(rows);
      expect((await db.query("SELECT v FROM t WHERE id = 6000")).rows()).toEqual([{ v: "new" }]);
    };
    await check();
    await owner.close();
    owner = await publicOwner({ core: owner.core });
    db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    await check();
    await owner.close();
  });
}
