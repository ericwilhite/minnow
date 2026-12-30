/**
 * One history with every kind of stored key change, read back after a reopen of each store, and
 * once more when all but one have expired. The answers are the documented rules (docs:
 * sql/changing-keys).
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { afterEach, expect, it, vi } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { StorageBackend } from "../storage/contract.js";
import { chooseBackend } from "../storage/select.js";
import { SimLocks } from "../storage/sim-disk.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;
class SyncHandle {
  createSyncAccessHandle(): void {
    /* Capability only; the shim supplies the real handles. */
  }
}
const DAY = 86_400_000;
afterEach(() => vi.restoreAllMocks());

/** Each call opens the same store. */
const STORES: Readonly<Record<string, () => () => Promise<StorageBackend>>> = {
  memory: () => {
    const backend = new MemoryBackend();
    return () => Promise.resolve(backend);
  },
  OPFS: () => {
    const shim = new MemoryOpfs();
    const locks = new SimLocks();
    const environment = {
      navigator: { storage: { getDirectory: async () => shim.root } },
      FileSystemFileHandle: SyncHandle,
    };
    return async () => (await chooseBackend("history", environment, locks)).backend;
  },
  IndexedDB: () => {
    const indexedDB = new IDBFactory();
    const locks = new SimLocks();
    return async () => (await chooseBackend("history", { indexedDB }, locks)).backend;
  },
};

it.each(Object.entries(STORES))(
  "a history of changed keys is read back from %s",
  async (_, store) => {
    let day = 0;
    const real = Date.now.bind(Date);
    vi.spyOn(Date, "now").mockImplementation(() => real() + day * DAY);
    const backend = store();
    const open = async (days: number) =>
      MinnowDatabase.open({ backend: await backend(), keyForwardRetentionMs: days * DAY });
    let db = await open(10);
    const run = async (...all: readonly string[]) => {
      for (const sql of all) await db.execute(sql);
    };
    const reopen = async (days: number) => {
      await db.close();
      db = await open(days);
    };
    const L = "k".repeat(3000);
    await run(
      "CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT)",
      "CREATE TABLE d (r INTEGER DEFAULT 2 REFERENCES p (id) ON DELETE SET DEFAULT, line INTEGER, v TEXT, PRIMARY KEY (r, line))",
      "CREATE TABLE e (n INTEGER PRIMARY KEY, r INTEGER, line INTEGER, FOREIGN KEY (r, line) REFERENCES d (r, line) NOT ENFORCED)",
      "CREATE TABLE t (k TEXT PRIMARY KEY, v TEXT)",
      "CREATE TABLE m (k NUMERIC(12, 2) PRIMARY KEY, v TEXT)",
      "CREATE TABLE gone (id INTEGER PRIMARY KEY, v TEXT)",
      "INSERT INTO p VALUES (1,'a'),(2,'b'),(3,'c'),(10,'j'),(20,'m'),(22,'n'),(30,'x'),(39,'s'),(41,'u'),(42,'w'),(50,'f'),(60,'z'),(70,'q'),(-7,'g')",
      `INSERT INTO t VALUES ('${L}1','one'),('${L}2','two')`,
      "INSERT INTO m VALUES (1.10,'m1'),(1.20,'m2')",
      "INSERT INTO gone VALUES (1,'old')",
      // Until day 10.
      "UPDATE p SET id = 11 WHERE id = 10",
      "UPDATE p SET id = 51 WHERE id = 50",
    );
    day = 5;
    await reopen(30);
    await run("UPDATE p SET id = 71 WHERE id = 70"); // Until day 35.
    await reopen(1);
    await run("UPDATE p SET id = 72 WHERE id = 71"); // Until day 6: 70 still reaches 72.
    await reopen(10);
    day = 8;
    await run("UPDATE p SET id = 12 WHERE id = 11", "UPDATE p SET id = 61 WHERE id = 60");
    await reopen(0);
    await run("UPDATE p SET id = 62 WHERE id = 61"); // No forward, but the end of 60 moves.
    await reopen(10);
    day = 11; // 10 -> 11 and 50 -> 51 are over.
    await run(
      "INSERT INTO p VALUES (50, 'new')",
      // Moved ends.
      "UPDATE p SET id = 4 WHERE id = 1",
      "UPDATE p SET id = CASE id WHEN 4 THEN 3 ELSE 4 END WHERE id IN (3, 4)",
      "UPDATE p SET id = 40 WHERE id = 39",
      "UPDATE p SET id = id + 1 WHERE id BETWEEN 40 AND 42",
      // Merged.
      "UPDATE p SET id = 21 WHERE id = 20",
    );
    await db.mergeKey("p", 21, 22);
    await run(
      // A row that is gone, and a new one under its key.
      "UPDATE p SET id = 31 WHERE id = 30",
      "DELETE FROM p WHERE id = 31",
      "INSERT INTO p VALUES (31, 'other')",
      // Given back, three ways; e follows d.
      "INSERT INTO d VALUES (2, 1, 'swap'), (2, 2, 'default'), (2, 3, 'merge')",
      "INSERT INTO e VALUES (1, 2, 1), (2, 2, 2), (3, 2, 3)",
      "UPDATE p SET id = CASE id WHEN 2 THEN 3 ELSE 2 END WHERE id IN (2, 3)",
      "UPDATE p SET id = CASE id WHEN 2 THEN 3 ELSE 2 END WHERE id IN (2, 3)",
      "INSERT INTO p VALUES (80, 'dead'), (81, 'source')",
      "UPDATE d SET r = 80 WHERE v = 'default'",
      "DELETE FROM p WHERE id = 80",
      "UPDATE d SET r = 81 WHERE v = 'merge'",
    );
    await db.mergeKey("p", 81, 2);
    await run(
      // A child that is gone, then its parent goes on.
      "INSERT INTO d VALUES (-7, 3, 'child')",
      "UPDATE p SET id = 7 WHERE id = -7",
      "DELETE FROM d WHERE v = 'child'",
      "UPDATE p SET id = 8 WHERE id = 7",
      // Long keys with one beginning.
      `UPDATE t SET k = 'short1' WHERE k = '${L}1'`,
      `UPDATE t SET k = '${L}3' WHERE k = '${L}2'`,
      "UPDATE m SET k = CASE k WHEN 1.1 THEN 1.2 ELSE 1.3 END",
    );
    // Undone, and a table that is gone.
    await db
      .transaction(async (tx) => {
        await tx.execute("UPDATE p SET id = 99 WHERE id = 50");
        throw new Error("undo");
      })
      .catch(() => undefined);
    await run(
      "UPDATE gone SET id = 2 WHERE id = 1",
      "DROP TABLE gone",
      "CREATE TABLE gone (id INTEGER PRIMARY KEY, v TEXT)",
      "INSERT INTO gone VALUES (1, 'new')",
    );
    const read = async (when: string) => {
      const ids = [
        1, 2, 3, 4, 10, 11, 12, 20, 21, 22, 30, 31, 39, 40, 41, 42, 50, 51, 60, 61, 62, 70, 71, 72,
        80, 81, -7, 7,
      ];
      const got = Object.fromEntries(
        (await db.resolveKeys("p", ids)).map((k, at) => [String(ids[at]), k]),
      );
      expect(got, when).toEqual({
        1: 3,
        2: 2,
        3: 3,
        4: 4,
        10: 10,
        11: 12,
        12: 12,
        20: 22,
        21: 22,
        22: 22,
        30: 31,
        31: 31,
        39: 41,
        40: 41,
        41: 41,
        42: 42,
        50: 50,
        51: 51,
        60: 62,
        61: 61,
        62: 62,
        70: 72,
        71: 71,
        72: 72,
        80: 80,
        81: 2,
        "-7": 8,
        7: 8,
      });
      const rows = async (sql: string) => (await db.query(sql)).tuples();
      expect(await rows("SELECT id, v FROM p ORDER BY id")).toEqual([
        [2, "b"],
        [3, "a"],
        [4, "c"],
        [8, "g"],
        [12, "j"],
        [22, "n"],
        [31, "other"],
        [41, "s"],
        [42, "u"],
        [43, "w"],
        [50, "new"],
        [51, "f"],
        [62, "z"],
        [72, "q"],
      ]);
      expect(await rows("SELECT v FROM p WHERE id IN (1, 30, 39, 60, 70) ORDER BY v")).toEqual([
        ["a"],
        ["other"],
        ["q"],
        ["s"],
        ["z"],
      ]);
      expect(await rows("SELECT * FROM d ORDER BY line")).toEqual([
        [2, 1, "swap"],
        [2, 2, "default"],
        [2, 3, "merge"],
      ]);
      expect(await rows("SELECT * FROM e ORDER BY n")).toEqual([
        [1, 2, 1],
        [2, 2, 2],
        [3, 2, 3],
      ]);
      expect(
        await db.resolveKeys("d", [
          [3, 1],
          [80, 2],
          [81, 3],
          [-7, 3],
          [2, 1],
        ]),
      ).toEqual([
        [2, 1],
        [2, 2],
        [2, 3],
        [8, 3],
        [2, 1],
      ]);
      expect(await db.resolveKeys("t", [`${L}1`, `${L}2`, `${L}3`, `${L}4`])).toEqual([
        "short1",
        `${L}3`,
        `${L}3`,
        `${L}4`,
      ]);
      expect(await db.resolveKeys("m", ["1.1", "1.10", "1.2", "1.3"])).toEqual([
        "1.20",
        "1.20",
        // Keys that rows have now: as they were given.
        "1.2",
        "1.3",
      ]);
      expect(await rows("SELECT * FROM m ORDER BY k")).toEqual([
        ["1.20", "m1"],
        ["1.30", "m2"],
      ]);
      expect(await db.resolveKeys("gone", [1, 2])).toEqual([1, 2]);
    };
    await read("before");
    await reopen(10);
    await read("after a reopen");
    // It goes on.
    await run(
      "UPDATE p SET id = 9 WHERE id = 1",
      "INSERT INTO d VALUES (-7, 3, 'late') ON CONFLICT (r, line) DO UPDATE SET v = excluded.v",
    );
    expect(await db.resolveKeys("p", [1, 3, 9])).toEqual([9, 9, 9]);
    expect((await db.query("SELECT r, line FROM d WHERE v = 'late'")).tuples()).toEqual([[8, 3]]);
    day = 22; // 70 alone is left.
    expect(await db.resolveKeys("p", [1, 3, 11, 60, 70, 81])).toEqual([1, 3, 11, 60, 72, 81]);
    expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    await db.close();
  },
  60_000,
);
