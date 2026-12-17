import { describe, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { ModifySpool } from "../exec/modify-spool.js";

describe("pure batch insert ModifySpool bypass", () => {
  it("skips ModifySpool for pure batch insert while keeping it for table-reading INSERT ... SELECT", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)");
      await db.execute("CREATE TABLE copy_items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)");

      const pushSpy = vi.spyOn(ModifySpool.prototype, "push");
      try {
        const count = 3_000;
        const ids = Array.from({ length: count }, (_, i) => i + 1);
        const labels = Array.from({ length: count }, (_, i) => `item-${String(i + 1)}`);
        await db.insert("items", { columns: { id: ids, label: labels } });

        expect(pushSpy).not.toHaveBeenCalled();

        const counted = await db.query("SELECT COUNT(*) AS n FROM items");
        expect(counted.rows()).toEqual([{ n: count }]);

        // INSERT ... SELECT reads a table and must still spool for Halloween/isolation safety.
        await db.execute("INSERT INTO copy_items SELECT id, label FROM items");
        expect(pushSpy).toHaveBeenCalled();

        const copied = await db.query("SELECT COUNT(*) AS n FROM copy_items");
        expect(copied.rows()).toEqual([{ n: count }]);
      } finally {
        pushSpy.mockRestore();
      }
    } finally {
      await db.close();
    }
  });

  it("rolls back rows 0..4999 atomically when row 5000 fails cast/parse mid-batch", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE nums (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
      await db.insert("nums", { columns: { id: [0], v: [42] } });

      const total = 5_500;
      const ids: Array<number | string> = Array.from({ length: total }, (_, i) => i + 1);
      const vals: Array<number | string> = Array.from({ length: total }, (_, i) => i);
      // Row 5000 (past BATCH_ROWS = 2048 so earlier batches were already written directly) fails integer cast.
      vals[5_000] = "not-an-integer";

      const pushSpy = vi.spyOn(ModifySpool.prototype, "push");
      try {
        await expect(db.insert("nums", { columns: { id: ids, v: vals } })).rejects.toThrow();
        expect(pushSpy).not.toHaveBeenCalled();
      } finally {
        pushSpy.mockRestore();
      }

      const after = await db.query("SELECT id, v FROM nums ORDER BY id");
      expect(after.rows()).toEqual([{ id: 0, v: 42 }]);
    } finally {
      await db.close();
    }
  });

  it("rolls back rows 0..4999 atomically when row 5000 violates NOT NULL or PRIMARY KEY, including inside a transaction savepoint", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)");
      await db.insert("t", { columns: { id: [10], v: [100] } });

      // 1. NOT NULL failure at row 5000 (autocommit)
      const total = 5_200;
      const ids1 = Array.from({ length: total }, (_, i) => i + 1_000);
      const vals1: Array<number | null> = Array.from({ length: total }, (_, i) => i);
      vals1[5_000] = null;

      await expect(db.insert("t", { columns: { id: ids1, v: vals1 } })).rejects.toThrow();
      expect((await db.query("SELECT id, v FROM t ORDER BY id")).rows()).toEqual([
        { id: 10, v: 100 },
      ]);

      // 2. Duplicate primary key failure at row 5000 inside an explicit transaction with savepoint
      await db.transaction(async (tx) => {
        await tx.insert("t", { columns: { id: [20], v: [200] } });
        await tx.execute("SAVEPOINT sp1");
        const ids2 = Array.from({ length: total }, (_, i) => i + 10_000);
        const vals2 = Array.from({ length: total }, (_, i) => i);
        ids2[5_000] = 20; // collides with committed-in-tx row 20
        await expect(tx.insert("t", { columns: { id: ids2, v: vals2 } })).rejects.toThrow();
        await tx.execute("ROLLBACK TO SAVEPOINT sp1");
      });

      expect((await db.query("SELECT id, v FROM t ORDER BY id")).rows()).toEqual([
        { id: 10, v: 100 },
        { id: 20, v: 200 },
      ]);
    } finally {
      await db.close();
    }
  });
});
