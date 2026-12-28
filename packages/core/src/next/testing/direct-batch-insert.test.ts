/**
 * Verifies pure batch INSERT and UPSERT bypass `ModifySpool` (streaming 2,048-row batches directly
 * from `BatchInputSource` into `ReturningWriter`/`UpsertWriter`) while preserving atomicity,
 * PostgreSQL conflict/guard/generated-column semantics, tight-cap admission, and concurrent reads.
 */
import { describe, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { ModifySpool } from "../exec/modify-spool.js";

describe("pure batch insert & upsert ModifySpool bypass", () => {
  it("skips ModifySpool for pure batch insert & guarded upsert with generated column while keeping it for INSERT ... SELECT", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute(
        `CREATE TABLE items (
          id TEXT PRIMARY KEY,
          flag BOOLEAN NOT NULL,
          a TEXT,
          b TEXT,
          g TEXT GENERATED ALWAYS AS (coalesce(a, '') || ':' || coalesce(b, '')) STORED
        )`,
      );
      await db.execute("CREATE INDEX idx_items_g ON items (g)");
      await db.execute("CREATE TABLE copy_items (id TEXT PRIMARY KEY, a TEXT)");

      const pushSpy = vi.spyOn(ModifySpool.prototype, "push");
      try {
        const count = 3_000;
        const rows = Array.from({ length: count }, (_, i) => ({
          id: `k_${String(i).padStart(5, "0")}`,
          flag: i % 2 === 0,
          a: `a${String(i % 100)}`,
          b: i % 3 === 0 ? null : `b${String(i % 50)}`,
        }));
        await db.transaction(async (tx) => {
          await tx.upsert("items", rows, {
            conflictWhere: { column: "flag", operator: "=", value: true },
          });
        });
        expect(pushSpy, "pure batch upsert must bypass ModifySpool").not.toHaveBeenCalled();

        expect((await db.query("SELECT COUNT(*) AS n FROM items")).rows()).toEqual([{ n: count }]);

        // Second guarded upsert: updates only flag=true rows (even indices) and inserts new ones.
        const second = [
          { id: "k_00000", flag: false, a: "updated0", b: "x" }, // flag was true -> updated
          { id: "k_00001", flag: false, a: "skipped1", b: "x" }, // flag was false -> skipped
          { id: "k_99999", flag: true, a: "brand", b: "new" }, // inserted
        ];
        await db.transaction(async (tx) => {
          await tx.upsert("items", second, {
            conflictWhere: { column: "flag", operator: "=", value: true },
          });
        });
        expect(pushSpy).not.toHaveBeenCalled();

        const checked = (
          await db.query(
            "SELECT id, flag, g FROM items WHERE id IN ('k_00000', 'k_00001', 'k_99999') ORDER BY id",
          )
        ).rows();
        expect(checked).toEqual([
          { id: "k_00000", flag: false, g: "updated0:x" },
          { id: "k_00001", flag: false, g: "a1:b1" },
          { id: "k_99999", flag: true, g: "brand:new" },
        ]);

        // INSERT ... SELECT reads a table and must still spool for Halloween/isolation safety.
        await db.execute("INSERT INTO copy_items SELECT id, a FROM items");
        expect(pushSpy).toHaveBeenCalled();
        expect((await db.query("SELECT COUNT(*) AS n FROM copy_items")).rows()).toEqual([
          { n: count + 1 },
        ]);
      } finally {
        pushSpy.mockRestore();
      }
    } finally {
      await db.close();
    }
  });

  it("rolls back atomically on mid-batch UNIQUE, CHECK, generated-column, and cast failures past BATCH_ROWS", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute(
        `CREATE TABLE nums (
          id INTEGER PRIMARY KEY,
          u INTEGER UNIQUE,
          flag BOOLEAN NOT NULL,
          v INTEGER NOT NULL CHECK (v >= 0),
          ratio INTEGER GENERATED ALWAYS AS (100 / (v + 1)) STORED
        )`,
      );
      await db.insert("nums", [{ id: 0, u: 0, flag: true, v: 9 }]);

      const total = 5_000;
      const makeRows = () =>
        Array.from({ length: total }, (_, i) => ({
          id: i + 1,
          u: i + 1,
          flag: true,
          v: i % 10,
        }));

      // 1. UNIQUE violation on row 4500 (past BATCH_ROWS = 2048).
      const dupUnique = makeRows();
      dupUnique[4_500] = { id: 4_501, u: 0, flag: true, v: 1 };
      await expect(
        db.transaction((tx) =>
          tx.upsert("nums", dupUnique, {
            conflictWhere: { column: "flag", operator: "=", value: true },
          }),
        ),
      ).rejects.toMatchObject({ sqlState: "23505" });
      expect((await db.query("SELECT id, v FROM nums")).rows()).toEqual([{ id: 0, v: 9 }]);

      // 2. CHECK violation on row 4500.
      const badCheck = makeRows();
      badCheck[4_500] = { id: 4_501, u: 4_501, flag: true, v: -5 };
      await expect(
        db.transaction((tx) =>
          tx.upsert("nums", badCheck, {
            conflictWhere: { column: "flag", operator: "=", value: true },
          }),
        ),
      ).rejects.toMatchObject({ sqlState: "23514" });
      expect((await db.query("SELECT id, v FROM nums")).rows()).toEqual([{ id: 0, v: 9 }]);

      // 3. Generated column division by zero on row 4500 (v = -1 fails CHECK or ratio = 100/0).
      await db.execute(
        "CREATE TABLE divt (id INTEGER PRIMARY KEY, flag BOOLEAN NOT NULL, d INTEGER NOT NULL, q INTEGER GENERATED ALWAYS AS (100 / d) STORED)",
      );
      const badGen = Array.from({ length: total }, (_, i) => ({
        id: i + 1,
        flag: true,
        d: i === 4_500 ? 0 : 2,
      }));
      await expect(
        db.transaction((tx) =>
          tx.upsert("divt", badGen, {
            conflictWhere: { column: "flag", operator: "=", value: true },
          }),
        ),
      ).rejects.toMatchObject({ sqlState: "22012" });
      expect((await db.query("SELECT COUNT(*) AS n FROM divt")).rows()).toEqual([{ n: 0 }]);

      // 4. Cast error in BatchInputSource on row 4500.
      const badCast: Array<Record<string, unknown>> = makeRows();
      badCast[4_500] = { id: 4_501, u: 4_501, flag: true, v: "not-an-int" };
      await expect(
        db.transaction((tx) =>
          tx.upsert("nums", badCast as never, {
            conflictWhere: { column: "flag", operator: "=", value: true },
          }),
        ),
      ).rejects.toThrow();
      expect((await db.query("SELECT id, v FROM nums")).rows()).toEqual([{ id: 0, v: 9 }]);
    } finally {
      await db.close();
    }
  });

  it("fits at a 32 MiB cap alongside an open live query and parked cursor", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 32 * 1024 * 1024,
    });
    try {
      await db.execute(
        `CREATE TABLE t (
          id TEXT PRIMARY KEY,
          flag BOOLEAN NOT NULL,
          a TEXT,
          g TEXT GENERATED ALWAYS AS (coalesce(a, '') || '!') STORED
        )`,
      );
      await db.execute("CREATE INDEX idx_t_g ON t (g)");
      await db.insert("t", [
        { id: "k_0000", flag: true, a: "seed0" },
        { id: "k_0001", flag: false, a: "seed1" },
      ]);

      const store = db.liveQuery("SELECT COUNT(*) AS n FROM t");
      await new Promise<void>((resolve) => {
        store.subscribe(() => {
          if (store.getSnapshot().status === "ready") resolve();
        });
        if (store.getSnapshot().status === "ready") resolve();
      });
      const cursor = db.queryCursor("SELECT id, g FROM t ORDER BY id", [], { frameRows: 1 });
      const firstFrame = await cursor.next();
      expect(firstFrame.done).toBe(false);
      try {
        const batch = Array.from({ length: 4_000 }, (_, i) => ({
          id: `k_${String(i).padStart(4, "0")}`,
          flag: true,
          a: `val_${String(i)}`,
        }));
        await db.transaction((tx) =>
          tx.upsert("t", batch, { conflictWhere: { column: "flag", operator: "=", value: true } }),
        );
        // Cursor still sees its pre-upsert snapshot (2 rows total).
        const secondFrame = await cursor.next();
        expect(secondFrame.done).toBe(false);
        expect((await cursor.next()).done).toBe(true);
      } finally {
        await cursor.close();
        await store.close();
      }
      expect((await db.query("SELECT COUNT(*) AS n FROM t")).rows()).toEqual([{ n: 4_000 }]);
      expect(
        (await db.query("SELECT id, g FROM t WHERE id IN ('k_0000', 'k_0001') ORDER BY id")).rows(),
      ).toEqual([
        { id: "k_0000", g: "val_0!" },
        { id: "k_0001", g: "seed1!" },
      ]);
    } finally {
      await db.close();
    }
  });
});
