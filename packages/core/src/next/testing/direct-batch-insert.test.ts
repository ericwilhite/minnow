/**
 * Verifies pure batch INSERT and UPSERT bypass `ModifySpool` (streaming 2,048-row batches directly
 * from `BatchInputSource` into `ReturningWriter`/`UpsertWriter`) while preserving atomicity,
 * PostgreSQL conflict/guard/generated-column semantics, tight-cap admission, and concurrent reads.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { describe, expect, it, vi } from "vitest";
import { createReach, DIRECT_BATCH_UPSERT_WIDE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { ModifySpool } from "../exec/modify-spool.js";
import { OutputArena } from "../exec/kernels/vectors.js";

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

  for (const seed of seedsFor("next-direct-batch-upsert-wide", [0x256a, 0x256b])) {
    it(`direct batch db.upsert past MODIFY_ROWS (256) matches PGlite (seed ${String(seed)})`, async () => {
      const reach = createReach("direct batch upsert past 256", DIRECT_BATCH_UPSERT_WIDE_REACH);
      const pg = new PGlite();
      try {
        await fc.assert(
          fc.asyncProperty(
            fc.record({
              mode: fc.constantFrom("all-conflict", "mixed-insert-0", "where-guard", "dup-256"),
              rows: fc.integer({ min: 300, max: 620 }),
              withGenerated: fc.boolean(),
              stride: fc.integer({ min: 2, max: 5 }),
            }),
            async ({ mode, rows, withGenerated, stride }) => {
              reach.beginHistory();
              const db = await MinnowDatabase.open({
                backend: new MemoryBackend(),
                memoryLimitBytes: 128 * 1024 * 1024,
              });
              try {
                const genCol = withGenerated
                  ? ", gen TEXT GENERATED ALWAYS AS (coalesce(tag, '') || ':' || v::text) STORED"
                  : "";
                const ddl = `CREATE TABLE u (id INTEGER PRIMARY KEY, flag BOOLEAN, tag TEXT, v INTEGER${genCol})`;
                await pg.exec("DROP TABLE IF EXISTS u");
                await pg.exec(ddl);
                await db.execute(ddl);
                await db.execute("CREATE INDEX idx_u_tag ON u (tag)");
                if (withGenerated) await db.execute("CREATE INDEX idx_u_gen ON u (gen)");

                // Seed rows: in mixed-insert-0, deliberately omit id=0 so row 0 is an INSERT while
                // rows >= 256 are UPDATEs (catches out-of-bounds locator defaulting to rowId 0).
                const seedIds: number[] = [];
                for (let i = 0; i < rows; i++) {
                  if (mode === "mixed-insert-0" && (i === 0 || i % stride === 0)) continue;
                  seedIds.push(i);
                }
                const seedRows = seedIds.map((id) => ({
                  id,
                  flag: id % 3 === 0 ? true : id % 3 === 1 ? false : null,
                  tag: id % 4 === 0 ? null : `s${String(id)}`,
                  v: id,
                }));
                await db.insert("u", seedRows);
                const seedSql = seedRows
                  .map(
                    (r) =>
                      `(${String(r.id)},${r.flag === null ? "NULL" : r.flag ? "TRUE" : "FALSE"},${r.tag === null ? "NULL" : `'${r.tag}'`},${String(r.v)})`,
                  )
                  .join(",");
                await pg.exec(`INSERT INTO u(id,flag,tag,v) VALUES ${seedSql}`);

                const batch = Array.from({ length: rows }, (_, i) => ({
                  id: mode === "dup-256" && i === 270 ? 260 : i,
                  flag: true,
                  tag: i % 5 === 0 ? null : `n${String(i)}`,
                  v: i + 1000,
                }));
                const useWhere = mode === "where-guard";
                const batchSql = batch
                  .map(
                    (r) =>
                      `(${String(r.id)},TRUE,${r.tag === null ? "NULL" : `'${r.tag}'`},${String(r.v)})`,
                  )
                  .join(",");
                const pgUpsert = `INSERT INTO u(id,flag,tag,v) VALUES ${batchSql} ON CONFLICT (id) DO UPDATE SET flag = EXCLUDED.flag, tag = EXCLUDED.tag, v = EXCLUDED.v${useWhere ? " WHERE u.flag = TRUE" : ""}`;

                let minnowErr: string | null = null;
                let pgErr: string | null = null;
                const spoolSpy = vi.spyOn(ModifySpool.prototype, "push");
                try {
                  await db.upsert(
                    "u",
                    batch,
                    useWhere
                      ? { conflictWhere: { column: "flag", operator: "=", value: true } }
                      : {},
                  );
                } catch (error) {
                  minnowErr =
                    (error as { sqlState?: string }).sqlState ??
                    (error instanceof Error ? error.message : String(error));
                } finally {
                  expect(spoolSpy).not.toHaveBeenCalled();
                  spoolSpy.mockRestore();
                }
                try {
                  await pg.exec(pgUpsert);
                } catch (error) {
                  pgErr =
                    (error as { code?: string }).code ??
                    (error instanceof Error ? error.message : String(error));
                }

                expect(minnowErr).toBe(pgErr);
                const sel = withGenerated
                  ? "SELECT id, flag, tag, v, gen FROM u ORDER BY id"
                  : "SELECT id, flag, tag, v FROM u ORDER BY id";
                expect((await db.query(sel)).rows()).toEqual((await pg.query(sel)).rows);

                if (mode === "all-conflict") reach.reach("all-conflict past 256");
                if (mode === "mixed-insert-0") reach.reach("mixed insert-at-0 update-past-256");
                if (mode === "where-guard") reach.reach("conflictWhere filtered past 256");
                if (withGenerated && mode !== "dup-256")
                  reach.reach("generated column updated past 256");
                if (mode === "dup-256" && minnowErr === "21000")
                  reach.reach("duplicate past 256 raises 21000");
              } finally {
                await db.close();
              }
            },
          ),
          {
            seed,
            numRuns: 8,
            examples: [
              [{ mode: "all-conflict", rows: 320, withGenerated: false, stride: 2 }],
              [{ mode: "mixed-insert-0", rows: 340, withGenerated: true, stride: 3 }],
              [{ mode: "where-guard", rows: 310, withGenerated: true, stride: 2 }],
              [{ mode: "dup-256", rows: 300, withGenerated: false, stride: 2 }],
            ],
          },
        );
        reach.assertReached();
      } finally {
        await pg.close();
      }
    }, 60_000);
  }

  it("never overwrites row 0 on conflicts past index 255, handles 257-row updates and conflictWhere past 255, and fails loud on arena overflow", async () => {
    // Direct unit proof of the per-batch fail-loud guard.
    const arena = new OutputArena({ allocate: () => true, free: () => undefined }, 256);
    const { vector } = arena.flat({ kind: "int32", bits: 32 });
    expect(() => arena.assertBatch(256)).not.toThrow();
    expect(() => arena.assertBatch(257)).toThrow(RangeError);
    expect(() => {
      vector.length = 256;
    }).not.toThrow();
    expect(vector.length).toBe(256);
    expect(() => {
      vector.length = 257;
    }).toThrow(RangeError);
    expect(vector.length).toBe(256);
    arena.close();

    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 128 * 1024 * 1024,
    });
    try {
      // 1. Reviewer's silent wrong-row case: ids 1000, 2000, 3000 stored; upsert [2000, 300 new rows, 3000].
      await db.execute("CREATE TABLE rev (id INTEGER PRIMARY KEY, label TEXT NOT NULL)");
      await db.insert("rev", [
        { id: 1000, label: "one" },
        { id: 2000, label: "two" },
        { id: 3000, label: "three" },
      ]);
      const revBatch = [
        { id: 2000, label: "TWO" },
        ...Array.from({ length: 300 }, (_, i) => ({ id: 4000 + i, label: `new_${String(i)}` })),
        { id: 3000, label: "THREE" },
      ];
      const spoolSpy = vi.spyOn(ModifySpool.prototype, "push");
      try {
        await db.upsert("rev", revBatch);
        expect(spoolSpy).not.toHaveBeenCalled();
      } finally {
        spoolSpy.mockRestore();
      }
      expect(
        (
          await db.query("SELECT id, label FROM rev WHERE id IN (1000, 2000, 3000) ORDER BY id")
        ).rows(),
      ).toEqual([
        { id: 1000, label: "one" },
        { id: 2000, label: "TWO" },
        { id: 3000, label: "THREE" },
      ]);
      expect((await db.query("SELECT COUNT(*) AS n FROM rev")).rows()).toEqual([{ n: 303 }]);

      // 2. 257 stored rows updated in one direct batch.
      await db.execute("CREATE TABLE t257 (id INTEGER PRIMARY KEY, val TEXT NOT NULL)");
      await db.insert(
        "t257",
        Array.from({ length: 257 }, (_, i) => ({ id: i + 1, val: `old_${String(i + 1)}` })),
      );
      await db.upsert(
        "t257",
        Array.from({ length: 257 }, (_, i) => ({ id: i + 1, val: `new_${String(i + 1)}` })),
      );
      const rows257 = (await db.query("SELECT id, val FROM t257 ORDER BY id")).rows() as Array<{
        id: number;
        val: string;
      }>;
      expect(rows257).toHaveLength(257);
      expect(rows257[0]).toEqual({ id: 1, val: "new_1" });
      expect(rows257[255]).toEqual({ id: 256, val: "new_256" });
      expect(rows257[256]).toEqual({ id: 257, val: "new_257" });

      // 3. conflictWhere past place 255 (true, false, NULL guards).
      await db.execute("CREATE TABLE guard255 (id INTEGER PRIMARY KEY, flag BOOLEAN, val TEXT)");
      await db.insert(
        "guard255",
        Array.from({ length: 300 }, (_, i) => ({
          id: i,
          flag: i % 3 === 0 ? true : i % 3 === 1 ? false : null,
          val: `seed_${String(i)}`,
        })),
      );
      await db.upsert(
        "guard255",
        Array.from({ length: 300 }, (_, i) => ({
          id: i,
          flag: true,
          val: `upd_${String(i)}`,
        })),
        { conflictWhere: { column: "flag", operator: "=", value: true } },
      );
      const checkRows = (
        await db.query(
          "SELECT id, flag, val FROM guard255 WHERE id IN (0, 255, 256, 257, 258, 299) ORDER BY id",
        )
      ).rows();
      expect(checkRows).toEqual([
        { id: 0, flag: true, val: "upd_0" },
        { id: 255, flag: true, val: "upd_255" },
        { id: 256, flag: false, val: "seed_256" },
        { id: 257, flag: null, val: "seed_257" },
        { id: 258, flag: true, val: "upd_258" },
        { id: 299, flag: null, val: "seed_299" },
      ]);
    } finally {
      await db.close();
    }
  });
});
