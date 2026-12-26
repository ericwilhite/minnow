/**
 * Group-segment point/batch fetches for ON CONFLICT DO UPDATE (`exec/point-fetch.ts`,
 * `exec/modify-upsert.ts`), compared against PostgreSQL (PGlite) over random rows and shapes,
 * plus work-count assertions (group opens, page loads/hits, scans).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { pointFetchWork } from "../exec/point-fetch.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(() => pg.close());

async function resetPg(): Promise<void> {
  await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
}

async function pgRows(sql: string): Promise<unknown[][]> {
  const res = await pg.query(sql);
  return res.rows.map((r) => Object.values(r as Record<string, unknown>));
}

async function sqlOutcome(work: Promise<unknown>): Promise<string> {
  try {
    await work;
    return "ok";
  } catch (error) {
    const err = error as { sqlState?: string; code?: string };
    return err.sqlState ?? err.code ?? String(error);
  }
}

describe("group-segment ON CONFLICT DO UPDATE", () => {
  it.each(seedsFor("next-upsert-group-pglite", [0xd201, 0xd202]))(
    "matches PGlite over flushed group segments for random rows, WHERE, text concat, RETURNING, ADD COLUMN, and error precedence (seed %i)",
    async (seed) => {
      const rand = mulberry32(seed);
      const nextInt = (lo: number, hi: number) => lo + Math.floor(rand() * (hi - lo + 1));

      await resetPg();
      const backend = new MemoryBackend();
      const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 32 << 20 });
      try {
        const ddl = [
          "CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL CHECK (v >= 0), g INT, u INT, pad TEXT)",
          "CREATE UNIQUE INDEX t_u ON t(u)",
          "CREATE INDEX t_g ON t(g, v)",
        ];
        for (const s of ddl) {
          await db.execute(s);
          await pg.exec(s);
        }

        // Seed 600 rows, then compact so they live in durable flushed group segments.
        const nRows = 600;
        const vals: string[] = [];
        for (let i = 1; i <= nRows; i++) {
          const v = nextInt(0, 40);
          const g = nextInt(1, 20);
          const pad = `'p${String(i)}_${String(nextInt(0, 99))}'`;
          vals.push(`(${String(i)}, ${String(v)}, ${String(g)}, ${String(i * 10)}, ${pad})`);
        }
        const seedSql = `INSERT INTO t VALUES ${vals.join(",")}`;
        await db.execute(seedSql);
        await pg.exec(seedSql);
        await db.compact();

        // Add a nullable column after flush to exercise missing-column handling in GroupMemoEntry.
        for (const s of ["ALTER TABLE t ADD COLUMN extra INT DEFAULT 7"]) {
          await db.execute(s);
          await pg.exec(s);
        }

        // 1. Batched DO UPDATE reading OLD columns + text concat + WHERE filter + mixed inserts.
        const step1Vals: string[] = [];
        const usedIds = new Set<number>();
        for (let k = 0; k < 450; k++) {
          const id = rand() < 0.7 ? nextInt(1, nRows) : nRows + 1 + k;
          if (usedIds.has(id)) continue;
          usedIds.add(id);
          const v = nextInt(1, 15);
          const g = nextInt(1, 20);
          const u = (nRows + 1000 + k) * 10;
          const pad = `'u${String(k)}'`;
          step1Vals.push(`(${String(id)}, ${String(v)}, ${String(g)}, ${String(u)}, ${pad}, 3)`);
        }
        const u1 =
          `INSERT INTO t(id, v, g, u, pad, extra) VALUES ${step1Vals.join(",")} ` +
          `ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v + COALESCE(t.extra, 0), ` +
          `pad = COALESCE(t.pad, '') || '|' || excluded.pad WHERE t.v % 2 = 0`;
        await db.execute(u1);
        await pg.exec(u1);

        // Compact again so newly written rows are also in durable group segments.
        await db.compact();

        // 2. Single-row RETURNING path over flushed group segments (exercises GroupMemoEntry in fetch()).
        const u2 =
          `INSERT INTO t(id, v, g, u, pad, extra) ` +
          `SELECT id, 2, g, u + 500000, 'r', 1 FROM t WHERE id <= 120 ` +
          `ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v, pad = excluded.pad || '_' || t.pad ` +
          `RETURNING id, v, pad`;
        const mRet = (await db.execute(u2)).tuples().sort((a, b) => Number(a[0]) - Number(b[0]));
        const pRet = (await pgRows(u2)).sort((a, b) => Number(a[0]) - Number(b[0]));
        expect(mRet).toEqual(pRet);

        // 3. Error precedence: row 1 violates CHECK (23514) before row 2 divides by zero (22012).
        const errSql =
          "INSERT INTO t(id, v, g, u, pad, extra) VALUES " +
          "(1, 1, 1, 900001, 'a', 1), (2, 1, 1, 900002, 'b', 1) " +
          "ON CONFLICT (id) DO UPDATE SET v = CASE WHEN t.id = 1 THEN -5 ELSE 10 / (t.id - 2) END";
        expect(await sqlOutcome(db.execute(errSql))).toBe(await sqlOutcome(pg.exec(errSql)));

        // 4. Duplicate target in same statement raises 21000.
        const dupSql =
          "INSERT INTO t(id, v, g, u, pad, extra) VALUES " +
          "(3, 1, 1, 900010, 'd1', 1), (3, 2, 1, 900011, 'd2', 1) " +
          "ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v";
        expect(await sqlOutcome(db.execute(dupSql))).toBe(await sqlOutcome(pg.exec(dupSql)));

        const verify = "SELECT id, v, g, u, pad, extra FROM t ORDER BY id";
        expect((await db.query(verify)).tuples()).toEqual(await pgRows(verify));
      } finally {
        await db.close();
      }
    },
    60_000,
  );

  it("reuses opened group segments and pages across rows with zero TableScan fallbacks", async () => {
    const backend = new MemoryBackend();
    const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 32 << 20 });
    try {
      const ROWS = 2_000;
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, pad TEXT)");
      await db.execute(
        `INSERT INTO t SELECT i, i % 100, md5(i::text) FROM generate_series(1, ${String(ROWS)}) s(i)`,
      );
      await db.compact();

      // Batched group-segment DO UPDATE: zero per-row TableScans, bounded group opens & page loads.
      Object.assign(pointFetchWork, {
        groupOpens: 0,
        groupReuses: 0,
        groupPageLoads: 0,
        groupPageHits: 0,
        groupBatchFetches: 0,
        scans: 0,
      });
      await db.execute(
        `INSERT INTO t SELECT id, 1, pad FROM t ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v, pad = excluded.pad || 'x'`,
      );
      expect(pointFetchWork.scans).toBe(0);
      expect(pointFetchWork.groupBatchFetches).toBeGreaterThan(0);
      expect(pointFetchWork.groupOpens).toBeLessThanOrEqual(4);
      expect(pointFetchWork.groupPageLoads).toBeLessThan(ROWS / 100);
      expect(
        (await db.query("SELECT count(*)::int, sum(length(pad))::int FROM t")).tuples(),
      ).toEqual([[ROWS, ROWS * 33]]);

      // Re-compact and test single-row RETURNING path: GroupMemoEntry reuses root, readers, and pages.
      await db.compact();
      Object.assign(pointFetchWork, {
        groupOpens: 0,
        groupReuses: 0,
        groupPageLoads: 0,
        groupPageHits: 0,
        groupBatchFetches: 0,
        scans: 0,
      });
      const ret = await db.execute(
        `INSERT INTO t SELECT id, 2, pad FROM t WHERE id <= 500 ON CONFLICT (id) DO UPDATE SET v = t.v + excluded.v RETURNING id`,
      );
      expect(ret.tuples()).toHaveLength(500);
      expect(pointFetchWork.scans).toBe(0);
      expect(pointFetchWork.groupReuses).toBeGreaterThan(490);
      expect(pointFetchWork.groupPageHits).toBeGreaterThan(490);
      expect(pointFetchWork.groupPageLoads).toBeLessThan(20);
    } finally {
      await db.close();
    }
  });
});
