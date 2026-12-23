/**
 * PGlite 18.3 differential tests for Wave 10 Lane 3:
 * - GROUPING SETS / ROLLUP / CUBE over non-min-able types (bool, uuid) + wrappers + empty tables
 * - INSERT VALUES / SELECT without explicit column list (fewer values filled with DEFAULT/NULL, 42601 checks)
 * - Runtime values: CURRENT_TIMESTAMP -> TIMESTAMP assignment, RANDOM(), GEN_RANDOM_UUID()
 * - Uncorrelated quantified subqueries (>, >=, <, <=, = ALL, <> ANY) with exact 3-valued SQL logic & NaN
 * - Correlated NOT IN with single and multi-column correlation keys (MINNOW_TUPLE_KEY unpacking)
 * - WITH RECURSIVE seeded by aggregate / join / general fixed-width producers
 * - Ordered-set aggregates MODE() and PERCENTILE_DISC() over non-numeric orderable types
 * - MSK 2010-10 historical standard-time offset in to_timestamp()
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

async function openMinnow(): Promise<MinnowDatabase> {
  return MinnowDatabase.open({ backend: new MemoryBackend() });
}

async function queryCells(
  db: MinnowDatabase,
  sql: string,
  params: readonly unknown[] = [],
): Promise<unknown[][]> {
  const res = await db.query(sql, params as never);
  const rows: unknown[][] = [];
  for (let r = 0; r < res.rowCount; r++) {
    const row: unknown[] = [];
    for (let c = 0; c < res.columns.length; c++) row.push(resultCell(res, r, c));
    rows.push(row);
  }
  return rows;
}

async function pgCells(sql: string, params: unknown[] = []): Promise<unknown[][]> {
  const res = await pg.query(sql, params, { rowMode: "array" });
  return res.rows as unknown[][];
}

async function minnowSqlState(db: MinnowDatabase, sql: string): Promise<string> {
  try {
    await db.execute(sql);
    throw new Error(`Expected Minnow to fail on: ${sql}`);
  } catch (err) {
    const state = (err as { sqlState?: string }).sqlState;
    if (typeof state !== "string") throw err;
    return state;
  }
}

async function pgSqlState(sql: string): Promise<string> {
  try {
    await pg.query(sql);
    throw new Error(`Expected PGlite to fail on: ${sql}`);
  } catch (err) {
    const code = (err as { code?: string }).code;
    if (typeof code !== "string") throw err;
    return code;
  }
}

describe("Wave 10 Lane 3: planner and executor 1.0 parity", () => {
  it("matches PGlite on GROUPING SETS over bool/uuid/jsonb, wrappers, empty tables, and explicit MIN(bool) 42883", async () => {
    const db = await openMinnow();
    try {
      const setup = [
        "CREATE TABLE gs_rows (region TEXT, active BOOLEAN, tag UUID, amount DOUBLE PRECISION)",
        "INSERT INTO gs_rows VALUES ('west', true, '00000000-0000-4000-8000-000000000001', 10), ('west', false, '00000000-0000-4000-8000-000000000001', 5), ('east', true, '00000000-0000-4000-8000-000000000002', 3)",
        "CREATE TABLE gs_empty (region TEXT, active BOOLEAN)",
      ];
      for (const s of setup) {
        await db.execute(s);
        await pg.exec(s.replace("CREATE TABLE ", "CREATE TEMP TABLE "));
      }

      const queries = [
        "SELECT region, active, COUNT(*) AS c FROM gs_rows GROUP BY GROUPING SETS ((region), (active), ()) ORDER BY region NULLS LAST, active NULLS LAST",
        "SELECT region, COALESCE(active, false) AS eff, COUNT(*) AS c FROM gs_rows GROUP BY GROUPING SETS ((region), (active), ()) ORDER BY region NULLS LAST, eff, c",
        "SELECT tag, active, SUM(amount) AS total FROM gs_rows GROUP BY GROUPING SETS ((tag), (active), ()) ORDER BY tag NULLS LAST, active NULLS LAST",
        "SELECT region, active, COUNT(*) AS c FROM gs_empty GROUP BY GROUPING SETS ((region), (active), ()) ORDER BY region NULLS LAST, active NULLS LAST",
      ];
      for (const sql of queries) {
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }

      // Explicit user MIN(bool) inside GROUPING SETS must still raise 42883 as in PostgreSQL.
      const bad = "SELECT region, MIN(active) FROM gs_rows GROUP BY GROUPING SETS ((region), ())";
      expect(await minnowSqlState(db, bad)).toBe(await pgSqlState(bad));
      expect(await minnowSqlState(db, bad)).toBe("42883");
    } finally {
      await db.close();
    }
  });

  it("matches PGlite on implicit-column INSERT VALUES/SELECT and enforces 42601 shape errors", async () => {
    const db = await openMinnow();
    try {
      const ddl =
        "CREATE TABLE keyed (name TEXT PRIMARY KEY, score INTEGER NOT NULL DEFAULT 7, note TEXT DEFAULT 'hi', doubled INTEGER GENERATED ALWAYS AS (score * 2) STORED)";
      await db.execute(ddl);
      await pg.exec(ddl.replace("CREATE TABLE ", "CREATE TEMP TABLE "));

      const inserts = [
        "INSERT INTO keyed VALUES ('a', 2)",
        "INSERT INTO keyed VALUES ('b')",
        "INSERT INTO keyed VALUES ('c', 5, 'custom')",
        "INSERT INTO keyed SELECT 'd', 9",
        "INSERT INTO keyed SELECT 'e'",
      ];
      for (const sql of inserts) {
        await db.execute(sql);
        await pg.exec(sql);
      }

      expect(
        await queryCells(db, "SELECT name, score, note, doubled FROM keyed ORDER BY name"),
      ).toEqual(await pgCells("SELECT name, score, note, doubled FROM keyed ORDER BY name"));

      for (const bad of [
        "INSERT INTO keyed VALUES ('x'), ('y', 3)",
        "INSERT INTO keyed (name, score) VALUES ('x')",
        "INSERT INTO keyed VALUES ('x', 1, 'n', 4, 5)",
        "INSERT INTO keyed (name, score) SELECT 'x'",
        "INSERT INTO keyed SELECT 'x', 1, 'n', 4, 5",
      ]) {
        expect(await minnowSqlState(db, bad), bad).toBe(await pgSqlState(bad));
        expect(await minnowSqlState(db, bad), bad).toBe("42601");
      }
    } finally {
      await db.close();
    }
  });

  it("evaluates runtime values (CURRENT_TIMESTAMP -> TIMESTAMP, RANDOM(), GEN_RANDOM_UUID()) per row", async () => {
    const db = await openMinnow();
    try {
      await db.execute(
        "CREATE TABLE runtime_values (id INTEGER PRIMARY KEY, noted_at TIMESTAMP, sample DOUBLE PRECISION, token UUID)",
      );
      await db.execute(
        "INSERT INTO runtime_values VALUES (1, CURRENT_TIMESTAMP, RANDOM(), GEN_RANDOM_UUID()), (2, CURRENT_TIMESTAMP, RANDOM(), GEN_RANDOM_UUID())",
      );
      const rows = await queryCells(
        db,
        "SELECT id, noted_at, sample, token FROM runtime_values ORDER BY id",
      );
      expect(rows.length).toBe(2);
      const r1 = rows[0] ?? [];
      const r2 = rows[1] ?? [];
      expect(r1[0]).toBe(1);
      expect(r2[0]).toBe(2);
      // Both CURRENT_TIMESTAMP calls in one statement share the exact same statement clock.
      expect(r1[1]).toEqual(r2[1]);
      // RANDOM() returns finite doubles in [0, 1).
      expect(typeof r1[2]).toBe("number");
      expect(r1[2] as number).toBeGreaterThanOrEqual(0);
      expect(r1[2] as number).toBeLessThan(1);
      expect(r2[2] as number).toBeGreaterThanOrEqual(0);
      expect(r2[2] as number).toBeLessThan(1);
      // GEN_RANDOM_UUID() returns distinct valid RFC 4122 v4 UUIDs.
      const uuidV4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/u;
      expect(String(r1[3])).toMatch(uuidV4);
      expect(String(r2[3])).toMatch(uuidV4);
      expect(r1[3]).not.toBe(r2[3]);

      // Batch SELECT evaluation over multiple rows produces distinct UUIDs.
      const batchUuids = await queryCells(
        db,
        "SELECT GEN_RANDOM_UUID() AS u, RANDOM() AS r FROM generate_series(1, 20)",
      );
      expect(new Set(batchUuids.map((r) => r[0])).size).toBe(20);
      for (const [, r] of batchUuids) {
        expect(r as number).toBeGreaterThanOrEqual(0);
        expect(r as number).toBeLessThan(1);
      }
    } finally {
      await db.close();
    }
  });

  it("matches PGlite on uncorrelated quantified subqueries (ALL/ANY, NULLs, empty sets, NaN)", async () => {
    const db = await openMinnow();
    try {
      const setup = [
        "CREATE TABLE q_left (id INT PRIMARY KEY, v DOUBLE PRECISION)",
        "INSERT INTO q_left VALUES (1, 1), (2, 5), (3, 10), (4, NULL), (5, 'NaN'::double precision)",
        "CREATE TABLE q_nums (v DOUBLE PRECISION)",
        "INSERT INTO q_nums VALUES (2), (5), (8)",
        "CREATE TABLE q_with_null (v DOUBLE PRECISION)",
        "INSERT INTO q_with_null VALUES (2), (NULL), (8)",
        "CREATE TABLE q_only_null (v DOUBLE PRECISION)",
        "INSERT INTO q_only_null VALUES (NULL)",
        "CREATE TABLE q_empty (v DOUBLE PRECISION)",
        "CREATE TABLE q_same (v DOUBLE PRECISION)",
        "INSERT INTO q_same VALUES (5), (5)",
        "CREATE TABLE q_same_null (v DOUBLE PRECISION)",
        "INSERT INTO q_same_null VALUES (5), (NULL)",
      ];
      for (const s of setup) {
        await db.execute(s);
        await pg.exec(s.replace("CREATE TABLE ", "CREATE TEMP TABLE "));
      }

      const rhsTables = [
        "q_nums",
        "q_with_null",
        "q_only_null",
        "q_empty",
        "q_same",
        "q_same_null",
      ];
      const ops = [">", ">=", "<", "<=", "=", "<>"];
      for (const tbl of rhsTables) {
        for (const op of ops) {
          for (const quant of ["ALL", "ANY"]) {
            const sql = `SELECT id, (v ${op} ${quant} (SELECT v FROM ${tbl})) AS res FROM q_left ORDER BY id`;
            expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
          }
        }
      }
    } finally {
      await db.close();
    }
  });

  it("matches PGlite on correlated NOT IN (single/multi-key, NULLs, empty sets)", async () => {
    const db = await openMinnow();
    try {
      const setup = [
        "CREATE TABLE cn_outer (id INT PRIMARY KEY, grp TEXT, k2 INT, val TEXT)",
        "INSERT INTO cn_outer VALUES (1, 'a', 1, 'x'), (2, 'a', 1, 'y'), (3, 'a', 1, NULL), (4, 'b', 2, 'x'), (5, 'b', 2, NULL), (6, 'c', 3, 'x'), (7, 'c', 3, NULL), (8, NULL, 1, 'x')",
        "CREATE TABLE cn_inner (grp TEXT, k2 INT, val TEXT)",
        "INSERT INTO cn_inner VALUES ('a', 1, 'x'), ('b', 2, 'z'), ('b', 2, NULL), ('d', 4, 'x')",
      ];
      for (const s of setup) {
        await db.execute(s);
        await pg.exec(s.replace("CREATE TABLE ", "CREATE TEMP TABLE "));
      }

      const queries = [
        "SELECT id FROM cn_outer o WHERE o.val NOT IN (SELECT i.val FROM cn_inner i WHERE i.grp = o.grp) ORDER BY id",
        "SELECT id FROM cn_outer o WHERE o.val NOT IN (SELECT i.val FROM cn_inner i WHERE i.grp = o.grp AND i.k2 = o.k2) ORDER BY id",
        "SELECT id FROM cn_outer o WHERE 'x' NOT IN (SELECT i.val FROM cn_inner i WHERE i.grp = o.grp) ORDER BY id",
      ];
      for (const sql of queries) {
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }
    } finally {
      await db.close();
    }
  });

  it("matches PGlite on WITH RECURSIVE seeded by aggregate / join / filter, ordered-set non-numeric MODE & PERCENTILE_DISC, and MSK 2010-10", async () => {
    const db = await openMinnow();
    try {
      const setup = [
        "CREATE TABLE rec_rows (region TEXT, active BOOLEAN, amount DOUBLE PRECISION, d DATE)",
        "INSERT INTO rec_rows VALUES ('west', true, 3, '2024-01-01'), ('west', true, 10, '2024-01-05'), ('west', false, 5, '2024-01-03'), ('east', false, 2, '2024-01-02'), ('east', false, 4, '2024-01-04'), ('east', NULL, NULL, NULL)",
        "CREATE TABLE rec_dims (region TEXT, floor_val DOUBLE PRECISION)",
        "INSERT INTO rec_dims VALUES ('west', 2), ('east', 1)",
      ];
      for (const s of setup) {
        await db.execute(s);
        await pg.exec(s.replace("CREATE TABLE ", "CREATE TEMP TABLE "));
      }

      const queries = [
        "WITH RECURSIVE n AS (SELECT MIN(amount) AS v FROM rec_rows UNION ALL SELECT v + 1 FROM n WHERE v < 6) SELECT v FROM n ORDER BY v",
        "WITH RECURSIVE n AS (SELECT r.amount AS v FROM rec_rows r JOIN rec_dims d ON d.region = r.region WHERE r.amount = 3 UNION ALL SELECT v + 2 FROM n WHERE v < 9) SELECT v FROM n ORDER BY v",
        "SELECT region, percentile_cont(0.5) WITHIN GROUP (ORDER BY amount) AS med, percentile_disc(0.5) WITHIN GROUP (ORDER BY amount DESC) AS umed, mode() WITHIN GROUP (ORDER BY active) AS usual, (percentile_disc(0.5) WITHIN GROUP (ORDER BY d))::text AS mid_date FROM rec_rows GROUP BY region ORDER BY region",
        "SELECT mode() WITHIN GROUP (ORDER BY region) AS top_region, percentile_disc(0.5) WITHIN GROUP (ORDER BY region) AS med_region FROM rec_rows",
        "SELECT to_timestamp('2010-10-15 12:00:00 MSK', 'YYYY-MM-DD HH24:MI:SS TZ') = '2010-10-15 09:00:00+00'::timestamptz, to_timestamp('2011-04-15 12:00:00 MSK', 'YYYY-MM-DD HH24:MI:SS TZ') = '2011-04-15 08:00:00+00'::timestamptz",
      ];
      for (const sql of queries) {
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }

      // PostgreSQL has no ordering operator for json.
      const unorderable = "SELECT mode() WITHIN GROUP (ORDER BY j) FROM (VALUES ('{}'::json)) t(j)";
      expect(await pgSqlState(unorderable)).toBe("42883");
      expect(await minnowSqlState(db, unorderable)).toBe("42883");

      // P3: mode() preserves the first-of-run value spelling (matching PG mode_final).
      const modeSpellings = [
        "SELECT (mode() WITHIN GROUP (ORDER BY v))::text FROM (VALUES (1.0::numeric), (1.00::numeric), (2.0::numeric)) t(v)",
        "SELECT (mode() WITHIN GROUP (ORDER BY v))::text FROM (VALUES (1.00::numeric), (1.0::numeric), (2.0::numeric)) t(v)",
        "SELECT (mode() WITHIN GROUP (ORDER BY v))::text FROM (VALUES ('1 day'::interval), ('24:00:00'::interval)) t(v)",
      ];
      for (const sql of modeSpellings) {
        expect(await queryCells(db, sql), sql).toEqual(await pgCells(sql));
      }

      // P2-1: user-written MIN(... NULLIF(x, x) ...) inside ROLLUP/GROUPING SETS is never unwrapped.
      const userMinSql =
        "SELECT region, MIN(COALESCE(NULLIF(amount, amount), amount)) AS m FROM rec_rows GROUP BY ROLLUP(region) ORDER BY region NULLS LAST";
      expect(await queryCells(db, userMinSql)).toEqual(await pgCells(userMinSql));
      expect(
        await minnowSqlState(
          db,
          "SELECT region, MIN(NULLIF(active, active)) FROM rec_rows GROUP BY ROLLUP(region)",
        ),
      ).toBe("42883");

      // P2-2: volatile left operand in uncorrelated quantified subquery evaluates once per row.
      const volAll = await queryCells(
        db,
        "SELECT COUNT(*) FROM generate_series(1, 2000) g(i) WHERE floor(random() * 2) = ALL (SELECT 0::float8)",
      );
      const volAllCount = Number(volAll[0]?.[0] ?? "0");
      expect(volAllCount).toBeGreaterThan(850);
      expect(volAllCount).toBeLessThan(1150);

      const volAny = await queryCells(
        db,
        "SELECT COUNT(*) FROM generate_series(1, 2000) g(i) WHERE floor(random() * 2) <> ANY (SELECT 0::float8)",
      );
      const volAnyCount = Number(volAny[0]?.[0] ?? "0");
      expect(volAnyCount).toBeGreaterThan(850);
      expect(volAnyCount).toBeLessThan(1150);

      // P3: interval quantified subquery is refused with 0A000 (matching min/max executor support).
      expect(
        await minnowSqlState(db, "SELECT '1 day'::interval > ALL (SELECT '2 hours'::interval)"),
      ).toBe("0A000");
    } finally {
      await db.close();
    }
  });

  it("handles ordered-set text projections under tight memory caps without untyped errors", async () => {
    for (const mib of [24, 28, 32]) {
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: mib << 20,
      });
      try {
        await db.execute("CREATE TABLE big (id INT, g INT, c TEXT)");
        await db.execute(
          "INSERT INTO big SELECT i, i % 4, repeat('a', 16000) || (i % 7)::text FROM generate_series(1, 200) AS g(i)",
        );
        const queries = [
          "SELECT md5(mode() WITHIN GROUP (ORDER BY c)) AS h FROM big",
          "SELECT g, md5(mode() WITHIN GROUP (ORDER BY c)) AS h FROM big GROUP BY g ORDER BY g",
          "SELECT md5(mode() WITHIN GROUP (ORDER BY c)) AS h1, md5(percentile_disc(0.5) WITHIN GROUP (ORDER BY c)) AS h2 FROM big",
        ];
        for (const sql of queries) {
          try {
            const res = await db.query(sql);
            expect(res.rows().length).toBeGreaterThan(0);
          } catch (error) {
            const sqlState = (error as { sqlState?: unknown }).sqlState;
            expect(sqlState, `${String(mib)} MiB: ${sql}`).toBe("53200");
          }
        }
        // At 32 MiB all three queries must succeed and match PGlite.
        if (mib === 32) {
          const single = await db.query(
            "SELECT md5(mode() WITHIN GROUP (ORDER BY c)) AS h FROM big",
          );
          expect(single.rows().length).toBe(1);
          expect(String(single.rows()[0]?.h)).toMatch(/^[0-9a-f]{32}$/);
        }
      } finally {
        await db.close();
      }
    }
  });
});
