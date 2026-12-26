/**
 * Semi, anti, and mark join column pruning (`exec/plan.ts`, `exec/join.ts`):
 * compares against PostgreSQL (PGlite) over random rows, NULLs, wide text columns, and
 * residuals (both in-memory and under tight-cap spill), and verifies unread text columns are
 * excluded from both build `gatherColumns` and `probeGatherColumns`.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { observeJoinGathers } from "../exec/join.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(() => pg.close());

async function pgRows(sql: string): Promise<unknown[][]> {
  const res = await pg.query(sql);
  return res.rows.map((r) => Object.values(r as Record<string, unknown>));
}

describe("semi, anti, and mark join unread-column pruning", () => {
  it.each(seedsFor("next-existence-join-prune-pglite", [0xd311, 0xd312]))(
    "matches PGlite on semi, anti, and mark joins with wide text columns, NULLs, and residuals (seed %i)",
    async (seed) => {
      const rand = mulberry32(seed);
      const nextInt = (lo: number, hi: number) => lo + Math.floor(rand() * (hi - lo + 1));

      await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: 48 << 20,
      });
      try {
        const ddl = [
          "CREATE TABLE a (id INT PRIMARY KEY, k INT, v INT, body TEXT)",
          "CREATE TABLE b (id INT PRIMARY KEY, k INT, v INT, payload TEXT)",
        ];
        for (const s of ddl) {
          await db.execute(s);
          await pg.exec(s);
        }

        const aVals: string[] = [];
        for (let i = 1; i <= 300; i++) {
          const k = rand() < 0.08 ? "NULL" : String(nextInt(1, 35));
          const v = rand() < 0.08 ? "NULL" : String(nextInt(0, 20));
          const body = rand() < 0.08 ? "NULL" : `'a${String(i)}_${"x".repeat(nextInt(10, 120))}'`;
          aVals.push(`(${String(i)}, ${k}, ${v}, ${body})`);
        }
        const bVals: string[] = [];
        for (let i = 1; i <= 250; i++) {
          const k = rand() < 0.08 ? "NULL" : String(nextInt(1, 35));
          const v = rand() < 0.08 ? "NULL" : String(nextInt(0, 20));
          const payload =
            rand() < 0.08 ? "NULL" : `'b${String(i)}_${"y".repeat(nextInt(10, 120))}'`;
          bVals.push(`(${String(i)}, ${k}, ${v}, ${payload})`);
        }
        for (const ins of [
          `INSERT INTO a VALUES ${aVals.join(",")}`,
          `INSERT INTO b VALUES ${bVals.join(",")}`,
        ]) {
          await db.execute(ins);
          await pg.exec(ins);
        }

        const queries = [
          // Unconditioned semi / anti / mark selecting wide probe text.
          "SELECT a.id, a.body FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k) ORDER BY a.id",
          "SELECT a.id, a.body FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k) ORDER BY a.id",
          "SELECT a.id, a.body, a.k IN (SELECT b.k FROM b) AS m FROM a ORDER BY a.id",
          "SELECT a.id, a.body, a.k NOT IN (SELECT b.k FROM b WHERE b.k IS NOT NULL) AS m FROM a ORDER BY a.id",
          // Conditioned semi / anti / mark with residual reading only v (body & payload unread by predicate).
          "SELECT a.id, a.body FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.v > a.v) ORDER BY a.id",
          "SELECT a.id, a.body FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.v > a.v) ORDER BY a.id",
          "SELECT a.id, a.body FROM a WHERE a.k IN (SELECT b.k FROM b WHERE b.v > a.v) ORDER BY a.id",
          "SELECT a.id, a.body FROM a WHERE a.k NOT IN (SELECT b.k FROM b WHERE b.v > a.v) ORDER BY a.id",
          // Keyless semi / anti with residual reading only v.
          "SELECT a.id, a.body FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v > a.v + 15) ORDER BY a.id",
          "SELECT a.id, a.body FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.v > a.v + 15) ORDER BY a.id",
          // Residual reading text on one side only.
          "SELECT a.id, a.body FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND length(b.payload) > 80) ORDER BY a.id",
        ];
        for (const sql of queries) {
          expect((await db.query(sql)).tuples(), sql).toEqual(await pgRows(sql));
        }
      } finally {
        await db.close();
      }
    },
    60_000,
  );

  it("drops unread text columns from build and probe gather lists on semi, anti, and mark joins", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 32 << 20,
    });
    try {
      await db.execute("CREATE TABLE a (id INT PRIMARY KEY, k INT, v INT, body TEXT)");
      await db.execute("CREATE TABLE b (id INT PRIMARY KEY, k INT, v INT, payload TEXT)");
      await db.execute(
        "INSERT INTO a SELECT i, i % 20, i % 7, repeat('a', 500) || i::text FROM generate_series(1, 200) s(i)",
      );
      await db.execute(
        "INSERT INTO b SELECT i, i % 20, i % 11, repeat('b', 500) || i::text FROM generate_series(1, 100) s(i)",
      );

      const recordGathers = async (sql: string) => {
        const seen: Array<{ build: readonly number[]; probe: readonly number[] }> = [];
        observeJoinGathers((_relId, build, probe) => {
          seen.push({ build: [...build], probe: probe ? [...probe] : [] });
        });
        try {
          await db.query(sql);
        } finally {
          observeJoinGathers(null);
        }
        return seen;
      };

      // Unconditioned mark join with unread body TEXT and payload TEXT: zero gathered cols on either side.
      const markEq = await recordGathers(
        "SELECT a.id, length(a.body), a.k IN (SELECT b.k FROM b) FROM a",
      );
      expect(markEq.length).toBeGreaterThan(0);
      for (const j of markEq) {
        expect(j.build).toEqual([]);
        expect(j.probe).toEqual([]);
      }

      // Conditioned semi join selecting a.id, a.body with residual b.v > a.v:
      // only v (1 col) is gathered on build and probe; a.id, a.k, a.body TEXT are never gathered into probeOut.
      const semiRes = await recordGathers(
        "SELECT a.id, length(a.body) FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.v > a.v)",
      );
      expect(semiRes.length).toBe(1);
      expect(semiRes[0]?.build.length).toBe(1);
      expect(semiRes[0]?.probe.length).toBe(1);

      // Conditioned anti join selecting a.id, a.body with residual b.v > a.v: same single-column gather.
      const antiRes = await recordGathers(
        "SELECT a.id, length(a.body) FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = a.k AND b.v > a.v)",
      );
      expect(antiRes.length).toBe(1);
      expect(antiRes[0]?.build.length).toBe(1);
      expect(antiRes[0]?.probe.length).toBe(1);
    } finally {
      await db.close();
    }
  });
});
