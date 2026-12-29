/**
 * Zero-copy resident memtable scans verified against PostgreSQL (PGlite):
 * filtered (sparse, dense, empty, all-match), unfiltered (full and LIMIT),
 * deletions, catalog-only added columns, wide strings, deterministic error order,
 * concurrent writer appends/rollbacks/compaction during open cursors, and tight
 * memory caps (32 / 64 / 128 MiB).
 *
 * Law: A scan over resident memtable chunks must return the exact rows and deterministic
 * SQL errors (including LIMIT prefix semantics) as PostgreSQL, never expose uncommitted or
 * mutated writer bytes to a reader borrowing a chunk, and fit within 32 / 64 / 128 MiB caps.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, RESIDENT_SCAN_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const reach = createReach("next-resident-scan", RESIDENT_SCAN_REACH);
afterAll(() => reach.assertReached());

function norm(rows: ReadonlyArray<Record<string, unknown>>): string[] {
  return rows.map((row) =>
    Object.keys(row)
      .sort()
      .map((k) => {
        const v = row[k];
        if (v === null || v === undefined) return `${k}=null`;
        if (typeof v === "bigint") return `${k}=${v.toString()}`;
        if (typeof v === "string" || typeof v === "number" || typeof v === "boolean")
          return `${k}=${String(v)}`;
        return `${k}=${JSON.stringify(v)}`;
      })
      .join("|"),
  );
}

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
});
afterAll(async () => {
  await pg.close();
});

for (const seed of seedsFor("next-resident-scan-pglite", [70101, 70102])) {
  it(`matches PGlite across multi-chunk resident scans, deletions, added columns, wide strings, and errors (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const rand = mulberry32(seed);
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 64 << 20,
    });
    const schema = `s_${String(seed)}`;
    try {
      await pg.exec(`DROP SCHEMA IF EXISTS ${schema} CASCADE; CREATE SCHEMA ${schema}`);
      const ddl = `CREATE TABLE t (
        id INTEGER PRIMARY KEY,
        g INTEGER NOT NULL,
        x INTEGER,
        tag TEXT,
        big BIGINT,
        flag BOOLEAN NOT NULL
      )`;
      await db.execute(ddl);
      await pg.exec(`SET search_path TO ${schema}; ${ddl}`);

      // Insert 4,500 rows (> 2 full MEMORY_CHUNK_ROWS chunks, stays resident in memtable).
      const total = 4500;
      const batchSize = 500;
      for (let start = 1; start <= total; start += batchSize) {
        const tuples: string[] = [];
        for (let id = start; id < start + batchSize && id <= total; id++) {
          const g = Math.floor(rand() * 120);
          const x = id % 17 === 0 ? 0 : (id % 9) + 1;
          // Some rows carry wide strings (~2 KiB) while most carry short strings.
          const tag =
            id % 19 === 0
              ? `'${"w".repeat(2048)}-${String(id)}'`
              : id % 7 === 0
                ? "NULL"
                : `'row-${String(id)}'`;
          const big = 5_000_000_000 + id;
          const flag = id % 3 === 0 ? "true" : "false";
          tuples.push(
            `(${String(id)}, ${String(g)}, ${String(x)}, ${tag}, ${String(big)}, ${flag})`,
          );
        }
        const sql = `INSERT INTO t VALUES ${tuples.join(",")}`;
        await db.execute(sql);
        await pg.exec(sql);
      }
      reach.reach("with-wide-strings");

      const checkSql = async (sql: string, label: string) => {
        const mRows = (await db.query<Record<string, unknown>>(sql)).rows();
        const pRes = await pg.query<Record<string, unknown>>(sql);
        expect(norm(mRows), label).toEqual(norm(pRes.rows));
        return mRows;
      };

      // Filtered sparse, dense, empty, all-match
      const sparseRows = await checkSql(
        "SELECT id, g, tag, big, flag FROM t WHERE g = 7 ORDER BY id",
        "filtered-sparse",
      );
      expect(sparseRows.length).toBeGreaterThan(0);
      reach.reach("filtered-sparse");

      const denseRows = await checkSql(
        "SELECT id, g, tag FROM t WHERE g < 80 ORDER BY id",
        "filtered-dense",
      );
      expect(denseRows.length).toBeGreaterThan(2000);
      reach.reach("filtered-dense");

      const emptyRows = await checkSql(
        "SELECT id, tag FROM t WHERE g = 999 ORDER BY id",
        "filtered-empty",
      );
      expect(emptyRows.length).toBe(0);
      reach.reach("filtered-empty");

      const allRows = await checkSql(
        "SELECT id, g FROM t WHERE g >= 0 ORDER BY id",
        "filtered-all-match",
      );
      expect(allRows.length).toBe(total);
      reach.reach("filtered-all-match");

      // Unfiltered full and LIMIT
      const fullRows = await checkSql("SELECT id, g, tag FROM t ORDER BY id", "unfiltered-full");
      expect(fullRows.length).toBe(total);
      reach.reach("unfiltered-full");

      const limRows = await checkSql(
        "SELECT id, g, tag FROM t ORDER BY id LIMIT 37",
        "unfiltered-limit",
      );
      expect(limRows.length).toBe(37);
      reach.reach("unfiltered-limit");

      // Trailing-only deletions inside a chunk (rows 0..1023 live, 1024..2047 deleted in chunk 0):
      // `this.#start === 0 && this.#liveEnd < length` must never leak deleted trailing rows.
      const trailDel = "DELETE FROM t WHERE id > 1024 AND id <= 2048";
      await db.execute(trailDel);
      await pg.exec(trailDel);
      await checkSql("SELECT id, g, tag FROM t WHERE g = 7 ORDER BY id", "trailing-del-filtered");
      await checkSql("SELECT id, g FROM t ORDER BY id", "trailing-del-unfiltered");
      reach.reach("with-trailing-deletions");

      // Deletions (both sparse & dense ranges)
      const delSql = "DELETE FROM t WHERE id % 5 = 0 OR (id >= 2000 AND id <= 2500)";
      await db.execute(delSql);
      await pg.exec(delSql);
      await checkSql("SELECT id, g, tag FROM t WHERE g = 7 ORDER BY id", "deleted-filtered");
      await checkSql("SELECT id, g FROM t ORDER BY id LIMIT 100", "deleted-limit");
      reach.reach("with-deletions");

      // Catalog-only ADD COLUMN DEFAULT on resident memtable
      const alterSql = "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'added'";
      await db.execute(alterSql);
      await pg.exec(alterSql);
      await checkSql("SELECT id, extra FROM t WHERE g = 7 ORDER BY id", "added-col-filtered");
      await checkSql("SELECT id, extra FROM t ORDER BY id LIMIT 25", "added-col-unfiltered");
      reach.reach("with-added-column");

      // Deterministic SQL data error: LIMIT 1 before failing row vs full scan raising 22012.
      // Row id = 1 has x = 2 (succeeds: 100 / 2 = 50); row id = 17 has x = 0 (fails: 22012).
      const errLim = await checkSql(
        "SELECT id FROM t WHERE 100 / x = 50 LIMIT 1",
        "error-limit-prefix",
      );
      expect(errLim.length).toBe(1);
      reach.reach("error-limit-prefix");

      let minnowCode: string | null = null;
      try {
        await db.query("SELECT id FROM t WHERE 100 / x = 50");
      } catch (error) {
        minnowCode = (error as { sqlState?: string }).sqlState ?? "ERR";
      }
      let pgCode: string | null = null;
      try {
        await pg.query("SELECT id FROM t WHERE 100 / x = 50");
      } catch (error) {
        pgCode = (error as { code?: string }).code ?? "ERR";
      }
      expect(minnowCode).toBe("22012");
      expect(pgCode).toBe("22012");
      reach.reach("error-raised");

      // Concurrent writer appends, savepoint rollbacks, and compaction while a streaming cursor
      // (no ORDER BY, so MemorySegmentScan stays open across chunks) reads resident borrowed chunks.
      const baseline = (
        await db.query<Record<string, unknown>>("SELECT id, g, tag FROM t WHERE g = 7 ORDER BY id")
      ).rows();
      const cursor = db.cursor<Record<string, unknown>>(
        "SELECT id, g, tag FROM t WHERE g = 7",
        [],
        {
          frameRows: 5,
        },
      );
      const collected: Array<Record<string, unknown>> = [];
      try {
        let step = 0;
        for await (const chunk of cursor) {
          for (const row of chunk.rows()) {
            collected.push(row);
            step++;
            if (step === 2) {
              await db.execute(
                "INSERT INTO t (id, g, x, tag, big, flag, extra) VALUES (90001, 7, 1, 'late-append', 9, true, 'x')",
              );
              reach.reach("concurrent-writer-append");
            } else if (step === 4) {
              await db.execute("BEGIN");
              await db.execute("SAVEPOINT sp1");
              await db.execute(
                "INSERT INTO t (id, g, x, tag, big, flag, extra) VALUES (90002, 7, 1, 'rolled-back', 9, true, 'x')",
              );
              await db.execute("ROLLBACK TO SAVEPOINT sp1");
              await db.execute("COMMIT");
              reach.reach("concurrent-writer-rollback");
            } else if (step === 6) {
              await db.compact({ tableName: "t" });
              reach.reach("concurrent-flush-during-cursor");
            }
          }
        }
      } finally {
        await cursor.close();
      }
      collected.sort((a, b) => Number(a.id) - Number(b.id));
      expect(norm(collected)).toEqual(norm(baseline));
    } finally {
      await db.close();
    }
  });
}

it("runs resident filtered and unfiltered scans without refusals at 32, 64, and 128 MiB caps", async () => {
  reach.beginHistory();
  for (const [mib, state] of [
    [32, "cap-32m"],
    [64, "cap-64m"],
    [128, "cap-128m"],
  ] as const) {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: mib << 20,
    });
    try {
      await db.execute(
        "CREATE TABLE wide (id INTEGER PRIMARY KEY, g INTEGER NOT NULL, t1 TEXT, t2 TEXT, t3 TEXT, t4 TEXT)",
      );
      for (let at = 1; at <= 5000; at += 500) {
        const vals = Array.from(
          { length: 500 },
          (_, i) =>
            `(${String(at + i)}, ${String((at + i) % 100)}, 'alpha-${String(at + i)}', 'beta-${String(at + i)}', 'gamma-${String(at + i)}', 'delta-${String(at + i)}')`,
        ).join(",");
        await db.execute(`INSERT INTO wide VALUES ${vals}`);
      }
      const filtered = (
        await db.query("SELECT id, g, t1, t2, t3, t4 FROM wide WHERE g = 17 ORDER BY id")
      ).rows();
      expect(filtered.length).toBe(50);
      const full = (await db.query("SELECT id, g, t1 FROM wide ORDER BY id")).rows();
      expect(full.length).toBe(5000);
      reach.reach(state);
    } finally {
      await db.close();
    }
  }
});
