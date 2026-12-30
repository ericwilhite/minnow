/**
 * Direct unique-index probe-and-emit (exec/join-lookup.ts `DirectUniqueJoin`) checked against
 * PostgreSQL (PGlite) across generated histories, NULL keys, duplicate probe keys, recent row
 * updates/deletes/re-inserts, residual predicates, composite unique keys, mid-stream fallback,
 * duplicate-locator fallback, added-column defaults, and tight 22–32 MiB caps.
 *
 * Law: PostgreSQL LEFT/INNER JOIN semantics; memory governor admission/release invariants.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createReach, DIRECT_UNIQUE_JOIN_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { HashJoin } from "../exec/join.js";
import { Governor } from "../memory/governor.js";
import { oracleRows, type NextStatementResult } from "./differential-adapter.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

const reach = createReach("next-direct-unique-join-pglite", DIRECT_UNIQUE_JOIN_REACH);
afterAll(() => {
  reach.assertReached();
});

function rowsOf(res: NextStatementResult): Array<Record<string, unknown>> {
  if (res.kind !== "rows" || !("batches" in res)) throw new Error("Expected rows");
  return oracleRows(res);
}

function normalizeRow(row: Record<string, unknown>): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const key of Object.keys(row).sort()) {
    const v = row[key];
    out[key] = typeof v === "bigint" ? Number(v) : v;
  }
  return out;
}

function bag(rows: ReadonlyArray<Record<string, unknown>>): string[] {
  return rows.map((row) => JSON.stringify(normalizeRow(row))).sort();
}

async function pgRows(sql: string): Promise<Array<Record<string, unknown>>> {
  const res = await pg.query<Record<string, unknown>>(sql);
  return res.rows;
}

async function execBoth(core: StorageCore, sql: string): Promise<void> {
  await core.execute(sql);
  await pg.exec(sql);
}

async function expectSameRows(core: StorageCore, sql: string, label: string): Promise<void> {
  const got = rowsOf(await core.execute(sql));
  const want = await pgRows(sql);
  expect(bag(got), `${label}: ${sql}`).toEqual(bag(want));
}

describe("DirectUniqueJoin differential against PostgreSQL", () => {
  const seeds = seedsFor("direct-unique-join-pglite", [101, 202, 303, 404]);

  for (const seed of seeds) {
    it(`matches PostgreSQL across generated mutations, fallbacks, and tight caps (seed ${String(seed)})`, async () => {
      reach.beginHistory();
      const rand = mulberry32(seed);
      const capMiB = seed % 2 === 0 ? 22 : 32;
      const core = new StorageCore(256);
      await core.open();
      const tightCore = new StorageCore(256);
      Object.assign(tightCore.harness, { governor: new Governor(capMiB * 1024 * 1024) });
      await tightCore.open();
      const suffix = `_${String(seed)}`;
      const pTbl = `duj_p${suffix}`;
      const u1Tbl = `duj_u1${suffix}`;
      const u2Tbl = `duj_u2${suffix}`;
      const empTbl = `duj_emp${suffix}`;
      const compTbl = `duj_comp${suffix}`;

      try {
        const execAll = async (sql: string) => {
          await execBoth(core, sql);
          await tightCore.execute(sql);
        };
        await execAll(
          `CREATE TABLE ${pTbl} (id INT PRIMARY KEY, k1 INT, k2 TEXT, c1 INT, c2 INT, threshold INT, note TEXT)`,
        );
        await execAll(
          `CREATE TABLE ${u1Tbl} (id INT PRIMARY KEY, label TEXT, score INT, tag TEXT)`,
        );
        await execAll(`CREATE TABLE ${u2Tbl} (code TEXT PRIMARY KEY, info TEXT, amt INT)`);
        await execAll(`CREATE TABLE ${empTbl} (id INT PRIMARY KEY, val TEXT)`);
        await execAll(
          `CREATE TABLE ${compTbl} (id INT PRIMARY KEY, a INT, b INT, payload TEXT, UNIQUE (a, b))`,
        );

        // Seed right-side unique tables (stored after compact).
        const u1Rows = Array.from({ length: 240 }, (_, i) => {
          const id = i + 1;
          const label = id % 7 === 0 ? null : `u1-${String(seed)}-${String(id)}`;
          return `(${String(id)}, ${label === null ? "NULL" : `'${label}'`}, ${String((id * 17) % 100)}, 't${String(id % 9)}')`;
        });
        await execAll(`INSERT INTO ${u1Tbl} VALUES ${u1Rows.join(", ")}`);

        const u2Rows = Array.from({ length: 180 }, (_, i) => {
          const id = i + 1;
          const info = id % 6 === 0 ? null : `info-${String(id)}`;
          return `('k${String(id)}', ${info === null ? "NULL" : `'${info}'`}, ${String(id * 3)})`;
        });
        await execAll(`INSERT INTO ${u2Tbl} VALUES ${u2Rows.join(", ")}`);

        const compRows = Array.from({ length: 80 }, (_, i) => {
          const id = i + 1;
          const a = Math.floor(i / 8) + 1;
          const b = i % 8 === 0 ? null : (i % 8) + 1;
          return `(${String(id)}, ${String(a)}, ${b === null ? "NULL" : String(b)}, 'cp-${String(id)}')`;
        });
        await execAll(`INSERT INTO ${compTbl} VALUES ${compRows.join(", ")}`);

        // Compact right tables into stored segments so subsequent mutations span stored + memory.
        await core.harness.path.compact();
        await tightCore.harness.path.compact();

        // Apply recent updates, deletes, and delete+re-insert of the SAME unique key in memtables.
        const delId = 10 + Math.floor(rand() * 20);
        const reinsertId = 40 + Math.floor(rand() * 20);
        const updValId = 70 + Math.floor(rand() * 20);
        const updKeyOld = 100 + Math.floor(rand() * 20);
        const updKeyNew = 500 + (seed % 50);

        await execAll(`DELETE FROM ${u1Tbl} WHERE id = ${String(delId)}`);
        await execAll(`DELETE FROM ${u1Tbl} WHERE id = ${String(reinsertId)}`);
        await execAll(
          `INSERT INTO ${u1Tbl} VALUES (${String(reinsertId)}, 'reinserted-${String(reinsertId)}', 999, 'fresh')`,
        );
        await execAll(
          `UPDATE ${u1Tbl} SET label = 'updated-label', score = -7 WHERE id = ${String(updValId)}`,
        );
        await execAll(
          `UPDATE ${u1Tbl} SET id = ${String(updKeyNew)}, label = 'moved-key' WHERE id = ${String(updKeyOld)}`,
        );
        // Fresh memtable row never compacted.
        await execAll(`INSERT INTO ${u1Tbl} VALUES (601, 'mem-only', 42, 'm')`);
        await execAll(`DELETE FROM ${u2Tbl} WHERE code = 'k15'`);
        await execAll(`INSERT INTO ${u2Tbl} VALUES ('k15', 'reborn-k15', 777)`);

        // Build selective probe rows covering hits, duplicates, NULLs, misses, deleted, reinserted, moved, memory-only.
        const probeVals: string[] = [
          `(1, ${String(delId)}, 'k1', 1, 2, 10, 'deleted-u1')`,
          `(2, ${String(reinsertId)}, 'k15', 2, 3, 10, 'reinserted-both')`,
          `(3, ${String(reinsertId)}, 'k15', 2, 3, 10, 'dup-probe-key')`,
          `(4, ${String(updValId)}, 'k7', 3, NULL, 10, 'updated-val-null-comp')`,
          `(5, ${String(updKeyOld)}, 'k999', 99, 99, 10, 'old-moved-key')`,
          `(6, ${String(updKeyNew)}, 'k12', 1, 2, 10, 'new-moved-key')`,
          `(7, 601, 'k6', 4, 4, 10, 'mem-only-hit')`,
          `(8, NULL, NULL, NULL, NULL, 10, 'all-nulls')`,
          `(9, 7, 'k6', 1, 5, 50, 'null-right-label')`,
          `(10, 14, 'k12', 2, 2, 50, 'stored-hit')`,
          `(11, 99999, 'missing', 5, 6, 50, 'unmatched')`,
        ];
        for (let i = 12; i <= 35; i++) {
          const k1 = rand() < 0.2 ? null : 1 + Math.floor(rand() * 260);
          const k2 = rand() < 0.2 ? null : `'k${String(1 + Math.floor(rand() * 200))}'`;
          const c1 = rand() < 0.2 ? null : String(1 + Math.floor(rand() * 10));
          const c2 = rand() < 0.2 ? null : String(1 + Math.floor(rand() * 8));
          probeVals.push(
            `(${String(i)}, ${k1 === null ? "NULL" : String(k1)}, ${k2 ?? "NULL"}, ${c1 ?? "NULL"}, ${c2 ?? "NULL"}, ${String(Math.floor(rand() * 80))}, 'r${String(i)}')`,
          );
        }
        await execAll(`INSERT INTO ${pTbl} VALUES ${probeVals.join(", ")}`);

        // Spy on HashJoin.prototype.probe to verify DirectUniqueJoin bypassed HashJoin construction.
        const hashProbeSpy = vi.spyOn(HashJoin.prototype, "probe");

        // 1. Chained LEFT JOIN across stored + memory + empty table (DirectUniqueJoin).
        hashProbeSpy.mockClear();
        await expectSameRows(
          core,
          `SELECT p.id, p.note, u1.label, u1.score, u2.info, u2.amt, e.val
           FROM ${pTbl} p
           LEFT JOIN ${u1Tbl} u1 ON u1.id = p.k1
           LEFT JOIN ${u2Tbl} u2 ON u2.code = p.k2
           LEFT JOIN ${empTbl} e ON e.id = p.k1
           WHERE p.id <= 35
           ORDER BY p.id`,
          "chained left unique direct",
        );
        expect(
          hashProbeSpy,
          "DirectUniqueJoin must not construct HashJoin on direct path",
        ).toHaveBeenCalledTimes(0);
        // Also verify tight-cap (22-32 MiB) execution on both single-join (DirectUniqueJoin active)
        // and multi-join (may disable probe-first under tight headroom) matches PostgreSQL.
        await expectSameRows(
          tightCore,
          `SELECT p.id, u1.label, u1.score FROM ${pTbl} p LEFT JOIN ${u1Tbl} u1 ON u1.id = p.k1 WHERE p.id <= 35 ORDER BY p.id`,
          `tight cap ${String(capMiB)} MiB single left`,
        );
        await expectSameRows(
          tightCore,
          `SELECT p.id, p.note, u1.label, u1.score, u2.info, u2.amt, e.val
           FROM ${pTbl} p
           LEFT JOIN ${u1Tbl} u1 ON u1.id = p.k1
           LEFT JOIN ${u2Tbl} u2 ON u2.code = p.k2
           LEFT JOIN ${empTbl} e ON e.id = p.k1
           WHERE p.id <= 35
           ORDER BY p.id`,
          `tight cap ${String(capMiB)} MiB chained left`,
        );
        reach.reach("left unique direct");
        reach.reach("null probe keys");
        reach.reach("duplicate probe keys");
        reach.reach("unmatched probe keys");
        reach.reach("empty right table");
        reach.reach("recent update and delete");
        reach.reach("delete and reinsert same key");
        reach.reach("stored and memory mixed");
        reach.reach("tight cap 22-32 MiB");

        // 2. INNER JOIN (when planner reorders smaller probe side, plus empty right table).
        await expectSameRows(
          core,
          `SELECT p.id, u1.label, u2.info
           FROM ${pTbl} p
           JOIN ${u1Tbl} u1 ON u1.id = p.k1
           JOIN ${u2Tbl} u2 ON u2.code = p.k2
           WHERE p.id <= 35 AND p.id <> 5
           ORDER BY p.id`,
          "chained inner unique",
        );
        await expectSameRows(
          core,
          `SELECT p.id, e.val FROM ${pTbl} p JOIN ${empTbl} e ON e.id = p.k1`,
          "inner join empty right",
        );

        // 3. All-NULL probe batch (both LEFT and INNER).
        hashProbeSpy.mockClear();
        await expectSameRows(
          core,
          `SELECT p.id, u1.label FROM ${pTbl} p LEFT JOIN ${u1Tbl} u1 ON u1.id = p.k1 WHERE p.k1 IS NULL`,
          "all-null left",
        );
        expect(hashProbeSpy).toHaveBeenCalledTimes(0);
        await expectSameRows(
          core,
          `SELECT p.id, u1.label FROM ${pTbl} p JOIN ${u1Tbl} u1 ON u1.id = p.k1 WHERE p.k1 IS NULL`,
          "all-null inner",
        );
        reach.reach("all-null probe batch");

        // 4. Composite unique key with partial NULLs.
        hashProbeSpy.mockClear();
        await expectSameRows(
          core,
          `SELECT p.id, c.id AS cid, c.payload
           FROM ${pTbl} p
           LEFT JOIN ${compTbl} c ON c.a = p.c1 AND c.b = p.c2
           WHERE p.id <= 35
           ORDER BY p.id`,
          "composite unique left",
        );
        expect(hashProbeSpy).toHaveBeenCalledTimes(0);
        await expectSameRows(
          core,
          `SELECT p.id, c.id AS cid, c.payload
           FROM ${pTbl} p
           JOIN ${compTbl} c ON c.a = p.c1 AND c.b = p.c2
           WHERE p.id <= 35
           ORDER BY p.id`,
          "composite unique inner",
        );
        reach.reach("composite unique key");

        // 5. Residual condition and join filter must stay exact (bypass DirectUniqueJoin).
        await expectSameRows(
          core,
          `SELECT p.id, u1.label, u1.score
           FROM ${pTbl} p
           LEFT JOIN ${u1Tbl} u1 ON u1.id = p.k1 AND u1.score > p.threshold
           WHERE p.id <= 35
           ORDER BY p.id`,
          "left with residual condition",
        );
        await expectSameRows(
          core,
          `SELECT p.id, u1.label, u1.score
           FROM ${pTbl} p
           JOIN ${u1Tbl} u1 ON u1.id = p.k1 AND u1.score >= 30
           WHERE p.id <= 35
           ORDER BY p.id`,
          "inner with join filter",
        );
        reach.reach("residual condition");

        // 6. Fallback over probe budget AND mid-stream fallback across multiple batches (>2048 rows).
        const bulkProbe: string[] = [];
        for (let i = 100; i < 2400; i++) {
          // First 2048 rows use only 10 distinct keys (batch 1 stays on DirectUniqueJoin!);
          // later rows introduce 220 distinct keys so batch 2 triggers mid-stream fallback to HashJoin!
          const k1 = i < 2148 ? (i % 10) + 1 : ((i - 2148) % 220) + 1;
          bulkProbe.push(
            `(${String(i)}, ${String(k1)}, 'k${String((i % 150) + 1)}', 1, 2, 10, 'b')`,
          );
        }
        await execAll(`INSERT INTO ${pTbl} VALUES ${bulkProbe.join(", ")}`);

        // Selective INNER JOIN with stored statistics keeps the larger probe table on the left
        // and the unique right table on the right, running DirectUniqueJoin with zero HashJoins.
        core.useStoredStatistics();
        hashProbeSpy.mockClear();
        await expectSameRows(
          core,
          `SELECT p.id, u1.label
           FROM ${pTbl} p
           JOIN ${u1Tbl} u1 ON u1.id = p.k1
           WHERE p.note <> 'b'
           ORDER BY p.id`,
          "selective inner unique direct",
        );
        expect(
          hashProbeSpy,
          "DirectUniqueJoin must bypass HashJoin on selective INNER JOIN",
        ).toHaveBeenCalledTimes(0);
        await expectSameRows(
          core,
          `SELECT p.id, u1.label, u2.info
           FROM ${pTbl} p
           JOIN ${u1Tbl} u1 ON u1.id = p.k1
           JOIN ${u2Tbl} u2 ON u2.code = p.k2
           WHERE p.note <> 'b'
           ORDER BY p.id`,
          "multi-table selective inner unique",
        );
        reach.reach("inner unique direct");

        hashProbeSpy.mockClear();
        await expectSameRows(
          core,
          `SELECT COUNT(*) AS cnt, SUM(u1.score) AS total_score, COUNT(u1.label) AS non_null_labels
           FROM ${pTbl} p
           LEFT JOIN ${u1Tbl} u1 ON u1.id = p.k1`,
          "mid-stream fallback left",
        );
        expect(
          hashProbeSpy.mock.calls.length,
          "mid-stream fallback must invoke HashJoin",
        ).toBeGreaterThan(0);
        await expectSameRows(
          tightCore,
          `SELECT COUNT(*) AS cnt, SUM(u1.score) AS total_score, COUNT(u1.label) AS non_null_labels
           FROM ${pTbl} p
           LEFT JOIN ${u1Tbl} u1 ON u1.id = p.k1`,
          `tight cap ${String(capMiB)} MiB mid-stream fallback left`,
        );
        await expectSameRows(
          core,
          `SELECT COUNT(*) AS cnt, SUM(u1.score) AS total_score
           FROM ${pTbl} p
           JOIN ${u1Tbl} u1 ON u1.id = p.k1`,
          "mid-stream fallback inner",
        );
        reach.reach("fallback over probe budget");
        reach.reach("mid-stream fallback");

        // 7. Added column with DEFAULT on a compacted stored segment triggers clean fallback.
        await execBoth(core, `ALTER TABLE ${u1Tbl} ADD COLUMN extra TEXT DEFAULT 'def-val'`);
        await expectSameRows(
          core,
          `SELECT p.id, u1.label, u1.extra
           FROM ${pTbl} p
           LEFT JOIN ${u1Tbl} u1 ON u1.id = p.k1
           WHERE p.id <= 15
           ORDER BY p.id`,
          "added column default fallback",
        );
        reach.reach("added column default fallback");

        // 8. Duplicate locator returned by a unique index probe falls back cleanly to HashJoin.
        const origIndex = core.harness.path.pin.bind(core.harness.path);
        const dupPinSpy = vi.spyOn(core.harness.path, "pin").mockImplementation((opts) => {
          const snap = origIndex(opts);
          const origSnapIndex = snap.index.bind(snap);
          vi.spyOn(snap, "index").mockImplementation((tableId, indexId) => {
            const reader = origSnapIndex(tableId, indexId);
            const origPlanProbe = reader.planProbe.bind(reader);
            vi.spyOn(reader, "planProbe").mockImplementation((key) => {
              const plan = origPlanProbe(key);
              return {
                minimumBytes: plan.minimumBytes,
                open: (openOpts) => {
                  const inner = plan.open(openOpts);
                  let emitted = false;
                  return {
                    next(out: Float64Array) {
                      if (emitted) return 0;
                      const first = inner.next(out);
                      if (first instanceof Promise) return first;
                      if (first === 1 && out.length >= 2) {
                        out[1] = (out[0] ?? 0) + 1;
                        emitted = true;
                        return 2;
                      }
                      emitted = true;
                      return first;
                    },
                    skip: (n: number) => inner.skip(n),
                    close: () => inner.close(),
                  };
                },
              };
            });
            return reader;
          });
          return snap;
        });
        hashProbeSpy.mockClear();
        try {
          await expectSameRows(
            core,
            `SELECT p.id, u2.info FROM ${pTbl} p LEFT JOIN ${u2Tbl} u2 ON u2.code = p.k2 WHERE p.id <= 11 ORDER BY p.id`,
            "duplicate locator fallback",
          );
          expect(
            hashProbeSpy.mock.calls.length,
            "duplicate locator must fall back to HashJoin",
          ).toBeGreaterThan(0);
          reach.reach("duplicate locator fallback");
        } finally {
          dupPinSpy.mockRestore();
        }
      } finally {
        vi.restoreAllMocks();
        await core.close();
        await tightCore.close();
        await pg.exec(`DROP TABLE IF EXISTS ${pTbl}, ${u1Tbl}, ${u2Tbl}, ${empTbl}, ${compTbl}`);
      }
      expect(core.harness.governor.usedBytes).toBe(0);
      expect(tightCore.harness.governor.usedBytes).toBe(0);
    });
  }

  it("skips probe evaluation for INNER JOIN on an empty right table (never filled and emptied) matching PostgreSQL", async () => {
    reach.beginHistory();
    const core = await new StorageCore(4096).open();
    const lTbl = "duj_empty_l";
    const rTbl = "duj_empty_r";
    const outcome = async (run: () => Promise<Array<Record<string, unknown>>>) => {
      try {
        return { kind: "rows" as const, rows: bag(await run()) };
      } catch (error) {
        const rawCode =
          error !== null && typeof error === "object"
            ? ((error as { sqlState?: unknown; code?: unknown }).sqlState ??
              (error as { code?: unknown }).code)
            : undefined;
        return {
          kind: "error" as const,
          sqlState: typeof rawCode === "string" ? rawCode : "ERROR",
        };
      }
    };
    try {
      await execBoth(core, `CREATE TABLE ${lTbl} (id INT PRIMARY KEY, a INT, s TEXT)`);
      await execBoth(
        core,
        `INSERT INTO ${lTbl} SELECT g, g % 5, 'x' || g::text FROM generate_series(1, 50) x(g)`,
      );
      await execBoth(core, `CREATE TABLE ${rTbl} (id INT PRIMARY KEY, w TEXT)`);

      const queries = [
        `SELECT count(*) AS n FROM (SELECT id, 10 / a AS q FROM ${lTbl}) x JOIN ${rTbl} y ON y.id = x.q`,
        `SELECT x.id, y.w FROM (SELECT id, s::int AS q FROM ${lTbl}) x JOIN ${rTbl} y ON y.id = x.q`,
        `SELECT x.id, y.w FROM ${lTbl} x LEFT JOIN ${rTbl} y ON y.id = x.a WHERE 10 / x.a > 0`,
      ];

      for (const stage of ["never filled", "all deleted", "one row"] as const) {
        if (stage === "all deleted") {
          await execBoth(
            core,
            `INSERT INTO ${rTbl} SELECT g, 'w' FROM generate_series(1, 300) x(g)`,
          );
          await core.harness.path.recycleLog();
          await core.harness.path.quiesce();
          await execBoth(core, `DELETE FROM ${rTbl}`);
          await pg.exec(`ANALYZE ${rTbl}`);
        } else if (stage === "one row") {
          await execBoth(core, `INSERT INTO ${rTbl} VALUES (1000, 'z')`);
        }
        for (const useStats of [false, true]) {
          if (useStats) core.useStoredStatistics();
          else core.statistics = { table: () => null };
          const hashProbeSpy = vi.spyOn(HashJoin.prototype, "probe");
          for (let q = 0; q < queries.length; q++) {
            const sql = queries[q] ?? "";
            hashProbeSpy.mockClear();
            const want = await outcome(() => pgRows(sql));
            const got = await outcome(async () => rowsOf(await core.execute(sql)));
            expect(got, `[${stage}, stats=${String(useStats)}] ${sql}`).toEqual(want);
            if (stage !== "one row" && q <= 1) {
              expect(
                hashProbeSpy,
                `[${stage}, stats=${String(useStats)}] empty-right INNER JOIN should run via DirectUniqueJoin`,
              ).toHaveBeenCalledTimes(0);
              reach.reach("empty right inner skip probe");
            }
          }
          hashProbeSpy.mockRestore();
        }
      }
    } finally {
      vi.restoreAllMocks();
      await core.close();
      await pg.exec(`DROP TABLE IF EXISTS ${lTbl}, ${rTbl}`);
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  });
});
