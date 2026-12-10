/**
 * Window functions over rows wider than a progress step. The law: PostgreSQL's result (PGlite
 * 18.3 as the oracle) or a typed refusal with SQLSTATE 53200, never a bare engine error, and a
 * refusal returns every byte the query held.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows, type NextRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const KiB = 1024;
const MiB = 1 << 20;
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(async () => {
  await pg.close();
});

const byId = (rows: readonly unknown[]) =>
  [...rows].sort((a, b) => (a as { id: number }).id - (b as { id: number }).id);

const narrow = [
  "ROW_NUMBER() OVER (ORDER BY v)",
  "RANK() OVER (ORDER BY v)",
  "DENSE_RANK() OVER (ORDER BY v)",
  "COUNT(*) OVER (PARTITION BY v)",
  "SUM(k) OVER (ORDER BY v)",
  "FIRST_VALUE(v) OVER (ORDER BY id)",
  "LAG(v) OVER (ORDER BY id)",
  "NTH_VALUE(v, 2) OVER (ORDER BY id)",
  "COUNT(*) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE CURRENT ROW)",
];
// [cap, rows, width, window call]: the reported cases (2 rows of ~1.5 MiB at 28 MiB, refused by
// a second progress loan while staging; 4 rows of ~800 KiB at 26 MiB, refused while a frame
// reads a spill page), and the other functions the first shape reaches.
const cases: Array<[number, number, number, string]> = [
  ...narrow.map((call): [number, number, number, string] => [28 * MiB, 2, 1500 * KiB, call]),
  // 26 and 32 MiB: once the step may proceed, main loses the wide values here ("").
  ...[26, 32, 48].map((mib): [number, number, number, string] => [
    mib * MiB,
    4,
    800 * KiB,
    "NTH_VALUE(v, 2) OVER (PARTITION BY k ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
  ]),
];

for (const [cap, n, width, call] of cases)
  it(`${call} over ${String(n)} rows of ${String(width / KiB)} KiB at ${String(cap / MiB)} MiB`, async () => {
    const governor = new Governor(cap);
    const core = new StorageCore();
    Object.defineProperty(core.harness, "governor", { value: governor });
    await core.open();
    const ddl = "CREATE TABLE s (id INT PRIMARY KEY, k INT, v TEXT)";
    await pg.exec("DROP TABLE IF EXISTS s");
    await pg.exec(ddl);
    try {
      await core.execute(ddl);
      for (let i = 1; i <= n; i++) {
        const row = [i, i % 2, `r${String(i)}:` + String.fromCharCode(65 + i).repeat(width)];
        await core.execute("INSERT INTO s VALUES ($1, $2, $3)", row);
        await pg.query("INSERT INTO s VALUES ($1, $2, $3)", row);
      }
      // No outer ORDER BY: it changes the plan the reports reached. Both sides are ordered here.
      const sql = `SELECT id, ${call} AS w FROM s`;
      const before = governor.usedBytes;
      let outcome: { rows: unknown } | { error: unknown };
      try {
        outcome = { rows: byId(oracleRows((await core.execute(sql)) as NextRows)) };
      } catch (error) {
        outcome = { error };
      }
      if ("rows" in outcome) expect(outcome.rows, sql).toEqual(byId((await pg.query(sql)).rows));
      else {
        expect(outcome.error, sql).toMatchObject({ sqlState: "53200" });
        expect(governor.usedBytes, "a refusal returns what the query held").toBeLessThanOrEqual(
          before,
        );
      }
      // The core still answers.
      const count = await core.execute("SELECT count(*) AS c FROM s");
      expect(oracleRows(count as NextRows)).toEqual([{ c: n }]);
    } finally {
      await core.close();
    }
  }, 120_000);
