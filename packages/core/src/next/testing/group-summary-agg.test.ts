/**
 * End-to-end verification of MAGS1 exact group-summary scalar aggregation:
 * - Unfiltered scalar SUM/AVG/COUNT over deletion-free stored groups reads MAGS1 blobs
 *   with zero value-page reads (`pagesRead === 0`).
 * - Mixed flushed stored groups + unflushed memory tail, NULLs, mixed/negative scales,
 *   NUMERIC specials (NaN, +Infinity, -Infinity, +Inf + -Inf = NaN), BIGINT/INT sums,
 *   deletions/updates, and filtered queries match row-by-row PostgreSQL semantics.
 */
import { describe, expect, it } from "vitest";
import { StorageCore } from "./storage-core.js";
import { oracleRows, type NextRows } from "./differential-adapter.js";

function asRows(result: Awaited<ReturnType<StorageCore["execute"]>>): NextRows {
  if (result.kind !== "rows" || !("columns" in result))
    throw new Error(`Expected rows, got ${result.kind}`);
  return result;
}

describe("MAGS1 scalar group-summary aggregation", () => {
  it("answers unfiltered scalar SUM/AVG/COUNT on flushed stored groups with pagesRead === 0", async () => {
    const core = new StorageCore(32);
    await core.open();
    try {
      await core.execute(
        "CREATE TABLE metrics (k INT PRIMARY KEY, i32 INT, i64 BIGINT, d1 NUMERIC(12,2), d2 NUMERIC)",
      );
      // Insert 4 batches of 32 rows so all 3 stored groups flush via the normal write path
      // (which writes MAGS1 aggregateSummary blobs) plus a 4th normal flush.
      for (let g = 0; g < 4; g++) {
        const rows: string[] = [];
        for (let r = 0; r < 32; r++) {
          const id = g * 32 + r + 1;
          const i32 = id % 7 === 0 ? "NULL" : String(id * 10 - 500);
          const i64 = id % 11 === 0 ? "NULL" : String(BigInt(id) * 1000000000000n - 5000000000000n);
          const d1 = id % 5 === 0 ? "NULL" : `'${(id * 1.25 - 20).toFixed(2)}'::numeric(12,2)`;
          const d2 =
            id % 9 === 0
              ? "NULL"
              : r % 2 === 0
                ? `'${String(id)}.5'::numeric`
                : `'${String(id)}.250'::numeric`;
          rows.push(`(${String(id)}, ${i32}, ${i64}, ${d1}, ${d2})`);
        }
        await core.execute(`INSERT INTO metrics VALUES ${rows.join(",")}`);
        await core.harness.path.quiesce();
      }

      const sql =
        "SELECT COUNT(*) AS c_star, COUNT(i32) AS c_i32, SUM(i32) AS s_i32, AVG(i32) AS a_i32, SUM(i64) AS s_i64, SUM(d1) AS s_d1, AVG(d1) AS a_d1, SUM(d2) AS s_d2 FROM metrics";
      const profiled = asRows(await core.execute(sql));
      const scanOp = core.lastProfile?.operators.find((op) => op.op === "scan");
      expect(scanOp?.pagesRead).toBe(0);

      // Compare against a filtered query (WHERE k > 0) that forces ordinary page/vector scanning.
      const scanned = asRows(
        await core.execute(
          "SELECT COUNT(*) AS c_star, COUNT(i32) AS c_i32, SUM(i32) AS s_i32, AVG(i32) AS a_i32, SUM(i64) AS s_i64, SUM(d1) AS s_d1, AVG(d1) AS a_d1, SUM(d2) AS s_d2 FROM metrics WHERE k > 0",
        ),
      );
      expect(core.lastProfile?.operators.find((op) => op.op === "scan")?.pagesRead).toBeGreaterThan(
        0,
      );
      expect(oracleRows(profiled)).toEqual(oracleRows(scanned));

      // Now add unflushed memtable rows + delete one flushed row + update one flushed row.
      await core.execute(
        "INSERT INTO metrics VALUES (999, 77, 77000000000000, '12.34', '9.8765'), (1000, NULL, NULL, NULL, NULL)",
      );
      await core.execute("DELETE FROM metrics WHERE k = 15");
      await core.execute("UPDATE metrics SET d1 = '999.99', i32 = 42 WHERE k = 55");

      const afterMutations = asRows(await core.execute(sql));
      const afterMutationsScanned = asRows(
        await core.execute(
          "SELECT COUNT(*) AS c_star, COUNT(i32) AS c_i32, SUM(i32) AS s_i32, AVG(i32) AS a_i32, SUM(i64) AS s_i64, SUM(d1) AS s_d1, AVG(d1) AS a_d1, SUM(d2) AS s_d2 FROM metrics WHERE k > 0",
        ),
      );
      expect(oracleRows(afterMutations)).toEqual(oracleRows(afterMutationsScanned));
    } finally {
      await core.close();
    }
  });

  it("preserves PostgreSQL NUMERIC specials (NaN, +Inf, -Inf, +Inf + -Inf = NaN) and all-NULL groups", async () => {
    const core = new StorageCore(4);
    await core.open();
    try {
      await core.execute(
        "CREATE TABLE specials (k INT PRIMARY KEY, n_all_null NUMERIC, n_pos NUMERIC, n_neg NUMERIC, n_cancel NUMERIC, n_nan NUMERIC)",
      );
      // Group 1 (4 rows -> normal flush with MAGS1): finite + +Infinity
      await core.execute(
        "INSERT INTO specials VALUES " +
          "(1, NULL, '1.50', '-2.25', 'Infinity', '1.0')," +
          "(2, NULL, 'Infinity', '-3.00', '2.00', 'NaN')," +
          "(3, NULL, '2.00', NULL, '3.00', '2.0')," +
          "(4, NULL, NULL, '-1.00', NULL, NULL)",
      );
      await core.harness.path.quiesce();

      // Group 2 (4 rows -> normal flush with MAGS1): -Infinity in n_cancel (+Inf + -Inf -> NaN!)
      await core.execute(
        "INSERT INTO specials VALUES " +
          "(5, NULL, '3.25', '-Infinity', '-Infinity', '4.0')," +
          "(6, NULL, NULL, '-4.00', '5.00', '5.0')," +
          "(7, NULL, '1.00', NULL, '1.00', NULL)," +
          "(8, NULL, NULL, '0.00', NULL, '0.0')",
      );
      await core.harness.path.quiesce();

      // Trigger flush of Group 2 by inserting one more 4-row group.
      await core.execute(
        "INSERT INTO specials VALUES " +
          "(9, NULL, '0.25', '-0.50', '0.00', '1.0')," +
          "(10, NULL, NULL, NULL, NULL, NULL)," +
          "(11, NULL, '1.00', '-1.00', '2.00', '3.0')," +
          "(12, NULL, '0.00', '0.00', '0.00', '0.0')",
      );
      await core.harness.path.quiesce();

      const sql =
        "SELECT COUNT(*) AS c_star, SUM(n_all_null) AS s_null, AVG(n_all_null) AS a_null, SUM(n_pos) AS s_pos, SUM(n_neg) AS s_neg, SUM(n_cancel) AS s_cancel, AVG(n_cancel) AS a_cancel, SUM(n_nan) AS s_nan FROM specials";
      const summary = asRows(await core.execute(sql));
      // All flushed groups (Groups 1 and 2) use MAGS1 summaries; Group 3 stays in memtable (0 stored pages read).
      expect(core.lastProfile?.operators.find((op) => op.op === "scan")?.pagesRead).toBe(0);
      const scanned = asRows(await core.execute(`${sql} WHERE k > 0`));
      expect(core.lastProfile?.operators.find((op) => op.op === "scan")?.pagesRead).toBeGreaterThan(
        0,
      );
      expect(oracleRows(summary)).toEqual(oracleRows(scanned));
      const [row] = oracleRows(summary);
      expect(row).toEqual({
        c_star: 12,
        s_null: null,
        a_null: null,
        s_pos: "Infinity",
        s_neg: "-Infinity",
        s_cancel: "NaN",
        a_cancel: "NaN",
        s_nan: "NaN",
      });
    } finally {
      await core.close();
    }
  });
});
