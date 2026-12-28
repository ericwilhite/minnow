/**
 * Tables of tens of rows with values of 300 KB to 1.5 MB, inserted a few rows at a time, under
 * caps of 24 to 64 MiB, against PostgreSQL (PGlite).
 *
 * Law (next/memory/README.md, "The minimum of a plan"): a statement that is alone in the database
 * runs, or its minimum is above the cap and the refusal says so (`overCap`). A refusal that
 * promises room later is wrong here: nothing else holds any.
 *
 * Such a table is stored rows followed by rows in memory, and one scan reads both. Its target is
 * a few KiB for each row, so the read bound of its widest row is all it may use.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, WIDE_ROWS_SMALL_TABLE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { countingBudget } from "../storage/space-test-support.js";
import { oracleRows } from "./differential-adapter.js";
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

const QUERIES = [
  ["all rows", "SELECT * FROM t"],
  ["sorted with a limit", "SELECT id, w FROM t ORDER BY k, id LIMIT 7"],
  ["a limit", "SELECT w, k FROM t WHERE k % 3 > 0 LIMIT 40"],
  ["grouped", "SELECT k, max(w) AS w FROM t GROUP BY k"],
  ["joined", "SELECT a.id, b.w FROM t a JOIN t b ON a.id = b.id"],
] as const;
const CAPS = [
  [24, "a cap of 24 MiB"],
  [32, "a cap of 32 MiB"],
  [64, "a cap of 64 MiB"],
] as const;
const bag = (rows: readonly unknown[]): string[] => rows.map((row) => JSON.stringify(row)).sort();

const reach = createReach("wide rows of small tables", WIDE_ROWS_SMALL_TABLE_REACH);
afterAll(() => {
  reach.assertReached();
});

it.each(seedsFor("wide-rows-small-table", [0xd601, 0xd602, 0xd603]))(
  "run in the caps of small devices, with PostgreSQL's rows (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          rows: fc.integer({ min: 4, max: 40 }),
          /** Rows of one INSERT. */
          each: fc.integer({ min: 1, max: 12 }),
          least: fc.constantFrom(300_000, 500_000, 1_000_000),
          span: fc.constantFrom(1, 200_000, 500_000),
          /** How many INSERTs follow once the rows so far are stored; null when none ever are. */
          after: fc.constantFrom(null, 0, 0, 1, 2),
          updated: fc.constantFrom(0, 0, 1, 5),
        }),
        async ({ rows, each, least, span, after, updated }) => {
          const core = await new StorageCore().open();
          try {
            const both = async (sql: string) => {
              await core.execute(sql);
              await pg.exec(sql);
            };
            await pg.exec("DROP TABLE IF EXISTS t");
            await both("CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, s TEXT, w TEXT)");
            for (let from = 1; from <= rows; from += each) {
              await both(
                `INSERT INTO t SELECT g, (g*7)%17, 'v'||g, repeat(chr(97+g%26), ${String(least)}+(g*37)%${String(span)}) FROM generate_series(${String(from)}, ${String(Math.min(rows, from + each - 1))}) s(g)`,
              );
              if (after !== null && Math.ceil((rows + 1 - from) / each) - 1 === after)
                await core.harness.path.quiesce();
            }
            if (updated > 0)
              await both(`UPDATE t SET k = k + 1, w = w || 'u' WHERE id <= ${String(updated)}`);
            const view = core.harness.path.pin();
            const kinds = new Set<string>();
            try {
              const id = core.harness.path.catalog.tableByName("t")?.id ?? -1;
              const { segments } = view.table(id, { budget: countingBudget(Infinity) });
              for (const segment of segments)
                if (segment.rowCount > 0) {
                  kinds.add(segment.kind);
                  if (segment.kind === "group" && segment.liveRowCount !== segment.rowCount)
                    kinds.add("deleted");
                }
            } finally {
              view.release();
            }
            for (const [name, sql] of QUERIES) {
              const expected = bag((await pg.query(sql)).rows);
              for (const [cap, small, ends] of CAPS.flatMap(
                ([cap, small]) =>
                  [
                    [cap, small, false],
                    [cap, small, true],
                  ] as const,
              )) {
                reach.beginHistory();
                core.endsByItself = ends;
                const governor = new Governor(cap << 20);
                const where = `${sql} at ${String(cap)} MiB, ${ends ? "ends by itself" : "a cursor"}`;
                let actual: string[] | null = null;
                try {
                  const result = await core.execute(sql, [], undefined, governor);
                  if (!("batches" in result)) throw new Error("Expected rows");
                  actual = bag(oracleRows(result));
                } catch (error) {
                  if (!(error instanceof MemoryAdmissionError && error.overCap))
                    throw new Error(`${String(error)}: ${where}`, { cause: error });
                }
                expect(governor.usedBytes, where).toBe(0);
                expect(core.spill.bytesInUse, where).toBe(0);
                if (actual === null) continue;
                // Not the rows themselves: a failure would print many MB.
                expect(actual.length, where).toBe(expected.length);
                expect(
                  actual.every((row, at) => row === expected[at]),
                  where,
                ).toBe(true);
                reach.reach(name);
                reach.reach(small);
                reach.reach(ends ? "ends by itself" : "a cursor");
                if (kinds.has("group"))
                  reach.reach(
                    kinds.has("memory") ? "stored rows, then rows in memory" : "stored rows only",
                  );
                else reach.reach("rows in memory only");
                if (kinds.has("deleted")) reach.reach("stored rows were deleted");
                if (least >= 1_000_000) reach.reach("values of 1 MB and more");
              }
            }
          } finally {
            await core.close();
          }
        },
      ),
      { seed, numRuns: 10, endOnFailure: true },
    );
  },
);
