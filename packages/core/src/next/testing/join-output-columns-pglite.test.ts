/**
 * Joins with repeated keys that return the columns of one side only, both sides or neither,
 * over several output batches, against PostgreSQL (PGlite).
 *
 * Law: which columns a query returns does not change which rows a join makes
 * (https://www.postgresql.org/docs/current/queries-table-expressions.html#QUERIES-JOIN). The
 * comparison is of bags: SQL promises no order without ORDER BY.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, JOIN_OUTPUT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const KINDS = ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"] as const;
const OUTPUTS = {
  "left columns": "l.v AS a",
  "right columns": "r.v AS a",
  "both sides": "l.v AS a, r.v AS b",
  "no columns": "1 AS a",
} as const;
const output = Object.keys(OUTPUTS) as ReadonlyArray<keyof typeof OUTPUTS>;

/** The rows as a count of each distinct one. */
function bag(rows: ReadonlyArray<Record<string, unknown>>): Record<string, number> {
  const counts: Record<string, number> = {};
  for (const row of rows) {
    const key = Object.values(row)
      .map((value) => (value === null ? "NULL" : String(value as number)))
      .join(",");
    counts[key] = (counts[key] ?? 0) + 1;
  }
  return counts;
}

describe("join output columns against PGlite", () => {
  let pg: PGlite, core: StorageCore;
  beforeAll(async () => {
    pg = new PGlite();
    core = await new StorageCore().open();
  }, 60_000);
  afterAll(async () => {
    await core.close();
    await pg.close();
  });

  it.each(seedsFor("next-join-output-columns", [0xc121, 0xc122]))(
    "give the same rows whichever side they come from (seed %i)",
    async (seed) => {
      const reach = createReach<string>("Join output columns", JOIN_OUTPUT_REACH);
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 1, max: 1500 }),
          fc.integer({ min: 1, max: 60 }),
          fc.integer({ min: 1, max: 40 }),
          fc.boolean(),
          async (left, right, keys, stored) => {
            reach.beginHistory();
            for (const sql of [
              "DROP TABLE IF EXISTS l",
              "DROP TABLE IF EXISTS r",
              "CREATE TABLE l (k INTEGER, v INTEGER)",
              "CREATE TABLE r (k INTEGER, v INTEGER)",
              `INSERT INTO l SELECT NULLIF(g % ${String(keys)}, 3), g % 5 FROM generate_series(1, ${String(left)}) g`,
              `INSERT INTO r SELECT g % ${String(keys + 1)}, NULLIF(g % 4, 1) FROM generate_series(1, ${String(right)}) g`,
            ]) {
              await pg.exec(sql);
              await core.execute(sql);
            }
            if (stored) {
              await core.harness.path.recycleLog();
              await core.harness.path.quiesce();
            }
            for (const kind of KINDS)
              for (const columns of output) {
                const sql = `SELECT ${OUTPUTS[columns]} FROM l ${kind} r ON l.k = r.k`;
                const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
                const result = await core.execute(sql);
                if (!("batches" in result)) throw new Error("Expected rows");
                expect(bag(oracleRows(result)), sql).toEqual(bag(expected));
                if (expected.length > 2 * BATCH_ROWS) {
                  reach.reach(kind);
                  reach.reach(columns);
                  reach.reach(stored ? "stored" : "recent");
                }
              }
          },
        ),
        {
          seed,
          // A failure shows its smallest case so far instead of a test timeout.
          interruptAfterTimeLimit: 90_000,
          markInterruptAsFailure: true,
          numRuns: 10,
          examples: [
            [1500, 60, 7, true],
            [1200, 50, 5, false],
          ],
        },
      );
      reach.assertReached();
    },
    120_000,
  );
});
