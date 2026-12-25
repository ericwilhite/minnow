/**
 * Joins with repeated keys that return the columns of one side only, both sides or neither,
 * over several output batches, against PostgreSQL (PGlite).
 *
 * Law: which columns a query returns does not change which rows a join makes
 * (https://www.postgresql.org/docs/current/queries-table-expressions.html#QUERIES-JOIN). The
 * comparison is of bags: SQL promises no order without ORDER BY.
 *
 * The second test reads the same joins through aggregates, over every pair of columns of mixed
 * types from either side. An aggregate reads a batch's columns whole, by their length, where a
 * returned row reads one value at a time: a column with the wrong length shows only there.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, JOIN_AGGREGATE_REACH, JOIN_OUTPUT_REACH } from "../../testing/reach.js";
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
/** The payload columns of both tables, by their type. */
const PAYLOAD = { i: "INTEGER", f: "DOUBLE PRECISION", b: "BIGINT", n: "NUMERIC(9,2)" } as const;
const payload = Object.keys(PAYLOAD) as ReadonlyArray<keyof typeof PAYLOAD>;
const AGGREGATES = ["sum", "avg", "min", "max", "count"] as const;
/** Every kind of join, with every ordered pair of payload columns of either side. */
const PAIRS = KINDS.flatMap((kind) =>
  (["l", "r"] as const).flatMap((side) =>
    payload.flatMap((first) =>
      payload.flatMap((second) =>
        first === second ? [] : [{ kind, side, first, second } as const],
      ),
    ),
  ),
);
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

  it.each(seedsFor("next-join-aggregate-columns", [0xc131, 0xc132]))(
    "give the same aggregates whatever columns they carry (seed %i)",
    async (seed) => {
      const reach = createReach<string>("Join aggregate columns", JOIN_AGGREGATE_REACH);
      const table = fc.record({
        rows: fc.oneof(fc.integer({ min: 1, max: 12 }), fc.integer({ min: 1, max: 3000 })),
        keys: fc.integer({ min: 1, max: 40 }),
        // A column without a NULL is copied by loops of its own.
        nulls: fc.boolean(),
      });
      const calls = fc.constantFrom(...AGGREGATES);
      const column = fc.constantFrom(...payload);
      const statement = fc.record({
        calls: fc.tuple(calls, calls, calls),
        // The pair alone most of the time: some loops copy exactly two columns together.
        beside: fc.oneof(
          { weight: 3, arbitrary: fc.constant(null) },
          { weight: 1, arbitrary: fc.record({ own: fc.boolean(), column }) },
        ),
      });
      await fc.assert(
        fc.asyncProperty(
          table,
          table,
          fc.constantFrom("INTEGER", "DOUBLE PRECISION", "TEXT"),
          fc.boolean(),
          fc.array(statement, { minLength: PAIRS.length, maxLength: PAIRS.length }),
          async (left, right, key, stored, statements) => {
            reach.beginHistory();
            // Halves and quarters: every sum is exact, so the order of the rows does not show.
            const values = (nulls: boolean) =>
              `NULLIF(g % 23, ${nulls ? "3" : "-1"}), (g % 17) / 4.0, g % 29 - 9, (g % 13) / 4.0`;
            for (const sql of [
              "DROP TABLE IF EXISTS l",
              "DROP TABLE IF EXISTS r",
              ...["l", "r"].map(
                (name) =>
                  `CREATE TABLE ${name} (k ${key}, ${payload.map((c) => `${c} ${PAYLOAD[c]}`).join(", ")})`,
              ),
              `INSERT INTO l SELECT CAST(g % ${String(left.keys)} AS ${key}), ${values(left.nulls)} FROM generate_series(1, ${String(left.rows)}) g`,
              `INSERT INTO r SELECT CAST(g % ${String(right.keys)} AS ${key}), ${values(right.nulls)} FROM generate_series(1, ${String(right.rows)}) g`,
            ]) {
              await pg.exec(sql);
              await core.execute(sql);
            }
            if (stored) {
              await core.harness.path.recycleLog();
              await core.harness.path.quiesce();
            }
            for (const [at, { kind, side, first, second }] of PAIRS.entries()) {
              const { calls = ["sum", "sum", "sum"], beside = null } = statements[at] ?? {};
              const items = [
                `${calls[0]}(${side}.${first}) AS a`,
                `${calls[1]}(${side}.${second}) AS b`,
              ];
              const other = side === "l" ? "r" : "l";
              if (beside !== null)
                items.push(`${calls[2]}(${beside.own ? side : other}.${beside.column}) AS c`);
              const sql = `SELECT ${items.join(", ")} FROM l ${kind} r ON l.k = r.k`;
              const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
              const result = await core.execute(sql);
              if (!("batches" in result)) throw new Error("Expected rows");
              expect(bag(oracleRows(result)), sql).toEqual(bag(expected));
              reach.reach(kind);
              reach.reach(`key ${key}`);
              reach.reach(
                beside === null ? "two columns" : beside.own ? "three columns" : "both sides",
              );
              reach.reach(stored ? "stored" : "recent");
              reach.reach((side === "l" ? left : right).nulls ? "with NULLs" : "without NULLs");
            }
          },
        ),
        {
          seed,
          interruptAfterTimeLimit: 90_000,
          markInterruptAsFailure: true,
          numRuns: 8,
          // Few rows, so that every batch is short and a wrong length shows.
          examples: [
            [
              { rows: 7, keys: 3, nulls: false },
              { rows: 5, keys: 3, nulls: false },
              "INTEGER",
              false,
              [],
            ],
          ],
        },
      );
      reach.assertReached();
    },
    120_000,
  );
});
