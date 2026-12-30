/**
 * ORDER BY inside an ordinary aggregate (`sum(x ORDER BY y)`) and FILTER on the ordered-set
 * aggregates, against PGlite. The orders end in the primary key, since PostgreSQL promises nothing
 * about the sum of floats whose order leaves ties.
 */
import fc from "fast-check";
import { it } from "vitest";
import {
  AGGREGATE_COLLATION_REACH,
  AGGREGATE_ORDER_REACH,
  createReach,
  ORDERED_SET_FILTER_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { FULL_THEN_ONE, PostgresPair } from "./postgres-pair.test-support.js";

const COLUMNS =
  "id INT PRIMARY KEY, g INT, f DOUBLE PRECISION, r REAL, n NUMERIC, i INT, b BIGINT, t TEXT, q BOOLEAN";

/** Values whose sum depends on the order they are added in, and equal ones that print apart. */
const FLOATS = ["1e16", "-1e16", "1", "3", "0.1", "-0.3", "1e300", "'-0'", "0", "7e15"];
const REALS = ["16777216", "-16777216", "1", "0.1", "3", "'-0'", "0", "1e30"];
const NUMERICS = ["1.0", "1.00", "1", "-2.50", "-2.5", "0", "0.000", "12345678901234567890.1"];
const TEXTS = ["'a'", "'B'", "'b'", "'é'", "'aa'", "''"];
const sqlRow = fc.tuple(
  fc.nat(3).map(String),
  fc.constantFrom(...FLOATS, "NULL"),
  fc.constantFrom(...REALS, "NULL"),
  fc.constantFrom(...NUMERICS, "NULL"),
  fc.constantFrom("0", "1", "2", "-3", "NULL"),
  fc.constantFrom("9223372036854775807", "-5", "0", "NULL"),
  fc.constantFrom(...TEXTS, "NULL"),
  fc.constantFrom("true", "false", "NULL"),
);

const call = fc
  .record({
    fn: fc.constantFrom(
      ...["sum", "sum", "avg", "min", "max", "count", "stddev", "var_pop"],
      ...["bool_and", "every", "bool_or"],
    ),
    column: fc.constantFrom("f", "f", "r", "n", "i", "b", "t"),
    distinct: fc.oneof(
      { weight: 4, arbitrary: fc.constant(false) },
      { weight: 1, arbitrary: fc.constant(true) },
    ),
    filter: fc.constantFrom("", "", "", "id % 2 = 0", "i <> 0", "id < 0"),
  })
  .map((c) => ({
    ...c,
    column: /^(bool|every)/u.test(c.fn)
      ? "q"
      : c.column === "t" && !["min", "max", "count"].includes(c.fn)
        ? "n"
        : c.column,
  }))
  .map((c) => ({
    ...c,
    // Which of several equal values DISTINCT keeps is undefined: give each value one form.
    argument: !c.distinct
      ? c.column
      : c.column === "n"
        ? "round(n, 2)"
        : c.column === "f" || c.column === "r"
          ? `${c.column} + 0`
          : c.column,
  }));
const COLLATED = ['t COLLATE "C"', 't COLLATE "und-x-icu"'];
const key = fc.record({
  sql: fc.oneof(
    {
      weight: 6,
      arbitrary: fc.constantFrom("id", "f", "n", "i", "t", ...COLLATED, "q", "g + i"),
    },
    {
      weight: 1,
      arbitrary: fc.constantFrom("10 / i", "nope", "count(*)", "row_number() OVER ()", "1"),
    },
  ),
  descending: fc.boolean(),
  nulls: fc.constantFrom("", " NULLS FIRST", " NULLS LAST"),
});
const direction = (k: { descending: boolean; nulls: string }): string =>
  (k.descending ? " DESC" : "") + k.nulls;

const seeds = seedsFor("next-aggregate-order", [0x8b01, 0x8b02, 0x8b03]);
it.each(seeds)(
  "agrees with PostgreSQL over generated aggregate orders (seed %i)",
  async (seed) => {
    const pair = await PostgresPair.open(seed % 2 === 0 ? 16 : undefined);
    const reach = createReach<string>("aggregate order", AGGREGATE_ORDER_REACH);
    try {
      await pair.run(`CREATE TABLE a(${COLUMNS})`);
      const rows = fc.sample(sqlRow, { seed, numRuns: 60 });
      await pair.run(
        `INSERT INTO a VALUES ${rows.map((row, id) => `(${[id, ...row].join(", ")})`).join(", ")}`,
      );
      await fc.assert(
        fc.asyncProperty(
          fc.array(call, { minLength: 1, maxLength: 2 }),
          fc.array(key, { minLength: 1, maxLength: 2 }),
          fc.boolean(),
          fc.constantFrom(" OVER ()", ...Array<string>(12).fill("")),
          async (calls, keys, grouped, over) => {
            reach.beginHistory();
            // One refusal at a time.
            if (/nope.*OVER|OVER.*nope/u.test(keys.map((k) => k.sql).join())) return;
            // One input is sorted once: two filters over one computed key are refused (0A000).
            const [first, second] = calls;
            if (
              first !== undefined &&
              second !== undefined &&
              keys.some((k) => /[+/]/u.test(k.sql)) &&
              second.filter !== ""
            )
              calls = [first, { ...second, filter: first.filter }];
            // One error at a time: the squares AVG and the variances keep of 1e300 overflow, and
            // whether PostgreSQL meets that before the other aggregate's division by zero follows
            // from the order it sorts for.
            if (calls.length === 2 && keys.some((k) => k.sql === "10 / i"))
              calls = calls.map((c) =>
                c.column === "f" && /^(avg|stddev|var)/u.test(c.fn) ? { ...c, fn: "sum" } : c,
              );
            const order = [...keys.map((k) => k.sql + direction(k)), "id"].join(", ");
            const selected = calls.map((c) => {
              // DISTINCT orders by its argument alone.
              const by = c.distinct
                ? c.argument + direction(keys[0] ?? { descending: false, nulls: "" })
                : order;
              const filter = c.filter === "" ? "" : ` FILTER (WHERE ${c.filter})`;
              return `${c.fn}(${c.distinct ? "DISTINCT " : ""}${c.argument} ORDER BY ${by})${filter}${over}`;
            });
            const sql = grouped
              ? `SELECT g, ${selected.join(", ")} FROM a GROUP BY g ORDER BY g`
              : `SELECT ${selected.join(", ")} FROM a`;
            const code = await pair.compare(sql);
            if (code !== null) {
              reach.reach(code);
              return;
            }
            for (const c of calls) {
              reach.reach(`${c.fn} ${c.column}`);
              if (c.distinct) reach.reach("distinct");
              if (c.filter !== "") reach.reach("filter");
            }
            if (grouped) reach.reach("grouped");
            if (calls.length === 2) reach.reach("two aggregates");
          },
        ),
        { seed, numRuns: 800 },
      );
      reach.assertReached();
    } finally {
      await pair.close();
    }
  },
  240_000,
);

/** What collects its input in order, so that the order shows. */
const COLLECTORS = {
  string_agg: "id::text, ','",
  array_agg: "id::text",
  json_agg: "id",
  jsonb_agg: "id",
  json_object_agg: "id, t",
};
it.each(seedsFor("next-aggregate-order-collation", [0x8b21, 0x8b22]))(
  "collects values in the order of the collation asked for (seed %i)",
  async (seed) => {
    const pair = await PostgresPair.open(seed % 2 === 0 ? 16 : undefined);
    const reach = createReach<string>("aggregate order collation", AGGREGATE_COLLATION_REACH);
    try {
      await pair.run("CREATE TABLE a(id INT PRIMARY KEY, g INT, t TEXT)");
      const texts = fc.sample(
        fc.tuple(fc.nat(3), fc.constantFrom(...TEXTS, "'A'", "'É'", "'z'", "'Z'", "NULL")),
        { seed, numRuns: 60 },
      );
      await pair.run(
        `INSERT INTO a VALUES ${texts.map(([g, t], id) => `(${String(id)}, ${String(g)}, ${t})`).join(", ")}`,
      );
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom(...(Object.keys(COLLECTORS) as Array<keyof typeof COLLECTORS>)),
          fc.constantFrom("C", "POSIX", "ucs_basic", "und-x-icu"),
          fc.constantFrom("written", "column's", "distinct"),
          fc.boolean(),
          fc.constantFrom("", " NULLS FIRST", " NULLS LAST"),
          fc.boolean(),
          async (fn, collation, from, descending, nulls, grouped) => {
            reach.beginHistory();
            const by = direction({ descending, nulls });
            const call =
              from === "distinct"
                ? `string_agg(DISTINCT c, ',' ORDER BY c${by})`
                : from === "written"
                  ? `${fn}(${COLLECTORS[fn]} ORDER BY t COLLATE "${collation}"${by}, id)`
                  : `${fn}(${COLLECTORS[fn]} ORDER BY c${by}, id)`;
            const source = `(SELECT id, g, t, t COLLATE "${collation}" AS c FROM a) AS s`;
            await pair.compare(
              grouped
                ? `SELECT g, ${call} FROM ${source} GROUP BY g ORDER BY g`
                : `SELECT ${call} FROM ${source}`,
            );
            reach.reach(from === "distinct" ? "string_agg" : fn);
            reach.reach(collation);
            reach.reach(from);
            if (grouped) reach.reach("grouped");
          },
        ),
        { seed, numRuns: 200, endOnFailure: true },
      );
      reach.assertReached();
    } finally {
      await pair.close();
    }
  },
  120_000,
);

it("adds floats in the order asked for, over batches and groups", async () => {
  const pair = await PostgresPair.open(1024);
  try {
    await pair.run("CREATE TABLE a(id INT PRIMARY KEY, g INT, k INT, f DOUBLE PRECISION)");
    await pair.run(
      `INSERT INTO a SELECT i, i % 700, i * 7919 % 10007, CASE WHEN i % 11 = 0 THEN NULL ELSE (i * 7919 % 10007) * 0.1::float8 * CASE WHEN i % 3 = 0 THEN 1e9 ELSE 1 END END
       FROM generate_series(1, ${String(FULL_THEN_ONE)}) AS s(i)`,
    );
    await pair.store();
    for (const order of ["k", "k DESC", "id", "g, k DESC"]) {
      await pair.compare(`SELECT sum(f ORDER BY ${order}), avg(f ORDER BY ${order}) FROM a`);
      await pair.compare(
        `SELECT g, sum(f ORDER BY ${order}), stddev(f ORDER BY ${order}) FROM a GROUP BY g ORDER BY g`,
      );
    }
    // The other orders give other sums, so the comparisons above can tell them apart.
    const sums = await Promise.all(
      ["k", "k DESC", "id"].map(async (order) =>
        JSON.stringify((await pair.postgres(`SELECT sum(f ORDER BY ${order}) FROM a`)).rows),
      ),
    );
    if (new Set(sums).size !== 3) throw new Error("The data does not distinguish the orders");
  } finally {
    await pair.close();
  }
}, 120_000);

const condition = fc.constantFrom(
  ...["id % 2 = 0", "i > 0", "i <> 0", "n IS NOT NULL", "f = 1", "id < 0", "true", "NULL"],
  ...["10 / i > 1", "id", "count(*) > 1", "row_number() OVER () > 1", "EXISTS (SELECT 1)"],
);
it.each(seeds)(
  "filters ordered-set aggregates as PostgreSQL does (seed %i)",
  async (seed) => {
    const pair = await PostgresPair.open(seed % 2 === 0 ? 16 : undefined);
    const reach = createReach<string>("ordered-set filter", ORDERED_SET_FILTER_REACH);
    try {
      await pair.run(`CREATE TABLE a(${COLUMNS})`);
      const rows = fc.sample(sqlRow, { seed: seed + 1, numRuns: 60 });
      await pair.run(
        `INSERT INTO a VALUES ${rows.map((row, id) => `(${[id, ...row].join(", ")})`).join(", ")}`,
      );
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom("percentile_cont", "percentile_disc", "mode"),
          fc.constantFrom("i", "b", "f + 0", "round(n, 2)", "t", "10 / i"),
          fc.constantFrom("0", "0.25", "0.5", "1"),
          condition,
          fc.boolean(),
          fc.boolean(),
          fc.constantFrom(" OVER ()", ...Array<string>(15).fill("")),
          async (fn, column, fraction, where, descending, grouped, over) => {
            reach.beginHistory();
            // With two faults, the one reported first is not part of the law.
            // PostgreSQL types the FILTER first, so one that is not boolean comes before OVER.
            const window =
              where === "id" && descending && ["i", "f + 0", "round(n, 2)"].includes(column)
                ? " OVER ()"
                : column === "i" && !where.includes("(")
                  ? over
                  : "";
            const sql = `${fn}(${fn === "mode" ? "" : fraction}) WITHIN GROUP (ORDER BY ${column}${descending ? " DESC" : ""}) FILTER (WHERE ${where})${window}`;
            const code = await pair.compare(
              grouped ? `SELECT g, ${sql} FROM a GROUP BY g ORDER BY g` : `SELECT ${sql} FROM a`,
            );
            if (code !== null) {
              reach.reach(code);
              if (window !== "" && code === "42804") reach.reach("42804 before OVER");
              return;
            }
            reach.reach(fn);
            reach.reach(where);
            if (grouped) reach.reach("grouped");
          },
        ),
        { seed, numRuns: 400 },
      );
      reach.assertReached();
    } finally {
      await pair.close();
    }
  },
  240_000,
);
