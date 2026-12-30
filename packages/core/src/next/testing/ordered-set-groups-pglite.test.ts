/**
 * MODE and percentiles in groups, against PostgreSQL. A small group is ordered in memory, MODE
 * counts its values in a hash table, and what either cannot hold goes to the external sort. The
 * groups are of one row, of a few, and of thousands, over every type that has an order here and
 * over NUMERIC expressions, whose values may have more digits than their column.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { ValueCounts } from "../exec/agg/value-counts.js";
import { SortOperator } from "../exec/sort.js";
import { createReach, ORDERED_SET_GROUPS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ExpressionOracle, pick, quote, run } from "./expression-oracle.test.fixture.js";
import { StorageCore } from "./storage-core.js";

const oracle = new ExpressionOracle();
beforeAll(async () => {
  await oracle.open();
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => oracle.close());

/** Values repeat within a group, seldom equally often, so both a tie and a clear mode occur. */
function row(id: number, random: () => number): string {
  const long = id % 3 === 0;
  const k = long ? id % 2 : 10 + Math.floor(random() * 900);
  const n = Math.floor(random() * random() * (long ? 1500 : 5));
  const or = (value: string): string => (random() < 0.08 ? "NULL" : value);
  return `(${[
    String(id),
    String(k),
    or(quote(pick(random, ["red", "blue", "É"]))),
    or(String(n - 2)),
    or(String(n % 2 === 0 ? n : 9007199254740990 + (n % 5))),
    or(n % 97 === 4 ? "'NaN'" : `${String(n - 3)}.25`),
    or(`${String(n % 6)}${n % 3 === 2 ? ".50000000000000000000001" : ""}`),
    or(pick(random, ["0.5", "2", "-1.25", "'NaN'", "'Infinity'", String(n / 4)])),
    or(quote(pick(random, ["", "a", "b", "ab", "B", "é", "汉", `v${String(n)}`]))),
    or(`DATE '2024-01-01'+${String(n % 40)}`),
    or(`TIMESTAMP '2024-01-01'+INTERVAL '${String(7 * n)} minutes'`),
    or(random() < 0.5 ? "true" : "false"),
    or(quote(`00000000-0000-0000-0000-${String(n % 9).padStart(12, "0")}`)),
    or(quote(`${String(n % 3)} mons ${String(n % 29)} days`)),
  ].join(",")})`;
}
const NUMBERS = ["i", "b", "m", "n", "f"] as const;
const OTHERS = ["t", "d", "s", "o", "u", "v"] as const;
const WIDE = "(m*1000000000000)::numeric(20,2)";
const EXPRESSIONS = [
  "coalesce(m,1.125)",
  "CASE WHEN o THEN m ELSE 2.0625 END",
  "m*2",
  "m/3",
  "-m",
  "m::numeric(12,3)",
  "greatest(m,0.0001)",
  "n::numeric(9,1)",
  "i::numeric(15,4)",
  WIDE,
] as const;
const FRACTIONS = ["0", "0.1", "0.5", "0.5", "0.77", "1", "NULL::float8", "1.5"] as const;

interface Call {
  readonly sql: string;
  readonly states: readonly string[];
}
const by = fc.constantFrom("", "", " DESC", " NULLS FIRST", " DESC NULLS LAST");
const value = fc.constantFrom(...NUMBERS, ...OTHERS, ...EXPRESSIONS, WIDE, WIDE);
const call: fc.Arbitrary<Call> = fc.oneof(
  fc.tuple(value, by).map(([x, order]) => ({
    sql: `(mode() WITHIN GROUP (ORDER BY ${x}${order}))`,
    states: ["mode", x === "v" ? "interval" : "", order.startsWith(" DESC") ? "descending" : ""],
  })),
  fc.tuple(value, by, fc.constantFrom(...FRACTIONS)).map(([x, order, fraction]) => ({
    sql: `(percentile_disc(${fraction}) WITHIN GROUP (ORDER BY ${x}${order}))`,
    states: [
      "a value at a rank",
      EXPRESSIONS.some((e) => e === x) ? "NUMERIC expression" : "",
      x === WIDE ? "more digits than a number holds" : "",
      fraction.startsWith("NULL") ? "NULL fraction" : "",
      order.startsWith(" DESC") ? "descending" : "",
    ],
  })),
  fc
    .tuple(fc.constantFrom(...NUMBERS), by, fc.constantFrom(...FRACTIONS))
    .map(([x, order, fraction]) => ({
      sql: `(percentile_cont(${fraction}) WITHIN GROUP (ORDER BY ${x}${order}))`,
      states: ["between two values"],
    })),
);

it.each(seedsFor("next-ordered-set-groups", [0xe5e1, 0xe5e2]))(
  "finds modes and percentiles as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<string>("ordered sets in groups", ORDERED_SET_GROUPS_REACH);
    const random = mulberry32(seed),
      name = `s${String(seed)}`;
    await oracle.both(
      `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,k INTEGER,c TEXT,i INTEGER,b BIGINT,m NUMERIC(10,2),n NUMERIC,f DOUBLE PRECISION,t TEXT,d DATE,s TIMESTAMP,o BOOLEAN,u UUID,v INTERVAL)`,
    );
    for (let from = 0; from < 7500; from += 300) {
      const rows = Array.from({ length: 300 }, (_, k) => row(from + k, random));
      await oracle.both(`INSERT INTO ${name} VALUES ${rows.join(",")}`);
      if (from === 3600) await oracle.flush();
    }
    const drain = vi.spyOn(ValueCounts.prototype, "drain"),
      most = vi.spyOn(ValueCounts.prototype, "most"),
      sorts = vi.spyOn(SortOperator.prototype, "finish");
    await fc.assert(
      fc.asyncProperty(
        fc.array(call, { minLength: 1, maxLength: 2 }),
        fc.constantFrom("k", "k", "c", null),
        fc.constantFrom("", "", " WHERE id%5<>1", " WHERE id<9", " WHERE id<0"),
        run,
        async (calls, group, where, how) => {
          reach.beginHistory();
          const columns = calls
            // As text, so a DATE, an INTERVAL and a NUMERIC's scale compare exactly.
            .map(({ sql }, k) => `${sql}::text a${String(k)}`)
            .join(",");
          for (const spy of [drain, most, sorts]) spy.mockClear();
          const result = await oracle.compare(
            group === null
              ? `SELECT ${columns} FROM ${name}${where}`
              : `SELECT ${group},${columns} FROM ${name}${where} GROUP BY ${group} ORDER BY ${group}`,
            how,
          );
          if ("state" in result) {
            if (result.state === "22003") reach.reach("fraction refused");
            return;
          }
          for (const { states } of calls)
            for (const state of states) if (state !== "") reach.reach(state);
          if (group === null) reach.reach("one group");
          if (drain.mock.calls.length > 0) reach.reach("counting ended");
          if (most.mock.calls.length > 0) reach.reach("counted");
          if (sorts.mock.calls.length > 4) reach.reach("group sorted on disk or in runs");
          if (how.spool) reach.reach("spooled plan");
        },
      ),
      { seed, numRuns: 160 },
    );
    reach.assertReached();
  },
  240000,
);

it("ranks small groups without an external sort for each", async () => {
  const core = await new StorageCore().open();
  try {
    await core.execute(
      "CREATE TABLE s(id INTEGER PRIMARY KEY,k INTEGER,q INTEGER,t TEXT,m NUMERIC(9,2))",
    );
    await core.execute(
      "INSERT INTO s SELECT i,i%400,i%7,'t'||(i%5)::text,i%9 FROM generate_series(1,4000) x(i)",
    );
    const sorts = vi.spyOn(SortOperator.prototype, "finish");
    for (const [calls, group] of [
      ["mode() WITHIN GROUP (ORDER BY t)", "k"],
      ["percentile_disc(0.5) WITHIN GROUP (ORDER BY m)", "k"],
      ["percentile_cont(0.5) WITHIN GROUP (ORDER BY q),mode() WITHIN GROUP (ORDER BY m)", "k"],
      // One long group: the values are counted, not sorted.
      ["mode() WITHIN GROUP (ORDER BY t)", "k<0"],
    ] as const) {
      sorts.mockClear();
      await core.execute(`SELECT ${group},${calls} FROM s GROUP BY ${group}`);
      expect(sorts.mock.calls.length, calls).toBeLessThan(6);
    }
  } finally {
    await core.close();
  }
});
