/**
 * Which repeated subplans one plan computes (shared-rows.ts). Every plan is also checked for
 * well-formed marks and equal plans by testing/ir-check.ts wherever a suite lowers one.
 */
import { describe, expect, it } from "vitest";
import type { PhysicalPlan } from "../ir/ir.js";
import { createLowerer } from "./create.js";
import type { LoweringContext } from "./lowerer.js";
import { MemoryCatalog } from "./memory-catalog.js";
import type { PlanBuilder } from "./plan.js";
import { shareRepeatedRows } from "./shared-rows.js";

const lowerer = createLowerer();
const catalog = new MemoryCatalog();
let rows = 10_000;
const context = (): LoweringContext => ({
  catalog: catalog.view,
  // A column holds nulls in a tenth of the rows, and values of ten bytes per column id.
  statistics: {
    table: () => ({
      rowCount: rows,
      column: (id) => ({
        nullCount: rows / 10,
        distinct: null,
        min: null,
        max: null,
        averageWidth: 10 * id,
      }),
    }),
  },
  costs: {
    decodePerValue: 1,
    filterPerRow: 1,
    hashBuildPerRow: 20,
    hashProbePerRow: 15,
    aggregatePerRow: 5,
    sortPerRowLog: 3,
    emitPerValue: 2,
    spillBytesPerSecond: 600e6,
  },
});
for (const sql of [
  "CREATE TABLE o (id integer PRIMARY KEY, k integer, s text, m numeric(12,2), at timestamptz)",
  "CREATE TABLE p (id integer PRIMARY KEY, k integer)",
]) {
  const lowered = lowerer.lower(sql, context());
  if (lowered.kind !== "ddl" || lowered.change === null) throw new Error("Expected DDL");
  catalog.apply(lowered.change);
}
function planOf(sql: string): PhysicalPlan {
  const lowered = lowerer.lower(sql, context());
  if (lowered.kind !== "query") throw new Error(`Expected a query: ${sql}`);
  return lowered.plan;
}
/** The operators one plan each computes, with the number of columns it gives. */
const shared = (sql: string): string[] =>
  (planOf(sql).sharedPlans ?? []).map(({ plan }) => `${plan.op} ${String(plan.output.length)}`);
const twice = (body: string): string =>
  `WITH c AS (${body}) SELECT count(*) FROM c x JOIN c y ON x.a=y.a`;

describe("subplans that several operators need", () => {
  it.each([
    ["groups", twice("SELECT k a,sum(m) b FROM o GROUP BY k"), ["aggregate 2"]],
    ["distinct rows", twice("SELECT DISTINCT k a,s b FROM o"), ["aggregate 2"]],
    ["a window", twice("SELECT k a,row_number() OVER (ORDER BY id) b FROM o"), ["window 3"]],
    [
      "aggregates that each use reads some of",
      "WITH c AS (SELECT k,sum(m) a,min(s) b,count(*) n FROM o GROUP BY k) SELECT (SELECT max(a) FROM c),(SELECT max(b) FROM c),(SELECT max(n) FROM c)",
      ["aggregate 4"],
    ],
    [
      "a CTE over a CTE, at the outermost repeat",
      "WITH c AS (SELECT k,sum(m) a FROM o GROUP BY k),d AS (SELECT a,count(*) n FROM c GROUP BY a) SELECT count(*) FROM d x JOIN d y ON x.n=y.n",
      ["aggregate 2"],
    ],
    [
      "both, where each is repeated",
      "WITH c AS (SELECT k,sum(m) a FROM o GROUP BY k),d AS (SELECT a,count(*) n FROM c GROUP BY a) SELECT count(*) FROM d x JOIN d y ON x.n=y.n JOIN c z ON z.k=x.n",
      ["aggregate 2", "aggregate 2"],
    ],
    [
      "a parameter and the clock, which do not change",
      twice("SELECT k a,sum(m) b FROM o WHERE k>$1 AND at<now() GROUP BY k"),
      ["aggregate 2"],
    ],
    ["one use", "SELECT k,sum(m) FROM o GROUP BY k", []],
    ["a scan and a filter", twice("SELECT k a,m b FROM o WHERE m>3"), []],
    [
      "a volatile function",
      twice("SELECT k a,sum(random()) b FROM o GROUP BY k HAVING sum(random())>0"),
      [],
    ],
    [
      "values that grow",
      twice("SELECT k a,string_agg(s,',') b FROM o GROUP BY k HAVING string_agg(s,',')>''"),
      [],
    ],
    [
      "another constant",
      "SELECT (SELECT sum(m) FROM o WHERE k=1),(SELECT sum(m) FROM o WHERE k=2)",
      [],
    ],
    [
      "a window that numbers rows as they come",
      twice("SELECT k a,row_number() OVER () b FROM o"),
      [],
    ],
    [
      "groups that a ROLLUP needs too",
      "SELECT (SELECT max(n) FROM (SELECT count(*) n FROM o GROUP BY k) a),(SELECT max(n) FROM (SELECT count(*) n FROM o GROUP BY ROLLUP(k)) b)",
      ["aggregate 2"],
    ],
    ["another table", "SELECT (SELECT sum(k) FROM o),(SELECT sum(k) FROM p)", []],
    [
      "other groups",
      "SELECT (SELECT max(y) FROM (SELECT max(s) y FROM o WHERE k<9 AND s>'a' GROUP BY k) a),(SELECT max(y) FROM (SELECT max(k) y FROM o WHERE k<9 AND s>'a' GROUP BY s) b)",
      [],
    ],
  ])("%s", (_name, sql, expected) => {
    expect(shared(sql)).toEqual(expected);
  });

  it("leaves plans that read a value of the row outside alone", () => {
    // An `apply` binds its slots again for each row; a placeholder, slot 0 here, keeps its value.
    const { root, initPlans } = planOf(
      "SELECT (SELECT count(*) FROM o WHERE k>$1),(SELECT count(*) FROM o WHERE k>$1)",
    );
    const slots = new Set([0, ...initPlans.map(({ slot }) => slot)]);
    const builder = {
      slot: () => 9,
      id: () => 99,
      rowsOf: () => rows,
      statistics: context().statistics,
      dependsOnStatistics: () => undefined,
    } as unknown as PlanBuilder;
    expect(shareRepeatedRows(root, initPlans, slots, builder).sharedPlans).toHaveLength(1);
    slots.delete(0);
    expect(shareRepeatedRows(root, initPlans, slots, builder).sharedPlans).toBeUndefined();
  });

  it.each([
    ["columns of a table", "SELECT k a,s,row_number() OVER (ORDER BY id) b FROM o", "id k s"],
    // `id` orders the window.
    ["computed ones", "SELECT k a,s||s,row_number() OVER (ORDER BY id) b FROM o", "id k"],
    ["a filter", "SELECT k a,s,row_number() OVER (ORDER BY id) b FROM o WHERE k>3", ""],
    ["groups", "SELECT k a,sum(m) b FROM o GROUP BY k", ""],
  ])("knows the least a window's rows take: %s", (_name, body, known) => {
    const plan = planOf(
      `WITH c AS (${body}) SELECT x.*,y.* FROM c x JOIN c y ON x.a=y.a`,
    ).sharedPlans;
    const ids = (catalog.view.tableByName("o")?.columns ?? [])
      .filter(({ name }) => known.split(" ").includes(name))
      .map(({ id }) => id);
    expect(ids).toHaveLength(known === "" ? 0 : known.split(" ").length);
    // 9,000 values a column, of ten bytes per column id.
    expect(plan?.map(({ leastBytes }) => leastBytes)).toEqual([
      ids.reduce((bytes, id) => bytes + 9_000 * 10 * id, 0),
    ]);
  });

  it("computes small tables again for two uses, but shares three or more", () => {
    const sql = twice("SELECT k a,sum(m) b FROM o GROUP BY k");
    const thrice =
      "WITH c AS (SELECT k a,sum(m) b FROM o GROUP BY k) SELECT count(*) FROM c x JOIN c y ON x.a=y.a JOIN c z ON z.a=x.a";
    rows = 999;
    try {
      expect(shared(sql)).toEqual([]);
      expect(shared(thrice)).toEqual(["aggregate 2"]);
    } finally {
      rows = 10_000;
    }
    expect(shared(sql)).toEqual(["aggregate 2"]);
  });

  it("gives every use the slot of the one plan and its own columns of it", () => {
    const { root, initPlans, sharedPlans } = planOf(
      `WITH c AS (SELECT k,sum(m) a,min(m) b FROM o GROUP BY k) ${Array.from(
        { length: 40 },
        (_, n) => `SELECT ${n % 2 === 0 ? "max(a)" : "max(b)"} v FROM c`,
      ).join(" UNION ALL ")}`,
    );
    // The CTE, and each of the two aggregates over it.
    expect(sharedPlans?.map(({ plan }) => plan.output.length)).toEqual([3, 1, 1]);
    const marks = JSON.stringify([root, initPlans], (_, value: unknown) =>
      typeof value === "bigint" ? String(value) : value,
    ).match(/"shared":\{[^}]*\}/gu);
    expect(marks).toHaveLength(80);
    expect(new Set(marks).size).toBe(4);
  });
});
