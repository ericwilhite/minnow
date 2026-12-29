/**
 * Which repeated subplans run once (shared-rows.ts). testing/ir-check.ts also checks every plan a
 * suite lowers for a `cteScan` whose columns are not its plan's.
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
const context = (): LoweringContext => ({
  catalog: catalog.view,
  statistics: { table: () => null },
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
/** The operators that run once each, with the number of columns kept of them. */
const shared = (sql: string): string[] =>
  (planOf(sql).ctePlans ?? []).map(
    ({ plan }) => `${(plan.op === "project" ? plan.input : plan).op} ${String(plan.output.length)}`,
  );
const twice = (body: string): string =>
  `WITH c AS (${body}) SELECT count(*) FROM c x JOIN c y ON x.a=y.a`;

describe("subplans that several operators need", () => {
  it.each([
    ["groups", twice("SELECT k a,sum(m) b FROM o GROUP BY k"), ["aggregate 2"]],
    ["distinct rows", twice("SELECT DISTINCT k a,s b FROM o"), ["aggregate 2"]],
    ["a window", twice("SELECT k a,row_number() OVER (ORDER BY id) b FROM o"), ["window 1"]],
    [
      "aggregates that each use reads some of",
      "WITH c AS (SELECT k,sum(m) a,min(s) b,count(*) n FROM o GROUP BY k) SELECT (SELECT max(a) FROM c),(SELECT max(b) FROM c),(SELECT max(n) FROM c)",
      ["aggregate 3"],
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
      `SELECT ${["max", "min"].map((fn) => `(SELECT ${fn}(b) FROM (SELECT sum(random()) b FROM o GROUP BY k) x)`).join()}`,
      [],
    ],
    [
      "values that grow",
      twice("SELECT k a,string_agg(s,',') b FROM o GROUP BY k HAVING string_agg(s,',')>''"),
      ["aggregate 2"],
    ],
    [
      "an aggregate that may raise, where every use reads it",
      twice("SELECT k a,max(10/id) b FROM o GROUP BY k HAVING max(10/id)>1"),
      ["aggregate 2"],
    ],
    [
      "an aggregate that may raise, where one use reads it",
      "SELECT (SELECT max(a) FROM (SELECT max(10/id) a FROM o GROUP BY k) x),(SELECT max(n) FROM (SELECT count(*) n FROM o GROUP BY k) y)",
      [],
    ],
    [
      "aggregates that may raise, over other rows of a group",
      `SELECT ${["id>0", "id<9"].map((rows) => `(SELECT max(a) FROM (SELECT string_agg(s,',') FILTER (WHERE ${rows}) a FROM o GROUP BY k) x)`).join()}`,
      [],
    ],
    [
      "the first row of each group",
      twice("SELECT DISTINCT ON (k) k a,s b FROM o ORDER BY k,id"),
      ["filter 3"],
    ],
    [
      "the first row of each group, one use of which needs only the first",
      "WITH c AS (SELECT DISTINCT ON (k) k,s FROM o ORDER BY k,id) SELECT count(*) FROM c x WHERE EXISTS (SELECT 1 FROM c)",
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
      "a window, one use of which bounds its rank",
      "WITH w AS (SELECT k,row_number() OVER (ORDER BY id) r FROM o) SELECT (SELECT max(k) FROM w),(SELECT max(k) FROM w WHERE r<=10)",
      [],
    ],
    [
      "a window, one use of which compares its rank with a subquery",
      "WITH w AS (SELECT k,row_number() OVER (ORDER BY id) r FROM o) SELECT k FROM w WHERE r<(SELECT avg(r) FROM w)",
      ["window 2"],
    ],
    [
      "a window, one use of which picks some of its ranks",
      "WITH w AS (SELECT k,row_number() OVER (ORDER BY id) r FROM o) SELECT (SELECT max(k) FROM w),(SELECT max(r) FROM w WHERE r%2=0)",
      ["window 2"],
    ],
    [
      "groups that a ROLLUP needs too",
      "SELECT (SELECT max(n) FROM (SELECT count(*) n FROM o GROUP BY k) a),(SELECT max(n) FROM (SELECT count(*) n FROM o GROUP BY ROLLUP(k)) b)",
      ["aggregate 1"],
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
    const plan = planOf(
      "SELECT (SELECT count(*) FROM o WHERE k>$1),(SELECT count(*) FROM o WHERE k>$1)",
    );
    const slots = new Set([0, ...plan.initPlans.map(({ slot }) => slot)]);
    const builder = { slot: () => 9, id: () => 99 } as unknown as PlanBuilder;
    // One count has the slot of the other as its `cteScan` already: undo that first.
    const [cte] = plan.ctePlans ?? [];
    if (cte === undefined) throw new Error("Expected one plan of two counts");
    const twoCounts = {
      root: plan.root,
      initPlans: plan.initPlans.map((init) => ({ ...init, plan: cte.plan })),
    };
    expect(shareRepeatedRows(twoCounts, 1, slots, builder).ctePlans).toHaveLength(1);
    slots.delete(0);
    expect(shareRepeatedRows(twoCounts, 1, slots, builder).ctePlans).toBeUndefined();
  });

  it("gives every use the slot of the one plan and its own columns of it", () => {
    const { root, initPlans, ctePlans } = planOf(
      `WITH c AS (SELECT k,sum(m) a,min(m) b FROM o GROUP BY k) ${Array.from(
        { length: 40 },
        (_, n) => `SELECT ${n % 2 === 0 ? "max(a)" : "max(b)"} v FROM c`,
      ).join(" UNION ALL ")}`,
    );
    // The CTE, and each of the two aggregates over it.
    expect(ctePlans?.map(({ plan }) => plan.output.length)).toEqual([2, 1, 1]);
    const scans = JSON.stringify([root, initPlans, ctePlans], (_, value: unknown) =>
      typeof value === "bigint" ? String(value) : value,
    ).match(/"op":"cteScan","id":\d+,"slot":\d+/gu);
    // Forty uses of the two aggregates, and those two of the CTE.
    expect(scans).toHaveLength(42);
    expect(new Set(scans?.map((scan) => scan.replace(/"id":\d+/u, ""))).size).toBe(3);
  });
});
