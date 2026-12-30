/**
 * Where the query of a CTE with a volatile function goes (shared-ctes.ts): in the place of its one
 * reader, once beside the plan for more than one, and nowhere when nothing reads it. Every plan is
 * also checked by testing/ir-check.ts. What the plans give: testing/volatile-cte*.test.ts.
 */
import { describe, expect, it } from "vitest";
import type { PhysicalPlan, Rel } from "../ir/ir.js";
import { createLowerer } from "./create.js";
import type { LoweringContext } from "./lowerer.js";
import { MemoryCatalog } from "./memory-catalog.js";
import { placeCtes } from "./shared-ctes.js";
import { mapInputs } from "./tree.js";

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
  "CREATE SEQUENCE s",
  "CREATE TABLE o (id integer PRIMARY KEY, k integer)",
  "CREATE TABLE p (id integer PRIMARY KEY, n bigint, m bigint)",
  "CREATE VIEW v AS SELECT id,random() x FROM o",
  "CREATE VIEW w AS SELECT * FROM v",
  "CREATE VIEW q AS WITH c AS (SELECT random() x) SELECT a.x,b.x y FROM c a,c b",
]) {
  const lowered = lowerer.lower(sql, context());
  if (lowered.kind !== "ddl" || lowered.change === null) throw new Error("Expected DDL");
  catalog.apply(lowered.change);
}
function planOf(sql: string): PhysicalPlan {
  const lowered = lowerer.lower(sql, context());
  if (lowered.kind !== "query" && lowered.kind !== "modify") throw new Error(sql);
  return lowered.plan;
}
/** Reads of each CTE, over the whole plan, and the volatile calls in it. */
function shape(plan: PhysicalPlan) {
  const reads = new Map<number, number>();
  const visit = (rel: Rel): Rel => {
    if (rel.op === "cteScan") reads.set(rel.slot, (reads.get(rel.slot) ?? 0) + 1);
    return mapInputs(rel, visit);
  };
  for (const rel of [
    plan.root,
    ...[...plan.initPlans, ...(plan.ctePlans ?? [])].map((p) => p.plan),
  ])
    visit(rel);
  const all = JSON.stringify([plan.root, plan.initPlans, plan.ctePlans], (_, value: unknown) =>
    typeof value === "bigint" ? String(value) : value,
  );
  return {
    ctes: plan.ctePlans?.length ?? 0,
    reads: [...reads.values()].sort(),
    calls: all.match(/"fn":"(?:random|nextval|gen_random_uuid)"/gu)?.length ?? 0,
  };
}
const R = "WITH r AS (SELECT id,random() x FROM o)";

describe("the query of a CTE with a volatile function", () => {
  it.each([
    ["two uses", `${R} SELECT count(*) FROM r a JOIN r b ON a.x=b.x`, 1, [2], 1],
    [
      "NOT MATERIALIZED",
      "WITH r AS NOT MATERIALIZED (SELECT random() x) SELECT a.x=b.x FROM r a,r b",
      1,
      [2],
      1,
    ],
    ["one use", `${R} SELECT * FROM r WHERE id>3`, 0, [], 1],
    ["no use", `${R} SELECT 1`, 0, [], 0],
    ["a use of a CTE without one", `${R},q AS (SELECT * FROM r a,r b) SELECT 1`, 0, [], 0],
    [
      "a use for each outer row",
      "WITH r AS (SELECT id,random() x FROM o) SELECT (SELECT count(*) FROM r WHERE r.x<o.k),(SELECT 1 FROM r WHERE r.id=3) FROM o",
      1,
      [2],
      1,
    ],
    [
      "a CTE that reads it and calls one too",
      `${R},q AS (SELECT x,random() y FROM r) SELECT count(*) FROM q a,q b`,
      1,
      [2],
      2,
    ],
    [
      "a CTE that only reads it",
      `${R},q AS (SELECT x FROM r) SELECT count(*) FROM q a,q b`,
      1,
      [2],
      1,
    ],
    [
      "a recursion",
      "WITH RECURSIVE r(n,x) AS (SELECT 1,random() UNION ALL SELECT n+1,random() FROM r WHERE n<9) SELECT a.x=b.x FROM r a JOIN r b USING (n)",
      1,
      [2],
      2,
    ],
    [
      "one use, in the step of a recursion",
      `${R.replace("WITH", "WITH RECURSIVE")},t(k) AS (SELECT 1 UNION ALL SELECT t.k+1 FROM t JOIN r ON r.id=t.k) SELECT * FROM t`,
      1,
      [1],
      1,
    ],
    ["a use in an init plan", `${R} SELECT (SELECT max(x) FROM r),x FROM r`, 1, [2], 1],
    [
      "an INSERT",
      "INSERT INTO p WITH r AS (SELECT id,nextval('s') n FROM o) SELECT a.id,a.n,b.n FROM r a JOIN r b ON a.id=b.id",
      1,
      [2],
      1,
    ],
    [
      "an UPDATE",
      "WITH r AS (SELECT id,nextval('s') n FROM o) UPDATE p SET n=a.n,m=b.n FROM r a,r b WHERE a.id=b.id AND a.id=p.id",
      1,
      [2],
      1,
    ],
    ["a view with one, used twice", "SELECT count(*) FROM q a,q b", 2, [2, 2], 2],
    ["a view, used twice", "SELECT count(*) FROM w a,w b", 0, [], 2],
    ["a subquery, written twice", "SELECT (SELECT random())=(SELECT random())", 0, [], 2],
    [
      "a CTE over a volatile view",
      "WITH r AS (SELECT * FROM w) SELECT a.x FROM r a,r b",
      1,
      [2],
      1,
    ],
    [
      "a CTE without one",
      "WITH r AS (SELECT k FROM o) SELECT count(*) FROM r a JOIN r b ON a.k=b.k",
      0,
      [],
      0,
    ],
  ])("%s", (_name, sql, ctes, reads, calls) => {
    expect(shape(planOf(sql))).toEqual({ ctes, reads, calls });
  });

  it("is never narrowed by the operators above it", () => {
    const { root } = planOf(
      "WITH r AS (SELECT id,nextval('s') n FROM o) SELECT id FROM r WHERE id>3",
    );
    // The numbers are taken before the filter, though nothing reads them.
    const ops: string[] = [];
    for (let rel: Rel | undefined = root; rel !== undefined;) {
      ops.push(rel.op);
      rel = "input" in rel ? rel.input : undefined;
    }
    expect(ops.lastIndexOf("project")).toBeGreaterThan(ops.indexOf("filter"));
    expect(ops.at(-1)).toBe("scan");
    expect(
      JSON.stringify(root, (key, value: unknown) =>
        key === "id" ? 0 : typeof value === "bigint" ? String(value) : value,
      ),
    ).toContain('"fn":"nextval"');
  });

  it("is not put in a plan that runs for each outer row", () => {
    const { root } = planOf("SELECT id FROM o"),
      { output } = root;
    const scan = (id: number): Rel => ({ op: "cteScan", id, slot: -1, output });
    const apply = (outer: Rel, inner: Rel): Rel => ({
      op: "apply",
      id: 900,
      mode: "exists",
      outer,
      inner,
      bindings: [],
      quantified: null,
      memoize: false,
      output,
    });
    const place = (rel: Rel) => placeCtes(rel, [], new Map([[-1, root]]), () => 7);
    const inner = place(apply(root, scan(901)));
    expect(inner.ctePlans).toEqual([{ slot: 7, plan: root }]);
    expect(inner.root).toMatchObject({ inner: { op: "cteScan", slot: 7 } });
    // The outer side runs once.
    expect(place(apply(scan(901), root))).toEqual({ root: apply(root, root), initPlans: [] });
  });

  it("counts CTE readers inside page attempts so shared CTEs are never duplicated", () => {
    const { root } = planOf("SELECT id FROM o"),
      { output } = root;
    const scan = (id: number): Rel => ({ op: "cteScan", id, slot: -1, output });
    const one = { kind: "const", value: 1 } as const,
      attempt = { limit: one, outer: 902, outerLimit: one };
    const sharedOnce = placeCtes(scan(901), [], new Map([[-1, root]]), () => 7, [
      { slot: 1, plan: scan(902), attempt },
    ]);
    expect(sharedOnce.ctePlans).toEqual([{ slot: 7, plan: root }]);
    expect(sharedOnce.root).toMatchObject({ op: "cteScan", slot: 7 });
    expect(sharedOnce.pageAttempts).toHaveLength(1);
    expect(sharedOnce.pageAttempts?.[0]).toMatchObject({
      slot: 1,
      plan: { op: "cteScan", slot: 7 },
    });

    const sharedTwiceOnly = placeCtes(root, [], new Map([[-1, root]]), () => 9, [
      {
        slot: 2,
        plan: {
          op: "setOp",
          id: 903,
          kind: "union",
          all: true,
          inputs: [scan(904), scan(905)],
          output,
        },
        attempt,
      },
    ]);
    expect(sharedTwiceOnly.ctePlans).toEqual([{ slot: 9, plan: root }]);
    expect(sharedTwiceOnly.pageAttempts?.[0]?.plan).toMatchObject({
      op: "setOp",
      inputs: [
        { op: "cteScan", slot: 9 },
        { op: "cteScan", slot: 9 },
      ],
    });
  });

  it("makes the statement volatile, also in a CTE", () => {
    for (const sql of [`${R} SELECT max(x) FROM r`, `${R} SELECT count(*) FROM r a,r b`])
      expect(planOf(sql).volatile, sql).toBe(true);
    expect(planOf("WITH r AS (SELECT k FROM o) SELECT count(*) FROM r a,r b").volatile).toBe(false);
  });

  it("is refused where it reads a row outside", () => {
    expect(() =>
      planOf(
        "SELECT x.d FROM o,LATERAL (WITH r AS (SELECT random()+o.id x) SELECT a.x-b.x d FROM r a,r b) x",
      ),
    ).toThrow(expect.objectContaining({ sqlState: "0A000" }));
  });
});
