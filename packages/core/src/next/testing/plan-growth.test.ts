/**
 * What a plan costs where a statement names one query many times. PostgreSQL plans a CTE once,
 * however many places read it, and a correlated subquery once, however many stand beside it. Here
 * both are copied, so the copies must stay bounded (engine/query.ts `copyLimits`): counted in
 * copied syntax nodes and in operators, not in time. The rows: plan-growth-pglite.test.ts.
 */
import { describe, expect, it } from "vitest";
import { copyLimits, planCloneStats } from "../../engine/query.js";
import { PlanningError } from "../lower/errors.js";
import { LoweredDatabase } from "./lowering-harness.js";
import { mapInputs } from "../lower/tree.js";
import type { PhysicalPlan, Rel } from "../ir/ir.js";

const db = new LoweredDatabase();
for (const sql of [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
  "CREATE TABLE d (id INTEGER PRIMARY KEY, name TEXT, g INTEGER)",
  "CREATE TABLE l (id INTEGER PRIMARY KEY, t_id INTEGER, q INTEGER)",
])
  db.execute(sql);

interface Cost {
  /** Syntax nodes copied, 3 to 6 µs each. */
  readonly nodes: number;
  readonly operators: number;
  readonly ctes: number;
}
function planOf(sql: string): Cost & { readonly plan: PhysicalPlan } {
  const before = planCloneStats.nodes;
  const lowered = db.lower(sql);
  if (lowered.kind !== "query") throw new Error(sql);
  const nodes = planCloneStats.nodes - before;
  const { plan } = lowered;
  let operators = 0;
  const count = (rel: Rel): Rel => {
    operators += 1;
    return mapInputs(rel, count);
  };
  for (const root of [
    plan.root,
    ...[...plan.initPlans, ...(plan.ctePlans ?? []), ...(plan.pageAttempts ?? [])].map(
      (inner) => inner.plan,
    ),
  ])
    count(root);
  return { nodes, operators, ctes: plan.ctePlans?.length ?? 0, plan };
}
function refusalOf(sql: string): {
  readonly state: string | undefined;
  readonly message: string;
  readonly nodes: number;
} {
  const before = planCloneStats.nodes;
  let state: string | undefined;
  let message = "";
  try {
    db.lower(sql);
  } catch (error) {
    if (!(error instanceof PlanningError)) throw error;
    state = error.sqlState;
    message = error.message;
  }
  return { state, message, nodes: planCloneStats.nodes - before };
}
/** For JSON.stringify, which refuses a bigint. */
const text = (_key: string, value: unknown): unknown =>
  typeof value === "bigint" ? `${String(value)}n` : value;
const list = (count: number, item: (index: number) => string, between: string): string =>
  Array.from({ length: count }, (_, index) => item(index)).join(between);

/** Runs `work` with other limits. */
function withLimits<T>(limits: Partial<typeof copyLimits>, work: () => T): T {
  const ordinary = { ...copyLimits };
  Object.assign(copyLimits, limits);
  try {
    return work();
  } finally {
    Object.assign(copyLimits, ordinary);
  }
}

/** Each of `depth` CTEs reads the one before it `uses` times. */
const joined = (depth: number, uses: number): string =>
  `c0 AS (SELECT id, a FROM t WHERE a > 0)${list(depth, (at) => `, c${String(at + 1)} AS (SELECT x0.id, x0.a FROM c${String(at)} x0${list(uses - 1, (use) => ` JOIN c${String(at)} x${String(use + 1)} ON x${String(use + 1)}.id = x0.id`, "")})`, "")}`;
const tested = (depth: number, uses: number): string =>
  `c0 AS (SELECT id, a FROM t WHERE a > 0)${list(depth, (at) => `, c${String(at + 1)} AS (SELECT x.id, x.a FROM c${String(at)} x WHERE ${list(uses - 1, (use) => `${use % 2 === 0 ? "" : "NOT "}EXISTS (SELECT 1 FROM c${String(at)} y WHERE y.a = x.id + ${String(use)})`, " AND ")})`, "")}`;
const recursive = (depth: number, uses: number): string =>
  `c0 AS (SELECT id, a FROM t WHERE a > 0)${list(depth, (at) => `, c${String(at + 1)}(id, a) AS (SELECT id, a FROM c${String(at)} UNION SELECT r.id + 1, x0.a FROM c${String(at + 1)} r ${list(uses - 1, (use) => `JOIN c${String(at)} x${String(use)} ON x${String(use)}.id = r.id`, " ")})`, "")}`;

describe("CTEs that read the one before them several times", () => {
  it.each([
    ["in joins", "WITH", joined],
    ["in EXISTS", "WITH", tested],
    ["in recursions", "WITH RECURSIVE", recursive],
  ] as const)("copy a bounded number of nodes: %s", (_name, open, ctes) => {
    for (const uses of [2, 5])
      for (const depth of [6, 12]) {
        const sql = `${open} ${ctes(depth, uses)} SELECT * FROM c${String(depth)}`;
        const { nodes, operators, ctes: once } = planOf(sql);
        expect(nodes, sql).toBeLessThan(450_000);
        expect(operators, sql).toBeLessThan(8_000);
        if (uses ** depth > 20_000) expect(once, sql).toBeGreaterThan(0);
      }
  });

  it("are bounded inside a subquery too, when they read no outer row", () => {
    const { nodes, operators, ctes } = planOf(
      `SELECT t.id FROM t WHERE EXISTS (WITH ${joined(9, 5)} SELECT 1 FROM c9 WHERE c9.id = t.a)`,
    );
    expect(nodes).toBeLessThan(450_000);
    expect(operators).toBeLessThan(8_000);
    expect(ctes).toBeGreaterThan(0);
  });

  it("are refused with 54001 before the work when they read an outer row", () => {
    for (const outer of ["o.a", "b"]) {
      const { state, message, nodes } = refusalOf(
        `SELECT o.id FROM t o WHERE EXISTS (WITH ${joined(9, 5).replace("a > 0", `a > ${outer}`).replace("FROM t WHERE", "FROM d t(id, n, a) WHERE")} SELECT 1 FROM c9)`,
      );
      expect(state, outer).toBe("54001");
      expect(message, outer).toMatch(/CTE "c\d" is read too many times$/u);
      expect(nodes, outer).toBeLessThan(450_000);
    }
  });

  it("leave a CTE that is read in one place the plan of a subquery", () => {
    const { ctes, plan } = withLimits({ cte: 0, ctePerCharacter: 0 }, () =>
      planOf(
        "WITH v AS (SELECT id, a FROM t), s AS (SELECT id, name FROM d) SELECT * FROM v JOIN v y ON y.id = v.a JOIN s ON s.id = v.id WHERE s.name = 'x'",
      ),
    );
    expect(ctes).toBe(1);
    const filters: unknown[] = [];
    const visit = (rel: Rel): Rel => {
      if (rel.op === "scan") filters.push(rel.filter?.op);
      return mapInputs(rel, visit);
    };
    visit(plan.root);
    // `v` is computed apart, and the one table that is left is read by its filter.
    expect(filters).toEqual(["compare"]);
  });

  it("copy a bounded number of nodes in a long chain of CTEs read once", () => {
    const chain = (depth: number): string =>
      `WITH ${joined(depth, 1)} SELECT * FROM c${String(depth)}`;
    const [short, long] = [planOf(chain(40)), planOf(chain(160))];
    expect(short.ctes).toBe(0);
    expect(long.nodes).toBeLessThan(450_000);
  });

  it("have a plan when they read an outer row, beside subqueries that copy them again", () => {
    const { nodes } = planOf(
      `SELECT o.id FROM t o WHERE EXISTS (WITH c AS (SELECT x.id, x.a, x.b FROM t x JOIN d ON d.id = x.b WHERE x.a > o.a) SELECT 1 FROM c JOIN c y ON y.id = c.a WHERE ${list(6, (at) => `NOT EXISTS (SELECT 1 FROM c z WHERE z.id = c.id + ${String(at)} AND z.id > y.b)`, " AND ")})`,
    );
    expect(nodes).toBeLessThan(120_000);
  });

  it.each([
    ["42703", "a > 0", "nowhere > 0"],
    ["42P01", "FROM t WHERE", "FROM nowhere WHERE"],
    ["42702", "FROM t WHERE", "FROM t CROSS JOIN t t2 WHERE"],
  ])("name what is wrong in the first of them: %s", (code, right, wrong) => {
    const ctes = joined(9, 5).replace(right, wrong);
    for (const sql of [
      `WITH ${ctes} SELECT * FROM c9`,
      `SELECT (WITH ${ctes} SELECT count(*) FROM c9) FROM d o`,
      `SELECT o.id FROM d o WHERE EXISTS (WITH ${ctes} SELECT 1 FROM c9)`,
    ])
      expect(refusalOf(sql).state, sql).toBe(code);
  });

  it("leave the CTEs beside them as they are written", () => {
    const wide = `rec AS (SELECT t.id, t.a, t.b${list(6, (at) => `, l${String(at)}.name AS n${String(at)}`, "")} FROM t ${list(6, (at) => `LEFT JOIN d l${String(at)} ON l${String(at)}.id = t.a + ${String(at)}`, " ")})`;
    const main = `SELECT r.id FROM rec r JOIN d ON d.id = r.id WHERE ${list(12, (at) => `(SELECT count(*) FROM rec x WHERE x.a = r.a AND x.id < d.id + ${String(at)} AND EXISTS (SELECT 1 FROM t q WHERE q.id = x.id AND q.b > r.b - 9)) >= 0`, " AND ")}`;
    const days = "days AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM days)";
    const base = planOf(`WITH RECURSIVE ${wide} ${main}`).ctes;
    // The wide one, and the rows of all conditions but the last.
    expect(base).toBe(12);
    for (const [cte, from] of [
      ["q AS (SELECT id, 6 / b AS v FROM t)", "JOIN q ON q.id = z.id"],
      [
        "q AS NOT MATERIALIZED (SELECT id, 6 / b AS v FROM t)",
        "JOIN q ON q.id = z.id JOIN q p ON p.id = z.id",
      ],
      // It ends with the LIMIT of each reader, as it does alone.
      [
        days,
        "JOIN (SELECT n FROM days LIMIT 5) q ON q.n = z.id JOIN (SELECT n FROM days LIMIT 9) p ON p.n = z.id",
      ],
    ] as const)
      expect(
        planOf(`WITH RECURSIVE ${cte}, ${wide} SELECT z.id FROM (${main}) z ${from}`).ctes,
        cte,
      ).toBe(base);
    // Not so where each copy holds a subquery, which is planned again with it.
    const holds =
      "q AS NOT MATERIALIZED (SELECT id FROM t WHERE EXISTS (SELECT 1 FROM d WHERE d.id > t.a AND d.g < t.b))";
    expect(
      planOf(
        `WITH ${holds}, ${wide} SELECT z.id FROM (${main}) z JOIN q ON q.id = z.id JOIN q p ON p.id = z.id`,
      ).ctes,
    ).toBe(base + 1);
  });
});

describe("a large CTE", () => {
  const large = (joins: number, uses: number): string =>
    `WITH c AS (SELECT t.id, t.a, t.b, ${list(joins, (at) => `max(d${String(at)}.name) AS n${String(at)}`, ", ")} FROM t ${list(joins, (at) => `LEFT JOIN d d${String(at)} ON d${String(at)}.id = t.a + ${String(at)}`, " ")} GROUP BY t.id, t.a, t.b) SELECT ${list(uses, (use) => `x${String(use)}.n${String(use)}`, ", ")} FROM c x0 ${list(uses - 1, (use) => `LEFT JOIN c x${String(use + 1)} ON x${String(use + 1)}.id = x0.a`, " ")} WHERE x0.id < 1000`;
  const shape = (plan: PhysicalPlan): string => JSON.stringify(plan, text);

  it("has the plan it has without a limit: each use with its own filters and columns", () => {
    for (const [joins, uses] of [
      [100, 2],
      [100, 5],
      [300, 5],
    ] as const) {
      const { plan } = planOf(large(joins, uses));
      const unlimited = withLimits({ cte: 1e9, cteReadOnce: 1e9 }, () =>
        planOf(large(joins, uses)),
      );
      expect(shape(plan)).toBe(shape(unlimited.plan));
    }
  });
});

describe("correlated subqueries beside each other", () => {
  const FORMS: Readonly<Record<string, (at: number) => string>> = {
    "a scalar subquery": (at) =>
      `(SELECT max(l.q) FROM l WHERE l.t_id = t.id AND l.id > d.g + ${String(at)}) > ${String(at)}`,
    "a nested EXISTS": (at) =>
      `NOT EXISTS (SELECT 1 FROM l WHERE l.t_id = t.id AND EXISTS (SELECT 1 FROM l m WHERE m.q <> l.q AND m.id > d.g + ${String(at)}))`,
    "an IN": (at) =>
      `t.a IN (SELECT l.q FROM l WHERE l.id > d.g + ${String(at)} AND l.t_id < t.id LIMIT 3)`,
  };
  it.each(Object.entries(FORMS))("copy nodes in proportion to their number: %s", (_name, form) => {
    const costs = [10, 20, 40].map((count) =>
      planOf(`SELECT t.id FROM t JOIN d ON d.id = t.a WHERE ${list(count, form, " AND ")}`),
    );
    const [ten, twenty, forty] = costs.map(({ nodes }) => nodes) as [number, number, number];
    expect(ten).toBeLessThan(40_000);
    // What each of the last ones adds is what the ones before them added.
    expect(forty - twenty).toBeLessThan(5 * Math.max(twenty - ten, 10_000));
    expect(forty).toBeLessThan(120_000);
  });

  it("stay copies in a recursive step, where each step gives them other rows", () => {
    const step = (count: number): Cost =>
      planOf(
        `WITH RECURSIVE r AS (SELECT id, a, 1 AS d FROM t UNION ALL SELECT t.id, t.a, (SELECT max(d.g) FROM d WHERE d.id >= r.d)::integer FROM r JOIN t ON t.id = r.a WHERE ${list(count, (at) => `(SELECT count(*) FROM l WHERE l.id > r.d + ${String(at)}) > 1`, " AND ")}) SELECT * FROM r`,
      );
    for (const count of [1, 2, 3, 8]) expect(step(count).ctes, String(count)).toBe(0);
    expect(step(8).operators).toBeLessThan(8_000);
  });

  it.each([
    ["a scalar subquery", 1],
    ["a nested EXISTS", 3],
    ["an IN", 1],
  ] as const)("read their tables no more often beside others: %s", (name, reads) => {
    const table = db.catalog.view.tables.find((of) => of.name === "l")?.id;
    for (const count of [2, 3, 4, 7]) {
      const { plan } = planOf(
        `SELECT t.id, (SELECT min(d2.g) FROM d d2 WHERE d2.id > t.b AND d2.g < d.g) FROM t JOIN d ON d.id = t.a WHERE ${list(count, FORMS[name] ?? String, " AND ")}`,
      );
      const found = JSON.stringify(plan, text).split(`"tableId":${String(table)},`).length - 1;
      expect(found, String(count)).toBe(count * reads);
    }
  });

  // Kept, it costs a join and a grouping, which only an error of the rows it leaves out is worth.
  it("leave out an EXISTS before them where they raise no error but the one for a second row", () => {
    const page = (column: string): number =>
      planOf(
        `SELECT t.id, ${["<", ">", "<>"].map((of) => `(SELECT ${column} FROM l WHERE l.t_id = t.id AND l.id ${of} d.g)`).join(", ")} FROM t JOIN d ON d.id = t.a WHERE EXISTS (SELECT 1 FROM l WHERE l.t_id = t.id AND l.q > 1)`,
      ).operators;
    const plain = page("max(l.q)");
    expect(page("count(*)")).toBe(plain);
    expect(page("max(12 / l.q)")).toBeGreaterThan(plain);
    expect(page("sum(l.q)")).toBeGreaterThan(plain);
  });
});
