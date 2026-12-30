/**
 * Law: Lowering Common Subexpression Elimination (CSE) may hoist a repeated scalar subexpression
 * `E` into a `project` below its consumer (`project`, `filter`, `aggregate`, or residual-only
 * `scan.filter`) if and only if:
 * - `E` is pure (no volatile/sequence calls and no lazy `initPlan` slots),
 * - `E` is non-leaf and depends on at least one input column,
 * - `E` occurs at least twice in that operator, and
 * - at least one occurrence of `E` is in an unconditional evaluation position (guaranteed to
 *   execute on every active row of that operator).
 *
 * Authority: PostgreSQL expression evaluation, short-circuiting (`AND`, `OR`, `CASE`, `COALESCE`,
 * `NULLIF`, `FILTER`), and volatility rules (verified directly against PGlite).
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, LOWERING_CSE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { ExecutorCosts } from "../ir/costs.js";
import type { Rel, ScalarExpr } from "../ir/ir.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { PhysicalType } from "../types.js";
import { createLowerer } from "../lower/create.js";
import { eliminateCommonSubexpressions } from "../lower/cse.js";
import type { LoweredStatement, LoweringContext } from "../lower/lowerer.js";
import { MemoryCatalog } from "../lower/memory-catalog.js";
import { column } from "../lower/plan.js";

const COSTS: ExecutorCosts = {
  decodePerValue: 1,
  filterPerRow: 1,
  hashBuildPerRow: 20,
  hashProbePerRow: 15,
  aggregatePerRow: 5,
  sortPerRowLog: 3,
  emitPerValue: 2,
  spillBytesPerSecond: 600e6,
};

const lowerer = createLowerer();

function planCatalog(...ddl: string[]) {
  const catalog = new MemoryCatalog();
  const context = (): LoweringContext => ({
    catalog: catalog.view,
    statistics: { table: () => ({ rowCount: 10_000, column: () => null }) },
    costs: COSTS,
  });
  const lower = (sql: string): LoweredStatement => lowerer.lower(sql, context());
  for (const stmt of ddl) {
    const res = lower(stmt);
    if (res.kind !== "ddl" || res.change === null) throw new Error(`Expected DDL: ${stmt}`);
    catalog.apply(res.change);
  }
  return {
    lowerQuery: (sql: string): Rel => {
      const res = lower(sql);
      if (res.kind !== "query") throw new Error(`Expected query: ${sql}`);
      return res.plan.root;
    },
  };
}

/** Counts every `project` node in `rel` that produces at least one minted CSE column (`\0cse `). */
function countHoistProjects(rel: Rel): number {
  let count = 0;
  const walk = (node: Rel): void => {
    if (node.op === "project" && node.output.some((col) => col.name.startsWith("\0cse "))) {
      count += 1;
    }
    if ("input" in node) walk(node.input);
    if ("left" in node) walk(node.left);
    if ("right" in node) walk(node.right);
    if ("inputs" in node) for (const inp of node.inputs) walk(inp);
    if ("base" in node) walk(node.base);
    if ("step" in node) walk(node.step);
    if ("outer" in node) walk(node.outer);
    if ("inner" in node) walk(node.inner);
  };
  walk(rel);
  return count;
}

/** Counts occurrences of `call` nodes with `fn === targetFn` across the entire plan. */
function countCalls(rel: Rel, targetFn: string): number {
  let count = 0;
  const walkExpr = (expr: ScalarExpr | null | undefined): void => {
    if (expr === null || expr === undefined) return;
    switch (expr.op) {
      case "column":
      case "literal":
      case "param":
        return;
      case "cast":
        walkExpr(expr.input);
        return;
      case "not":
      case "isNull":
        walkExpr(expr.arg);
        return;
      case "compare":
      case "distinctFrom":
        walkExpr(expr.left);
        walkExpr(expr.right);
        return;
      case "like":
        walkExpr(expr.arg);
        walkExpr(expr.pattern);
        return;
      case "and":
      case "or":
        for (const a of expr.args) walkExpr(a);
        return;
      case "call":
        if (expr.fn === targetFn) count += 1;
        for (const a of expr.args) walkExpr(a);
        return;
      case "inList":
        walkExpr(expr.arg);
        for (const item of expr.list) walkExpr(item);
        return;
      case "case":
        for (const b of expr.branches) {
          walkExpr(b.when);
          walkExpr(b.then);
        }
        walkExpr(expr.otherwise);
        return;
    }
  };
  const walkRel = (node: Rel): void => {
    switch (node.op) {
      case "scan":
        walkExpr(node.filter);
        return;
      case "project":
        for (const e of node.exprs) walkExpr(e);
        walkRel(node.input);
        return;
      case "filter":
        walkExpr(node.predicate);
        walkRel(node.input);
        return;
      case "aggregate":
        for (const agg of node.aggregates) {
          for (const a of agg.args) walkExpr(a);
          walkExpr(agg.filter);
          for (const k of agg.orderBy) walkExpr(k.expr);
        }
        walkRel(node.input);
        return;
      case "join":
        for (const k of node.leftKeys) walkExpr(k);
        for (const k of node.rightKeys) walkExpr(k);
        walkExpr(node.filter);
        walkExpr(node.residual);
        walkRel(node.left);
        walkRel(node.right);
        return;
      case "sort":
        for (const k of node.keys) walkExpr(k.expr);
        walkRel(node.input);
        return;
      case "window":
        for (const k of node.orderBy) walkExpr(k.expr);
        for (const fn of node.functions) for (const a of fn.args) walkExpr(a);
        walkRel(node.input);
        return;
      case "limit":
      case "distinct":
      case "fetch":
      case "series":
      case "fts":
      case "modify":
        walkRel(node.input);
        return;
      case "setOp":
        for (const inp of node.inputs) walkRel(inp);
        return;
      case "recursive":
        walkRel(node.base);
        walkRel(node.step);
        return;
      case "apply":
        for (const b of node.bindings) walkExpr(b.expr);
        walkExpr(node.quantified?.test);
        walkRel(node.outer);
        walkRel(node.inner);
        return;
      default:
        return;
    }
  };
  walkRel(rel);
  return count;
}

/** Normalizes PGlite and Minnow rows to comparable plain values (bigint/number/null/string). */
function normalizeRows(
  rows: ReadonlyArray<Record<string, unknown>>,
): Array<Record<string, unknown>> {
  return rows.map((row) => {
    const out: Record<string, unknown> = {};
    for (const [key, val] of Object.entries(row)) {
      if (typeof val === "bigint") out[key] = val.toString();
      else if (val instanceof Date) out[key] = val.toISOString();
      else if (typeof val === "number") out[key] = Object.is(val, -0) ? 0 : val;
      else out[key] = val;
    }
    return out;
  });
}

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

async function queryPg(sql: string): Promise<Array<Record<string, unknown>>> {
  const res = await pg.query<Record<string, unknown>>(sql);
  return normalizeRows(res.rows);
}

describe("lowering CSE: plan shape and operator coverage", () => {
  it("hoists repeated SELECT expressions and eliminates redundant calls", () => {
    const { lowerQuery } = planCatalog("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)");
    const root = lowerQuery("SELECT id, (a + b) * 2 AS x, (a + b) + 3 AS y FROM t");
    expect(countHoistProjects(root)).toBe(1);
    // `a + b` appears once (hoisted) plus `+ 3` once = 2 adds instead of 3.
    expect(countCalls(root, "add")).toBe(2);
  });

  it("hoists repeated WHERE BETWEEN expressions on scans, joins, and HAVING filters", () => {
    const { lowerQuery } = planCatalog(
      "CREATE TABLE t1 (id INT PRIMARY KEY, a INT, b INT)",
      "CREATE TABLE t2 (id INT PRIMARY KEY, c INT)",
    );
    const scanWhere = lowerQuery("SELECT id FROM t1 WHERE (a + b) BETWEEN 1 AND 10");
    expect(countHoistProjects(scanWhere)).toBe(1);
    expect(countCalls(scanWhere, "add")).toBe(1);

    const joinWhere = lowerQuery(
      "SELECT t1.id FROM t1 JOIN t2 ON t1.id = t2.id WHERE (t1.a + t2.c) BETWEEN 1 AND 10",
    );
    expect(countHoistProjects(joinWhere)).toBe(1);
    expect(countCalls(joinWhere, "add")).toBe(1);

    const havingFilter = lowerQuery(
      "SELECT a FROM t1 GROUP BY a HAVING (SUM(b) + COUNT(*)) BETWEEN 1 AND 10",
    );
    expect(countHoistProjects(havingFilter)).toBe(1);
    expect(countCalls(havingFilter, "add")).toBe(1);
  });

  it("preserves scan pushdown for bare boolean columns, cast constants, and keyLookup fast shapes", () => {
    const { lowerQuery } = planCatalog(
      "CREATE TABLE t (id INT PRIMARY KEY, active BOOLEAN, c INT, a INT, b INT)",
    );
    // Bare boolean column is pushable in TableScan — do not lift scan.filter into filter(project(scan)).
    const boolPushdown = lowerQuery("SELECT id FROM t WHERE active AND (a + b) BETWEEN 1 AND 10");
    expect(countHoistProjects(boolPushdown)).toBe(0);

    // Cast-wrapped constant is pushable after folding — keep scan.filter intact.
    const castPushdown = lowerQuery(
      "SELECT id FROM t WHERE c = CAST('5' AS INT) AND (a + b) BETWEEN 1 AND 10",
    );
    expect(countHoistProjects(castPushdown)).toBe(0);

    // Keyed point lookup keeps its fast-point shape unwrapped.
    const pointLookup = lowerQuery("SELECT id FROM t WHERE id = 5 AND (a + b) BETWEEN 1 AND 10");
    expect(countHoistProjects(pointLookup)).toBe(0);
  });

  it("hoists repeated cohort-style EXTRACT month expressions across CASE WHEN BETWEEN", () => {
    const { lowerQuery } = planCatalog(
      "CREATE TABLE customers (customer_id INT PRIMARY KEY, signed_up_on TIMESTAMP)",
      "CREATE TABLE orders (order_id INT PRIMARY KEY, customer_id INT, placed_at TIMESTAMP)",
    );
    const sql = `
      SELECT DATE_TRUNC('month', c.signed_up_on) AS joined,
             COUNT(DISTINCT CASE
               WHEN (EXTRACT(year FROM o.placed_at) * 12 + EXTRACT(month FROM o.placed_at)
                   - (EXTRACT(year FROM c.signed_up_on) * 12 + EXTRACT(month FROM c.signed_up_on)))
                   BETWEEN 1 AND 3
               THEN o.customer_id END) AS active_q1,
             COUNT(DISTINCT CASE
               WHEN (EXTRACT(year FROM o.placed_at) * 12 + EXTRACT(month FROM o.placed_at)
                   - (EXTRACT(year FROM c.signed_up_on) * 12 + EXTRACT(month FROM c.signed_up_on)))
                   BETWEEN 4 AND 12
               THEN o.customer_id END) AS active_y1
      FROM orders o
      JOIN customers c ON c.customer_id = o.customer_id
      GROUP BY DATE_TRUNC('month', c.signed_up_on)
      ORDER BY joined
    `;
    const root = lowerQuery(sql);
    expect(countHoistProjects(root)).toBeGreaterThanOrEqual(1);
    // Without CSE: 4x4 = 16 extract calls; with CSE: 4 extract calls total!
    expect(countCalls(root, "extract")).toBe(4);
  });

  it("handles nested repeated subexpressions across single and multi-level sharing", () => {
    const { lowerQuery } = planCatalog("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)");

    // Inner only inside outer -> 1 hoisted project computing (a + b) * 2.
    const innerOnly = lowerQuery("SELECT ((a + b) * 2) + 1 AS x, ((a + b) * 2) + 3 AS y FROM t");
    expect(countHoistProjects(innerOnly)).toBe(1);
    expect(countCalls(innerOnly, "mul")).toBe(1);

    // Inner shared inside outer AND outside outer -> 2 hoisted projects: a+b once, (a+b)*2 once.
    const shared = lowerQuery(
      "SELECT ((a + b) * 2) + 1 AS x, ((a + b) * 2) + 3 AS y, (a + b) - 5 AS z FROM t",
    );
    expect(countHoistProjects(shared)).toBe(2);
    expect(countCalls(shared, "mul")).toBe(1);
    // Adds: a+b (1), +1 (1), +3 (1) = 3 total instead of 5.
    expect(countCalls(shared, "add")).toBe(3);

    // Inner repeated inside outer AND outer repeated -> 2 hoisted projects.
    const doubleNested = lowerQuery(
      "SELECT ((a + b) * (a + b)) + 1 AS x, ((a + b) * (a + b)) + 3 AS y FROM t",
    );
    expect(countHoistProjects(doubleNested)).toBe(2);
    expect(countCalls(doubleNested, "mul")).toBe(1);
    expect(countCalls(doubleNested, "add")).toBe(3);
  });

  it("hoists direct compound expressions inside IR aggregate nodes while respecting FILTER", () => {
    const I32: PhysicalType = { kind: "int32", bits: 32 };
    const BOOL: PhysicalType = { kind: "bool" };
    const addAB: ScalarExpr = {
      op: "call",
      fn: "add",
      args: [column(0, I32), column(1, I32)],
      type: I32,
    };
    const divUnsafe: ScalarExpr = {
      op: "call",
      fn: "div",
      args: [column(0, I32), column(1, I32)],
      type: I32,
    };
    const filterCond: ScalarExpr = {
      op: "compare",
      cmp: "<>",
      left: column(1, I32),
      right: column(2, I32),
      collation: null,
      type: BOOL,
    };
    const scan: Rel = {
      op: "scan",
      id: 1,
      tableId: 1,
      columns: [1, 2, 3],
      filter: null,
      runtimeFilters: [],
      emitLocator: false,
      output: [
        { name: "a", type: I32, nullable: true },
        { name: "b", type: I32, nullable: true },
        { name: "z", type: I32, nullable: true },
      ],
    };
    const agg: Rel = {
      op: "aggregate",
      id: 2,
      input: scan,
      groupBy: [0],
      groupingSets: null,
      aggregates: [
        // Unfiltered repeated `add(a, b)` -> MUST hoist.
        {
          fn: "sum",
          args: [{ op: "call", fn: "mul", args: [addAB, { ...addAB }], type: I32 }],
          distinct: false,
          filter: null,
          orderBy: [],
          type: { kind: "int64" },
        },
        // Filtered repeated `div(a, b)` -> conditional ONLY, MUST NOT hoist!
        {
          fn: "sum",
          args: [{ op: "call", fn: "add", args: [divUnsafe, { ...divUnsafe }], type: I32 }],
          distinct: false,
          filter: filterCond,
          orderBy: [],
          type: { kind: "int64" },
        },
      ],
      output: [
        { name: "a", type: I32, nullable: true },
        { name: "s1", type: { kind: "int64" }, nullable: true },
        { name: "s2", type: { kind: "int64" }, nullable: true },
      ],
    };
    let id = 10;
    const optimized = eliminateCommonSubexpressions(agg, () => id++, new Set());
    expect(countHoistProjects(optimized)).toBe(1);
    expect(countCalls(optimized, "add")).toBe(2); // 1 hoisted addAB + 1 add inside filtered agg
    expect(countCalls(optimized, "div")).toBe(2); // filtered divUnsafe NOT hoisted
  });

  it("leaves non-repeated queries untouched and preserves plan structure", () => {
    const { lowerQuery } = planCatalog("CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)");
    const root = lowerQuery("SELECT id, a + b AS s FROM t WHERE a > 5");
    expect(countHoistProjects(root)).toBe(0);
  });

  it("never hoists volatile calls or conditional-only subexpressions", () => {
    const { lowerQuery } = planCatalog(
      "CREATE SEQUENCE s",
      "CREATE TABLE t (id INT PRIMARY KEY, x INT, y INT, f DOUBLE PRECISION)",
    );
    expect(countHoistProjects(lowerQuery("SELECT random() + random() FROM t"))).toBe(0);
    expect(countHoistProjects(lowerQuery("SELECT random() AS r1, random() AS r2 FROM t"))).toBe(0);
    expect(
      countHoistProjects(lowerQuery("SELECT (f + random()) AS r1, (f + random()) AS r2 FROM t")),
    ).toBe(0);
    expect(countHoistProjects(lowerQuery("SELECT nextval('s') + nextval('s') FROM t"))).toBe(0);
    expect(
      countHoistProjects(lowerQuery("SELECT gen_random_uuid() = gen_random_uuid() FROM t")),
    ).toBe(0);
    expect(
      countHoistProjects(
        lowerQuery("SELECT id FROM t WHERE x <> 0 AND (10 / x > 1 AND 10 / x < 5)"),
      ),
    ).toBe(0);
    expect(
      countHoistProjects(
        lowerQuery("SELECT CASE WHEN x <> 0 THEN (10 / x) + (10 / x) ELSE 0 END FROM t"),
      ),
    ).toBe(0);
    expect(countHoistProjects(lowerQuery("SELECT COALESCE(y, (10 / x) + (10 / x)) FROM t"))).toBe(
      0,
    );
    expect(
      countHoistProjects(lowerQuery("SELECT id FROM t WHERE x = 0 OR (10 / x > 1 AND 10 / x < 5)")),
    ).toBe(0);
    expect(
      countHoistProjects(
        lowerQuery(
          "SELECT CASE WHEN x = 0 THEN 0 WHEN (10 / x) > 1 AND (10 / x) < 5 THEN 1 ELSE 2 END FROM t",
        ),
      ),
    ).toBe(0);
  });
});

describe("lowering CSE: safety and PGlite exact semantics", () => {
  it("never hoists volatile random(), gen_random_uuid(), or nextval() at runtime", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE SEQUENCE cse_seq");
      await db.execute("CREATE TABLE v (id INT PRIMARY KEY, a INT, b INT, f DOUBLE PRECISION)");
      const ids = Array.from({ length: 30 }, (_, i) => i + 1);
      await db.insert("v", { columns: { id: ids, a: ids, b: ids, f: ids } });

      // Two calls to random() per row must produce distinct values (probability of all 30 equal ~ 0).
      const randRows = (
        await db.query("SELECT random() AS r1, random() AS r2 FROM v")
      ).rows() as Array<{ r1: number; r2: number }>;
      expect(randRows.some((r) => r.r1 !== r.r2)).toBe(true);

      // random() + random() must not equal 2 * random() (verified via gen_random_uuid equality too).
      const uuidRows = (
        await db.query("SELECT gen_random_uuid() = gen_random_uuid() AS eq FROM v")
      ).rows() as Array<{ eq: boolean }>;
      expect(uuidRows.every((r) => !r.eq)).toBe(true);

      // nextval('cse_seq') + nextval('cse_seq') advances sequence twice per row: (1+2)=3, (3+4)=7, (5+6)=11.
      const seqRows = (
        await db.execute(
          "SELECT id, nextval('cse_seq') + nextval('cse_seq') AS s FROM v WHERE id <= 3 ORDER BY id",
        )
      ).rows();
      expect(seqRows).toEqual([
        { id: 1, s: 3n },
        { id: 2, s: 7n },
        { id: 3, s: 11n },
      ]);

      // Column-referencing volatile expressions MUST NOT be hoisted either (`VOLATILE_OR_SEQUENCE_FUNCTIONS`).
      const colRandRows = (
        await db.query("SELECT (f + random()) AS r1, (f + random()) AS r2 FROM v")
      ).rows() as Array<{ r1: number; r2: number }>;
      expect(colRandRows.some((r) => r.r1 !== r.r2)).toBe(true);

      // Pure subexpression inside volatile expression IS hoisted while random() stays distinct.
      const mixedRows = (
        await db.query("SELECT random() + (a + b) AS r1, random() + (a + b) AS r2 FROM v")
      ).rows() as Array<{ r1: number; r2: number }>;
      expect(mixedRows.some((r) => r.r1 !== r.r2)).toBe(true);
    } finally {
      await db.close();
    }
  });

  it("preserves short-circuit error guards (division by zero) and matches PGlite", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      const ddl = "CREATE TABLE cse_guard (id INT PRIMARY KEY, x INT, y INT, a INT, b INT)";
      const insert = `INSERT INTO cse_guard VALUES
        (1, 0, 100, 2, 3),
        (2, 2, NULL, 4, 5),
        (3, 5, 200, 1, 1),
        (4, 0, 300, -5, 2),
        (5, NULL, 400, 3, 4),
        (6, 3, NULL, 6, 3)`;
      await pg.exec(`DROP TABLE IF EXISTS cse_guard; ${ddl}; ${insert};`);
      await db.execute(ddl);
      await db.execute(insert);

      const queries = [
        // Conditional-only in WHERE AND tail
        "SELECT id FROM cse_guard WHERE x <> 0 AND (10 / x > 1 AND 10 / x < 6) ORDER BY id",
        // Conditional-only in CASE THEN
        "SELECT id, CASE WHEN x <> 0 THEN (10 / x) + (10 / x) ELSE 0 END AS v FROM cse_guard ORDER BY id",
        // Conditional-only in COALESCE arg >= 1
        "SELECT id, COALESCE(y, (10 / x) + (10 / x)) AS v FROM cse_guard ORDER BY id",
        // Conditional-only in WHERE OR tail
        "SELECT id FROM cse_guard WHERE x = 0 OR (10 / x > 1 AND 10 / x < 6) ORDER BY id",
        // Conditional-only in CASE WHEN branch >= 1
        "SELECT id, CASE WHEN x = 0 THEN 0 WHEN (10 / x) > 1 AND (10 / x) < 6 THEN 1 ELSE 2 END AS v FROM cse_guard ORDER BY id",
        // Conditional-only inside FILTER (WHERE x <> 0)
        "SELECT SUM((10 / x) + (10 / x)) FILTER (WHERE x <> 0) AS s FROM cse_guard",
        // Mixed unconditional + conditional: (a + b) > 0 is arg 0 (unconditional), (a + b) < 10 is arg 1
        "SELECT id, a + b AS s FROM cse_guard WHERE (a + b) > 0 AND (a + b) < 10 ORDER BY id",
        // EXISTS with HAVING + repeated expression
        "SELECT EXISTS (SELECT (a + b) + (a + b) FROM cse_guard GROUP BY a, b HAVING COUNT(*) > 0) AS ex",
        // Constant short-circuiting on empty result must still not throw 22012
        "SELECT 1 AS v FROM cse_guard WHERE id = -999 AND ((1 = 2) OR (1 = 2)) AND (1 / 0) = 1",
      ];

      for (const sql of queries) {
        const expected = await queryPg(sql);
        const actual = normalizeRows((await db.query(sql)).rows());
        expect(actual, sql).toEqual(expected);
      }
    } finally {
      await db.close();
    }
  });
});

describe("lowering CSE: seeded fast-check differential against PGlite", () => {
  for (const seed of seedsFor("next-lower-cse", [0x51a7, 0x51a8])) {
    it(`matches PGlite bit-for-bit across all CSE shapes and guards seed=${String(seed)}`, async () => {
      const reach = createReach("lowering CSE", LOWERING_CSE_REACH);
      let seq = 0;

      const rowArb = fc.record({
        grp: fc.integer({ min: 0, max: 3 }),
        a: fc.oneof(fc.constant(null), fc.integer({ min: -20, max: 20 })),
        b: fc.oneof(fc.constant(null), fc.integer({ min: -20, max: 20 })),
        // Includes 0 so conditional-only `10 / x` guards are genuinely exercised on live zero rows!
        x: fc.oneof(fc.constant(0), fc.constant(null), fc.integer({ min: -10, max: 10 })),
        dayOffset: fc.integer({ min: 0, max: 500 }),
      });

      await fc.assert(
        fc.asyncProperty(
          fc.array(rowArb, { minLength: 4, maxLength: 14 }),
          fc.integer({ min: -10, max: 5 }),
          fc.integer({ min: 6, max: 25 }),
          async (rows, lo, hi) => {
            reach.beginHistory();
            // Guarantee at least one zero-x row in every history so error guards are always live.
            const effectiveRows = rows.map((r, i) => (i === 0 ? { ...r, x: 0 } : r));
            const tbl = `cse_p_${String(seed)}_${String(++seq)}`;
            const ddl = `CREATE TABLE ${tbl} (id INT PRIMARY KEY, grp INT, a INT, b INT, x INT, y INT, f DOUBLE PRECISION, dt TIMESTAMP)`;
            const catalog = planCatalog(ddl);

            const db = await MinnowDatabase.open({
              backend: new MemoryBackend(),
              durability: "relaxed",
            });
            try {
              await pg.exec(`DROP TABLE IF EXISTS ${tbl}; ${ddl};`);
              await db.execute(ddl);

              const values = effectiveRows
                .map((r, i) => {
                  const y = r.x === 0 ? 99 : null;
                  const dt = new Date(Date.UTC(2024, 0, 1 + r.dayOffset))
                    .toISOString()
                    .slice(0, 19)
                    .replace("T", " ");
                  return `(${String(i + 1)}, ${String(r.grp)}, ${r.a === null ? "NULL" : String(r.a)}, ${r.b === null ? "NULL" : String(r.b)}, ${r.x === null ? "NULL" : String(r.x)}, ${y === null ? "NULL" : String(y)}, ${String(i + 1)}.0, TIMESTAMP '${dt}')`;
                })
                .join(", ");
              const ins = `INSERT INTO ${tbl} VALUES ${values}`;
              await pg.exec(ins);
              await db.execute(ins);

              // 1. Project CSE
              const projSql = `SELECT id, (a + b) * 2 AS p1, (a + b) + 3 AS p2, (a + b) AS p3 FROM ${tbl} ORDER BY id`;
              expect(countHoistProjects(catalog.lowerQuery(projSql))).toBeGreaterThanOrEqual(1);
              expect(normalizeRows((await db.query(projSql)).rows())).toEqual(
                await queryPg(projSql),
              );
              reach.reach("hoisted subexpression");
              reach.reach("project CSE");

              // 2. Filter CSE (WHERE BETWEEN on base scan + mixed unconditional & conditional)
              const filterSql = `SELECT id FROM ${tbl} WHERE (a + b) >= ${String(lo)} AND (a + b) <= ${String(hi)} ORDER BY id`;
              expect(countHoistProjects(catalog.lowerQuery(filterSql))).toBeGreaterThanOrEqual(1);
              expect(normalizeRows((await db.query(filterSql)).rows())).toEqual(
                await queryPg(filterSql),
              );
              reach.reach("filter CSE");
              reach.reach("mixed unconditional and conditional");

              // 3. Aggregate CSE (cohort-style repeated EXTRACT in CASE WHEN BETWEEN)
              const aggSql = `
                SELECT grp,
                       COUNT(DISTINCT CASE
                         WHEN (EXTRACT(year FROM dt) * 12 + EXTRACT(month FROM dt) - 24288) BETWEEN 1 AND 6
                         THEN id END) AS c1,
                       COUNT(DISTINCT CASE
                         WHEN (EXTRACT(year FROM dt) * 12 + EXTRACT(month FROM dt) - 24288) BETWEEN 7 AND 18
                         THEN id END) AS c2
                FROM ${tbl}
                GROUP BY grp
                ORDER BY grp
              `;
              const aggPlan = catalog.lowerQuery(aggSql);
              expect(countHoistProjects(aggPlan)).toBeGreaterThanOrEqual(1);
              expect(countCalls(aggPlan, "extract")).toBe(2);
              expect(normalizeRows((await db.query(aggSql)).rows())).toEqual(await queryPg(aggSql));
              reach.reach("aggregate CSE");

              // 4. Nested CSE (shared inner + repeated outer)
              const nestedSql = `SELECT id, ((a + b) * 2) + 1 AS n1, ((a + b) * 2) + 3 AS n2, (a + b) - 1 AS n3 FROM ${tbl} ORDER BY id`;
              expect(countHoistProjects(catalog.lowerQuery(nestedSql))).toBe(2);
              expect(normalizeRows((await db.query(nestedSql)).rows())).toEqual(
                await queryPg(nestedSql),
              );
              reach.reach("nested CSE");

              // 5. Conditional-only error guards (live x = 0 row present!)
              const guardWhereSql = `SELECT id FROM ${tbl} WHERE x <> 0 AND (10 / x > -5 AND 10 / x < 5) ORDER BY id`;
              const guardCaseSql = `SELECT id, CASE WHEN x <> 0 THEN (10 / x) + (10 / x) ELSE -1 END AS g FROM ${tbl} ORDER BY id`;
              const guardCoalesceSql = `SELECT id, COALESCE(y, (10 / x) + (10 / x)) AS g FROM ${tbl} ORDER BY id`;
              expect(countHoistProjects(catalog.lowerQuery(guardWhereSql))).toBe(0);
              expect(countHoistProjects(catalog.lowerQuery(guardCaseSql))).toBe(0);
              expect(countHoistProjects(catalog.lowerQuery(guardCoalesceSql))).toBe(0);
              expect(normalizeRows((await db.query(guardWhereSql)).rows())).toEqual(
                await queryPg(guardWhereSql),
              );
              expect(normalizeRows((await db.query(guardCaseSql)).rows())).toEqual(
                await queryPg(guardCaseSql),
              );
              expect(normalizeRows((await db.query(guardCoalesceSql)).rows())).toEqual(
                await queryPg(guardCoalesceSql),
              );
              reach.reach("conditional-only guarded");

              // 6. Volatile unhoisted (column-referencing float8 + random() has no implicit cast)
              const volSql = `SELECT id, (f + random()) AS r1, (f + random()) AS r2 FROM ${tbl} ORDER BY id`;
              expect(countHoistProjects(catalog.lowerQuery(volSql))).toBe(0);
              const volRows = (await db.query(volSql)).rows() as Array<{
                r1: number;
                r2: number;
              }>;
              expect(volRows.some((r) => r.r1 !== r.r2)).toBe(true);
              reach.reach("volatile unhoisted");
            } finally {
              await db.close();
              await pg.exec(`DROP TABLE IF EXISTS ${tbl};`);
            }
          },
        ),
        { seed, numRuns: 10 },
      );

      reach.assertReached();
    }, 60_000);
  }
});
