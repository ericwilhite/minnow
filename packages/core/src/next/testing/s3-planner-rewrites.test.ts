/**
 * Law:
 * 1. **Uniqueness/FD Aggregate Pushdown:** An `aggregate(groupBy = G, groupingSets = null, aggs = A)`
 *    over an inner equi-join `F ⋈_{K_F = K_D} D` (`residual = null`, `filter = null`,
 *    `nullSafe[i] = false`, `samePhysicalType(K_F[i], K_D[i])`) may be pushed into `F` iff:
 *    - `K_D` covers a provably unique key of `D` (at most 1 match per row of `F`),
 *    - every aggregate in `A` is pure, non-throwing, and reads only `F`,
 *    - every `groupBy` expression is pure and depends on only `F` or only `D` (non-throwing if `F`),
 *    - every `K_F[i]` is functionally determined on `F` by the fact-side grouping keys (including
 *      join-key equivalences `K_D[j] <-> K_F[j]`), and
 *    - `D` is unfiltered (cost guard) and the subtree is neither an `EXISTS` root nor a
 *      `starDictionaryShape` candidate.
 * 2. **Dead Aggregate Pruning:** Unused aggregate outputs of an `aggregate(groupingSets = null)`
 *    whose calls and underlying expressions are pure and non-throwing may be pruned when no
 *    consumer reads them, while preserving all `groupBy` keys and keeping at least one aggregate
 *    on ungrouped scalar aggregates (`groupBy.length === 0`).
 * 3. **Semi/Anti/Mark `DISTINCT` Elimination:** A `semi`, `anti`, or `mark` join with
 *    `residual = null` and `filter = null` depends only on the set of build-side key tuples,
 *    never their multiplicity; any `distinct` or `aggregate(groupBy.length > 0, groupingSets = null,
 *    aggregates = [])` beneath pure column-passthrough projections on `right` may be unwrapped.
 *
 * Authority: Relational algebra & PostgreSQL semantics (verified directly against PGlite).
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, PLANNER_REWRITES_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { ExecutorCosts } from "../ir/costs.js";
import type { Rel } from "../ir/ir.js";
import { optimizePlannerRewrites } from "../lower/aggregate-pushdown.js";
import { createLowerer } from "../lower/create.js";
import type { LoweredStatement, LoweringContext } from "../lower/lowerer.js";
import { MemoryCatalog } from "../lower/memory-catalog.js";
import { column } from "../lower/plan.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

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

function planCatalog(ddl: readonly string[], rowCounts: Readonly<Record<string, number>> = {}) {
  const catalog = new MemoryCatalog();
  const context = (): LoweringContext => ({
    catalog: catalog.view,
    statistics: {
      table: (id: number) => {
        const name = catalog.view.table(id)?.name ?? "";
        return { rowCount: rowCounts[name] ?? 10_000, column: () => null };
      },
    },
    costs: COSTS,
  });
  const lower = (sql: string): LoweredStatement => lowerer.lower(sql, context());
  for (const stmt of ddl) {
    const res = lower(stmt);
    if (res.kind !== "ddl" || res.change === null) throw new Error(`Expected DDL: ${stmt}`);
    catalog.apply(res.change);
  }
  return {
    catalog: catalog.view,
    lowerQuery: (sql: string): Rel => {
      const res = lower(sql);
      if (res.kind !== "query") throw new Error(`Expected query: ${sql}`);
      return res.plan.root;
    },
  };
}

function collectNodes<Op extends Rel["op"]>(rel: Rel, op: Op): Array<Extract<Rel, { op: Op }>> {
  const out: Array<Extract<Rel, { op: Op }>> = [];
  const walk = (node: Rel): void => {
    if (node.op === op) out.push(node as Extract<Rel, { op: Op }>);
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
  return out;
}

function containsScanTable(
  rel: Rel,
  catalog: ReturnType<typeof planCatalog>["catalog"],
  name: string,
): boolean {
  return collectNodes(rel, "scan").some((s) => catalog.table(s.tableId)?.name === name);
}

function must<T>(value: T | undefined, label = "value"): T {
  if (value === undefined) throw new Error(`Expected ${label} to be defined`);
  return value;
}

function tableNameOfDdl(ddl: string): string {
  return must(ddl.split(" ")[2], "DDL table name");
}

/**
 * The one SUM of a nullable float column below a join: it gives NULL past the float range, and the
 * count beside it tells that from a group without values.
 */
function expectKeptSum(agg: Extract<Rel, { op: "aggregate" }>): void {
  expect(agg.aggregates.map(({ fn, overflow }) => [fn, overflow])).toEqual([
    ["sum", "null"],
    ["count", undefined],
  ]);
}

function findInnermostAggregate(rel: Rel): Extract<Rel, { op: "aggregate" }> {
  const aggs = collectNodes(rel, "aggregate");
  const leaf = aggs.find((a) => collectNodes(a.input, "aggregate").length === 0);
  if (leaf === undefined) throw new Error("Expected at least one aggregate");
  return leaf;
}

function normalizeRows(
  rows: ReadonlyArray<Record<string, unknown>>,
): Array<Record<string, unknown>> {
  return rows.map((row) => {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(row)) {
      if (typeof v === "bigint") {
        out[k] = Number(v);
      } else if (v instanceof Date) {
        // PGlite parses TIMESTAMP WITHOUT TIME ZONE using the local JS timezone; format wall-clock.
        const pad2 = (n: number) => String(n).padStart(2, "0");
        out[k] =
          `${String(v.getFullYear())}-${pad2(v.getMonth() + 1)}-${pad2(v.getDate())}T${pad2(v.getHours())}:${pad2(v.getMinutes())}:${pad2(v.getSeconds())}`;
      } else if (typeof v === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}/.test(v)) {
        out[k] = v.slice(0, 19);
      } else if (typeof v === "number" && Object.is(v, -0)) {
        out[k] = 0;
      } else {
        out[k] = v;
      }
    }
    return out;
  });
}

let pg!: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 30_000);

afterAll(async () => {
  await pg.close();
});

async function queryPg(sql: string): Promise<Array<Record<string, unknown>>> {
  const res = await pg.query<Record<string, unknown>>(sql);
  return normalizeRows(res.rows);
}

const BENCH_DDL = [
  "CREATE TABLE regions (region_id DOUBLE PRECISION PRIMARY KEY, name TEXT, country TEXT)",
  "CREATE TABLE customers (customer_id DOUBLE PRECISION PRIMARY KEY, region_id DOUBLE PRECISION, segment TEXT, joined_at TIMESTAMP)",
  "CREATE TABLE products (product_id DOUBLE PRECISION PRIMARY KEY, category TEXT, name TEXT)",
  "CREATE TABLE orders (order_id DOUBLE PRECISION PRIMARY KEY, customer_id DOUBLE PRECISION, status TEXT, placed_at TIMESTAMP, total DOUBLE PRECISION)",
  "CREATE TABLE order_items (item_id DOUBLE PRECISION PRIMARY KEY, order_id DOUBLE PRECISION, product_id DOUBLE PRECISION, quantity DOUBLE PRECISION, unit_price DOUBLE PRECISION, discount_pct DOUBLE PRECISION)",
  "CREATE TABLE payments (payment_id DOUBLE PRECISION PRIMARY KEY, order_id DOUBLE PRECISION, status TEXT, captured_amount DOUBLE PRECISION)",
  "CREATE TABLE returns (return_id DOUBLE PRECISION PRIMARY KEY, item_id DOUBLE PRECISION, reason TEXT)",
  "CREATE TABLE tax_jurisdictions (jurisdiction_id DOUBLE PRECISION PRIMARY KEY, name TEXT)",
  "CREATE TABLE tax_rates (tax_rate_id DOUBLE PRECISION PRIMARY KEY, jurisdiction_id DOUBLE PRECISION)",
  "CREATE TABLE order_taxes (order_tax_id DOUBLE PRECISION PRIMARY KEY, order_id DOUBLE PRECISION, item_id DOUBLE PRECISION, tax_rate_id DOUBLE PRECISION, tax_amount DOUBLE PRECISION)",
  "CREATE TABLE non_unique_dim (dim_id DOUBLE PRECISION, label TEXT)",
];

const BENCH_STATS: Readonly<Record<string, number>> = {
  regions: 5,
  customers: 15_000,
  products: 2_000,
  orders: 100_000,
  order_items: 300_000,
  payments: 100_000,
  returns: 25_000,
  tax_jurisdictions: 24,
  tax_rates: 50,
  order_taxes: 300_000,
  non_unique_dim: 1_000,
};

const Q4_SQL =
  "SELECT c.customer_id, c.segment, SUM(p.captured_amount) AS revenue FROM customers c JOIN orders o ON o.customer_id = c.customer_id JOIN payments p ON p.order_id = o.order_id WHERE p.status = 'captured' GROUP BY c.customer_id, c.segment ORDER BY revenue DESC, c.customer_id LIMIT 20";

const Q6_SQL =
  "WITH returned_orders AS (SELECT DISTINCT i.order_id AS order_id FROM order_items i JOIN returns r ON r.item_id = i.item_id) SELECT o.customer_id, COUNT(*) AS orders FROM orders o WHERE o.order_id NOT IN (SELECT order_id FROM returned_orders) GROUP BY o.customer_id HAVING COUNT(*) >= 2";

const Q8_SQL =
  "WITH cohorts AS (SELECT customer_id AS customer_id, DATE_TRUNC('month', joined_at) AS cohort_month FROM customers), returned_orders AS (SELECT DISTINCT i.order_id AS order_id FROM order_items i JOIN returns r ON r.item_id = i.item_id), captured AS (SELECT k.cohort_month AS cohort_month, o.customer_id AS customer_id, SUM(p.captured_amount) AS revenue, COUNT(*) AS orders FROM payments p JOIN orders o ON o.order_id = p.order_id JOIN cohorts k ON k.customer_id = o.customer_id WHERE p.status = 'captured' GROUP BY k.cohort_month, o.customer_id) SELECT cohort_month, COUNT(*) AS customers, SUM(revenue) AS revenue FROM captured GROUP BY cohort_month ORDER BY cohort_month";

const Q9_SQL =
  "WITH per_customer AS (SELECT r.name AS region, c.segment AS segment, c.customer_id AS customer_id, SUM(p.captured_amount) AS revenue FROM regions r JOIN customers c ON c.region_id = r.region_id JOIN orders o ON o.customer_id = c.customer_id JOIN payments p ON p.order_id = o.order_id WHERE p.status = 'captured' GROUP BY r.name, c.segment, c.customer_id) SELECT region, segment, COUNT(*) AS customers, SUM(revenue) AS revenue FROM per_customer GROUP BY region, segment ORDER BY region, segment";

describe("S3 planner rewrites: benchmark plan shapes & guards", () => {
  it("pushes 1-key GROUP BY customer_id below customers in q4", () => {
    const env = planCatalog(BENCH_DDL, BENCH_STATS);
    const root = env.lowerQuery(Q4_SQL);
    const aggs = collectNodes(root, "aggregate");
    expect(aggs).toHaveLength(1);
    const agg = must(aggs[0], "q4 aggregate");
    expect(agg.groupBy).toHaveLength(1);
    expectKeptSum(agg);
    // `customers` must sit ABOVE the aggregate (not inside `agg.input`).
    expect(containsScanTable(agg.input, env.catalog, "customers")).toBe(false);
    expect(containsScanTable(agg.input, env.catalog, "orders")).toBe(true);
    expect(containsScanTable(agg.input, env.catalog, "payments")).toBe(true);
    expect(containsScanTable(root, env.catalog, "customers")).toBe(true);
  });

  it("eliminates redundant DISTINCT aggregate beneath mark join in q6", () => {
    const env = planCatalog(BENCH_DDL, BENCH_STATS);
    const root = env.lowerQuery(Q6_SQL);
    const markJoins = collectNodes(root, "join").filter((j) => j.kind === "mark");
    expect(markJoins).toHaveLength(1);
    const mark = must(markJoins[0], "q6 mark join");
    // No `aggregate` or `distinct` remains on the mark join's build (right) side!
    expect(collectNodes(mark.right, "aggregate")).toHaveLength(0);
    expect(collectNodes(mark.right, "distinct")).toHaveLength(0);
    expect(containsScanTable(mark.right, env.catalog, "order_items")).toBe(true);
    expect(containsScanTable(mark.right, env.catalog, "returns")).toBe(true);
  });

  it("prunes dead COUNT(*) and pushes 1-key GROUP BY below cohorts in q8", () => {
    const env = planCatalog(BENCH_DDL, BENCH_STATS);
    const root = env.lowerQuery(Q8_SQL);
    const aggs = collectNodes(root, "aggregate");
    // Outer cohort aggregate + pushed inner customer aggregate.
    expect(aggs).toHaveLength(2);
    const innerAgg = findInnermostAggregate(root);
    // Pushed below `customers` (cohorts) with 1 group key (`o.customer_id`) and dead `count_star` pruned!
    expect(containsScanTable(innerAgg.input, env.catalog, "customers")).toBe(false);
    expect(containsScanTable(innerAgg.input, env.catalog, "orders")).toBe(true);
    expect(containsScanTable(innerAgg.input, env.catalog, "payments")).toBe(true);
    expect(innerAgg.groupBy).toHaveLength(1);
    expectKeptSum(innerAgg);
  });

  it("iteratively pushes 1-key GROUP BY below BOTH regions and customers in q9 via FD propagation", () => {
    const env = planCatalog(BENCH_DDL, BENCH_STATS);
    const root = env.lowerQuery(Q9_SQL);
    const aggs = collectNodes(root, "aggregate");
    expect(aggs).toHaveLength(2);
    const innerAgg = findInnermostAggregate(root);
    expect(containsScanTable(innerAgg.input, env.catalog, "regions")).toBe(false);
    expect(containsScanTable(innerAgg.input, env.catalog, "customers")).toBe(false);
    expect(containsScanTable(innerAgg.input, env.catalog, "orders")).toBe(true);
    expect(containsScanTable(innerAgg.input, env.catalog, "payments")).toBe(true);
    expect(innerAgg.groupBy).toHaveLength(1);
    expectKeptSum(innerAgg);
  });

  it("leaves q5, q7, q10, q11 untouched and enforces every soundness guard", () => {
    const env = planCatalog(BENCH_DDL, BENCH_STATS);

    // q5: GROUP BY p.category (not a unique key / does not determine product_id)
    const q5 = env.lowerQuery(
      "SELECT p.category, SUM(i.quantity * i.unit_price * (1 - i.discount_pct)) AS net_revenue FROM order_items i JOIN products p ON p.product_id = i.product_id GROUP BY p.category ORDER BY net_revenue DESC",
    );
    expect(containsScanTable(findInnermostAggregate(q5).input, env.catalog, "products")).toBe(true);

    // q7: SUM(i.quantity * i.unit_price) has arithmetic mul (guarded against overflow on unmatched rows)
    const q7 = env.lowerQuery(
      "WITH product_revenue AS (SELECT p.category AS category, i.product_id AS product_id, SUM(i.quantity * i.unit_price) AS revenue FROM order_items i JOIN products p ON p.product_id = i.product_id GROUP BY p.category, i.product_id) SELECT * FROM product_revenue",
    );
    expect(containsScanTable(findInnermostAggregate(q7).input, env.catalog, "products")).toBe(true);

    // q10: LEFT JOIN (SELECT DISTINCT item_id FROM returns) MUST keep its DISTINCT aggregate!
    const q10 = env.lowerQuery(
      "SELECT p.category, COUNT(*) AS items, COUNT(r.item_id) AS returns FROM products p JOIN order_items i ON i.product_id = p.product_id LEFT JOIN (SELECT DISTINCT item_id AS item_id FROM returns) r ON r.item_id = i.item_id GROUP BY p.category",
    );
    const leftJoin = must(
      collectNodes(q10, "join").find((j) => j.kind === "left"),
      "q10 left join",
    );
    expect(collectNodes(leftJoin.right, "aggregate")).toHaveLength(1);

    // q11: GROUP BY j.name (not unique / does not determine tax_rate_id)
    const q11 = env.lowerQuery(
      "SELECT j.name, SUM(t.tax_amount) AS tax_collected FROM order_taxes t JOIN tax_rates r ON r.tax_rate_id = t.tax_rate_id JOIN tax_jurisdictions j ON j.jurisdiction_id = r.jurisdiction_id GROUP BY j.name",
    );
    expect(
      containsScanTable(findInnermostAggregate(q11).input, env.catalog, "tax_jurisdictions"),
    ).toBe(true);

    // Non-unique RHS MUST NOT push down!
    const nonUnique = env.lowerQuery(
      "SELECT d.dim_id, d.label, SUM(o.total) AS s FROM orders o JOIN non_unique_dim d ON d.dim_id = o.customer_id GROUP BY d.dim_id, d.label",
    );
    expect(
      containsScanTable(findInnermostAggregate(nonUnique).input, env.catalog, "non_unique_dim"),
    ).toBe(true);

    // Non-FD grouped RHS column MUST NOT push down!
    const nonFd = env.lowerQuery(
      "SELECT c.segment, SUM(o.total) AS s FROM orders o JOIN customers c ON c.customer_id = o.customer_id GROUP BY c.segment",
    );
    expect(containsScanTable(findInnermostAggregate(nonFd).input, env.catalog, "customers")).toBe(
      true,
    );

    // Filtered unique RHS MUST NOT push down (cost guard)!
    const filteredRhs = env.lowerQuery(
      "SELECT c.customer_id, c.segment, SUM(o.total) AS s FROM orders o JOIN customers c ON c.customer_id = o.customer_id WHERE c.segment = 'vip' GROUP BY c.customer_id, c.segment",
    );
    expect(
      containsScanTable(findInnermostAggregate(filteredRhs).input, env.catalog, "customers"),
    ).toBe(true);

    // Throwing expression (`1.0 / o.total`) MUST NOT push down!
    const throwingExpr = env.lowerQuery(
      "SELECT c.customer_id, c.segment, SUM(1.0 / o.total) AS s FROM orders o JOIN customers c ON c.customer_id = o.customer_id GROUP BY c.customer_id, c.segment",
    );
    expect(
      containsScanTable(findInnermostAggregate(throwingExpr).input, env.catalog, "customers"),
    ).toBe(true);

    // Integer SUM (`SUM(int)`) MUST NOT push down (can overflow 22003 on unmatched rows)!
    const intEnv = planCatalog([
      "CREATE TABLE dim_i (id INT PRIMARY KEY, label TEXT)",
      "CREATE TABLE fact_i (fid INT PRIMARY KEY, did INT, v INT)",
    ]);
    const intSum = intEnv.lowerQuery(
      "SELECT d.id, d.label, SUM(f.v) AS s FROM fact_i f JOIN dim_i d ON d.id = f.did GROUP BY d.id, d.label",
    );
    expect(containsScanTable(findInnermostAggregate(intSum).input, intEnv.catalog, "dim_i")).toBe(
      true,
    );
  });

  it("handles direct IR distinct unwrapping under semi/anti/mark and preserves residual/star shapes", () => {
    const env = planCatalog([
      "CREATE TABLE a (id INT PRIMARY KEY, k INT)",
      "CREATE TABLE b (id INT PRIMARY KEY, k INT, extra INT)",
    ]);
    const aTable = must(env.catalog.tableByName("a"), "table a");
    const bTable = must(env.catalog.tableByName("b"), "table b");
    const scanA: Rel = {
      op: "scan",
      id: 1,
      tableId: aTable.id,
      columns: [must(aTable.columns[0]).id, must(aTable.columns[1]).id],
      filter: null,
      runtimeFilters: [],
      emitLocator: false,
      output: [
        { name: "id", type: { kind: "int32", bits: 32 }, nullable: false },
        { name: "k", type: { kind: "int32", bits: 32 }, nullable: true },
      ],
    };
    const scanB: Rel = {
      op: "scan",
      id: 2,
      tableId: bTable.id,
      columns: [must(bTable.columns[1]).id, must(bTable.columns[2]).id],
      filter: null,
      runtimeFilters: [],
      emitLocator: false,
      output: [
        { name: "k", type: { kind: "int32", bits: 32 }, nullable: true },
        { name: "extra", type: { kind: "int32", bits: 32 }, nullable: true },
      ],
    };
    const distinctB: Rel = {
      op: "distinct",
      id: 3,
      input: scanB,
      output: scanB.output,
    };

    let next = 100;
    for (const kind of ["semi", "anti", "mark"] as const) {
      const join: Rel = {
        op: "join",
        id: 4,
        kind,
        algorithm: "hash",
        left: scanA,
        right: distinctB,
        leftKeys: [column(1, { kind: "int32", bits: 32 })],
        rightKeys: [column(0, { kind: "int32", bits: 32 })],
        nullSafe: [false],
        ...(kind === "mark" ? { correlated: 0, filter: null } : {}),
        residual: null,
        publishes: [],
        output:
          kind === "mark"
            ? [...scanA.output, { name: "m", type: { kind: "bool" }, nullable: true }]
            : scanA.output,
      };
      const opt = optimizePlannerRewrites(join, env.catalog, () => next++, new Set());
      expect(opt.op).toBe("join");
      if (opt.op === "join") {
        expect(collectNodes(opt.right, "distinct")).toHaveLength(0);
        // Column trim project narrows `scanB` (2 cols) to only the referenced key column (1 col).
        expect(opt.right.output).toHaveLength(1);
      }
    }

    // With non-null residual, `distinct` MUST NOT be unwrapped.
    const semiWithResidual: Rel = {
      op: "join",
      id: 5,
      kind: "semi",
      algorithm: "hash",
      left: scanA,
      right: distinctB,
      leftKeys: [column(1, { kind: "int32", bits: 32 })],
      rightKeys: [column(0, { kind: "int32", bits: 32 })],
      nullSafe: [false],
      residual: {
        op: "compare",
        cmp: ">",
        left: column(0, { kind: "int32", bits: 32 }),
        right: column(3, { kind: "int32", bits: 32 }),
        collation: null,
        type: { kind: "bool" },
      },
      publishes: [],
      output: scanA.output,
    };
    const untouched = optimizePlannerRewrites(
      semiWithResidual,
      env.catalog,
      () => next++,
      new Set(),
    );
    expect(untouched).toBe(semiWithResidual);
  });
});

describe("S3 planner rewrites: edge-case correctness against PGlite", () => {
  it("matches PGlite on NULL/unmatched FKs, throwing unmatched exprs, empty inputs, duplicates+NULLs NOT IN, composite PKs, and scalar dead aggregates", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    const ddls = [
      "CREATE TABLE s3_regions (region_id INT PRIMARY KEY, name TEXT)",
      "CREATE TABLE s3_customers (customer_id INT PRIMARY KEY, region_id INT, segment TEXT, joined_at TIMESTAMP)",
      "CREATE TABLE s3_orders (order_id INT PRIMARY KEY, customer_id INT, denom INT, total DOUBLE PRECISION)",
      "CREATE TABLE s3_payments (payment_id INT PRIMARY KEY, order_id INT, status TEXT, captured_amount DOUBLE PRECISION)",
      "CREATE TABLE s3_dup_dim (dim_id INT, label TEXT)",
      "CREATE TABLE s3_ret_items (id INT PRIMARY KEY, order_id INT)",
      "CREATE TABLE s3_empty_l (id INT PRIMARY KEY, did INT, v DOUBLE PRECISION)",
      "CREATE TABLE s3_empty_r (did INT PRIMARY KEY, label TEXT)",
      "CREATE TABLE s3_comp_dim (a INT, b INT, label TEXT, PRIMARY KEY (a, b))",
      "CREATE TABLE s3_comp_fact (fid INT PRIMARY KEY, a INT, b INT, v DOUBLE PRECISION)",
    ];
    try {
      for (const ddl of ddls) {
        await pg.exec(`DROP TABLE IF EXISTS ${tableNameOfDdl(ddl)}; ${ddl};`);
        await db.execute(ddl);
      }

      const inserts = [
        `INSERT INTO s3_regions VALUES (1, 'North'), (2, 'South')`,
        // Customer 3 points to missing region 99; customer 4 has no orders.
        `INSERT INTO s3_customers VALUES
          (1, 1, 'vip', TIMESTAMP '2025-01-15 00:00:00'),
          (2, 2, 'std', TIMESTAMP '2025-02-10 00:00:00'),
          (3, 99, 'vip', TIMESTAMP '2025-01-20 00:00:00'),
          (4, 1, 'std', TIMESTAMP '2025-03-01 00:00:00')`,
        // Order 104 has NULL customer_id and denom=0 (would throw 1/denom if pushed!);
        // Order 105 has unmatched customer_id=999 and denom=0!
        `INSERT INTO s3_orders VALUES
          (101, 1, 2, 10.5),
          (102, 1, 4, 20.25),
          (103, 2, 5, 15.0),
          (104, NULL, 0, 99.5),
          (105, 999, 0, 88.25),
          (106, 3, 2, 12.0)`,
        `INSERT INTO s3_payments VALUES
          (1, 101, 'captured', 10.5),
          (2, 102, 'captured', 20.25),
          (3, 102, 'failed', 5.0),
          (4, 103, 'captured', 15.0),
          (5, 104, 'captured', 99.5),
          (6, 105, 'captured', 88.25),
          (7, 106, 'captured', 12.0)`,
        // Duplicate rows on dim_id = 1: MUST NOT push down!
        `INSERT INTO s3_dup_dim VALUES (1, 'x'), (1, 'x'), (1, 'y'), (2, 'z')`,
        // Duplicate order_ids AND a NULL order_id for NOT IN / IN!
        `INSERT INTO s3_ret_items VALUES (1, 101), (2, 101), (3, 103)`,
        `INSERT INTO s3_comp_dim VALUES (1, 1, 'p11'), (1, 2, 'p12'), (2, 1, 'p21')`,
        `INSERT INTO s3_comp_fact VALUES (1, 1, 1, 4.5), (2, 1, 1, 5.5), (3, 1, 2, 3.0), (4, 1, NULL, 9.0), (5, 9, 9, 7.0)`,
      ];
      for (const ins of inserts) {
        await pg.exec(ins);
        await db.execute(ins);
      }

      const queries = [
        // q4 shape with NULL + unmatched FKs
        "SELECT c.customer_id, c.segment, SUM(p.captured_amount) AS rev FROM s3_customers c JOIN s3_orders o ON o.customer_id = c.customer_id JOIN s3_payments p ON p.order_id = o.order_id WHERE p.status = 'captured' GROUP BY c.customer_id, c.segment ORDER BY c.customer_id",
        // q8 shape: dead COUNT(*) + cohorts DATE_TRUNC
        "WITH cohorts AS (SELECT customer_id, DATE_TRUNC('month', joined_at) AS cohort_month FROM s3_customers), captured AS (SELECT k.cohort_month, o.customer_id, SUM(p.captured_amount) AS rev, COUNT(*) AS orders FROM s3_payments p JOIN s3_orders o ON o.order_id = p.order_id JOIN cohorts k ON k.customer_id = o.customer_id WHERE p.status = 'captured' GROUP BY k.cohort_month, o.customer_id) SELECT cohort_month, COUNT(*) AS customers, SUM(rev) AS revenue FROM captured GROUP BY cohort_month ORDER BY cohort_month",
        // q9 shape: multi-level FD pushdown past regions AND customers (customer 3 has unmatched region 99!)
        "WITH per_customer AS (SELECT r.name AS region, c.segment, c.customer_id, SUM(p.captured_amount) AS rev FROM s3_regions r JOIN s3_customers c ON c.region_id = r.region_id JOIN s3_orders o ON o.customer_id = c.customer_id JOIN s3_payments p ON p.order_id = o.order_id WHERE p.status = 'captured' GROUP BY r.name, c.segment, c.customer_id) SELECT region, segment, COUNT(*) AS customers, SUM(rev) AS revenue FROM per_customer GROUP BY region, segment ORDER BY region, segment",
        // Throwing expression on unmatched/NULL rows (o.denom = 0 for orders 104, 105): MUST NOT throw!
        "SELECT c.customer_id, c.segment, SUM(100.0 / o.denom) AS s FROM s3_orders o JOIN s3_customers c ON c.customer_id = o.customer_id GROUP BY c.customer_id, c.segment ORDER BY c.customer_id",
        // Non-unique RHS with exact duplicate rows (1, 'x') twice -> SUM must reflect multiplicity 2!
        "SELECT d.dim_id, d.label, SUM(o.total) AS s, COUNT(*) AS n FROM s3_orders o JOIN s3_dup_dim d ON d.dim_id = o.customer_id GROUP BY d.dim_id, d.label ORDER BY d.dim_id, d.label",
        // Non-FD grouped RHS column
        "SELECT c.segment, SUM(o.total) AS s, COUNT(*) AS n FROM s3_orders o JOIN s3_customers c ON c.customer_id = o.customer_id GROUP BY c.segment ORDER BY c.segment",
        // Filtered unique RHS
        "SELECT c.customer_id, c.segment, SUM(o.total) AS s FROM s3_orders o JOIN s3_customers c ON c.customer_id = o.customer_id WHERE c.segment = 'vip' GROUP BY c.customer_id, c.segment ORDER BY c.customer_id",
        // Composite PK pushdown (with NULL and unmatched composite keys)
        "SELECT d.a, d.b, d.label, SUM(f.v) AS s, COUNT(*) AS n FROM s3_comp_fact f JOIN s3_comp_dim d ON d.a = f.a AND d.b = f.b GROUP BY d.a, d.b, d.label ORDER BY d.a, d.b",
        // Empty L and empty R
        "SELECT d.did, d.label, SUM(f.v) AS s FROM s3_empty_l f JOIN s3_empty_r d ON d.did = f.did GROUP BY d.did, d.label",
        "SELECT d.did, d.label, SUM(o.total) AS s FROM s3_orders o JOIN s3_empty_r d ON d.did = o.customer_id GROUP BY d.did, d.label",
        // Ungrouped scalar dead aggregate on empty table MUST preserve 1-row semantics!
        "WITH sc AS (SELECT COUNT(*) AS n, SUM(v) AS s FROM s3_empty_l) SELECT n FROM sc",
        "WITH sc AS (SELECT COUNT(*) AS n, SUM(v) AS s FROM s3_empty_l) SELECT 42 AS k FROM sc",
        // NOT IN with duplicates on RHS (no NULLs yet)
        "WITH ret AS (SELECT DISTINCT order_id FROM s3_ret_items) SELECT order_id FROM s3_orders WHERE order_id NOT IN (SELECT order_id FROM ret) ORDER BY order_id",
        // IN with duplicates on RHS
        "WITH ret AS (SELECT DISTINCT order_id FROM s3_ret_items) SELECT order_id FROM s3_orders WHERE order_id IN (SELECT order_id FROM ret) ORDER BY order_id",
      ];

      for (const sql of queries) {
        const expected = await queryPg(sql);
        const actual = normalizeRows((await db.query(sql)).rows());
        expect(actual, sql).toEqual(expected);
      }

      // Now add duplicate NULLs to s3_ret_items and test NOT IN + IN with duplicates AND NULLs!
      await pg.exec("INSERT INTO s3_ret_items VALUES (4, NULL), (5, NULL)");
      await db.execute("INSERT INTO s3_ret_items VALUES (4, NULL), (5, NULL)");
      for (const sql of [
        "WITH ret AS (SELECT DISTINCT order_id FROM s3_ret_items) SELECT order_id FROM s3_orders WHERE order_id NOT IN (SELECT order_id FROM ret) ORDER BY order_id",
        "WITH ret AS (SELECT DISTINCT order_id FROM s3_ret_items) SELECT order_id FROM s3_orders WHERE order_id IN (SELECT order_id FROM ret) ORDER BY order_id",
      ]) {
        const expected = await queryPg(sql);
        const actual = normalizeRows((await db.query(sql)).rows());
        expect(actual, sql).toEqual(expected);
      }
    } finally {
      await db.close();
      for (const ddl of ddls) {
        await pg.exec(`DROP TABLE IF EXISTS ${tableNameOfDdl(ddl)};`);
      }
    }
  });

  it("refuses computed-expression FD pushdown when a dependency lacks canonical equality (±0.0, 1.0/1.00, 1d/24h)", async () => {
    const ddls = [
      "CREATE TABLE s3_nc_fact (id INT PRIMARY KEY, x DOUBLE PRECISION, n NUMERIC, iv INTERVAL, v DOUBLE PRECISION)",
      "CREATE TABLE s3_nc_dim_text (k TEXT PRIMARY KEY, label TEXT)",
      "CREATE TABLE s3_nc_dim_int (k INT PRIMARY KEY, label TEXT)",
    ];
    const env = planCatalog(ddls, {
      s3_nc_fact: 10_000,
      s3_nc_dim_text: 10,
      s3_nc_dim_int: 10,
    });
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      for (const ddl of ddls) {
        await pg.exec(`DROP TABLE IF EXISTS ${tableNameOfDdl(ddl)}; ${ddl};`);
        await db.execute(ddl);
      }
      const inserts = [
        "INSERT INTO s3_nc_fact VALUES (1, 0.0, 1.0, INTERVAL '1 day', 10.0), (2, -0.0, 1.00, INTERVAL '24 hours', 20.0)",
        "INSERT INTO s3_nc_dim_text VALUES ('0', 'pos-zero'), ('-0', 'neg-zero'), ('1.0', 'one-1'), ('1.00', 'one-2')",
        "INSERT INTO s3_nc_dim_int VALUES (1, 'day-one'), (0, 'day-zero')",
      ];
      for (const sql of inserts) {
        await pg.exec(sql);
        await db.execute(sql);
      }

      const floatSql =
        "SELECT s.x, SUM(s.v) AS total FROM (SELECT x, CAST(x AS TEXT) AS k, v FROM s3_nc_fact) s JOIN s3_nc_dim_text d ON d.k = s.k GROUP BY s.x";
      const decSql =
        "SELECT s.n, SUM(s.v) AS total FROM (SELECT n, CAST(n AS TEXT) AS k, v FROM s3_nc_fact) s JOIN s3_nc_dim_text d ON d.k = s.k GROUP BY s.n";
      const ivSql =
        "SELECT s.iv, SUM(s.v) AS total FROM (SELECT iv, CAST(EXTRACT(DAY FROM iv) AS INT) AS k, v FROM s3_nc_fact) s JOIN s3_nc_dim_int d ON d.k = s.k GROUP BY s.iv";

      for (const [sql, dimName] of [
        [floatSql, "s3_nc_dim_text"],
        [decSql, "s3_nc_dim_text"],
        [ivSql, "s3_nc_dim_int"],
      ] as const) {
        const plan = env.lowerQuery(sql);
        expect(
          containsScanTable(findInnermostAggregate(plan).input, env.catalog, dimName),
          sql,
        ).toBe(true);
        const expected = await queryPg(sql);
        const actual = normalizeRows((await db.query(sql)).rows());
        expect(actual, sql).toEqual(expected);
      }
    } finally {
      await db.close();
      for (const ddl of ddls) {
        await pg.exec(`DROP TABLE IF EXISTS ${tableNameOfDdl(ddl)};`);
      }
    }
  });
});

describe("S3 planner rewrites: seeded fast-check differential against PGlite", () => {
  for (const seed of seedsFor("next-lower-s3-planner-rewrites", [0x5301, 0x5302])) {
    it(`matches PGlite across all rewrites, guards, NULLs, duplicates, and empty tables seed=${String(seed)}`, async () => {
      const reach = createReach("S3 planner rewrites", PLANNER_REWRITES_REACH);
      let seq = 0;

      const customerArb = fc.record({
        regionId: fc.integer({ min: 1, max: 4 }), // region 4 is unmatched!
        segment: fc.constantFrom("starter", "growth", "enterprise"),
        month: fc.integer({ min: 1, max: 4 }),
      });

      const orderArb = fc.record({
        customerId: fc.oneof(
          fc.constant(null),
          fc.integer({ min: 1, max: 7 }), // > customerCount is unmatched!
        ),
        denom: fc.oneof(fc.constant(0), fc.integer({ min: 1, max: 5 })),
        // Dyadic floats (multiples of 0.25) are bit-exact in binary64 across any sum order.
        totalQ: fc.integer({ min: 0, max: 40 }),
        status: fc.constantFrom("captured", "failed"),
        hasNullAmount: fc.boolean(),
        negZero: fc.boolean(),
      });

      await fc.assert(
        fc.asyncProperty(
          fc.array(customerArb, { minLength: 2, maxLength: 5 }),
          fc.array(orderArb, { minLength: 3, maxLength: 14 }),
          fc.boolean(),
          fc.boolean(),
          fc.boolean(),
          async (customers, orders, includeNullReturn, emptyMode, overflowing) => {
            reach.beginHistory();
            const tag = `s3p_${String(seed)}_${String(++seq)}`;
            const ddls = [
              `CREATE TABLE ${tag}_reg (region_id INT PRIMARY KEY, name TEXT)`,
              `CREATE TABLE ${tag}_cust (customer_id INT PRIMARY KEY, region_id INT, segment TEXT, joined_at TIMESTAMP)`,
              `CREATE TABLE ${tag}_ord (order_id INT PRIMARY KEY, customer_id INT, denom INT, total DOUBLE PRECISION, sign_zero DOUBLE PRECISION)`,
              `CREATE TABLE ${tag}_pay (payment_id INT PRIMARY KEY, order_id INT, status TEXT, captured_amount DOUBLE PRECISION)`,
              `CREATE TABLE ${tag}_dup (dim_id INT, label TEXT)`,
              `CREATE TABLE ${tag}_ret (id INT PRIMARY KEY, order_id INT)`,
              `CREATE TABLE ${tag}_nc (k TEXT PRIMARY KEY, tag TEXT)`,
            ];
            const stats: Record<string, number> = {
              [`${tag}_reg`]: 3,
              [`${tag}_cust`]: 50,
              [`${tag}_ord`]: 5_000,
              [`${tag}_pay`]: 5_000,
              [`${tag}_dup`]: 50,
              [`${tag}_ret`]: 500,
              [`${tag}_nc`]: 10,
            };
            const env = planCatalog(ddls, stats);
            const db = await MinnowDatabase.open({
              backend: new MemoryBackend(),
              durability: "relaxed",
            });
            try {
              for (const ddl of ddls) {
                await pg.exec(`DROP TABLE IF EXISTS ${tableNameOfDdl(ddl)}; ${ddl};`);
                await db.execute(ddl);
              }

              const execBoth = async (sql: string): Promise<void> => {
                await pg.exec(sql);
                await db.execute(sql);
              };

              await execBoth(`INSERT INTO ${tag}_reg VALUES (1, 'NA'), (2, 'EU'), (3, 'APAC')`);

              if (!emptyMode) {
                const custVals = customers
                  .map(
                    (c, i) =>
                      `(${String(i + 1)}, ${String(c.regionId)}, '${c.segment}', TIMESTAMP '2025-0${String(c.month)}-10 00:00:00')`,
                  )
                  .join(", ");
                await execBoth(`INSERT INTO ${tag}_cust VALUES ${custVals}`);
              }

              // Ensure live NULL FK, unmatched FK with denom=0, and non-zero matched orders.
              const effectiveOrders = orders.map((o, i) => {
                if (i === 0)
                  return { ...o, customerId: null, denom: 0, status: "captured" as const };
                if (i === 1)
                  return {
                    ...o,
                    customerId: customers.length + 10,
                    denom: 0,
                    status: "captured" as const,
                  };
                return {
                  ...o,
                  denom:
                    o.customerId !== null && o.customerId <= customers.length
                      ? Math.max(1, o.denom)
                      : o.denom,
                };
              });

              // A customer of no row, whose captured amounts have no float total.
              if (overflowing) {
                const [like] = effectiveOrders;
                const lost = { ...must(like), customerId: customers.length + 20, denom: 1 };
                effectiveOrders.push(lost, lost);
              }

              const ordVals = effectiveOrders
                .map(
                  (o, i) =>
                    `(${String(i + 1)}, ${o.customerId === null ? "NULL" : String(o.customerId)}, ${String(o.denom)}, ${String(o.totalQ * 0.25)}, ${o.negZero || i === 0 ? (i === 0 ? "0.0" : "-0.0") : "0.0"})`,
                )
                .join(", ");
              await execBoth(`INSERT INTO ${tag}_ord VALUES ${ordVals}`);

              const isLost = ({ customerId }: { customerId: number | null }) =>
                customerId === customers.length + 20;
              const payVals = effectiveOrders
                .map(
                  (o, i) =>
                    `(${String(i + 1)}, ${String(i + 1)}, '${o.status}', ${isLost(o) ? "1e308" : o.hasNullAmount ? "NULL" : String(o.totalQ * 0.25)})`,
                )
                .join(", ");
              await execBoth(`INSERT INTO ${tag}_pay VALUES ${payVals}`);

              // Duplicate non-unique dimension rows (duplicate key 1 with identical label 'dup'!).
              await execBoth(
                `INSERT INTO ${tag}_dup VALUES (1, 'dup'), (1, 'dup'), (1, 'alt'), (2, 'only')`,
              );

              // Return items with duplicate order_ids and optionally NULLs.
              const retRows = [
                `(1, 1)`,
                `(2, 1)`,
                `(3, 2)`,
                ...(includeNullReturn ? [`(4, NULL)`, `(5, NULL)`] : []),
              ];
              await execBoth(`INSERT INTO ${tag}_ret VALUES ${retRows.join(", ")}`);
              await execBoth(`INSERT INTO ${tag}_nc VALUES ('0', 'p'), ('-0', 'n')`);

              const assertSame = async (sql: string): Promise<void> => {
                const expected = await queryPg(sql);
                const actual = normalizeRows((await db.query(sql)).rows());
                expect(actual, sql).toEqual(expected);
              };

              // 1. Single-level aggregate pushdown (q4 shape) + NULL/unmatched FKs
              const q4 = `SELECT c.customer_id, c.segment, SUM(p.captured_amount) AS rev, COUNT(*) AS cnt, MIN(p.captured_amount) AS mn, MAX(p.captured_amount) AS mx FROM ${tag}_cust c JOIN ${tag}_ord o ON o.customer_id = c.customer_id JOIN ${tag}_pay p ON p.order_id = o.order_id WHERE p.status = 'captured' GROUP BY c.customer_id, c.segment ORDER BY c.customer_id`;
              const q4Plan = env.lowerQuery(q4);
              const q4Agg = findInnermostAggregate(q4Plan);
              expect(containsScanTable(q4Agg.input, env.catalog, `${tag}_cust`)).toBe(false);
              expect(q4Agg.groupBy).toHaveLength(1);
              await assertSame(q4);
              reach.reach("single-level aggregate pushdown");
              reach.reach("null and unmatched FK preserved");
              if (overflowing && !emptyMode) reach.reach("float total overflows without a partner");
              if (emptyMode) reach.reach("empty left or right");

              // 2. Dead aggregate pruning + pushdown (q8 shape)
              const q8 = `WITH cohorts AS (SELECT customer_id, DATE_TRUNC('month', joined_at) AS cm FROM ${tag}_cust), cap AS (SELECT k.cm, o.customer_id, SUM(p.captured_amount) AS rev, COUNT(*) AS dead_cnt FROM ${tag}_pay p JOIN ${tag}_ord o ON o.order_id = p.order_id JOIN cohorts k ON k.customer_id = o.customer_id WHERE p.status = 'captured' GROUP BY k.cm, o.customer_id) SELECT cm, COUNT(*) AS customers, SUM(rev) AS revenue FROM cap GROUP BY cm ORDER BY cm`;
              const q8Plan = env.lowerQuery(q8);
              const q8InnerAgg = findInnermostAggregate(q8Plan);
              expect(containsScanTable(q8InnerAgg.input, env.catalog, `${tag}_cust`)).toBe(false);
              expectKeptSum(q8InnerAgg);
              await assertSame(q8);
              reach.reach("dead aggregate pruned");

              // 3. Multi-level FD aggregate pushdown (q9 shape)
              const q9 = `WITH pc AS (SELECT r.name AS region, c.segment, c.customer_id, SUM(p.captured_amount) AS rev FROM ${tag}_reg r JOIN ${tag}_cust c ON c.region_id = r.region_id JOIN ${tag}_ord o ON o.customer_id = c.customer_id JOIN ${tag}_pay p ON p.order_id = o.order_id WHERE p.status = 'captured' GROUP BY r.name, c.segment, c.customer_id) SELECT region, segment, COUNT(*) AS customers, SUM(rev) AS revenue FROM pc GROUP BY region, segment ORDER BY region, segment`;
              const q9Plan = env.lowerQuery(q9);
              const q9InnerAgg = findInnermostAggregate(q9Plan);
              expect(containsScanTable(q9InnerAgg.input, env.catalog, `${tag}_reg`)).toBe(false);
              expect(containsScanTable(q9InnerAgg.input, env.catalog, `${tag}_cust`)).toBe(false);
              expect(q9InnerAgg.groupBy).toHaveLength(1);
              await assertSame(q9);
              reach.reach("multi-level FD aggregate pushdown");

              // 4. Semi/Anti/Mark DISTINCT elimination (q6 shape, duplicates + optional NULLs)
              const q6 = `WITH ret AS (SELECT DISTINCT order_id FROM ${tag}_ret) SELECT o.customer_id, COUNT(*) AS orders FROM ${tag}_ord o WHERE o.order_id NOT IN (SELECT order_id FROM ret) GROUP BY o.customer_id ORDER BY o.customer_id NULLS LAST`;
              const q6Plan = env.lowerQuery(q6);
              const markJoin = must(
                collectNodes(q6Plan, "join").find((j) => j.kind === "mark"),
                "q6 mark join",
              );
              expect(collectNodes(markJoin.right, "aggregate")).toHaveLength(0);
              expect(collectNodes(markJoin.right, "distinct")).toHaveLength(0);
              await assertSame(q6);
              reach.reach("semi/anti/mark distinct eliminated");
              if (includeNullReturn) reach.reach("not-in duplicates and nulls");

              // 5. Soundness guard: non-unique RHS MUST NOT push down (duplicates change SUM/COUNT!)
              const dupSql = `SELECT d.dim_id, d.label, SUM(o.total) AS s, COUNT(*) AS n FROM ${tag}_ord o JOIN ${tag}_dup d ON d.dim_id = o.customer_id GROUP BY d.dim_id, d.label ORDER BY d.dim_id, d.label`;
              expect(
                containsScanTable(
                  findInnermostAggregate(env.lowerQuery(dupSql)).input,
                  env.catalog,
                  `${tag}_dup`,
                ),
              ).toBe(true);
              await assertSame(dupSql);
              reach.reach("non-unique RHS guarded");

              // 6. Soundness guard: non-FD grouped RHS column MUST NOT push down
              const nonFdSql = `SELECT c.segment, SUM(o.total) AS s FROM ${tag}_ord o JOIN ${tag}_cust c ON c.customer_id = o.customer_id GROUP BY c.segment ORDER BY c.segment`;
              expect(
                containsScanTable(
                  findInnermostAggregate(env.lowerQuery(nonFdSql)).input,
                  env.catalog,
                  `${tag}_cust`,
                ),
              ).toBe(true);
              await assertSame(nonFdSql);
              reach.reach("non-FD grouped RHS guarded");

              // 7. Cost guard: filtered unique RHS MUST NOT push down
              const fltSql = `SELECT c.customer_id, c.segment, SUM(o.total) AS s FROM ${tag}_ord o JOIN ${tag}_cust c ON c.customer_id = o.customer_id WHERE c.segment = 'starter' GROUP BY c.customer_id, c.segment ORDER BY c.customer_id`;
              expect(
                containsScanTable(
                  findInnermostAggregate(env.lowerQuery(fltSql)).input,
                  env.catalog,
                  `${tag}_cust`,
                ),
              ).toBe(true);
              await assertSame(fltSql);
              reach.reach("filtered RHS guarded");

              // 8. Soundness guard: throwing expression (`16.0 / o.denom`) on live denom=0 unmatched rows
              const throwSql = `SELECT c.customer_id, c.segment, SUM(16.0 / o.denom) AS s FROM ${tag}_ord o JOIN ${tag}_cust c ON c.customer_id = o.customer_id GROUP BY c.customer_id, c.segment ORDER BY c.customer_id`;
              expect(
                containsScanTable(
                  findInnermostAggregate(env.lowerQuery(throwSql)).input,
                  env.catalog,
                  `${tag}_cust`,
                ),
              ).toBe(true);
              await assertSame(throwSql);
              reach.reach("throwing unmatched expr guarded");

              // 9. Soundness guard: non-canonical computed FD (`DOUBLE PRECISION` ±0.0 -> TEXT)
              const ncSql = `SELECT s.x, SUM(s.v) AS s FROM (SELECT o.sign_zero AS x, CAST(o.sign_zero AS TEXT) AS k, o.total AS v FROM ${tag}_ord o) s JOIN ${tag}_nc d ON d.k = s.k GROUP BY s.x`;
              expect(
                containsScanTable(
                  findInnermostAggregate(env.lowerQuery(ncSql)).input,
                  env.catalog,
                  `${tag}_nc`,
                ),
              ).toBe(true);
              await assertSame(ncSql);
              reach.reach("non-canonical computed FD guarded");
            } finally {
              await db.close();
              for (const ddl of ddls) {
                await pg.exec(`DROP TABLE IF EXISTS ${tableNameOfDdl(ddl)};`);
              }
            }
          },
        ),
        { seed, numRuns: 10 },
      );

      reach.assertReached();
    }, 60_000);
  }
});
