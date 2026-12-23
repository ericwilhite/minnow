/**
 * Filter pushdown (lower/filter-pushdown.ts) against PostgreSQL: conditions over grouped, ranked,
 * combined and joined rows. PostgreSQL's rows are the authority; the plan only says which rewrites
 * the queries reached.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it } from "vitest";
import { createReach, FILTER_PUSHDOWN_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { Rel } from "../ir/ir.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterEach(async () => {
  await core.close();
});
afterAll(async () => {
  await pg.close();
});

async function both(sql: string): Promise<void> {
  await pg.exec(sql);
  await core.execute(sql);
}

/** Rows as text, in no particular order. */
const bag = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows
    .map((row) =>
      Object.values(row)
        .map((value) => (value === null ? "NULL" : String(value as number | string)))
        .join("|"),
    )
    .sort();

async function matches(sql: string, parameters: readonly number[] = []): Promise<number> {
  const result = await core.execute(sql, parameters);
  if (!("batches" in result)) throw new Error("Expected rows");
  const expected = (await pg.query<Record<string, unknown>>(sql, [...parameters])).rows;
  expect(bag(oracleRows(result)), sql).toEqual(bag(expected));
  return expected.length;
}

const inputs = (node: Rel): readonly Rel[] => {
  switch (node.op) {
    case "join":
      return [node.left, node.right];
    case "setOp":
      return node.inputs;
    case "apply":
      return [node.outer, node.inner];
    case "recursive":
      return [node.base, node.step];
    default:
      return "input" in node ? [node.input] : [];
  }
};

/** Whether a scan condition, a filter or index keys restrict the rows below `node`. */
function restricted(node: Rel): boolean {
  if (node.op === "indexRange" || node.op === "keyLookup" || node.op === "filter") return true;
  if (node.op === "scan") return node.filter !== null;
  return inputs(node).some(restricted);
}

const tableId = (name: string) => core.context().catalog.tableByName(name)?.id;

function plan(sql: string): readonly Rel[] {
  const lowered = core.lowerer.lower(sql, core.context());
  if (lowered.kind !== "query") throw new Error("Expected a query");
  const all: Rel[] = [];
  const visit = (node: Rel) => {
    all.push(node);
    inputs(node).forEach(visit);
  };
  visit(lowered.plan.root);
  return all;
}

const COLUMNS = "a INT, b TEXT, n NUMERIC, f DOUBLE PRECISION, v INT";
const small = fc.integer({ min: 0, max: 7 }).map(String);
/** Equal values with different texts, and NULLs, in every column a condition may move by. */
const cells = fc.tuple(
  fc.oneof({ weight: 9, arbitrary: small }, { weight: 1, arbitrary: fc.constant("NULL") }),
  fc.constantFrom("'x'", "'y'", "'z'", "''", "NULL"),
  fc.constantFrom("1", "1.0", "1.00", "2.5", "2.50", "'NaN'", "NULL"),
  fc.constantFrom("0", "'-0'", "1.5", "'NaN'", "NULL"),
  fc.integer({ min: 0, max: 5 }).map(String),
);

/** Rows of `table`; those whose `a` is above `most` keep it only in the other table. */
async function load(table: string, rows: number, seed: number, most: number): Promise<void> {
  await both(`CREATE TABLE ${table} (id INT PRIMARY KEY, ${COLUMNS})`);
  const values = fc.sample(cells, { seed, numRuns: rows }).map(([a, ...row], id) => {
    const key = a === "NULL" ? a : String(Number(a) % (most + 1));
    return `(${[String(id + 1), key, ...row].join(", ")})`;
  });
  await both(`INSERT INTO ${table} VALUES ${values.join(", ")}`);
}

const subset = <T>(items: readonly T[]) => fc.subarray([...items], { minLength: 1 });
const GROUPS = ["a", "b", "n", "f"] as const;

/** Derived tables with the columns a, b, n, f and x: every operator a condition may meet. */
const derived = fc.oneof(
  subset(GROUPS).map((by) => ({
    state: "window",
    sql: `SELECT a, b, n, f, row_number() OVER (PARTITION BY ${by.join(", ")} ORDER BY v, id) AS x FROM t`,
  })),
  fc.tuple(subset(GROUPS), subset(GROUPS)).map(([one, two]) => ({
    state: "two windows",
    sql: `SELECT a, b, n, f, rank() OVER (PARTITION BY ${one.join(", ")} ORDER BY v) + count(*) OVER (PARTITION BY ${two.join(", ")}) AS x FROM t`,
  })),
  subset(GROUPS).map((by) => ({
    state: "aggregate",
    sql: `SELECT ${GROUPS.map((c) => (by.includes(c) ? c : `min(${c}) AS ${c}`)).join(", ")}, count(*) AS x FROM t GROUP BY ${by.join(", ")}`,
  })),
  fc.constant({
    state: "ungrouped aggregate",
    sql: "SELECT max(a) AS a, max(b) AS b, max(n) AS n, max(f) AS f, count(*) AS x FROM t",
  }),
  fc.constantFrom("ROLLUP (a, b)", "CUBE (a, b)", "GROUPING SETS ((a), (b), ())").map((sets) => ({
    state: "grouping sets",
    sql: `SELECT a, b, max(n) AS n, max(f) AS f, count(*) AS x FROM t GROUP BY ${sets}`,
  })),
  fc.constant({ state: "distinct", sql: "SELECT DISTINCT a, b, n, f, v % 2 AS x FROM t" }),
  subset(["a", "b"]).map((by) => ({
    state: "distinct on",
    sql: `SELECT DISTINCT ON (${by.join(", ")}) a, b, n, f, v AS x FROM t ORDER BY ${by.join(", ")}, v, id`,
  })),
  fc
    .constantFrom("UNION ALL", "UNION", "INTERSECT", "EXCEPT", "INTERSECT ALL", "EXCEPT ALL")
    .map((kind) => ({
      state: "set operation",
      sql: `SELECT a, b, n, f, v AS x FROM t ${kind} SELECT a, b, n, f, v FROM s`,
    })),
  fc.integer({ min: 1, max: 40 }).map((limit) => ({
    state: "limit",
    sql: `SELECT a, b, n, f, v AS x FROM t ORDER BY v, id LIMIT ${String(limit)}`,
  })),
  fc.tuple(fc.integer({ min: 1, max: 9 }), fc.integer({ min: 0, max: 9 })).map(([limit, skip]) => ({
    state: "unsorted limit",
    sql: `SELECT g AS a, 'x' AS b, 1::numeric AS n, 0::float8 AS f, g AS x FROM generate_series(0, 20) AS q(g) LIMIT ${String(limit)} OFFSET ${String(skip)}`,
  })),
  fc.tuple(small, fc.constantFrom("LEFT JOIN", "RIGHT JOIN", "FULL JOIN")).map(([k, join]) => ({
    state: "outer join of filtered rows",
    sql: `SELECT u.a, s.b, u.n, s.f, s.v AS x FROM (SELECT * FROM t WHERE a = ${k}) u ${join} s ON u.id = s.id`,
  })),
  fc.constantFrom("JOIN", "LEFT JOIN", "FULL JOIN").map((join) => ({
    state: "window over a join",
    sql: `SELECT t.a, s.b, t.n, s.f, count(*) OVER (PARTITION BY t.a, s.b) AS x FROM t ${join} s ON t.v = s.v AND t.id % 7 = s.id % 7`,
  })),
);

/** Conditions on `alias.a` alone: what a join key can carry to the other side. */
const onKey = (alias: string) =>
  fc.oneof(
    small.map((k) => `${alias}.a = ${k}`),
    small.map((k) => `${k} = ${alias}.a`),
    fc.tuple(small, small).map((list) => `${alias}.a IN (${list.join(", ")})`),
    fc.tuple(small, small).map((list) => `${alias}.a NOT IN (${list.join(", ")})`),
    fc.tuple(small, small).map(([low, high]) => `${alias}.a BETWEEN ${low} AND ${high}`),
    fc
      .tuple(fc.constantFrom("<", "<=", ">", ">=", "<>"), small)
      .map(([cmp, k]) => `${alias}.a ${cmp} ${k}`),
    fc.constantFrom(`${alias}.a IS NULL`, `${alias}.a IS NOT NULL`),
  );
/**
 * Left out: conditions that tell equal values apart (`r.n::text = '1.0'`). PostgreSQL moves them
 * below a window or GROUP BY too, so its counts then leave out equal values; here they stay above.
 */
const condition = fc.oneof(
  { weight: 3, arbitrary: onKey("r") },
  {
    weight: 4,
    arbitrary: fc.constantFrom(
      "r.b = 'x'",
      "r.b IN ('x', '')",
      "r.b > 'x'",
      "r.b LIKE 'x%'",
      "r.n = 1",
      "r.n < 2.5",
      "r.n = 'NaN'",
      "r.f = 0",
      "r.f IS DISTINCT FROM 0",
      "r.x <= 2",
      "r.x = 1",
      "(r.a = 1 OR r.b = 'x')",
      "NOT (r.a = 3)",
      "coalesce(r.a, 0) = 0",
      "CASE WHEN r.a = 1 THEN r.b = 'x' ELSE r.b = 'y' END",
      "r.a = r.x",
      "10 / (r.a + 1) > 2",
    ),
  },
);

it.each(seedsFor("next-filter-pushdown", [0x7b01, 0x7b02]))(
  "matches PostgreSQL's rows for conditions over derived rows (seed %i)",
  async (seed) => {
    const reach = createReach<string>("filter pushdown", FILTER_PUSHDOWN_REACH);
    core = await new StorageCore().open();
    await pg.exec("DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS s");
    await load("t", 160, seed, 5);
    await load("s", 60, seed + 1, 7);
    await both("CREATE INDEX t_a ON t (a)");
    await both("CREATE INDEX t_b ON t (b, a)");
    await both("CREATE INDEX s_a ON s (a)");
    await fc.assert(
      fc.asyncProperty(
        derived,
        fc.array(condition, { minLength: 1, maxLength: 3 }),
        onKey("s"),
        onKey("r"),
        fc.constantFrom(
          "alone",
          "alone",
          "alone",
          "inner join",
          "null-safe join",
          "null-safe join",
          "left join",
          "right join",
          "full join",
          "exists",
          "not exists",
          "in",
          "not in",
          "not in",
          "no such row",
          "lateral",
          "per row",
        ),
        async (from, conditions, key, inner, shape) => {
          reach.beginHistory();
          // Equal values may keep different texts: compare them by value.
          const out = "r.a, r.b, r.n + 0.000 AS n, r.f + 0 AS f, r.x";
          const where = conditions.join(" AND ");
          const one = conditions[0] ?? "true";
          const sql =
            shape === "alone"
              ? `SELECT ${out} FROM (${from.sql}) r WHERE ${where}`
              : shape === "exists" || shape === "not exists"
                ? `SELECT s.id FROM s WHERE ${key} AND ${shape === "exists" ? "" : "NOT "}EXISTS (SELECT 1 FROM (${from.sql}) r WHERE r.a = s.a AND ${one})`
                : shape === "in" || shape === "not in"
                  ? `SELECT s.id FROM s WHERE ${key} AND s.a ${shape === "in" ? "" : "NOT "}IN (SELECT r.a FROM (${from.sql}) r WHERE ${one})`
                  : shape === "no such row"
                    ? `SELECT s.id FROM s WHERE NOT EXISTS (SELECT 1 FROM t r WHERE r.a = s.a AND ${inner})`
                    : shape === "lateral"
                      ? `SELECT s.id, r.* FROM s LEFT JOIN LATERAL (SELECT t.id AS tid, t.v FROM t WHERE t.a = s.a ORDER BY t.v, t.id LIMIT 2) r ON true WHERE ${key}`
                      : shape === "per row"
                        ? `SELECT s.id, (SELECT count(*) FROM (${from.sql}) r WHERE r.a = s.a AND ${one}) AS n FROM s WHERE ${key}`
                        : shape === "null-safe join"
                          ? `SELECT s.id, ${out} FROM s JOIN (${from.sql}) r ON r.a IS NOT DISTINCT FROM s.a WHERE ${one}`
                          : `SELECT s.id, ${out} FROM s ${shape.toUpperCase()} (${from.sql}) r ON r.a = s.a AND ${one} WHERE ${key}`;
          const rows = await matches(sql);
          reach.reach(shape);
          if (shape !== "lateral" && shape !== "no such row") reach.reach(from.state);
          if (rows > 0) reach.reach("rows");
          for (const node of plan(sql)) {
            const below = inputs(node);
            if (node.op === "window" && below.some(restricted)) reach.reach("below a window");
            if (node.op === "aggregate" && below.some(restricted))
              reach.reach("below an aggregate");
            if (node.op === "setOp" && below.every(restricted))
              reach.reach("below a set operation");
            if (node.op === "indexRange" && node.tableId === tableId("t"))
              reach.reach("index read");
          }
        },
      ),
      { seed, numRuns: 260 },
    );
    reach.assertReached();
  },
  180_000,
);

it("raises the errors PostgreSQL raises, though a moved condition leaves no rows", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS s");
  await both("CREATE TABLE t (id INT PRIMARY KEY, a INT NOT NULL, v INT NOT NULL)");
  await both("CREATE TABLE s (id INT PRIMARY KEY, v INT NOT NULL)");
  await both("INSERT INTO t SELECT g, g % 20, g % 10 FROM generate_series(1, 400) AS q(g)");
  await both("INSERT INTO s SELECT g, g % 3 FROM generate_series(1, 200) AS q(g)");
  const ranked = (column: string) =>
    `(SELECT id, a, v, row_number() OVER (PARTITION BY a ORDER BY id) AS x${column} FROM t) r`;
  for (const [sql, code] of [
    // A failing constant: PostgreSQL raises it while planning, rows or none.
    [`SELECT r.x, r.z FROM ${ranked(", 1 / 0 AS z")} WHERE r.a = 77`, "22012"],
    [`SELECT r.x, r.z FROM ${ranked(", CAST('x' AS INT) AS z")} WHERE r.a = 77`, "22P02"],
    [`SELECT r.x FROM ${ranked("")} WHERE r.a = 77 AND 1 / 0 = 0`, "22012"],
    // A list is tested after a cheaper condition that fails; one comparison before it.
    ["SELECT r.id FROM (SELECT * FROM t WHERE 1 / v > 0) r WHERE r.a IN (71, 72, 73, 74)", "22012"],
    ["SELECT r.id FROM (SELECT * FROM t WHERE 1 / v > 0) r WHERE r.a = 77", null],
  ] as const) {
    if (code === null) {
      await matches(sql);
      continue;
    }
    await expect(pg.query(sql), sql).rejects.toMatchObject({ code });
    await expect(core.execute(sql), sql).rejects.toMatchObject({ sqlState: code });
  }
}, 60_000);

it("moves conditions on partition and group keys to an index, by parameter too", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS t; DROP TABLE IF EXISTS s");
  await both("CREATE TABLE t (id INT PRIMARY KEY, a INT NOT NULL, v INT NOT NULL)");
  await both("CREATE TABLE s (id INT PRIMARY KEY, v INT NOT NULL)");
  await both(
    "INSERT INTO t SELECT g, g % 200, (g * 7919) % 1000 FROM generate_series(1, 4000) AS q(g)",
  );
  await both("INSERT INTO s SELECT g, g % 3 FROM generate_series(1, 200) AS q(g)");
  await both("CREATE INDEX t_a ON t (a)");
  for (const [sql, parameters] of [
    [
      "SELECT r.id, r.x FROM (SELECT id, a, row_number() OVER (PARTITION BY a ORDER BY v, id) AS x FROM t) r WHERE r.a = 7 AND r.x <= 2",
    ],
    [
      "SELECT r.id, r.x FROM (SELECT id, a, row_number() OVER (PARTITION BY a ORDER BY v, id) AS x FROM t) r WHERE r.a = $1",
      [7],
    ],
    ["SELECT a, count(*) FROM t GROUP BY a HAVING a = 7"],
    [
      "SELECT s.id, r.n FROM s LEFT JOIN LATERAL (SELECT count(*) AS n FROM t WHERE t.a = s.id) r ON true WHERE s.id = 7",
    ],
    [
      "SELECT s.id, r.tid FROM s CROSS JOIN LATERAL (SELECT t.id AS tid FROM t WHERE t.a = s.id ORDER BY t.v DESC, t.id LIMIT 3) r WHERE s.id = $1",
      [7],
    ],
    [
      "SELECT s.id, r.n FROM s JOIN (SELECT a, sum(v) AS n FROM t GROUP BY a) r ON r.a = s.id WHERE s.id IN (3, 7)",
    ],
  ] as ReadonlyArray<readonly [string, (readonly number[])?]>) {
    expect(await matches(sql, parameters), sql).toBeGreaterThan(0);
    const reads = plan(sql).filter((node) => "tableId" in node && node.tableId === tableId("t"));
    expect(reads.length, sql).toBe(1);
    expect(["indexRange", "keyLookup"], sql).toContain(reads[0]?.op);
  }
}, 60_000);
