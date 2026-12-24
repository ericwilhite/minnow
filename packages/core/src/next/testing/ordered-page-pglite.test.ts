/**
 * Pages read in index order (lower/ordered-page.ts, exec/ordered-page.ts).
 *
 * Two laws, on generated tables and queries. PostgreSQL's rows, where the order names every row
 * apart. And the same statement with the index route closed, where it does not: a page has the
 * rows and the order of ties of the scan it replaces, so paging by OFFSET never repeats or skips a
 * row because two of its queries took different routes.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import {
  createReach,
  ORDERED_PAGE_REACH,
  ORDERED_PAGE_RESIDUAL_REACH,
  PAGE_INSTEAD_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { LOOKUP_SIZING_LABEL } from "../exec/index-access.js";
import { observeOrderedPages } from "../exec/ordered-page.js";
import { Governor } from "../memory/governor.js";
import { ViewIndex } from "../write/view.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  await pg.exec("SET TIME ZONE 'UTC'");
}, 60_000);
afterEach(async () => {
  observeOrderedPages(null);
  await core.close();
});
afterAll(async () => {
  await pg.close();
});

async function both(sql: string): Promise<void> {
  await pg.exec(sql);
  await core.execute(sql);
}

interface Page {
  readonly rows: Array<Record<string, unknown>>;
  /** Rows the index gave; null when it gave up; undefined when it was not asked. */
  readonly found: number | null | undefined;
  readonly tested: number;
}

/** `sql` with a page allowed to cost `budget` rows of a scan. */
async function paged(sql: string, budget: number, parameters: readonly number[] = []) {
  const page = { found: undefined as number | null | undefined, tested: 0 };
  observeOrderedPages({
    budget: () => budget,
    done: (found, tested) => {
      page.found = found;
      page.tested += tested;
    },
    // It falls back to the scan, which would hide what went wrong.
    failed: (error) => {
      failure = error;
    },
  });
  let failure: unknown;
  try {
    const result = await core.execute(sql, parameters);
    expect(failure, sql).toBeUndefined();
    if (!("batches" in result)) throw new Error("Expected rows");
    return { rows: oracleRows(result), ...page } satisfies Page;
  } finally {
    observeOrderedPages(null);
  }
}

const text = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows.map((row) =>
    Object.values(row).map((v) => (v === null ? null : String(v as number | string))),
  );

const day = (n: number) => new Date(Date.UTC(2024, 0, 1 + n)).toISOString();
const nullable = (value: fc.Arbitrary<string>) =>
  fc.oneof({ weight: 9, arbitrary: value }, { weight: 1, arbitrary: fc.constant("NULL") });

/** Columns to order by: few values each, so that pages end among ties. */
const COLUMNS = [
  { name: "i", type: "INT NOT NULL", value: fc.integer({ min: -30, max: 30 }).map(String) },
  { name: "n", type: "INT", value: nullable(fc.integer({ min: 0, max: 40 }).map(String)) },
  {
    name: "b",
    type: "BIGINT NOT NULL",
    value: fc.integer({ min: -20, max: 20 }).map((n) => String(9007199254740991n * BigInt(n))),
  },
  {
    name: "f",
    type: "DOUBLE PRECISION NOT NULL",
    value: fc.oneof(
      { weight: 9, arbitrary: fc.integer({ min: -20, max: 20 }).map((n) => String(n / 4)) },
      { weight: 1, arbitrary: fc.constantFrom("'NaN'", "'Infinity'", "'-Infinity'") },
    ),
  },
  {
    name: "d",
    type: "NUMERIC",
    value: nullable(fc.integer({ min: -30, max: 30 }).map((n) => `${String(n)}.25`)),
  },
  {
    name: "t",
    type: "TIMESTAMPTZ NOT NULL",
    value: fc.integer({ min: 0, max: 60 }).map((n) => `'${day(n)}'`),
  },
  {
    name: "s",
    type: "TEXT",
    value: nullable(fc.stringMatching(/^[a-c]{0,3}$/).map((s) => `'${s}'`)),
  },
] as const;

const names = COLUMNS.map(({ name }) => name);

async function load(rows: number, seed: number, stored: boolean): Promise<void> {
  await pg.exec("DROP TABLE IF EXISTS r; DROP TABLE IF EXISTS g");
  await both(
    `CREATE TABLE r (id INT PRIMARY KEY, k INT NOT NULL, ${COLUMNS.map(({ name, type }) => `${name} ${type}`).join(", ")})`,
  );
  await both("CREATE TABLE g (id INT PRIMARY KEY, label TEXT NOT NULL)");
  await both("INSERT INTO g VALUES (0, 'zero'), (1, 'one'), (2, 'two')");
  const row = fc.tuple(
    fc.integer({ min: 0, max: 3 }).map(String),
    ...COLUMNS.map(({ value }) => value),
  );
  const values = fc
    .sample(row, { seed, numRuns: rows })
    .map((cells, at) => `(${[String(((at * 7919) % rows) + 1), ...cells].join(", ")})`);
  const part = Math.ceil(rows / 3);
  // Rows stored in groups, others only in memory, some replaced or gone.
  await both(`INSERT INTO r VALUES ${values.slice(0, part).join(", ")}`);
  // One only has an index with a column more than the order.
  for (const name of names)
    await both(`CREATE INDEX r_${name} ON r (${name === "t" ? "t, k" : name})`);
  await both(`INSERT INTO r VALUES ${values.slice(part, 2 * part).join(", ")}`);
  if (stored) await core.harness.path.recycleLog();
  for (const name of names) await both(`CREATE INDEX r_k_${name} ON r (k, ${name})`);
  await both("CREATE INDEX r_i_t ON r (i, t)");
  await both(`INSERT INTO r VALUES ${values.slice(2 * part).join(", ")}`);
  await both("DELETE FROM r WHERE id % 11 = 3");
  await both("UPDATE r SET i = -i, t = t + INTERVAL '1 day', n = NULL WHERE id % 13 = 5");
}

/** Where the rows are: in memory, in stored groups. */
function kinds(): string[] {
  const pin = core.harness.path.pin();
  try {
    const id = pin.catalog.tables.find(({ name }) => name === "r")?.id ?? -1;
    const table = pin.table(id, { budget: { allocate: () => true, free: () => undefined } });
    return [...new Set(Array.from(table.segments, ({ kind }) => kind))].sort();
  } finally {
    pin.release();
  }
}

const statement = fc.record({
  column: fc.nat({ max: COLUMNS.length - 1 }),
  descending: fc.boolean(),
  nulls: fc.constantFrom("", "", " NULLS FIRST", " NULLS LAST"),
  then: fc.constantFrom("id", "id", "other way", "t, id", "t other way", "nothing", "expression"),
  range: fc.constantFrom("", "", "<", ">=", "both", "row", "or", "null", "subquery"),
  at: fc.nat(),
  equal: fc.boolean(),
  filter: fc.constantFrom(
    "",
    "",
    "most",
    "few",
    "none",
    "not null",
    "subquery",
    "text",
    "json",
    "volatile",
  ),
  limit: fc.integer({ min: 1, max: 40 }),
  offset: fc.constantFrom(0, 0, 3, 60),
  shape: fc.constantFrom(
    "rows",
    "rows",
    "left join",
    "scalar",
    "extreme",
    "both extremes",
    "counted",
    "parameters",
  ),
  budget: fc.constantFrom(Infinity, Infinity, 4000),
});

it.each(
  seedsFor("next-ordered-page", [0x0b01, 0x0b02]).flatMap((seed) => [
    { seed, stored: false },
    { seed, stored: true },
  ]),
)(
  "reads the scan's page, and PostgreSQL's (seed $seed, stored rows: $stored)",
  async ({ seed, stored }) => {
    const reach = createReach<string>("ordered pages", ORDERED_PAGE_REACH);
    core = await new StorageCore().open();
    await load(900, seed, stored);
    expect(kinds()).toEqual(stored ? ["group", "memory"] : ["memory"]);
    await fc.assert(
      fc.asyncProperty(statement, async (q) => {
        reach.beginHistory();
        const { name, value } = COLUMNS[q.column] ?? COLUMNS[0];
        const literals = fc
          .sample(value, { seed: q.at, numRuns: 24 })
          .filter((literal) => literal !== "NULL");
        const [low = "0", high = "0"] = literals;
        const way = q.descending ? "DESC" : "ASC";
        const [before, past] = q.descending ? ["<", ">"] : [">", "<"];
        const where: string[] = [];
        if (q.equal) where.push(q.shape === "parameters" ? "k = $1" : "k = 2");
        if (q.range === "<" || q.range === ">=") where.push(`${name} ${q.range} ${low}`);
        if (q.range === "both") where.push(`${name} BETWEEN ${low} AND ${high}`);
        if (q.range === "row") where.push(`(${name}, id) ${before} (${low}, 450)`);
        if (q.range === "or")
          where.push(`(${name} ${before} ${low} OR (${name} = ${low} AND id ${before} 450))`);
        if (q.range === "null") where.push(`${name} ${past} NULL`);
        if (q.range === "subquery")
          where.push(
            `${name} ${before} (SELECT ${name} FROM r WHERE id = ${String((q.at % 40) + 1)})`,
          );
        if (q.filter === "subquery") where.push("id > (SELECT count(*) FROM g)");
        if (q.filter === "text") where.push("upper(s) LIKE 'A%' AND s IN ('a', 'ab', 'abc')");
        if (q.filter === "json") where.push("jsonb_build_object('k', k) ->> 'k' <> '1'");
        if (q.filter === "volatile") where.push("random() >= 0");
        if (q.filter === "most") where.push("id % 7 <> 3");
        if (q.filter === "few") where.push("id % 37 = 5");
        if (q.filter === "none") where.push("id < 0");
        if (q.filter === "not null") where.push(`${name} IS NOT NULL`);
        const then =
          q.then === "id"
            ? `, id ${way}`
            : q.then === "other way"
              ? `, id ${q.descending ? "ASC" : "DESC"}`
              : q.then === "t other way"
                ? `, t ${q.descending ? "ASC" : "DESC"}, id`
                : q.then === "t, id"
                  ? `, t ${way}, id`
                  : q.then === "expression"
                    ? ", k * 7 % 3, id"
                    : "";
        const from = `FROM r${where.length === 0 ? "" : ` WHERE ${where.join(" AND ")}`}`;
        const order = `ORDER BY ${name} ${way}${q.nulls}${then}`;
        const parameters = q.shape === "parameters" ? [2, q.limit, q.offset] : [];
        const slots = q.equal ? ["$2", "$3"] : ["$1", "$2"];
        const cut =
          q.shape === "parameters"
            ? `LIMIT ${slots[0] ?? ""} OFFSET ${slots[1] ?? ""}`
            : `LIMIT ${String(q.limit)}${q.offset === 0 ? "" : ` OFFSET ${String(q.offset)}`}`;
        const sql =
          q.shape === "left join"
            ? `SELECT r.id, r.${name}::text AS v, g.label FROM (SELECT * ${from}) r LEFT JOIN g ON g.id = r.k ${order.replaceAll(/\b(id|t|k)\b/g, "r.$1")} ${cut}`
            : q.shape === "scalar"
              ? `SELECT id, (SELECT ${name}::text ${from} ${order} LIMIT 1) AS v FROM g ORDER BY id`
              : q.shape === "extreme"
                ? `SELECT ${q.descending ? "max" : "min"}(${name})::text AS v ${from}`
                : q.shape === "both extremes"
                  ? `SELECT min(${name})::text AS lo, max(${name})::text AS hi ${from}`
                  : q.shape === "counted"
                    ? `SELECT count(*) AS n, sum(id) AS ids FROM (SELECT id ${from} ${order} ${cut}) q`
                    : `SELECT id, ${name}::text AS v, k * 2 AS twice, t::text AS u ${from} ${order} ${cut}`;
        const bound = q.equal ? parameters : parameters.slice(1);
        const page = await paged(sql, q.budget, bound);
        const scan = await paged(sql, 0, bound);
        expect(scan.found).toBeUndefined();
        expect(text(page.rows), sql).toEqual(text(scan.rows));
        const total =
          q.then !== "nothing" ||
          q.shape === "scalar" ||
          q.shape === "extreme" ||
          q.shape === "both extremes";
        const expected = (await pg.query<Record<string, unknown>>(sql, bound)).rows;
        if (total) expect(text(page.rows), sql).toEqual(text(expected));

        if (page.found === undefined) {
          if (q.filter === "volatile") reach.reach("a condition with an operator of its own");
          if (q.nulls !== "" || name === "n" || name === "d" || name === "s")
            reach.reach("nulls the index does not hold come first");
          return;
        }
        if (page.found === null) {
          reach.reach(q.budget === Infinity ? "rows the index lacks were needed" : "gave up");
          if (page.tested > 0) reach.reach("gave up after testing rows");
          return;
        }
        reach.reach(q.shape);
        reach.reach(name);
        reach.reach(q.descending ? "descending" : "ascending");
        if (q.range !== "") reach.reach(`bounded: ${q.range}`);
        if (q.filter !== "") reach.reach(`another condition: ${q.filter}`);
        if (q.equal) reach.reach("within one value of another column");
        if (q.offset > 0) reach.reach("offset");
        const wanted = q.limit + q.offset;
        if (q.shape === "rows" && page.found > wanted) reach.reach("ties past the page");
        if (q.shape === "rows" && page.found < wanted) reach.reach("the range ended first");
        if (q.shape === "rows" && page.found === 0) reach.reach("no rows");
        if (q.then === "nothing") reach.reach("ties in no order");
        if (page.tested > 2 * wanted) reach.reach("read on for more rows");
      }),
      { seed, numRuns: 450 },
    );
    reach.assertReached();
  },
  240_000,
);

/**
 * The conditions are one index's, and the order another's. The first is read when its rows are few.
 * When they are many a scan would stand in for it, and the page is tried before that.
 */
const instead = fc.record({
  condition: fc.constantFrom(
    "one value",
    "values",
    "any of an array",
    "any of a parameter",
    "range",
    "prefix and values",
    "few rows",
  ),
  order: fc.constantFrom("i", "i", "n", "t", "id"),
  descending: fc.boolean(),
  then: fc.constantFrom("id", "id", "nothing", "k * 7 % 3, id"),
  filter: fc.constantFrom("", "", "id % 7 <> 3", "id % 811 = 5", "n IS NOT NULL", "id < 9000"),
  limit: fc.integer({ min: 1, max: 60 }),
  offset: fc.constantFrom(0, 0, 3, 100),
  shape: fc.constantFrom("rows", "rows", "counted", "left join"),
  /** Whether a column the condition names is output too. */
  shows: fc.boolean(),
  pick: fc.nat({ max: 3 }),
  budget: fc.constantFrom(Infinity, Infinity, Infinity, 4000),
});

it.each(
  seedsFor("next-ordered-page-instead", [0x0b11, 0x0b12]).flatMap((seed) => [
    { seed, stored: false },
    { seed, stored: true },
  ]),
)(
  "reads a page where another index has many rows (seed $seed, stored rows: $stored)",
  async ({ seed, stored }) => {
    const reach = createReach<string>("pages instead of ranges", PAGE_INSTEAD_REACH);
    core = await new StorageCore().open();
    await pg.exec("DROP TABLE IF EXISTS w; DROP TABLE IF EXISTS g");
    await both("CREATE TABLE g (id INT PRIMARY KEY, label TEXT NOT NULL)");
    await both("INSERT INTO g VALUES (0, 'zero'), (1, 'one'), (2, 'two')");
    await both(
      "CREATE TABLE w (id INT PRIMARY KEY, k INT NOT NULL, s TEXT, i INT NOT NULL, n INT, t TIMESTAMPTZ NOT NULL)",
    );
    // The seed moves which rows have which values.
    const at = `((g::bigint * 7919 + ${String(seed)}) % 16001)`;
    const rows = (from: number, to: number) =>
      `INSERT INTO w SELECT g, ${at} % 4, CASE WHEN ${at} % 9 = 0 THEN NULL ELSE 's' || ${at} % 5 END,
        (${at} % 700) - 300, CASE WHEN ${at} % 23 = 0 THEN NULL ELSE ${at} % 5000 END,
        TIMESTAMPTZ '2024-01-01 00:00:00+00' + (${at} % 3000) * INTERVAL '1 hour'
       FROM generate_series(${String(from)}, ${String(to)}) AS x(g)`;
    await both(rows(1, 9000));
    for (const columns of ["k", "s", "i", "n", "t", "k, s"])
      await both(`CREATE INDEX w_${columns.replace(", ", "_")} ON w (${columns})`);
    await both("DELETE FROM w WHERE id % 11 = 3");
    if (stored) await core.harness.path.recycleLog();
    await both(rows(9001, 16_000));
    await both("UPDATE w SET i = -i, n = NULL WHERE id % 97 = 5");
    await fc.assert(
      fc.asyncProperty(instead, async (q) => {
        reach.beginHistory();
        const parameters: unknown[] = [];
        const k = String(q.pick);
        const other = String((q.pick + 1) % 4);
        const where = {
          "one value": `k = ${k}`,
          values: q.pick === 0 ? "s IN ('s1', 's3', 's4')" : `k IN (${k}, ${other}, ${k})`,
          "any of an array": `k = ANY('{${k},NULL,${other}}')`,
          "any of a parameter": "k = ANY($1)",
          range: q.pick === 0 ? "s >= 's2'" : `k BETWEEN 1 AND ${k}`,
          "prefix and values": `k = ${k} AND s IN ('s0', 's1', 's2', 's3')`,
          "few rows": `i = ${String(q.pick * 7 - 40)}`,
        }[q.condition];
        if (q.condition === "any of a parameter") parameters.push([q.pick, (q.pick + 1) % 4]);
        const way = q.descending ? "DESC" : "ASC";
        const then = q.then === "nothing" ? "" : `, ${q.then}`;
        // Rows without a value come last either way, as the index leaves them out.
        const order = `ORDER BY ${q.order} ${way} NULLS LAST${then}`;
        const from = `FROM w WHERE ${where}${q.filter === "" ? "" : ` AND ${q.filter}`}`;
        const cut = `LIMIT ${String(q.limit)}${q.offset === 0 ? "" : ` OFFSET ${String(q.offset)}`}`;
        const shown = `id, ${q.order}::text AS v${q.shows ? ", k, s" : ""}`;
        const sql =
          q.shape === "counted"
            ? `SELECT count(*) AS n, sum(id) AS ids FROM (SELECT id ${from} ${order} ${cut}) q`
            : q.shape === "left join"
              ? `SELECT w.id, w.${q.order}::text AS v, g.label FROM (SELECT * ${from}) w LEFT JOIN g ON g.id = w.k ${order.replaceAll(/\b(id|k|i|n|t)\b/g, "w.$1")} ${cut}`
              : `SELECT ${shown} ${from} ${order} ${cut}`;
        const bound = parameters as readonly number[];
        const page = await paged(sql, q.budget, bound);
        const scan = await paged(sql, 0, bound);
        expect(scan.found).toBeUndefined();
        expect(text(page.rows), sql).toEqual(text(scan.rows));
        if (q.then !== "nothing") {
          const expected = await pg.query<Record<string, unknown>>(sql, parameters);
          expect(text(page.rows), sql).toEqual(text(expected.rows));
        }
        if (page.found === undefined) {
          if (q.condition === "few rows" && q.order !== "i")
            reach.reach("few rows: the index's own");
          return;
        }
        if (q.condition === "few rows") return;
        if (page.found === null) {
          reach.reach("gave up");
          return;
        }
        reach.reach(q.condition);
        reach.reach(q.shape);
        reach.reach(q.descending ? "descending" : "ascending");
        if (q.filter !== "") reach.reach("another condition");
        if (q.offset > 0) reach.reach("offset");
        if (q.order === "n") reach.reach("nulls");
        const wanted = q.limit + q.offset;
        if (page.found > wanted) reach.reach("ties past the page");
        if (page.found < wanted) reach.reach("the range ended first");
        if (q.then === "nothing") reach.reach("ties in no order");
      }),
      { seed, numRuns: 220 },
    );
    reach.assertReached();
  },
  240_000,
);

it("skips the full index-range sizing pre-scan when OrderedPage reads the same index", async () => {
  core = await new StorageCore().open();
  await load(900, 0x0b01, false);
  let sizingCursors = 0;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- spy preserves receiver
  const planRange = ViewIndex.prototype.planRange;
  const spy = vi.spyOn(ViewIndex.prototype, "planRange").mockImplementation(function (
    this: ViewIndex,
    range,
    direction,
  ) {
    const plan = planRange.call(this, range, direction);
    return {
      minimumBytes: plan.minimumBytes,
      open(options) {
        if (options.budget.label === LOOKUP_SIZING_LABEL) sizingCursors++;
        return plan.open(options);
      },
    };
  });
  try {
    const sql = "SELECT id, i::text AS v FROM r WHERE k = 2 ORDER BY i, id LIMIT 10";
    const page = await paged(sql, Infinity);
    const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
    expect(text(page.rows)).toEqual(text(expected));
    expect(page.found).toBeGreaterThanOrEqual(10);
    expect(sizingCursors).toBe(0);
  } finally {
    spy.mockRestore();
  }
});

it("evaluates JSON residual filters (->> and @>) inside OrderedPage and matches PostgreSQL", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS jdocs");
  await both("CREATE TABLE jdocs (id INT PRIMARY KEY, j JSONB, raw_j TEXT)");
  const rows: string[] = [];
  for (let i = 1; i <= 500; i++) {
    const j = i % 17 === 0 ? "NULL" : `'{"k":"k${String(i % 5)}","n":${String(i)}}'::jsonb`;
    const raw = i === 12 ? "'not-json'" : `'{"k":"k${String(i % 5)}"}'`;
    rows.push(`(${String(i)}, ${j}, ${raw})`);
  }
  await both(`INSERT INTO jdocs VALUES ${rows.join(", ")}`);
  for (const [sql, expectEarly] of [
    ["SELECT id, j->>'k' AS k FROM jdocs WHERE j->>'k' = 'k3' ORDER BY id LIMIT 10", true],
    [
      "SELECT id, j->>'k' AS k FROM jdocs WHERE j @> '{\"k\":\"k3\"}' ORDER BY id DESC LIMIT 10 OFFSET 5",
      true,
    ],
    ["SELECT id FROM jdocs WHERE (j->>'n')::int > 400 ORDER BY id DESC LIMIT 8", true],
    ["SELECT id FROM jdocs WHERE j->>'k' = 'missing' ORDER BY id LIMIT 10", false],
  ] as const) {
    const page = await paged(sql, Infinity);
    const scan = await paged(sql, 0);
    const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
    expect(text(page.rows), sql).toEqual(text(scan.rows));
    expect(text(page.rows), sql).toEqual(text(expected));
    expect(page.found, sql).not.toBeUndefined();
    expect(page.found, sql).not.toBeNull();
    if (expectEarly) expect(page.tested, sql).toBeLessThan(150);
    else expect(page.found, sql).toBe(0);
  }
  // Invalid JSON inside a JSON filter falls back to the full scan and reports PostgreSQL's 22P02.
  const badSql = "SELECT id FROM jdocs WHERE (raw_j::jsonb)->>'k' = 'k1' ORDER BY id LIMIT 5";
  let pgCode: string | null = null;
  try {
    await pg.query(badSql);
  } catch (e) {
    pgCode = (e as { code?: string }).code ?? null;
  }
  let mCode: string | null = null;
  try {
    await core.execute(badSql);
  } catch (e) {
    mCode = (e as { sqlState?: string }).sqlState ?? null;
  }
  expect(pgCode).toBe("22P02");
  expect(mCode).toBe("22P02");
});

it("reads only the page of a window's input when order matches and functions do not look ahead", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS wt");
  await both("CREATE TABLE wt (id INT PRIMARY KEY, g INT NOT NULL, k INT, v INT NOT NULL)");
  await both("CREATE INDEX wt_g_id ON wt (g, id)");
  await both("CREATE INDEX wt_k_id ON wt (k, id)");
  await both(
    "INSERT INTO wt SELECT id, (id - 1) % 25, CASE WHEN id % 20 = 0 THEN NULL ELSE (id - 1) / 4 END, (id * 7) % 100 FROM generate_series(1, 500) AS s(id)",
  );

  // Should use OrderedPage and read far fewer than 500 rows, matching both full scan and PGlite.
  for (const [sql, maxFound] of [
    ["SELECT id, sum(v) OVER (ORDER BY id) AS r FROM wt ORDER BY id LIMIT 10", 10],
    ["SELECT id, sum(v) OVER (ORDER BY id) AS r FROM wt ORDER BY id LIMIT 10 OFFSET 15", 25],
    ["SELECT id, sum(v) OVER (ORDER BY id DESC) AS r FROM wt ORDER BY id DESC LIMIT 10", 10],
    [
      "SELECT id, k, sum(v) OVER (ORDER BY k) AS r, rank() OVER (ORDER BY k) AS rk FROM wt ORDER BY k, id LIMIT 10",
      16,
    ],
    [
      "SELECT id, g, sum(v) OVER (PARTITION BY g ORDER BY id) AS r, row_number() OVER (PARTITION BY g ORDER BY id) AS rn FROM wt ORDER BY g, id LIMIT 12",
      12,
    ],
    [
      "SELECT id, g, last_value(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS lv FROM wt ORDER BY g, id LIMIT 12",
      25,
    ],
    [
      "SELECT id, lag(v, 2, -1) OVER (ORDER BY id) AS lg, first_value(v) OVER (ORDER BY id ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS fv FROM wt ORDER BY id LIMIT 12",
      12,
    ],
    [
      "SELECT id, k, sum(v) OVER (ORDER BY k RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW EXCLUDE TIES) AS r FROM wt ORDER BY k, id LIMIT 10",
      16,
    ],
    [
      // Partitioned with reversed window ORDER BY (matching NULLS LAST): must cut only whole partition g (20 rows).
      "SELECT id, g, sum(v) OVER (PARTITION BY g ORDER BY id DESC NULLS LAST) AS r FROM wt ORDER BY g, id ASC NULLS LAST LIMIT 10",
      20,
    ],
  ] as const) {
    const page = await paged(sql, Infinity);
    const scan = await paged(sql, 0);
    const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
    expect(text(page.rows), sql).toEqual(text(scan.rows));
    expect(text(page.rows), sql).toEqual(text(expected));
    expect(page.found, sql).toBeDefined();
    expect(page.found, sql).not.toBeNull();
    expect(page.found ?? Infinity, sql).toBeLessThanOrEqual(maxFound);
  }

  // Must NOT cut the partition (lookahead functions, FOLLOWING frames, order mismatch, NULLS FIRST on nullable k).
  for (const sql of [
    "SELECT id, lead(v) OVER (ORDER BY id) AS ld FROM wt ORDER BY id LIMIT 10",
    "SELECT id, lag(v, -1) OVER (ORDER BY id) AS lg FROM wt ORDER BY id LIMIT 10",
    "SELECT id, ntile(4) OVER (ORDER BY id) AS nt FROM wt ORDER BY id LIMIT 10",
    "SELECT id, last_value(v) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS lv FROM wt ORDER BY id LIMIT 10",
    "SELECT id, sum(v) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING) AS r FROM wt ORDER BY id LIMIT 10",
    "SELECT id, sum(v) OVER () AS r FROM wt ORDER BY id LIMIT 10",
    "SELECT id, sum(v) OVER (ORDER BY id DESC) AS r FROM wt ORDER BY id ASC LIMIT 10",
    "SELECT id, sum(v) OVER (ORDER BY id DESC NULLS LAST) AS r FROM wt ORDER BY id ASC NULLS LAST LIMIT 10",
    "SELECT id, sum(v) OVER (ORDER BY id) AS r FROM wt ORDER BY r, id LIMIT 10",
    "SELECT id, k, sum(v) OVER (ORDER BY k NULLS FIRST) AS r FROM wt ORDER BY k NULLS FIRST, id LIMIT 10",
  ]) {
    const page = await paged(sql, Infinity);
    const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
    expect(text(page.rows), sql).toEqual(text(expected));
    expect(page.found, sql).toBeUndefined();
  }

  // LIMIT 0 and empty table.
  for (const sql of ["SELECT id, sum(v) OVER (ORDER BY id) AS r FROM wt ORDER BY id LIMIT 0"]) {
    const page = await paged(sql, Infinity);
    expect(text(page.rows)).toEqual(text((await pg.query<Record<string, unknown>>(sql)).rows));
  }
  await both("DELETE FROM wt");
  const emptySql = "SELECT id, sum(v) OVER (ORDER BY id) AS r FROM wt ORDER BY id LIMIT 10";
  const emptyPage = await paged(emptySql, Infinity);
  expect(text(emptyPage.rows)).toEqual(
    text((await pg.query<Record<string, unknown>>(emptySql)).rows),
  );
});

it("keeps zero-match residual page walks within a small probe budget", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS zpage");
  await both("CREATE TABLE zpage (id INT PRIMARY KEY, k INT NOT NULL, v INT NOT NULL, j JSONB)");
  await both("CREATE INDEX zpage_k_id ON zpage (k, id)");
  await both(
    `INSERT INTO zpage
     SELECT g, (g * 7919) % 1000, g % 100, ('{"k":"k' || (g % 5) || '","n":' || g || '}')::jsonb
     FROM generate_series(1, 20000) AS s(g)`,
  );

  // Finite budget (20k and 200k): zero-match walks give up after a small bounded probe.
  for (const [sql, budget, maxTested] of [
    [
      "SELECT id, j->>'k' AS k FROM zpage WHERE j->>'k' = 'missing' ORDER BY id LIMIT 100",
      20_000,
      32,
    ],
    [
      "SELECT id, j->>'k' AS k FROM zpage WHERE j->>'k' = 'missing' ORDER BY id LIMIT 10",
      200_000,
      120,
    ],
    ["SELECT min(id)::text, max(id)::text FROM zpage WHERE j->>'k' = 'missing'", 200_000, 120],
    [
      "SELECT id, sum(v) OVER (ORDER BY id) AS r FROM zpage WHERE v < 0 ORDER BY id LIMIT 100",
      20_000,
      32,
    ],
    [
      "SELECT id, sum(v) OVER (ORDER BY k, id) AS r FROM zpage WHERE v < 0 ORDER BY k, id LIMIT 100",
      20_000,
      16,
    ],
  ] as const) {
    const page = await paged(sql, budget);
    const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
    expect(text(page.rows), sql).toEqual(text(expected));
    expect(page.found, sql).toBeNull();
    expect(page.tested, sql).toBeLessThanOrEqual(maxTested);
  }

  // A matching query with an initial 25-row non-matching gap must still succeed on the page walk
  // (kills ZERO_MATCH_BUDGET_CAP = 0).
  {
    const gapSql =
      "SELECT id, j->>'k' AS k FROM zpage WHERE id > 25 AND j->>'k' = 'k3' ORDER BY id LIMIT 10";
    const page = await paged(gapSql, 20_000);
    const expected = (await pg.query<Record<string, unknown>>(gapSql)).rows;
    expect(text(page.rows), gapSql).toEqual(text(expected));
    expect(page.found, gapSql).not.toBeNull();
    expect(page.found, gapSql).toBeGreaterThanOrEqual(10);
  }

  // After matching an early row, a very sparse filter (row 1 + every 500th row = 41 total) for
  // LIMIT 50 under a 200k budget must still give up early via the affordable-cost extrapolation
  // check (~800 tested rows, vs ~4,896 if the check is removed).
  {
    const sparseSql =
      "SELECT id, j->>'k' AS k FROM zpage WHERE (id = 1 OR id % 500 = 0) AND j->>'k' <> 'z' ORDER BY id LIMIT 50";
    const page = await paged(sparseSql, 200_000);
    const expected = (await pg.query<Record<string, unknown>>(sparseSql)).rows;
    expect(text(page.rows), sparseSql).toEqual(text(expected));
    expect(page.found, sparseSql).toBeNull();
    expect(page.tested, sparseSql).toBeLessThan(1200);
  }

  // Matching residual filters at 5%, 10%, and 20% match rates across shifted windows must not
  // falsely abort from a small initial sample (S2).
  for (const [label, width, limit] of [
    ["20% LIMIT 50", 20, 50],
    ["10% LIMIT 10", 10, 10],
    ["5% LIMIT 10", 5, 10],
  ] as const) {
    let fallbacks = 0;
    for (let w = 0; w < 6; w++) {
      const lo = w * 13;
      const hi = lo + width;
      const sql = `SELECT id FROM zpage WHERE v >= ${String(lo)} AND v < ${String(hi)} ORDER BY id LIMIT ${String(limit)}`;
      const page = await paged(sql, 100_000);
      const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
      expect(text(page.rows), `${label} w=${String(w)}`).toEqual(text(expected));
      if (page.found === null) fallbacks++;
    }
    expect(fallbacks, label).toBe(0);
  }

  // Matching residual filters still succeed and stay early under the same finite budget.
  for (const sql of [
    "SELECT id, j->>'k' AS k FROM zpage WHERE j->>'k' = 'k3' ORDER BY id LIMIT 20",
    "SELECT min(id)::text, max(id)::text FROM zpage WHERE j->>'k' = 'k3'",
    "SELECT id, sum(v) OVER (ORDER BY id) AS r FROM zpage WHERE v < 50 ORDER BY id LIMIT 20",
  ]) {
    const page = await paged(sql, 20_000);
    const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
    expect(text(page.rows), sql).toEqual(text(expected));
    expect(page.found, sql).not.toBeNull();
    expect(page.found, sql).toBeDefined();
  }
});

it("charges OrderedPage's grant for JSON residual filter buffers", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS jcharge");
  await both("CREATE TABLE jcharge (id INT PRIMARY KEY, j JSONB NOT NULL)");
  await both(
    `INSERT INTO jcharge SELECT g, ('{"k":"' || repeat('a', 50000) || (g % 3) || '"}')::jsonb FROM generate_series(1, 30) AS s(g)`,
  );
  // eslint-disable-next-line @typescript-eslint/unbound-method -- spy preserves receiver
  const origTryAdmit = Governor.prototype.tryAdmit;
  let maxPageGrantBytes = 0;
  const spy = vi.spyOn(Governor.prototype, "tryAdmit").mockImplementation(function (
    this: Governor,
    req,
  ) {
    const grant = origTryAdmit.call(this, req);
    if (grant === null || !req.label.includes("/ordered-page#")) return grant;
    let used = 0;
    const origAlloc = grant.allocate.bind(grant);
    const origFree = grant.free.bind(grant);
    vi.spyOn(grant, "allocate").mockImplementation((bytes: number) => {
      const ok = origAlloc(bytes);
      if (ok) {
        used += bytes;
        if (used > maxPageGrantBytes) maxPageGrantBytes = used;
      }
      return ok;
    });
    vi.spyOn(grant, "free").mockImplementation((bytes: number) => {
      used = Math.max(0, used - bytes);
      origFree(bytes);
    });
    return grant;
  });
  try {
    const sql = "SELECT id FROM jcharge WHERE length(j->>'k') > 1000 ORDER BY id LIMIT 5";
    const page = await paged(sql, Infinity);
    const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
    expect(text(page.rows)).toEqual(text(expected));
    expect(page.found).not.toBeNull();
    // 50 KB per row across 30 rows in the JSON residual buffer must be charged to the grant.
    expect(maxPageGrantBytes).toBeGreaterThan(200_000);
  } finally {
    spy.mockRestore();
  }
});

it.each(seedsFor("next-ordered-page-residual", [0x0b21, 0x0b22]))(
  "matches PostgreSQL across generated residual match rates, gaps, and limits (seed %i)",
  async (seed) => {
    const reach = createReach<string>("ordered page residuals", ORDERED_PAGE_RESIDUAL_REACH);
    core = await new StorageCore().open();
    await pg.exec("DROP TABLE IF EXISTS rpage");
    await both("CREATE TABLE rpage (id INT PRIMARY KEY, bucket INT NOT NULL, j JSONB NOT NULL)");
    await both(
      `INSERT INTO rpage
       SELECT g, ((g * 7919 + ${String(seed)}) % 100),
         ('{"b":' || ((g * 7919 + ${String(seed)}) % 100) || ',"k":"k' || (g % 5) || '"}')::jsonb
       FROM generate_series(1, 5000) AS s(g)`,
    );
    const residualCase = fc.record({
      rate: fc.constantFrom(0, 1, 5, 10, 20, 50),
      clusteredGap: fc.boolean(),
      json: fc.boolean(),
      limit: fc.constantFrom(1, 10, 50),
      desc: fc.boolean(),
    });
    await fc.assert(
      fc.asyncProperty(residualCase, async ({ rate, clusteredGap, json, limit, desc }) => {
        reach.beginHistory();
        const gapPred = clusteredGap ? (desc ? "id < 4970 AND " : "id > 30 AND ") : "";
        const valPred =
          rate === 0
            ? json
              ? "j->>'k' = 'none'"
              : "bucket < 0"
            : json
              ? `(j->>'b')::int < ${String(rate)}`
              : `bucket < ${String(rate)}`;
        const dir = desc ? "DESC" : "ASC";
        const sql = `SELECT id FROM rpage WHERE ${gapPred}${valPred} ORDER BY id ${dir} LIMIT ${String(limit)}`;
        const page = await paged(sql, 5_000);
        const scan = await paged(sql, 0);
        const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
        expect(text(page.rows), sql).toEqual(text(scan.rows));
        expect(text(page.rows), sql).toEqual(text(expected));
        reach.reach(`match rate ${String(rate)}%`);
        reach.reach(clusteredGap ? "clustered gap before match" : "scattered matches");
        reach.reach(json ? "json residual" : "scalar residual");
        if (page.found === null) reach.reach("gave up early");
        else if (page.found !== undefined) reach.reach("page succeeded");
      }),
      { seed, numRuns: 90 },
    );
    reach.assertReached();
  },
  120_000,
);

it("keeps ties at both ends of bothEnds min/max (preserving NUMERIC display scale)", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS nm");
  await both("CREATE TABLE nm (id INT PRIMARY KEY, d NUMERIC NOT NULL, tag INT NOT NULL)");
  await both("CREATE INDEX nm_d_tag ON nm (d, tag)");
  // OrderedPage must match the scan it replaces, including which tied NUMERIC display scale survives.
  // Index order visits (1, 1.00, 10) first for min and (4, 9.00, 20) first for max, whereas the
  // scan ends on (2, 1.000, 20) and (5, 9.000, 10), so both ends must append their ties.
  await both(
    "INSERT INTO nm VALUES (1, 1.00, 10), (2, 1.000, 20), (3, 5.00, 15), (4, 9.00, 20), (5, 9.000, 10)",
  );
  const sql = "SELECT min(d)::text AS lo, max(d)::text AS hi FROM nm";
  const page = await paged(sql, Infinity);
  const scan = await paged(sql, 0);
  const pgRow = (await pg.query<{ lo: string; hi: string }>(sql)).rows[0];
  expect(page.found).not.toBeUndefined();
  expect(page.found).not.toBeNull();
  expect(text(page.rows)).toEqual(text(scan.rows));
  expect(text(page.rows)).toEqual([["1.000", "9.000"]]);
  expect(Number(pgRow?.lo)).toBe(1);
  expect(Number(pgRow?.hi)).toBe(9);
});

it("retries index-range sizing under a tight cap when skipped for OrderedPage", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS tight_p");
  await both(
    "CREATE TABLE tight_p (id INT PRIMARY KEY, k INT NOT NULL, i INT NOT NULL, body TEXT NOT NULL)",
  );
  await both("CREATE INDEX tight_p_k_i ON tight_p (k, i)");
  // Segment 0 holds a 10 MiB row for k=1; Segment 1 holds tiny rows for k=2.
  // Under an 8 MiB cap, whole-table sizing exceeds budgetRoom so probePagedLookups must retry
  // and narrow sizing to Segment 1.
  await both("INSERT INTO tight_p VALUES (1, 1, 1, repeat('x', 10000000))");
  await core.harness.path.recycleLog();
  await both("INSERT INTO tight_p SELECT g + 10, 2, g, 'tiny' FROM generate_series(1, 40) AS s(g)");
  await core.harness.path.recycleLog();
  const sql = "SELECT id, body FROM tight_p WHERE k = 2 AND body <> 'z' ORDER BY i, id LIMIT 5";
  const res = await core.execute(sql, [], undefined, new Governor(8 * 1024 * 1024));
  if (!("batches" in res)) throw new Error("Expected rows");
  const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
  expect(text(oracleRows(res))).toEqual(text(expected));
});
