/**
 * Range joins (exec/join-range.ts) against PostgreSQL: joins, EXISTS and correlated counts whose
 * conditions bound one side's value by the other's. PostgreSQL's rows are the authority; the
 * index's own observer only says which path answered.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, NEAREST_ROWS_REACH, RANGE_JOIN_SQL_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { RangeIndex, type JoinRange } from "../exec/join-range.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

function spyRangeJoins(
  cb: (event: "built" | "exact" | "narrowed", range: JoinRange) => void,
): () => void {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound with .apply(RangeIndex, ...) below.
  const origBuild = RangeIndex.buildJob;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound with .apply(this, ...) below.
  const origLocate = RangeIndex.prototype.locate;
  const s1 = vi.spyOn(RangeIndex, "buildJob").mockImplementation(function* (...args) {
    const index = yield* origBuild.apply(RangeIndex, args);
    if (index !== null) cb("built", index.range);
    return index;
  });
  const s2 = vi.spyOn(RangeIndex.prototype, "locate").mockImplementation(function (
    this: RangeIndex,
    ...args
  ) {
    const exact = origLocate.apply(this, args);
    cb(exact ? "exact" : "narrowed", this.range);
    return exact;
  });
  return () => {
    s1.mockRestore();
    s2.mockRestore();
  };
}

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  await pg.exec("SET TIME ZONE 'UTC'");
}, 60_000);
afterEach(async () => {
  vi.restoreAllMocks();
  await core.close();
});
afterAll(async () => {
  await pg.close();
});

async function both(sql: string): Promise<void> {
  await pg.exec(sql);
  await core.execute(sql);
}

/** `hours` after 2024-01-15, as text. */
const at = (hours: number) => new Date(Date.UTC(2024, 0, 15, hours)).toISOString();

const COLUMNS =
  "id INT PRIMARY KEY, k INT, i INT, i2 INT, b BIGINT, b2 BIGINT, f DOUBLE PRECISION, f2 DOUBLE PRECISION, n NUMERIC(12,2), n2 NUMERIC(12,2), w NUMERIC, w2 NUMERIC, d DATE, d2 DATE, t TIMESTAMPTZ, t2 TIMESTAMPTZ";

/** Per value type: its columns, a literal generator, an offset, and the reach it stands for. */
const TYPES = [
  {
    column: "i",
    state: "integer",
    value: fc.integer({ min: -60, max: 60 }).map(String),
    offset: fc.integer({ min: -9, max: 9 }).map((n) => `+ (${String(n)})`),
  },
  {
    column: "b",
    state: "bigint past 2^53",
    value: fc.oneof(
      fc.integer({ min: 0, max: 12 }).map((n) => String(9007199254740985n + BigInt(n))),
      fc.integer({ min: 0, max: 12 }).map((n) => String(-9007199254740985n - BigInt(n))),
    ),
    offset: fc.integer({ min: -3, max: 3 }).map((n) => `+ (${String(n)})`),
  },
  {
    column: "f",
    state: "double with NaN and infinity",
    value: fc.oneof(
      { weight: 9, arbitrary: fc.integer({ min: -20, max: 20 }).map((n) => String(n / 4)) },
      { weight: 1, arbitrary: fc.constantFrom("'NaN'", "'Infinity'", "'-Infinity'", "'-0'") },
    ),
    offset: fc.constantFrom("+ 0.5", "- 1.25", "* 2"),
  },
  {
    column: "n",
    state: "numeric",
    value: fc.integer({ min: -900, max: 900 }).map((n) => String(n / 100)),
    offset: fc.constantFrom("+ 0.05", "- 1", "+ 0.005"),
  },
  {
    column: "w",
    state: "numeric past 15 digits",
    value: fc.oneof(
      fc.integer({ min: 0, max: 20 }).map((n) => `12345678901234567890.${String(n)}`),
      fc.integer({ min: 0, max: 20 }).map((n) => `0.1000000000000000000${String(n)}`),
      fc.constantFrom("'NaN'", "7", "7.0", "-7.000"),
    ),
    offset: fc.constantFrom("+ 0.00000000000000000001", "- 0.1"),
  },
  {
    column: "d",
    state: "date",
    value: fc.integer({ min: 0, max: 80 }).map((n) => `'${at(n * 24).slice(0, 10)}'`),
    offset: fc.integer({ min: -9, max: 9 }).map((n) => `+ ${String(n)}`),
  },
  {
    column: "t",
    state: "timestamptz with infinity",
    value: fc.oneof(
      {
        weight: 12,
        arbitrary: fc.integer({ min: 0, max: 400 }).map((n) => `'${at(n * 3)}'`),
      },
      { weight: 1, arbitrary: fc.constantFrom("'infinity'", "'-infinity'") },
    ),
    offset: fc.constantFrom(
      "+ INTERVAL '1 day'",
      "- INTERVAL '1 month'",
      "+ INTERVAL '90 minutes'",
    ),
  },
] as const;

async function load(table: string, rows: number, seed: number): Promise<void> {
  await both(`CREATE TABLE ${table} (${COLUMNS})`);
  const nullable = (value: fc.Arbitrary<string>) =>
    fc.oneof({ weight: 14, arbitrary: value }, { weight: 1, arbitrary: fc.constant("NULL") });
  const row = fc.tuple(
    nullable(fc.integer({ min: 0, max: 1 }).map(String)),
    ...TYPES.flatMap(({ value }) => [nullable(value), nullable(value)]),
  );
  const values = fc
    .sample(row, { seed, numRuns: rows })
    .map((cells, id) => `(${[String(id + 1), ...cells].join(", ")})`);
  await both(`INSERT INTO ${table} VALUES ${values.join(", ")}`);
}

const compare = fc.constantFrom("<", "<=", ">", ">=");
const condition = fc.nat({ max: TYPES.length - 1 }).chain((at) => {
  const { column, offset } = TYPES[at] ?? TYPES[0];
  const probe = fc.tuple(fc.constantFrom(column, `${column}2`), fc.option(offset, { nil: "" }));
  return fc.record({
    type: fc.constant(at),
    cmp: compare,
    build: probe,
    probe,
    shape: fc.constantFrom("one", "between", "stab", "one"),
    second: probe,
    key: fc.boolean(),
    rest: fc.boolean(),
  });
});

it.each(seedsFor("next-range-join-sql", [0x7a01, 0x7a02]))(
  "matches PostgreSQL's rows for range conditions (seed %i)",
  async (seed) => {
    const reach = createReach<string>("range joins", RANGE_JOIN_SQL_REACH);
    core = await new StorageCore().open();
    await pg.exec("DROP TABLE IF EXISTS few; DROP TABLE IF EXISTS many");
    await load("few", 90, seed);
    await load("many", 400, seed + 1);
    await fc.assert(
      fc.asyncProperty(
        condition,
        fc.constantFrom("inner", "left", "right", "exists", "not exists", "count per row"),
        fc.constantFrom(["few", "many"], ["many", "few"], ["many", "many"]),
        fc.boolean(),
        async (c, kind, [x = "", y = ""], guarded) => {
          reach.beginHistory();
          const side = (alias: string, [column, offset]: readonly [string, string]) =>
            offset === "" ? `${alias}.${column}` : `${alias}.${column} ${offset}`;
          const conjuncts =
            c.shape === "between"
              ? [`${side("y", c.build)} BETWEEN ${side("x", c.probe)} AND ${side("x", c.second)}`]
              : c.shape === "stab"
                ? [`${side("x", c.probe)} BETWEEN ${side("y", c.build)} AND ${side("y", c.second)}`]
                : [`${side("y", c.build)} ${c.cmp} ${side("x", c.probe)}`];
          if (c.key) conjuncts.unshift("x.k = y.k");
          if (c.rest) conjuncts.push("(x.id + y.id) % 3 <> 1");
          // Fails for the pairs whose bound is NULL, which PostgreSQL has dropped by then: it tests
          // conditions by their cost, and this one costs the most.
          if (guarded)
            conjuncts.push(
              `100 / CASE WHEN y.${c.build[0]} IS NULL OR x.${c.probe[0]} IS NULL THEN 0 ELSE 1 END + 1 - 1 + 1 - 1 > 0`,
            );
          const on = conjuncts.join(" AND ");
          const pairs = `count(*) AS n, count(x.id) AS xs, count(y.id) AS ys, min(y.id) AS lo, max(y.id) AS hi, sum(y.id * 7 + x.id) AS total`;
          const sql =
            kind === "exists" || kind === "not exists"
              ? `SELECT x.id FROM ${x} x WHERE ${kind === "exists" ? "" : "NOT "}EXISTS (SELECT 1 FROM ${y} y WHERE ${on}) ORDER BY 1`
              : kind === "count per row"
                ? `SELECT x.id, (SELECT count(*) FROM ${y} y WHERE ${on}) AS n FROM ${x} x ORDER BY 1`
                : `SELECT x.id, ${pairs} FROM ${x} x ${kind.toUpperCase()} JOIN ${y} y ON ${on} GROUP BY x.id ORDER BY 1`;
          const stopSpy = spyRangeJoins((event) => {
            reach.reach(
              event === "built"
                ? "index built"
                : event === "exact"
                  ? "exact runs"
                  : "narrowed runs",
            );
          });
          let result: Awaited<ReturnType<StorageCore["execute"]>>;
          try {
            result = await core.execute(sql);
          } finally {
            stopSpy();
          }
          if (!("batches" in result)) throw new Error("Expected rows");
          const text = (rows: ReadonlyArray<Record<string, unknown>>) =>
            rows.map((row) =>
              Object.values(row).map((v) => (v === null ? null : String(v as number | string))),
            );
          const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
          expect(text(oracleRows(result)), sql).toEqual(text(expected));
          reach.reach(kind);
          reach.reach(TYPES[c.type]?.state ?? "");
          reach.reach(
            c.shape === "one"
              ? "one bound"
              : c.shape === "stab"
                ? "bounds on two values"
                : "both bounds on one value",
          );
          if (c.key) reach.reach("equality too");
          if (c.rest) reach.reach("another condition");
          if (guarded) reach.reach("a condition that fails beside NULL");
          if (c.build[1] !== "") reach.reach("computed build side");
          if (c.probe[1] !== "") reach.reach("computed probe side");
          if (kind === "left" && expected.some((row) => row.lo === null))
            reach.reach("no match for a row");
          if (kind === "inner" && expected.length > 0) reach.reach("matches");
        },
      ),
      { seed, numRuns: 140 },
    );
    reach.assertReached();
  },
  180_000,
);

/** Rows as text. Which of several equal extremes comes back (`0` or `-0`, `7` or `7.0`) is open. */
const texts = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows.map((row) =>
    Object.values(row).map((v) =>
      v === null
        ? null
        : String(v as number | string)
            .replace(/^(-?\d+)\.0+$/, "$1")
            .replace(/^(-?\d+\.\d*[1-9])0+$/, "$1")
            .replace(/^-0$/, "0"),
    ),
  );

it.each(seedsFor("next-nearest-rows", [0x7a21, 0x7a22]))(
  "matches PostgreSQL's nearest rows (seed %i)",
  async (seed) => {
    const reach = createReach<string>("nearest rows", NEAREST_ROWS_REACH);
    core = await new StorageCore().open();
    await pg.exec("DROP TABLE IF EXISTS few; DROP TABLE IF EXISTS many");
    await load("few", 90, seed);
    await load("many", 400, seed + 1);
    const shapes = [
      "scalar",
      "min",
      "max",
      "min and max",
      "row_number",
      "rank",
      "row_number by another value first",
      "by group",
      "by the other side's group",
      "row_number after the shared key",
      "row_number per joined key",
    ] as const;
    await fc.assert(
      fc.asyncProperty(
        condition,
        fc.constantFrom(...shapes),
        fc.constantFrom("ASC", "DESC"),
        fc.integer({ min: 1, max: 4 }),
        fc.constantFrom(["few", "many"], ["many", "few"], ["many", "many"]),
        fc.boolean(),
        async (c, shape, direction, rows, [x = "", y = ""], left) => {
          reach.beginHistory();
          const value = `y.${c.build[0]}`;
          const probe = `x.${c.probe[0]}${c.probe[1] === "" ? "" : ` ${c.probe[1]}`}`;
          const conjuncts = [`${value} ${c.cmp} ${probe}`];
          if (c.key) conjuncts.unshift("x.k = y.k");
          // A condition the sorted index does not decide: the ends of its runs may be refused.
          if (c.rest) conjuncts.push("(x.id + y.id) % 3 <> 1");
          const on = conjuncts.join(" AND ");
          const join = `FROM ${x} x ${left ? "LEFT " : ""}JOIN ${y} y ON ${on}`;
          const ranked = (fn: string, order: string, first = "", per = "x.id") =>
            `SELECT xid, yid, rn FROM (SELECT x.id AS xid, y.id AS yid, ${fn}() OVER (PARTITION BY ${per} ORDER BY ${first}${value} ${direction}${order}) AS rn ${join}) q WHERE rn <= ${String(rows)} ORDER BY 1, 3, 2`;
          const sql =
            shape === "scalar"
              ? `SELECT x.id, (SELECT y.id FROM ${y} y WHERE ${on} ORDER BY ${value} ${direction}, y.id LIMIT 1) AS near FROM ${x} x ORDER BY 1`
              : shape === "min" || shape === "max"
                ? `SELECT x.id, (SELECT ${shape}(${value}) FROM ${y} y WHERE ${on})::text AS near FROM ${x} x ORDER BY 1`
                : shape === "min and max"
                  ? `SELECT x.id, min(${value})::text AS lo, max(${value})::text AS hi ${join} GROUP BY x.id ORDER BY 1`
                  : shape === "by group" || shape === "by the other side's group"
                    ? `SELECT ${shape === "by group" ? "x" : "y"}.k, ${direction === "ASC" ? "min" : "max"}(${value})::text AS near ${join} GROUP BY 1 ORDER BY 1`
                    : shape === "rank"
                      ? ranked("rank", "")
                      : shape === "row_number by another value first"
                        ? ranked("row_number", ", y.id", "y.id % 3, ")
                        : shape === "row_number after the shared key"
                          ? ranked("row_number", ", y.id", "y.k, ")
                          : shape === "row_number per joined key"
                            ? ranked("row_number", ", y.id", "", "y.k, x.id")
                            : ranked("row_number", ", y.id");
          const ends = { kept: false };
          const stopSpy = spyRangeJoins((event, range) => {
            if (event === "exact" && range.nearest !== null) ends.kept = true;
          });
          let result: Awaited<ReturnType<StorageCore["execute"]>>;
          try {
            result = await core.execute(sql);
          } finally {
            stopSpy();
          }
          if (!("batches" in result)) throw new Error("Expected rows");
          const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
          expect(texts(oracleRows(result)), sql).toEqual(texts(expected));
          reach.reach(shape);
          reach.reach(direction);
          if (ends.kept) {
            reach.reach("ends kept");
            reach.reach(c.key ? "ends kept per key" : "ends kept without a key");
            if (left) reach.reach("ends kept on a left join");
            if (shape === "row_number after the shared key")
              reach.reach("ends kept after the shared key");
            if (shape === "row_number per joined key") reach.reach("ends kept per joined key");
            if (rows > 1 && (shape === "rank" || shape === "row_number"))
              reach.reach("several rows kept");
          }
          if (c.rest) reach.reach("another condition");
          if (shape === "rank" && expected.length > rows && ends.kept) reach.reach("ties");
        },
      ),
      { seed, numRuns: 160 },
    );
    reach.assertReached();
  },
  180_000,
);

it("keeps every pair where the sorted side makes the groups", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS few; DROP TABLE IF EXISTS many");
  await both("CREATE TABLE few (id INT PRIMARY KEY, i INT)");
  await both("CREATE TABLE many (id INT PRIMARY KEY, k INT, i INT)");
  // Rows without a match until the index is built, then three values: the rows nearest to those
  // are of a few groups only.
  await both(
    "INSERT INTO few SELECT g, CASE WHEN g <= 900 THEN 500 ELSE 10 * (g % 3) END FROM generate_series(1, 1200) AS s(g)",
  );
  await both("INSERT INTO many SELECT g, g % 7, g % 90 FROM generate_series(1, 500) AS s(g)");
  const sql =
    "SELECT y.k, min(y.i) AS near FROM few x LEFT JOIN many y ON y.i > x.i GROUP BY y.k ORDER BY 1";
  let located = 0;
  const stopSpy = spyRangeJoins((event) => {
    if (event === "exact") located++;
  });
  let result: Awaited<ReturnType<StorageCore["execute"]>>;
  try {
    result = await core.execute(sql);
  } finally {
    stopSpy();
  }
  if (!("batches" in result)) throw new Error("Expected rows");
  const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
  expect(texts(oracleRows(result))).toEqual(texts(expected));
  expect(located).toBeGreaterThan(0);
}, 60_000);

it("evaluates no operand PostgreSQL would not", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS few; DROP TABLE IF EXISTS many");
  await both("CREATE TABLE few (id INT PRIMARY KEY, z INT)");
  await both("CREATE TABLE many (id INT PRIMARY KEY, i INT)");
  await both("INSERT INTO few SELECT g, g % 5 FROM generate_series(1, 40) AS s(g)");
  await both("INSERT INTO many SELECT g, g % 97 FROM generate_series(1, 500) AS s(g)");
  const text = (rows: readonly unknown[]) =>
    rows.map((row) => String(Object.values(row as object)));
  const matches = async (sql: string) => {
    const result = await core.execute(sql);
    if (!("batches" in result)) throw new Error("Expected rows");
    expect(text(oracleRows(result)), sql).toEqual(text((await pg.query(sql)).rows));
  };
  // The guard keeps 100 / 0 from being evaluated, though the index would want every operand.
  await matches(
    "SELECT x.id, count(y.id) FROM few x LEFT JOIN many y ON x.z <> 0 AND y.i < 100 / x.z GROUP BY x.id ORDER BY 1",
  );
  // A lazy subquery in an operand.
  await matches(
    "SELECT x.id, count(y.id) FROM few x LEFT JOIN many y ON y.i > x.z + (SELECT max(id) FROM few) GROUP BY x.id ORDER BY 1",
  );
  // An operand that does fail fails the statement.
  await expect(
    core.execute("SELECT count(*) FROM few x LEFT JOIN many y ON y.i < 100 / x.z"),
  ).rejects.toMatchObject({ sqlState: "22012" });
  await expect(
    pg.query("SELECT count(*) FROM few x LEFT JOIN many y ON y.i < 100 / x.z"),
  ).rejects.toMatchObject({ code: "22012" });
}, 60_000);
