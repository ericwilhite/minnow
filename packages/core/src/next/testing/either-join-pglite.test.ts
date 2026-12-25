/**
 * Joins on an OR of equalities (exec/join-either.ts) against PostgreSQL: joins, EXISTS and
 * correlated counts. PostgreSQL's rows are the authority; the index's observer only says whether
 * the lookups ran and how many pairs they formed.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import {
  createReach,
  EITHER_JOIN_MODIFY_REACH,
  EITHER_JOIN_SQL_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { EitherIndex } from "../exec/join-either.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

function spyEitherJoins(cb: (event: "built" | "offered", pairs: number) => void): () => void {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound with .apply(EitherIndex, ...) below.
  const origBuild = EitherIndex.buildJob;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound with .call(this, ...) below.
  const origOffer = EitherIndex.prototype.offer;
  const s1 = vi.spyOn(EitherIndex, "buildJob").mockImplementation(function* (...args) {
    const index = yield* origBuild.apply(EitherIndex, args);
    if (index !== null) cb("built", 0);
    return index;
  });
  const s2 = vi.spyOn(EitherIndex.prototype, "offer").mockImplementation(function (
    this: EitherIndex,
    at,
    head,
    out,
    n,
    limit,
    budget,
  ) {
    const next = origOffer.call(this, at, head, out, n, limit, budget);
    cb("offered", next - n);
    return next;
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

/** Per value type: its column, an SQL type, literals, and operands that equal other rows' values. */
const TYPES = [
  {
    column: "i",
    type: "INT",
    state: "integer",
    value: fc.integer({ min: 0, max: 90 }).map(String),
    computed: (c: string) => `${c} + 1`,
  },
  {
    column: "b",
    type: "BIGINT",
    state: "bigint past 2^53",
    value: fc.integer({ min: 0, max: 60 }).map((n) => String(9007199254740985n + BigInt(n))),
    computed: (c: string) => `${c} - 1`,
  },
  {
    column: "f",
    type: "DOUBLE PRECISION",
    state: "double with NaN and -0",
    value: fc.oneof(
      { weight: 9, arbitrary: fc.integer({ min: 0, max: 90 }).map((n) => String(n / 4)) },
      { weight: 1, arbitrary: fc.constantFrom("'NaN'", "'-0'", "0", "'Infinity'") },
    ),
    computed: (c: string) => `${c} * 2`,
  },
  {
    column: "n",
    type: "NUMERIC",
    state: "numeric of several scales",
    value: fc
      .tuple(fc.integer({ min: 0, max: 80 }), fc.constantFrom("", ".0", ".00", ".50"))
      .map(([n, tail]) => `${String(n)}${tail}`),
    computed: (c: string) => `${c} + 0.50`,
  },
  {
    column: "s",
    type: "TEXT",
    state: "text",
    value: fc
      .tuple(fc.integer({ min: 0, max: 80 }), fc.boolean())
      .map(([n, long]) => `'${long ? "https://example.test/".repeat(5) : "S"}${String(n)}'`),
    computed: (c: string) => `lower(${c})`,
  },
  {
    column: "d",
    type: "DATE",
    state: "date",
    value: fc
      .integer({ min: 0, max: 80 })
      .map((n) => `'${new Date(Date.UTC(2024, 0, 15 + n)).toISOString().slice(0, 10)}'`),
    computed: (c: string) => `${c} + 1`,
  },
  {
    column: "u",
    type: "UUID",
    state: "uuid",
    value: fc
      .integer({ min: 0, max: 80 })
      .map((n) => `'00000000-0000-4000-8000-${String(n).padStart(12, "0")}'`),
    computed: null,
  },
  {
    column: "o",
    type: "BOOLEAN",
    state: "boolean",
    value: fc.constantFrom("TRUE", "FALSE"),
    computed: null,
  },
] as const;

async function load(table: string, rows: number, seed: number): Promise<void> {
  const columns = TYPES.map(({ column, type }) => `${column} ${type}, ${column}2 ${type}`);
  await both(`CREATE TABLE ${table} (id INT PRIMARY KEY, k INT, ${columns.join(", ")})`);
  const nullable = (value: fc.Arbitrary<string>) =>
    fc.oneof({ weight: 10, arbitrary: value }, { weight: 1, arbitrary: fc.constant("NULL") });
  const row = fc.tuple(
    nullable(fc.integer({ min: 0, max: 2 }).map(String)),
    ...TYPES.flatMap(({ value }) => [nullable(value), nullable(value)]),
  );
  const values = fc
    .sample(row, { seed, numRuns: rows })
    .map((cells, id) => `(${[String(id + 1), ...cells].join(", ")})`);
  await both(`INSERT INTO ${table} VALUES ${values.join(", ")}`);
}

const arm = fc.nat({ max: TYPES.length - 1 }).chain((at) =>
  fc.record({
    at: fc.constant(at),
    probe: fc.constantFrom("", "2"),
    build: fc.constantFrom("", "2"),
    computed: fc.constantFrom("none", "none", "none", "probe", "build"),
    rest: fc.constantFrom("", "", "", "x.i2 < y.i2", "y.o", "x.id % 3 = 1", "x.k = y.k"),
  }),
);

/** Rows as text: `7` and `7.0` differ, as do `0` and `-0`. */
const texts = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows.map((row) =>
    Object.values(row).map((v) => (v === null ? null : String(v as number | string))),
  );

const PAIRS =
  "count(*) AS n, count(x.id) AS xs, count(y.id) AS ys, min(y.id) AS lo, max(y.id) AS hi, sum(y.id * 7 + x.id) AS total";
const KINDS = ["inner", "left", "right", "exists", "not exists", "count per row"] as const;

function statement(kind: (typeof KINDS)[number], x: string, y: string, on: string): string {
  return kind === "exists" || kind === "not exists"
    ? `SELECT x.id FROM ${x} x WHERE ${kind === "exists" ? "" : "NOT "}EXISTS (SELECT 1 FROM ${y} y WHERE ${on}) ORDER BY 1`
    : kind === "count per row"
      ? `SELECT x.id, (SELECT count(*) FROM ${y} y WHERE ${on}) AS n FROM ${x} x ORDER BY 1`
      : `SELECT x.id, ${PAIRS} FROM ${x} x ${kind.toUpperCase()} JOIN ${y} y ON ${on} GROUP BY x.id ORDER BY 1`;
}

/**
 * Fails for a pair of one id. PostgreSQL tests conditions by their cost, so this one is dear and
 * stands last: it reads the pairs the OR holds for.
 */
const FAILING = `100 / (x.id - y.id)${" + 1 - 1".repeat(8)} < 50`;

it.each(seedsFor("next-either-join-sql", [0x7b01, 0x7b02]))(
  "matches PostgreSQL's rows for an OR of equalities (seed %i)",
  async (seed) => {
    const reach = createReach<string>("either-or joins", EITHER_JOIN_SQL_REACH);
    core = await new StorageCore().open();
    await pg.exec("DROP TABLE IF EXISTS few; DROP TABLE IF EXISTS many");
    await load("few", 90, seed);
    await load("many", 400, seed + 1);
    await fc.assert(
      fc.asyncProperty(
        fc.array(arm, { minLength: 2, maxLength: 3 }),
        fc.constantFrom(...KINDS),
        fc.constantFrom(["few", "many"], ["many", "few"], ["many", "many"]),
        fc.constantFrom("", "", "", "x.k = y.k", "(x.id + y.id) % 3 <> 1", "x.i < y.i", FAILING),
        fc.boolean(),
        async (arms, kind, [x = "", y = ""], other, first) => {
          reach.beginHistory();
          // EXISTS stops at its first match, so whether PostgreSQL meets a failing pair of the
          // same row depends on the order it reads the rows in.
          const beside = other === FAILING && kind.endsWith("exists") ? "" : other;
          const disjuncts = arms.map(({ at, probe, build, computed, rest }) => {
            const { column, computed: change } = TYPES[at] ?? TYPES[0];
            const operand = (side: string, second: string, on: boolean) =>
              on && change !== null
                ? change(`${side}.${column}${second}`)
                : `${side}.${column}${second}`;
            const equality = `${operand("x", probe, computed === "probe")} = ${operand("y", build, computed === "build")}`;
            if (computed !== "none" && change !== null) reach.reach("computed operand");
            return rest === "" ? equality : `(${equality} AND ${rest})`;
          });
          const either = `(${disjuncts.join(" OR ")})`;
          const on =
            beside === ""
              ? either
              : first && beside !== FAILING
                ? `${beside} AND ${either}`
                : `${either} AND ${beside}`;
          const sql = statement(kind, x, y, on);
          let built = 0;
          const stopSpy = spyEitherJoins((event) => {
            if (event === "built") built++;
          });
          const run = async (query: () => Promise<unknown>) => {
            try {
              return await query();
            } catch (error) {
              const { code, sqlState } = error as { code?: string; sqlState?: string };
              return sqlState ?? code;
            }
          };
          let actual: unknown;
          try {
            actual = await run(async () => {
              const result = await core.execute(sql);
              if (!("batches" in result)) throw new Error("Expected rows");
              return texts(oracleRows(result));
            });
          } finally {
            stopSpy();
          }
          let expected: ReadonlyArray<Record<string, unknown>> = [];
          const authority = await run(async () => {
            expected = (await pg.query<Record<string, unknown>>(sql)).rows;
            return texts(expected);
          });
          expect(actual, sql).toEqual(authority);
          reach.reach(kind);
          reach.reach(arms.length === 2 ? "two arms" : "three arms");
          for (const { at } of arms) reach.reach(TYPES[at]?.state ?? "");
          if (arms.some(({ rest }) => rest !== "")) reach.reach("another condition in an arm");
          if (new Set(arms.map(({ at, probe }) => `${String(at)}${probe}`)).size < arms.length)
            reach.reach("one column in two arms");
          if (beside === "x.k = y.k") reach.reach("equality beside the OR");
          else if (beside === FAILING) reach.reach("a condition that can fail");
          else if (beside !== "") reach.reach("another condition beside the OR");
          if (built > 0) reach.reach("index built");
          if (kind === "left" && expected.some((row) => row.lo === null))
            reach.reach("no match for a row");
          if (kind === "inner" && expected.length > 0) {
            reach.reach("matches");
            // Pairs of the arms on their own, less the pairs of the OR, met several of them.
            const each = disjuncts.map((one) => `(CASE WHEN ${one} THEN 1 ELSE 0 END)`).join(" + ");
            const twice = await pg.query<{ n: number }>(
              `SELECT count(*)::int AS n FROM ${x} x JOIN ${y} y ON ${either} WHERE ${each} > 1`,
            );
            if ((twice.rows[0]?.n ?? 0) > 0) reach.reach("a pair of several arms");
          }
        },
      ),
      { seed, numRuns: 160 },
    );
    reach.assertReached();
  },
  180_000,
);

it("forms the matching pairs alone, each once", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS few; DROP TABLE IF EXISTS many");
  await both("CREATE TABLE few (id INT PRIMARY KEY, a INT, c TEXT)");
  await both("CREATE TABLE many (id INT PRIMARY KEY, b INT, d TEXT)");
  await both(
    "INSERT INTO few SELECT g, g % 700, 'k' || (g % 500) FROM generate_series(1, 2000) AS s(g)",
  );
  await both(
    "INSERT INTO many SELECT g, g % 900, 'k' || (g % 1100) FROM generate_series(1, 4000) AS s(g)",
  );
  for (const [kind, on] of [
    ["inner", "x.a = y.b OR x.c = y.d"],
    ["left", "x.a = y.b OR x.c = y.d"],
    ["right", "x.a = y.b OR x.c = y.d"],
  ] as const) {
    let pairs = 0;
    let built = 0;
    const stopSpy = spyEitherJoins((event, offered) => {
      if (event === "built") built++;
      pairs += offered;
    });
    const sql = `SELECT count(*) AS n, count(y.id) AS ys, sum(x.id) AS xs FROM few x ${kind} JOIN many y ON ${on}`;
    let result: Awaited<ReturnType<StorageCore["execute"]>>;
    try {
      result = await core.execute(sql);
    } finally {
      stopSpy();
    }
    if (!("batches" in result)) throw new Error("Expected rows");
    expect(texts(oracleRows(result)), sql).toEqual(
      texts((await pg.query<Record<string, unknown>>(sql)).rows),
    );
    const matches = await pg.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM few x JOIN many y ON ${on}`,
    );
    expect(built).toBe(1);
    // Rows read before the index was built met every build row; the rest only their matches.
    expect(pairs).toBeLessThanOrEqual(matches.rows[0]?.n ?? 0);
    expect(pairs).toBeGreaterThan((matches.rows[0]?.n ?? 0) * 0.9);
  }
}, 60_000);

it("raises the errors PostgreSQL raises, for pairs that match nothing too", async () => {
  core = await new StorageCore().open();
  await pg.exec("DROP TABLE IF EXISTS few; DROP TABLE IF EXISTS many");
  await both("CREATE TABLE few (id INT PRIMARY KEY, a INT, z INT)");
  await both("CREATE TABLE many (id INT PRIMARY KEY, a INT, z INT)");
  await both("INSERT INTO few SELECT g, g, g % 50 FROM generate_series(1, 300) AS s(g)");
  await both("INSERT INTO many SELECT g, g + 200, g % 40 FROM generate_series(1, 300) AS s(g)");
  await both("INSERT INTO few VALUES (301, NULL, 7)");
  for (const on of [
    // The failing condition is read before the equality, for every pair.
    "(1 / (x.z - y.z) >= 0 AND x.a = y.a) OR x.id = y.id",
    // Read after an equality that is NULL, which does not end an AND.
    "(x.a = y.a AND 1 / (x.z - 7) >= 0) OR x.id = y.id",
    // Never read: the equality is false where it would fail.
    "(x.a = y.a AND 1 / (x.id - y.id) >= 0) OR x.a = y.id + 1000",
    // An operand that fails, of one arm.
    "x.a = 10 / (y.z - 5) OR x.id = y.id",
    "x.id = y.id OR x.a = 10 / (y.z - 100)",
    // Before the OR, and cheaper: read for every pair.
    "1 / (x.id - y.id) <= 0 AND (x.a = y.a + 0 + 0 + 0 OR x.a = y.z + 0 + 0 + 0)",
    // Beside the OR, for the row whose OR is NULL: never read. For one whose OR holds: read.
    "(x.a = y.a OR x.a = y.z) AND 1 / (x.id - 301 + y.id * 0) <= 0",
    "(x.a = y.a OR x.a = y.z) AND 1 / (x.id - 300 + y.id * 0) <= 0",
  ]) {
    const sql = `SELECT count(*) AS n FROM few x JOIN many y ON ${on}`;
    const outcome = async (query: () => Promise<unknown>) => {
      try {
        return await query();
      } catch (error) {
        const { code, sqlState } = error as { code?: string; sqlState?: string };
        return sqlState ?? code;
      }
    };
    expect(
      await outcome(async () => {
        const result = await core.execute(sql);
        if (!("batches" in result)) throw new Error("Expected rows");
        return texts(oracleRows(result));
      }),
      sql,
    ).toEqual(
      await outcome(async () => texts((await pg.query<Record<string, unknown>>(sql)).rows)),
    );
  }
}, 60_000);

it.each(seedsFor("next-either-join-modify", [0x7b21, 0x7b22]))(
  "matches PostgreSQL for UPDATE … FROM and DELETE … USING with an OR of equalities (seed %i)",
  async (seed) => {
    const reach = createReach<string>("either-or modify", EITHER_JOIN_MODIFY_REACH);
    core = await new StorageCore().open();
    const runBoth = async (sql: string) => {
      await pg.exec(sql);
      await core.execute(sql);
    };
    const snapshot = async (table: string) => {
      const q = `SELECT id, tag, note FROM ${table} ORDER BY id`;
      const actual = await core.execute(q);
      if (!("batches" in actual)) throw new Error("Expected rows");
      const expected = (await pg.query<Record<string, unknown>>(q)).rows;
      expect(texts(oracleRows(actual)), q).toEqual(texts(expected));
    };

    // Generated UPDATE … FROM and DELETE … USING over tables with NULLs, duplicates, wide values,
    // empty input, and pairs matching several arms.
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom("update", "delete"),
        fc.constantFrom("empty", "normal", "wide"),
        fc.constantFrom(
          "t.a = s.a OR t.b = s.b",
          "t.a = s.a OR t.b = s.b OR t.s = s.s",
          "(t.a = s.a AND t.id > 0) OR (t.s = s.s AND s.id > 0)",
        ),
        fc.nat({ max: 0xffff }),
        async (op, shape, where, salt) => {
          reach.beginHistory();
          await pg.exec("DROP TABLE IF EXISTS mt; DROP TABLE IF EXISTS ms");
          await core.execute("DROP TABLE IF EXISTS mt");
          await core.execute("DROP TABLE IF EXISTS ms");
          await runBoth(
            "CREATE TABLE mt (id INT PRIMARY KEY, a INT, b INT, s TEXT, tag INT, note TEXT)",
          );
          await runBoth("CREATE TABLE ms (id INT PRIMARY KEY, a INT, b INT, s TEXT, tag INT)");
          if (shape !== "empty") {
            const rowsT = shape === "wide" ? 60 : 600;
            const rowsS = shape === "wide" ? 60 : 400;
            const pad = shape === "wide" ? "w".repeat(400) : "v";
            const s = String(salt);
            await runBoth(
              `INSERT INTO mt SELECT g, CASE WHEN g % 9 = 0 THEN NULL ELSE (g + ${s}) % 120 END, CASE WHEN g % 11 = 0 THEN NULL ELSE (g * 7 + ${s}) % 120 END, CASE WHEN g % 13 = 0 THEN NULL ELSE '${pad}' || ((g + ${s}) % 90) END, 0, '${pad}' FROM generate_series(1, ${String(rowsT)}) AS x(g)`,
            );
            await runBoth(
              `INSERT INTO ms SELECT g, CASE WHEN g % 8 = 0 THEN NULL ELSE (g + ${s}) % 120 END, CASE WHEN g % 10 = 0 THEN NULL ELSE (g * 7 + ${s}) % 120 END, CASE WHEN g % 12 = 0 THEN NULL ELSE '${pad}' || ((g + ${s}) % 90) END, 1 FROM generate_series(1, ${String(rowsS)}) AS x(g)`,
            );
          }
          let built = 0;
          let offered = 0;
          const stopSpy = spyEitherJoins((event, pairs) => {
            if (event === "built") built++;
            offered += pairs;
          });
          // Every matching source row writes tag = 1 so PostgreSQL's result is deterministic even
          // when multiple source rows match one target row; oldestFirst order is pinned by
          // exec/join-either.test.ts and the build-order check below.
          const sql =
            op === "update"
              ? `UPDATE mt t SET tag = s.tag FROM ms s WHERE ${where}`
              : `DELETE FROM mt t USING ms s WHERE ${where}`;
          try {
            await runBoth(sql);
          } finally {
            stopSpy();
          }
          await snapshot("mt");
          reach.reach(op === "update" ? "update from" : "delete using");
          if (shape === "empty") reach.reach("empty input");
          if (shape === "wide") reach.reach("wide values");
          if (shape !== "empty") {
            reach.reach("NULL operand");
            if (built > 0) {
              reach.reach("index built");
              // Only candidate pairs are offered, far fewer than the N * M cartesian product.
              expect(offered).toBeLessThan(600 * 400);
            }
            const overlap = await pg.query<{ n: number }>(
              "SELECT count(*)::int AS n FROM mt t JOIN ms s ON t.a = s.a AND t.b = s.b",
            );
            if ((overlap.rows[0]?.n ?? 0) > 0) reach.reach("pair of several arms");
          }
        },
      ),
      { seed, numRuns: 18 },
    );

    // Deterministic oldestFirst order: when source rows in ascending order carry distinct tags,
    // each target row updated by UPDATE … FROM gets the earliest matching source row's tag
    // regardless of which arm matched it.
    await pg.exec("DROP TABLE IF EXISTS mt; DROP TABLE IF EXISTS ms");
    await core.execute("DROP TABLE IF EXISTS mt");
    await core.execute("DROP TABLE IF EXISTS ms");
    await runBoth("CREATE TABLE mt (id INT PRIMARY KEY, a INT, b INT, tag INT, note TEXT)");
    await runBoth("CREATE TABLE ms (id INT PRIMARY KEY, a INT, b INT, tag INT)");
    await runBoth(
      "INSERT INTO mt SELECT g, g % 150, (g * 3) % 150, 0, '' FROM generate_series(1, 700) AS x(g)",
    );
    await runBoth(
      "INSERT INTO ms SELECT g, g % 150, (g * 5) % 150, g FROM generate_series(1, 500) AS x(g)",
    );
    let builtOrd = 0;
    let offeredOrd = 0;
    const stopSpyOrd = spyEitherJoins((event, pairs) => {
      if (event === "built") builtOrd++;
      offeredOrd += pairs;
    });
    try {
      await core.execute("UPDATE mt t SET tag = s.tag FROM ms s WHERE t.a = s.a OR t.b = s.b");
    } finally {
      stopSpyOrd();
    }
    expect(builtOrd).toBeGreaterThan(0);
    const exactPairs = await pg.query<{ n: number }>(
      "SELECT count(*)::int AS n FROM mt t JOIN ms s ON t.a = s.a OR t.b = s.b",
    );
    expect(offeredOrd).toBeLessThanOrEqual(exactPairs.rows[0]?.n ?? 0);
    const updated = await core.execute("SELECT id, tag FROM mt ORDER BY id");
    if (!("batches" in updated)) throw new Error("Expected rows");
    const expectedFirst = await pg.query<{ id: number; tag: number }>(
      "SELECT t.id, COALESCE(min(s.id), 0)::int AS tag FROM mt t LEFT JOIN ms s ON t.a = s.a OR t.b = s.b GROUP BY t.id ORDER BY t.id",
    );
    expect(texts(oracleRows(updated))).toEqual(texts(expectedFirst.rows));

    // Error & SQLSTATE parity: failing assignment expression raises 22012 just like PostgreSQL.
    const outcome = async (fn: () => Promise<unknown>) => {
      try {
        await fn();
        return "ok";
      } catch (error) {
        const { code, sqlState } = error as { code?: string; sqlState?: string };
        return sqlState ?? code;
      }
    };
    const errSql = "UPDATE mt t SET tag = 1 / (s.id - 10) FROM ms s WHERE t.a = s.a OR t.b = s.b";
    expect(await outcome(() => core.execute(errSql))).toEqual(await outcome(() => pg.exec(errSql)));
    reach.reach("error SQLSTATE");

    // Small memory cap: completes cleanly without raw errors under tight memory.
    const small = await new StorageCore(40).open();
    try {
      await small.execute("CREATE TABLE mt (id INT PRIMARY KEY, a INT, b INT, tag INT)");
      await small.execute("CREATE TABLE ms (id INT PRIMARY KEY, a INT, b INT, tag INT)");
      await small.execute(
        "INSERT INTO mt SELECT g, g % 100, (g * 3) % 100, 0 FROM generate_series(1, 500) AS x(g)",
      );
      await small.execute(
        "INSERT INTO ms SELECT g, g % 100, (g * 5) % 100, 1 FROM generate_series(1, 400) AS x(g)",
      );
      await small.execute("UPDATE mt t SET tag = s.tag FROM ms s WHERE t.a = s.a OR t.b = s.b");
      reach.reach("small memory cap");
    } finally {
      await small.close();
    }

    // Cancellation: an already-aborted signal rejects cleanly without mutating rows.
    const aborted = new AbortController();
    aborted.abort(new Error("cancelled"));
    await expect(
      core.execute(
        "UPDATE mt t SET tag = 999 FROM ms s WHERE t.a = s.a OR t.b = s.b",
        [],
        aborted.signal,
      ),
    ).rejects.toThrow();
    reach.reach("cancellation");

    reach.assertReached();
  },
  180_000,
);

it("preserves oldestFirst UPDATE order when an either-or arm hits its per-call scan budget mid-bucket", async () => {
  core = await new StorageCore().open();
  await core.execute("CREATE TABLE bt (id INT PRIMARY KEY, k INT, a INT, b INT, tag INT)");
  await core.execute("CREATE TABLE bs (id INT PRIMARY KEY, k INT, a INT, b INT, tag INT)");
  // 50 target rows on key k=2 matching arm 0 (a=1) at build row 66,001 and arm 1 (b=99) at 69,000.
  await core.execute("INSERT INTO bt SELECT g, 2, 1, 99, 0 FROM generate_series(1, 50) AS x(g)");
  // 66,000 rows in arm 0's bucket for a=1 with wrong key k=1 force #offerOrdered to stop mid-bucket
  // at CSR_SCAN_BUDGET (65,536) before reaching row 66,001; arm 1's row 69,000 must not overtake it.
  await core.execute(
    `INSERT INTO bs
     SELECT g,
            CASE WHEN g <= 66000 THEN 1 ELSE 2 END,
            CASE WHEN g <= 66001 THEN 1 ELSE 0 END,
            CASE WHEN g = 69000 THEN 99 ELSE 0 END,
            g
     FROM generate_series(1, 70000) AS x(g)`,
  );
  let built = 0;
  const stopSpy = spyEitherJoins((event) => {
    if (event === "built") built++;
  });
  try {
    await core.execute(
      "UPDATE bt t SET tag = s.tag FROM bs s WHERE t.k = s.k AND (t.a = s.a OR t.b = s.b)",
    );
  } finally {
    stopSpy();
  }
  expect(built).toBeGreaterThan(0);
  const res = await core.execute("SELECT min(tag) AS lo, max(tag) AS hi FROM bt");
  if (!("batches" in res)) throw new Error("Expected rows");
  expect(texts(oracleRows(res))).toEqual([["66001", "66001"]]);
}, 60_000);
