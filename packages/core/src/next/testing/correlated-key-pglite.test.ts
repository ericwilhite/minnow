/**
 * Correlated subqueries whose key is an expression over the outer row, against PostgreSQL.
 *
 * The rewrites in `engine/optimizer.ts` move the outer side of a correlated condition out of its
 * subquery and compute it again over the distinct outer rows. That is right only when the key
 * keeps its value there, and when it cannot fail for an outer row that never reaches the
 * subquery. A key that lost its value matched nothing: counts were 0, and a DELETE that kept the
 * rows with a match removed every row. So every case here also runs as the condition or the new
 * value of a DELETE and an UPDATE, and the table left behind is compared.
 *
 * PostgreSQL's rows and SQLSTATEs are the authority.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { CORRELATED_KEY_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";

type State = (typeof CORRELATED_KEY_REACH)[number];

let pg: PGlite;
let db: MinnowDatabase;

const SETUP = [
  "CREATE TABLE t (id INT PRIMARY KEY, k INT, a INT, b BIGINT, n NUMERIC, s TEXT)",
  "CREATE TABLE q (id INT PRIMARY KEY, k INT, a INT, s TEXT)",
  "CREATE TABLE w (id INT PRIMARY KEY, k INT)",
  "CREATE TABLE nothing (id INT PRIMARY KEY, k INT, a INT, s TEXT)",
  `INSERT INTO t SELECT g, g % 4, (g * 7) % 10, g % 3, (g % 4) * 1.0, 'X' || (g % 5)
     FROM generate_series(1, 12) g`,
  "INSERT INTO q SELECT g, g % 5, (g * 3) % 11, 'x' || (g % 6) FROM generate_series(1, 40) g",
  "INSERT INTO w SELECT g, g % 7 FROM generate_series(1, 30) g",
  "INSERT INTO t VALUES (13, NULL, NULL, NULL, NULL, NULL), (14, NULL, 3, 1, 2.0, 'x1')",
  "INSERT INTO q VALUES (41, NULL, NULL, NULL), (42, NULL, 4, 'x2')",
  "CREATE TABLE d (id INT PRIMARY KEY, k INT, a INT, b BIGINT, n NUMERIC, s TEXT)",
];

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of SETUP) await both(sql);
}, 60_000);
afterAll(async () => {
  await db.close();
  await pg.close();
});

async function both(sql: string): Promise<void> {
  await pg.exec(sql);
  await db.execute(sql);
}

const cell = (value: unknown): string =>
  typeof value === "string"
    ? value
    : JSON.stringify(value ?? null, (_, inner: unknown) =>
        typeof inner === "bigint" ? Number(inner) : inner,
      );

/** Sorted rows, or the SQLSTATE of the refusal. */
async function outcome(rows: () => Promise<string[]>): Promise<string[] | string> {
  try {
    return (await rows()).sort();
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    return state;
  }
}
const inMinnow = (sql: string, params: readonly number[]) =>
  outcome(async () => {
    const result = await db.execute(sql, params);
    return Array.from({ length: result.rowCount }, (_, row) =>
      result.columns.map((_, column) => cell(resultCell(result, row, column))).join("|"),
    );
  });
const inPostgres = (sql: string, params: readonly number[]) =>
  outcome(async () =>
    (await pg.query<unknown[]>(sql, [...params], { rowMode: "array" })).rows.map((row) =>
      row.map(cell).join("|"),
    ),
  );

async function matches(sql: string, params: readonly number[] = []): Promise<string[] | string> {
  const expected = await inPostgres(sql, params);
  expect(await inMinnow(sql, params), sql).toEqual(expected);
  return expected;
}

/** One outer key: its text over the outer row `o`, the inner column it meets, and its reach. */
interface Key {
  readonly sql: string;
  readonly inner: string;
  readonly state: State;
  readonly fails?: boolean;
  readonly params?: readonly number[];
}
const keys: readonly Key[] = [
  { sql: "o.k", inner: "e.k", state: "column key" },
  { sql: "o.b", inner: "e.k", state: "column key" },
  { sql: "o.k + 1", inner: "e.k", state: "arithmetic key" },
  { sql: "o.a - o.k", inner: "e.id", state: "arithmetic key" },
  { sql: "2 * o.k", inner: "e.k", state: "arithmetic key" },
  { sql: "o.k + $1", inner: "e.k", state: "parameter key", params: [1] },
  { sql: "coalesce(o.k, 0)", inner: "e.k", state: "COALESCE key" },
  { sql: "coalesce(o.k, e.a)", inner: "e.k", state: "key over both rows" },
  { sql: "greatest(o.k, e.id - 38)", inner: "e.k", state: "key over both rows" },
  { sql: "abs(o.k - 2)", inner: "e.k", state: "function key" },
  { sql: "lower(o.s)", inner: "e.s", state: "text key" },
  { sql: "coalesce(o.s, 'x1')", inner: "e.s", state: "text key" },
  { sql: "'x' || o.k", inner: "e.s", state: "text key" },
  { sql: "CASE WHEN o.k > 1 THEN o.k ELSE o.a END", inner: "e.k", state: "CASE key" },
  { sql: "CASE WHEN o.k IS NULL THEN 0 ELSE o.k END", inner: "e.k", state: "CASE key" },
  { sql: "CASE WHEN o.a > 4 THEN 4 ELSE o.b END", inner: "e.k", state: "CASE key" },
  { sql: "CASE o.s WHEN 'X1' THEN 'x3' ELSE 'x2' END", inner: "e.s", state: "CASE key" },
  { sql: "CASE WHEN o.id < 7 THEN 'x4' ELSE o.s END", inner: "e.s", state: "text key" },
  { sql: "o.k::bigint", inner: "e.k", state: "cast key" },
  { sql: "o.n::int", inner: "e.k", state: "cast key" },
  { sql: "10 / o.k", inner: "e.id", state: "key that can fail", fails: true },
  { sql: "mod(o.id, o.k)", inner: "e.k", state: "key that can fail", fails: true },
  {
    sql: "CASE WHEN 'x' LIKE repeat(chr(92), 1 - sign(o.k)::int) THEN 1 ELSE 2 END",
    inner: "e.k",
    state: "key that can fail",
    fails: true,
  },
];
const comparisons: ReadonlyArray<readonly [string, State]> = [
  ["=", "equals"],
  ["=", "equals"],
  ["IS NOT DISTINCT FROM", "IS NOT DISTINCT FROM"],
  ["<", "range"],
  [">=", "range"],
];
/** What else the subquery asks; most of these read the outer row again. */
const seconds: ReadonlyArray<readonly [string, State]> = [
  ["", "one condition"],
  ["e.a < 6", "inner condition"],
  ["e.a < o.a + 3", "outer condition"],
  ["e.a <= o.a", "outer condition"],
  ["e.id <> o.id AND e.a <> coalesce(o.a, 1)", "outer condition"],
  ["(e.a = o.a OR e.id > o.id)", "outer condition"],
  ["o.id < 9", "condition on the outer row alone"],
  ["e.a IS NOT DISTINCT FROM coalesce(o.a, 4)", "a second expression key"],
  ["e.id = o.id + o.k", "a second expression key"],
];
/** How the outer row asks: a value or a truth over `FROM <source> e WHERE <conditions>`. */
const uses: ReadonlyArray<readonly [State, "value" | "truth", (from: string) => string]> = [
  ["count", "value", (from) => `(SELECT count(*) ${from})`],
  ["count", "value", (from) => `(SELECT count(e.a) ${from})`],
  ["other aggregate", "value", (from) => `(SELECT sum(e.a) ${from})`],
  ["other aggregate", "value", (from) => `coalesce((SELECT max(e.id) ${from}), 77)`],
  ["first row", "value", (from) => `(SELECT e.id ${from} ORDER BY e.a DESC, e.id LIMIT 1)`],
  ["EXISTS", "truth", (from) => `EXISTS (SELECT 1 ${from})`],
  ["NOT EXISTS", "truth", (from) => `NOT EXISTS (SELECT 1 ${from})`],
  ["IN", "truth", (from) => `o.a IN (SELECT e.a ${from})`],
  ["NOT IN", "truth", (from) => `o.a NOT IN (SELECT e.a ${from})`],
  ["ANY or ALL", "truth", (from) => `o.a > ANY (SELECT e.a ${from})`],
  ["ANY or ALL", "truth", (from) => `o.a <= ALL (SELECT e.a ${from})`],
];
const sources: ReadonlyArray<readonly [string, State | undefined]> = [
  ["q e", undefined],
  ["q e", undefined],
  ["(SELECT id, k, a, s FROM q WHERE id < 30) e", "derived source"],
  ["q e JOIN w ON w.id = e.id", "joined source"],
  ["nothing e", "empty source"],
];

interface Statement {
  readonly key: Key;
  readonly comparison: readonly [string, State];
  readonly flipped: boolean;
  readonly second: readonly [string, State];
  readonly use: (typeof uses)[number];
  readonly source: (typeof sources)[number];
}
const statement: fc.Arbitrary<Statement> = fc.record({
  // Every kind of key as often as another, however many keys it has.
  key: fc.oneof(
    ...[...new Set(keys.map(({ state }) => state))].map((state) =>
      fc.constantFrom(...keys.filter((key) => key.state === state)),
    ),
  ),
  comparison: fc.constantFrom(...comparisons),
  flipped: fc.boolean(),
  second: fc.constantFrom(...seconds),
  use: fc.constantFrom(...uses),
  source: fc.constantFrom(...sources),
});

/** The subquery of `drawn` over the outer row called `outer`. */
function subquery({ key, comparison, flipped, second, use, source }: Statement): string {
  const flip: Record<string, string> = { "<": ">", ">=": "<=" };
  const [operator] = comparison;
  const condition = flipped
    ? `${key.sql} ${flip[operator] ?? operator} ${key.inner}`
    : `${key.inner} ${operator} ${key.sql}`;
  const where = [condition, second[0]].filter(Boolean).join(" AND ");
  return use[2](`FROM ${source[0]} WHERE ${where}`);
}

describe("a correlated subquery whose key is an expression over the outer row", () => {
  it("answers as PostgreSQL when the key is the count of a LATERAL before it", async () => {
    for (const condition of ["e.id = x.c", "e.id = x.c + 1", "e.id IS NOT DISTINCT FROM x.c"])
      for (const inner of ["u.k = t.k", "u.a = t.k", "u.a < t.k"]) {
        const x = `(SELECT count(*)::int AS c FROM q u WHERE ${inner}) x`;
        await matches(
          `SELECT t.id, (SELECT count(*) FROM q e WHERE ${condition} AND e.a < x.c + 5) FROM t
           CROSS JOIN LATERAL ${x}`,
        );
        await matches(
          `SELECT t.id, y.c, y.m FROM t CROSS JOIN LATERAL ${x} CROSS JOIN LATERAL
             (SELECT count(*) AS c, max(e.a) AS m FROM q e WHERE ${condition} AND e.a <> x.c) y`,
        );
      }
  });

  it("does not compute a key that can fail for a row the subquery is not reached for", async () => {
    for (const key of ["10 / t.k", "mod(t.id, t.k)", "(10 / t.k)::bigint"])
      for (const operator of ["=", "IS NOT DISTINCT FROM"])
        await matches(
          `SELECT t.id, CASE WHEN t.k <> 0 THEN
             (SELECT count(*) FROM q e WHERE e.id ${operator} ${key}) END FROM t`,
        );
    // A pattern that ends in its escape is refused for the row that holds it.
    await both("CREATE TABLE pattern (id INT PRIMARY KEY, k INT, p TEXT)");
    await both(String.raw`INSERT INTO pattern VALUES (1, 0, 'a\'), (2, 1, 'x%'), (3, 0, '(')`);
    for (const operator of ["LIKE", "NOT ILIKE", "SIMILAR TO"])
      await matches(
        `SELECT t.id, CASE WHEN t.k <> 0 THEN (SELECT count(*) FROM q e
           WHERE e.k = CASE WHEN 'ax' ${operator} t.p THEN 1 ELSE 2 END) END FROM pattern t`,
      );
  });

  const seeds = seedsFor("next-correlated-keys", [0xc0e1, 0xc0e2, 0xc0e3]);
  it.each(seeds)(
    "answers, deletes and updates as PostgreSQL for generated keys, seed %i",
    async (seed) => {
      const reach = createReach<State>("correlated keys", CORRELATED_KEY_REACH);
      await fc.assert(
        fc.asyncProperty(statement, async (drawn) => {
          reach.beginHistory();
          const { key, comparison, second, source, use } = drawn;
          const [, kind] = use;
          const params = key.params ?? [];
          const asked = subquery(drawn);
          // A key that can fail stands behind a check that keeps the rows it fails for away.
          const guarded = key.fails === true ? `CASE WHEN o.k <> 0 THEN ${asked} END` : asked;
          for (const state of [key.state, comparison[1], second[1], source[1], use[0]])
            if (state !== undefined) reach.reach(state);

          // Both the key and another condition read the outer row, and the key cannot fail: it is
          // taken out of the subquery and computed again beside the other outer values.
          if (
            key.sql.startsWith("CASE") &&
            key.fails !== true &&
            kind === "value" &&
            ["outer condition", "a second expression key"].includes(second[1])
          )
            reach.reach("a key computed again beside other outer values");

          const rows = await matches(`SELECT o.id, ${guarded} AS z FROM t o`, params);
          if (
            new Set(typeof rows === "string" ? [] : rows.map((row) => row.split("|")[1])).size > 1
          )
            reach.reach("rows with different answers");

          const over = (sql: string) => sql.replaceAll(/\bo\./g, "d.");
          const refill = async () => {
            await both("DELETE FROM d");
            await both("INSERT INTO d SELECT * FROM t");
          };
          const condition = kind === "truth" ? guarded : `(${guarded}) > 1`;
          await refill();
          await matches(`DELETE FROM d WHERE ${over(condition)} RETURNING id`, params);
          const left = await matches("SELECT id FROM d");
          if (left.length > 0 && left.length < 14) reach.reach("a DELETE of some rows");
          await refill();
          const value = kind === "truth" ? `CASE WHEN ${guarded} THEN 1 ELSE 0 END` : guarded;
          await matches(`UPDATE d SET a = ${over(value)} WHERE d.id < 11 RETURNING id`, params);
          await matches("SELECT id, a FROM d");
          reach.reach("an UPDATE to the answer");
        }),
        { seed, numRuns: 100 },
      );
      reach.assertReached();
    },
    120_000,
  );
});
