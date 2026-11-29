/**
 * Comparing values whose types have no comparison operator is "operator does not exist" (42883),
 * in every form a comparison takes, as in PostgreSQL.
 *
 * Lowering matched comparison operands with `commonType`, whose refusal is UNION and CASE result
 * matching's 42804 ("comparison types int4 and bool cannot be matched"): `SELECT v FROM t WHERE v
 * = true` was 42804 where PostgreSQL says 42883 "operator does not exist: integer = boolean".
 * Comparison operands now go through `comparisonType` (lower/coerce.ts), which names the operator.
 *
 * Law: PostgreSQL (PGlite) for every case: the SQLSTATE, and where it finds no operator, its
 * message ("operator does not exist: <left> <op> <right>").
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  createReach,
  OPERATOR_REWRITE_REACH,
  OPERATOR_SQLSTATE_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { ReferenceUnsupportedError } from "./ir-reference.js";
import { LoweredDatabase } from "./lowering-harness.js";
import { oracleRows, type NextRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const COLUMNS = {
  integer: "i",
  bigint: "g",
  boolean: "b",
  text: "s",
  date: "d",
  "timestamp without time zone": "ts",
  numeric: "n",
  "double precision": "f",
  interval: "iv",
  "character varying": "vc",
  character: "ch",
  smallint: "si",
  real: "r",
  "time without time zone": "tm",
  "timestamp with time zone": "tz",
  uuid: "u",
  json: "j",
  jsonb: "jb",
  // Neon's round 3 of #63: columns with a type modifier, inside an ARRAY beside untyped literals.
  "character varying(3)": "v3",
  "character(3)": "c3",
  "numeric(5,2)": "n52",
} as const;
type Type = keyof typeof COLUMNS;
const TYPES = Object.keys(COLUMNS) as Type[];
const SETUP = [
  "CREATE TABLE t (id integer PRIMARY KEY, i integer, g bigint, b boolean, s text, d date, ts timestamp, n numeric, f double precision, iv interval, vc varchar(10), ch char(5), si smallint, r real, tm time, tz timestamptz, u uuid, j json, jb jsonb, v3 varchar(3), c3 char(3), n52 numeric(5, 2))",
  "INSERT INTO t VALUES (1, 1, 1, true, '1', DATE '2020-01-01', TIMESTAMP '2020-01-01 00:00:00', 1, 1, NULL, '1', '1', 1, 1, NULL, NULL, NULL, NULL, NULL, '1', '1', 1.5)",
  "INSERT INTO t VALUES (2, 2, 3, false, 'a', DATE '2020-01-02', TIMESTAMP '2020-01-02 12:00:00', 2.5, 2.5, NULL, 'a', 'a', 2, 2.5, NULL, NULL, NULL, NULL, NULL, 'abc', 'a', 2.25)",
  "INSERT INTO t VALUES (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
  // #63 round 5 (P1): a numeric one past 2^53 beside the bigint 2^53 and a NULL float8. An IN
  // list compared in its common type (float8) finds `n IN (g, f)` true here; PostgreSQL compares
  // n with g as numeric (false), then with f (NULL).
  // Round 5 (P3): two enum types, one category (E) neither converts to.
  "CREATE TYPE mood AS ENUM ('a', 'b')",
  "CREATE TYPE mood2 AS ENUM ('a', 'c')",
  "CREATE TABLE te (id integer PRIMARY KEY, e mood, e2 mood2)",
  "INSERT INTO te VALUES (1, 'a', 'a')",
  "INSERT INTO t VALUES (4, NULL, 9007199254740992, NULL, NULL, NULL, NULL, 9007199254740993, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
  // Round 6: a table to join t with USING (id) or NATURAL JOIN (id is their one shared name).
  "CREATE TABLE u (id integer PRIMARY KEY, k integer)",
  "INSERT INTO u VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
];

const OPERATORS = ["=", "<>", "<", "<=", ">", ">="] as const;
type Operator = (typeof OPERATORS)[number];
const FORMS = [
  "binary",
  "in list",
  "not in list",
  "between",
  "is distinct from",
  "is not distinct from",
  "any subquery",
  "all subquery",
  "in subquery",
  "case when",
  "nullif",
  // Neon's review of #63: forms the first generator lacked.
  "is true",
  "is not false",
  "any array",
  "all array",
  "not in subquery",
  "not between",
  "between symmetric",
  "join on",
  "check",
  "like",
  "ilike",
  "similar to",
  // Round 6: an IN list over an outer query's columns (constants to the subquery, PostgreSQL's
  // contain_vars_of_level), and one beside a window function without arguments.
  "outer in list",
  "outer exists in list",
  "window in list",
] as const;
type Form = (typeof FORMS)[number];

/** One comparison of column `l` with columns `rs` in the given form (lists use all of `rs`). */
function statement(form: Form, operator: Operator, l: string, rs: readonly string[]): string {
  const r = rs[0] ?? l;
  switch (form) {
    case "binary":
      return `SELECT 1 FROM t WHERE ${l} ${operator} ${r}`;
    case "in list":
      return `SELECT id FROM t WHERE ${l} IN (${rs.join(", ")}) ORDER BY id`;
    case "not in list":
      return `SELECT id FROM t WHERE ${l} NOT IN (${rs.join(", ")}) ORDER BY id`;
    case "between":
      return `SELECT 1 FROM t WHERE ${l} BETWEEN ${r} AND ${r}`;
    case "is distinct from":
      return `SELECT 1 FROM t WHERE ${l} IS DISTINCT FROM ${r}`;
    case "is not distinct from":
      return `SELECT 1 FROM t WHERE ${l} IS NOT DISTINCT FROM ${r}`;
    case "any subquery":
      return `SELECT 1 FROM t WHERE ${l} ${operator} ANY (SELECT ${r} FROM t)`;
    case "all subquery":
      return `SELECT 1 FROM t WHERE ${l} ${operator} ALL (SELECT ${r} FROM t)`;
    case "in subquery":
      return `SELECT 1 FROM t WHERE ${l} IN (SELECT ${r} FROM t)`;
    case "case when":
      return `SELECT CASE ${l} WHEN ${r} THEN 1 END FROM t`;
    case "nullif":
      return `SELECT NULLIF(${l}, ${r}) FROM t`;
    case "is true":
      return `SELECT 1 FROM t WHERE ${l} IS TRUE`;
    case "is not false":
      return `SELECT 1 FROM t WHERE ${l} IS NOT FALSE`;
    case "any array":
      return `SELECT id FROM t WHERE ${l} = ANY (ARRAY[${rs.join(", ")}]) ORDER BY id`;
    case "all array":
      return `SELECT id FROM t WHERE ${l} <> ALL (ARRAY[${rs.join(", ")}]) ORDER BY id`;
    case "not in subquery":
      return `SELECT 1 FROM t WHERE ${l} NOT IN (SELECT ${r} FROM t)`;
    case "not between":
      return `SELECT 1 FROM t WHERE ${l} NOT BETWEEN ${r} AND ${rs[1] ?? r}`;
    case "between symmetric":
      return `SELECT 1 FROM t WHERE ${l} BETWEEN SYMMETRIC ${r} AND ${rs[1] ?? r}`;
    case "join on":
      return `SELECT 1 FROM t AS a JOIN t AS b ON ${qualify("a", l)} ${operator} ${qualify("b", r)}`;
    case "check":
      return `CREATE TABLE ck (x ${typeOf(l)}, y ${typeOf(r)}, CHECK (x ${operator} y))`;
    case "like":
      return `SELECT 1 FROM t WHERE ${l} LIKE ${r}`;
    case "ilike":
      return `SELECT 1 FROM t WHERE ${l} ILIKE ${r}`;
    case "similar to":
      return `SELECT 1 FROM t WHERE ${l} SIMILAR TO ${r}`;
    case "outer in list":
      return `SELECT id, (SELECT ${qualify("t", l)} IN (${rs.map((x) => qualify("t", x)).join(", ")}) FROM u WHERE u.id = 1) AS r FROM t ORDER BY id`;
    case "outer exists in list":
      // The optimizer pushes this predicate into the correlation probe block over t, beside
      // copies of the outer block's own conditions: its columns stay the outer query's values.
      return `SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE ${qualify("t", l)} IN (${rs.map((x) => qualify("t", x)).join(", ")})) ORDER BY id`;
    case "window in list":
      return `SELECT id, ${l} IN (row_number() OVER (ORDER BY id), ${rs.join(", ")}) AS r FROM t ORDER BY id`;
  }
}

/** FROM t as written, or joined with u on their shared `id` (round 6: USING / NATURAL merges). */
const SOURCES = ["t", "t JOIN u USING (id)", "t NATURAL JOIN u"] as const;
type Source = (typeof SOURCES)[number];

/**
 * `sql` with `FROM t` replaced by `source`, where the form reads t alone by that name (not a
 * self-join, a CHECK, or a subquery's t).
 */
function joined(sql: string, source: Source): string {
  return source === "t"
    ? sql
    : sql.replace(/^(SELECT .*? FROM )t( WHERE | ORDER BY )/u, `$1${source}$2`);
}

/**
 * The 0.x optimizer's rewrites that move an IN item across a scope boundary (#63 round 9;
 * engine/optimizer.ts `substitute` lists them). PostgreSQL types an IN list where it was written:
 * a column of the query reading it is a variable there (compared item by item), and an enclosing
 * query's column a constant (in one common type with the others), whatever a rewrite does to
 * either. Each shape reads the compared columns `outer`ly (an enclosing query's) or as the
 * block's `own` (a table's or derived table's):
 * - `plain`: no rewrite (own only);
 * - `fromless`: a FROM-less scalar subquery (`scalarPassthrough`); own: one over its own table;
 * - `scalar derived`: a scalar subquery over a derived table (`inlineDerivedProjection`), one
 *   level or two (`wrap` nested: the second level rebuilds what the first substituted);
 * - `correlated`: a scalar subquery correlated by a key (`u.id = t.id`), which the optimizer
 *   rewrites into a join (`replaceExpressionReferences`, `substituteColumns`); own: over a
 *   derived table of t's columns;
 * - `derived`: a derived table or CTE the predicate is pushed into (`rewriteForInner`); outer:
 *   an EXISTS over it, pushed into its probe block and on (`outerProbeBlockForExpressions`);
 * - `exists`: an EXISTS's probe block; own: the subquery's own table.
 * `negation` puts the list under NOT IN or NOT (the negation pass rebuilds it).
 */
const REWRITES = [
  "plain",
  "fromless",
  "scalar derived",
  "correlated",
  "derived",
  "exists",
] as const;
type Rewrite = (typeof REWRITES)[number];
const NEGATIONS = ["in", "not in", "not"] as const;
type Negation = (typeof NEGATIONS)[number];
/** How a `derived` shape's table is written (round 8's dimension). */
const WRAPS = ["columns", "star", "distinct", "nested", "cte", "joined"] as const;
type Wrap = (typeof WRAPS)[number];

/** Columns whose constants `+ 0` keeps a number of a type next/ names as PostgreSQL does. Not
 * real: `real + 0` is float8 in PostgreSQL and float4 in next/, on main too (reported apart; the
 * message differs, not the rows), so a real constant is a CASE. */
const NUMERIC_COLUMNS = new Set(["i", "g", "si", "n", "n52", "f"]);

/** A constant of each column's type, for a derived table whose columns are constants. */
const CONSTANT: Record<string, string> = {
  // Row 4's g: a constant 2^53 tells an exact comparison with n (2^53 + 1) from a float8 one.
  g: "9007199254740992",
  b: "true",
  d: "2020-01-01",
  ts: "2020-01-01 00:00:00",
  iv: "1 day",
  tm: "00:00:00",
  tz: "2020-01-01 00:00:00+00",
  u: "00000000-0000-0000-0000-000000000000",
  n52: "1.5",
};

/**
 * One IN list over `left` and `rights` through `rewrite`, `outer` or own. `constants` defines a
 * derived table's right-hand columns as constants of their types (`CAST('1' AS bigint) AS g`),
 * the left one staying a column, as a literal cast or (`caseConstants`) an expression over one
 * (`+ 0` for a number, else a CASE), so the definition's top node is no column, literal or call;
 * `wrap` writes a `derived` shape's table (nested: over a derived table of t's columns, so the
 * predicate is pushed twice and the second push rebuilds the first one's definitions).
 */
function rewriteStatement(
  rewrite: Rewrite,
  outer: boolean,
  negation: Negation,
  left: string,
  rights: readonly string[],
  constants: boolean,
  wrap: Wrap,
  caseConstants = false,
): string {
  const at = (alias: string | null, operand: string) =>
    alias === null ? operand : qualify(alias, operand);
  const list = (alias: string | null) => {
    const l = at(alias, left),
      rs = rights.map((r) => at(alias, r)).join(", ");
    return negation === "in"
      ? `${l} IN (${rs})`
      : negation === "not in"
        ? `${l} NOT IN (${rs})`
        : `NOT (${l} IN (${rs}))`;
  };
  const names = [
    ...new Set(
      [left, ...rights].map((c) => c.toLowerCase()).filter((c) => c in TYPE_OF && c !== "id"),
    ),
  ];
  /** The derived table's select list over `from`'s columns (qualified by `alias`). */
  const defs = (alias: string | null) =>
    [
      at(alias, "id"),
      ...names.map((c) =>
        constants && c !== left.toLowerCase()
          ? caseConstants
            ? NUMERIC_COLUMNS.has(c)
              ? `CAST('${CONSTANT[c] ?? "1"}' AS ${typeOf(c)}) + 0 AS ${c}`
              : `CASE WHEN true THEN CAST('${CONSTANT[c] ?? "1"}' AS ${typeOf(c)}) END AS ${c}`
            : `CAST('${CONSTANT[c] ?? "1"}' AS ${typeOf(c)}) AS ${c}`
          : at(alias, c),
      ),
    ].join(", ");
  switch (rewrite) {
    case "plain":
      return `SELECT id, ${list(null)} AS r FROM t ORDER BY id`;
    case "fromless":
      return outer
        ? `SELECT id, (SELECT ${list("t")}) AS r FROM t ORDER BY id`
        : `SELECT id, (SELECT ${list("s")} FROM t AS s WHERE s.id = t.id) AS r FROM t ORDER BY id`;
    case "scalar derived": {
      const rows =
        wrap === "nested"
          ? `(SELECT ${defs("e")} FROM (SELECT * FROM t AS s WHERE s.id = t.id) AS e) AS d`
          : `(SELECT ${defs("s")} FROM t AS s WHERE s.id = t.id) AS d`;
      return outer
        ? `SELECT id, (SELECT ${list("t")} FROM (SELECT s.id FROM t AS s WHERE s.id = t.id) AS d) AS r FROM t ORDER BY id`
        : `SELECT id, (SELECT ${list("d")} FROM ${rows}) AS r FROM t ORDER BY id`;
    }
    case "correlated":
      return outer
        ? `SELECT id, (SELECT ${list("t")} FROM u WHERE u.id = t.id) AS r FROM t ORDER BY id`
        : `SELECT id, (SELECT ${list("d")} FROM (SELECT ${defs(null)} FROM t) AS d WHERE d.id = t.id) AS r FROM t ORDER BY id`;
    case "exists":
      return outer
        ? `SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE ${list("t")}) ORDER BY id`
        : `SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t AS s WHERE s.id = t.id AND ${list("s")}) ORDER BY id`;
    case "derived": {
      // DISTINCT needs equality, which json lacks (42883 either way, not this question).
      const inner =
        wrap === "star" && !constants
          ? "SELECT * FROM t"
          : wrap === "distinct" && !names.includes("j")
            ? `SELECT DISTINCT ${defs(null)} FROM t`
            : wrap === "nested"
              ? `SELECT ${defs(null)} FROM (SELECT id, ${names.join(", ")} FROM t) AS t0`
              : `SELECT ${defs(null)} FROM t`;
      const from =
        wrap === "cte"
          ? "x"
          : wrap === "joined"
            ? `(${inner}) AS x JOIN (SELECT id AS uid FROM u) AS uj ON uj.uid = x.id`
            : `(${inner}) AS x`;
      const where = outer ? `EXISTS (SELECT 1 FROM u WHERE ${list("x")})` : list("x");
      const read = `SELECT x.id FROM ${from} WHERE ${where} ORDER BY x.id`;
      return wrap === "cte" ? `WITH x AS (${inner}) ${read}` : read;
    }
  }
}

/** Column names of t, to tell them from untyped literals. */
const TYPE_OF: Record<string, true> = Object.fromEntries(
  Object.values(COLUMNS).map((name) => [name, true]),
);

/**
 * A compared column's name in upper case (round 6): PostgreSQL folds an unquoted name, and
 * next/'s NOT handling skipped the fold. Only the operands, and not a join's merged `id`: main's
 * next/ refuses an upper-case name for a USING or NATURAL join's merged column, NOT or not
 * (`USING (id) WHERE ID = i` is 42703; reported apart, not this change's).
 */
function spelled(operand: string, upper: boolean, source: Source): string {
  if (!upper || !/^[a-z][a-z0-9]*$/u.test(operand)) return operand;
  return operand === "id" && source !== "t" ? operand : operand.toUpperCase();
}

/**
 * `sql` with its predicate under NOT (#63 round 5): the WHERE condition, a join's ON condition or
 * a CHECK. The 0.x negation pass rewrites `NOT (x op y)` into `x op' y` before next/ lowers it;
 * PostgreSQL resolves the operator written, so its errors name that one. Null for a form with no
 * predicate to negate (CASE, NULLIF).
 */
function negate(sql: string): string | null {
  const where = /^(.* WHERE )(.*?)( ORDER BY id)?$/u.exec(sql);
  if (where !== null) return `${where[1] ?? ""}NOT (${where[2] ?? ""})${where[3] ?? ""}`;
  const on = /^(.* ON )(.*)$/u.exec(sql);
  if (on !== null) return `${on[1] ?? ""}NOT (${on[2] ?? ""})`;
  const check = /^(.* CHECK \()(.*)(\)\))$/u.exec(sql);
  if (check !== null) return `${check[1] ?? ""}NOT (${check[2] ?? ""})${check[3] ?? ""}`;
  return null;
}

/** A column of `t` under an alias; an untyped left operand stays as written. */
function qualify(alias: string, operand: string): string {
  const columns: readonly string[] = [...Object.values(COLUMNS), "id"];
  return columns.includes(operand.toLowerCase()) ? `${alias}.${operand}` : operand;
}

/** The declared type of a column of `t` (for CHECK's table); an untyped operand is text. */
function typeOf(operand: string): string {
  const column = operand.toLowerCase();
  const declared: Record<string, string> = { vc: "varchar(10)", ch: "char(5)", id: "integer" };
  const entry = Object.entries(COLUMNS).find(([, name]) => name === column);
  return declared[column] ?? entry?.[0] ?? "text";
}

/** Left operands that are not columns: PostgreSQL types them from the other side. */
const UNTYPED = ["'1'", "NULL", "'12345'", "'1.2345'"] as const;

interface Outcome {
  readonly state: string;
  readonly message: string;
  /** The rows, when it succeeded and rows were asked for. */
  readonly rows?: unknown[];
}

let pg: PGlite;
let next: LoweredDatabase;
/** The real engine (storage, executor) over the same rows: what lowering accepts it runs. */
let core: StorageCore;

/** A new PostgreSQL over SETUP (round 6: a run of thousands of statements outgrows one PGlite,
 * which then answers 54001 "stack depth limit exceeded" or 25P02 to valid statements). */
async function freshAuthority(): Promise<void> {
  await pg.close();
  pg = new PGlite();
  await pg.waitReady;
  for (const sql of SETUP) await pg.exec(sql);
}

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  next = new LoweredDatabase();
  core = await new StorageCore().open();
  for (const sql of SETUP) {
    await pg.exec(sql);
    next.execute(sql);
    // The executor cannot cast into varchar(n) / char(n) yet (the text kernels): NULL there.
    await core.execute(
      sql
        .replace(/'1', '1', (1|2), /u, "NULL, NULL, $1, ")
        .replace(/'a', 'a', /u, "NULL, NULL, ")
        .replace(/'1', '1', 1\.5\)$/u, "NULL, NULL, 1.5)")
        .replace(/'abc', 'a', 2\.25\)$/u, "NULL, NULL, 2.25)"),
    );
  }
}, 60_000);

afterAll(async () => {
  await pg.close();
  await core.close();
});

async function authority(sql: string): Promise<Outcome> {
  // A CREATE TABLE is checked and then undone: the next one reuses its name.
  const ddl = sql.startsWith("CREATE");
  if (ddl) await pg.exec("BEGIN");
  try {
    const result = await pg.query<Record<string, unknown>>(sql);
    return { state: "00000", message: "", rows: result.rows.map((row) => Object.values(row)) };
  } catch (error) {
    const e = error as { code?: string; message?: string };
    return { state: e.code ?? String(error), message: e.message ?? "" };
  } finally {
    if (ddl) await pg.exec("ROLLBACK");
  }
}

/** The statement on the real engine: its rows, or its SQLSTATE. */
async function executed(sql: string): Promise<Outcome> {
  try {
    const result = await core.execute(sql);
    if (result.kind !== "rows") return { state: "00000", message: "" };
    return {
      state: "00000",
      message: "",
      rows: oracleRows(result as NextRows).map((row) =>
        Object.values(row).map((v) => (typeof v === "bigint" ? Number(v) : v)),
      ),
    };
  } catch (error) {
    const e = error as { sqlState?: string; message?: string };
    return { state: e.sqlState ?? String(error), message: e.message ?? "" };
  }
}

function lowered(sql: string, rows: boolean): Outcome {
  try {
    next.lower(sql);
    if (!rows) return { state: "00000", message: "" };
    let values: Array<Record<string, unknown>>;
    try {
      values = next.execute(sql);
    } catch (error) {
      // The reference interpreter's own gaps (a cast it does not cover): lowering agreed, the
      // rows are not compared.
      if (error instanceof ReferenceUnsupportedError) return { state: "00000", message: "" };
      throw error;
    }
    return {
      state: "00000",
      message: "",
      rows: values.map((row) =>
        Object.values(row).map((v) => (typeof v === "bigint" ? Number(v) : v)),
      ),
    };
  } catch (error) {
    const e = error as { sqlState?: string; message?: string };
    return { state: e.sqlState ?? String(error), message: e.message ?? "" };
  }
}

/** Compares the SQLSTATE, the message where PostgreSQL finds no operator (unless `operator` is
 * false), and with `rows` the rows when both succeed; with `messages`, every refusal's message
 * too. */
async function compare(
  sql: string,
  reach?: ReturnType<typeof createReach>,
  rows = false,
  messages = false,
  operator = true,
): Promise<void> {
  const expected = await authority(sql);
  let actual = lowered(sql, rows);
  if (messages && expected.state !== "00000")
    expect(`${actual.state} ${actual.message}`, sql).toBe(`${expected.state} ${expected.message}`);
  // A value PostgreSQL refuses while it analyses (an untyped '1' as a timestamptz, 22007),
  // next/ refuses when it runs the statement: the outcome is compared, not its stage.
  if (actual.state === "00000" && expected.state !== "00000" && /^(SELECT|WITH) /u.test(sql)) {
    const run = await executed(sql);
    if (run.state !== "00000") {
      actual = run;
      reach?.reach("refused at execution");
    }
  }
  // Stated exception (not an operator question): where PostgreSQL refuses the untyped literal
  // '1' as input of another operand's type (22007, "invalid input syntax"), it does so while it
  // analyses; next/ checks such a literal only when it runs it as a cast from text, which its
  // executor does not run yet (0A000, "casts from text come with the text kernels", #58's
  // scope), and may meet another operand's error first. Which refusal is not compared; that
  // next/ refuses is (lowering or execution that accepts it would be wrong).
  if (
    expected.state.startsWith("22") &&
    expected.message.startsWith("invalid input syntax") &&
    UNTYPED.some((literal) => literal !== "NULL" && sql.includes(literal))
  ) {
    expect(actual.state, `${sql}: refused (PostgreSQL: ${expected.message})`).not.toBe("00000");
    reach?.reach("untyped input refused");
    return;
  }
  expect(actual.state, `${sql}: ${actual.message} (PostgreSQL: ${expected.message})`).toBe(
    expected.state,
  );
  if (
    operator &&
    expected.state === "42883" &&
    expected.message.startsWith("operator does not exist")
  )
    expect(actual.message, sql).toBe(expected.message);
  // ARRAY's matching and conversion refusals name PostgreSQL's types.
  if (
    (expected.state === "42804" && expected.message.startsWith("ARRAY ")) ||
    expected.state === "42846"
  )
    expect(actual.message, sql).toBe(expected.message);
  if (rows && expected.state === "00000" && actual.rows !== undefined) {
    expect(actual.rows, `${sql}: rows`).toEqual(expected.rows);
    reach?.reach("rows compared");
  }
  if (expected.state === "42883") reach?.reach("no operator");
  else if (expected.state === "42804") reach?.reach("kept 42804");
  else if (expected.state === "00000") reach?.reach("compared");
  // What lowering accepts, the engine runs (an executor gap is 0A000, said so).
  if (expected.state === "00000" && /^(SELECT|WITH) /u.test(sql)) {
    const run = await executed(sql);
    if (run.state !== "0A000") {
      expect(run.state, `${sql}: executed: ${run.message}`).toBe("00000");
      // Its varchar(n) / char(n) columns hold NULLs (above): rows compared without them.
      if (rows && run.rows !== undefined && !/\b(vc|ch|v3|c3)\b/iu.test(sql))
        expect(run.rows, `${sql}: executed rows`).toEqual(expected.rows);
      reach?.reach("executed");
    }
  }
}

it("names the operator a comparison lacks, as PostgreSQL does", async () => {
  for (const sql of [
    "SELECT 1 FROM t WHERE i = true",
    "SELECT 1 FROM t WHERE b = 1",
    "SELECT 1 FROM t WHERE i != true",
    "SELECT 1 FROM t WHERE i IN (1, true)",
    "SELECT 1 FROM t WHERE i BETWEEN 1 AND true",
    "SELECT 1 FROM t WHERE i IS DISTINCT FROM true",
    "SELECT 1 FROM t WHERE i = ANY (SELECT b FROM t)",
    "SELECT 1 FROM t WHERE i < ALL (SELECT b FROM t)",
    "SELECT 1 FROM t WHERE i IN (SELECT b FROM t)",
    "SELECT CASE i WHEN true THEN 1 END FROM t",
    "SELECT NULLIF(i, true) FROM t",
    "SELECT 1 FROM t WHERE d = 1",
    "SELECT 1 FROM t WHERE ts > true",
    "SELECT 1 FROM t WHERE s = 1",
    "SELECT 1 FROM t WHERE i = s",
    "SELECT 1 FROM t WHERE n = b",
    "SELECT 1 FROM t WHERE (i, b) = (1, 1)",
  ])
    await compare(sql);
});

it("compares an IN list without a common type item by item, as PostgreSQL does", async () => {
  // PostgreSQL (transformAExprIn): one comparison in the list's common type, else each item on
  // its own, OR-ed (AND-ed for NOT IN) in list order.
  for (const sql of [
    "SELECT 1 IN (1, 1.5::float8, '1') AS r",
    "SELECT 'a'::text IN ('a', 1::text) AS r",
    "SELECT 1::int2 IN (1::int8, 1::numeric) AS r",
    "SELECT 1::int2 IN (2::int8, 1::numeric) AS r",
    "SELECT '1' IN (1, true) AS r",
    "SELECT '0' IN (1, false) AS r",
    "SELECT 't' NOT IN (1, false) AS r",
    "SELECT 1 IN (1, 1.5::float8, true) AS r",
    "SELECT 1 NOT IN (1, 1.5::float8, true) AS r",
    "SELECT 1 IN (1.5::float8, 'x'::text) AS r",
    "SELECT 1 IN (1::numeric, '2020-01-01'::date) AS r",
    "SELECT id FROM t WHERE d IN (ts, s) ORDER BY id",
    "SELECT id FROM t WHERE i IN (g, n, f) ORDER BY id",
    "SELECT id FROM t WHERE i NOT IN (g, n) ORDER BY id",
    "SELECT id FROM t WHERE vc IN (s, ch) ORDER BY id",
    "SELECT id FROM t WHERE vc = 1",
    "SELECT id FROM t WHERE ch = b",
  ])
    await compare(sql, undefined, true);
});

it("answers every form Neon's review of #63 named, as PostgreSQL does", async () => {
  for (const sql of [
    // P1: IS [NOT] TRUE/FALSE needs a boolean (42804), not an operator.
    "SELECT 1 FROM t WHERE i IS TRUE",
    "SELECT 1 FROM t WHERE i IS NOT TRUE",
    "SELECT 1 FROM t WHERE s IS FALSE",
    "SELECT 1 FROM t WHERE i IS NOT FALSE",
    "SELECT 1 FROM t WHERE b IS TRUE",
    "SELECT 1 FROM t WHERE i IS DISTINCT FROM b",
    // P1: = ANY / <> ALL over an ARRAY constructor build the array first (42804).
    "SELECT '1' = ANY (ARRAY[1, true])",
    "SELECT '1' <> ALL (ARRAY[1, true])",
    "SELECT NULL = ANY (ARRAY[1, true])",
    "SELECT 1 FROM t WHERE i = ANY (ARRAY[1, true])",
    "SELECT 1 FROM t WHERE i <> ALL (ARRAY[1, true])",
    "SELECT 1 FROM t WHERE i = ANY (ARRAY[true, false])",
    "SELECT 1 FROM t WHERE i = ANY (ARRAY[1, 2])",
    "SELECT '1' IN (1, true)",
    // P2: a parameter this expression fixed to another type (42P08).
    "SELECT 1 FROM t WHERE $1 IN (i, b)",
    "SELECT 1 FROM t WHERE $1 IN (1, true)",
    "SELECT 1 FROM t WHERE $1 NOT IN (1, true)",
    "SELECT 1 FROM t WHERE $1 = ($1 = 1)",
    "SELECT NULLIF($1, ($1 = 1)) FROM t",
    "SELECT 1 FROM t WHERE $1 IS DISTINCT FROM ($1 = 1)",
    "SELECT 1 FROM t WHERE b IN ($1, ($1 = 1))",
    "SELECT 1 FROM t WHERE $1 = i AND $1 = b",
    // P2: json has no comparison operator (42883 at lowering).
    "SELECT 1 FROM t WHERE j = j",
    "SELECT 1 FROM t WHERE j < j",
    "SELECT 1 FROM t WHERE j = jb",
    "SELECT 1 FROM t WHERE jb = j",
    "SELECT 1 FROM t WHERE j IS DISTINCT FROM j",
    "SELECT NULLIF(j, j) FROM t",
    // P2: LIKE, ILIKE and SIMILAR TO are operators (42883).
    "SELECT 1 FROM t WHERE i LIKE '1%'",
    "SELECT 1 FROM t WHERE s LIKE 1",
    "SELECT 1 FROM t WHERE i ILIKE '1%'",
    "SELECT 1 FROM t WHERE i NOT LIKE '1%'",
    "SELECT 1 FROM t WHERE i SIMILAR TO '1%'",
    "SELECT 1 FROM t WHERE i SIMILAR TO vc",
    // P2: NOT IN (subquery) is NOT (x = ANY (subquery)): its message names =.
    "SELECT 1 FROM t WHERE i NOT IN (SELECT b FROM t)",
    "SELECT 1 FROM t WHERE i NOT IN (SELECT b FROM t LIMIT 1)",
    "SELECT 1 FROM t WHERE i <> ALL (SELECT b FROM t)",
  ])
    await compare(sql);
});

it("answers every form Neon's re-check of #63 (a1f129e4) named, as PostgreSQL does", async () => {
  for (const sql of [
    // P1: against an untyped NULL, IS [NOT] DISTINCT FROM is IS [NOT] NULL (no operator).
    "SELECT id FROM t WHERE j IS DISTINCT FROM NULL ORDER BY id",
    "SELECT id FROM t WHERE j IS NOT DISTINCT FROM NULL ORDER BY id",
    "SELECT id FROM t WHERE NULL IS DISTINCT FROM j ORDER BY id",
    "SELECT id FROM t WHERE NULL IS NOT DISTINCT FROM j ORDER BY id",
    "SELECT id FROM t WHERE i IS DISTINCT FROM NULL ORDER BY id",
    "SELECT NULL IS DISTINCT FROM NULL",
    // ... but a typed NULL is an operand: json has no = (42883).
    "SELECT id FROM t WHERE j IS DISTINCT FROM NULL::json ORDER BY id",
    // P2: the ARRAY is built first: its element type, its items coerced to it.
    "SELECT id FROM t WHERE i = ANY (ARRAY['1', '2']) ORDER BY id",
    "SELECT id FROM t WHERE i <> ALL (ARRAY['1', '2']) ORDER BY id",
    "SELECT id FROM t WHERE i = ANY (ARRAY[NULL, NULL]) ORDER BY id",
    "SELECT id FROM t WHERE i = ANY (ARRAY[NULL, '1']) ORDER BY id",
    "SELECT id FROM t WHERE b = ANY (ARRAY['1', '2']) ORDER BY id",
    "SELECT id FROM t WHERE s = ANY (ARRAY[1, 'x']) ORDER BY id",
    "SELECT id FROM t WHERE i = ANY (ARRAY['x', true]) ORDER BY id",
    "SELECT id FROM t WHERE i = ANY (ARRAY[$1, ($1 = true)])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[1, 1.5, true])",
    "SELECT id FROM t WHERE j = ANY (ARRAY[NULL, NULL])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[1, '2']) ORDER BY id",
    "SELECT id FROM t WHERE s = ANY (ARRAY['a', NULL]) ORDER BY id",
    // P2: = ANY (ARRAY[...]) and IN (...) are one expression to GROUP BY (no AST mark leaks
    // into the query identity).
    "SELECT (i IN (1, 2)) FROM t GROUP BY (i = ANY (ARRAY[1, 2])) ORDER BY 1",
    "SELECT (i = ANY (ARRAY[1, 2])) FROM t GROUP BY (i IN (1, 2)) ORDER BY 1",
    // P3: json and jsonb in one ARRAY (42846, the first item's type kept).
    "SELECT id FROM t WHERE i = ANY (ARRAY[j, jb])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[jb, j])",
    // P3: GREATEST and LEAST compare: json has no comparison function (42883).
    "SELECT GREATEST(j, j) FROM t",
    "SELECT LEAST(j, j) FROM t",
    "SELECT GREATEST(jb, jb) FROM t",
  ])
    await compare(sql, undefined, true);
});

it("answers every form Neon's round 3 of #63 (8ac4d272) named, as PostgreSQL does", async () => {
  for (const sql of [
    // P1: an untyped literal in an ARRAY takes the element's base type, never a column's modifier.
    "SELECT id FROM t WHERE '12345' = ANY (ARRAY[v3, '12345']) ORDER BY id",
    "SELECT id FROM t WHERE '123' = ANY (ARRAY[v3, '12345']) ORDER BY id",
    "SELECT id FROM t WHERE '12345' = ANY (ARRAY[c3, '12345']) ORDER BY id",
    "SELECT id FROM t WHERE 1.2345 = ANY (ARRAY[n52, '1.2345']) ORDER BY id",
    "SELECT id FROM t WHERE 1.23 = ANY (ARRAY[n52, '1.2345']) ORDER BY id",
    "SELECT id FROM t WHERE 999999.99 = ANY (ARRAY[n52, '999999.99']) ORDER BY id",
    // P2: an item of another type is ARRAY's 42804 before json beside jsonb's 42846.
    "SELECT id FROM t WHERE i = ANY (ARRAY[1, j, jb])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[j, 1, jb])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[j, jb, 1])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[jb, 1, j])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[NULL, j, jb])",
    // P2: a parameter a later item fixes to another type (42P08).
    "SELECT id FROM t WHERE b = ANY (ARRAY[true, $1, ($1 = 1)])",
    // P3: PostgreSQL's type names in ARRAY's 42804.
    "SELECT id FROM t WHERE i = ANY (ARRAY[1, true])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[1, 1.5, true])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[vc, true])",
    "SELECT id FROM t WHERE si = ANY (ARRAY[g, r, true])",
    // Types of different categories never match, whatever implicit cast joins them; an operator
    // still finds one (time = interval).
    "SELECT id FROM t WHERE i <> ALL (ARRAY[tm, iv]) ORDER BY id",
    "SELECT tm FROM t UNION SELECT iv FROM t",
    "SELECT CASE WHEN i = 1 THEN tm ELSE iv END FROM t",
    "SELECT 1 FROM t WHERE tm = iv",
  ])
    await compare(sql, undefined, true);
});

it("answers every form Neon's round 4 of #63 (9326c7a4) named, as PostgreSQL does", async () => {
  for (const sql of [
    // P2: a parameter unresolved when its item is lowered is UNKNOWN to the element type.
    "SELECT id FROM t WHERE i = ANY (ARRAY[1, $1, ($1 = true)])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[$1, 1, ($1 = true)])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[tm, $1, ($1 = iv)])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[j, $1, ($1 = 1)])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[true, $1, ($1 = 1)])",
    "SELECT id FROM t WHERE i = ANY (ARRAY[$1, true, ($1 = 1)])",
    // P2: the array's element type in the operator's refusal; the first name kept.
    "SELECT id FROM t WHERE i = ANY (ARRAY['1', v3]) ORDER BY id",
    "SELECT id FROM t WHERE i <> ALL (ARRAY['1', v3]) ORDER BY id",
    "SELECT id FROM t WHERE i = ANY (ARRAY['1', c3]) ORDER BY id",
    "SELECT id FROM t WHERE i = ANY (ARRAY[vc, ch, i]) ORDER BY id",
    "SELECT id FROM t WHERE i = ANY (ARRAY[ch, v3]) ORDER BY id",
    // P2: one category, no cast either way: the conversion refusal (42846).
    "SELECT 1 FROM t WHERE i = ANY (ARRAY[d, tm])",
    "SELECT 1 FROM t WHERE i = ANY (ARRAY[tm, d])",
    "SELECT 1 FROM t WHERE i = ANY (ARRAY[ts, tm])",
    "SELECT 1 FROM t WHERE i = ANY (ARRAY[tz, tm])",
    "SELECT 1 FROM t WHERE i = ANY (ARRAY[d, tm, 1])",
    "SELECT 1 FROM t WHERE i = ANY (ARRAY[u, j])",
    "SELECT 1 FROM t WHERE i = ANY (ARRAY[u, jb])",
    "SELECT d FROM t UNION SELECT tm FROM t",
    "SELECT CASE WHEN i = 1 THEN d ELSE tm END FROM t",
    "SELECT 1 FROM t WHERE jb IN (u)",
    // P3: items coerced in order: an earlier input error first.
    "SELECT id FROM t WHERE i = ANY (ARRAY[j, 'x', jb])",
  ])
    await compare(sql, undefined, true);
});

it("answers every form the round 4 review of #63 (74b63d1d) named, as PostgreSQL does", async () => {
  // Every refusal's message is compared, not only its SQLSTATE.
  for (const sql of [
    // P1: an IN list's columns are compared one by one, never in the list's common type
    // (transformAExprIn): row 4 holds numeric 2^53 + 1 beside bigint 2^53 and a NULL float8.
    "SELECT id FROM t WHERE n IN (g, f) ORDER BY id",
    "SELECT id, n IN (g, f) FROM t ORDER BY id",
    "SELECT id FROM t WHERE g IN (n, f) ORDER BY id",
    "SELECT id FROM t WHERE n NOT IN (g, f) ORDER BY id",
    "SELECT id FROM t WHERE '1' IN ('12345', b) ORDER BY id",
    "SELECT id FROM t WHERE '1' IN (i, '1.2345') ORDER BY id",
    "SELECT id FROM t WHERE n IN (g, 9007199254740993, 1) ORDER BY id",
    "SELECT id FROM t WHERE $1 IN ($2, i) ORDER BY id",
    // P2: json in an IN list names its common type, json.
    "SELECT id FROM t WHERE j IN ('1', '1') ORDER BY id",
    "SELECT id FROM t WHERE j NOT IN ('1', '1', i) ORDER BY id",
    "SELECT id FROM t WHERE j IN (NULL, NULL) ORDER BY id",
    "SELECT 1 FROM t WHERE j IN ($1, $2)",
    // P2: under NOT, the operator as written.
    "SELECT 1 FROM t WHERE NOT (i = s)",
    "SELECT 1 FROM t WHERE NOT (i < s)",
    "SELECT 1 FROM t WHERE NOT (i IN (1, true))",
    "SELECT 1 FROM t WHERE NOT (i NOT IN (1, true))",
    "SELECT 1 FROM t WHERE NOT (i IN (s))",
    "SELECT 1 FROM t WHERE NOT (i = ANY (ARRAY['1', v3]))",
    "SELECT 1 FROM t WHERE NOT (i <> ALL (ARRAY['1', v3]))",
    "SELECT 1 FROM t WHERE NOT (i BETWEEN 1 AND true)",
    "SELECT 1 FROM t WHERE NOT (i NOT BETWEEN tm AND tm)",
    "SELECT 1 FROM t WHERE NOT (i NOT BETWEEN SYMMETRIC 1 AND true)",
    "SELECT id FROM t WHERE NOT (i LIKE '1')",
    "SELECT 1 FROM t WHERE NOT (i IS TRUE)",
    "SELECT 1 FROM t WHERE NOT (i IS NOT FALSE)",
    "SELECT 1 FROM t WHERE NOT (i = 1 AND i = s)",
    "SELECT 1 FROM t AS a JOIN t AS b ON NOT (a.i = b.s)",
    "SELECT 1 FROM t GROUP BY i HAVING NOT (i = 'x'::text)",
    // P2: 42P08 needs the exact type deduced, not a cast to it.
    "SELECT id FROM t WHERE n = ANY (ARRAY[$1, 1.5, ($1 + 1)])",
    "SELECT id FROM t WHERE n IN ($1, 1.5, ($1 + 1))",
    "SELECT id FROM t WHERE $1 IN (1.5, ($1 + 1))",
    "SELECT id FROM t WHERE i = ANY (ARRAY[$1, g, ($1 + 1)])",
    // P2: an untyped $n is unknown in COALESCE, GREATEST, LEAST, CASE and UNION too.
    "SELECT COALESCE($1, ($1 = 1))",
    "SELECT GREATEST($1, ($1 = 1))",
    "SELECT LEAST($1, ($1 = 1))",
    "SELECT COALESCE($1, 1.5, ($1 + 1))",
    "SELECT CASE WHEN true THEN $1 ELSE ($1 = 1) END",
    "SELECT CASE WHEN true THEN $1 WHEN false THEN 1.5 ELSE ($1 + 1) END",
    "SELECT $1 UNION SELECT ($1 = 1)",
    // P3: input errors in item order, before a later item's conversion refusal.
    "SELECT id FROM t WHERE i = ANY (ARRAY[u, 'x', j])",
    "SELECT id FROM t WHERE b = ANY (ARRAY['t', 1])",
    "SELECT id FROM t WHERE 'x' IN (s, i) ORDER BY id",
    // P3: PostgreSQL's names for the construct.
    "SELECT COALESCE(i, true) FROM t",
    "SELECT GREATEST(i, true) FROM t",
    "SELECT LEAST(d, tm) FROM t",
    "SELECT tm FROM t UNION ALL SELECT iv FROM t",
    "SELECT i FROM t INTERSECT ALL SELECT b FROM t",
    "SELECT i FROM t EXCEPT ALL SELECT b FROM t",
    "VALUES (1), (true)",
    "SELECT * FROM (VALUES (1, 'a'), (true, 'b')) v(x, y)",
    "VALUES (DATE '2020-01-01'), (TIME '10:00')",
    "VALUES (1), ('x')",
    // P3: enums are category E; two of them are 42846.
    "SELECT e FROM te UNION SELECT e2 FROM te",
    "SELECT CASE WHEN id = 1 THEN e ELSE e2 END FROM te",
    "SELECT COALESCE(e, e2) FROM te",
    "SELECT 1 FROM te WHERE 1 = ANY (ARRAY[e, e2])",
    // P3: json beside jsonb is 42846 outside ARRAY too.
    "SELECT GREATEST(j, jb) FROM t",
    "SELECT GREATEST(jb, j) FROM t",
    "SELECT COALESCE(j, jb) FROM t",
    "SELECT COALESCE(jb, j) FROM t",
    "SELECT j FROM t UNION ALL SELECT jb FROM t",
    // A comparison takes numeric, not the column's numeric(5,2) (row 4's bigint overflows it).
    "SELECT id FROM t WHERE NULLIF(n52, g) IS NULL ORDER BY id",
    "SELECT id FROM t WHERE n52 = g ORDER BY id",
    "SELECT id FROM t WHERE n52 IN (1000, 2000) ORDER BY id",
  ])
    await compare(sql, undefined, true, true);
});

it("answers every form the round 5 review of #63 (f964d3a1) named, as PostgreSQL does", async () => {
  for (const sql of [
    // P1-1: under NOT, next/'s front-end passes still apply (upper-case names fold, USING and
    // NATURAL joins merge): the written operator is rebuilt over the current operands.
    "SELECT id FROM t WHERE NOT (I = 1) ORDER BY id",
    "SELECT id FROM t JOIN u USING (id) WHERE NOT (id = 1) ORDER BY id",
    "SELECT id FROM t NATURAL JOIN u WHERE NOT (id = 1) ORDER BY id",
    "SELECT id FROM t LEFT JOIN u USING (id) WHERE NOT (id IN (1, 3)) ORDER BY id",
    "SELECT id FROM t WHERE NOT (I BETWEEN 1 AND 1) ORDER BY id",
    "SELECT id FROM t WHERE NOT (S LIKE 'a%') ORDER BY id",
    "SELECT id FROM t WHERE NOT (B IS TRUE) ORDER BY id",
    "SELECT id FROM t WHERE NOT (I = 1 OR S = 'a') ORDER BY id",
    "SELECT 1 FROM t WHERE NOT (I = S)",
    "SELECT 1 FROM t JOIN u USING (id) WHERE NOT (i = s)",
    "SELECT 1 FROM t JOIN u USING (id) WHERE NOT (id = s)",
    "SELECT 1 FROM t NATURAL JOIN u WHERE NOT (id = s)",
    // P3: the names survive a subquery anywhere in the statement (its second optimizer pass),
    // and a De Morgan rewrite that fails on another branch.
    "SELECT 1 FROM t WHERE NOT (i = s) AND EXISTS (SELECT 1)",
    "SELECT 1 FROM t WHERE NOT (i = 1 AND i = s) AND EXISTS (SELECT 1)",
    "SELECT 1 FROM t WHERE NOT (i = s) AND i IN (SELECT id FROM u)",
    "SELECT 1 FROM t WHERE NOT (i = s AND EXISTS (SELECT 1))",
    "SELECT 1 FROM t WHERE NOT (i = s AND b)",
    "SELECT 1 FROM t WHERE NOT (i <> s) AND EXISTS (SELECT 1)",
    "SELECT 1 FROM t WHERE NOT (i IS NOT DISTINCT FROM s) AND EXISTS (SELECT 1)",
    "SELECT 1 FROM t WHERE NOT NOT NOT (i = s)",
    // Perf (round 6): the written form is lowered only when the rewritten one fails, from the
    // parameter types as they were before it: `$1` is still unknown on the left.
    "SELECT 1 FROM t WHERE NOT ($1 = ($1 = 1))",
    "SELECT 1 FROM t WHERE NOT ($1 = i AND $1 = b)",
    // P1-2: an IN list's constants take the common type without its length (typmod -1).
    "SELECT id FROM t WHERE v3 IN ('abcd', 'xyz') ORDER BY id",
    "SELECT id FROM t WHERE v3 NOT IN ('abcd', 'xyz') ORDER BY id",
    "SELECT id, v3 IN ('abcd', 'q') AS r FROM t ORDER BY id",
    "SELECT id FROM t WHERE v3 IN ('abc ', 'x') ORDER BY id",
    "SELECT id FROM t WHERE v3 IN ('abcd', 'xyz', s) ORDER BY id",
    "SELECT id FROM t WHERE c3 IN ('a  zz', 'q') ORDER BY id",
    "SELECT id FROM t WHERE vc IN ('aaaaaaaaaaX', '1') ORDER BY id",
    // P2-1: an outer query's columns are constants to a subquery (contain_vars_of_level 0).
    "SELECT id, (SELECT t.n IN (t.g, t.f) FROM u WHERE u.id = 1) AS r FROM t ORDER BY id",
    // ... and in an EXISTS, whose predicate the optimizer pushes into the probe block over t.
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE t.n IN (t.g, t.f)) ORDER BY id",
    "SELECT id FROM t WHERE i > 0 AND EXISTS (SELECT 1 FROM u WHERE t.n IN (t.g, t.f)) ORDER BY id",
    "SELECT id FROM t WHERE n IN (g, f) AND EXISTS (SELECT 1 FROM u WHERE u.k > t.i) ORDER BY id",
    // P3-1: an aggregate or window function without a column argument is no column.
    "SELECT 9007199254740993 IN (count(*) + 9007199254740991, 0.5::float8) AS r FROM t GROUP BY g ORDER BY g",
    "SELECT count(*) FROM t GROUP BY g HAVING 9007199254740993 IN (count(*) + 9007199254740991, 0.5::float8)",
    "SELECT id, n IN (row_number() OVER (ORDER BY id) + 9007199254740988, 0.5::float8) AS r FROM t ORDER BY id",
    // ... and one with a column argument is one.
    "SELECT 9007199254740993 IN (count(g) + 9007199254740991, 0.5::float8) AS r FROM t GROUP BY g ORDER BY g",
    // P3: 42P08 is exact for CHAR: `$1` takes bpchar from ch, then cannot be text for s.
    "SELECT 1 FROM t WHERE $1 IN (ch, s)",
    // Round 8, P1: an EXISTS over a derived table or CTE. The optimizer pushes the probe block's
    // predicate on into the derived block, in place of each column its definition: the outer
    // query's values still (they compared item by item, and row 4 was lost).
    "SELECT id FROM (SELECT id, n, g, f FROM t) AS x WHERE EXISTS (SELECT 1 FROM u WHERE x.n IN (x.g, x.f)) ORDER BY id",
    "WITH x AS (SELECT id, n, g, f FROM t) SELECT id FROM x WHERE EXISTS (SELECT 1 FROM u WHERE x.n IN (x.g, x.f)) ORDER BY id",
    "SELECT id FROM (SELECT id, n, g, f FROM (SELECT * FROM t) AS y) AS x WHERE EXISTS (SELECT 1 FROM u WHERE x.n IN (x.g, x.f)) ORDER BY id",
    "SELECT id FROM (SELECT DISTINCT id, n, g, f FROM t) AS x WHERE EXISTS (SELECT 1 FROM u WHERE x.n IN (x.g, x.f)) ORDER BY id",
    "SELECT id FROM (SELECT id, n + 0 AS n, g, f FROM t) AS x WHERE EXISTS (SELECT 1 FROM u WHERE x.n IN (x.g, x.f)) ORDER BY id",
    "SELECT x.id FROM (SELECT id, n, g, f FROM t) AS x JOIN u AS j ON j.id = x.id WHERE EXISTS (SELECT 1 FROM u WHERE x.n IN (x.g, x.f)) ORDER BY x.id",
    "SELECT id FROM (SELECT id, n, g, f FROM t) AS x WHERE NOT EXISTS (SELECT 1 FROM u WHERE x.n IN (x.g, x.f)) ORDER BY id",
    // Round 8, item 3: a derived table's column is a variable to the block reading it, though
    // its definition is a constant, a parameter or a window result, and the optimizer pushes
    // the predicate down with the definition in its place (main compared in one common type).
    "SELECT id FROM (SELECT id, n, 9007199254740992::bigint AS c FROM t) AS x WHERE n IN (c, 0.5::float8) ORDER BY id",
    "WITH x AS (SELECT id, n, 9007199254740992::bigint AS c FROM t) SELECT id FROM x WHERE n IN (c, 0.5::float8) ORDER BY id",
    "SELECT id FROM (SELECT id, n, 9007199254740992::bigint AS c, 0.5::float8 AS h FROM t) AS x WHERE n IN (c, h) ORDER BY id",
    "SELECT id FROM (SELECT id, n, 9007199254740992::bigint AS c FROM t) AS x WHERE n NOT IN (c, 0.5::float8) ORDER BY id",
    "SELECT id FROM (SELECT id, n, count(*) OVER () AS c FROM t) AS x WHERE n IN (c + 9007199254740988, 0.5::float8) ORDER BY id",
    "SELECT x.id FROM (SELECT id, n, 9007199254740992::bigint AS c FROM t) AS x JOIN u ON u.id = x.id WHERE x.n IN (x.c, 0.5::float8) ORDER BY x.id",
    // Round 9, P1: a FROM-less scalar subquery reads only its enclosing query's columns:
    // constants there (scalarPassthrough marks them), compared in one common type with 0.5.
    "SELECT id, (SELECT t.n IN (t.g, t.f)) AS r FROM t ORDER BY id",
    "SELECT id FROM t WHERE (SELECT t.n IN (t.g, t.f)) ORDER BY id",
    "SELECT id FROM t WHERE NOT (SELECT t.n IN (t.g, t.f)) ORDER BY id",
    "SELECT id, (SELECT x.n IN (x.c, x.h)) AS r FROM (SELECT id, n, 9007199254740992::bigint AS c, 0.5::float8 AS h FROM t) AS x ORDER BY id",
    // Round 9, P2: a scalar subquery over a derived table (inlineDerivedProjection): its constant
    // column is a variable of the subquery.
    "SELECT id, (SELECT d.dn IN (d.c, 0.5::float8) FROM (SELECT p2.n AS dn, 9007199254740992::bigint AS c FROM t AS p2 WHERE p2.id = t.id) AS d) AS r FROM t ORDER BY id",
    "SELECT id FROM t WHERE (SELECT d.dn IN (d.c, 0.5::float8) FROM (SELECT p2.n AS dn, 9007199254740992::bigint AS c FROM t AS p2 WHERE p2.id = t.id) AS d) ORDER BY id",
  ])
    await compare(sql, undefined, true, true);
});

it("types NULLIF's untyped parameter from its other argument, as PostgreSQL does", async () => {
  // Round 8 (P2): the arguments are coerced to their common type before either settles, so an
  // untyped `$1` takes it (character, varchar, integer, numeric): settled first, it was text,
  // and then 42P08 beside CHAR, 42804 beside integer or numeric(5,2).
  const outcome = async (run: () => Promise<Array<Record<string, unknown>>>) => {
    try {
      return { state: "00000", rows: (await run()).map((row) => Object.values(row).map(String)) };
    } catch (error) {
      const e = error as { code?: string; sqlState?: string };
      return { state: e.sqlState ?? e.code ?? String(error) };
    }
  };
  for (const [sql, params] of [
    ["SELECT NULLIF($1, ch) AS r FROM t ORDER BY id", ["1"]],
    ["SELECT id FROM t WHERE NULLIF($1, ch) IS NULL ORDER BY id", ["1"]],
    ["SELECT NULLIF($1, c3) AS r FROM t ORDER BY id", ["a"]],
    ["SELECT NULLIF($1, 'x'::char(3)) AS r", ["x"]],
    ["SELECT NULLIF($1, vc) AS r FROM t ORDER BY id", ["1"]],
    ["SELECT NULLIF($1, v3) AS r FROM t ORDER BY id", ["1"]],
    ["SELECT NULLIF($1, i) AS r FROM t ORDER BY id", ["1"]],
    ["SELECT NULLIF($1, n52) AS r FROM t ORDER BY id", ["1.5"]],
    ["SELECT NULLIF($1, ch) AS r, $1 = s AS e FROM t ORDER BY id", ["1"]],
  ] as const) {
    const expected = await outcome(
      async () => (await pg.query<Record<string, unknown>>(sql, [...params])).rows,
    );
    const actual = await outcome(() => Promise.resolve(next.execute(sql, [...params])));
    expect(actual, sql).toEqual(expected);
  }
});

it("types a set operation's untyped parameter from its partner, as PostgreSQL does", async () => {
  // Round 5 (P2): PostgreSQL leaves a set operation member's $n unknown until the columns are
  // matched, so the statements run (each compared with bound values).
  for (const [sql, params] of [
    ["SELECT $1 UNION SELECT 1.5", ["1"]],
    ["SELECT * FROM (VALUES ($1), (1)) v(x)", ["2"]],
    ["SELECT * FROM (VALUES ($1), (true)) v(x)", ["t"]],
    ["SELECT $1, $2 UNION ALL SELECT 1, 'a'", ["2", "b"]],
    // Round 6: beside VARCHAR, `$1` is text (varchar has no `=` of its own), so text is no
    // conflict; CHAR's own bpchar is (`$1 IN (ch, s)`, 42P08, above).
    ["SELECT id FROM t WHERE $1 IN (vc, s) ORDER BY id", ["a"]],
  ] as const) {
    const expected = (await pg.query<Record<string, unknown>>(sql, [...params])).rows.map((row) =>
      Object.values(row).map((value) => (typeof value === "string" ? value : String(value))),
    );
    const actual = next
      .execute(sql, [...params])
      .map((row) => Object.values(row).map((value) => String(value)));
    expect(actual, sql).toEqual(expected);
  }
});

it("keeps 42804 where PostgreSQL matches result types (UNION, CASE results)", async () => {
  for (const sql of [
    "SELECT i FROM t UNION SELECT b FROM t",
    "SELECT CASE WHEN i = 1 THEN 1 ELSE true END FROM t",
    "SELECT COALESCE(i, true) FROM t",
  ])
    await compare(sql);
});

for (const seed of seedsFor("next-operator-sqlstate", [0x6501, 0x6502]))
  it(`agrees with PostgreSQL on comparisons of every type pair (seed ${String(seed)})`, async () => {
    const reach = createReach("operator SQLSTATE", OPERATOR_SQLSTATE_REACH);
    await freshAuthority();
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...FORMS),
        fc.constantFrom(...OPERATORS),
        fc.oneof(
          {
            weight: 4,
            arbitrary: fc.constantFrom(...TYPES).map((type) => COLUMNS[type] as string),
          },
          { weight: 1, arbitrary: fc.constantFrom<string>(...UNTYPED) },
          // Round 6: the key a USING / NATURAL join merges.
          { weight: 1, arbitrary: fc.constant("id") },
        ),
        // Right operands: columns, or an untyped literal (NULL or '1') on that side too.
        fc.array(
          fc.oneof(
            {
              weight: 6,
              arbitrary: fc.constantFrom(...TYPES).map((type) => COLUMNS[type] as string),
            },
            // Round 5: two in eight, so lists mixing columns and constants are common.
            { weight: 2, arbitrary: fc.constantFrom<string>(...UNTYPED) },
          ),
          { minLength: 1, maxLength: 3 },
        ),
        // Round 5: the predicate under NOT, a third of the time.
        fc.integer({ min: 0, max: 2 }).map((n) => n === 0),
        // Round 6: t joined by USING or NATURAL JOIN, and column names in upper case.
        fc.constantFrom(...SOURCES),
        fc.boolean(),
        // Round 9: the derived tables, CTEs and precision operands round 8 added here live in
        // the rewrite-shape property below, so this mix (USING / NATURAL, upper case) is round 7's.
        async (form, operator, left, rights, not, source, upper) => {
          reach.beginHistory();
          const list =
            form === "in list" ||
            form === "not in list" ||
            form === "any array" ||
            form === "all array";
          if (list && rights.length > 1) reach.reach("multi-item list");
          // Rows too for the forms over an outer query's values (round 8: an EXISTS over a
          // derived table returned wrong rows; its SQLSTATE agreed).
          const rowsOf =
            list ||
            form === "outer in list" ||
            form === "outer exists in list" ||
            form === "window in list";
          const untyped = (UNTYPED as readonly string[]).includes(left);
          // Divergence `simple-case-untyped-test`: PostgreSQL types an untyped CASE test as
          // text; next/'s front end desugars CASE x WHEN v before lowering sees the test.
          if (untyped && form === "case when") return;
          if (untyped) reach.reach("untyped left");
          const literals = rights.filter((right) => (UNTYPED as readonly string[]).includes(right));
          if (literals.length > 0) reach.reach("untyped right");
          if (
            (form === "in list" || form === "not in list") &&
            literals.length >= 2 &&
            literals.length < rights.length
          )
            reach.reach("columns beside constants");
          const sql = joined(
            statement(
              form,
              operator,
              spelled(left, upper, source),
              rights.map((right) => spelled(right, upper, source)),
            ),
            source,
          );
          if (upper) reach.reach("upper-case names");
          if (sql.includes(" USING (id)")) reach.reach("using join");
          if (sql.includes(" NATURAL JOIN ")) reach.reach("natural join");
          if (source !== "t" && sql.includes(source) && [left, ...rights].includes("id"))
            reach.reach("merged column compared");
          if (form === "outer in list" && rights.length > 1) reach.reach("outer in list");
          if (form === "outer exists in list" && rights.length > 1)
            reach.reach("outer exists in list");
          if (form === "window in list") {
            // Main's gap, not this change's: the front end moves an untyped constant beside a
            // window below it, where it settles as text (`'1' IN (row_number() OVER w, i)` is
            // 42883 "text = bigint"; PostgreSQL types it from the item).
            if (untyped || literals.length > 0) return;
            reach.reach("window in list");
          }
          const negated = not ? negate(sql) : null;
          if (negated !== null) {
            reach.reach("negated");
            // Stated limits: a USING / NATURAL join's merged column inside a rewrite into several
            // conditions (BETWEEN), and a condition the optimizer pushes into a correlation
            // probe block (an EXISTS over outer columns), lose the negation's marks (the merge or
            // the pushdown rebuilds both the operand and the condition), so a refusal names the
            // complement: its SQLSTATE is compared, not the operator it names.
            const rebuilt =
              (source !== "t" && [left, ...rights].includes("id") && form.includes("between")) ||
              form === "outer exists in list";
            await compare(negated, reach, rowsOf, false, !rebuilt);
            // Agreed (compare throws otherwise) where PostgreSQL names the operator it lacks.
            if ((await authority(negated)).state === "42883") reach.reach("negated refusal");
            return;
          }
          await compare(sql, reach, rowsOf);
        },
      ),
      // Round 6: 1,000 runs (was 400), so the added dimensions still reach every state per seed.
      { seed, numRuns: 1000 },
    );
    reach.assertReached();
  }, 120_000);

/** IN lists over row 4's exact pair beside a float, a float constant or each other: an item
 * compared on its own (exact) and one in a common type with them (float8) give different rows. */
const PRECISE: ReadonlyArray<readonly [string, readonly string[]]> = [
  ["n", ["g", "f"]],
  ["g", ["n", "f"]],
  ["n", ["g", "r"]],
  ["n", ["g", "0.5::float8"]],
  ["g", ["n", "1"]],
  ["n", ["g", "n52"]],
];

for (const seed of seedsFor("next-operator-rewrites", [0x6521, 0x6522]))
  it(`types an IN item where it was written, through every rewrite (seed ${String(seed)})`, async () => {
    // #63 round 9: each rewrite that moves an IN item across a scope boundary (engine/
    // optimizer.ts `substitute`), its columns an enclosing query's or the block's own, with the
    // list under NOT or not, and a derived table's columns as columns or constants. Rows are
    // compared: a lost mark compares an item in the wrong type, and row 4 tells.
    const reach = createReach("operator rewrites", OPERATOR_REWRITE_REACH);
    await freshAuthority();
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...REWRITES),
        fc.boolean(),
        fc.constantFrom(...NEGATIONS),
        fc.oneof(
          { weight: 2, arbitrary: fc.constantFrom(...PRECISE) },
          {
            weight: 1,
            arbitrary: fc.tuple(
              fc.constantFrom(...TYPES).map((type) => COLUMNS[type] as string),
              fc.array(
                fc.oneof(
                  {
                    weight: 3,
                    arbitrary: fc.constantFrom(...TYPES).map((type) => COLUMNS[type] as string),
                  },
                  { weight: 1, arbitrary: fc.constantFrom<string>(...UNTYPED) },
                ),
                { minLength: 2, maxLength: 3 },
              ),
            ),
          },
        ),
        fc.boolean(),
        fc.constantFrom(...WRAPS),
        fc.boolean(),
        async (rewrite, outer0, negation, [left, rights], constants0, wrap, caseConstants) => {
          reach.beginHistory();
          // No rewrite has no enclosing query; only a derived table has columns to define.
          const outer = rewrite !== "plain" && outer0;
          const constants =
            constants0 &&
            (rewrite === "derived" ||
              ((rewrite === "scalar derived" || rewrite === "correlated") && !outer));
          const sql = rewriteStatement(
            rewrite,
            outer,
            negation,
            left,
            rights,
            constants,
            wrap,
            caseConstants,
          );
          reach.reach(outer ? `${rewrite} outer` : `${rewrite} own`);
          if (negation !== "in") reach.reach(`under ${negation}`);
          if (constants)
            reach.reach(caseConstants ? "case constant definitions" : "constant definitions");
          if (rewrite === "scalar derived" && !outer && wrap === "nested")
            reach.reach("scalar derived nested");
          if (rewrite === "derived") reach.reach(`derived ${wrap}`);
          if (PRECISE.some(([l, rs]) => l === left && rs === rights))
            reach.reach("precise operands");
          // Under NOT, a rewritten condition names its complement in a refusal (stated limit):
          // the SQLSTATE is compared, not the operator.
          // compare's own states (refusals, execution) are the other property's.
          const rowsOnly = {
            reach: (state: string) => {
              if (state === "rows compared") reach.reach(state);
            },
          } as unknown as Parameters<typeof compare>[1];
          await compare(sql, rowsOnly, true, false, negation !== "not" || rewrite === "plain");
        },
      ),
      {
        seed,
        numRuns: 600,
        examples: [
          // A derived table over another, its constants `+ 0`: the second push rebuilds the
          // first one's definitions (rewriteForInner's binary rebuild must keep their marks).
          ["derived", false, "in", ["n", ["g", "f"]], true, "nested", true],
          // A scalar subquery over two derived levels, CASE constants (mapChildExpressions).
          ["scalar derived", false, "in", ["n", ["g", "f"]], true, "nested", true],
        ],
      },
    );
    reach.assertReached();
  }, 180_000);
