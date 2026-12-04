/**
 * The common type of a column with a modifier (numeric(4,2), char(3), varchar(3)) beside a `$1`,
 * an untyped literal or NULL, in CASE (with and without ELSE, and under a constant WHEN),
 * COALESCE, UNION ALL, EXCEPT and a subquery; min, max, lag and first_value of the column, its
 * unary `+` and NULLIF; and a record (`ROW(…)`, a table's whole row). Through a query, a view,
 * CREATE TABLE AS and CREATE TABLE AS WITH NO DATA; sent as text, by a handle on its first plan,
 * by a handle re-planned after an unrelated DDL, and by a handle whose request was lost and
 * resent.
 *
 * Law:
 * - PostgreSQL 18 (select_common_type, select_common_typmod; transformCaseExpr adds an ELSE NULL
 *   to a CASE without one): the common type keeps a modifier only when every input has it, and
 *   an untyped literal, NULL and a `$n` have none. An aggregate's or window function's result has
 *   none (max over numeric(4,2) is numeric). Observed in PGlite: the rows, and the type of the
 *   query's analysis (a view of it, `format_type`).
 * - A CREATE TABLE AS column's type, modifier included, equals PostgreSQL's real CTAS column
 *   (lead's #87 r9 ruling 3): the planned target list's (createas.c, after eval_const_expressions,
 *   so `COALESCE(n42, NULL)` is numeric(4,2)), and the analysis's WITH NO DATA. Observed in
 *   PGlite: `format_type` of the created column, and a later INSERT's stored values and refusals
 *   (1.005 rounded or not, 123.45 stored or 22003). Where next/ cannot create that type, 0A000
 *   (CTAS_TYPE_NEXT_CANNOT_CREATE); a record column is PostgreSQL's 42P16 (`ROW(…)`), and a
 *   table's named composite 0A000 (#87 r9 ruling 1).
 * - The typed-refusal rule: next/ has no blank-padded semantics, so char(n) beside a value is
 *   refused 0A000 (CHAR_BESIDE_A_VALUE_IS_REFUSED), never answered with text semantics.
 * - The same request means the same thing on every plan of it (protocol.ts "Exactly-once"; #87 r6
 *   ruling 2): text, the first plan, a re-plan and a resend answer alike.
 * - Every refusal a client can reach carries a SQLSTATE (#87 r9 ruling 1).
 *
 * #87 r8 review: r8 typed char(3) beside 'ab ' as text (`COALESCE(c3, 'ab ')` answered `ab `);
 * a view or CTAS of char(3) beside NULL failed with CatalogChangeError and no SQLSTATE; a prepared
 * CTAS of COALESCE(c3, $1) failed on its first plan and wrote `ab ` on a re-plan; a CASE without
 * ELSE kept numeric(4,2); and no test drew an untyped literal or NULL beside numeric(4,2) (mutants
 * MU and MN survived). #87 r9 review: the CTAS wrapper compared PostgreSQL's analysis, never its
 * created column (CTAS of `COALESCE(n42, NULL)` was numeric, then stored 1.005 where PostgreSQL
 * rounds it); max and lag kept numeric(4,2); a record CTAS stored JSON; no form drew any of them.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import {
  BOUND_EXPRESSION_IDENTITY_REACH,
  COMMON_TYPE_MODIFIER_REACH,
  COMMON_TYPE_MODIFIER_TREE_REACH,
  EMPTY_GROUPING_SET_REACH,
  MERGE_EXPRESSION_IDENTITY_REACH,
  createReach,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { EXECUTOR_COSTS } from "../exec/executor.js";
import { createLowerer } from "../lower/create.js";
import { ProtocolClient } from "../owner/client.js";
import {
  BOUNDED_TEXT_COMMON_TYPE_RENDERS_TEXT,
  CHAR_BESIDE_A_VALUE_IS_REFUSED,
  CTAS_TYPE_NEXT_CANNOT_CREATE,
  NOOP_CAST_AGG_WINDOW_TARGET_MATCH,
  NUMERIC_WINDOW_MAX_IS_REFUSED,
} from "./divergences.js";
import { droppingLink, setup, until } from "./live-runtime.test-support.js";

vi.setConfig({ testTimeout: 600_000 });

const COLUMNS = ["NUMERIC(4,2)", "CHAR(3)", "VARCHAR(3)"] as const;
type Column = (typeof COLUMNS)[number];
/** Values beside the column: one that fits it, one wider than it. */
const VALUES: Record<Column, readonly [string, string]> = {
  "NUMERIC(4,2)": ["1.005", "12345.678"],
  "CHAR(3)": ["ab ", "abcd"],
  "VARCHAR(3)": ["ab ", "abcd"],
};
/** Values (SQL literals) a later INSERT writes into the created table, by the source column. */
const LATER: Record<Column, readonly string[]> = {
  "NUMERIC(4,2)": ["1.005", "123.45"],
  "CHAR(3)": ["'ab'"],
  "VARCHAR(3)": ["'ab'", "'abcd'"],
};
const TIMINGS = ["text", "first plan", "re-plan", "resend"] as const;
/** The source's column `o`: the column's type with another modifier (char(m) beside char(n)). */
const OTHER: Record<Column, string> = {
  "NUMERIC(4,2)": "NUMERIC(5,1)",
  "CHAR(3)": "CHAR(5)",
  "VARCHAR(3)": "VARCHAR(5)",
};
/** Another type of the column's category, which a join may merge it with. */
const OTHER_TYPE: Record<Column, string> = {
  "NUMERIC(4,2)": "INT",
  "CHAR(3)": "TEXT",
  "VARCHAR(3)": "TEXT",
};
/**
 * The common type itself, unconstrained: the side an INNER merge keeps, since it needs no
 * coercion where the column does (#87 r15 review P1-2; parse_clause.c buildMergedJoinVar).
 */
const COMMON: Record<Column, string> = {
  "NUMERIC(4,2)": "NUMERIC",
  "CHAR(3)": "TEXT",
  "VARCHAR(3)": "TEXT",
};
/** `u.c`'s type for each `joined` draw (a bare `varchar` is drawn beside a string column only). */
const JOINED = (c: { column: Column; joined: string }) =>
  c.joined === "same"
    ? c.column
    : c.joined === "other modifier"
      ? OTHER[c.column]
      : c.joined === "other type"
        ? OTHER_TYPE[c.column]
        : c.joined === "common type"
          ? COMMON[c.column]
          : "VARCHAR";
/**
 * How the query reads the column: from `t`, or as the merged column of a JOIN … USING (c) or a
 * NATURAL join of `t` with `u`, whose `c` is the same type, another modifier or another type
 * (#87 r14 review P1-A; PostgreSQL's buildMergedJoinVar: select_common_type and
 * select_common_typmod over both sides, the kept side coerced; FULL is a COALESCE of both).
 */
const JOINS = [
  "USING",
  "LEFT USING",
  "RIGHT USING",
  "FULL USING",
  "NATURAL",
  "NATURAL LEFT",
  "NATURAL FULL",
] as const;

/** Forms that put a value beside the column; the others read the column alone. */
const BESIDE = [
  "CASE",
  "CASE without ELSE",
  "CASE WHEN true",
  "CASE WHEN false",
  "COALESCE",
  "COALESCE, value first",
  "UNION",
  "EXCEPT",
  "subquery",
  // lag/lead's anycompatible pair resolves the value before the default (#87 r14 review P1-B).
  "lag, value first",
  "lag, default first",
] as const;
const ALONE = [
  "CASE of the column alone",
  "aggregate",
  "window",
  "unary plus",
  "NULLIF",
  "ROW",
  "whole row",
  // A `$1` read bare, which a comparison with the column types (#87 r14 review P2-1: under
  // listed-default-accept, CTAS of it over char(n) was XX000).
  "$1 typed by a comparison",
  // The column bare in a grouped or deduplicated block (#87 r15 review P1-1: a merged column of
  // two types was refused 42803 there).
  "GROUP BY",
  "DISTINCT",
] as const;
/** Forms over a numeric column only (PostgreSQL has no unary `+` of text). */
const NUMERIC_ONLY: readonly string[] = ["unary plus", "NULLIF"];
const RECORDS: readonly string[] = ["ROW", "whole row"];
const CTAS = "CREATE TABLE AS";
const NO_DATA = "CREATE TABLE AS WITH NO DATA";

const caseArb = fc
  .record({
    column: fc.constantFrom(...COLUMNS),
    /**
     * Untyped (`$1`, a literal, NULL) or typed: a column of the same family (text, numeric) or a
     * typed NULL (`CAST(NULL AS varchar)`, `NULL::numeric`; #87 r12 review P1-2, P2-1).
     */
    beside: fc.oneof(
      {
        arbitrary: fc.constantFrom(
          "$1" as const,
          "literal" as const,
          "NULL" as const,
          "typed" as const,
          "typed NULL" as const,
          "other modifier" as const,
        ),
        weight: 2,
      },
      fc.constantFrom("$1" as const, "typed NULL" as const),
    ),
    // COALESCE and CREATE TABLE AS drawn more often: the planned type (a dropped NULL `$1`, a
    // relabelled typed NULL) is reached only there.
    form: fc.oneof(
      { arbitrary: fc.constantFrom(...BESIDE, ...ALONE), weight: 3 },
      {
        arbitrary: fc.constantFrom("COALESCE" as const, "COALESCE, value first" as const),
        weight: 2,
      },
      // The numeric-only forms, which a join composes with (`+c` over a merged column), and the
      // grouped forms, which read a merged column bare.
      fc.constantFrom(
        "unary plus" as const,
        "NULLIF" as const,
        "GROUP BY" as const,
        "DISTINCT" as const,
      ),
    ),
    wrapper: fc.oneof(
      { arbitrary: fc.constantFrom("query" as const, "view" as const, CTAS, NO_DATA), weight: 3 },
      fc.constant(CTAS),
    ),
    /** The value beside the column, or which function reads it alone (max / min, lag / first_value). */
    value: fc.constantFrom(0 as const, 1 as const),
    /** Row 1's column holds a value (next/ writes no non-NULL bounded text: numeric only). */
    stored: fc.boolean(),
    /** `$1` is bound to NULL (PostgreSQL's CTAS plans with it: `COALESCE(n42, NULL)`). */
    nullParameter: fc.boolean(),
    join: fc.oneof(fc.constant("none" as const), fc.constantFrom(...JOINS)),
    joined: fc.constantFrom(
      "same" as const,
      "other modifier" as const,
      "other type" as const,
      "common type" as const,
      "bare varchar" as const,
    ),
  })
  .map((c) => (c.form === "$1 typed by a comparison" ? { ...c, beside: "$1" as const } : c))
  .map((c) => (c.beside === "$1" ? c : { ...c, nullParameter: false }))
  // A form that reads the column alone has nothing beside it; a CASE whose results are all the
  // column, with no ELSE, can drop the modifier only by its implicit ELSE NULL (#87 r8 review).
  .map((c) =>
    (ALONE as readonly string[]).includes(c.form) && c.form !== "$1 typed by a comparison"
      ? { ...c, beside: "NULL" as const }
      : c,
  )
  // A record reads `t` by name and is tested as a table column, not rendered as JSON. Keep
  // those draws on their applicable source and wrappers rather than discarding most of them.
  .map((c): typeof c =>
    RECORDS.includes(c.form)
      ? { ...c, join: "none", wrapper: c.wrapper === NO_DATA ? NO_DATA : CTAS }
      : c,
  )
  // A view cannot have parameters (PostgreSQL 08P01, next/ 42P02); a record is drawn for a table
  // only (a query or view reads it as text, a JSON rendering next/ refuses); next/'s EXCEPT has no
  // blank-padded equality (lower/from.ts, a feature refusal of its own).
  .filter((c) => !(c.wrapper === "view" && c.beside === "$1"))
  .filter((c) => !(c.form === "EXCEPT" && c.column === "CHAR(3)"))
  .filter((c) => !NUMERIC_ONLY.includes(c.form) || c.column === "NUMERIC(4,2)")
  // numeric and character varying have no common type (42804 on both): a bare varchar is a
  // string column's other side.
  .filter((c) => c.joined !== "bare varchar" || c.column !== "NUMERIC(4,2)")
  // PostgreSQL refuses a `$1` deduced as two types (42P08) where next/ answers (pre-existing on
  // main, filed as PARAM_DEDUCED_TWO_TYPES): the form is drawn where next/ refuses it as
  // CHAR_BESIDE_A_VALUE_IS_REFUSED, a char(n) column in CREATE TABLE AS.
  .filter(
    (c) =>
      c.form !== "$1 typed by a comparison" ||
      (c.column === "CHAR(3)" && (c.wrapper === CTAS || c.wrapper === NO_DATA)),
  )
  // A bounded varchar needs a relabel here. Also draw a bare read over a listed text side that
  // needs no relabel, so the kept node must not inherit its original allow-list mark.
  .map((c) =>
    c.column === "VARCHAR(3)" &&
    c.joined === "bare varchar" &&
    c.join !== "none" &&
    c.wrapper !== "query" &&
    c.stored
      ? {
          ...c,
          form: "bare merge with text" as const,
          join: c.value === 0 ? ("LEFT USING" as const) : ("RIGHT USING" as const),
          beside: "NULL" as const,
          nullParameter: false,
        }
      : c,
  );
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

const numeric = (c: Case) => c.column === "NUMERIC(4,2)";
const valueSql = (c: Case) =>
  c.beside === "$1"
    ? "$1"
    : c.beside === "NULL"
      ? "NULL"
      : c.beside === "typed"
        ? numeric(c)
          ? "n"
          : "tx"
        : c.beside === "typed NULL"
          ? numeric(c)
            ? "NULL::numeric"
            : "CAST(NULL AS varchar)"
          : c.beside === "other modifier"
            ? "o"
            : `'${VALUES[c.column][c.value]}'`;
/** The query's FROM: `t`, or `t` joined with `u` on the merged column `c`. */
function fromSql(c: Case): string {
  if (c.join === "none") return "t";
  if (c.join.startsWith("NATURAL")) return `t ${c.join} JOIN u`;
  const reversed = c.form === "bare merge with text" && c.join === "RIGHT USING";
  return `${reversed ? "u" : "t"} ${c.join.replace(/ ?USING$/u, "")} JOIN ${reversed ? "t" : "u"} USING (c)`;
}
const params = (c: Case) =>
  c.beside !== "$1" ? [] : [c.nullParameter ? null : VALUES[c.column][c.value]];
function query(c: Case): string {
  const v = valueSql(c);
  const t = fromSql(c);
  const typed = c.beside === "typed" || c.beside === "other modifier";
  switch (c.form) {
    case "UNION":
      return `SELECT c AS x FROM ${t} UNION ALL SELECT ${v}${typed ? " FROM t" : ""}`;
    case "EXCEPT":
      return `SELECT c AS x FROM ${t} EXCEPT SELECT ${v}${typed ? " FROM t" : ""}`;
    case "COALESCE, value first":
      return `SELECT COALESCE(${v}, c) AS x FROM ${t}`;
    case "subquery":
      return `SELECT x FROM (SELECT COALESCE(c, ${v}) AS x FROM ${t}) s`;
    case "lag, value first":
      return `SELECT ${c.value === 0 ? "lag" : "lead"}(c, 1, ${v}) OVER (ORDER BY id) AS x FROM ${t}`;
    case "lag, default first":
      return `SELECT ${c.value === 0 ? "lag" : "lead"}(${v}, 1, c) OVER (ORDER BY id) AS x FROM ${t}`;
    case "$1 typed by a comparison":
      return `SELECT $1 AS x FROM ${t} WHERE c = $1 OR true`;
    case "aggregate":
      return `SELECT ${c.value === 0 ? "max" : "min"}(c) AS x FROM ${t}`;
    case "window":
      return `SELECT ${c.value === 0 ? "lag" : "first_value"}(c) OVER (ORDER BY id) AS x FROM ${t}`;
    case "unary plus":
      return `SELECT +c AS x FROM ${t}`;
    case "NULLIF":
      return `SELECT NULLIF(c, ${c.value === 0 ? "1" : "1.25"}) AS x FROM ${t}`;
    case "ROW":
      return `SELECT ROW(c, id) AS x FROM ${t}`;
    case "whole row":
      return "SELECT t AS x FROM t";
    case "bare merge with text":
      return `SELECT c AS x FROM ${t}`;
    case "GROUP BY":
      return `SELECT c AS x FROM ${t} GROUP BY c`;
    case "DISTINCT":
      return `SELECT DISTINCT c AS x FROM ${t}`;
    default:
  }
  const expression =
    c.form === "CASE"
      ? `CASE WHEN id = 1 THEN c ELSE ${v} END`
      : c.form === "CASE without ELSE"
        ? `CASE WHEN id = 1 THEN c WHEN id = 2 THEN ${v} END`
        : c.form === "CASE WHEN true"
          ? `CASE WHEN true THEN c ELSE ${v} END`
          : c.form === "CASE WHEN false"
            ? `CASE WHEN false THEN ${v} ELSE c END`
            : c.form === "CASE of the column alone"
              ? "CASE WHEN id = 1 THEN c END"
              : `COALESCE(c, ${v})`;
  return `SELECT ${expression} AS x FROM ${t}`;
}
const READ = (from: string) => `SELECT CAST(x AS TEXT) AS v, x FROM ${from} ORDER BY 1`;
const statement = (c: Case) =>
  c.wrapper === "query"
    ? READ(`(${query(c)}) s`)
    : c.wrapper === "view"
      ? `CREATE VIEW w AS ${query(c)}`
      : `CREATE TABLE w AS ${query(c)}${c.wrapper === NO_DATA ? " WITH NO DATA" : ""}`;
// `tx` holds trailing blanks, which a bpchar comparison ignores and a text one keeps.
// `u` joins on `c` (u.c = 1.25 meets t's stored row when they share a type, as 1 does as an int
// and 1.250 as the common type, whose display scale shows which side an INNER merge kept); next/
// writes no non-NULL bounded text yet, so a string `u.c` is NULL.
const source = (c: Case) => [
  `CREATE TABLE t (id INT, c ${c.form === "bare merge with text" ? "TEXT" : c.column}, tx TEXT, n NUMERIC, o ${OTHER[c.column]})`,
  `INSERT INTO t VALUES (1, ${c.form === "bare merge with text" ? "'ab  '" : c.stored && numeric(c) ? "1.25" : "NULL"}, 'ab  ', 2.5, ${numeric(c) ? "1.3" : "NULL"}), (2, NULL, NULL, NULL, NULL)`,
  ...(c.join === "none"
    ? []
    : [
        `CREATE TABLE u (c ${JOINED(c)}, uy INT)`,
        `INSERT INTO u VALUES (${!numeric(c) ? "NULL" : c.joined === "other type" ? "1" : c.joined === "common type" ? "1.250" : "1.25"}, 1), (NULL, 2)`,
      ]),
];
/** The INSERTs into a created table, after it: they show its column's modifier in its data. */
const later = (c: Case) =>
  (c.wrapper === CTAS || c.wrapper === NO_DATA) && !RECORDS.includes(c.form)
    ? LATER[c.column].map((value) => `INSERT INTO w (x) VALUES (${value})`)
    : [];

type Outcome =
  | {
      readonly ok: true;
      readonly type: string;
      readonly rows: string;
      /** Each later INSERT's outcome: "ok" or its SQLSTATE. */
      readonly writes: readonly string[];
    }
  | { readonly ok: false; readonly code: string };

const codeOf = (error: unknown) => {
  const code = (error as { sqlState?: unknown }).sqlState;
  return typeof code === "string"
    ? code
    : `no SQLSTATE: ${(error as { name?: string }).name ?? ""} ${String((error as { message?: unknown }).message)}`;
};

/** A SQL refusal of a statement PostgreSQL accepted is a property failure, not an oracle crash. */
function accepted(client: ProtocolClient, sql: string) {
  return client.query(sql).catch((error: unknown) => {
    const code = codeOf(error);
    if (!/^[0-9A-Z]{5}$/u.test(code)) throw error;
    return expect.fail(`${sql}: PostgreSQL accepted the query; next/ refused ${code}`);
  });
}

/** Reuse one PGlite per seed, with no user catalog objects or SQL preparations between draws. */
async function emptied(pg: PGlite): Promise<PGlite> {
  await pg.exec("DROP SCHEMA IF EXISTS s CASCADE; CREATE SCHEMA s; SET search_path = s");
  const left = await pg.query<{ n: number }>(
    `SELECT ((SELECT count(*) FROM pg_class WHERE oid >= 16384)
           + (SELECT count(*) FROM pg_type WHERE oid >= 16384)
           + (SELECT count(*) FROM pg_proc WHERE oid >= 16384)
           + (SELECT count(*) FROM pg_namespace WHERE oid >= 16384 AND nspname <> 's')
           + (SELECT count(*) FROM pg_prepared_statements))::int AS n`,
  );
  expect(left.rows[0]?.n, "a draw starts from an empty catalog").toBe(0);
  return pg;
}

// Only these statement errors are outcomes of this generator. An oracle failure must
// escape even when next/ legitimately refuses this draw.
function oracleCode(error: unknown): string {
  const code = (error as { code?: string } | null)?.code;
  if (!code || !["22001", "22003", "42P02", "42P08", "42P16"].includes(code)) throw error;
  return code;
}

const mergedPairArb = fc.record({
  form: fc.constantFrom("aggregate", "division", "GROUP BY", "DISTINCT"),
  qualifiedFirst: fc.boolean(),
  integerOnRight: fc.boolean(),
  ctas: fc.boolean(),
  scale: fc.integer({ min: 1, max: 4 }),
});
type MergedPair = typeof mergedPairArb extends fc.Arbitrary<infer T> ? T : never;
const formsAndPairs = fc.oneof(
  { weight: 11, arbitrary: caseArb },
  mergedPairArb.map((pair) => ({ pair })),
);

/** PostgreSQL matches group expressions after flattening join aliases and shares aggregates only
 * with equal arguments (parse_agg.c and prepagg.c). With an int joined to a numeric, the merged
 * key reads the numeric while the qualified int still divides as an integer. */
async function comparePair(
  oracle: PGlite,
  { form, qualifiedFirst, integerOnRight, ctas, scale }: MergedPair,
): Promise<void> {
  const int = integerOnRight ? "r" : "l";
  const decimal = integerOnRight ? "l" : "r";
  const setupSql = [
    `CREATE TABLE ${int} (k INTEGER)`,
    `CREATE TABLE ${decimal} (k NUMERIC)`,
    `INSERT INTO ${int} VALUES (1), (3), (3)`,
    `INSERT INTO ${decimal} VALUES (1.000), (3.${"0".repeat(scale)})`,
  ];
  const aggregate = form === "aggregate" || form === "division";
  const qualified = `${int}.k`;
  const mergeOutput = aggregate ? "max(k)" : "k";
  const intOutput =
    form === "division" ? `max(${qualified}) / 2` : aggregate ? `max(${qualified})` : qualified;
  const outputs: [string, string] = qualifiedFirst
    ? [intOutput, mergeOutput]
    : [mergeOutput, intOutput];
  const keys = qualifiedFirst ? `${qualified}, k` : `k, ${qualified}`;
  const query = `SELECT ${form === "DISTINCT" ? "DISTINCT " : ""}${outputs[0]} AS x, ${outputs[1]} AS y FROM l JOIN r USING (k)${form === "GROUP BY" ? ` GROUP BY ${keys}` : ""}`;
  const read = `SELECT x, y, x::text AS xx, y::text AS yy FROM ${ctas ? "w" : `(${query}) s`} ORDER BY xx, yy`;
  const pg = await emptied(oracle);
  const db = await setup();
  try {
    for (const sql of ctas ? [...setupSql, `CREATE TABLE w AS ${query}`] : setupSql) {
      await pg.exec(sql);
      await accepted(db.client, sql);
    }
    const want = await pg.query<{ xx: string; yy: string }>(read);
    const got = await accepted(db.client, read);
    expect(
      got.rows().map((row) => row.slice(2)),
      query,
    ).toEqual(want.rows.map(({ xx, yy }) => [xx, yy]));
    const { rows: types } = await pg.query<{ x: string; y: string }>(
      ctas
        ? `SELECT format_type(x.atttypid, x.atttypmod) AS x, format_type(y.atttypid, y.atttypmod) AS y
           FROM pg_attribute x JOIN pg_attribute y USING (attrelid)
           WHERE attrelid = 'w'::regclass AND x.attnum = 1 AND y.attnum = 2`
        : `SELECT pg_typeof(x)::text AS x, pg_typeof(y)::text AS y FROM (${query}) s LIMIT 1`,
    );
    expect(
      got.columns.slice(0, 2).map(({ sqlType }) => sqlType),
      query,
    ).toEqual([types[0]?.x, types[0]?.y]);
  } finally {
    await db.close();
  }
}

/**
 * PostgreSQL's outcome: its rows, and the type of the query's analysis for a query and a view
 * (a view of it), the created column's for CREATE TABLE AS; or its refusal. `analysed` is the
 * analysis's type for every wrapper (null when PostgreSQL makes no view of it).
 */
async function postgres(
  oracle: PGlite,
  c: Case,
): Promise<{ outcome: Outcome; analysed: string | null }> {
  const pg = await emptied(oracle);
  const formatOf = async (relation: string) =>
    (
      await pg.query<{ type: string }>(
        `SELECT format_type(atttypid, atttypmod) AS type FROM pg_attribute WHERE attrelid = '${relation}'::regclass AND attname = 'x'`,
      )
    ).rows[0]?.type ?? "?";
  try {
    for (const sql of source(c)) await pg.exec(sql);
    let analysed: string | null = null;
    try {
      // `$1` and an untyped literal are both UNKNOWN to select_common_type, with no modifier.
      await pg.exec(
        `CREATE VIEW analysed AS ${query(c).replace("$1", `'${VALUES[c.column][c.value]}'`)}`,
      );
      analysed = await formatOf("analysed");
    } catch (error) {
      oracleCode(error);
      analysed = null;
    }
    try {
      const ran = await pg.query<{ v: string | null }>(statement(c), params(c));
      const created = c.wrapper === CTAS || c.wrapper === NO_DATA;
      const type = created ? await formatOf("w") : (analysed ?? "?");
      const writes: string[] = [];
      for (const sql of later(c))
        try {
          await pg.exec(sql);
          writes.push("ok");
        } catch (error) {
          writes.push(oracleCode(error));
        }
      const rows = c.wrapper === "query" ? ran : await pg.query<{ v: string | null }>(READ("w"));
      return {
        outcome: { ok: true, type, rows: JSON.stringify(rows.rows.map((row) => row.v)), writes },
        analysed,
      };
    } catch (error) {
      return {
        outcome: { ok: false, code: oracleCode(error) },
        analysed,
      };
    }
  } finally {
    await pg.exec("DROP SCHEMA s CASCADE");
  }
}

/** next/ on a fresh owner, at one timing, through a protocol client. */
async function minnow(c: Case, timing: (typeof TIMINGS)[number]): Promise<Outcome> {
  const db = await setup();
  const link = droppingLink(db.server);
  const links = [link];
  const client = new ProtocolClient();
  try {
    await client.connect(link.port);
    for (const sql of source(c)) await db.client.query(sql);
    let ran: ReturnType<ProtocolClient["query"]>;
    if (timing === "text") ran = client.query(statement(c), params(c));
    else {
      let id: number;
      try {
        id = (await client.prepare(statement(c))).id;
      } catch (error) {
        return { ok: false, code: codeOf(error) };
      }
      if (timing === "re-plan") await db.client.query("CREATE TABLE unrelated (i INT)");
      if (timing === "resend") link.dropStatement = true;
      ran = client.execute(id, params(c));
      if (timing === "resend") {
        // Lost before any owner saw it; the client resends it on its next connection.
        await until(() => link.dropped);
        const next = droppingLink(db.server);
        links.push(next);
        await client.reconnect(next.port);
      }
    }
    let result: Awaited<typeof ran>;
    try {
      result = await ran;
    } catch (error) {
      return { ok: false, code: codeOf(error) };
    }
    const writes: string[] = [];
    for (const sql of later(c))
      try {
        await db.client.query(sql);
        writes.push("ok");
      } catch (error) {
        writes.push(codeOf(error));
      }
    try {
      if (c.wrapper !== "query") result = await db.client.query(READ("w"));
    } catch (error) {
      return { ok: false, code: codeOf(error) };
    }
    return {
      ok: true,
      type: result.columns[1]?.sqlType ?? "?",
      rows: JSON.stringify(result.rows().map((row) => row[0])),
      writes,
    };
  } finally {
    client.close();
    for (const each of links) each.close();
    await db.close();
  }
}

/** PostgreSQL's outcome as next/ declares it (divergences.ts), each mapped narrowly. */
function expected(c: Case, pg: Outcome, analysed: string | null): Outcome {
  if (!pg.ok) {
    // This form deliberately exercises Minnow's earlier refusal of an unsupported char
    // comparison. PostgreSQL can compare the join columns but rejects its inconsistent $1.
    if (c.form === "$1 typed by a comparison" && pg.code === "42P08")
      return { ok: false, code: "0A000" };
    return pg;
  }
  // CHAR_BESIDE_A_VALUE_IS_REFUSED: an untyped value beside char(n), or a typed one after it
  // (select_common_type keeps the first of two string types: bpchar).
  const untypedValue = c.beside === "$1" || c.beside === "literal";
  if (c.column === "CHAR(3)" && (untypedValue || (c.beside !== "NULL" && analysed === "bpchar")))
    return { ok: false, code: "0A000" };
  // WITH NO DATA does not execute the FULL join. If PostgreSQL's target was typed as text
  // (for example a CASE with a text ELSE), creating the column requires no bpchar comparison.
  const textWithoutJoin =
    c.wrapper === NO_DATA &&
    (c.join === "FULL USING" || c.join === "NATURAL FULL") &&
    pg.type === "text";
  if (c.column === "CHAR(3)" && c.join !== "none" && c.joined !== "same" && !textWithoutJoin)
    return { ok: false, code: "0A000" };
  // A merged column with a bare varchar side is unlisted (lead's #87 r15 ruling 6; the r15
  // review's P2-1): created or viewed, any form over it is refused, whatever PostgreSQL types it.
  if (c.joined === "bare varchar" && c.join !== "none" && c.wrapper !== "query")
    return { ok: false, code: "0A000" };
  // A view's column has the analysis's type; next/ has no bpchar or character varying without a
  // length, so such a column is refused (CTAS_TYPE_NEXT_CANNOT_CREATE; #87 r15 ruling 8).
  if (c.wrapper === "view" && (pg.type === "bpchar" || pg.type === "character varying"))
    return { ok: false, code: "0A000" };
  if (c.wrapper === CTAS || c.wrapper === NO_DATA) {
    const refused = { ok: false, code: "0A000" } as const; // CTAS_TYPE_NEXT_CANNOT_CREATE
    // A type next/ has no column for: an unbounded bpchar or character varying, a composite.
    if (pg.type === "bpchar" || pg.type === "character varying" || c.form === "whole row")
      return refused;
    // A planned type next/ does not follow: a subquery's that differs from its analysis (the
    // planner may or may not flatten it).
    if (c.wrapper === CTAS && c.form === "subquery" && pg.type !== analysed) return refused;
    // A COALESCE of a `$1` bound to NULL, which PostgreSQL's plan drops (numeric(4,2)); next/
    // types the column for a non-NULL value (numeric, PostgreSQL's type for it) and refuses NULL.
    // (Only where the NULL keeps a modifier the analysis drops: a merged USING column of two
    // modifiers is numeric either way.)
    if (
      c.wrapper === CTAS &&
      c.nullParameter &&
      pg.type !== analysed &&
      (c.form === "COALESCE" || c.form === "COALESCE, value first" || c.form === "subquery")
    )
      return refused;
    // next/ writes no non-NULL value into a bounded text column yet (exec/kernels/cast.ts: the
    // bounded text casts come with the text kernels): not a folded varchar(n) CTAS's text rows,
    // and not a later INSERT, as into any table's; the rows those INSERTs wrote are not there.
    if (c.wrapper === CTAS && /^character varying\(\d+\)$/u.test(pg.type) && pg.type !== analysed)
      return refused;
    if (/^character(?: varying)?\(\d+\)$/u.test(pg.type)) {
      const rows = JSON.parse(pg.rows) as Array<string | null>;
      later(c).forEach((sql, index) => {
        const written = /VALUES \('(.*)'\)$/u.exec(sql)?.[1];
        const at = written === undefined || pg.writes[index] !== "ok" ? -1 : rows.indexOf(written);
        if (at !== -1) rows.splice(at, 1);
      });
      return { ...pg, rows: JSON.stringify(rows), writes: pg.writes.map(() => "0A000") };
    }
    return pg;
  }
  if (c.column === "CHAR(3)" && pg.type === "bpchar") return { ...pg, type: "character(3)" }; // CHAR_BESIDE_A_VALUE_IS_REFUSED, beside NULL
  if (pg.type === "character varying") return { ...pg, type: "text" }; // BOUNDED_TEXT_COMMON_TYPE_RENDERS_TEXT
  return pg;
}
void [
  CHAR_BESIDE_A_VALUE_IS_REFUSED,
  BOUNDED_TEXT_COMMON_TYPE_RENDERS_TEXT,
  CTAS_TYPE_NEXT_CANNOT_CREATE,
];

it(NUMERIC_WINDOW_MAX_IS_REFUSED.id, async () => {
  const db = await setup();
  try {
    for (const sql of [
      "CREATE TABLE l (k INTEGER)",
      "CREATE TABLE r (k NUMERIC(4,2))",
      "INSERT INTO l VALUES (3)",
      "INSERT INTO r VALUES (3.00)",
    ])
      await db.client.query(sql);
    const from = "FROM l JOIN r USING (k)";
    await expect(db.client.query(`SELECT (max(k) OVER ())::int ${from}`)).rejects.toMatchObject({
      sqlState: "0A000",
    });
    expect((await db.client.query(`SELECT max(l.k) OVER () ${from}`)).rows()).toEqual([[3]]);
  } finally {
    await db.close();
  }
});

for (const seed of seedsFor("next-common-type-modifier", [0xc0de1, 0xc0de2]))
  it(`a value beside a column with a modifier is typed as PostgreSQL types it, on every plan (seed ${String(seed)})`, async () => {
    const reach = createReach("common type with a modifier", COMMON_TYPE_MODIFIER_REACH);
    const oracle = new PGlite();
    try {
      await fc.assert(
        fc.asyncProperty(formsAndPairs, async (c) => {
          reach.beginHistory();
          if ("pair" in c) {
            await comparePair(oracle, c.pair);
            reach.reach(
              c.pair.qualifiedFirst ? "qualified before merged" : "merged before qualified",
            );
            reach.reach(`paired merge with ${c.pair.form}`);
            if (c.pair.ctas) reach.reach("paired merge materialized in CTAS");
            return;
          }
          const label = `${statement(c)} ${JSON.stringify(params(c))}`;
          const outcomes: Outcome[] = [];
          for (const timing of TIMINGS) outcomes.push(await minnow(c, timing));
          for (const [at, outcome] of outcomes.entries()) {
            if (!outcome.ok)
              expect(outcome.code, `${label}: a refusal has a SQLSTATE`).toMatch(/^[0-9A-Z]{5}$/u);
            expect(outcome, `${label}: ${TIMINGS[at] ?? ""} answers as text does`).toEqual(
              outcomes[0],
            );
          }
          const pg = await postgres(oracle, c);
          const want = expected(c, pg.outcome, pg.analysed);
          expect(outcomes[0], `${label}: as PostgreSQL`).toEqual(want);
          if (c.form !== "bare merge with text") reach.reach(c.form);
          reach.reach(c.wrapper);
          if (c.value === 1 && c.beside !== "NULL") reach.reach("a value wider than the column");
          if (c.nullParameter) reach.reach("$1 bound to NULL");
          if (
            c.nullParameter &&
            c.wrapper === CTAS &&
            !want.ok &&
            (c.form === "COALESCE" || c.form === "COALESCE, value first")
          )
            reach.reach("CTAS of COALESCE with $1 bound to NULL, refused");
          const typed = c.beside === "typed" || c.beside === "typed NULL";
          if (c.column === "NUMERIC(4,2)") reach.reach(`numeric beside ${c.beside}`);
          else if (c.column === "VARCHAR(3)") {
            if (c.form !== "bare merge with text")
              reach.reach(
                typed ? "varchar beside a typed value" : "varchar beside a value or NULL",
              );
          } else if (typed)
            reach.reach(
              want.ok
                ? "char beside a typed value, typed first"
                : "char beside a typed value, refused",
            );
          else
            reach.reach(c.beside === "NULL" ? "char beside NULL" : "char beside a value, refused");
          // `COALESCE(CAST(NULL AS varchar), c)`: PostgreSQL relabels the kept value to character
          // varying (#87 r12 review P2-1).
          if (
            c.wrapper === CTAS &&
            c.form === "COALESCE, value first" &&
            c.beside === "typed NULL"
          ) {
            reach.reach("typed NULL first, CTAS");
            if (!numeric(c)) reach.reach("relabelled varchar, CTAS");
          }
          const created =
            pg.outcome.ok && (c.wrapper === CTAS || c.wrapper === NO_DATA) ? pg.outcome : null;
          if (created !== null && want.ok && created.type !== pg.analysed)
            reach.reach("CTAS keeps a modifier its analysis drops");
          if (created !== null && !want.ok)
            reach.reach("CTAS of a type next/ cannot create, refused");
          if (want.ok && want.writes.includes("22003"))
            reach.reach("a later write refused by the column");
          if (!pg.outcome.ok && pg.outcome.code === "42P16") reach.reach("a record column, 42P16");
          // #87 r15 ruling 7: listed forms composed with joins, window defaults, set operations
          // and char/varchar length mixes.
          if (c.join !== "none") {
            reach.reach(`join ${c.join}`);
            reach.reach(`merged with ${c.joined}`);
            // The parser's `+` mark must survive the merged column's rewrite (numeric_uplus).
            if (c.form === "unary plus") reach.reach("unary plus over a merged column");
            if (c.joined !== "same" && (c.wrapper === CTAS || c.wrapper === NO_DATA) && want.ok)
              reach.reach("CTAS of a merged column of two types or modifiers, matched");
            if (c.joined !== "same" && c.wrapper === "query" && want.ok)
              reach.reach("a query of a merged column of two types or modifiers, matched");
            // #87 r15 review P1-1, P1-2, P2-1.
            if (c.joined !== "same" && (c.form === "GROUP BY" || c.form === "DISTINCT") && want.ok)
              reach.reach(`${c.form} over a merged column of two types or modifiers, matched`);
            if (
              (c.join === "USING" || c.join === "NATURAL") &&
              c.joined === "common type" &&
              numeric(c) &&
              c.stored &&
              want.ok &&
              want.rows.includes("1.250")
            )
              reach.reach("an INNER merge keeps the uncoerced side, matched");
            if (c.joined === "bare varchar" && c.wrapper !== "query" && !want.ok && pg.outcome.ok) {
              reach.reach("a merge with a bare varchar, refused");
              if (c.form === "bare merge with text")
                reach.reach("a merge with a bare varchar that keeps the listed text side, refused");
            }
          }
          if (c.beside === "other modifier")
            reach.reach(
              c.column === "CHAR(3)"
                ? "char(m) beside char(n), refused"
                : "a column beside another modifier",
            );
          if (c.form === "$1 typed by a comparison" && c.column === "CHAR(3)")
            reach.reach("a $1 typed by a char comparison, CTAS");
          if (c.wrapper === "view" && !want.ok && pg.outcome.ok)
            reach.reach("a view of an unbounded bpchar or character varying, refused");
        }),
        // 360: the r15 join, lag and $1 dimensions share the draws (240 left NULLIF unreached).
        { seed, numRuns: 360 },
      );
    } finally {
      await oracle.close();
    }
    reach.assertReached();
  });

for (const seed of seedsFor("next-common-type-modifier", [0xc0de1, 0xc0de2]))
  it(`uses resolved merge identity for grouping and stored aggregate order (seed ${String(seed)})`, async () => {
    const reach = createReach("resolved merge identity", MERGE_EXPRESSION_IDENTITY_REACH);
    const oracle = new PGlite();
    try {
      await fc.assert(
        fc.asyncProperty(
          mergedPairArb,
          async ({ qualifiedFirst, integerOnRight, scale, ctas, form }) => {
            reach.beginHistory();
            const pg = await emptied(oracle);
            const db = await setup();
            const int = integerOnRight ? "r" : "l";
            const dec = integerOnRight ? "l" : "r";
            const from = "FROM l JOIN r USING (k)";
            const [a, b] = qualifiedFirst ? ["l.k", "k"] : ["k", "l.k"];
            const having = form === "GROUP BY" || form === "DISTINCT";
            const same = integerOnRight;
            const grouping = having
              ? `SELECT count(*)::int AS x ${from} GROUP BY ${b}/2 HAVING ${a}/2 > 0 ORDER BY x`
              : `SELECT (${a}/2)::text AS x ${from} GROUP BY ${b}/2 ORDER BY x`;
            const compareRows = async (sql: string, refusal?: string) => {
              const want = await pg.query<{ x: unknown }>(sql).then(
                ({ rows }) => rows.map(({ x }) => x),
                (error: unknown) => {
                  if (!refusal || (error as { code?: string }).code !== refusal) throw error;
                  return refusal;
                },
              );
              if (typeof want === "string") {
                await expect(db.client.query(sql), sql).rejects.toMatchObject({ sqlState: want });
              } else {
                expect(
                  (await accepted(db.client, sql)).rows().map((row) => row[0]),
                  sql,
                ).toEqual(want);
              }
            };
            const execute = async (sql: string) => {
              await pg.exec(sql);
              await accepted(db.client, sql);
            };
            try {
              for (const sql of [
                `CREATE TABLE ${int} (k int, id int)`,
                `CREATE TABLE ${dec} (k numeric)`,
                `INSERT INTO ${int} VALUES (2,1),(3,2)`,
                `INSERT INTO ${dec} VALUES (2.00),(3.${"0".repeat(scale)})`,
              ])
                await execute(sql);
              await compareRows(grouping, "42803");
              reach.reach(
                `compound ${having ? "HAVING" : "projection"}, ${same ? "same" : "different"} Var`,
              );
              reach.reach(qualifiedFirst ? "qualified before merged" : "merged before qualified");
              reach.reach(integerOnRight ? "uncoerced left" : "uncoerced right");
              await compareRows(
                `SELECT GROUPING(${a}/2) AS x ${from} GROUP BY ROLLUP (${b}/2) ORDER BY x`,
                "42803",
              );
              reach.reach(`ROLLUP, ${same ? "same" : "different"} Var`);

              // The qualified integer divisions tie (both are '1'); sorting by the merged value
              // instead would put '1.5…' first even though the id explicitly breaks the tie.
              const order = `ORDER BY (${int}.k/2)::text DESC, id`;
              const fn = having ? "array_agg" : "string_agg";
              const agg = having
                ? `array_agg((k/2)::text ${order})`
                : `string_agg((k/2)::text, ',' ${order})`;
              const pattern = having ? "{1.5%" : "1.5%";
              const select = `SELECT CASE WHEN s LIKE '${pattern}' THEN 2 ELSE 1 END AS x FROM (SELECT ${agg}::text AS s ${from}) q`;
              if (ctas) await execute(`CREATE TABLE w AS ${select}`);
              else {
                await execute("CREATE TABLE w (x int)");
                await execute(`INSERT INTO w ${select}`);
              }
              await compareRows("SELECT x FROM w ORDER BY x");
              reach.reach(`${fn} through ${ctas ? "CTAS" : "INSERT SELECT"}`);

              const distinct = `SELECT array_agg(DISTINCT ${ctas ? "k::numeric" : "k"} ORDER BY ${qualifiedFirst ? int : dec}.k)::text AS x ${from}`;
              await compareRows(distinct, "42P10");
              reach.reach(
                `DISTINCT aggregate orders by ${qualifiedFirst ? "a different" : "the same"} Var`,
              );
              if (ctas && !qualifiedFirst) reach.reach("DISTINCT aggregate with a no-op cast");
            } finally {
              await db.close();
            }
          },
        ),
        { seed, numRuns: 48 },
      );
      reach.assertReached();
    } finally {
      await oracle.close();
    }
  });

const identityForms = [
  [
    "grouped projection, qualified",
    "int",
    "SELECT l.k+N AS x FROM l GROUP BY k+N",
    "SELECT k+N AS x FROM l GROUP BY l.k+N",
  ],
  [
    "grouped projection, compound no-op cast",
    "int",
    "SELECT k+N AS x FROM l GROUP BY (l.k+N)::int",
    "SELECT (k+N)::int AS x FROM l GROUP BY l.k+N",
  ],
  [
    "HAVING, distinct cast targets",
    "int",
    "SELECT count(*)::int AS x FROM l GROUP BY v::varchar HAVING v::text IS NULL",
    "SELECT count(*)::int AS x FROM l GROUP BY v::text HAVING v::varchar IS NULL",
  ],
  [
    "grouped projection, relabelled Var",
    "text",
    "SELECT v AS x FROM (SELECT id::text AS v FROM l) s GROUP BY v::varchar",
  ],
  [
    "DISTINCT ON, merged kept Var",
    "int",
    "SELECT DISTINCT ON(k+N) id AS x FROM l JOIN r USING(k) ORDER BY l.k+N,id",
    "SELECT DISTINCT ON(l.k+N) id AS x FROM l NATURAL JOIN r ORDER BY k+N,id",
  ],
  [
    "DISTINCT ON, merged coerced Var versus operand",
    "int",
    "SELECT DISTINCT ON(k+N) id AS x FROM l LEFT JOIN rn USING(k) ORDER BY l.k+N,id",
    "SELECT DISTINCT ON(l.k+N) id AS x FROM l LEFT JOIN rn USING(k) ORDER BY k+N,id",
  ],
  ["ORDER BY, selected compound key", "int", "SELECT DISTINCT k+N AS x FROM l ORDER BY l.k+N"],
  [
    "ORDER BY, compound no-op cast",
    "int",
    "SELECT DISTINCT (k+N)::int AS x FROM l ORDER BY l.k+N",
    "SELECT DISTINCT k+N AS x FROM l ORDER BY (l.k+N)::int",
  ],
  [
    "ORDER BY, grouped DISTINCT target",
    "int",
    "SELECT DISTINCT k+N AS x FROM l GROUP BY k+N ORDER BY l.k+N",
    "SELECT DISTINCT l.k+N AS x FROM l GROUP BY l.k+N ORDER BY k+N",
  ],
  [
    "ORDER BY, aggregate DISTINCT target",
    "int",
    "SELECT DISTINCT max(k+N) AS x FROM l GROUP BY id ORDER BY max(l.k+N)",
    "SELECT DISTINCT max(l.k+N) AS x FROM l GROUP BY id ORDER BY max(k+N)",
  ],
  [
    "ORDER BY, unselected aggregate DISTINCT target",
    "int",
    "SELECT DISTINCT min(k+N) AS x FROM l GROUP BY id ORDER BY max(l.k+N)",
  ],
  [
    "ORDER BY, window over aggregate DISTINCT target",
    "int",
    "SELECT DISTINCT (max(k+N)+100*rank() OVER(ORDER BY max(k+N)))::int AS x FROM l GROUP BY id ORDER BY (max(l.k+N)+100*rank() OVER(ORDER BY max(k+N)))::int",
  ],
  [
    "ORDER BY, distinct window definitions",
    "int",
    "SELECT DISTINCT row_number() OVER(ORDER BY k+N)::int AS x FROM l ORDER BY row_number() OVER(ORDER BY l.k+N)::int",
    "SELECT DISTINCT row_number() OVER(ORDER BY k+N ASC)::int AS x FROM l ORDER BY row_number() OVER(ORDER BY k+N)::int",
  ],
  [
    "ORDER BY, distinct named window definitions",
    "int",
    "SELECT DISTINCT row_number() OVER w::int AS x FROM l WINDOW w AS (ORDER BY k+N), z AS (ORDER BY k+N) ORDER BY row_number() OVER z::int",
    "SELECT DISTINCT row_number() OVER z::int AS x FROM l WINDOW w AS (ORDER BY k+N), z AS (ORDER BY k+N) ORDER BY row_number() OVER (ORDER BY k+N)::int",
  ],
  [
    "ORDER BY, shared named window definition",
    "int",
    "SELECT DISTINCT row_number() OVER w::int AS x FROM l WINDOW w AS (ORDER BY k+N), z AS (ORDER BY k+N) ORDER BY row_number() OVER (ORDER BY k+N)::int",
    "SELECT DISTINCT row_number() OVER (ORDER BY (k+N))::int AS x FROM l WINDOW w AS (ORDER BY k+N), z AS (ORDER BY k+N) ORDER BY row_number() OVER w::int",
  ],
  [
    "window ORDER BY, qualified",
    "int",
    "SELECT row_number() OVER(ORDER BY l.k+N)::int AS x FROM l GROUP BY k+N",
  ],
  [
    "window PARTITION BY, unary plus",
    "int",
    "SELECT row_number() OVER(PARTITION BY +l.k)::int AS x FROM l GROUP BY +k",
  ],
  [
    "window PARTITION BY, different operator",
    "int",
    "SELECT row_number() OVER(PARTITION BY l.k)::int AS x FROM l GROUP BY +k",
  ],
  [
    "GROUPING, coerced kept Var",
    "int",
    "SELECT GROUPING(l.k::numeric) AS x FROM l LEFT JOIN rn USING(k) WHERE id<N GROUP BY ROLLUP(k)",
    "SELECT GROUPING(k) AS x FROM l LEFT JOIN rn USING(k) WHERE id<N GROUP BY ROLLUP(l.k::numeric)",
  ],
  [
    "GROUPING, mirrored coerced kept Var",
    "int",
    "SELECT GROUPING(k) AS x FROM rn RIGHT JOIN l USING(k) WHERE id<N GROUP BY ROLLUP(l.k::numeric)",
  ],
  [
    "GROUPING, asymmetric mask",
    "int",
    "SELECT GROUPING(k)*100+GROUPING(k,id)*10+GROUPING(id,k) AS x FROM l WHERE id>=N GROUP BY GROUPING SETS((k),(id),())",
  ],
  [
    "GROUPING, quoted dotted column",
    "int",
    'SELECT GROUPING(l.k,"l.k") AS x FROM l WHERE id>=N GROUP BY ROLLUP(l.k,"l.k")',
  ],
  [
    "single grouping set, SELECT tail",
    "int",
    "SELECT k AS x FROM l GROUP BY GROUPING SETS((k)) ORDER BY 1 DESC LIMIT 1 OFFSET N",
  ],
  [
    "DISTINCT aggregate, nested no-op cast",
    "text",
    "SELECT string_agg(DISTINCT v::text, ',' ORDER BY (v::text)::text) AS x FROM l WHERE id>=N",
    "SELECT string_agg(DISTINCT (v::text)::text, ',' ORDER BY v::text) AS x FROM l WHERE id>=N",
  ],
  [
    "DISTINCT aggregate, distinct cast targets",
    "text",
    "SELECT array_agg(DISTINCT v::varchar ORDER BY v::text)::text AS x FROM l WHERE id>=N",
  ],
  [
    "DISTINCT aggregate, nested relabel",
    "text",
    "SELECT array_agg(DISTINCT v::text ORDER BY v::varchar::text)::text AS x FROM l WHERE id>=N",
  ],
  [
    "DISTINCT aggregate, timestamp CASE",
    "text",
    "SELECT array_agg(DISTINCT CASE WHEN id<=N THEN NULL ELSE $1::timestamp END ORDER BY CASE WHEN id<=N THEN NULL ELSE $1::timestamp END)::text AS x FROM l",
  ],
] as const;
const identityWrappers = ["query", "INSERT SELECT", CTAS] as const;

// PostgreSQL REL_18_STABLE parse_clause.c (findTargetlistEntrySQL99 / transformDistinctOnClause)
// and parse_agg.c (substitute_grouped_columns): equality is over analysed expressions.
for (const seed of seedsFor("next-common-type-modifier", [0xc0de1, 0xc0de2]))
  it(`matches PostgreSQL bound-expression identity and write outcomes (seed ${String(seed)})`, async () => {
    const oracle = new PGlite();
    const reach = createReach("bound expression identity", BOUND_EXPRESSION_IDENTITY_REACH);
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.shuffledSubarray([...identityForms], { minLength: identityForms.length }),
          fc.shuffledSubarray([...identityWrappers], { minLength: identityWrappers.length }),
          fc.integer({ min: 0, max: 2 }),
          fc.array(fc.boolean(), {
            minLength: identityForms.length,
            maxLength: identityForms.length,
          }),
          async (forms, wrappers, n, flipped) => {
            reach.beginHistory();
            const pg = await emptied(oracle);
            const db = await setup();
            const sorted = (rows: unknown[]) => rows.map((row) => JSON.stringify(row)).sort();
            try {
              for (const sql of [
                'CREATE TABLE l(k int,id int,"l.k" int,v varchar(5))',
                "CREATE TABLE r(k int)",
                "CREATE TABLE rn(k numeric)",
                'INSERT INTO l(k,id,"l.k") VALUES(2,1,8),(2,2,9),(3,3,8),(4,4,7)',
                "INSERT INTO r VALUES(2),(3),(4)",
                "INSERT INTO rn VALUES(2),(3),(4)",
              ]) {
                await pg.exec(sql);
                await accepted(db.client, sql);
              }
              for (const [index, [form, type, statement, reverse = statement]] of forms.entries()) {
                const wrapper = wrappers[index % wrappers.length];
                const relation = `w${String(index)}`;
                const query = (flipped[index] ? reverse : statement).replace(/\bN\b/gu, String(n));
                const params =
                  form === "DISTINCT aggregate, timestamp CASE" ? ["2001-01-01 12:34:56.123"] : [];
                const ordered =
                  wrapper === "query" &&
                  (form.startsWith("ORDER BY,") ||
                    form.startsWith("DISTINCT ON,") ||
                    form.startsWith("single grouping set"));
                const values = (rows: unknown[]) =>
                  ordered ? rows.map((row) => JSON.stringify(row)) : sorted(rows);
                let sql = query;
                if (wrapper === CTAS) sql = `CREATE TABLE ${relation} AS ${query}`;
                if (wrapper === "INSERT SELECT") {
                  const create = `CREATE TABLE ${relation}(x ${type})`;
                  await pg.exec(create);
                  await accepted(db.client, create);
                  sql = `INSERT INTO ${relation} ${query}`;
                }
                const want = await pg.query<{ x: unknown }>(sql, params).then(
                  ({ rows }) => values(rows.map(({ x }) => x)),
                  (error: unknown) => {
                    const { code } = error as { code?: string };
                    if (code !== "42803" && code !== "42P10") throw error;
                    return code;
                  },
                );
                const got = await db.client
                  .query(sql, params)
                  .then((result) => values(result.rows().map(([x]) => x)), codeOf);
                expect(got, sql).toEqual(want);
                const read = `SELECT x FROM ${relation}`;
                if (wrapper === CTAS && typeof want === "string") {
                  await expect(db.client.query(read), read).rejects.toMatchObject({
                    sqlState: "42P01",
                  });
                } else if (wrapper !== "query") {
                  const { rows } = await pg.query<{ x: unknown }>(read);
                  expect(
                    sorted((await accepted(db.client, read)).rows().map(([x]) => x)),
                    sql,
                  ).toEqual(sorted(rows.map(({ x }) => x)));
                }
                reach.reach(form);
                if (wrapper !== undefined) reach.reach(wrapper);
              }
              // PostgreSQL's prepagg.c find_compatible_agg must not share a volatile call.
              // Count effects with a sequence instead of comparing random samples. The native
              // executor still refuses this aggregate, so check its lowering before admission.
              const sequence = "CREATE SEQUENCE identity_turn START WITH 100";
              await pg.exec(sequence);
              const volatile = `SELECT max(random()+k+${String(n)}),max(random()+l.k+${String(n)}) FROM l JOIN r USING(k)`;
              await pg.query(volatile.replaceAll("random()", "nextval('identity_turn')"));
              const { rows } = await pg.query("SELECT last_value::int AS x FROM identity_turn");
              expect(rows, "two sequence calls for each of four source rows").toEqual([{ x: 107 }]);
              const lowered = createLowerer().lower(volatile, {
                catalog: db.h.path.catalog,
                statistics: { table: () => null },
                costs: EXECUTOR_COSTS,
              });
              if (lowered.kind !== "query") expect.fail("expected a volatile query plan");
              let node = lowered.plan.root;
              while (node.op === "project") node = node.input;
              if (node.op !== "aggregate") expect.fail("expected a volatile aggregate");
              expect(
                node.aggregates.map(({ fn }) => fn),
                volatile,
              ).toEqual(["max", "max"]);
              await expect(db.client.query(volatile), volatile).rejects.toMatchObject({
                sqlState: "0A000",
              });
              reach.reach("aggregate, separate volatile occurrences");
              const target = flipped[0] ? "1" : "x";
              const shared = `SELECT DISTINCT ON(${target}) nextval('identity_turn') AS x, id FROM l ORDER BY ${target}, id`;
              const { rows: sharedRows } = await pg.query<{ x: string }>(shared);
              expect(sharedRows.map(({ x }) => Number(x))).toEqual([108, 109, 110, 111]);
              // The prefix accepts the output reference. Actual volatile execution is still refused.
              await expect(
                db.client.query(shared.replace("nextval('identity_turn')", "random()")),
              ).rejects.toMatchObject({
                sqlState: "0A000",
              });
              reach.reach("DISTINCT ON, referenced volatile output");
              const direct = `SELECT DISTINCT ON(nextval('identity_turn')) nextval('identity_turn') AS x, id FROM l ORDER BY nextval('identity_turn'), id`;
              const { rows: directRows } = await pg.query<{ x: string }>(direct);
              expect(directRows.map(({ x }) => Number(x))).toEqual([112, 113, 114, 115]);
              const native = direct.replaceAll("nextval('identity_turn')", "random()");
              await expect(db.client.query(native)).rejects.toMatchObject({ sqlState: "0A000" });
              const targets = createLowerer().lower(native, {
                catalog: db.h.path.catalog,
                statistics: { table: () => null },
                costs: EXECUTOR_COSTS,
              });
              if (targets.kind !== "query") expect.fail("expected a DISTINCT ON query plan");
              let rank = targets.plan.root;
              while (rank.op !== "window" && "input" in rank) rank = rank.input;
              if (rank.op !== "window" || rank.input.op !== "project")
                expect.fail("expected one shared projection beneath DISTINCT ON ranking");
              expect(rank.partitionBy).toEqual([0]);
              expect(rank.orderBy[0]?.expr).toMatchObject({ op: "column", index: 0 });
              expect(
                rank.input.exprs.filter((expr) => expr.op === "call" && expr.fn === "random"),
              ).toHaveLength(1);
              reach.reach("DISTINCT ON, matched volatile expression");
              const ordered = `SELECT array_agg(DISTINCT nextval('identity_turn') ORDER BY nextval('identity_turn'))::text AS x FROM l`;
              const result = await pg.query<{ x: string }>(ordered);
              expect(result.rows).toEqual([{ x: "{116,117,118,119}" }]);
              await expect(
                db.client.query(ordered.replaceAll("nextval('identity_turn')", "random()")),
              ).rejects.toMatchObject({ sqlState: "0A000" });
              reach.reach("DISTINCT aggregate, matched volatile argument");
            } finally {
              await db.close();
            }
          },
        ),
        { seed, numRuns: 3, endOnFailure: true },
      );
      reach.assertReached();
    } finally {
      await oracle.close();
    }
  });

it(`fails closed for ${NOOP_CAST_AGG_WINDOW_TARGET_MATCH.id}`, async () => {
  const pg = new PGlite();
  const db = await setup();
  try {
    for (const sql of [
      "CREATE TABLE l(k int,id int)",
      "INSERT INTO l VALUES (1,1),(2,1),(2,2)",
      "CREATE TABLE dest(x bigint)",
      "INSERT INTO dest VALUES (99)",
    ]) {
      await pg.exec(sql);
      await accepted(db.client, sql);
    }
    const cases = [
      ["SELECT DISTINCT sum(k)::bigint AS x FROM l GROUP BY id ORDER BY sum(l.k)", [2, 3]],
      [
        "SELECT DISTINCT row_number() OVER (ORDER BY k)::bigint AS x FROM l ORDER BY row_number() OVER (ORDER BY k)",
        [1, 2, 3],
      ],
    ] as const;
    for (const [query, rows] of cases) {
      expect(
        (await pg.query<{ x: number }>(query)).rows.map(({ x }) => x),
        query,
      ).toEqual(rows);
      for (const sql of [query, `INSERT INTO dest ${query}`, `CREATE TABLE copied AS ${query}`]) {
        await expect(db.client.query(sql), sql).rejects.toMatchObject({
          sqlState: NOOP_CAST_AGG_WINDOW_TARGET_MATCH.sqlState,
        });
      }
      expect((await accepted(db.client, "SELECT x::text FROM dest")).rows()).toEqual([["99"]]);
      await expect(db.client.query("SELECT x FROM copied")).rejects.toMatchObject({
        sqlState: "42P01",
      });
    }
  } finally {
    await db.close();
    await pg.close();
  }
});

const emptySources = (["empty table", "empty join", "filter to empty"] as const).flatMap((input) =>
  [false, true].map((merged) => ({ input, merged })),
);

for (const seed of seedsFor("next-common-type-modifier", [0xc0de1, 0xc0de2]))
  it(`projects the empty grouping set without member rows (seed ${String(seed)})`, async () => {
    const reach = createReach("empty grouping sets", EMPTY_GROUPING_SET_REACH);
    const oracle = new PGlite();
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.shuffledSubarray(emptySources, {
            minLength: emptySources.length,
            maxLength: emptySources.length,
          }),
          fc.integer({ min: 2, max: 20 }),
          fc.integer({ min: 1, max: 100 }),
          async (sources, divisor, fallback) => {
            reach.beginHistory();
            for (const { input, merged } of sources) {
              const pg = await emptied(oracle);
              const db = await setup();
              try {
                const join = merged || input === "empty join";
                const other = merged ? "k" : "j";
                const sqls = ["CREATE TABLE l(k int)"];
                if (input !== "empty table") sqls.push(`INSERT INTO l VALUES (${String(divisor)})`);
                if (join) {
                  sqls.push(`CREATE TABLE r(${other} int)`);
                  sqls.push(
                    `INSERT INTO r VALUES (${String(input === "empty join" ? divisor + 1 : divisor)})`,
                  );
                }
                for (const sql of sqls) {
                  await pg.exec(sql);
                  await accepted(db.client, sql);
                }
                const from = `FROM l${merged ? " JOIN r USING (k)" : join ? " JOIN r ON l.k = r.j" : ""}${input === "filter to empty" ? " WHERE k < 0" : ""}`;
                for (const form of ["ROLLUP", "CUBE", "GROUPING SETS"]) {
                  for (const project of ["k", "l.k"]) {
                    for (const grouped of ["k", "l.k"]) {
                      // A projected bare column also goes through the scope's column lookup.
                      const suffix = form === "CUBE" ? "" : `/${String(divisor)}`;
                      const value = `${project}${suffix}`;
                      const key = `${grouped}${suffix}`;
                      const sets = form === "GROUPING SETS" ? `((${key}), ())` : `(${key})`;
                      // No user aggregate forces the group. The () set itself makes one row,
                      // and a scalar expression over an absent key sees a typed NULL there.
                      const sql = `SELECT GROUPING(${value}) AS mask, ${value} AS dropped, COALESCE(${value}, ${String(fallback)}) AS label ${from} GROUP BY ${form} ${sets}`;
                      const { rows } = await pg.query<{
                        mask: number;
                        dropped: null;
                        label: number;
                      }>(sql);
                      expect(rows, sql).toEqual([{ mask: 1, dropped: null, label: fallback }]);
                      expect((await accepted(db.client, sql)).rows(), sql).toEqual(
                        rows.map(({ mask, dropped, label }) => [mask, dropped, label]),
                      );
                    }
                  }
                  reach.reach(`${input}, ${merged ? "merged" : "plain"}, ${form}`);
                }
              } finally {
                await db.close();
              }
            }
          },
        ),
        { seed, numRuns: 3 },
      );
      reach.assertReached();
    } finally {
      await oracle.close();
    }
  });

it("MIN/MAX do not carry their argument's typmod into a table or view", async () => {
  const oracle = new PGlite();
  const db = await setup();
  try {
    for (const [type, input, values] of [
      ["numeric(12,2)", "(3.00),(7.50),(NULL)", ["1.005", "123456789012345.678"]],
      ["varchar(5)", "(NULL)", ["'ab'", "'abcdefgh'"]],
      ["char(3)", "(NULL)", ["'ab'", "'abcdefgh'"]],
    ] as const) {
      for (const sql of [`CREATE TABLE t (v ${type})`, `INSERT INTO t VALUES ${input}`]) {
        await oracle.exec(sql);
        await accepted(db.client, sql);
      }
      for (const fn of ["min", "max"]) {
        for (const wrapper of [CTAS, NO_DATA, "view"]) {
          const view = wrapper === "view";
          const relation = view ? "VIEW" : "TABLE";
          const sql = `CREATE ${relation} w AS SELECT ${fn}(v) AS x FROM t${wrapper === NO_DATA ? " WITH NO DATA" : ""}`;
          await oracle.exec(sql);
          const {
            rows: [created],
          } = await oracle.query<{ type: string }>(
            "SELECT format_type(atttypid, atttypmod) AS type FROM pg_attribute WHERE attrelid = 'w'::regclass AND attnum = 1",
          );
          if (type === "char(3)") {
            expect(created?.type, sql).toBe("bpchar");
            await expect(db.client.query(sql), sql).rejects.toMatchObject({ sqlState: "0A000" });
            await expect(db.client.query("SELECT * FROM w"), sql).rejects.toMatchObject({
              sqlState: "42P01",
            });
          } else {
            await accepted(db.client, sql);
            if (!view) {
              for (const value of values) {
                const insert = `INSERT INTO w VALUES (${value})`;
                await oracle.exec(insert);
                await accepted(db.client, insert);
              }
            }
            const read = "SELECT x, x::text AS value FROM w ORDER BY x NULLS LAST";
            const got = await accepted(db.client, read);
            const { rows } = await oracle.query<{ value: string | null }>(read);
            expect(got.columns[0]?.sqlType, sql).toBe(created?.type);
            expect(
              got.rows().map((row) => row[1]),
              sql,
            ).toEqual(rows.map(({ value }) => value));
            await accepted(db.client, `DROP ${relation} w`);
          }
          await oracle.exec(`DROP ${relation} w`);
        }
      }
      await oracle.exec("DROP TABLE t");
      await accepted(db.client, "DROP TABLE t");
    }
  } finally {
    await db.close();
    await oracle.close();
  }
});

// ---- Expression trees (#87 r12 ruling 3) ----
//
// A numeric(4,2) column composed recursively: operators, unary `+`/`-`, casts, round, NULLIF,
// COALESCE, searched and simple CASE (predicates with AND/OR/NOT and boolean or NULL constants),
// correlated and uncorrelated scalar subqueries, with `$1`, NULL, NULL::numeric and a constant
// pulled up from a subquery, CTE, VALUES list or view as leaves; under a plain select, a plain or
// ordered-set aggregate, a window function, grouping sets, a derived table, a CTE or a VALUES
// list; through a query, a view, CREATE TABLE AS and WITH NO DATA.
//
// Law: next/ answers as PostgreSQL does (the type, `format_type` of the created column or of the
// analysis, the rows and each later INSERT), or refuses with 0A000 as a declared class, never
// with a table of another type (lead's #87 r12 ruling 3: a composed class next/ cannot match is
// refused, not emulated):
// - "fold": CREATE TABLE AS of a column whose type PostgreSQL's planner may fold
//   (CTAS_TYPE_NEXT_CANNOT_CREATE), for CREATE TABLE AS with data only, since WITH NO DATA,
//   a query and a view are typed by the analysis; next/ follows only the folds on its
//   allow-list (lower/allow-list.ts; lead's #87 r14 ruling 1), so a constant comparison
//   (`id = 1 OR 1 = 1`), NULLIF of constants or a pulled-up boolean or constant of constants
//   is refused here where PostgreSQL's fold keeps a modifier;
// - "unlisted": CREATE TABLE AS, WITH NO DATA or a view of a column whose form is on no
//   allow-list and whose type could carry a modifier (CTAS_TYPE_NEXT_CANNOT_CREATE);
// - "executor": a plan next/'s executor does not run yet (an init plan in a view), any wrapper.

type TreeLeaf =
  | "n42"
  | "n"
  | "1.005"
  | "123.45"
  | "NULL"
  | "NULL::numeric"
  | "$1"
  | "src.k"
  /** Constants only, which the planner folds: to NULL, and to 1.005 (#87 r12 review P1-1). */
  | "NULLIF(1.005, 1.005)"
  | "NULLIF(1.005, 2)"
  /** COALESCE with a constant first, which the planner folds to it (#87 r14 review P2-2). */
  | "COALESCE(1.005, n42)";
type Pred =
  | { readonly k: "atom"; readonly sql: string }
  | { readonly k: "and" | "or"; readonly l: Pred; readonly r: Pred }
  | { readonly k: "not"; readonly a: Pred };
type Tree =
  | { readonly k: "leaf"; readonly v: TreeLeaf }
  | { readonly k: "op"; readonly op: "+" | "-" | "*"; readonly l: Tree; readonly r: Tree }
  | { readonly k: "unary"; readonly op: "+" | "-"; readonly a: Tree; readonly wrapped?: true }
  | { readonly k: "cast"; readonly to: string; readonly a: Tree }
  | { readonly k: "round"; readonly a: Tree; readonly digits: "2" | "NULL" }
  | { readonly k: "nullif"; readonly a: Tree; readonly b: Tree; readonly wrapped?: true }
  | { readonly k: "coalesce"; readonly args: readonly Tree[]; readonly wrapped?: true }
  | {
      readonly k: "case";
      /** A simple CASE's test value (`CASE id WHEN v`), or null for a searched CASE. */
      readonly simple: "1" | "NULL" | null;
      readonly when: Pred;
      readonly then: Tree;
      readonly otherwise: Tree | null;
      /** Drawn by `wrappedKeeperArb`: a keeper beside NULL or `$1` under an unfollowed WHEN. */
      readonly wrapped?: true;
    }
  | { readonly k: "sub"; readonly correlated: boolean; readonly a: Tree };

interface TreeContext {
  readonly columns: boolean;
  readonly pulled: boolean;
  readonly param: boolean;
  readonly subqueries: boolean;
}

const PRED_ATOMS = ["id = 1", "id = 2", "id = NULL", "id > NULL", "id IN (NULL)", "id IS NULL"];
const BOOL_CONSTANTS = ["true", "false", "NULL"];
/**
 * Comparisons of constants, with no NULL or boolean literal, which the planner folds to true or
 * false (#87 r12 review P1-1: `id = 1 OR 1 = 1` kept n42 where r13 typed it as not folding).
 */
const CONSTANT_COMPARISONS = ["1 = 1", "1 = 2", "2 > 1", "1 IS NOT NULL", "'a' = 'a'"];
/**
 * A comparison of a COALESCE whose first argument is a constant, which the planner folds to that
 * constant (`COALESCE(1, id) = 1` is true; #87 r14 review P2-2: the coalesce-first-any mutant).
 */
const COALESCE_FIRST = ["COALESCE(1, id) = 1", "COALESCE(1, id) = 2"];
/** The pulled-up source's boolean (`src.b`): true, false, or a constant that folds to one. */
const PULLED_BOOL = "src.b";
/** The atoms that compare with NULL: strict, so the planner folds them to NULL. */
const NULL_COMPARISONS = ["id = NULL", "id > NULL", "id IN (NULL)"];
const predArb = (ctx: TreeContext): fc.Arbitrary<Pred> => {
  const atom = fc
    .constantFrom(
      ...(ctx.columns ? [...PRED_ATOMS, ...COALESCE_FIRST] : []),
      ...BOOL_CONSTANTS,
      ...CONSTANT_COMPARISONS,
      ...(ctx.pulled ? [PULLED_BOOL, PULLED_BOOL] : []),
    )
    .map((sql): Pred => ({ k: "atom", sql }));
  return fc.oneof(
    { arbitrary: atom, weight: 3 },
    fc
      .tuple(fc.constantFrom("and" as const, "or" as const), atom, atom)
      .map(([k, l, r]): Pred => ({ k, l, r })),
    atom.map((a): Pred => ({ k: "not", a })),
  );
};

const treeCache = new Map<string, fc.Arbitrary<Tree>>();
function leafArb(ctx: TreeContext, typed: boolean): fc.Arbitrary<Tree> {
  const leaves: TreeLeaf[] = typed
    ? [
        ...(ctx.columns ? (["n42", "n42", "n"] as const) : []),
        "1.005",
        "123.45",
        "NULL::numeric",
        "NULLIF(1.005, 1.005)",
        "NULLIF(1.005, 2)",
        ...(ctx.columns ? (["COALESCE(1.005, n42)"] as const) : []),
        ...(ctx.pulled ? (["src.k", "src.k"] as const) : []),
      ]
    : ["NULL", ...(ctx.param ? (["$1"] as const) : [])];
  return fc.constantFrom(...leaves).map((v): Tree => ({ k: "leaf", v }));
}
/** Any value: a typed one, or an untyped NULL or `$1` (only beside a typed value). */
const anyArb = (depth: number, ctx: TreeContext): fc.Arbitrary<Tree> =>
  fc.oneof({ arbitrary: typedArb(depth, ctx), weight: 3 }, leafArb(ctx, false));
/** A typed value and any value, in either order (PostgreSQL resolves unknown beside a type). */
const pairArb = (depth: number, ctx: TreeContext) =>
  fc
    .tuple(typedArb(depth, ctx), anyArb(depth, ctx), fc.boolean())
    .map(([t, a, swap]) => (swap ? ([a, t] as const) : ([t, a] as const)));
/** A numeric value whose type PostgreSQL resolves without context. */
function typedArb(depth: number, ctx: TreeContext): fc.Arbitrary<Tree> {
  const key = `${String(depth)} ${JSON.stringify(ctx)}`;
  const cached = treeCache.get(key);
  if (cached !== undefined) return cached;
  if (depth === 0) {
    const leaf = leafArb(ctx, true);
    treeCache.set(key, leaf);
    return leaf;
  }
  const d = depth - 1;
  const inner: TreeContext = { columns: true, pulled: false, param: ctx.param, subqueries: false };
  const arb: fc.Arbitrary<Tree> = fc.oneof(
    { arbitrary: leafArb(ctx, true), weight: 3 },
    {
      arbitrary: fc
        .tuple(fc.constantFrom("+" as const, "-" as const, "*" as const), pairArb(d, ctx))
        .map(([op, [l, r]]): Tree => ({ k: "op", op, l, r })),
      weight: 2,
    },
    fc
      .tuple(
        fc.constantFrom("+" as const, "-" as const),
        ctx.columns ? fc.oneof(typedArb(d, ctx), keeperArb(d, ctx)) : typedArb(d, ctx),
      )
      .map(([op, a]): Tree => ({ k: "unary", op, a })),
    // A fold that keeps the column, anywhere a typed value goes: under an operator, a unary
    // `+`, a cast or a CASE whose own fold next/ may not follow.
    ...(ctx.columns ? [{ arbitrary: keeperArb(d, ctx), weight: 2 }] : []),
    {
      arbitrary: fc
        .tuple(fc.constantFrom("numeric", "numeric(4,2)", "numeric(6,2)"), anyArb(d, ctx))
        .map(([to, a]): Tree => ({ k: "cast", to, a })),
      weight: 2,
    },
    fc
      .tuple(typedArb(d, ctx), fc.constantFrom("2" as const, "NULL" as const))
      .map(([a, digits]): Tree => ({ k: "round", a, digits })),
    pairArb(d, ctx).map(([a, b]): Tree => ({ k: "nullif", a, b })),
    fc
      .tuple(typedArb(d, ctx), fc.array(anyArb(d, ctx), { minLength: 1, maxLength: 2 }), fc.nat())
      .map(([t, rest, at]): Tree => {
        const args = [...rest];
        args.splice(at % (rest.length + 1), 0, t);
        return { k: "coalesce", args };
      }),
    fc
      .tuple(
        ctx.columns ? fc.constantFrom(null, "1" as const, "NULL" as const) : fc.constant(null),
        predArb(ctx),
        pairArb(d, ctx),
        fc.boolean(),
      )
      .map(([simple, when, [a, b], noElse]): Tree =>
        // Without ELSE the THEN must carry the type (a lone untyped THEN is text).
        noElse && a.k === "leaf" && (a.v === "NULL" || a.v === "$1")
          ? { k: "case", simple, when, then: b, otherwise: null }
          : { k: "case", simple, when, then: a, otherwise: noElse ? null : b },
      ),
    ...(ctx.subqueries && ctx.columns
      ? [
          fc
            .tuple(fc.boolean(), typedArb(d, inner))
            .map(([correlated, a]): Tree => ({ k: "sub", correlated, a })),
        ]
      : []),
  );
  treeCache.set(key, arb);
  return arb;
}

const atom = (sql: string): Pred => ({ k: "atom", sql });
/** A condition PostgreSQL's planner folds to true, or to false or NULL. */
const TRUE_PREDS = [
  atom("true"),
  { k: "or", l: atom("id IS NULL"), r: atom("true") } as Pred,
  atom("2 > 1"),
  { k: "or", l: atom("id = 1"), r: atom("1 = 1") } as Pred,
  { k: "or", l: atom("id = 1"), r: atom("1 IS NOT NULL") } as Pred,
  atom("COALESCE(1, id) = 1"),
];
const FALSE_PREDS = [
  atom("false"),
  atom("NULL"),
  atom("id = NULL"),
  atom("id IN (NULL)"),
  { k: "and", l: atom("id = 1"), r: atom("false") } as Pred,
  atom("1 = 2"),
  { k: "and", l: atom("id = 1"), r: atom("1 = 2") } as Pred,
  atom("COALESCE(1, id) = 2"),
];
/**
 * A value PostgreSQL's planner folds to a NULL constant: NULL, a strict call over one, a CASE
 * whose WHEN folds false, a pulled-up NULL, a `$1` (NULL when bound so).
 */
function nullishArb(depth: number, ctx: TreeContext): fc.Arbitrary<Tree> {
  const leaves = fc.constantFrom<TreeLeaf>(
    "NULL",
    "NULL::numeric",
    "NULL",
    "NULL::numeric",
    "NULLIF(1.005, 1.005)",
    ...(ctx.param ? (["$1"] as const) : []),
    ...(ctx.pulled ? (["src.k"] as const) : []),
  );
  const leaf = leaves.map((v): Tree => ({ k: "leaf", v }));
  if (depth === 0) return leaf;
  const d = depth - 1;
  const typedNull: Tree = { k: "leaf", v: "NULL::numeric" };
  return fc.oneof(
    { arbitrary: leaf, weight: 2 },
    fc
      .tuple(fc.constantFrom("+" as const, "*" as const), typedArb(d, ctx), nullishArb(d, ctx))
      .map(([op, l, r]): Tree => ({ k: "op", op, l, r })),
    typedArb(d, ctx).map((a): Tree => ({ k: "round", a, digits: "NULL" })),
    fc
      .tuple(fc.constantFrom(...FALSE_PREDS), typedArb(d, ctx))
      .map(([when, then]): Tree => ({ k: "case", simple: null, when, then, otherwise: null })),
    nullishArb(d, ctx).map((a): Tree => ({ k: "cast", to: "numeric", a })),
    nullishArb(d, ctx).map((a): Tree => ({ k: "coalesce", args: [a, typedNull] })),
  );
}
/** A value PostgreSQL's planner folds to the numeric(4,2) column itself. */
const keeperCache = new Map<string, fc.Arbitrary<Tree>>();
function keeperArb(depth: number, ctx: TreeContext): fc.Arbitrary<Tree> {
  const key = `${String(depth)} ${JSON.stringify(ctx)}`;
  const cached = keeperCache.get(key);
  if (cached !== undefined) return cached;
  const arb = keeperArbOf(depth, ctx);
  keeperCache.set(key, arb);
  return arb;
}
function keeperArbOf(depth: number, ctx: TreeContext): fc.Arbitrary<Tree> {
  const column: Tree = { k: "leaf", v: "n42" };
  if (depth === 0) return fc.constant(column);
  const d = depth - 1;
  // Mostly the folds next/ follows (a bare NULL, a bare true or false), so that CTAS matches a
  // kept modifier as well as refusing the others as a class.
  const dropped = fc.oneof(
    {
      arbitrary: fc
        .constantFrom<TreeLeaf>("NULL", "NULL::numeric", ...(ctx.param ? (["$1"] as const) : []))
        .map((v): Tree => ({ k: "leaf", v })),
      weight: 2,
    },
    nullishArb(d, ctx),
  );

  const truePred = fc.oneof(
    { arbitrary: fc.constant(atom("true")), weight: 2 },
    fc.constantFrom(...TRUE_PREDS),
  );
  const falsePred = fc.oneof(
    { arbitrary: fc.constant(atom("false")), weight: 2 },
    fc.constantFrom(...FALSE_PREDS),
  );
  const inner: TreeContext = { columns: true, pulled: false, param: ctx.param, subqueries: false };
  return fc.oneof(
    fc.constant(column),
    {
      arbitrary: fc
        .tuple(keeperArb(d, ctx), dropped, fc.boolean())
        .map(([k, n, first]): Tree => ({ k: "coalesce", args: first ? [k, n] : [n, k] })),
      weight: 3,
    },
    {
      arbitrary: fc
        .tuple(truePred, keeperArb(d, ctx), anyArb(d, ctx))
        .map(([when, then, otherwise]): Tree => ({
          k: "case",
          simple: null,
          when,
          then,
          otherwise,
        })),
      weight: 2,
    },
    {
      arbitrary: fc
        .tuple(falsePred, anyArb(d, ctx), keeperArb(d, ctx))
        .map(([when, then, otherwise]): Tree => ({
          k: "case",
          simple: null,
          when,
          then,
          otherwise,
        })),
      weight: 2,
    },
    keeperArb(d, ctx).map((a): Tree => ({ k: "cast", to: "numeric(4,2)", a })),
    ...(ctx.subqueries
      ? [
          fc
            .tuple(fc.boolean(), keeperArb(d, inner))
            .map(([correlated, a]): Tree => ({ k: "sub", correlated, a })),
        ]
      : []),
  );
}

/**
 * A keeper under one node: a unary `+` or `-` (a call: its type has no modifier), or a CASE
 * whose WHEN folds in a way next/ does not follow, beside NULL or `$1` (any value may be kept,
 * so its type depends on every value's).
 */
function wrappedKeeperArb(depth: number, ctx: TreeContext): fc.Arbitrary<Tree> {
  const unfollowed = fc.oneof(
    {
      arbitrary: fc.constantFrom(
        { k: "and", l: atom("id = 1"), r: atom("false") } as Pred,
        { k: "or", l: atom("id IS NULL"), r: atom("true") } as Pred,
        atom("id = NULL"),
        atom("id = 1"),
        { k: "or", l: atom("id = 1"), r: atom("1 = 1") } as Pred,
        { k: "and", l: atom("id = 1"), r: atom("1 = 2") } as Pred,
      ),
      weight: 3,
    },
    // A COALESCE PostgreSQL ends at its first constant (#87 r14 review P2-2: coalesce-first-any).
    fc.constantFrom(atom("COALESCE(1, id) = 1"), atom("COALESCE(1, id) = 2")),
    // A boolean pulled up from a source, which the planner folds (#87 r14 review P3-1:
    // reads-default-varying, which reads it as a varying column).
    ...(ctx.pulled
      ? [
          fc.constantFrom(atom(PULLED_BOOL), {
            k: "or",
            l: atom("id = 1"),
            r: atom(PULLED_BOOL),
          } as Pred),
        ]
      : []),
  );
  const beside = leafArb(ctx, false);
  const kept = fc.oneof(keeperArb(depth, ctx), followedKeeperArb(depth));
  // `COALESCE($1, …)`: its type depends on whether $1 is NULL, so the CASE's does too.
  const keeperSide = ctx.param
    ? fc.oneof(kept, {
        arbitrary: kept.map((k): Tree => ({ k: "coalesce", args: [{ k: "leaf", v: "$1" }, k] })),
        weight: 2,
      })
    : kept;
  const column: Tree = { k: "leaf", v: "n42" };
  return fc.oneof(
    fc
      .tuple(fc.constantFrom("+" as const, "-" as const), kept)
      .map(([op, a]): Tree => ({ k: "unary", op, a, wrapped: true })),
    // NULLIF over a fold that keeps the column: typed as its first argument's plan (#87 r12
    // review P2-4, nullif-drops-pgtypes).
    fc
      .tuple(kept, fc.constantFrom<TreeLeaf>("1.005", "123.45"))
      .map(([a, v]): Tree => ({ k: "nullif", a, b: { k: "leaf", v }, wrapped: true })),
    // A strict call over `$1` beside the column: NULL when `$1` is, so the plan keeps the column
    // (#87 r12 review P2-4, scan-ignores-params).
    ...(ctx.param
      ? [
          fc
            .tuple(fc.constantFrom("+" as const, "*" as const), fc.boolean())
            .map(([op, first]): Tree => {
              const call: Tree = { k: "op", op, l: column, r: { k: "leaf", v: "$1" } };
              return {
                k: "coalesce",
                args: first ? [call, column] : [column, call],
                wrapped: true,
              };
            }),
        ]
      : []),
    {
      arbitrary: fc
        .tuple(unfollowed, beside, keeperSide, fc.boolean())
        .map(([when, other, keeper, first]): Tree =>
          first
            ? { k: "case", simple: null, when, then: keeper, otherwise: other, wrapped: true }
            : { k: "case", simple: null, when, then: other, otherwise: keeper, wrapped: true },
        ),
      weight: 2,
    },
  );
}

/**
 * A fold next/ follows to the column: COALESCE beside a bare NULL, a CASE whose WHEN is a bare
 * true or false. PostgreSQL's plan keeps numeric(4,2) where its analysis says numeric.
 */
function followedKeeperArb(depth: number): fc.Arbitrary<Tree> {
  const column: Tree = { k: "leaf", v: "n42" };
  const nulls = fc.constantFrom<Tree>({ k: "leaf", v: "NULL" }, { k: "leaf", v: "NULL::numeric" });
  const inner = depth === 0 ? fc.constant(column) : followedKeeperArb(depth - 1);
  return fc.oneof(
    fc
      .tuple(inner, nulls, fc.boolean())
      .map(([k, n, first]): Tree => ({ k: "coalesce", args: first ? [k, n] : [n, k] })),
    fc.tuple(inner, nulls).map(([then, otherwise]): Tree => ({
      k: "case",
      simple: null,
      when: atom("true"),
      then,
      otherwise,
    })),
    fc.tuple(nulls, inner).map(([then, otherwise]): Tree => ({
      k: "case",
      simple: null,
      when: atom("false"),
      then,
      otherwise,
    })),
  );
}

function predSql(p: Pred, alias: string): string {
  if (p.k === "atom") return p.sql.replace(/\bid\b/gu, `${alias}.id`);
  if (p.k === "not") return `NOT (${predSql(p.a, alias)})`;
  return `(${predSql(p.l, alias)} ${p.k.toUpperCase()} ${predSql(p.r, alias)})`;
}
function treeSql(t: Tree, alias: string): string {
  switch (t.k) {
    case "leaf":
      return t.v === "n42" || t.v === "n"
        ? `${alias}.${t.v}`
        : t.v.replace(/\bn42\b/u, `${alias}.n42`);
    case "op":
      return `(${treeSql(t.l, alias)} ${t.op} ${treeSql(t.r, alias)})`;
    case "unary":
      return `(${t.op}${treeSql(t.a, alias)})`;
    case "cast":
      return `CAST(${treeSql(t.a, alias)} AS ${t.to})`;
    case "round":
      return `round(${treeSql(t.a, alias)}, ${t.digits})`;
    case "nullif":
      return `NULLIF(${treeSql(t.a, alias)}, ${treeSql(t.b, alias)})`;
    case "coalesce":
      return `COALESCE(${t.args.map((a) => treeSql(a, alias)).join(", ")})`;
    case "case": {
      const head =
        t.simple === null
          ? `CASE WHEN ${predSql(t.when, alias)}`
          : `CASE ${alias}.id WHEN ${t.simple}`;
      const otherwise = t.otherwise === null ? "" : ` ELSE ${treeSql(t.otherwise, alias)}`;
      return `${head} THEN ${treeSql(t.then, alias)}${otherwise} END`;
    }
    case "sub":
      return t.correlated
        ? `(SELECT ${treeSql(t.a, "s")} FROM t s WHERE s.id = ${alias}.id)`
        : `(SELECT ${treeSql(t.a, "s")} FROM t s ORDER BY s.id LIMIT 1)`;
  }
}
function nodes(t: Tree): Tree[] {
  const children =
    t.k === "leaf"
      ? []
      : t.k === "op"
        ? [t.l, t.r]
        : t.k === "nullif"
          ? [t.a, t.b]
          : t.k === "coalesce"
            ? t.args
            : t.k === "case"
              ? [t.then, ...(t.otherwise === null ? [] : [t.otherwise])]
              : [t.a];
  return [t, ...children.flatMap(nodes)];
}
const depthOf = (t: Tree): number => 1 + Math.max(0, ...nodes(t).slice(1).map(depthOf));
const predAtoms = (p: Pred): string[] =>
  p.k === "atom"
    ? [p.sql]
    : p.k === "not"
      ? predAtoms(p.a)
      : [...predAtoms(p.l), ...predAtoms(p.r)];
const isLeaf = (t: Tree, ...v: TreeLeaf[]) => t.k === "leaf" && v.includes(t.v);

const SHAPES = [
  "plain",
  "aggregate",
  "ordered-set aggregate",
  "window",
  "grouping sets",
  "derived table",
  "CTE",
  "VALUES",
] as const;
type Shape = (typeof SHAPES)[number];
const SOURCES = ["subquery", "CTE", "VALUES", "view"] as const;
/**
 * How the tree reads `n42`: `t`'s own column, or the merged column of `t` joined with `m` USING
 * (n42) (#87 r15 review P2-2: the listed forms composed with a join, ruling 7), whose `n42` is
 * the same type, the common type itself (1.250, the side an INNER merge keeps), another type or
 * another modifier.
 */
const MERGES = ["USING", "LEFT USING", "RIGHT USING", "FULL USING"] as const;
const MERGED_WITH = ["NUMERIC(4,2)", "NUMERIC", "INT", "NUMERIC(5,1)"] as const;
/** The shapes whose FROM is the tree's own (grouping sets groups `t.n42`; VALUES reads none). */
const MERGEABLE: readonly string[] = [
  "plain",
  "aggregate",
  "ordered-set aggregate",
  "window",
  "derived table",
  "CTE",
];
const WRAPPERS = ["query", "view", CTAS, NO_DATA] as const;

const contextOf = (shape: Shape, wrapper: string): TreeContext => ({
  columns: shape !== "VALUES",
  pulled: shape !== "grouping sets" && shape !== "VALUES",
  // A view cannot have parameters (PostgreSQL 08P01).
  param: wrapper !== "view",
  subqueries: ["plain", "window", "derived table", "CTE"].includes(shape),
});
const treeCaseArb = fc
  .record({
    // CREATE TABLE AS with data and the plain and grouped shapes are where a fold keeps the
    // modifier: drawn more often.
    wrapper: fc.oneof(fc.constantFrom(...WRAPPERS), fc.constant(CTAS)),
    shape: fc.oneof(
      { arbitrary: fc.constantFrom(...SHAPES), weight: 4 },
      fc.constantFrom("plain" as const, "grouping sets" as const),
    ),
    source: fc.constantFrom(...SOURCES),
    /**
     * The pulled-up constant: NULL (dropped by a fold) or a value, a literal or constants only
     * (#87 r12 review P1-1: the planner pulls them up and folds them too).
     */
    k: fc.constantFrom(
      "NULL::numeric",
      "1.005",
      "NULL::numeric + 0",
      "CASE WHEN false THEN 1.0 END",
      "COALESCE(NULL, NULL::numeric)",
    ),
    /** The pulled-up boolean (`src.b`) a WHEN reads: a literal or constants only. */
    b: fc.constantFrom("true", "false", "1 = 1", "NOT false"),
    fn: fc.nat({ max: 2 }),
    nullParameter: fc.boolean(),
    stored: fc.boolean(),
    merged: fc.oneof(
      { arbitrary: fc.constant("none" as const), weight: 2 },
      fc.constantFrom(...MERGES),
    ),
    mergedWith: fc.constantFrom(...MERGED_WITH),
  })
  .map((c) => (MERGEABLE.includes(c.shape) ? c : { ...c, merged: "none" as const }))
  .chain((c) => {
    const ctx = contextOf(c.shape, c.wrapper);
    // Most trees are drawn to fold to the column, alone or under one node whose type depends on
    // it, so a CTAS that keeps its modifier is reached (a random tree almost always passes
    // through an operator, which drops it).
    const top = ctx.columns
      ? fc.oneof(
          { arbitrary: typedArb(3, ctx), weight: 2 },
          { arbitrary: keeperArb(3, ctx), weight: 2 },
          { arbitrary: wrappedKeeperArb(1, ctx), weight: 3 },
          { arbitrary: followedKeeperArb(1), weight: 2 },
        )
      : typedArb(3, ctx);
    const drawn = fc.tuple(top, typedArb(2, ctx)).map(([tree, second]) => ({ ...c, tree, second }));
    if (!ctx.columns) return drawn;
    // A plain CTAS of a CASE whose WHEN PostgreSQL's planner folds and next/ does not follow (a
    // COALESCE with a constant first, a pulled-up boolean), keeping the column beside NULL or `$1`:
    // the histories where reading such a WHEN as varying creates another type (#87 r14 review
    // P2-2 and P3-1: coalesce-first-any, reads-default-varying without the pins).
    const plain = contextOf("plain", CTAS);
    const folding = fc
      .tuple(
        fc.constantFrom(
          atom("COALESCE(1, id) = 1"),
          atom("COALESCE(1, id) = 2"),
          atom(PULLED_BOOL),
          { k: "or", l: atom("id = 1"), r: atom(PULLED_BOOL) } as Pred,
        ),
        fc.oneof(keeperArb(1, plain), followedKeeperArb(0)),
        leafArb(plain, false),
        fc.boolean(),
        typedArb(2, plain),
      )
      .map(([when, keeper, other, first, second]) => {
        const wrapper: typeof c.wrapper = CTAS;
        const shape: typeof c.shape = "plain";
        const tree: Tree = first
          ? { k: "case", simple: null, when, then: keeper, otherwise: other, wrapped: true }
          : { k: "case", simple: null, when, then: other, otherwise: keeper, wrapped: true };
        return { ...c, wrapper, shape, tree, second };
      });
    return fc.oneof({ arbitrary: drawn, weight: 9 }, folding);
  })
  // next/ runs a RIGHT or FULL join only as the sole join (engine/query.ts, a feature refusal of
  // its own), so beside the pulled-up source's comma join the merge is an inner one.
  .map((c) =>
    usesSource(c) && (c.merged === "RIGHT USING" || c.merged === "FULL USING")
      ? { ...c, merged: "USING" as const }
      : c,
  )
  // A stored match distinguishes the sides by scale (1.25 versus 1.250). Bias a subset of
  // common-type INNER draws toward trees that return that value without changing its scale.
  .map((c) => {
    if (c.merged !== "USING" || c.mergedWith !== "NUMERIC" || c.fn === 2) return c;
    const n42: Tree = { k: "leaf", v: "n42" };
    const tree: Tree = c.fn === 0 ? { k: "unary", op: "+", a: n42 } : n42;
    return {
      ...c,
      shape: c.shape === "window" ? ("plain" as const) : c.shape,
      wrapper: c.wrapper === NO_DATA ? ("query" as const) : c.wrapper,
      stored: true,
      tree,
    };
  });
type TreeCase = typeof treeCaseArb extends fc.Arbitrary<infer T> ? T : never;

interface TreeInput {
  shape: Shape;
  tree: Tree;
  second: Tree;
}
const allNodes = (c: TreeInput) =>
  (c.shape === "VALUES" ? [c.tree, c.second] : [c.tree]).flatMap(nodes);
const whenAtoms = (c: TreeInput) =>
  allNodes(c).flatMap((n) => (n.k === "case" && n.simple === null ? predAtoms(n.when) : []));
const usesSource = (c: TreeInput) =>
  allNodes(c).some((n) => isLeaf(n, "src.k")) || whenAtoms(c).includes(PULLED_BOOL);
const usesParam = (c: TreeCase) => allNodes(c).some((n) => isLeaf(n, "$1"));
const treeParams = (c: TreeCase) => (usesParam(c) ? [c.nullParameter ? null : "1.005"] : []);

function treeQuery(c: TreeCase): string {
  // `t.n42` is `t`'s own column; the merged column is `n42` unqualified.
  const e =
    c.merged === "none"
      ? treeSql(c.tree, "t")
      : treeSql(c.tree, "t").replace(/\bt\.n42\b/gu, "n42");
  const withs: string[] = [];
  let from =
    c.merged === "none" ? "t" : `t ${c.merged.replace(/ ?USING$/u, "")} JOIN m USING (n42)`;
  if (usesSource(c)) {
    if (c.source === "subquery") from = `${from}, (SELECT ${c.k} AS k, ${c.b} AS b) src`;
    else if (c.source === "VALUES") from = `${from}, (VALUES (${c.k}, ${c.b})) src(k, b)`;
    else {
      if (c.source === "CTE") withs.push(`src AS (SELECT ${c.k} AS k, ${c.b} AS b)`);
      from = `${from}, src`;
    }
  }
  const fn = (names: readonly string[]) => names[c.fn % names.length] ?? "";
  let body: string;
  switch (c.shape) {
    case "plain":
      body = `SELECT ${e} AS x FROM ${from}`;
      break;
    case "aggregate":
      body = `SELECT ${fn(["max", "min", "sum"])}(${e}) AS x FROM ${from}`;
      break;
    case "ordered-set aggregate":
      body = `SELECT ${fn(["mode()", "percentile_disc(0.5)"])} WITHIN GROUP (ORDER BY ${e}) AS x FROM ${from}`;
      break;
    case "window":
      body = `SELECT ${fn(["lag", "first_value"])}(${e}) OVER (ORDER BY t.id) AS x FROM ${from}`;
      break;
    case "grouping sets":
      // `t.id` beside it: a select list that names no grouping column gets an extra row on main
      // too (GROUPING_SETS_UNKEYED_SELECT_EXTRA_ROW, reported to the lead), not a type question.
      body = `SELECT ${e} AS x, t.id AS g FROM t GROUP BY GROUPING SETS ((t.id, t.n42, t.n), ())`;
      break;
    case "derived table":
      body = `SELECT x FROM (SELECT ${e} AS x FROM ${from}) q`;
      break;
    case "CTE":
      withs.push(`q AS (SELECT ${e} AS x FROM ${from})`);
      body = "SELECT x FROM q";
      break;
    case "VALUES":
      body = `SELECT x FROM (VALUES (${e}), (${treeSql(c.second, "t")})) v(x)`;
      break;
  }
  return withs.length === 0 ? body : `WITH ${withs.join(", ")} ${body}`;
}
const treeStatement = (c: TreeCase) =>
  c.wrapper === "query"
    ? READ(`(${treeQuery(c)}) r`)
    : c.wrapper === "view"
      ? `CREATE VIEW w AS ${treeQuery(c)}`
      : `CREATE TABLE w AS ${treeQuery(c)}${c.wrapper === NO_DATA ? " WITH NO DATA" : ""}`;
const treeSource = (c: TreeCase) => [
  "CREATE TABLE t (id INT, n42 NUMERIC(4,2), n NUMERIC)",
  `INSERT INTO t VALUES (1, ${c.stored ? "1.25" : "NULL"}, 2.5), (2, NULL, NULL)`,
  ...(usesSource(c) && c.source === "view"
    ? [`CREATE VIEW src AS SELECT ${c.k} AS k, ${c.b} AS b`]
    : []),
  ...(c.merged === "none"
    ? []
    : [
        `CREATE TABLE m (n42 ${c.mergedWith}, mid INT)`,
        `INSERT INTO m VALUES (${c.mergedWith === "NUMERIC" ? "1.250" : c.mergedWith === "INT" ? "1" : "1.25"}, 1), (NULL, 2)`,
      ]),
];
const treeLater = (c: TreeCase) =>
  c.wrapper === CTAS || c.wrapper === NO_DATA
    ? LATER["NUMERIC(4,2)"].map((value) => `INSERT INTO w (x) VALUES (${value})`)
    : [];

/** PostgreSQL's outcome for a tree, as `postgres` gives it for a form. */
async function postgresTree(
  oracle: PGlite,
  c: TreeCase,
): Promise<{ outcome: Outcome; analysed: string | null }> {
  const pg = await emptied(oracle);
  const formatOf = async (relation: string) =>
    (
      await pg.query<{ type: string }>(
        `SELECT format_type(atttypid, atttypmod) AS type FROM pg_attribute WHERE attrelid = '${relation}'::regclass AND attname = 'x'`,
      )
    ).rows[0]?.type ?? "?";
  try {
    for (const sql of treeSource(c)) await pg.exec(sql);
    let analysed: string | null = null;
    try {
      // `$1` and an untyped literal are both UNKNOWN to the analysis.
      await pg.exec(`CREATE VIEW analysed AS ${treeQuery(c).replaceAll("$1", "'1.005'")}`);
      analysed = await formatOf("analysed");
    } catch (error) {
      oracleCode(error);
      analysed = null;
    }
    try {
      const ran = await pg.query<{ v: string | null }>(treeStatement(c), treeParams(c));
      const created = c.wrapper === CTAS || c.wrapper === NO_DATA;
      const type = created ? await formatOf("w") : (analysed ?? "?");
      const writes: string[] = [];
      for (const sql of treeLater(c))
        try {
          await pg.exec(sql);
          writes.push("ok");
        } catch (error) {
          writes.push(oracleCode(error));
        }
      const rows = c.wrapper === "query" ? ran : await pg.query<{ v: string | null }>(READ("w"));
      return {
        outcome: { ok: true, type, rows: JSON.stringify(rows.rows.map((row) => row.v)), writes },
        analysed,
      };
    } catch (error) {
      return {
        outcome: { ok: false, code: oracleCode(error) },
        analysed,
      };
    }
  } finally {
    await pg.exec("DROP SCHEMA s CASCADE");
  }
}

/** next/'s outcome for a tree, sent as text; a refusal keeps its message for its class. */
async function minnowTree(c: TreeCase): Promise<Outcome & { readonly message?: string }> {
  const db = await setup();
  try {
    for (const sql of treeSource(c)) await db.client.query(sql);
    const refused = (error: unknown) => ({
      ok: false as const,
      code: codeOf(error),
      message: String((error as { message?: unknown }).message),
    });
    let result: Awaited<ReturnType<ProtocolClient["query"]>>;
    try {
      result = await db.client.query(treeStatement(c), treeParams(c));
    } catch (error) {
      return refused(error);
    }
    const writes: string[] = [];
    for (const sql of treeLater(c))
      try {
        await db.client.query(sql);
        writes.push("ok");
      } catch (error) {
        writes.push(codeOf(error));
      }
    try {
      if (c.wrapper !== "query") result = await db.client.query(READ("w"));
    } catch (error) {
      return refused(error);
    }
    return {
      ok: true,
      type: result.columns[1]?.sqlType ?? "?",
      rows: JSON.stringify(result.rows().map((row) => row[0])),
      writes,
    };
  } finally {
    await db.close();
  }
}

/**
 * The r12 review's three P1-1 forms, each a table of another type on r13: a pulled-up NULL under a
 * unary minus inside COALESCE, a constant comparison in a WHEN, NULLIF of equal constants.
 */
const n42: Tree = { k: "leaf", v: "n42" };
const pin = (tree: Tree): TreeCase => ({
  wrapper: CTAS,
  shape: "plain",
  source: "subquery",
  k: "NULL::numeric",
  b: "true",
  fn: 0,
  nullParameter: false,
  stored: true,
  merged: "none",
  mergedWith: "NUMERIC(4,2)",
  tree,
  second: { k: "leaf", v: "1.005" },
});
const P1_1_PINS: readonly TreeCase[] = [
  pin({ k: "coalesce", args: [n42, { k: "unary", op: "-", a: { k: "leaf", v: "src.k" } }] }),
  pin({
    k: "case",
    simple: null,
    when: { k: "or", l: atom("id = 1"), r: atom("1 = 1") },
    then: n42,
    otherwise: { k: "leaf", v: "1.005" },
  }),
  pin({
    k: "coalesce",
    args: [{ k: "op", op: "*", l: n42, r: { k: "leaf", v: "NULLIF(1.005, 1.005)" } }, n42],
  }),
];

/** The declared class of a next/ 0A000 (see the law above), or null for an undeclared one. */
function refusalClass(message: string): "fold" | "unlisted" | "executor" | null {
  if (
    /^Not supported yet \(columnType\): (?:CREATE TABLE AS|CREATE VIEW) of a column whose type next\/ cannot show/u.test(
      message,
    )
  )
    return "unlisted";
  if (message.startsWith("Not supported yet (columnType): CREATE TABLE AS of a column whose type"))
    return "fold";
  if (message.startsWith("The executor does not support ")) return "executor";
  return null;
}

for (const seed of seedsFor("next-common-type-modifier-tree", [0xc0de3, 0xc0de4]))
  it(`a tree over a column with a modifier is typed as PostgreSQL types it, or refused as a class (seed ${String(seed)})`, async () => {
    const reach = createReach(
      "common type with a modifier, trees",
      COMMON_TYPE_MODIFIER_TREE_REACH,
    );
    const oracle = new PGlite();
    try {
      await fc.assert(
        fc.asyncProperty(treeCaseArb, async (c) => {
          reach.beginHistory();
          const label = `${treeStatement(c)} ${JSON.stringify(treeParams(c))}`;
          const next = await minnowTree(c);
          const { outcome: pg, analysed } = await postgresTree(oracle, c);
          // A next/ refusal: PostgreSQL's own, or a declared class (fold for CTAS only).
          const declared = (refusal: { code: string; message?: string }) => {
            const cls = refusalClass(refusal.message ?? "");
            return refusal.code === "0A000" &&
              (cls === "executor" ||
                (cls === "fold" && c.wrapper === CTAS) ||
                (cls === "unlisted" && c.wrapper !== "query"))
              ? cls
              : null;
          };
          if (!next.ok) {
            const cls = declared(next);
            if (pg.ok || next.code !== pg.code)
              expect(
                cls,
                `${label}: next/ refuses only as a declared class (${next.code} ${next.message ?? ""})`,
              ).not.toBeNull();
            if (cls !== null)
              reach.reach(
                cls === "executor" ? "executor refusal" : "CTAS refused as the fold class",
              );
            if (cls === "fold" && pg.ok && pg.type !== analysed)
              reach.reach("CTAS refused where PostgreSQL's fold keeps a modifier");
          } else {
            expect(pg.ok ? "ok" : pg.code, `${label}: PostgreSQL refuses, next/ does not`).toBe(
              "ok",
            );
            expect(next, `${label}: as PostgreSQL`).toEqual(pg);
            if (pg.ok) {
              if ((c.wrapper === CTAS || c.wrapper === NO_DATA) && pg.type !== analysed)
                reach.reach("CTAS keeps a modifier its analysis drops, matched");
              if (c.wrapper === CTAS && pg.type === "numeric(4,2)")
                reach.reach("CTAS creates numeric(4,2), matched");
              if (pg.writes.includes("22003")) reach.reach("a later write refused by the column");
            }
            reach.reach(`${c.wrapper}, matched`);
            reach.reach(`${c.shape}, matched`);
          }
          reach.reach(c.shape);
          reach.reach(c.wrapper);
          const all = allNodes(c);
          for (const n of all) {
            if (n.k === "sub")
              reach.reach(n.correlated ? "correlated subquery" : "uncorrelated subquery");
            else if (n.k !== "leaf")
              reach.reach(n.k === "case" && n.simple !== null ? "simple case" : n.k);
            if (
              n.k === "op" &&
              (isLeaf(n.l, "NULL", "NULL::numeric") || isLeaf(n.r, "NULL", "NULL::numeric"))
            )
              reach.reach("strict call over NULL");
            if (n.k === "round" && n.digits === "NULL") reach.reach("strict call over NULL");
            if (n.k === "op" && (isLeaf(n.l, "$1") || isLeaf(n.r, "$1")))
              reach.reach("parameter under an operator");
            if (
              n.k === "case" &&
              n.simple === null &&
              predAtoms(n.when).some((a) => BOOL_CONSTANTS.includes(a))
            )
              reach.reach("boolean constant in WHEN");
            if (
              n.k === "case" &&
              n.simple === null &&
              predAtoms(n.when).some((a) => NULL_COMPARISONS.includes(a))
            )
              reach.reach("comparison with NULL in WHEN");
          }
          if (usesSource(c)) reach.reach(`constant pulled up from a ${c.source}`);
          // #87 r15 review P2-2: the tree over a merged column.
          if (c.merged !== "none" && all.some((n) => isLeaf(n, "n42", "COALESCE(1.005, n42)"))) {
            reach.reach(`over a merged column, ${c.merged}`);
            reach.reach(`merged with ${c.mergedWith}`);
            if (next.ok && c.mergedWith !== "NUMERIC(4,2)")
              reach.reach("over a merged column of two types or modifiers, matched");
            if (
              c.merged === "USING" &&
              c.mergedWith === "NUMERIC" &&
              c.stored &&
              next.ok &&
              next.rows.includes("1.250")
            )
              reach.reach("an INNER merge keeps the uncoerced side, matched");
          }
          // The two compositions whose type depends on a kept fold's own types (#87 r12 mutants:
          // a unary `+` that kept the fold's planned type, a CASE that dropped `nonNull`).
          const top = c.tree;
          if (
            c.wrapper === CTAS &&
            top.k === "unary" &&
            top.wrapped === true &&
            top.a.k !== "leaf" &&
            next.ok
          )
            reach.reach("unary over a kept fold, CTAS");
          if (
            c.wrapper === CTAS &&
            top.k === "case" &&
            top.wrapped === true &&
            c.nullParameter &&
            nodes(top).some((n) => n.k === "coalesce" && n.args.some((a) => isLeaf(a, "$1")))
          )
            reach.reach("CASE over a NULL parameter's fold, CTAS");
          if (c.nullParameter && usesParam(c)) reach.reach("$1 bound to NULL");
          if (depthOf(c.tree) >= 4) reach.reach("a tree four levels deep");
          // The constant folds the r12 review found (P1-1) and the two compositions its surviving
          // mutants broke (P2-4).
          const atoms = whenAtoms(c);
          const constantFold =
            atoms.some((a) => CONSTANT_COMPARISONS.includes(a)) ||
            all.some((n) => isLeaf(n, "NULLIF(1.005, 1.005)", "NULLIF(1.005, 2)"));
          if (atoms.some((a) => CONSTANT_COMPARISONS.includes(a)))
            reach.reach("comparison of constants in WHEN");
          if (all.some((n) => isLeaf(n, "NULLIF(1.005, 1.005)", "NULLIF(1.005, 2)")))
            reach.reach("NULLIF of constants");
          if (atoms.includes(PULLED_BOOL)) reach.reach("pulled-up boolean in WHEN");
          if (atoms.some((a) => COALESCE_FIRST.includes(a)))
            reach.reach("COALESCE with a constant first in WHEN");
          // Where PostgreSQL's fold of such a WHEN keeps a modifier its analysis drops: next/ must
          // refuse (a type it would otherwise claim is the analysis's).
          const keptByFold =
            c.wrapper === CTAS &&
            c.shape === "plain" &&
            pg.ok &&
            pg.type !== analysed &&
            top.k === "case" &&
            top.wrapped === true;
          if (keptByFold && predAtoms(top.when).some((a) => COALESCE_FIRST.includes(a)))
            reach.reach(
              "a CASE whose WHEN is a COALESCE with a constant first keeps a modifier, CTAS",
            );
          if (keptByFold && predAtoms(top.when).includes(PULLED_BOOL))
            reach.reach("a CASE whose WHEN reads a pulled-up boolean keeps a modifier, CTAS");
          if (all.some((n) => isLeaf(n, "COALESCE(1.005, n42)")))
            reach.reach("COALESCE with a constant first as a value");
          // #87 r14 review P3-1: reads-default-varying (a pulled-up constant read as varying) is
          // rejected only where one is read in a WHEN or a COALESCE of a CTAS.
          if (
            c.wrapper === CTAS &&
            (atoms.includes(PULLED_BOOL) ||
              all.some((n) => n.k === "coalesce" && n.args.some((a) => isLeaf(a, "src.k"))))
          )
            reach.reach("a pulled-up constant read in a WHEN or COALESCE, CTAS");
          const pulledValue = all.some((n) => isLeaf(n, "src.k"));
          if (pulledValue && !["NULL::numeric", "1.005"].includes(c.k))
            reach.reach("pulled-up constant of constants");
          const strictOverPulled = all.some(
            (n) =>
              (n.k === "op" && (isLeaf(n.l, "src.k") || isLeaf(n.r, "src.k"))) ||
              ((n.k === "unary" || n.k === "round") && isLeaf(n.a, "src.k")),
          );
          if (c.wrapper === CTAS && (strictOverPulled || atoms.includes(PULLED_BOOL)))
            reach.reach("a pulled-up constant under a strict call or in a WHEN, CTAS");
          if (
            c.wrapper === CTAS &&
            !next.ok &&
            pg.ok &&
            pg.type !== analysed &&
            (constantFold || atoms.includes(PULLED_BOOL) || pulledValue)
          )
            reach.reach("CTAS refused where a constant fold keeps a modifier");
          if (
            c.wrapper === CTAS &&
            top.k === "nullif" &&
            top.wrapped === true &&
            top.a.k !== "leaf" &&
            next.ok
          )
            reach.reach("NULLIF over a fold that keeps the column, CTAS");
          if (c.wrapper === CTAS && c.nullParameter && top.k === "coalesce" && top.wrapped === true)
            reach.reach("a NULL $1 under an operator beside the column, CTAS");
        }),
        // 240: the r15 fold draw (a tenth of the trees) shares the runs (200 left one seed short).
        { seed, numRuns: 240, examples: P1_1_PINS.map((c) => [c] as [TreeCase]) },
      );
    } finally {
      await oracle.close();
    }
    reach.assertReached();
  });
