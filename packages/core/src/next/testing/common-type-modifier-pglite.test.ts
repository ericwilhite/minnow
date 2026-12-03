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
import { COMMON_TYPE_MODIFIER_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { ProtocolClient } from "../owner/client.js";
import {
  BOUNDED_TEXT_COMMON_TYPE_RENDERS_TEXT,
  CHAR_BESIDE_A_VALUE_IS_REFUSED,
  CTAS_TYPE_NEXT_CANNOT_CREATE,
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

/** Forms that put a value beside the column; the others read the column alone. */
const BESIDE = [
  "CASE",
  "CASE without ELSE",
  "CASE WHEN true",
  "CASE WHEN false",
  "COALESCE",
  "UNION",
  "EXCEPT",
  "subquery",
] as const;
const ALONE = [
  "CASE of the column alone",
  "aggregate",
  "window",
  "unary plus",
  "NULLIF",
  "ROW",
  "whole row",
] as const;
/** Forms over a numeric column only (PostgreSQL has no unary `+` of text). */
const NUMERIC_ONLY: readonly string[] = ["unary plus", "NULLIF"];
const RECORDS: readonly string[] = ["ROW", "whole row"];
const CTAS = "CREATE TABLE AS";
const NO_DATA = "CREATE TABLE AS WITH NO DATA";

const caseArb = fc
  .record({
    column: fc.constantFrom(...COLUMNS),
    beside: fc.constantFrom("$1" as const, "literal" as const, "NULL" as const),
    form: fc.constantFrom(...BESIDE, ...ALONE),
    wrapper: fc.constantFrom("query" as const, "view" as const, CTAS, NO_DATA),
    /** The value beside the column, or which function reads it alone (max / min, lag / first_value). */
    value: fc.constantFrom(0 as const, 1 as const),
    /** Row 1's column holds a value (next/ writes no non-NULL bounded text: numeric only). */
    stored: fc.boolean(),
    /** `$1` is bound to NULL (PostgreSQL's CTAS plans with it: `COALESCE(n42, NULL)`). */
    nullParameter: fc.boolean(),
  })
  .map((c) => (c.beside === "$1" ? c : { ...c, nullParameter: false }))
  // A form that reads the column alone has nothing beside it; a CASE whose results are all the
  // column, with no ELSE, can drop the modifier only by its implicit ELSE NULL (#87 r8 review).
  .map((c) =>
    (ALONE as readonly string[]).includes(c.form) ? { ...c, beside: "NULL" as const } : c,
  )
  // A view cannot have parameters (PostgreSQL 08P01, next/ 42P02); a record is drawn for a table
  // only (a query or view reads it as text, a JSON rendering next/ refuses); next/'s EXCEPT has no
  // blank-padded equality (lower/from.ts, a feature refusal of its own).
  .filter((c) => !(c.wrapper === "view" && c.beside === "$1"))
  .filter((c) => !RECORDS.includes(c.form) || c.wrapper === CTAS || c.wrapper === NO_DATA)
  .filter((c) => !(c.form === "EXCEPT" && c.column === "CHAR(3)"))
  .filter((c) => !NUMERIC_ONLY.includes(c.form) || c.column === "NUMERIC(4,2)");
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

const valueSql = (c: Case) =>
  c.beside === "$1" ? "$1" : c.beside === "NULL" ? "NULL" : `'${VALUES[c.column][c.value]}'`;
const params = (c: Case) =>
  c.beside !== "$1" ? [] : [c.nullParameter ? null : VALUES[c.column][c.value]];
function query(c: Case): string {
  const v = valueSql(c);
  switch (c.form) {
    case "UNION":
      return `SELECT c AS x FROM t UNION ALL SELECT ${v}`;
    case "EXCEPT":
      return `SELECT c AS x FROM t EXCEPT SELECT ${v}`;
    case "subquery":
      return `SELECT x FROM (SELECT COALESCE(c, ${v}) AS x FROM t) s`;
    case "aggregate":
      return `SELECT ${c.value === 0 ? "max" : "min"}(c) AS x FROM t`;
    case "window":
      return `SELECT ${c.value === 0 ? "lag" : "first_value"}(c) OVER (ORDER BY id) AS x FROM t`;
    case "unary plus":
      return "SELECT +c AS x FROM t";
    case "NULLIF":
      return `SELECT NULLIF(c, ${c.value === 0 ? "1" : "1.25"}) AS x FROM t`;
    case "ROW":
      return "SELECT ROW(c, id) AS x FROM t";
    case "whole row":
      return "SELECT t AS x FROM t";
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
  return `SELECT ${expression} AS x FROM t`;
}
const READ = (from: string) => `SELECT CAST(x AS TEXT) AS v, x FROM ${from} ORDER BY 1`;
const statement = (c: Case) =>
  c.wrapper === "query"
    ? READ(`(${query(c)}) s`)
    : c.wrapper === "view"
      ? `CREATE VIEW w AS ${query(c)}`
      : `CREATE TABLE w AS ${query(c)}${c.wrapper === NO_DATA ? " WITH NO DATA" : ""}`;
const source = (c: Case) => [
  `CREATE TABLE t (id INT, c ${c.column})`,
  `INSERT INTO t VALUES (1, ${c.stored && c.column === "NUMERIC(4,2)" ? "1.25" : "NULL"}), (2, NULL)`,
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

/**
 * PostgreSQL's outcome: its rows, and the type of the query's analysis for a query and a view
 * (a view of it), the created column's for CREATE TABLE AS; or its refusal. `analysed` is the
 * analysis's type for every wrapper (null when PostgreSQL makes no view of it).
 */
async function postgres(c: Case): Promise<{ outcome: Outcome; analysed: string | null }> {
  const pg = new PGlite();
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
        `CREATE VIEW analysed AS ${query(c).replace("$1", valueSql({ ...c, beside: "literal" }))}`,
      );
      analysed = await formatOf("analysed");
    } catch {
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
          writes.push((error as { code?: string }).code ?? String(error));
        }
      const rows = c.wrapper === "query" ? ran : await pg.query<{ v: string | null }>(READ("w"));
      return {
        outcome: { ok: true, type, rows: JSON.stringify(rows.rows.map((row) => row.v)), writes },
        analysed,
      };
    } catch (error) {
      return {
        outcome: { ok: false, code: (error as { code?: string }).code ?? String(error) },
        analysed,
      };
    }
  } finally {
    await pg.close();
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
  if (c.column === "CHAR(3)" && c.beside !== "NULL") return { ok: false, code: "0A000" }; // CHAR_BESIDE_A_VALUE_IS_REFUSED
  if (!pg.ok) return pg;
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
    if (c.wrapper === CTAS && c.nullParameter && (c.form === "COALESCE" || c.form === "subquery"))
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
  if (c.column === "VARCHAR(3)" && pg.type === "character varying") return { ...pg, type: "text" }; // BOUNDED_TEXT_COMMON_TYPE_RENDERS_TEXT
  return pg;
}
void [
  CHAR_BESIDE_A_VALUE_IS_REFUSED,
  BOUNDED_TEXT_COMMON_TYPE_RENDERS_TEXT,
  CTAS_TYPE_NEXT_CANNOT_CREATE,
];

for (const seed of seedsFor("next-common-type-modifier", [0xc0de1, 0xc0de2]))
  it(`a value beside a column with a modifier is typed as PostgreSQL types it, on every plan (seed ${String(seed)})`, async () => {
    const reach = createReach("common type with a modifier", COMMON_TYPE_MODIFIER_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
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
        const pg = await postgres(c);
        const want = expected(c, pg.outcome, pg.analysed);
        expect(outcomes[0], `${label}: as PostgreSQL`).toEqual(want);
        reach.reach(c.form);
        reach.reach(c.wrapper);
        if (c.value === 1 && c.beside !== "NULL") reach.reach("a value wider than the column");
        if (c.nullParameter) reach.reach("$1 bound to NULL");
        if (c.nullParameter && c.wrapper === CTAS && !want.ok && c.form === "COALESCE")
          reach.reach("CTAS of COALESCE with $1 bound to NULL, refused");
        if (c.column === "NUMERIC(4,2)") reach.reach(`numeric beside ${c.beside}`);
        else if (c.column === "VARCHAR(3)") reach.reach("varchar beside a value or NULL");
        else reach.reach(c.beside === "NULL" ? "char beside NULL" : "char beside a value, refused");
        const created =
          pg.outcome.ok && (c.wrapper === CTAS || c.wrapper === NO_DATA) ? pg.outcome : null;
        if (created !== null && want.ok && created.type !== pg.analysed)
          reach.reach("CTAS keeps a modifier its analysis drops");
        if (created !== null && !want.ok)
          reach.reach("CTAS of a type next/ cannot create, refused");
        if (want.ok && want.writes.includes("22003"))
          reach.reach("a later write refused by the column");
        if (!pg.outcome.ok && pg.outcome.code === "42P16") reach.reach("a record column, 42P16");
      }),
      { seed, numRuns: 160 },
    );
    reach.assertReached();
  });
