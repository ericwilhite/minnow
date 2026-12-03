/**
 * The common type of a column with a modifier (numeric(4,2), char(3), varchar(3)) beside a `$1`,
 * an untyped literal or NULL, in CASE (with and without ELSE), COALESCE and UNION ALL, through a
 * query, a view and CREATE TABLE AS; sent as text, by a handle on its first plan, by a handle
 * re-planned after an unrelated DDL, and by a handle whose request was lost and resent.
 *
 * Law:
 * - PostgreSQL 18 (select_common_type, select_common_typmod; transformCaseExpr adds an ELSE NULL
 *   to a CASE without one): the common type keeps a modifier only when every input has it, and
 *   an untyped literal, NULL and a `$n` have none. So numeric(4,2) beside any of them is numeric,
 *   and a value keeps its own scale. Observed in PGlite: the rows, and the type of the query's
 *   analysis (a view of it, `format_type`).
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
 * MU and MN survived).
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
  CTAS_MODIFIER_FROM_ANALYSIS,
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
const TIMINGS = ["text", "first plan", "re-plan", "resend"] as const;

const caseArb = fc
  .record({
    column: fc.constantFrom(...COLUMNS),
    beside: fc.constantFrom("$1" as const, "literal" as const, "NULL" as const),
    form: fc.constantFrom(
      "CASE" as const,
      "CASE without ELSE" as const,
      "CASE of the column alone" as const,
      "COALESCE" as const,
      "UNION" as const,
    ),
    wrapper: fc.constantFrom("query" as const, "view" as const, "CREATE TABLE AS" as const),
    value: fc.constantFrom(0 as const, 1 as const),
    /** Row 1's column holds a value (next/ writes no non-NULL bounded text: numeric only). */
    stored: fc.boolean(),
  })
  // A CASE whose results are all the column, with no ELSE: only its implicit ELSE NULL can drop
  // the modifier (#87 r8 review: it kept numeric(4,2)).
  .map((c) => (c.form === "CASE of the column alone" ? { ...c, beside: "NULL" as const } : c))
  // A view cannot have parameters (PostgreSQL 08P01, next/ 42P02).
  .filter((c) => !(c.wrapper === "view" && c.beside === "$1"));
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

const valueSql = (c: Case) =>
  c.beside === "$1" ? "$1" : c.beside === "NULL" ? "NULL" : `'${VALUES[c.column][c.value]}'`;
const params = (c: Case) => (c.beside === "$1" ? [VALUES[c.column][c.value]] : []);
function query(c: Case): string {
  const v = valueSql(c);
  if (c.form === "UNION") return `SELECT c AS x FROM t UNION ALL SELECT ${v}`;
  const expression =
    c.form === "CASE"
      ? `CASE WHEN id = 1 THEN c ELSE ${v} END`
      : c.form === "CASE without ELSE"
        ? `CASE WHEN id = 1 THEN c WHEN id = 2 THEN ${v} END`
        : c.form === "CASE of the column alone"
          ? "CASE WHEN id = 1 THEN c END"
          : `COALESCE(c, ${v})`;
  return `SELECT ${expression} AS x FROM t`;
}
const READ = (from: string) => `SELECT CAST(x AS TEXT) AS v, x FROM ${from} ORDER BY 1`;
const statement = (c: Case) =>
  c.wrapper === "query"
    ? READ(`(${query(c)}) s`)
    : `CREATE ${c.wrapper === "view" ? "VIEW" : "TABLE"} w AS ${query(c)}`;
const source = (c: Case) => [
  `CREATE TABLE t (id INT, c ${c.column})`,
  `INSERT INTO t VALUES (1, ${c.stored && c.column === "NUMERIC(4,2)" ? "1.25" : "NULL"}), (2, NULL)`,
];

type Outcome =
  | { readonly ok: true; readonly type: string; readonly rows: string }
  | { readonly ok: false; readonly code: string };

const codeOf = (error: unknown) => {
  const code = (error as { sqlState?: unknown }).sqlState;
  return typeof code === "string"
    ? code
    : `no SQLSTATE: ${(error as { name?: string }).name ?? ""} ${String((error as { message?: unknown }).message)}`;
};

/** PostgreSQL's rows, with the type of the query's analysis; or its refusal. */
async function postgres(c: Case): Promise<Outcome> {
  const pg = new PGlite();
  try {
    for (const sql of source(c)) await pg.exec(sql);
    try {
      // `$1` and an untyped literal are both UNKNOWN to select_common_type, with no modifier.
      await pg.exec(
        `CREATE VIEW analysed AS ${query(c).replace("$1", valueSql({ ...c, beside: "literal" }))}`,
      );
      const type = await pg.query<{ type: string }>(
        "SELECT format_type(atttypid, atttypmod) AS type FROM pg_attribute WHERE attrelid = 'analysed'::regclass AND attname = 'x'",
      );
      const ran = await pg.query<{ v: string | null }>(statement(c), params(c));
      const rows = c.wrapper === "query" ? ran : await pg.query<{ v: string | null }>(READ("w"));
      return {
        ok: true,
        type: type.rows[0]?.type ?? "?",
        rows: JSON.stringify(rows.rows.map((row) => row.v)),
      };
    } catch (error) {
      return { ok: false, code: (error as { code?: string }).code ?? String(error) };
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
      if (c.wrapper !== "query") result = await db.client.query(READ("w"));
    } catch (error) {
      return { ok: false, code: codeOf(error) };
    }
    return {
      ok: true,
      type: result.columns[1]?.sqlType ?? "?",
      rows: JSON.stringify(result.rows().map((row) => row[0])),
    };
  } finally {
    client.close();
    for (const each of links) each.close();
    await db.close();
  }
}

/** PostgreSQL's outcome as next/ declares it (divergences.ts), each mapped narrowly. */
function expected(c: Case, pg: Outcome): Outcome {
  if (c.column === "CHAR(3)" && c.beside !== "NULL") return { ok: false, code: "0A000" }; // CHAR_BESIDE_A_VALUE_IS_REFUSED
  if (!pg.ok) return pg;
  // CTAS_MODIFIER_FROM_ANALYSIS: pg.type is the analysis's type for every wrapper.
  if (c.column === "CHAR(3)" && pg.type === "bpchar") return { ...pg, type: "character(3)" }; // CHAR_BESIDE_A_VALUE_IS_REFUSED, beside NULL
  if (c.column === "VARCHAR(3)" && pg.type === "character varying") return { ...pg, type: "text" }; // BOUNDED_TEXT_COMMON_TYPE_RENDERS_TEXT
  return pg;
}
void [
  CHAR_BESIDE_A_VALUE_IS_REFUSED,
  BOUNDED_TEXT_COMMON_TYPE_RENDERS_TEXT,
  CTAS_MODIFIER_FROM_ANALYSIS,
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
        expect(outcomes[0], `${label}: as PostgreSQL`).toEqual(expected(c, await postgres(c)));
        reach.reach(c.form);
        reach.reach(c.wrapper);
        if (c.value === 1 && c.beside !== "NULL") reach.reach("a value wider than the column");
        if (c.column === "NUMERIC(4,2)") reach.reach(`numeric beside ${c.beside}`);
        else if (c.column === "VARCHAR(3)") reach.reach("varchar beside a value or NULL");
        else reach.reach(c.beside === "NULL" ? "char beside NULL" : "char beside a value, refused");
      }),
      { seed, numRuns: 120 },
    );
    reach.assertReached();
  });
