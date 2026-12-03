/**
 * CREATE TABLE AS statement forms against PostgreSQL 18 (PGlite), through the owner (#87 review):
 * a bound parameter, IF NOT EXISTS over any relation (an index or a view), an invalid query over an
 * existing target, and the persistence modifiers and comments PostgreSQL accepts in the header.
 *
 * Law: PostgreSQL 18 CREATE TABLE AS: the query is analysed before the target is looked up (an
 * invalid query is refused even when IF NOT EXISTS would skip); any relation of that name is the
 * existing target (IF NOT EXISTS skips with tag `CREATE TABLE AS`, otherwise 42P07); the query's
 * parameters are the statement's; TEMP, TEMPORARY and UNLOGGED are accepted (Minnow keeps one
 * database with one durability: docs, SQL feature matrix). Tags: `SELECT n` when the query ran,
 * `CREATE TABLE AS` when it did not (CreateCommandTag, ExecCreateTableAs).
 *
 * Comments (#87 r2 review): PostgreSQL's lexer drops a comment wherever whitespace may stand
 * (sql-syntax-lexical.html "Comments"), so a comment reading `WITH NO DATA` changes nothing and a
 * comment inside the real clause does not break it. Generated: each statement form (with WITH
 * DATA, WITH NO DATA, or neither; a TEMP header or not; IF NOT EXISTS or not), a line, block or
 * nested block comment (its text plain or a fake `WITH NO DATA`) or bare leading whitespace, in
 * every gap between tokens and before and after the statement; and the query ending in a token
 * that spells the clause without being it (a string, escape string, dollar-quoted string or
 * quoted name).
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { CTAS_COMMENT_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { CTAS_COLUMN_NAME_LIST } from "./divergences.js";
import { setup } from "./live-runtime.test-support.js";

vi.setConfig({ testTimeout: 600_000 });

const SETUP = [
  "CREATE TABLE src (i INT)",
  "INSERT INTO src VALUES (1), (2)",
  "CREATE INDEX srcidx ON src (i)",
  "CREATE VIEW srcview AS SELECT i FROM src",
];

interface Case {
  readonly sql: string;
  readonly params?: readonly unknown[];
  /** The table the statement creates (or leaves alone), read afterwards. */
  readonly target: string;
  /** The full tag by PostgreSQL's rule, when it succeeds. */
  readonly tag?: string;
}

const CASES: Case[] = [
  {
    sql: "CREATE TABLE c_params AS SELECT $1::int AS x",
    params: [17],
    target: "c_params",
    tag: "SELECT",
  },
  {
    sql: "CREATE TABLE c_params2 AS SELECT i + $1::int AS x FROM src",
    params: [5],
    target: "c_params2",
    tag: "SELECT",
  },
  {
    sql: "CREATE TABLE IF NOT EXISTS srcidx AS SELECT 1 AS i",
    target: "srcidx",
    tag: "CREATE TABLE AS",
  },
  {
    sql: "CREATE TABLE IF NOT EXISTS srcview AS SELECT 1 AS i",
    target: "srcview",
    tag: "CREATE TABLE AS",
  },
  { sql: "CREATE TABLE srcidx AS SELECT 1 AS i", target: "srcidx" },
  { sql: "CREATE TABLE srcview AS SELECT 1 AS i", target: "srcview" },
  { sql: "CREATE TABLE IF NOT EXISTS src AS SELECT missing FROM src", target: "src" },
  { sql: "CREATE TABLE src AS SELECT missing FROM src", target: "src" },
  { sql: "CREATE TABLE IF NOT EXISTS src AS SELECT 1 AS i", target: "src", tag: "CREATE TABLE AS" },
  { sql: "CREATE TEMP TABLE c_temp AS SELECT 1 AS i", target: "c_temp", tag: "SELECT" },
  {
    sql: "CREATE TEMPORARY TABLE c_temporary AS SELECT i FROM src",
    target: "c_temporary",
    tag: "SELECT",
  },
  { sql: "CREATE UNLOGGED TABLE c_unlogged AS SELECT 1 AS i", target: "c_unlogged", tag: "SELECT" },
  { sql: "CREATE TABLE /*target*/ c_comment AS SELECT 1 AS i", target: "c_comment", tag: "SELECT" },
  {
    sql: "CREATE TABLE c_comment2 AS /* the query */ SELECT i FROM src",
    target: "c_comment2",
    tag: "SELECT",
  },
  {
    sql: "CREATE TEMP TABLE c_temp_nodata AS SELECT i FROM src WITH NO DATA",
    target: "c_temp_nodata",
    tag: "CREATE TABLE AS",
  },
  // #87 r2 review: no query runs, but the parameters are bound before anything is created.
  {
    sql: "CREATE TABLE c_nodata_count AS SELECT $1::int AS x WITH NO DATA",
    target: "c_nodata_count",
  },
  {
    sql: "CREATE TABLE c_nodata_range AS SELECT $1::int AS x WITH NO DATA",
    params: [2 ** 40],
    target: "c_nodata_range",
  },
  {
    sql: "CREATE TABLE c_nodata_bound AS SELECT $1::int AS x WITH NO DATA",
    params: [5],
    target: "c_nodata_bound",
    tag: "CREATE TABLE AS",
  },
  {
    sql: "CREATE TABLE IF NOT EXISTS src AS SELECT $1::int AS x",
    params: [2 ** 40],
    target: "src",
  },
  {
    sql: "CREATE TEMP TABLE c_temp_data AS SELECT i FROM src WITH DATA",
    target: "c_temp_data",
    tag: "SELECT",
  },
  // #87 r6 review: a no-break space (U+00A0) is not white space to PostgreSQL's lexer (bytes
  // 0x80 and above start or continue an identifier), so both are syntax errors (42601), not an
  // internal error or a created table.
  { sql: "CREATE\u00a0TABLE c_nbsp AS SELECT i FROM src", target: "c_nbsp" },
  { sql: "CREATE TABLE c_nbsp2 AS\u00a0SELECT i AS x FROM src WITH NO DATA", target: "c_nbsp2" },
  {
    sql: 'CREATE TABLE "c\u00a0nbsp3" AS SELECT i FROM src',
    target: '"c\u00a0nbsp3"',
    tag: "SELECT",
  },
];

type Outcome =
  | { readonly ok: true; readonly tag: string; readonly rows: number | null }
  | { readonly ok: false; readonly code: string };

type Db = Awaited<ReturnType<typeof setup>>;

/** Runs `c` on PostgreSQL and through the owner; the outcome, full tag and target match. */
async function compare(pg: PGlite, db: Db, c: Case): Promise<void> {
  let expected: Outcome;
  try {
    const r = await pg.query(c.sql, [...(c.params ?? [])]);
    const word = (r as { command?: string }).command ?? "";
    expected = {
      ok: true,
      tag: word,
      rows: word === "SELECT" ? ((r as { rowCount?: number }).rowCount ?? null) : null,
    };
  } catch (error) {
    expected = { ok: false, code: (error as { code?: string }).code ?? String(error) };
  }
  let actual: Outcome;
  let fullTag: string | null = null;
  try {
    const r = await db.client.query(c.sql, [...(c.params ?? [])] as never);
    fullTag = r.summary.command;
    actual = {
      ok: true,
      tag: r.summary.command.split(" ")[0] ?? "",
      rows:
        r.summary.command === "SELECT"
          ? ((r.summary as { rowCount?: number | null }).rowCount ?? null)
          : null,
    };
  } catch (error) {
    actual = { ok: false, code: (error as { sqlState?: string }).sqlState ?? String(error) };
  }
  expect(actual, c.sql).toEqual(expected);
  if (actual.ok && c.tag !== undefined) expect(fullTag, `${c.sql}: the full tag`).toBe(c.tag);
  // What the target holds afterwards: an index or view stays what it was; a table its rows.
  const read = async (run: (sql: string) => Promise<unknown[][]>) => {
    try {
      return JSON.stringify(
        (await run(`SELECT * FROM ${c.target}`)).map((row) => row.map(String)).sort(),
      );
    } catch {
      return `error`;
    }
  };
  const pgRows = await read(async (sql) =>
    (await pg.query<Record<string, unknown>>(sql)).rows.map((row) => Object.values(row)),
  );
  const minnowRows = await read(async (sql) => (await db.client.query(sql)).rows());
  expect(minnowRows, `${c.sql}: what ${c.target} holds`).toBe(pgRows);
}

it("CREATE TABLE AS forms match PostgreSQL", async () => {
  const pg = new PGlite();
  const db = await setup();
  try {
    for (const sql of SETUP) {
      await pg.exec(sql);
      await db.client.query(sql);
    }
    for (const c of CASES) await compare(pg, db, c);
  } finally {
    await db.close();
    await pg.close();
  }
});

/**
 * CTAS_REGEX_IGNORES_COMMENTS (#96 review P1-X, on main's lower/ctas.ts regexes, which #87
 * removed): a comment that holds a query head (` AS SELECT 2 AS i --`) cut the follow-up INSERT
 * from inside it.
 */
const COMMENTS = [
  { kind: "line comment", fake: false, text: "-- a note\n" },
  { kind: "line comment", fake: true, text: "-- WITH NO DATA\n" },
  { kind: "block comment", fake: false, text: "/* a note */" },
  { kind: "block comment", fake: true, text: "/* WITH NO DATA */" },
  { kind: "block comment", fake: true, head: true, text: "/* AS SELECT 2 AS i --*/" },
  { kind: "nested block comment", fake: true, text: "/* /* WITH NO DATA */ WITH DATA */" },
  { kind: "leading whitespace", fake: false, text: "\n    " },
] as const;

/**
 * The query's last tokens spell the clause in a token that is not one (#87 r6: the clause is read
 * from tokens, never from text): a string literal, an escape string, a dollar-quoted string, or a
 * quoted name (PostgreSQL: a quoted identifier is never a keyword). Or they hold a comment opener
 * inside a string, before the clause (#87 r6 review: a detector that strips comments from the
 * text, blind to strings, reads `'--' <> '/*' WITH NO DATA` as no clause; PostgreSQL's scanner
 * reads both as string constants).
 */
const LITERALS = [
  { kind: "no literal", tokens: [] },
  { kind: "string literal", tokens: ["WHERE", "'WITH NO DATA'", "<>", "'x'"] },
  { kind: "escape string", tokens: ["WHERE", "'x'", "<>", "E'WITH NO DATA'"] },
  { kind: "dollar-quoted string", tokens: ["WHERE", "'x'", "<>", "$q$WITH NO DATA$q$"] },
  { kind: "quoted name", tokens: ["AS", '"WITH NO DATA"'] },
  { kind: "comment opener in a literal", tokens: ["WHERE", "'--'", "<>", "$q$/*$q$"] },
  { kind: "comment opener in a literal", tokens: ["WHERE", "$q$--$q$", "<>", "'/*'"] },
] as const;

const formArb = fc.record({
  clause: fc.constantFrom("none" as const, "data" as const, "no data" as const),
  temp: fc.boolean(),
  ifNotExists: fc.boolean(),
  /**
   * Where the comment goes: before token `at` (taken modulo the gaps; after the last is last); or,
   * as often, a gap counted from the end: after the last token (-1), before it (-2), or before the
   * one before it (-3), inside a clause when there is one (#87 r6 review: drawn over every gap,
   * "inside the clause" was met only by an example).
   */
  at: fc.oneof(fc.nat({ max: 24 }), fc.integer({ min: -3, max: -1 })),
  comment: fc.integer({ min: 0, max: COMMENTS.length - 1 }),
  literal: fc.integer({ min: 0, max: LITERALS.length - 1 }),
});

for (const seed of seedsFor("next-ctas-comments", [0xc7a5, 0xc7a6]))
  it(`a comment anywhere in CREATE TABLE AS changes nothing, as in PostgreSQL (seed ${String(seed)})`, async () => {
    const pg = new PGlite();
    const db = await setup();
    const reach = createReach("CTAS comments", CTAS_COMMENT_REACH);
    let n = 0;
    try {
      for (const sql of SETUP) {
        await pg.exec(sql);
        await db.client.query(sql);
      }
      await fc.assert(
        fc.asyncProperty(formArb, async (form) => {
          reach.beginHistory();
          const target = `c_comment_${String(++n)}`;
          const literal = LITERALS[form.literal] ?? LITERALS[0];
          const tokens = [
            "CREATE",
            ...(form.temp ? ["TEMP"] : []),
            "TABLE",
            ...(form.ifNotExists ? ["IF", "NOT", "EXISTS"] : []),
            target,
            "AS",
            "SELECT",
            "i",
            "FROM",
            "src",
            ...literal.tokens,
            ...(form.clause === "data" ? ["WITH", "DATA"] : []),
            ...(form.clause === "no data" ? ["WITH", "NO", "DATA"] : []),
          ];
          const comment = COMMENTS[form.comment] ?? COMMENTS[0];
          const gap = form.at < 0 ? tokens.length + 1 + form.at : form.at % (tokens.length + 1);
          // Leading whitespace only makes sense before the statement.
          const at = comment.kind === "leading whitespace" ? 0 : gap;
          let sql = "";
          for (let k = 0; k <= tokens.length; k++) {
            if (k === at) sql += (k === 0 ? "" : " ") + comment.text;
            const token = tokens[k];
            if (token !== undefined) sql += (k === 0 || sql.endsWith("\n") ? "" : " ") + token;
          }
          await compare(pg, db, { sql, target });
          reach.reach(comment.kind);
          reach.reach(literal.kind);
          if (comment.fake) reach.reach("fake clause in a comment");
          if ("head" in comment) reach.reach("fake query head in a comment");
          const clauseStart = tokens.indexOf("WITH");
          const queryStart = tokens.indexOf("SELECT");
          reach.reach(
            at === 0
              ? "before the statement"
              : at === tokens.length
                ? "after the statement"
                : clauseStart >= 0 && at > clauseStart
                  ? "inside the clause"
                  : at > queryStart
                    ? "inside the query"
                    : "inside the header",
          );
          reach.reach(
            form.clause === "none"
              ? "no clause"
              : form.clause === "data"
                ? "WITH DATA"
                : "WITH NO DATA",
          );
        }),
        {
          seed,
          numRuns: 128,
          examples: [
            // #87 r2 review: a trailing comment that reads like the clause, and comments inside a
            // real clause and the header, and leading whitespace.
            [{ clause: "none", temp: false, ifNotExists: false, at: 8, comment: 1, literal: 0 }],
            [
              {
                clause: "no data",
                temp: false,
                ifNotExists: false,
                at: 10,
                comment: 2,
                literal: 0,
              },
            ],
            [{ clause: "no data", temp: true, ifNotExists: false, at: 1, comment: 3, literal: 0 }],
            [{ clause: "data", temp: false, ifNotExists: true, at: 0, comment: 5, literal: 0 }],
            [{ clause: "none", temp: false, ifNotExists: false, at: 6, comment: 4, literal: 0 }],
            // #87 r6: the clause spelled in a trailing comment, a block comment, or a literal at
            // the query's end, with no clause and with the real one after it.
            [{ clause: "none", temp: false, ifNotExists: false, at: 12, comment: 1, literal: 1 }],
            [{ clause: "none", temp: false, ifNotExists: false, at: 12, comment: 3, literal: 2 }],
            [{ clause: "none", temp: false, ifNotExists: false, at: 0, comment: 0, literal: 3 }],
            [{ clause: "data", temp: false, ifNotExists: false, at: 0, comment: 0, literal: 4 }],
            [{ clause: "none", temp: false, ifNotExists: false, at: 10, comment: 3, literal: 0 }],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await db.close();
      await pg.close();
    }
  });

// #87 r14 review P3-5 (lead's r15 ruling 8): PostgreSQL renames the query's columns by a column
// name list (`CREATE TABLE t (a, b) AS …`); next/ does not yet, and refuses it 0A000, never a
// syntax error (CTAS_COLUMN_NAME_LIST). A column list without AS stays a syntax error.
it("CREATE TABLE AS with a column name list is refused 0A000", async () => {
  const db = await setup();
  try {
    for (const sql of SETUP) await db.client.query(sql);
    const codeOf = async (sql: string) =>
      db.client.query(sql).then(
        () => "ok",
        (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error),
      );
    expect(await codeOf("CREATE TABLE c_names (a) AS SELECT i FROM src")).toBe("0A000");
    expect(await codeOf("CREATE TABLE c_names (a, b) AS SELECT i, i FROM src")).toBe("0A000");
    expect(await codeOf("CREATE TABLE c_names (a)")).toBe("42601");
  } finally {
    await db.close();
  }
  void CTAS_COLUMN_NAME_LIST;
});

// #87 r14 review P2-3 (lead's r15 ruling 6): a `varchar` column without a length is character
// varying to PostgreSQL, which next/ stores as text: CREATE TABLE AS and a view of it are refused
// 0A000 (CTAS_TYPE_NEXT_CANNOT_CREATE), never created as text; a cast to text is text in both.
it("CREATE TABLE AS of a bare varchar column is refused; a cast of it to text is created", async () => {
  const pg = new PGlite();
  const db = await setup();
  try {
    const source = [
      "CREATE TABLE vt (id INT, vv VARCHAR, tx TEXT)",
      "INSERT INTO vt VALUES (1, 'a', 'b')",
    ];
    for (const sql of source) {
      await pg.exec(sql);
      await db.client.query(sql);
    }
    const codeOf = async (sql: string) =>
      db.client.query(sql).then(
        () => "ok",
        (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error),
      );
    for (const sql of [
      "CREATE TABLE b1 AS SELECT vv AS x FROM vt",
      "CREATE TABLE b2 AS SELECT vv AS x FROM vt WITH NO DATA",
      "CREATE VIEW b3 AS SELECT vv AS x FROM vt",
      "CREATE TABLE b4 AS SELECT COALESCE(vv, tx) AS x FROM vt",
    ]) {
      await pg.exec(sql);
      expect(await codeOf(sql), sql).toBe("0A000");
    }
    const sql = "CREATE TABLE b5 AS SELECT CAST(vv AS text) AS x FROM vt";
    await pg.exec(sql);
    expect(await codeOf(sql), sql).toBe("ok");
    const pgType = (
      await pg.query<{ t: string }>(
        "SELECT format_type(atttypid, atttypmod) AS t FROM pg_attribute WHERE attrelid = 'b5'::regclass AND attname = 'x'",
      )
    ).rows[0]?.t;
    const read = await db.client.query("SELECT x FROM b5");
    expect(read.columns[0]?.sqlType).toBe(pgType);
    expect(read.rows()).toEqual([["a"]]);
  } finally {
    await db.close();
    await pg.close();
  }
});
