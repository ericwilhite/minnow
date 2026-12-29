/**
 * The SQLSTATE translation of front-end failures (lower/errors.ts) depends on message text, so
 * the messages are pinned twice:
 *
 * 1. A snapshot (front-end-states.json) of every TypeError / SqlCompileError message template in
 *    the front end's sources that a FRONT_END_STATES pattern maps, with its code. A reworded or
 *    added message changes the set and fails here until its code is reviewed. Regenerate with
 *    MINNOW_UPDATE_FRONT_END_STATES=1 after checking each changed line.
 * 2. For every pattern, SQL that reaches it, whose code must be PostgreSQL's (PGlite), or, for a
 *    refusal (0A000), SQL that PostgreSQL accepts.
 */
import { PGlite } from "@electric-sql/pglite";
import { readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  MAX_SQL_PARAMETERS,
  MAX_SQL_TEXT_CHARACTERS,
  MAX_SQL_TOKENS,
} from "../../engine/cache-limits.js";
import { FRONT_END_STATES, frontEndSqlState, PlanningError } from "../lower/errors.js";
import { LoweredDatabase } from "./lowering-harness.js";
import { pgOutcome } from "./pglite-oracle.js";

const ENGINE = join(import.meta.dirname, "../../engine");
const SNAPSHOT = join(import.meta.dirname, "front-end-states.json");

/** Message templates (`${…}` as `X`) of every error the front end's sources construct. */
function frontEndMessages(): Array<{ file: string; message: string; state: string }> {
  const found: Array<{ file: string; message: string; state: string }> = [];
  const constructed = /new (?:TypeError|SqlCompileError)\(\s*(["'`])((?:\\.|(?!\1)[\s\S])*?)\1/gu;
  for (const file of readdirSync(ENGINE).sort()) {
    if (!file.endsWith(".ts") || file.endsWith(".test.ts")) continue;
    const text = readFileSync(join(ENGINE, file), "utf8");
    for (const match of text.matchAll(constructed)) {
      const message = (match[2] ?? "").replace(/\$\{[^}]*\}/gu, "X");
      const mapped = FRONT_END_STATES.find(([pattern]) => pattern.test(message));
      if (mapped !== undefined) found.push({ file, message, state: mapped[1] });
    }
  }
  const unique = new Map(found.map((entry) => [JSON.stringify(entry), entry]));
  return [...unique.values()];
}

describe("front-end messages the SQLSTATE map depends on", () => {
  it("are exactly the reviewed snapshot", () => {
    const current = frontEndMessages();
    if (process.env.MINNOW_UPDATE_FRONT_END_STATES === "1")
      writeFileSync(SNAPSHOT, `${JSON.stringify(current, null, 2)}\n`);
    const pinned = JSON.parse(readFileSync(SNAPSHOT, "utf8")) as typeof current;
    expect(current).toEqual(pinned);
  });
});

let pg: PGlite;

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

const SETUP = [
  "CREATE TABLE a (id integer, v integer)",
  "CREATE TABLE b (id integer, v integer)",
  "CREATE TABLE k (id integer PRIMARY KEY)",
];

/**
 * One row per pattern (several where a pattern covers distinct messages): the SQL, and the
 * front-end message prefix it must fail with. The code is PGlite's, except "accepted": a
 * refusal of SQL PostgreSQL runs (0A000).
 */
const CASES: ReadonlyArray<readonly [sql: string, message: string]> = [
  ["UPDATE a SET v = 1 RETURNING count(*)", "RETURNING cannot use aggregate functions"],
  [
    "CREATE TABLE t (a int, b int GENERATED ALWAYS AS (a + 1) STORED, c int GENERATED ALWAYS AS (b + 1) STORED)",
    "cannot reference a generated column: b",
  ],
  [
    "CREATE TABLE dup_fk(n INT REFERENCES a(id) ON UPDATE CASCADE ON UPDATE NO ACTION)",
    "Multiple ON UPDATE clauses are not allowed",
  ],
  [
    "CREATE TABLE dup_fk(n INT REFERENCES a(id) ON DELETE CASCADE ON DELETE SET NULL)",
    "Multiple ON DELETE clauses are not allowed",
  ],
  ["SELECT '[]'::json -> 1.5", "-> array positions are integers"],
  ["SELECT '{}'::json ->> true", "->> keys are member names or array positions"],
  ["SELECT 1 FROM jsonb_array_elements('[1]') AS x(a, b)", 'table "x" has 1 columns available but'],
  ["SELECT 1 FROM (SELECT 1) AS x(a, b)", 'table "x" has 1 columns available but'],
  ["SELECT array_agg('x') FROM a", "function array_agg(unknown) is not unique"],
  ["SELECT any_value('x') FROM a", "could not determine polymorphic type"],
  ["SELECT is_json('1')", "function is_json does not exist"],
  [
    "SELECT * FROM JSON_TABLE('{', '$' COLUMNS (v INT PATH '$')) j",
    "invalid input syntax for type",
  ],
  [
    `SELECT * FROM JSON_TABLE('"\\u0000"', '$' COLUMNS (v TEXT PATH '$')) j`,
    "unsupported Unicode escape sequence",
  ],
  [
    "SELECT * FROM JSON_TABLE('{}', '$.a' COLUMNS (v INT PATH '$')) j",
    "JSON_TABLE row path supports only",
  ],
  ...["$.*", "$[0 to 1]", "$.a ? (@ > 1)", "strict $"].map((path): readonly [string, string] => [
    `SELECT * FROM JSON_TABLE('{}', '$' COLUMNS (v INT PATH '${path}')) j`,
    "JSON_TABLE path is not supported: ",
  ]),
  [
    "SELECT 1 FROM b, JSON_TABLE(b.id::text, '$' COLUMNS (v INT PATH '$')) j",
    "JSON_TABLE currently requires a constant document",
  ],
  [
    "SELECT 1 FROM JSON_TABLE(NULL, '$' COLUMNS (v INT PATH '$')) j",
    "JSON_TABLE document must be JSON text",
  ],
  [
    "SELECT 1 FROM a RIGHT JOIN jsonb_array_elements(to_jsonb(a.id)) AS x ON true",
    "invalid reference to FROM-clause entry for table in the arguments of x",
  ],
  [
    "SELECT 1 FROM jsonb_array_elements(to_jsonb(count(*))) AS x",
    "aggregate functions are not allowed in functions in FROM",
  ],
  [
    "SELECT 1 FROM jsonb_array_elements(to_jsonb(row_number() OVER ())) AS x",
    "window functions are not allowed in functions in FROM",
  ],
  [
    "SELECT id FROM a WHERE rank() OVER () > 1",
    "Window functions are only allowed in the select list",
  ],
  ["UPDATE a SET v = rank() OVER ()", "Window functions are not allowed in UPDATE assignments"],
  [
    "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM jsonb_array_elements(to_jsonb(ARRAY[a.id])) AS x)",
    "A JSON function in the FROM clause of a subquery cannot use a column of the outer query",
  ],
  ["SELECT 1 FROM a JOIN a ON true", 'table name "a" specified more than once'],
  ["SELECT * FROM missing", "SELECT * requires known columns for: "],
  ["SELECT z.* FROM a", "Unknown table for z.*: "],
  [
    "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.id = a.id AND z.v = 1)",
    "Correlated EXISTS references an unavailable outer source: ",
  ],
  ["SELECT coalesce()", "COALESCE requires "],
  ["SELECT nullif(1)", "NULLIF requires "],
  ["SELECT greatest()", "GREATEST requires "],
  ["SELECT nofunc(1)", "Unsupported function: "],
  ["SELECT length()", "LENGTH requires exactly one argument"],
  ["SELECT round(1, 2, 3)", "ROUND requires one or two arguments"],
  ["SELECT concat()", "CONCAT takes at least 1 arguments"],
  ["SELECT left('a')", "LEFT takes exactly 2 arguments"],
  ["SELECT sum() FROM a", "SUM requires exactly one argument"],
  ["SELECT substring()", "SUBSTRING requires a string argument"],
  ["SELECT date_trunc('month')", "DATE_TRUNC requires a unit and a datetime argument"],
  [
    "CREATE TABLE identity_mode_missing(id INTEGER GENERATED AS IDENTITY)",
    "IDENTITY requires ALWAYS or BY DEFAULT",
  ],
  [
    "CREATE TABLE identity_options(id INTEGER GENERATED BY DEFAULT AS IDENTITY (CACHE 2))",
    "IDENTITY sequence options are not supported",
  ],
  [
    "CREATE TABLE identity_conflict(id INTEGER GENERATED ALWAYS AS IDENTITY DEFAULT 1)",
    "Conflicting identity declarations for column ",
  ],
  [
    "CREATE TABLE identity_conflict(id INTEGER DEFAULT 1 GENERATED ALWAYS AS IDENTITY)",
    "Conflicting identity declarations for column ",
  ],
  [
    "CREATE TABLE identity_conflict(id INTEGER GENERATED ALWAYS AS IDENTITY NULL)",
    "Conflicting identity declarations for column ",
  ],
  [
    "CREATE TABLE identity_conflict(id INTEGER NULL GENERATED ALWAYS AS IDENTITY)",
    "Conflicting identity declarations for column ",
  ],
  ["CREATE TABLE t (c integer, c integer)", "CREATE TABLE column names must be unique"],
  ["SELECT id FROM a GROUP BY v", "Selected column must appear in GROUP BY"],
  [
    "SELECT id FROM a GROUP BY id HAVING v > 0",
    "HAVING conditions must use aggregates, literals, or GROUP BY expressions",
  ],
  [
    "SELECT count(*) OVER (ORDER BY id, v RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM a",
    "Offset RANGE frames require exactly one ORDER BY expression",
  ],
  [
    "SELECT count(*) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM a",
    "Window frame bounds are reversed",
  ],
  [
    "SELECT count(*) OVER (GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM a",
    "GROUPS frames require ORDER BY inside",
  ],
  ["SELECT count(*) OVER w FROM a", "Unknown window name: w"],
  ["SELECT count(*) OVER w FROM a WINDOW w AS (), w AS ()", "Duplicate window name: w"],
  [
    "SELECT count(*) OVER (w PARTITION BY id) FROM a WINDOW w AS (ORDER BY id)",
    'cannot override PARTITION BY clause of window "w"',
  ],
  [
    "SELECT count(*) OVER (w) FROM a WINDOW w AS (ORDER BY id ROWS 1 PRECEDING)",
    'cannot copy window "w" because it has a frame clause',
  ],
  // Unknown HAVING name and invalid frame offsets.
  ["SELECT id FROM a GROUP BY id HAVING nope > 0", 'column "nope" does not exist'],
  ["SELECT id FROM a GROUP BY id HAVING a.nope > 0", "column a.nope does not exist"],
  ["SELECT a.id FROM a GROUP BY a.id HAVING z.v > 0", 'missing FROM-clause entry for table "z"'],
  [
    "SELECT a.id FROM a JOIN b ON b.id = a.id GROUP BY a.id HAVING id > 0",
    'column reference "id" is ambiguous',
  ],
  ["SELECT 1 AS x, 2 AS x ORDER BY x", 'ORDER BY "x" is ambiguous'],
  [
    "SELECT count(*) OVER (ORDER BY id ROWS BETWEEN INTERVAL '1 day' PRECEDING AND CURRENT ROW) FROM a",
    "argument of ROWS must be type bigint, not type interval",
  ],
  [
    "SELECT count(*) OVER (ORDER BY id ROWS BETWEEN 1e400 PRECEDING AND CURRENT ROW) FROM a",
    "bigint out of range",
  ],
  // Recursive queries PostgreSQL refuses.
  [
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT a.id FROM a LEFT JOIN r ON r.n = a.id) SELECT * FROM r",
    'recursive reference to query "r" must not appear within an outer join',
  ],
  [
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT max(n) + 1 FROM r) SELECT * FROM r",
    "aggregate functions are not allowed in a recursive query's recursive term",
  ],
  [
    "WITH RECURSIVE r(n) AS (SELECT n + 1 FROM r) SELECT * FROM r",
    'recursive query "r" does not have the form non-recursive-term UNION [ALL] recursive-term',
  ],
  [
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n FROM r, r s) SELECT * FROM r",
    'recursive reference to query "r" must not appear more than once',
  ],
  [
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r ORDER BY 1) SELECT * FROM r",
    "ORDER BY in a recursive query is not implemented",
  ],
  [
    "WITH RECURSIVE r(n, m) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT * FROM r",
    'WITH query "r" has 1 columns available but 2 columns specified',
  ],
  // The recursive term's shape, and a WITH list of names longer than the query's columns.
  [
    "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT x.n + 1 FROM r x, r y WHERE x.n < 3) SELECT * FROM r",
    'recursive reference to query "r" must not appear more than once',
  ],
  [
    "WITH RECURSIVE r AS (SELECT max(n) AS n FROM r) SELECT * FROM r",
    'recursive query "r" does not have the form',
  ],
  [
    "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT max(n) + 1 FROM r WHERE n < 3) SELECT * FROM r",
    "aggregate functions are not allowed in a recursive query's recursive term",
  ],
  [
    "WITH RECURSIVE r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3 ORDER BY 1) SELECT * FROM r",
    "ORDER BY in a recursive query is not implemented",
  ],
  [
    "WITH w(x, y) AS (SELECT 1) SELECT * FROM w",
    'WITH query "w" has 1 columns available but 2 columns specified',
  ],
  [
    "SELECT s.n FROM a, LATERAL (SELECT max(a.v) AS n FROM b WHERE b.id < a.id) s",
    "aggregate functions are not allowed in FROM clause of their own query level",
  ],
  ["SELECT id FROM a LIMIT -1", "LIMIT must not be negative"],
  [
    "SELECT id FROM a ORDER BY id FETCH FIRST NULL ROWS WITH TIES",
    "row count cannot be null in FETCH FIRST",
  ],
  ["SELECT id FROM a OFFSET -1", "OFFSET must not be negative"],
  [
    "SELECT upper(id::text ORDER BY id) FROM a",
    "ORDER BY specified, but upper is not an aggregate function",
  ],
  [
    "SELECT sum(id ORDER BY row_number() OVER ()) FROM a",
    "aggregate function calls cannot contain window function calls",
  ],
  ["SELECT id FROM a WHERE (id, v) IN (SELECT id FROM b)", "subquery has too few columns"],
  [
    "SELECT id FROM a WHERE id IN (SELECT id, v FROM b WHERE b.v = a.v)",
    "An IN subquery must select exactly one",
  ],
  ["SELECT 1 FROM a JOIN (SELECT 1 AS id, 2 AS id) q USING (id)", "appears more than once in"],
  ["UPDATE a SET (id, v) = (SELECT 1)", "number of columns does not match number of values"],
  ["SELECT count(*) FROM a GROUP BY 'x'", "non-integer constant in GROUP BY"],
  ["SELECT DISTINCT id FROM a ORDER BY v", "SELECT DISTINCT orders by selected columns"],
  ["SELECT id FROM a GROUP BY 2", "GROUP BY position 2 is not in select list"],
  [
    "SELECT DISTINCT ON (id) id, v FROM a ORDER BY v",
    "SELECT DISTINCT ON expressions must match initial ORDER BY expressions",
  ],
  ["SELECT replace('a')", "REPLACE requires a string, "],
  ["SELECT lpad('a')", "LPAD requires a string, "],
  ["SELECT lag(id, 1, 2, 3) OVER (ORDER BY id) FROM a", "LAG takes a value, "],
  ["SELECT * FROM generate_series(1) AS n", "GENERATE_SERIES takes a start, "],
  [
    "SELECT * FROM generate_series(TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-05') AS n",
    "GENERATE_SERIES over timestamps takes ",
  ],
  ["SELECT ltrim('a', 'b', 'c')", "takes a string and optional trim characters"],
  ["SELECT string_agg('a', ',', ';') FROM a", "STRING_AGG requires a value and delimiter"],
  ["SELECT sum(DISTINCT id, v) FROM a", "SUM(DISTINCT) requires exactly one scalar argument"],
  ["SELECT percentile_cont(0.5) FROM a", "requires WITHIN GROUP (ORDER BY ...)"],
  [
    "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY id, v) FROM a",
    "takes exactly one ORDER BY expression",
  ],
  ["SELECT id FROM a WHERE (id, v) = 1", "A row comparison takes a row on both sides"],
  ["SELECT id FROM a WHERE (id, v) IN (1, 2)", "A row IN list takes row constructors"],
  ["SELECT rank(1) FROM a", "WITHIN GROUP is required for ordered-set aggregate rank"],
  ["SELECT row_number() FROM a", "window function row_number requires an OVER clause"],
  ["SELECT abs(DISTINCT id) FROM a", "DISTINCT is only supported inside aggregate functions"],
  [
    "SELECT mode() WITHIN GROUP (ORDER BY sum(id)) FROM a",
    "MODE cannot order by another aggregate",
  ],
  [
    "SELECT ntile(0) OVER (ORDER BY id) FROM (SELECT 1 AS id) AS q",
    "NTILE requires a positive integer bucket count",
  ],
  [
    "SELECT nth_value(id, 0) OVER (ORDER BY id) FROM (SELECT 1 AS id) AS q",
    "NTH_VALUE requires a positive integer position",
  ],
  ["SELECT date_trunc('foo', TIMESTAMP '2026-01-01')", "Unsupported DATE_TRUNC unit: foo"],
  ["INSERT INTO a (id, id) VALUES (1, 2)", "INSERT columns must be unique"],
  ["CREATE TABLE t (a int, UNIQUE (a, a))", "Constraint columns must be unique"],
  ["WITH q AS (SELECT 1), q AS (SELECT 2) SELECT 1 FROM q", "Duplicate CTE name: q"],
  [
    "MERGE INTO a USING a ON true WHEN MATCHED THEN DELETE",
    "MERGE source and target need distinct names",
  ],
  ["CREATE TABLE t (a int PRIMARY KEY, b int PRIMARY KEY)", "CREATE TABLE has two PRIMARY KEYs"],
  [
    "CREATE TABLE t (a int, b int, FOREIGN KEY (a, b) REFERENCES a (id))",
    "FOREIGN KEY and REFERENCES must name the same number of columns",
  ],
  ["CREATE TABLE t (a int CHECK (a > $1))", "CHECK (a > $1) cannot take a parameter"],
  ["CREATE TABLE t (a int, CHECK (a >\n $1))", "CHECK (a >\n $1) cannot take a parameter"],
  ["CREATE TABLE t (a int CONSTRAINT q CHECK (a > $1))", "CHECK q cannot take a parameter"],
  ["SELECT id FROM a WHERE id = $0", "Parameter numbers start at "],
  ["CREATE TABLE t (a int CHECK (z > 0))", "CHECK (z > 0) refers to a column this table has no"],
  [
    "CREATE TABLE t (a int, CONSTRAINT q CHECK (z > 0))",
    "CHECK q refers to a column this table has no",
  ],
  [
    "CREATE TABLE t (a int GENERATED ALWAYS AS (z + 1) STORED)",
    "Generated column a refers to a column this table has no",
  ],
  ["CREATE TABLE t (a int, PRIMARY KEY (z))", "Constraint column is not declared: z"],
  ["UPDATE a SET z.v = 1", "SET qualifier must name the target table: a"],
  ["SELECT 1 FROM a JOIN b USING (z)", "Join column z is not a column of the join's left side"],
  ["DELETE FROM a RETURNING z.id", "RETURNING qualifier must name the target table: a"],
  ["CREATE TABLE t (a int CHECK (sum(a) > 0))", "aggregate functions are not allowed in check"],
  [
    "CREATE TABLE t (a int CHECK (rank() OVER () > 0))",
    "window functions are not allowed in check constraints",
  ],
  ["UPDATE a SET v = sum(v)", "Aggregate functions are not allowed in UPDATE assignments"],
  ["DELETE FROM a WHERE sum(v) > 1", "Aggregate functions are not allowed in mutation predicates"],
  ["INSERT INTO a VALUES (sum(1), 2)", "aggregate functions are not allowed in VALUES"],
  ["INSERT INTO a VALUES (v, 2)", 'column "v" does not exist'],
  ["INSERT INTO a VALUES (b.v, 2)", 'missing FROM-clause entry for table "b"'],
  ["SELECT id FROM a WHERE count(DISTINCT v) > 1", "DISTINCT aggregates are not allowed in WHERE"],
  ["SELECT count(*) FROM a GROUP BY 1", "aggregate functions are not allowed in GROUP BY"],
  ["SELECT rank() OVER () FROM a GROUP BY 1", "window functions are not allowed in GROUP BY"],
  [
    "SELECT v, rank() OVER (ORDER BY id) FROM a GROUP BY v",
    "must use aggregates or GROUP BY expressions in a grouped query: ",
  ],
  [
    "CREATE TABLE t (a int, b int GENERATED ALWAYS AS (sum(a)) STORED)",
    "aggregate functions are not allowed in column generation expressions",
  ],
  [
    "CREATE TABLE t (a int, b bigint GENERATED ALWAYS AS (rank() OVER ()) STORED)",
    "window functions are not allowed in column generation expressions",
  ],
  [
    "CREATE TABLE t (a int, b int GENERATED ALWAYS AS (a + $1) STORED)",
    "A generated column cannot take a parameter",
  ],
  // Refusals of SQL PostgreSQL runs.
  ["SELECT id FROM a WHERE (id, (v, id)) = (1, (2, 3))", "Row constructors cannot nest"],
  ["SELECT (1, 2) AS r", "A row constructor is only allowed in "],
  ["SELECT 1 FROM a GROUP BY CUBE (id, v, id+1, id+2, id+3, id+4)", "CUBE supports at most "],
  ["SELECT DISTINCT ON (1) * FROM a", "DISTINCT ON positions cannot be used with SELECT *"],
  [
    "SELECT n FROM a, generate_series(1, a.id) AS n",
    "GENERATE_SERIES arguments cannot refer to table rows",
  ],
  [
    "INSERT INTO k VALUES (1) ON CONFLICT (id) DO UPDATE SET id = 2",
    "ON CONFLICT DO UPDATE cannot reassign the conflict key",
  ],
  [
    "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
    "SET SESSION CHARACTERISTICS AS TRANSACTION is not supported",
  ],
  ["BEGIN ISOLATION LEVEL SERIALIZABLE", "BEGIN ISOLATION LEVEL SERIALIZABLE is not supported"],
];

describe("every pattern's code against PostgreSQL", () => {
  it("gives PostgreSQL's SQLSTATE, or 0A000 where PostgreSQL accepts the SQL", async () => {
    const next = new LoweredDatabase();
    for (const sql of SETUP) {
      next.execute(sql);
      await pg.exec(sql);
    }
    const reached = new Set<string>();
    for (const [sql, message] of CASES) {
      let failure: PlanningError | null = null;
      try {
        next.lower(sql);
      } catch (error) {
        if (!(error instanceof PlanningError)) throw error;
        failure = error;
      }
      if (failure === null) throw new Error(`${sql} lowered`);
      const cause = failure.cause instanceof Error ? failure.cause.message : failure.message;
      expect(cause, sql).toContain(message);
      for (const [pattern] of FRONT_END_STATES)
        if (pattern.test(cause)) reached.add(pattern.source);
      const expected = await pgOutcome(pg, sql);
      expect(failure.sqlState, sql).toBe("error" in expected ? expected.error : "0A000");
      if (!("error" in expected)) expect(failure.sqlState, `${sql}: a refusal`).toBe("0A000");
      expect(frontEndSqlState(cause, failure.position !== undefined)).toBe(failure.sqlState);
    }
    // Every pattern of the map is exercised by SQL above, except those whose messages lowering
    // resolves itself first. The limits of nesting and size are Minnow's own (long-chains.ts runs
    // statements beyond them).
    expect(
      FRONT_END_STATES.map(([pattern]) => pattern.source).filter((source) => !reached.has(source)),
    ).toEqual([
      String.raw`^Unknown table alias: `,
      String.raw`^SQL (?:nesting cannot exceed|plan exceeds maximum AST size) `,
      String.raw`^(?:A SQL statement|SQL text) cannot exceed `,
      String.raw`^Ambiguous or missing column: `,
    ]);
  });

  it("refuses a function of rows it does not run with 0A000, not as unknown or a syntax error", async () => {
    const next = new LoweredDatabase();
    for (const sql of SETUP) next.execute(sql);
    // The statements above may leave a transaction open, and the session read only.
    await pg.exec("ROLLBACK; SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE");
    for (const sql of SETUP) await pg.exec(sql.replace("TABLE", "TABLE IF NOT EXISTS"));
    for (const [sql, message] of [
      ["SELECT x FROM unnest($1::text[]) AS x", "UNNEST supports only an ARRAY constructor"],
      ["SELECT x FROM unnest('{a}'::text[]) AS x", "UNNEST supports only an ARRAY constructor"],
      [
        "INSERT INTO a (id) SELECT x FROM unnest($1::int[]) AS x",
        "UNNEST supports only an ARRAY constructor",
      ],
      [
        "SELECT x, y FROM unnest($1::int[], $2::text[]) AS u(x, y)",
        "UNNEST supports only one ARRAY constructor",
      ],
      [
        "SELECT x, y FROM unnest(ARRAY[1], ARRAY['a']) AS u(x, y)",
        "UNNEST supports only one ARRAY constructor",
      ],
      [
        "SELECT x FROM a, unnest(ARRAY[a.id]) AS x",
        "UNNEST of members that refer to table rows is not supported",
      ],
      ["SELECT unnest($1::text[])", "unnest is only supported in FROM"],
      ["SELECT unnest(ARRAY[1, 2])", "unnest is only supported in FROM"],
      [
        "SELECT id FROM a WHERE id IN (SELECT unnest($1::int[]))",
        "unnest is only supported in FROM",
      ],
      ["SELECT generate_series(1, 3)", "generate_series is only supported in FROM"],
      ["SELECT jsonb_array_elements($1::jsonb)", "jsonb_array_elements is only supported in FROM"],
    ] as const) {
      // PostgreSQL takes it, so it is a limit of this database.
      await pg.describeQuery(sql);
      const failure = expect.objectContaining({
        sqlState: "0A000",
        message: expect.stringContaining(message) as string,
      }) as unknown;
      expect(() => next.lower(sql), sql).toThrow(failure);
    }
  });

  it("gives 54000 to a statement past a limit on its size", () => {
    const next = new LoweredDatabase();
    for (const [sql, message] of [
      [`SELECT ${"1,".repeat(MAX_SQL_TOKENS / 2)}1`, "A SQL statement cannot exceed "],
      [`SELECT $${String(MAX_SQL_PARAMETERS + 1)}`, "A SQL statement cannot exceed "],
      [`SELECT '${"x".repeat(MAX_SQL_TEXT_CHARACTERS)}'`, "SQL text cannot exceed "],
    ] as const) {
      const failure = expect.objectContaining({
        sqlState: "54000",
        message: expect.stringContaining(message) as string,
      }) as unknown;
      expect(() => next.lower(sql)).toThrow(failure);
    }
  });
});
