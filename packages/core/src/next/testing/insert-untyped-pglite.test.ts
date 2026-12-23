/**
 * Untyped values an INSERT's query yields: NULL, string literals and `$n`, for a column of every
 * type, against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's transformInsertStmt. The untyped items of the SELECT itself take the type of
 * the column they go to; those DISTINCT, ORDER BY, a set operation without a typed side, a CASE, a
 * subquery or a VALUES list used as a table settle first are text, and text is not assignable
 * (42804).
 *
 * Limits: `(SELECT …) ORDER BY …` and `(SELECT …) LIMIT …` are not read at all (42601). A one-row
 * VALUES in a set operation is a SELECT here, and its untyped values take the other side's type
 * where PostgreSQL makes them text. A literal of the wrong form is only refused when a row reaches
 * it.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

/** Each type with a literal of it. */
const TYPES = [
  ["JSONB", '{"a": 1}'],
  ["JSON", "[1]"],
  ["SMALLINT", "5"],
  ["INT", "5"],
  ["BIGINT", "5"],
  ["NUMERIC(8,2)", "5.25"],
  ["REAL", "1.5"],
  ["FLOAT8", "1.5"],
  ["BOOLEAN", "true"],
  ["DATE", "2024-01-02"],
  ["TIME", "01:02:03"],
  ["TIMESTAMP", "2024-01-02 03:04:05"],
  ["TIMESTAMPTZ", "2024-01-02 03:04:05+00"],
  ["INTERVAL", "1 day"],
  ["UUID", "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"],
  ["TEXT", "x"],
  ["VARCHAR(5)", "abc"],
  ["INT[]", "{1,2}"],
  ["TEXT[]", "{a,b}"],
] as const;

/** Queries for (id INT, x <type>); `?` is the untyped value. */
const SOURCES = [
  "VALUES (1, ?)",
  "VALUES (1, ?), (2, ?)",
  "VALUES (1, CASE WHEN true THEN ? ELSE NULL END)",
  "VALUES (1, COALESCE(NULL, ?))",
  "SELECT 1, ?",
  "SELECT 1, (?)",
  "SELECT g, ? FROM generate_series(1, 3) s(g)",
  "SELECT 1, ? WHERE false",
  "SELECT 1, ? LIMIT 1",
  "SELECT g, ? FROM generate_series(1, 3) s(g) ORDER BY g DESC LIMIT 2",
  "SELECT g, ? FROM generate_series(1, 3) s(g) GROUP BY g",
  "SELECT count(*)::int, ? FROM p",
  "SELECT id, ? FROM p",
  "SELECT 1, ? ORDER BY 2",
  "SELECT 1 AS a, ? AS b ORDER BY b",
  "SELECT 1, ? GROUP BY 1 ORDER BY 2",
  "SELECT DISTINCT 1, ?",
  "SELECT 1, ? UNION ALL SELECT 2, ?",
  "SELECT 1, ? UNION SELECT 2, NULL",
  "SELECT 1, ? UNION ALL SELECT 2, x FROM p",
  "SELECT 2, x FROM p UNION ALL SELECT 1, ?",
  "SELECT 1, ? UNION ALL SELECT 2, ? UNION ALL SELECT 2, x FROM p",
  "SELECT 2, x FROM p UNION ALL (SELECT 1, ? ORDER BY 2)",
  "SELECT 1, ? INTERSECT SELECT 1, ?",
  "SELECT * FROM (VALUES (1, ?)) v (a, b)",
  "SELECT a, b FROM (SELECT 1 AS a, ? AS b) q",
  "WITH q AS (SELECT 1 AS a, ? AS b) SELECT * FROM q",
  "SELECT 1, (SELECT ?)",
  "SELECT 1, CASE WHEN true THEN ? ELSE NULL END",
  "SELECT id, CASE WHEN id = 0 THEN ? ELSE x END FROM p",
  "SELECT 1, COALESCE(NULL, ?)",
  "SELECT 1, CAST(? AS TEXT)",
  // DISTINCT ON settles its keys and what ORDER BY names, and nothing else.
  "SELECT DISTINCT ON (g) g, ? FROM generate_series(1, 3) s(g)",
  "SELECT DISTINCT ON (g) g, ? FROM generate_series(1, 3) s(g) ORDER BY g DESC LIMIT 2",
  "SELECT DISTINCT ON (g % 2) g, ? AS z FROM generate_series(1, 3) s(g) ORDER BY g % 2, g DESC",
  "SELECT DISTINCT ON (g) g, ? AS z FROM generate_series(1, 3) s(g) ORDER BY g, z",
  "SELECT DISTINCT ON (z) g, ? AS z FROM generate_series(1, 1) s(g)",
  "SELECT DISTINCT ON (2) g, ? AS z FROM generate_series(1, 1) s(g)",
  "SELECT DISTINCT ON (g) g, ? FROM generate_series(1, 3) s(g) UNION ALL SELECT 2, x FROM p",
  "SELECT * FROM (SELECT DISTINCT ON (g) g, ? AS z FROM generate_series(1, 3) s(g)) q",
  // Parentheses change nothing.
  "(SELECT 1, ?)",
  "((SELECT 1, ?))",
  "(SELECT 1, ? ORDER BY 1 LIMIT 1)",
  "(SELECT 1, ? ORDER BY 2)",
  "(SELECT DISTINCT 1, ?)",
  "(SELECT DISTINCT ON (g) g, ? FROM generate_series(1, 3) s(g) ORDER BY g)",
  "(SELECT 1, ?) UNION ALL SELECT 2, x FROM p",
  "(SELECT 1, ?) UNION ALL (SELECT 2, ?)",
  "(SELECT 1, ? UNION ALL SELECT 2, x FROM p)",
  "(VALUES (1, ?))",
  "(VALUES (1, ?), (2, ?))",
  "((VALUES (1, ?), (2, ?)))",
  "(VALUES (1, ?), (2, ?)) UNION ALL SELECT 2, x FROM p",
  "(VALUES (1, ?), (2, DEFAULT)) ON CONFLICT DO NOTHING",
  "WITH q AS (SELECT 1 AS a) (SELECT a, ? FROM q)",
  "(WITH q AS (SELECT 1 AS a) SELECT a, ? FROM q)",
] as const;

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  await pg.exec("SET timezone = 'UTC'");
}, 60_000);
afterAll(() => pg.close());

const outcome = (work: Promise<unknown>): Promise<string> =>
  work.then(
    () => "ok",
    (error: unknown) => {
      const { sqlState, code } = error as { sqlState?: string; code?: string };
      return sqlState ?? code ?? String(error);
    },
  );

for (const [type, text] of TYPES)
  it(`an INSERT gives untyped values of its query the type of a ${type} column`, async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await pg.exec("DROP TABLE IF EXISTS p");
      for (const target of [db, pg] as const)
        for (const sql of [
          `CREATE TABLE p (id INT, x ${type})`,
          `INSERT INTO p VALUES (0, '${text}')`,
        ])
          await (target === pg ? pg.exec(sql) : db.execute(sql));
      const both = async (sql: string, params: string[] = []): Promise<void> => {
        const expected = await outcome(pg.query(sql, params));
        expect(await outcome(db.execute(sql, params)), sql).toBe(expected);
        const rows = "SELECT id, x::text FROM p ORDER BY 1, 2";
        const { rows: wanted } = await pg.query<unknown[]>(rows, [], { rowMode: "array" });
        expect((await db.query(rows)).tuples(), sql).toEqual(wanted);
        for (const target of [db, pg] as const) {
          const clear = "DELETE FROM p WHERE id <> 0";
          await (target === pg ? pg.exec(clear) : db.execute(clear));
        }
      };
      for (const source of SOURCES)
        for (const value of ["NULL", `'${text}'`])
          for (const columns of source.startsWith("(") ? ["", " (id, x)"] : [""])
            await both(`INSERT INTO p${columns} ${source.replaceAll("?", value)}`);
      // PostgreSQL takes a parameter's text in the column's own form, Minnow its value.
      if (type === "TEXT" || type === "VARCHAR(5)")
        await both("INSERT INTO p SELECT 1, $1", [text]);
    } finally {
      await db.close();
    }
  });

it("an INSERT gives a parameter its query yields the type of its column", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await db.execute("CREATE TABLE p (id INT, n INT, day DATE)");
    await db.execute("INSERT INTO p SELECT g, $1, $2 FROM generate_series(1, 2) s(g)", [7, null]);
    expect((await db.query("SELECT id, n, day FROM p ORDER BY id")).tuples()).toEqual([
      [1, 7, null],
      [2, 7, null],
    ]);
  } finally {
    await db.close();
  }
});

it("reads `(values)` after an INSERT's table as its columns", async () => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await db.execute('CREATE TABLE v ("values" INT, b INT)');
    await db.execute("INSERT INTO v (values) VALUES (1)");
    await db.execute("INSERT INTO v (values, b) (VALUES (2, 3)) RETURNING b");
    await db.execute("INSERT INTO v (values) (SELECT 4)");
    expect((await db.query("SELECT * FROM v ORDER BY 1")).tuples()).toEqual([
      [1, null],
      [2, 3],
      [4, null],
    ]);
  } finally {
    await db.close();
  }
});
