/**
 * `@minnowdb/core/query` checks SQL without the engine (reference/extending.mdx), so it must read
 * the SQL the engine reads: the same statements pass, and the same statements fail.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { compileQuery, compileStatement, SqlCompileError } from "../owner/entries/query.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const SETUP = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, s TEXT)",
  "INSERT INTO t VALUES (1, 10, 20, 'x'), (2, 11, 21, 'y')",
];

const ACCEPTED: ReadonlyArray<readonly [sql: string, kind: string]> = [
  ["SELECT 1 -- a comment that ends at a carriage return\r, 2", "select"],
  ["SELECT id, lag(a, b - 20, 0) OVER (ORDER BY id) FROM t", "select"],
  ["SELECT s LIKE 'a#%' ESCAPE lower('#') FROM t", "select"],
  ["SELECT U&'\\0061', E'\\x41'", "select"],
  [
    "SELECT id FROM t GROUP BY id HAVING max(a) > (SELECT max(u.b) FROM t u WHERE u.id = t.id)",
    "select",
  ],
  ["SELECT id FROM t WHERE EXISTS ((SELECT 1 FROM t u WHERE u.id = t.id))", "select"],
  ["CREATE TABLE rounded (id INTEGER PRIMARY KEY, n NUMERIC(3, -2))", "create-table"],
  ["UPDATE t SET (a, b) = (SELECT u.b, u.a FROM t u WHERE u.id = 1) WHERE id = 2", "update"],
  ["INSERT INTO t (id, a) VALUES (3, abs(-4) + 1) RETURNING t.a", "insert"],
  ["DELETE FROM t WHERE id = 3 RETURNING upper(s)", "delete"],
];

const REFUSED = [
  'SELECT 1 AS "a\u0000b"',
  "TABLE t missing",
  "SELECT count(*) FROM t GROUP BY 'x'",
  "SELECT id, count(*) OVER w FROM t WINDOW w AS (PARTITION BY)",
  "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT max(n) + 1 FROM r) SELECT * FROM r",
  "CREATE TABLE c (id INTEGER GENERATED ALWAYS AS IDENTITY DEFAULT 1)",
];

describe("the parser entry reads the engine's SQL", () => {
  let db: MinnowDatabase;
  beforeAll(async () => {
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    for (const sql of SETUP) await db.execute(sql);
  });
  afterAll(() => db.close());

  it("compiles what the engine runs", async () => {
    for (const [sql, kind] of ACCEPTED) {
      await expect(db.execute(sql), sql).resolves.toBeDefined();
      expect(compileStatement(sql).kind, sql).toBe(kind);
      if (kind === "select") expect(() => compileQuery(sql), sql).not.toThrow();
    }
  });

  it("refuses what the engine refuses", async () => {
    for (const sql of REFUSED) {
      await expect(db.execute(sql), sql).rejects.toThrow();
      expect(() => compileStatement(sql), sql).toThrow(SqlCompileError);
    }
  });

  it.each([
    ["  DROP TYPE mood", "DROP TYPE", 2, 14],
    ["DROP SEQUENCE IF EXISTS s ", "DROP SEQUENCE", 0, 25],
    [
      "MERGE INTO t USING t u ON t.id = u.id WHEN MATCHED THEN DO NOTHING",
      "MERGE with DO NOTHING",
      0,
      66,
    ],
  ])("refuses a form it has no name for: %s", (sql, form, offset, length) => {
    expect(() => compileStatement(sql)).toThrow(
      expect.objectContaining({
        name: "SqlCompileError",
        message: `compileStatement cannot describe ${form}`,
        offset,
        length,
      }),
    );
  });
});
