import { describe, expect, it } from "vitest";
import { hasTopLevelLimit, splitStatements, withAppendedClause, withRowLimit } from "./split.js";

const texts = (script: string): string[] => splitStatements(script).map((s) => s.sql);

describe("splitStatements", () => {
  it("splits at semicolons and drops empty statements", () => {
    expect(texts("SELECT 1; SELECT 2;; ;")).toEqual(["SELECT 1", "SELECT 2"]);
    expect(texts("  SELECT 1  ")).toEqual(["SELECT 1"]);
    expect(texts("")).toEqual([]);
  });

  it("records where each statement sits, for pointing at an error", () => {
    const parts = splitStatements("SELECT 1;\n  SELECT 2;");
    expect(parts).toEqual([
      { sql: "SELECT 1", from: 0, to: 8 },
      { sql: "SELECT 2", from: 12, to: 20 },
    ]);
  });

  it("leaves semicolons inside strings, identifiers, and comments alone", () => {
    expect(texts("SELECT 'a;b' AS x; SELECT \"c;d\" FROM t")).toEqual([
      "SELECT 'a;b' AS x",
      'SELECT "c;d" FROM t',
    ]);
    expect(texts("SELECT 'it''s; here'; SELECT 2")).toEqual(["SELECT 'it''s; here'", "SELECT 2"]);
    expect(texts("SELECT 1 -- ; not here\n; SELECT 2 /* ; nor here */; SELECT 3")).toEqual([
      "SELECT 1 -- ; not here",
      "SELECT 2 /* ; nor here */",
      "SELECT 3",
    ]);
  });

  it("keeps a trigger body together, CASE expressions included", () => {
    const trigger =
      "CREATE TRIGGER t AFTER INSERT ON orders FOR EACH ROW BEGIN " +
      "UPDATE totals SET n = CASE WHEN n IS NULL THEN 1 ELSE n + 1 END; " +
      "INSERT INTO log (msg) VALUES ('x'); END";
    expect(texts(`${trigger}; SELECT 1`)).toEqual([trigger, "SELECT 1"]);
  });

  it("treats BEGIN outside a CREATE statement as a column name, not a block", () => {
    expect(texts("SELECT begin FROM t; SELECT 2")).toEqual(["SELECT begin FROM t", "SELECT 2"]);
    expect(texts("UPDATE t SET begin = 1; SELECT 2")).toEqual([
      "UPDATE t SET begin = 1",
      "SELECT 2",
    ]);
  });

  it("treats a leading BEGIN as the transaction statement, not a block", () => {
    expect(texts("BEGIN; INSERT INTO t VALUES (1); COMMIT")).toEqual([
      "BEGIN",
      "INSERT INTO t VALUES (1)",
      "COMMIT",
    ]);
    expect(texts("begin;\nselect 1;\nrollback;")).toEqual(["begin", "select 1", "rollback"]);
  });

  it("runs an unterminated quote to the end rather than splitting inside it", () => {
    expect(texts("SELECT 'open; SELECT 2")).toEqual(["SELECT 'open; SELECT 2"]);
  });

  it("handles PostgreSQL dollar-quoted strings and E'...' backslash-escaped strings", () => {
    expect(texts("SELECT $$a;b$$; SELECT 2")).toEqual(["SELECT $$a;b$$", "SELECT 2"]);
    expect(texts("SELECT $tag$a; $$still inside$$; b$tag$; SELECT 2")).toEqual([
      "SELECT $tag$a; $$still inside$$; b$tag$",
      "SELECT 2",
    ]);
    expect(texts("SELECT $1 + $2; SELECT 3")).toEqual(["SELECT $1 + $2", "SELECT 3"]);
    expect(texts("SELECT E'a\\';b'; SELECT e'x\\\\'; SELECT 2")).toEqual([
      "SELECT E'a\\';b'",
      "SELECT e'x\\\\'",
      "SELECT 2",
    ]);
    expect(texts("SELECT E'it''s; ok'; SELECT 2")).toEqual(["SELECT E'it''s; ok'", "SELECT 2"]);
    expect(texts("SELECT $$unterminated; SELECT 2")).toEqual(["SELECT $$unterminated; SELECT 2"]);
  });
});

describe("withAppendedClause", () => {
  it("drops a trailing semicolon and puts the clause on its own line", () => {
    expect(withAppendedClause("SELECT 1;", "LIMIT 5")).toBe("SELECT 1\nLIMIT 5");
    expect(withAppendedClause("SELECT 1 ;  \n", "LIMIT 5")).toBe("SELECT 1\nLIMIT 5");
  });

  it("survives a trailing line comment", () => {
    expect(withAppendedClause("SELECT 1 -- all", "LIMIT 5")).toBe("SELECT 1 -- all\nLIMIT 5");
  });
});

describe("splitStatements trailing comments, hasTopLevelLimit, and withRowLimit (P2-9)", () => {
  it("drops comment-only trailing fragments after semicolons", () => {
    expect(texts("SELECT 1; -- trailing comment")).toEqual(["SELECT 1"]);
    expect(texts("SELECT 1; /* block comment */")).toEqual(["SELECT 1"]);
  });

  it("detects top-level LIMIT and FETCH without matching subquery LIMIT or string literals", () => {
    expect(hasTopLevelLimit("SELECT * FROM t LIMIT 10")).toBe(true);
    expect(hasTopLevelLimit("SELECT * FROM t FETCH FIRST 5 ROWS ONLY")).toBe(true);
    expect(hasTopLevelLimit("SELECT * FROM (SELECT * FROM t LIMIT 5) s")).toBe(false);
    expect(hasTopLevelLimit("SELECT 'LIMIT 10' AS label FROM t")).toBe(false);
    expect(hasTopLevelLimit("SELECT * FROM t OFFSET 28")).toBe(false);
  });

  it("places LIMIT before top-level OFFSET and FOR UPDATE/SHARE clauses", () => {
    expect(withRowLimit("SELECT * FROM t OFFSET 28", 1001)).toBe(
      "SELECT * FROM t LIMIT 1001 OFFSET 28",
    );
    expect(withRowLimit("SELECT * FROM t FOR UPDATE;", 1001)).toBe(
      "SELECT * FROM t LIMIT 1001 FOR UPDATE",
    );
    expect(withRowLimit("SELECT * FROM t FOR NO KEY UPDATE", 1001)).toBe(
      "SELECT * FROM t LIMIT 1001 FOR NO KEY UPDATE",
    );
    expect(withRowLimit("SELECT * FROM t FOR KEY SHARE SKIP LOCKED", 1001)).toBe(
      "SELECT * FROM t LIMIT 1001 FOR KEY SHARE SKIP LOCKED",
    );
    expect(withRowLimit("SELECT * FROM t FOR UPDATE OF t NOWAIT", 1001)).toBe(
      "SELECT * FROM t LIMIT 1001 FOR UPDATE OF t NOWAIT",
    );
    expect(withRowLimit("SELECT * FROM t OFFSET 10 FOR SHARE", 1001)).toBe(
      "SELECT * FROM t LIMIT 1001 OFFSET 10 FOR SHARE",
    );
    expect(withRowLimit("SELECT * FROM t ORDER BY id DESC OFFSET 10 ROWS", 1001)).toBe(
      "SELECT * FROM t ORDER BY id DESC LIMIT 1001 OFFSET 10 ROWS",
    );
    expect(withRowLimit("SELECT * FROM t", 1001)).toBe("SELECT * FROM t\nLIMIT 1001");
  });

  it("never misclassifies offset, limit, fetch, or for identifiers as SQL clauses", () => {
    for (const sql of [
      "SELECT offset FROM events",
      "SELECT t.offset FROM t",
      "SELECT x AS offset FROM t",
      "SELECT * FROM t WHERE offset > 0",
      "SELECT * FROM t WHERE a = 1 AND offset = 2",
      "SELECT * FROM t WHERE a = offset + 1",
      "SELECT * FROM t ORDER BY offset DESC",
      "SELECT * FROM t ORDER BY a, offset",
      "SELECT limit FROM quotas",
      "SELECT t.limit FROM t",
      "SELECT x AS limit FROM t",
      "SELECT * FROM t WHERE limit > 0",
      "SELECT * FROM t WHERE a = 1 OR limit = 5",
      "SELECT fetch FROM jobs",
      "SELECT for FROM schedules",
      "SELECT * FROM t WHERE for = 1",
    ]) {
      expect(hasTopLevelLimit(sql), sql).toBe(false);
      expect(withRowLimit(sql, 1001), sql).toBe(`${sql}\nLIMIT 1001`);
    }

    // Identifiers combined with real trailing OFFSET / LIMIT / FETCH / FOR clauses:
    expect(withRowLimit("SELECT offset FROM events OFFSET 5", 1001)).toBe(
      "SELECT offset FROM events LIMIT 1001 OFFSET 5",
    );
    expect(withRowLimit("SELECT * FROM t ORDER BY offset DESC OFFSET 10", 1001)).toBe(
      "SELECT * FROM t ORDER BY offset DESC LIMIT 1001 OFFSET 10",
    );
    expect(withRowLimit("SELECT * FROM t ORDER BY offset OFFSET 10", 1001)).toBe(
      "SELECT * FROM t ORDER BY offset LIMIT 1001 OFFSET 10",
    );
    expect(withRowLimit("SELECT * FROM t WHERE offset > 0 FOR UPDATE", 1001)).toBe(
      "SELECT * FROM t WHERE offset > 0 LIMIT 1001 FOR UPDATE",
    );
    expect(hasTopLevelLimit("SELECT limit FROM quotas LIMIT 5")).toBe(true);
    expect(hasTopLevelLimit("SELECT * FROM t OFFSET 10 LIMIT 5")).toBe(true);
    expect(hasTopLevelLimit("SELECT * FROM t LIMIT ALL OFFSET 5")).toBe(true);
    expect(hasTopLevelLimit("SELECT * FROM t OFFSET 5 ROWS FETCH NEXT ROW ONLY")).toBe(true);
    expect(hasTopLevelLimit("SELECT * FROM t LIMIT 5 FOR UPDATE")).toBe(true);
  });

  it("handles comments around trailing OFFSET, LIMIT, and FOR clauses", () => {
    expect(withRowLimit("SELECT * FROM t /* note */ OFFSET 10 -- end", 1001)).toBe(
      "SELECT * FROM t /* note */ LIMIT 1001 OFFSET 10 -- end",
    );
    expect(withRowLimit("SELECT * FROM t -- keep comment\nOFFSET 10", 1001)).toBe(
      "SELECT * FROM t -- keep comment\nLIMIT 1001 OFFSET 10",
    );
    expect(withRowLimit("SELECT * FROM t -- OFFSET 10", 1001)).toBe(
      "SELECT * FROM t -- OFFSET 10\nLIMIT 1001",
    );
    expect(hasTopLevelLimit("SELECT * FROM t -- LIMIT 10")).toBe(false);
    expect(hasTopLevelLimit("SELECT * FROM t LIMIT 10 -- trailing")).toBe(true);
    expect(withRowLimit("SELECT * FROM t\n-- lock rows\nFOR UPDATE", 1001)).toBe(
      "SELECT * FROM t\n-- lock rows\nLIMIT 1001 FOR UPDATE",
    );
  });

  it("finds the clauses after a column named by a non-reserved word, and after a bracket", () => {
    for (const name of ["at", "view", "filter", "index", "set", "over"]) {
      expect(hasTopLevelLimit(`SELECT * FROM t ORDER BY ${name} LIMIT 5`), name).toBe(true);
      expect(hasTopLevelLimit(`SELECT * FROM t ORDER BY ${name} LIMIT $1`), name).toBe(true);
      expect(hasTopLevelLimit(`SELECT * FROM t ORDER BY ${name} LIMIT ALL`), name).toBe(true);
      expect(hasTopLevelLimit(`SELECT * FROM t ORDER BY ${name} FETCH FIRST ROW ONLY`), name).toBe(
        true,
      );
      expect(withRowLimit(`SELECT * FROM t ORDER BY ${name} OFFSET 5`, 101), name).toBe(
        `SELECT * FROM t ORDER BY ${name} LIMIT 101 OFFSET 5`,
      );
      expect(withRowLimit(`SELECT * FROM t ORDER BY ${name} FOR UPDATE`, 101), name).toBe(
        `SELECT * FROM t ORDER BY ${name} LIMIT 101 FOR UPDATE`,
      );
    }
    expect(hasTopLevelLimit("SELECT ARRAY[1, 2] LIMIT 5")).toBe(true);
    expect(withRowLimit("SELECT * FROM t ORDER BY tags[1] OFFSET 5", 101)).toBe(
      "SELECT * FROM t ORDER BY tags[1] LIMIT 101 OFFSET 5",
    );
  });
});
