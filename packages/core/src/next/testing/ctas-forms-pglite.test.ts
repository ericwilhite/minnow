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
 */
import { PGlite } from "@electric-sql/pglite";
import { expect, it, vi } from "vitest";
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
  {
    sql: "CREATE TEMP TABLE c_temp_data AS SELECT i FROM src WITH DATA",
    target: "c_temp_data",
    tag: "SELECT",
  },
];

type Outcome =
  | { readonly ok: true; readonly tag: string; readonly rows: number | null }
  | { readonly ok: false; readonly code: string };

it("CREATE TABLE AS forms match PostgreSQL", async () => {
  const pg = new PGlite();
  const db = await setup();
  try {
    for (const sql of SETUP) {
      await pg.exec(sql);
      await db.client.query(sql);
    }
    for (const c of CASES) {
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
      if (actual.ok) expect(fullTag, `${c.sql}: the full tag`).toBe(c.tag);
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
  } finally {
    await db.close();
    await pg.close();
  }
});
