/**
 * NATURAL JOIN against PostgreSQL (PGlite), the authority: the shared columns come first
 * in the LEFT side's order ("in the order in which they appear in the first table", docs 7.2.1.1),
 * so a positional `INSERT ... SELECT *` stores each value in its own column, and a shared column's
 * name is one column everywhere in the query.
 */
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const JOINS = ["JOIN", "LEFT JOIN", "FULL JOIN"] as const;

it("orders NATURAL JOIN's merged columns by the left side", async () => {
  const pg = new PGlite();
  await pg.waitReady;
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const both = async (sql: string) => {
    await pg.query(sql);
    await db.execute(sql);
  };
  const compare = async (sql: string) => {
    const expected = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
    const actual = await db.execute(sql);
    const names = expected.fields.map((field) => field.name);
    expect(
      actual.columns.map((column) => column.name),
      sql,
    ).toEqual(names);
    const rows = actual.rows() as Array<Record<string, unknown>>;
    expect(
      rows.map((row) => names.map((name) => row[name])),
      sql,
    ).toEqual(expected.rows);
  };
  try {
    await both("CREATE TABLE a(x INT, y INT, p TEXT)");
    await both("CREATE TABLE b(q TEXT, y INT, x INT)");
    await both("CREATE TABLE c(y INT, r TEXT, x INT)");
    await both("CREATE TABLE sink(x INT, y INT, p TEXT, q TEXT)");
    await both("INSERT INTO a VALUES (1, 2, 'a')");
    await both("INSERT INTO b VALUES ('b', 2, 1)");
    await both("INSERT INTO c VALUES (2, 'c', 1)");
    for (const join of JOINS) {
      await compare(`SELECT * FROM a NATURAL ${join} b`);
      await compare(`SELECT * FROM b NATURAL ${join} a`);
      await compare(`SELECT * FROM (SELECT y, x FROM a) s NATURAL ${join} b`);
      await compare(`WITH s AS (SELECT * FROM a) SELECT * FROM s NATURAL ${join} b`);
      // USING keeps its written order.
      await compare(`SELECT * FROM a ${join} b USING (y, x)`);
    }
    await compare("SELECT * FROM a NATURAL JOIN b NATURAL LEFT JOIN c");
    await both("INSERT INTO sink SELECT * FROM a NATURAL JOIN b");
    await compare("SELECT * FROM sink");
  } finally {
    await owner.close();
    await pg.close();
  }
}, 60_000);

it("reads the merged column of a join from a subquery and from LATERAL", async () => {
  const pg = new PGlite();
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const sql of [
      "CREATE TABLE a (x INT, y INT, p INT)",
      "CREATE TABLE b (x BIGINT, y INT, q INT)",
      "INSERT INTO a VALUES (1, 1, 10), (2, 2, 20), (3, NULL, 30), (NULL, 4, 40)",
      "INSERT INTO b VALUES (1, 1, 11), (2, 5, 22), (6, 6, 66), (NULL, 4, 44)",
    ]) {
      await pg.query(sql);
      await db.execute(sql);
    }
    const number = (_key: string, value: unknown) =>
      typeof value === "bigint" ? Number(value) : value;
    const wrong: string[] = [];
    let rows = 0;
    for (const kind of ["", "LEFT", "FULL"])
      for (const join of [
        `a NATURAL ${kind} JOIN b`,
        `(SELECT x, p FROM a) a NATURAL ${kind} JOIN (SELECT x, q FROM b) b`,
        `a ${kind} JOIN b USING (x)`,
        `a ${kind} JOIN b USING (x, y)`,
      ])
        for (const query of [
          "SELECT p, q, (SELECT x) AS n FROM #",
          "SELECT p, q, (SELECT x + 1 WHERE x > 1) AS n FROM #",
          "SELECT p, q, ARRAY(SELECT x) AS n FROM #",
          "SELECT p, q FROM # WHERE EXISTS (SELECT 1 WHERE x = 2)",
          "SELECT p, q, (SELECT COUNT(*) FROM (VALUES (1), (2)) v(k) WHERE k = x) AS n FROM #",
          "SELECT p, q, l.n FROM # CROSS JOIN LATERAL (SELECT x * 2 AS n) l",
          "SELECT p, q, l.n FROM # LEFT JOIN LATERAL (SELECT x AS n WHERE x < 3) l ON true",
        ]) {
          const sql = query.replace("#", join);
          const outcome = async (run: () => Promise<readonly unknown[]>): Promise<unknown> => {
            try {
              return (await run()).map((row) => JSON.stringify(row, number)).sort();
            } catch (error) {
              const { code, sqlState } = error as { code?: string; sqlState?: string };
              return sqlState ?? code;
            }
          };
          const expected = await outcome(
            async () => (await pg.query(sql, [], { rowMode: "array" })).rows,
          );
          const actual = await outcome(async () => (await db.execute(sql)).tuples());
          if (Array.isArray(expected)) rows += expected.length;
          if (JSON.stringify(actual) !== JSON.stringify(expected))
            wrong.push(`${sql}\n  ${JSON.stringify(expected)}\n  ${JSON.stringify(actual)}`);
        }
    expect(wrong.length, wrong.join("\n")).toBe(0);
    expect(rows).toBeGreaterThan(200);
  } finally {
    await owner.close();
    await pg.close();
  }
}, 60_000);
