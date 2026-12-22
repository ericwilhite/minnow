/**
 * `SELECT *` over NATURAL JOIN against PostgreSQL (PGlite), the authority: the shared columns come
 * first in the LEFT side's order ("in the order in which they appear in the first table", docs
 * 7.2.1.1), so a positional `INSERT ... SELECT *` stores each value in its own column.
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
