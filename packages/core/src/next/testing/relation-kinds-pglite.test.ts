/**
 * What a DDL statement refuses, with PostgreSQL's SQLSTATE: a name that belongs to another kind of
 * relation (tables, views, sequences and indexes share one set of names), two constraints of one
 * table with one name, a foreign key whose types differ from the key, and a VARCHAR(n), CHAR(n)
 * or FLOAT(n) whose length is out of range.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const SETUP = [
  "CREATE TABLE a_table (id INTEGER PRIMARY KEY, name TEXT UNIQUE, big BIGINT UNIQUE)",
  "CREATE VIEW a_view AS SELECT id FROM a_table",
  "CREATE SEQUENCE a_sequence",
  "CREATE INDEX an_index ON a_table (id, name)",
];
const NAMES = ["a_table", "a_view", "a_sequence", "an_index", "missing"];

let pg: PGlite, db: MinnowDatabase;
beforeAll(async () => {
  pg = new PGlite();
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of SETUP) {
    await pg.exec(sql);
    await db.execute(sql);
  }
}, 60_000);
afterAll(async () => {
  await db.close();
  await pg.close();
});

/** "ok" or the SQLSTATE of `sql`, whose effect is undone. */
async function code(execute: (sql: string) => Promise<unknown>, sql: string): Promise<string> {
  await execute("BEGIN");
  try {
    await execute(sql);
    return "ok";
  } catch (error) {
    const { code: state, sqlState } = error as { code?: string; sqlState?: string };
    return sqlState ?? state ?? String(error);
  } finally {
    await execute("ROLLBACK");
  }
}
const postgres = (sql: string) => code((text) => pg.exec(text), sql);
const minnow = (sql: string) => code((text) => db.execute(text), sql);

it("says that a name is another kind of relation", async () => {
  const seen = new Set<string>();
  for (const statement of [
    (name: string) => `DROP TABLE ${name}`,
    (name: string) => `DROP TABLE IF EXISTS ${name}`,
    (name: string) => `DROP VIEW ${name}`,
    (name: string) => `DROP VIEW IF EXISTS ${name}`,
    (name: string) => `DROP SEQUENCE ${name}`,
    (name: string) => `DROP SEQUENCE IF EXISTS ${name}`,
    (name: string) => `DROP INDEX ${name}`,
    (name: string) => `DROP INDEX IF EXISTS ${name}`,
    (name: string) => `ALTER TABLE ${name} ADD COLUMN z INTEGER`,
    (name: string) => `CREATE INDEX another ON ${name} (id)`,
  ])
    for (const name of NAMES) {
      const sql = statement(name);
      const expected = await postgres(sql);
      expect(await minnow(sql), sql).toBe(expected);
      seen.add(expected);
    }
  expect([...seen].sort()).toEqual(["2BP01", "42704", "42809", "42P01", "ok"]);
});

it("refuses to write to what is no table, and says that a view is read-only", async () => {
  for (const write of ["INSERT INTO", "DELETE FROM"])
    for (const name of ["a_sequence", "an_index", "missing"]) {
      const sql = `${write} ${name}${write === "INSERT INTO" ? " VALUES (1)" : ""}`;
      expect(await minnow(sql), sql).toBe(await postgres(sql));
    }
  // PostgreSQL writes through a simple view; Minnow's views are read-only.
  for (const sql of [
    "INSERT INTO a_view VALUES (1)",
    "UPDATE a_view SET id = 1",
    "DELETE FROM a_view",
  ])
    expect(await minnow(sql), sql).toBe("0A000");
});

it("keeps the names of one table's constraints apart", async () => {
  const constraints = [
    "CONSTRAINT x CHECK (a > 0)",
    "CONSTRAINT x UNIQUE (a)",
    "CONSTRAINT x FOREIGN KEY (a) REFERENCES a_table (id)",
    "CONSTRAINT y CHECK (a > 1)",
  ];
  for (const first of constraints)
    for (const second of constraints) {
      const sql = `CREATE TABLE t (a INTEGER, b INTEGER, ${first}, ${second.replaceAll("a >", "b >").replace("(a)", "(b)")})`;
      const expected = await postgres(sql);
      // Two UNIQUE constraints also give two indexes one name, which PostgreSQL reports instead.
      expect(await minnow(sql), sql).toBe(expected === "42P07" ? "42710" : expected);
    }
});

it("refuses a foreign key whose types PostgreSQL cannot compare", async () => {
  for (const type of ["INTEGER", "BIGINT", "TEXT", "DATE", "TIMESTAMP", "BOOLEAN", "NUMERIC"])
    for (const column of ["id", "name", "big"]) {
      const sql = `CREATE TABLE t (a ${type} REFERENCES a_table (${column}))`;
      const expected = await postgres(sql);
      // Minnow also needs the two integer types to be the same one.
      const widened = expected === "ok" && /BIGINT.*\(id\)|INTEGER.*\(big\)/u.test(sql);
      expect(await minnow(sql), sql).toBe(widened ? "42804" : expected);
    }
});

it("holds the length of a VARCHAR, CHAR or FLOAT type to PostgreSQL's range", async () => {
  for (const type of ["VARCHAR", "CHAR", "CHARACTER VARYING", "CHARACTER", "FLOAT"])
    for (const length of [0, 1, 53, 54, 10_485_760, 10_485_761])
      for (const sql of [
        `CREATE TABLE t (a ${type}(${String(length)}))`,
        `ALTER TABLE a_table ADD COLUMN z ${type}(${String(length)})`,
      ])
        expect(await minnow(sql), sql).toBe(await postgres(sql));
});
