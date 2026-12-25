/**
 * A literal DEFAULT of every class in a column of every type, against PostgreSQL.
 *
 * Law (PostgreSQL documentation, CREATE TABLE, "DEFAULT default_expr", and 10.4 "Value Storage"):
 * the default is converted to the column's type as a stored value is, so `integer DEFAULT '1'` and
 * `text DEFAULT 5` are a 1 and a '5', and a class with no assignment cast is refused (42804). The
 * catalog keeps the literal's class, so each default is used again after the owner is opened again.
 */
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

const TYPES = [
  ...["integer", "smallint", "bigint", "numeric", "numeric(6, 2)", "real", "double precision"],
  ...["text", "varchar(12)", "boolean", "date", "timestamp", "timestamptz", "time"],
];
const LITERALS: Readonly<Record<string, readonly string[]>> = {
  "'1'": ["text", "varchar(12)", "boolean", ...TYPES.slice(0, 7)],
  "'-0.5'": ["text", "varchar(12)", ...TYPES.slice(3, 7)],
  "'t'": ["text", "varchar(12)", "boolean"],
  "'2020-01-02'": ["text", "varchar(12)", "date", "timestamp", "timestamptz"],
  "'10:20'": ["text", "varchar(12)", "time"],
  "'it''s'": ["text", "varchar(12)"],
  "5": TYPES,
  "1.5": TYPES,
  true: TYPES,
  NULL: TYPES,
};

it("stores a default of any literal class as PostgreSQL does", async () => {
  const pg = new PGlite();
  await pg.exec("SET timezone = 'UTC'");
  const core = new StorageCore();
  const seen = { stored: 0, refused: 0 };
  const made: string[] = [];
  const compare = async (db: MinnowDatabaseClient, sql: string): Promise<boolean> => {
    const code = (error: unknown) => {
      const { sqlState, code } = error as { sqlState?: string; code?: string };
      return sqlState ?? code;
    };
    const ours = await db.execute(sql).then((result) => result.tuples(), code);
    const theirs = await pg.query(sql, [], { rowMode: "array" }).then(({ rows }) => rows, code);
    expect({ sql, answer: ours }).toEqual({ sql, answer: theirs });
    return typeof theirs !== "string";
  };
  const open = async () => {
    const owner = await publicOwner({ core });
    return {
      db: new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() }),
      close: owner.close,
    };
  };
  let { db, close } = await open();
  try {
    for (const [literal, types] of Object.entries(LITERALS))
      for (const type of types) {
        const table = `d${String(made.length)}`;
        const sql = `CREATE TABLE ${table} (id int PRIMARY KEY, c ${type} DEFAULT ${literal})`;
        if (!(await compare(db, sql))) {
          seen.refused++;
          continue;
        }
        seen.stored++;
        made.push(table);
        await compare(db, `INSERT INTO ${table} (id) VALUES (1)`);
        await compare(db, `SELECT id, c::text FROM ${table}`);
      }
    await close();
    ({ db, close } = await open());
    for (const table of made) {
      await compare(db, `INSERT INTO ${table} (id) VALUES (2)`);
      await compare(db, `SELECT id, c::text FROM ${table} ORDER BY id`);
    }
    expect(seen.stored).toBeGreaterThan(40);
    expect(seen.refused).toBeGreaterThan(10);
  } finally {
    await close();
    await pg.close();
  }
}, 120_000);
