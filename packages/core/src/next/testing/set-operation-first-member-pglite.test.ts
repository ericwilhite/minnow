/**
 * A set operation's columns are those of its first query, also where that query is itself a set
 * operation or a list of VALUES. PostgreSQL's documentation, "UNION Clause" and "VALUES Lists";
 * PGlite is the oracle for the names and the rows.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const SETUP = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)",
  "INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, NULL)",
];
const FIRST = [
  "VALUES (1, 'a')",
  "VALUES (1, 'a'), (2, 'b')",
  "(VALUES (1, 'a'), (2, 'b'), (2, 'b'))",
  "SELECT id, name FROM t",
  "SELECT * FROM t INTERSECT VALUES (1, 'a'), (2, 'b')",
  "(SELECT * FROM t UNION ALL SELECT id, name FROM t)",
  "((VALUES (3, 'c'), (4, NULL) EXCEPT SELECT 3, 'c') UNION ALL SELECT * FROM t)",
];
const OPERATORS = ["UNION ALL", "UNION", "EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"];
const SECOND = ["VALUES (2, 'b')", "VALUES (2, 'b'), (3, 'c')", "SELECT id, name FROM t"];
/** Every place that has to know the names of the columns before the rows. */
const PLACES = [
  (body: string) => `SELECT * FROM (${body}) z`,
  (body: string) => `SELECT z.* FROM (${body}) z WHERE true`,
  (body: string) => `WITH z AS (${body}) SELECT * FROM z`,
  (body: string) => `WITH z(n, s) AS (${body}) SELECT s, n FROM z`,
  (body: string) => `SELECT * FROM (${body}) z(n, s) WHERE n > 1`,
  (body: string) => `SELECT * FROM (SELECT * FROM (${body}) y) z`,
  (body: string) => `SELECT * FROM (${body} UNION ALL SELECT 9, 'z') z`,
  (body: string) => `SELECT row_to_json(z)::text AS j FROM (${body}) z`,
  (body: string) => `SELECT * FROM (${body}) z NATURAL JOIN (${body}) y`,
  (body: string) => `SELECT t.id, z.* FROM t, LATERAL (${body}) z(n, s) WHERE z.n = t.id`,
];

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

it.each(PLACES.map((place) => ({ form: place("…"), place })))(
  "names the columns after the first query: $form",
  async ({ place }) => {
    const wrong: string[] = [];
    let rows = 0;
    for (const first of FIRST)
      for (const operator of OPERATORS)
        for (const second of SECOND) {
          const sql = place(`${first} ${operator} ${second}`);
          const expected = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
          rows += expected.rows.length;
          const want = [
            expected.fields.map(({ name }) => name).join(),
            ...expected.rows.map((row) => JSON.stringify(row)).sort(),
          ].join("\n");
          const got = await db.execute(sql).then(
            (result) =>
              [
                result.columns.map(({ name }) => name).join(),
                ...result
                  .tuples()
                  .map((row) => JSON.stringify(row))
                  .sort(),
              ].join("\n"),
            String,
          );
          if (got !== want) wrong.push(`${sql}\nPostgreSQL ${want}\nMinnow ${got}`);
        }
    expect(wrong.length, wrong.slice(0, 5).join("\n\n")).toBe(0);
    expect(rows).toBeGreaterThan(100);
  },
  120_000,
);
