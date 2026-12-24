/**
 * LATERAL in the statements of a trigger body, as the trigger fires, against PostgreSQL.
 *
 * Law (PostgreSQL documentation, 7.2.1.5 and 39.1): a LATERAL item reads the items to its left, in
 * a trigger body as anywhere, and NEW and OLD are the row the trigger fired for.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const SETUP = [
  "CREATE TABLE p (id INT PRIMARY KEY, a INT, k INT)",
  "INSERT INTO p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL)",
  'CREATE TABLE e (id INT PRIMARY KEY, k INT, v INT, "V" INT)',
  "INSERT INTO e VALUES (1,1,5,50),(2,1,15,10),(3,2,25,1),(4,0,99,2),(5,NULL,35,3),(6,3,NULL,4)",
  "CREATE TABLE src (id INT PRIMARY KEY, k INT)",
  "INSERT INTO src VALUES (1, 1), (2, 2), (3, 9)",
  "CREATE TABLE log (id INT PRIMARY KEY, x INT, y INT)",
  "INSERT INTO log VALUES (1, -1, 0), (2, -1, 0), (3, -1, 1), (4, -1, 0), (5, -1, 0)",
];

/** One value for the row `r`, NEW or OLD, from a query that also reads the row it is stored in. */
const one = (r: string, query: string): string =>
  `UPDATE log SET x = (${query} AND log.y = 0) WHERE id = ${r}.id`;
/** Statements over the row `r`. */
const BODIES: Readonly<Record<string, (r: string) => string>> = {
  "reads the entry to its left": (r) =>
    one(
      r,
      `SELECT max(x.v) FROM p, LATERAL (SELECT v FROM e WHERE e.k = p.k) x WHERE p.k = ${r}.k`,
    ),
  "reads the row of the trigger": (r) =>
    one(
      r,
      `SELECT sum(x.v) FROM p, LATERAL (SELECT v FROM e WHERE e.k = ${r}.k AND e.id <= p.id) x WHERE true`,
    ),
  "LEFT JOIN LATERAL": (r) =>
    one(
      r,
      `SELECT count(*) FROM p LEFT JOIN LATERAL (SELECT v, "V" FROM e WHERE e.k = p.k) x ON true WHERE p.id >= ${r}.id AND x."V" IS NULL`,
    ),
  "a limit and a column list": (r) =>
    one(
      r,
      `SELECT sum(x.n * 100 + x.m) FROM p, LATERAL (SELECT "V", v FROM e WHERE e.k = p.k ORDER BY "V" LIMIT 1) x(n, m) WHERE p.id > ${r}.id`,
    ),
  "an aggregate": (r) =>
    one(
      r,
      `SELECT sum(x.n) FROM p, LATERAL (SELECT count(*) AS n FROM e WHERE e.k = p.k) x WHERE p.id <> ${r}.k`,
    ),
  "in SET of an UPDATE": (r) =>
    `UPDATE p SET a = (SELECT max(x.v) FROM src s, LATERAL (SELECT v FROM e WHERE e.k = s.k) x WHERE s.k = p.k) WHERE id >= ${r}.id`,
  "in EXISTS of an UPDATE": (r) =>
    `UPDATE p SET a = ${r}.id WHERE EXISTS (SELECT 1 FROM src s, LATERAL (SELECT v FROM e WHERE e.k = s.k) x WHERE x.v > 10 AND s.k = p.k)`,
  "in NOT EXISTS of a DELETE": (r) =>
    `DELETE FROM p WHERE id > ${r}.id AND NOT EXISTS (SELECT 1 FROM e, LATERAL (SELECT e.v AS w) x WHERE x.w > 10 AND e.k = p.k)`,
};

const WRITES = [
  ["INSERT", "NEW", "INSERT INTO src VALUES (4, 1), (5, 3)"],
  ["UPDATE", "NEW", "UPDATE src SET k = k + 1"],
  ["DELETE", "OLD", "DELETE FROM src WHERE id < 3"],
] as const;
const READS = [
  "SELECT id, x, y FROM log ORDER BY id NULLS FIRST, x NULLS FIRST, y NULLS FIRST",
  "SELECT id, a, k FROM p ORDER BY id",
];

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(() => pg.close());

it.each(Object.entries(BODIES))("%s", async (_, body) => {
  for (const [event, row, write] of WRITES) {
    const text = body(row);
    await pg.exec("DROP TABLE IF EXISTS p, e, src, log CASCADE");
    for (const sql of SETUP) await pg.exec(sql);
    await pg.exec(
      `CREATE OR REPLACE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${text}; RETURN ${row}; END $$;
       CREATE TRIGGER t AFTER ${event} ON src FOR EACH ROW EXECUTE FUNCTION f()`,
    );
    await pg.exec(write);
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      for (const sql of SETUP) await db.execute(sql);
      await db.execute(`CREATE TRIGGER t AFTER ${event} ON src BEGIN ${text}; END`);
      await db.execute(write);
      for (const read of READS)
        expect((await db.execute(read)).rows(), `${event}: ${text}`).toEqual(
          (await pg.query(read)).rows,
        );
    } finally {
      await db.close();
      await owner.close();
    }
  }
});
