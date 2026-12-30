/**
 * NULLIF(a, b) computes `a` once for each row, as PostgreSQL does (execExprInterp.c, EEOP_NULLIF:
 * the arguments are evaluated once, compared, and the first one is the result).
 *
 * Without it a volatile `a` was compared with one value and returned another, and a slow `a` that
 * let other work run in between (expansion-choice.test.ts) never came to an end.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

let pg: PGlite;
let db: MinnowDatabase;
beforeAll(async () => {
  pg = await PGlite.create();
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of [
    "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER)",
    "INSERT INTO t SELECT g, g % 3 FROM generate_series(1, 5000) AS s(g)",
  ]) {
    await pg.exec(sql);
    await db.execute(sql);
  }
}, 60_000);
afterAll(async () => {
  await db.close();
  await pg.close();
});

const both = async (sql: string) => {
  const mine = (await db.query(sql)).rows();
  const { rows } = await pg.query(sql);
  expect(mine, sql).toEqual(rows);
  return rows;
};

it("never returns the value it compared as equal", async () => {
  await both(
    "SELECT count(*) FILTER (WHERE v = 0)::int AS zeros, bool_or(v IS NULL) AS nulls, count(*)::int AS n FROM (SELECT nullif(floor(random() * 3)::int, 0) AS v FROM t) AS q",
  );
  await both(
    "SELECT count(*) FILTER (WHERE v = 'a0')::int AS zeros, bool_or(v IS NULL) AS nulls FROM (SELECT nullif('a' || floor(random() * 3)::int::text, 'a0') AS v FROM t WHERE k <> 1) AS q",
  );
});

it("takes one value of a sequence for each row", async () => {
  for (const sql of ["CREATE SEQUENCE s", "CREATE TABLE u(id INTEGER PRIMARY KEY, v BIGINT)"]) {
    await pg.exec(sql);
    await db.execute(sql);
  }
  const insert =
    "INSERT INTO u SELECT id, nullif(nextval('s'), 4) FROM (SELECT id FROM t WHERE id <= 9 ORDER BY id) AS q";
  await pg.exec(insert);
  await db.execute(insert);
  const sql = "SELECT id, v::int AS v FROM u ORDER BY id";
  expect((await db.query(sql)).rows()).toEqual((await pg.query(sql)).rows);
  await pg.exec("INSERT INTO u VALUES (100, nextval('s'))");
  await db.execute("INSERT INTO u VALUES (100, nextval('s'))");
  expect((await db.query(sql)).rows()).toEqual((await pg.query(sql)).rows);
});
