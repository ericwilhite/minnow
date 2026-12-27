/**
 * Many text columns beside JSON objects built from joined rows, against PostgreSQL (PGlite).
 *
 * Finished rows wait in a shared page where several fit. A page of enough text columns has no room
 * for even one row, and finding that out must end.
 */
import { PGlite, types } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const JOINS = 8;
const each = <T>(count: number, make: (at: number) => T): T[] =>
  Array.from({ length: count }, (_, at) => make(at));

it.each([66, 72, 200])("reads %i text columns beside eight JSON objects", async (texts) => {
  const pg = new PGlite();
  const core = new StorageCore();
  const run = async (sql: string) => {
    await pg.exec(sql);
    await core.execute(sql);
  };
  const query = `SELECT f.id, ${each(texts, (i) => `f.t${String(i)}`).join(", ")}, ${each(
    JOINS,
    (i) =>
      `CASE WHEN d${String(i)}.id IS NOT NULL THEN JSON_OBJECT('a' VALUE d${String(i)}.a, 'b' VALUE d${String(i)}.b, 'c' VALUE d${String(i)}.c) END AS j${String(i)}`,
  ).join(", ")}
    FROM f ${each(JOINS, (i) => `LEFT JOIN d${String(i)} ON d${String(i)}.id = f.k${String(i)}`).join(" ")}
    ORDER BY f.id`;
  const same = async (rows: number) => {
    const parsers = { [types.JSON]: (text: string) => text };
    const expected = (await pg.query<Record<string, unknown>>(query, [], { parsers })).rows;
    expect(expected).toHaveLength(rows);
    const result = await core.execute(query, [], undefined, new Governor(1 << 30));
    if (!("batches" in result)) throw new Error("Expected rows");
    expect(oracleRows(result)).toEqual(expected);
  };
  try {
    await pg.waitReady;
    await core.open();
    await run(
      `CREATE TABLE f (id INTEGER PRIMARY KEY, ${each(JOINS, (i) => `k${String(i)} INTEGER`).join(", ")}, ${each(texts, (i) => `t${String(i)} TEXT`).join(", ")})`,
    );
    for (let i = 0; i < JOINS; i++)
      await run(`CREATE TABLE d${String(i)} (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT)`);
    await same(0);
    for (let i = 0; i < JOINS; i++)
      await run(
        `INSERT INTO d${String(i)} VALUES (1, 'a', NULL, '${"c".repeat(i * 40)}'), (2, 'é', 'b', '')`,
      );
    await run(
      `INSERT INTO f SELECT n, ${each(JOINS, (i) => `(n + ${String(i)}) % 4`).join(", ")}, ${each(texts, (i) => (i % 5 === 0 ? "NULL" : `'t' || n`)).join(", ")} FROM generate_series(1, 40) AS s(n)`,
    );
    await same(40);
  } finally {
    await core.close();
    await pg.close();
  }
});
