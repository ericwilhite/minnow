/**
 * Values cast between an enum, TEXT and JSON, sorted and grouped as the type they were cast to,
 * against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's "Sorting Rows": rows are ordered by the value of the sort expression, so
 * `ORDER BY m::text` follows the text and `ORDER BY s::mood` the enum's declaration order
 * ("Enumerated Types": "the order in which the values were listed when the type was created").
 * A cast is applied to the rows a query reads: a label that is none, in a row that WHERE leaves
 * out, is no error (22P02).
 *
 * Generated: the labels and their declaration order; the cast; ORDER BY with and without LIMIT,
 * both directions, NULLS FIRST and LAST; window order, GROUP BY, DISTINCT ON, ordered aggregates,
 * MIN and MAX; rows in memory, stored (where a column of few values is read through a dictionary)
 * and reopened.
 *
 * Limits: byte-ordered text only (no ICU collation); one owner over an in-memory store.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { CAST_ORDER_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-cast-order", CAST_ORDER_REACH);

const LABELS = ["sad", "ok", "happy", "Ok", "o", "okay", "été", "a b", "zz", "0"] as const;
const JSONS = ['{"b":1}', '{"a":2}', "[1,2]", "7", '"x"', "null", "[]"] as const;

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, heavyTestTimeout(60_000));
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

for (const seed of seedsFor("next-cast-order", [1, 2, 3, 4]))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n),
      chance = (p: number) => random() < p,
      pick = <T>(list: readonly T[]): T => list[int(list.length)] as T;
    const spare: string[] = [...LABELS];
    const labels = Array.from(
      { length: 3 + int(5) },
      () => spare.splice(int(spare.length), 1)[0] ?? "",
    );
    const backend = new MemoryBackend();
    let db = await MinnowDatabase.open({ backend });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
    const both = async (sql: string) => {
      await pg.exec(sql);
      await db.execute(sql);
    };
    await both(`CREATE TYPE mood AS ENUM (${labels.map((label) => `'${label}'`).join(", ")})`);
    await both("CREATE TABLE t(id INTEGER PRIMARY KEY, m mood, s TEXT, j JSON)");
    const value = (from: readonly string[]) => (chance(0.15) ? "NULL" : `'${pick(from)}'`);
    const rows = Array.from(
      { length: 200 + int(200) },
      (_, id) =>
        `(${String(id)}, ${value(labels)}, ${id === 0 || chance(0.05) ? "'no label'" : value(labels)}, ${value(JSONS)})`,
    );
    await both(`INSERT INTO t VALUES ${rows.join(", ")}`);

    const query = (): string => {
      const cast = pick(["m::text", "s::mood", "j::text", "m::text"] as const);
      reach.reach(cast);
      const from = `FROM t WHERE ${cast === "s::mood" ? "(s IS NULL OR s <> 'no label')" : "true"}${chance(0.3) ? ` AND id % ${String(2 + int(3))} = 0` : ""}`;
      const order = `${cast}${pick(["", " DESC"])}${pick(["", " NULLS FIRST", " NULLS LAST"])}`;
      const limit = () => {
        if (chance(0.3)) return "";
        reach.reach("LIMIT");
        return ` LIMIT ${String(1 + int(40))}`;
      };
      switch (int(8)) {
        case 0:
          reach.reach("window");
          return `SELECT id, row_number() OVER (ORDER BY ${order}, id)::int AS r, dense_rank() OVER (ORDER BY ${order})::int AS d ${from} ORDER BY id`;
        case 1:
          reach.reach("GROUP BY");
          return `SELECT (${cast})::text AS v, count(*)::int AS c, sum(id)::int AS s ${from} GROUP BY ${cast} ORDER BY ${order}${limit()}`;
        case 2:
          reach.reach("DISTINCT ON");
          return `SELECT DISTINCT ON (${cast}) (${cast})::text AS v, id ${from} ORDER BY ${order}, id${limit()}`;
        case 3:
          reach.reach("ordered aggregate");
          return `SELECT id % 3 AS g, string_agg(id::text, ',' ORDER BY ${order}, id) AS a ${from} GROUP BY id % 3 ORDER BY g`;
        case 4:
          reach.reach("MIN and MAX");
          return `SELECT id % 3 AS g, min(m::text) AS lo, max(m::text) AS hi, min(j::text) AS jlo, max(j::text) AS jhi FROM t GROUP BY id % 3 ORDER BY g`;
        default:
          return `SELECT id, (${cast})::text AS v ${from} ORDER BY ${order}, id${limit()}`;
      }
    };
    const check = async () => {
      for (let round = 0; round < 40; round++) {
        const sql = query();
        const expected = (await pg.query<Record<string, unknown>>(sql)).rows;
        expect((await db.query(sql)).rows(), sql).toEqual(expected);
      }
    };
    await check();
    await db.compact();
    reach.reach("stored");
    await check();
    await db.close();
    db = await MinnowDatabase.open({ backend });
    await check();
    await db.close();
  });
