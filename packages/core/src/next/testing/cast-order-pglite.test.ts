/**
 * Values cast between an enum, TEXT and JSON, sorted, grouped and compared as the type they were
 * cast to, against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's "Sorting Rows": rows are ordered by the value of the sort expression, so
 * `ORDER BY m::text` follows the text and `ORDER BY s::mood` the enum's declaration order
 * ("Enumerated Types": "the order in which the values were listed when the type was created").
 * A cast is applied to the rows a query reads: a label that is none, in a row that WHERE leaves
 * out, is no error, and in a row that is read it is 22P02.
 *
 * Generated: the labels and their declaration order; the cast; ORDER BY with and without LIMIT,
 * both directions, NULLS FIRST and LAST; window order, GROUP BY, DISTINCT ON, ordered aggregates,
 * MIN and MAX; one column as an enum and as text in the same query; comparisons, MIN, MAX and joins of `s::mood` where WHERE, FILTER or CASE leaves out
 * the rows whose text is no label, or does not; rows in memory, stored (where a column of few values is read through a dictionary)
 * and reopened.
 *
 * Limits: byte-ordered text only (no ICU collation); no MIN or MAX over a window, which enums do not
 * support; one owner over an in-memory store.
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
    await both("CREATE TABLE t(id INTEGER PRIMARY KEY, m mood, s TEXT, j JSON, w VARCHAR(12))");
    const value = (from: readonly string[]) => (chance(0.15) ? "NULL" : `'${pick(from)}'`);
    const rows = Array.from(
      { length: 200 + int(200) },
      (_, id) =>
        `(${String(id)}, ${value(labels)}, ${id === 0 || chance(0.05) ? "'no label'" : value(labels)}, ${value(JSONS)}, ${value(labels)})`,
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
      switch (int(11)) {
        case 8:
          reach.reach("one column as two types");
          return `SELECT id, m::text AS a, w::text AS b ${from} ORDER BY ${pick(["m::text, w::text", "w::text DESC, m", "m, m::text, w"])}, id${limit()}`;
        case 9:
          reach.reach("one column as two types");
          return `SELECT id % 3 AS g, min(m)::text AS a, min(m::text) AS b, max(m)::text AS c, max(m::text) AS d, min(w::text) AS e, max(w::text) AS f ${from} GROUP BY id % 3 ORDER BY g`;
        case 10:
          reach.reach("one column as two types");
          return `SELECT a.id, b.id AS other FROM t a JOIN t b ON ${pick(["a.m::text = b.w::text AND a.m >= b.m", "a.w::text = b.m::text", "a.w::text = b.w"])} AND b.id < 5 WHERE a.w::text ${pick(["IN", "NOT IN"])} (SELECT m::text FROM t WHERE m IS NOT NULL AND id < 3) ORDER BY a.id, b.id`;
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
    const label = () => `'${pick(labels)}'`;
    /** Reads `s::mood` in rows that `keep` lets through. */
    const labelled = (): string => {
      const keep = "s <> 'no label'",
        op = pick(["<", "<=", ">", ">=", "=", "<>"]),
        end = pick(["min", "max"]);
      const test = pick([
        `s::mood ${op} ${label()}`,
        `${label()} ${op} s::mood`,
        `s::mood ${op} m`,
        `s::mood BETWEEN ${label()} AND ${label()}`,
        `s::mood IN (${label()}, ${label()})`,
        `GREATEST(s::mood, m) ${op} ${label()}`,
      ]);
      switch (int(9)) {
        case 0:
          reach.reach("unlabelled text beside a comparison");
          return `SELECT count(*)::int AS c FROM t WHERE ${keep} AND ${test}`;
        case 1:
          reach.reach("unlabelled text beside a comparison");
          return `SELECT id, CASE WHEN ${keep} THEN ${test} END AS p FROM t ORDER BY id`;
        case 2:
          reach.reach("unlabelled text beside MIN and MAX");
          return `SELECT ${end}(s::mood)::text AS v FROM t WHERE ${keep}`;
        case 3:
          reach.reach("unlabelled text beside MIN and MAX");
          return `SELECT id % 7 AS g, ${end}(s::mood)::text AS v, count(DISTINCT s::mood)::int AS c FROM t WHERE ${keep} GROUP BY id % 7 ORDER BY g`;
        case 4:
          reach.reach("unlabelled text beside MIN and MAX");
          return `SELECT m::text AS g, ${end}(s::mood) FILTER (WHERE ${keep})::text AS v FROM t GROUP BY m ORDER BY m`;
        case 5:
          reach.reach("unlabelled text beside a comparison");
          return `SELECT id, rank() OVER (PARTITION BY id % 5 ORDER BY s::mood)::int AS r, lag(s::mood) OVER (ORDER BY id) ${op} s::mood AS p FROM t WHERE ${keep} ORDER BY id`;
        case 6:
          reach.reach("unlabelled text beside a join");
          return `SELECT a.id, b.id AS other FROM t a JOIN t b ON a.s::mood = b.m AND b.id < 5 WHERE a.${keep} ORDER BY a.id, b.id`;
        case 7:
          return `SELECT count(*)::int AS c FROM t WHERE ${pick(["", "id >= 0 AND "])}${test}`;
        default:
          return `SELECT ${end}(s::mood)::text AS v FROM t${pick(["", " GROUP BY id % 3"])}`;
      }
    };
    const outcome = async (run: () => Promise<unknown>): Promise<unknown> => {
      try {
        return await run();
      } catch (error) {
        const { sqlState, code } = error as { sqlState?: string; code?: string };
        if ((sqlState ?? code) !== "22P02") throw error;
        return "22P02";
      }
    };
    const check = async () => {
      for (let round = 0; round < 40; round++) {
        const sql = labelled();
        const expected = await outcome(async () => (await pg.query(sql)).rows);
        const got = await outcome(async () => (await db.query(sql)).rows()).catch(
          (error: unknown) => {
            throw new Error(`${String(error)}\n${sql}`, { cause: error });
          },
        );
        expect(got, sql).toEqual(expected);
        if (expected === "22P02") reach.reach("a row that is read is no label");
      }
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
