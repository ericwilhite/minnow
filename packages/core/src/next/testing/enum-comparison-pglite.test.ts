/**
 * Comparisons of enum values, against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's "Enumerated Types" page: "The ordering of the values in an enum type is the
 * order in which the values were listed when the type was created. All standard comparison
 * operators and related aggregate functions are supported for enums." "Each enumerated data type is
 * separate and cannot be compared with other enumerated types." An untyped literal or parameter
 * takes the enum's type, and one that is no label fails with 22P02.
 *
 * Generated: a type whose declaration order is not its labels' byte order; =, <>, <, <=, >, >=, BETWEEN, IN, ANY,
 * IS DISTINCT FROM, NULL operands; literals, casts, parameters and columns on either side; in
 * WHERE, a select list, CASE, NULLIF, GREATEST, a join, HAVING, a subquery, CHECK, UPDATE and
 * DELETE; with an index and without; rows in memory, stored, reopened and compacted.
 *
 * Limits: one owner over an in-memory store. ALTER TYPE ... ADD VALUE is not supported here, so a
 * type keeps the labels it was made with.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, ENUM_COMPARISON_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-enum-comparison", ENUM_COMPARISON_REACH);

/** Byte order, length and a shared prefix all disagree with any random declaration order. */
const LABELS = ["sad", "ok", "happy", "Ok", "o", "okay", "été", "a b", "it's", "zz", "0"] as const;

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, heavyTestTimeout(60_000));
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

interface Outcome {
  readonly rows?: ReadonlyArray<Record<string, unknown>>;
  readonly code?: string;
}
const outcome = async (
  run: () => Promise<ReadonlyArray<Record<string, unknown>>>,
): Promise<Outcome> => {
  try {
    return { rows: await run() };
  } catch (error) {
    const { sqlState, code } = error as { sqlState?: string; code?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    return { code: state };
  }
};

for (const seed of seedsFor("next-enum-comparison", [1, 2, 3, 4]))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n),
      chance = (p: number) => random() < p,
      pick = <T>(list: readonly T[]): T => list[int(list.length)] as T;
    const lit = (label: string) => `'${label.replaceAll("'", "''")}'`;

    const spare: string[] = [...LABELS];
    const labels = Array.from(
      { length: 3 + int(6) },
      () => spare.splice(int(spare.length), 1)[0] ?? "",
    );
    const backend = new MemoryBackend();
    let db = await MinnowDatabase.open({ backend });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
    const both = async (sql: string) => {
      await pg.exec(sql);
      await db.execute(sql);
    };
    const indexed = chance(0.5);
    await both(`CREATE TYPE mood AS ENUM (${labels.map(lit).join(", ")})`);
    await both("CREATE TYPE other AS ENUM ('ok', 'sad', 'happy')");
    await both(
      `CREATE TABLE t(id INTEGER PRIMARY KEY, m mood, n mood NOT NULL, s TEXT, x other, CHECK (m IS NULL OR m >= ${lit(labels[0] ?? "")}))`,
    );
    await both("CREATE TABLE u(id INTEGER PRIMARY KEY, m mood)");
    if (indexed) await both("CREATE INDEX t_m ON t(m)");

    let id = 0;
    const row = () =>
      `(${String(++id)}, ${chance(0.15) ? "NULL" : lit(pick(labels))}, ${lit(pick(labels))}, ${lit(pick(labels))}, 'ok')`;
    const insert = async (count: number) => {
      for (let left = count; left > 0; left -= 200)
        await both(
          `INSERT INTO t VALUES ${Array.from({ length: Math.min(200, left) }, row).join(", ")}`,
        );
    };

    /** One operand: its text, and what it stands for when it is a parameter. */
    const operand = (params: string[]): string => {
      const label = pick(labels);
      switch (int(8)) {
        case 0:
        case 1:
          return lit(label);
        case 2:
          return `${lit(label)}::mood`;
        case 3:
          params.push(label);
          reach.reach("parameter");
          return `$${String(params.length)}::mood`;
        case 4:
          params.push(label);
          reach.reach("parameter");
          return `$${String(params.length)}`;
        case 5:
          reach.reach("two columns");
          return "n";
        case 6:
          return "NULL";
        default:
          return `(CASE WHEN id % 2 = 0 THEN n ELSE ${lit(label)}::mood END)`;
      }
    };
    const predicate = (params: string[], depth = 0): string => {
      const column = pick(["m", "m", "n"]);
      switch (int(depth > 1 ? 7 : 10)) {
        case 0:
        case 1: {
          const op = pick(["=", "<>"]);
          reach.reach("equality");
          return chance(0.3)
            ? `${operand(params)} ${op} ${column}`
            : `${column} ${op} ${operand(params)}`;
        }
        case 2:
        case 3: {
          const op = pick(["<", "<=", ">", ">="]);
          reach.reach("order");
          return chance(0.3)
            ? `${operand(params)} ${op} ${column}`
            : `${column} ${op} ${operand(params)}`;
        }
        case 4:
          reach.reach("BETWEEN");
          return `${column} ${pick(["", "NOT "])}BETWEEN ${operand(params)} AND ${operand(params)}`;
        case 5: {
          reach.reach("IN");
          const list = Array.from({ length: 1 + int(4) }, () => lit(pick(labels)));
          return chance(0.3)
            ? `${column} = ANY(ARRAY[${list.join(", ")}]::mood[])`
            : `${column} ${pick(["", "NOT "])}IN (${list.join(", ")}${chance(0.2) ? ", NULL" : ""})`;
        }
        case 6:
          reach.reach("IS DISTINCT FROM");
          return `${column} IS ${pick(["", "NOT "])}DISTINCT FROM ${operand(params)}`;
        case 7:
          return `NOT (${predicate(params, depth + 1)})`;
        default:
          return `(${predicate(params, depth + 1)} ${pick(["AND", "OR"])} ${predicate(params, depth + 1)})`;
      }
    };
    const query = (params: string[]): string => {
      const where = () => predicate(params);
      switch (int(11)) {
        case 0:
          return `SELECT id, ${where()} AS p FROM t ORDER BY id`;
        case 1:
          reach.reach("CASE and NULLIF");
          return `SELECT id, CASE m WHEN ${lit(pick(labels))} THEN 1 WHEN ${lit(pick(labels))} THEN 2 ELSE 0 END AS a, NULLIF(m, n)::text AS b, NULLIF(n, ${lit(pick(labels))})::text AS c, GREATEST(m, n)::text AS d, LEAST(m, n)::text AS e FROM t ORDER BY id`;
        case 2:
          reach.reach("join");
          return `SELECT t.id, u.id AS other FROM t JOIN u ON t.${pick(["m", "n"])} ${pick(["=", "=", "<", ">="])} u.m WHERE ${where().replace(/\b(m|n|id)\b(?!')/gu, "t.$1")} ORDER BY t.id, u.id`;
        case 3:
          reach.reach("aggregates");
          return `SELECT n::text AS g, count(*)::int AS c, min(m)::text AS lo, max(m)::text AS hi, count(*) FILTER (WHERE m > n)::int AS f FROM t WHERE ${where()} GROUP BY n HAVING n ${pick(["=", "<>", "<", ">="])} ${lit(pick(labels))} OR min(m) < ${lit(pick(labels))} ORDER BY n`;
        case 4:
          reach.reach("subquery");
          return `SELECT id FROM t WHERE m ${pick(["IN", "NOT IN"])} (SELECT m FROM u WHERE m IS NOT NULL AND m ${pick(["<", ">", "="])} ${lit(pick(labels))}) ORDER BY id`;
        case 5:
          reach.reach("subquery");
          return `SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.m ${pick(["=", ">", "<="])} t.m) ORDER BY id`;
        case 6:
          return `SELECT id, m::text AS m FROM t WHERE ${where()} ORDER BY m DESC NULLS LAST, id LIMIT ${String(1 + int(30))}`;
        case 7:
          return `SELECT count(*)::int AS c FROM t WHERE ${where()}`;
        default:
          return `SELECT id, m::text AS m FROM t WHERE ${where()} ORDER BY id`;
      }
    };
    const refused = [
      () => `SELECT id FROM t WHERE m = 'no such label'`,
      () => `SELECT id FROM t WHERE m > 'no such label'`,
      () => `SELECT id FROM t WHERE m IN (${lit(labels[0] ?? "")}, 'no such label')`,
      () => `SELECT id FROM t WHERE m = s`,
      () => `SELECT id FROM t WHERE m < x`,
      () => `SELECT id FROM t WHERE m = 1`,
    ];
    const compare = async (sql: string, params: string[] = []) => {
      const expected = await outcome(
        async () => (await pg.query<Record<string, unknown>>(sql, params)).rows,
      );
      const got = await outcome(async () => (await db.query(sql, params)).rows());
      expect(got, `${sql} -- ${JSON.stringify(params)}`).toEqual(expected);
      return expected;
    };
    const check = async () => {
      for (let round = 0; round < 40; round++) {
        const params: string[] = [];
        const { rows } = await compare(query(params), params);
        if (rows !== undefined && rows.length > 0) reach.reach("rows found");
      }
      const { code } = await compare(pick(refused)());
      if (code === "22P02") reach.reach("no such label");
      if (code === "42883") reach.reach("another type");
    };

    await insert(300);
    await both(
      `INSERT INTO u VALUES ${labels.map((label, at) => `(${String(at)}, ${lit(label)})`).join(", ")}, (100, NULL)`,
    );
    await check();
    await db.close();
    db = await MinnowDatabase.open({ backend });
    if (indexed) reach.reach("indexed");
    await check();

    await insert(100);
    await check();
    for (let k = 0; k < 6; k++) {
      const where = predicate([]).replace(/\$\d+(::mood)?/gu, lit(pick(labels)));
      await both(
        chance(0.6)
          ? `UPDATE t SET m = ${pick(["n", lit(pick(labels)), "NULL"])} WHERE id % 3 = 0 AND ${where}`
          : `DELETE FROM t WHERE id % 5 = 0 AND ${where}`,
      );
    }
    reach.reach("UPDATE and DELETE");
    await check();
    await db.compact();
    await db.close();
    db = await MinnowDatabase.open({ backend });
    reach.reach("compacted and reopened");
    await check();
    expect((await db.checkIntegrity()).issues).toEqual([]);
    await db.close();
  });
