/**
 * INSERT … ON CONFLICT DO UPDATE of many rows, whose updates are computed together
 * (exec/modify-upsert.ts), against PostgreSQL.
 *
 * Law (PostgreSQL, INSERT, "ON CONFLICT Clause"): SET and WHERE see the existing row under the
 * table's name and the proposed one as `excluded`; rows that WHERE leaves alone are locked and not
 * counted; a row is affected at most once (21000). Rows are taken in the order proposed, so where
 * several fail, the statement's error is the first one's.
 *
 * Generated: 60 to 260 old rows in flushed groups, in memory or in both, some with NULLs and some
 * deleted; 2 to 200 proposals in random order, from VALUES or a SELECT, some of them new, some
 * repeated; SET lists over both rows of integers, NUMERIC, TEXT, dates and constants, with WHERE
 * or without; tables with a CHECK, a second UNIQUE index, a foreign key or a generated column. In
 * a third of the statements one or two rows fail, two of them in different ways too: a division by
 * zero, a CHECK, NOT NULL or a duplicate of the second key.
 *
 * Limits: one PGlite session, no concurrent writers. UNIQUE is checked when the statement ends and
 * in PostgreSQL at each row, so a statement with a duplicate of the second key has no other error.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, UPSERT_TOGETHER_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { TableWriterImpl } from "../write/transaction.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

const TABLES = 6;
const STATEMENTS = 8;

const reach = createReach("upsert together", UPSERT_TOGETHER_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
afterEach(() => {
  vi.restoreAllMocks();
});

const SETS = [
  "v = t.v + excluded.v",
  "v = excluded.v, pad = excluded.pad",
  "v = t.v + excluded.v, pad = excluded.pad || '/' || t.pad",
  "n = t.n * 1.5 + excluded.n, d = t.d",
  "n = excluded.n, pad = t.n::text || coalesce(excluded.pad, '-')",
  "d = greatest(t.d, excluded.d), g = coalesce(t.g, excluded.g, 0) + 1",
  "pad = CASE WHEN t.v > excluded.v THEN t.pad ELSE upper(excluded.pad) END",
  "g = NULL, v = t.id",
];
const WHERES = [
  "",
  " WHERE t.v % 2 = 0",
  " WHERE excluded.g > t.g",
  " WHERE t.pad <> excluded.pad",
];
const RULES = [
  "",
  ", CHECK (v <= 900)",
  ", UNIQUE (u)",
  ", UNIQUE (u), CHECK (v <= 900)",
  ", total NUMERIC GENERATED ALWAYS AS (n + v) STORED",
  ", FOREIGN KEY (g) REFERENCES parent (g)",
];
const MIXED = [
  "v = CASE excluded.v WHEN 999 THEN 5000 WHEN 998 THEN NULL ELSE t.v END",
  "v = CASE excluded.v WHEN 999 THEN NULL WHEN 998 THEN 5000 ELSE t.v END",
  "v = CASE excluded.v WHEN 999 THEN 1 / (excluded.v - 999) WHEN 998 THEN NULL ELSE t.v END",
];
/** SET lists that fail for the rows whose proposed `v` is 999, or in another way where it is 998. */
const DUPLICATE = "u = CASE WHEN excluded.v = 999 THEN 1 ELSE t.u END, pad = t.pad || excluded.pad";
const FAILING = [
  "v = 100 / (excluded.v - 999)",
  "v = CASE WHEN excluded.v = 999 THEN 5000 ELSE t.v END",
  "v = CASE WHEN excluded.v = 999 THEN NULL ELSE t.v + 1 END",
  ...MIXED,
  DUPLICATE,
];

it.each(seedsFor("next-upsert-together", [0xd201, 0xd202, 0xd203, 0xd204]))(
  "updates the rows PostgreSQL does, or ends with its error (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const int = (low: number, high: number) => low + Math.floor(random() * (high - low + 1));
    const pick = <T>(from: readonly T[]): T => from[int(0, from.length - 1)] as T;
    const maybe = (value: string, type: string) => (random() < 0.1 ? `NULL::${type}` : value);
    /** Rows of each read of old rows, in the statement that runs. */
    let reads: number[] = [];
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { read } = TableWriterImpl.prototype;
    vi.spyOn(TableWriterImpl.prototype, "read").mockImplementation(function (
      this: TableWriterImpl,
      locators,
    ) {
      reads.push(locators.length);
      return read.call(this, locators);
    });

    for (let table = 0; table < TABLES; table++) {
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: 32 << 20,
      });
      const both = async (sql: string) => {
        await db.execute(sql);
        await pg.exec(sql);
      };
      const row = (id: number, v: number, u: number) =>
        `(${[
          id,
          v,
          maybe(String(int(1, 9)), "INT"),
          u,
          maybe(`${String(int(-50, 50))}.${String(int(10, 99))}`, "NUMERIC"),
          maybe(`DATE '2024-01-01' + ${String(int(0, 700))}`, "DATE"),
          maybe(`'p${String(int(0, 99))}'`, "TEXT"),
        ].join(", ")})`;
      const columns = "(id, v, g, u, n, d, pad)";
      try {
        await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
        await both("CREATE TABLE parent (g INT PRIMARY KEY)");
        await both("INSERT INTO parent SELECT i FROM generate_series(0, 40) s(i)");
        const rule = RULES[table % RULES.length] ?? "";
        const generated = rule.includes("GENERATED");
        await both(
          `CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, u INT, n NUMERIC(9, 2), d DATE, pad TEXT${rule})`,
        );
        const count = int(60, 260);
        const old = Array.from({ length: count }, (_, k) => row(k + 1, int(0, 400), k + 1));
        const place = pick(["flushed groups", "memory", "both"] as const);
        const cut = place === "both" ? count >>> 1 : count;
        await both(`INSERT INTO t ${columns} VALUES ${old.slice(0, cut).join(", ")}`);
        if (place !== "memory") await db.compact();
        if (cut < count) await both(`INSERT INTO t ${columns} VALUES ${old.slice(cut).join(", ")}`);
        await both(`DELETE FROM t WHERE id % 17 = 3`);

        for (let k = 0; k < STATEMENTS; k++) {
          reach.beginHistory();
          const size = pick([2, 5, 40, 200]);
          const fresh = pick([0, 0, 0.3]);
          const ids = new Set<number>();
          while (ids.size < Math.min(size, count))
            ids.add(random() < fresh ? int(1_000, 9_000) : int(1, count));
          const keys = [...ids];
          const failing = random() < 0.34;
          const second = rule.includes("UNIQUE") && k % 4 === 0;
          const set = failing ? (second ? DUPLICATE : pick(FAILING)) : pick(SETS);
          if (random() < 0.15 && set !== DUPLICATE) keys.push(pick(keys));
          const bad = new Map(
            failing ? [998, 999].map((mark) => [int(0, keys.length - 1), mark] as const) : [],
          );
          const base = 10_000 * (table * STATEMENTS + k + 1);
          const values = keys
            .map((id, at) => row(id, bad.get(at) ?? int(0, 400), base + at))
            .join(", ");
          const source =
            random() < 0.5
              ? `${columns} VALUES ${values}`
              : `${columns} SELECT * FROM (VALUES ${values}) s${columns}`;
          const sql = `INSERT INTO t ${source} ON CONFLICT (id) DO UPDATE SET ${set}${pick(WHERES)}`;
          reads = [];
          const actual = await db.execute(sql).then(
            ({ affectedRows }) => ({ affectedRows }),
            (error: unknown) => ({ error: (error as { sqlState?: string }).sqlState ?? error }),
          );
          const expected = await pg.query(sql).then(
            ({ affectedRows }) => ({ affectedRows }),
            (error: unknown) => ({ error: (error as { code?: string }).code }),
          );
          expect(actual, sql).toEqual(expected);
          if (reads.some((rows) => rows > 1)) reach.reach(`computed together, rows in ${place}`);
          if (reads.length > 1) reach.reach("cut into halves");
          if ("error" in expected)
            reach.reach(
              `ends with ${expected.error as "21000" | "22012" | "23502" | "23505" | "23514"}`,
            );
          if ("error" in expected && MIXED.includes(set) && bad.size === 2)
            reach.reach("two rows that fail in different ways");
          const all = `SELECT id, v, g, u, n::text, d::text, pad${generated ? ", total::text" : ""} FROM t ORDER BY id`;
          expect((await db.query(all)).tuples(), sql).toEqual(
            (await pg.query<unknown[]>(all, [], { rowMode: "array" })).rows,
          );
        }
      } finally {
        await db.close();
      }
    }
  },
);
