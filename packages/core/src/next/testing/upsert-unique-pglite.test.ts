/**
 * Unique values that INSERT … ON CONFLICT DO UPDATE hands from row to row, against PostgreSQL
 * (PGlite).
 *
 * Law: UNIQUE is checked when the statement ends (docs, sql/feature-matrix.mdx). So the answer is the
 * one that PostgreSQL gives where the unique columns are DEFERRABLE INITIALLY DEFERRED: the same rows,
 * or 23505 where two rows end on one value. DO UPDATE cannot set its conflict target or the primary
 * key (0A000), so which row it updates does not depend on the values handed on: the same rows in
 * another order end the same.
 *
 * Generated: a table with a primary key and two unique columns, some NULL; upserts of one to six rows
 * by the key or by a unique column, whose values come mostly from rows of the table; each statement
 * in its order and in reverse.
 *
 * Limits: PostgreSQL has no ON CONFLICT on a deferred constraint, so the target is checked at each
 * row there. No statement names one row twice (21000).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, UPSERT_UNIQUE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const reach = createReach("upsert, unique values", UPSERT_UNIQUE_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

const COLUMNS = ["id", "u", "w"] as const;
type Column = (typeof COLUMNS)[number];
type Row = Readonly<Record<Column, number | null>>;
const sure = (row: Row | undefined): Row => {
  if (row === undefined) throw new Error("No such row");
  return row;
};
const list = (rows: readonly Row[]): string =>
  rows.map((row) => `(${COLUMNS.map((column) => row[column] ?? "NULL").join(", ")})`).join(", ");

for (const seed of seedsFor("next-upsert-unique-pglite", [0x5e21, 0x5e22, 0x5e23]))
  it(`UNIQUE is checked when an upsert ends (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      for (let statement = 0; statement < 60; statement++) {
        reach.beginHistory();
        const rows = Array.from({ length: 2 + pick(5) }, (_, k): Row => ({
          id: k + 1,
          u: random() < 0.15 ? null : 10 + k,
          w: random() < 0.15 ? null : 20 + k,
        }));
        const target = random() < 0.7 ? "id" : "u";
        const set = COLUMNS.filter((column) => column !== "id" && column !== target);
        // A value of another row, or a new one.
        const value = (column: Column, fresh: number): number | null =>
          random() < 0.7 ? (rows[pick(rows.length)]?.[column] ?? null) : fresh;
        const named = new Set<number | null>();
        const given: Row[] = [];
        for (let k = 1 + pick(6); k > 0; k--) {
          // By a unique column the new row's key is spare: only the target finds a row.
          const row: Row = {
            id: target === "id" ? value("id", 100 + k) : 100 + k,
            u: value("u", 200 + k),
            w: value("w", 300 + k),
          };
          if (named.has(row[target])) continue;
          named.add(row[target]);
          given.push(row);
        }
        const [one, other] = rows;
        if (random() < 0.1)
          given.splice(
            0,
            given.length,
            { ...sure(one), w: sure(other).w },
            { ...sure(other), w: sure(one).w },
          );
        const sqlOf = (proposed: readonly Row[]): string =>
          `INSERT INTO t (${COLUMNS.join(", ")}) VALUES ${list(proposed)} ON CONFLICT (${target})
           DO UPDATE SET ${set.map((column) => `${column} = excluded.${column}`).join(", ")}`;
        /** The rows it leaves, or its SQLSTATE; `late` columns are checked at the end. */
        const inPostgres = async (sql: string, late: readonly Column[]): Promise<unknown> => {
          await pg.exec(
            `DROP TABLE IF EXISTS t;
             CREATE TABLE t (id INT PRIMARY KEY, ${(["u", "w"] as const)
               .map(
                 (column) =>
                   `${column} INT UNIQUE${late.includes(column) ? " DEFERRABLE INITIALLY DEFERRED" : ""}`,
               )
               .join(", ")});
             INSERT INTO t VALUES ${list(rows)}`,
          );
          try {
            await pg.exec(sql);
          } catch (error) {
            return (error as { code?: unknown }).code;
          }
          return (await pg.query("SELECT * FROM t ORDER BY id")).rows;
        };
        const inMinnow = async (sql: string): Promise<unknown> => {
          await db.execute("DROP TABLE IF EXISTS t");
          await db.execute("CREATE TABLE t (id INT PRIMARY KEY, u INT UNIQUE, w INT UNIQUE)");
          await db.execute(`INSERT INTO t VALUES ${list(rows)}`);
          try {
            await db.execute(sql);
          } catch (error) {
            return (error as { sqlState?: unknown }).sqlState;
          }
          return (await db.query("SELECT * FROM t ORDER BY id")).rows();
        };
        const sql = sqlOf(given);
        const about = `${list(rows)}: ${sql}`;
        const ours = await inMinnow(sql);
        expect(ours, about).toEqual(await inPostgres(sql, set));
        expect(await inMinnow(sqlOf([...given].reverse())), `reversed, ${about}`).toEqual(ours);

        reach.reach(
          target === "id"
            ? "the primary key is the conflict target"
            : "a unique column is the conflict target",
        );
        if (!Array.isArray(ours)) {
          expect(ours, about).toBe("23505");
          reach.reach("two rows end on one value");
          continue;
        }
        const now = await inPostgres(sql, []);
        if (now === "23505") reach.reach("PostgreSQL refuses it for the order of its rows");
        else expect(now, about).toEqual(ours);
        const of = (key: number | null, column: Column): number | null =>
          rows.find((row) => row[target] === key)?.[column] ?? null;
        for (const column of set)
          for (const row of given) {
            if (row[column] === null) continue;
            const from = rows.find((old) => old[column] === row[column]);
            if (from === undefined || from[target] === row[target]) continue;
            if (now !== "23505") reach.reach("PostgreSQL accepts it in this order");
            const isNew = rows.every((old) => old[target] !== row[target]);
            reach.reach(
              isNew ? "from an updated row to a new one" : "from an updated row to an updated one",
            );
            const back = given.find((other) => other[target] === from[target])?.[column] ?? null;
            if (!isNew && back !== null && back === of(row[target], column))
              reach.reach("two rows swap");
          }
      }
    } finally {
      await db.close();
    }
  });
