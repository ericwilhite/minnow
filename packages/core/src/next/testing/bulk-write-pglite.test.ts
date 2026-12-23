/**
 * Bulk writes against PostgreSQL (PGlite): UPDATE, DELETE and MERGE of many rows, on tables whose
 * triggers, foreign keys, CHECKs, unique and ordered indexes, live queries and older readers
 * decide which path writes them (a table cleared at once, whole steps of tombstones, MERGE clauses
 * written together, rows of an index range read in physical order, or a row at a time).
 *
 * Law: PostgreSQL's rows, row counts and SQLSTATEs. A live query shows what the query returns, an
 * older reader keeps the rows of its snapshot (repeatable read), and a reopened database has every
 * committed row. Generated: the schema's parts, row counts either side of the sizes the paths
 * switch at, wide and narrow rows, and eight statements a history, some in transactions and
 * savepoints that roll back.
 *
 * Limits: a crash before the commit is durable is write/truncate-*.test.ts's and
 * write-differential.test.ts's; memory refusals are write/*'s.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { BULK_WRITE_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type * as Batches from "../exec/index-batch-fetch.js";
import { CLEAR_TABLE_ROWS, clearTableTuning } from "../exec/modify-truncate.js";
import type * as Truncate from "../exec/modify-truncate.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { KeyDelta } from "../write/key-hash.js";

vi.setConfig({ testTimeout: 180_000 });

/** Which bulk paths the last statement took. */
const took = vi.hoisted(() => ({ clear: 0, fetched: 0, tombstones: 0, puts: 0 }));
vi.mock("../exec/modify-truncate.js", async (original) => {
  const real = await original<typeof Truncate>();
  return {
    ...real,
    clearTable: async (...args: Parameters<typeof real.clearTable>) => {
      const cleared = await real.clearTable(...args);
      if (cleared !== null) took.clear++;
      return cleared;
    },
  };
});
vi.mock("../exec/index-batch-fetch.js", async (original) => {
  const real = await original<typeof Batches>();
  return {
    ...real,
    fetchLocatorBatch: async (batch: Batches.LocatorBatch) => {
      const rows = await real.fetchLocatorBatch(batch);
      took.fetched += rows;
      return rows;
    },
  };
});

const reach = createReach("bulk writes", BULK_WRITE_REACH);
afterAll(() => {
  reach.assertReached();
});

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(() => pg.close());

// eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
const addBatch = KeyDelta.prototype.addBatch;
beforeEach(() => {
  vi.spyOn(KeyDelta.prototype, "addBatch").mockImplementation(function (
    this: KeyDelta,
    ...args: Parameters<typeof addBatch>
  ) {
    const [, , count, , , , tombstone] = args;
    if (count > 1) took[tombstone ? "tombstones" : "puts"] += count;
    addBatch.apply(this, args);
  });
});
afterEach(() => {
  vi.restoreAllMocks();
  clearTableTuning.rows = CLEAR_TABLE_ROWS;
});

interface Runner {
  execute(sql: string): Promise<unknown>;
  query(sql: string): Promise<{ tuples(): unknown[][] }>;
}

const outcome = (work: Promise<unknown>): Promise<string | null> =>
  work.then(
    () => null,
    (error: unknown) => {
      const { sqlState, code } = error as { sqlState?: string; code?: string };
      return sqlState ?? code ?? String(error);
    },
  );

for (const seed of seedsFor("next-bulk-write", [0xb01c, 0xb01d, 0xb01e, 0xb01f]))
  it(`writes many rows as PostgreSQL does (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    for (let history = 0; history < 7; history++) {
      reach.beginHistory();
      const label = `seed ${String(seed)} history ${String(history)}`;
      const backend = new MemoryBackend();
      let db = await MinnowDatabase.open({ backend });
      // Every history of a seed has one cause more to stay off the shortest path, or none.
      const part = (history + seed) % 7;
      const trigger = part === 1;
      const child = part === 2 || part === 3;
      const live = part === 4;
      const older = part === 5;
      const checked = part === 6;
      const wide = chance(0.4);
      // (A trigger's body runs a row at a time, so its table is small, and small enough counts.)
      const sizes = trigger
        ? [100 + pick(100), 200 + pick(100), 300 + pick(200)]
        : [300 + pick(500), 2100 + pick(3000), CLEAR_TABLE_ROWS + pick(3000)];
      clearTableTuning.rows = trigger ? 50 : CLEAR_TABLE_ROWS;
      // Those with a cause to visit the rows of a DELETE of all first run it on a table that is
      // large enough to be cleared at once.
      const rows = sizes[part <= 4 ? 2 : pick(3)] ?? 0;
      const ran: string[] = [];
      const both = async (sql: string, pgSql = sql): Promise<void> => {
        ran.push(sql);
        await db.execute(sql);
        await pg.exec(pgSql);
      };
      const tables = ["t", "seen", "c"] as const;
      // (A history that failed in a transaction left it open: the next one starts outside it.)
      await pg.exec("ROLLBACK");
      await pg.exec("DROP TABLE IF EXISTS c, seen, t CASCADE; DROP FUNCTION IF EXISTS f_tr()");
      await both(
        `CREATE TABLE t (id INT PRIMARY KEY, k INT, u INT UNIQUE, v INT${
          checked ? " CHECK (v < 1000000)" : ""
        }, note TEXT)`,
      );
      await both("CREATE INDEX t_k ON t (k)");
      if (chance(0.5)) await both("CREATE INDEX t_note ON t (note, k)");
      await both("CREATE TABLE seen (id INT, v INT)");
      await both(
        `CREATE TABLE c (id INT PRIMARY KEY, t_id INT${
          child ? ` REFERENCES t (id) ON DELETE ${part === 2 ? "CASCADE" : "SET NULL"}` : ""
        })`,
      );
      const note = wide ? "repeat(md5((g % 97)::text), 1 + g % 12)" : "md5(g::text)";
      // Ids in insertion order or scattered, so index order is not always row order.
      const id = chance(0.5) ? "g" : `(g * 7919) % ${String(rows)}`;
      const distinct = id === "g" || rows % 7919 !== 0;
      if (wide) reach.reach("wide rows");
      await both(
        `INSERT INTO t SELECT ${distinct ? id : "g"}, (g * 31) % 500, CASE WHEN g % 11 = 0 THEN NULL ELSE g END, g % 1000, CASE WHEN g % 13 = 0 THEN NULL ELSE ${note} END FROM generate_series(1, ${String(rows)}) s(g)`,
      );
      if (child)
        await both(
          `INSERT INTO c SELECT row_number() OVER (ORDER BY id), id FROM t WHERE k < ${String(20 + pick(100))}`,
        );
      if (trigger) {
        const body = "INSERT INTO seen VALUES (OLD.id, OLD.v)";
        await both(
          `CREATE TRIGGER tr AFTER DELETE ON t BEGIN ${body}; END`,
          `CREATE FUNCTION f_tr() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$; CREATE TRIGGER tr AFTER DELETE ON t FOR EACH ROW EXECUTE FUNCTION f_tr()`,
        );
      }
      const same = async (sql: string, on: Runner, why: string): Promise<void> => {
        const native = (await on.query(sql)).tuples();
        const { rows: expected } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
        // The first row that differs, not a listing of thousands.
        const text = expected.map((row) => JSON.stringify(row));
        const at = text.findIndex((row, k) => row !== JSON.stringify(native[k]));
        const differs = at >= 0 || native.length !== text.length;
        expect(
          differs ? { rows: native.length, at, row: JSON.stringify(native[at]) } : null,
          `${label}: ${why}: ${sql}\n${String(text.length)} rows, ${text[at] ?? ""}\nafter\n${ran.join("\n")}`,
        ).toBeNull();
      };
      const compare = async (on: Runner, why: string): Promise<void> => {
        for (const table of tables)
          await same(`SELECT * FROM ${table} ORDER BY id${table === "seen" ? ", v" : ""}`, on, why);
        // Through each index: a stale or missing entry shows here.
        await same(`SELECT id FROM t WHERE k = ${String(pick(500))} ORDER BY id`, on, why);
        await same(`SELECT id, u FROM t WHERE u = ${String(1 + pick(rows))}`, on, why);
        await same("SELECT count(*)::int, sum(v)::int FROM t WHERE k BETWEEN 10 AND 60", on, why);
      };
      const watching = "SELECT id, v FROM t WHERE k < 40 ORDER BY id";
      const store = live ? db.liveQuery(watching) : null;
      const stop = store?.subscribe(() => undefined);
      const settled = async (why: string): Promise<void> => {
        if (store === null) return;
        const { rows: expected } = await pg.query(watching);
        await vi.waitFor(
          () => {
            expect(store.getSnapshot().rows, `${label}: live after ${why}`).toEqual(expected);
          },
          { timeout: 30_000, interval: 5 },
        );
      };
      const statement = (): { sql: string; kind: "all" | "update" | "merge" | "delete" } => {
        const low = pick(450);
        const range = `k BETWEEN ${String(low)} AND ${String(low + 10 + pick(200))}`;
        switch (pick(9)) {
          case 0:
            return { kind: "all", sql: "DELETE FROM t" };
          case 1:
            return { kind: "delete", sql: "DELETE FROM t WHERE id % 2 = 0" };
          case 2:
            return { kind: "delete", sql: `DELETE FROM t WHERE ${range}` };
          case 3:
            return { kind: "update", sql: `UPDATE t SET note = 'n' || id WHERE ${range}` };
          case 4:
            return {
              kind: "update",
              sql: `UPDATE t SET v = v + ${checked && chance(0.6) ? "1000000" : "1"}`,
            };
          case 5:
            return {
              kind: "update",
              sql: `UPDATE t SET u = ${chance(0.5) ? "u + 100000" : "7"}, k = k + 1 WHERE ${range}`,
            };
          case 6:
            return {
              kind: "update",
              sql: `UPDATE t SET v = v + 1 WHERE id IN (SELECT id FROM t WHERE ${range})`,
            };
          default: {
            const from = pick(rows);
            return {
              kind: "merge",
              sql: `MERGE INTO t USING (SELECT g AS id, g * 2 AS v FROM generate_series(${String(from)}, ${String(from + 100 + pick(900))}) s(g)) s ON t.id = s.id WHEN MATCHED AND s.id % 5 = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v, k = t.k + 1 WHEN NOT MATCHED THEN INSERT (id, k, v, note) VALUES (s.id, s.id % 500, s.v, 'merged')`,
            };
          }
        }
      };
      /** Runs one statement on both, compares its outcome and count, and notes its path. */
      const step = async (
        on: Runner,
        force?: string,
        forcedKind: "all" | "update" = "all",
      ): Promise<string | null> => {
        let { sql, kind } = statement();
        if (force !== undefined) [sql, kind] = [force, forcedKind];
        // (RETURNING beside a trigger is refused, 0A000.)
        if (force === undefined && kind !== "merge" && !trigger && chance(0.2))
          sql += " RETURNING id";
        const returning = sql.endsWith(" RETURNING id");
        ran.push(sql);
        Object.assign(took, { clear: 0, fetched: 0, tombstones: 0, puts: 0 });
        let native: unknown = null;
        const state = await outcome(
          on.execute(sql).then((result) => {
            native = result;
          }),
        );
        let expected: { affectedRows?: number; rows: unknown[] } | null = null;
        const wanted = await outcome(
          pg.query(sql).then((result) => {
            expected = result;
          }),
        );
        expect(state, `${label}: ${sql}`).toBe(wanted);
        if (took.clear > 0) reach.reach("table cleared at once");
        if (took.fetched > 0) reach.reach("rows of an index read together");
        if (took.tombstones > 0) reach.reach("tombstones added together");
        if (kind === "merge" && took.puts > 0) reach.reach("MERGE clauses written together");
        if (state !== null) {
          if (state === "23514") reach.reach("bulk UPDATE refused by a CHECK");
          if (state === "23505") reach.reach("bulk UPDATE refused by a unique key");
          return state;
        }
        const { affectedRows } = native as { affectedRows: number };
        const counted = expected as { affectedRows?: number; rows: unknown[] } | null;
        expect(affectedRows, `${label}: ${sql}`).toBe(
          returning ? counted?.rows.length : counted?.affectedRows,
        );
        // Nothing but its own cause has a DELETE of so many rows, alone in its transaction, visit them.
        if (kind === "all" && affectedRows >= clearTableTuning.rows && on === db) {
          if (returning) reach.reach("whole-table DELETE with RETURNING");
          if (trigger) reach.reach("whole-table DELETE with a trigger");
          if (child) reach.reach("whole-table DELETE with a child table");
          if (live) reach.reach("whole-table DELETE beside a live query");
        }
        if (took.clear > 0)
          expect([trigger, child, live, returning, on === db]).toEqual([
            false,
            false,
            false,
            false,
            true,
          ]);
        if (kind === "update" && live) reach.reach("bulk UPDATE beside a live query");
        return null;
      };

      await compare(db, "loaded");
      await settled("the load");
      const refill = async (): Promise<void> => {
        await both(
          `INSERT INTO t SELECT g, g % 500, g, g % 1000, 'again' FROM generate_series(1, ${String(sizes[pick(3)])}) s(g)`,
        );
      };
      if (part === 0) {
        await step(db, "DELETE FROM t RETURNING id");
        await both(
          `INSERT INTO t SELECT g, g % 500, g, 1, ${note} FROM generate_series(1, ${String(rows)}) s(g)`,
        );
      }
      if (part <= 4) {
        await step(db, chance(0.5) ? "DELETE FROM t" : "DELETE FROM t WHERE true");
        await compare(db, "emptied");
        await settled("a DELETE of every row");
        await refill();
      }
      if (checked) await step(db, "UPDATE t SET v = v + 1000000", "update");
      for (let k = 0; k < 7; k++) {
        const why = `step ${String(k)}`;
        if (older && k === 2) {
          // A reader opened first keeps its rows while the table is emptied under it.
          await db.transaction(
            async (reader) => {
              const read = "SELECT count(*)::int, sum(id)::int, max(note) FROM t";
              const before = (await reader.query(read)).tuples();
              await step(db, "DELETE FROM t");
              reach.reach("whole-table DELETE beside an older reader");
              expect((await reader.query(read)).tuples(), `${label}: older reader`).toEqual(before);
            },
            { readOnly: true },
          );
          await refill();
        } else if (chance(0.35)) {
          const back = chance(0.5);
          class Undone extends Error {}
          await pg.exec("BEGIN");
          ran.push(`BEGIN, to ${back ? "roll back" : "commit"}`);
          await db
            .transaction(async (tx) => {
              const on = tx as unknown as Runner;
              if (chance(0.5)) {
                await tx.execute("SAVEPOINT s");
                await pg.exec("SAVEPOINT s");
                await step(on, chance(0.4) ? "DELETE FROM t" : undefined);
                await tx.execute("ROLLBACK TO SAVEPOINT s");
                ran.push("ROLLBACK TO SAVEPOINT s");
                await pg.exec("ROLLBACK TO SAVEPOINT s");
                reach.reach("savepoint rolled back");
                await compare(on, `${why} after its savepoint`);
              }
              const whole = chance(0.4);
              await tx.execute("SAVEPOINT s2");
              await pg.exec("SAVEPOINT s2");
              const failed = await step(on, whole ? "DELETE FROM t" : undefined);
              if (failed !== null) {
                await tx.execute("ROLLBACK TO SAVEPOINT s2");
                ran.push("ROLLBACK TO SAVEPOINT s2");
                await pg.exec("ROLLBACK TO SAVEPOINT s2");
              } else if (whole) {
                reach.reach("whole-table DELETE in a transaction");
                const again =
                  "INSERT INTO t SELECT g, g % 500, g, g % 1000, 'tx' FROM generate_series(1, 700) s(g)";
                ran.push(again);
                await tx.execute(again);
                await pg.query(again);
              }
              await compare(on, `${why} in its transaction`);
              if (back) throw new Undone();
            })
            .catch((error: unknown) => {
              if (!(error instanceof Undone)) throw error;
              reach.reach("transaction rolled back");
            });
          await pg.exec(back ? "ROLLBACK" : "COMMIT");
        } else await step(db);
        await compare(db, why);
        await settled(why);
      }
      expect((await db.checkIntegrity()).ok, label).toBe(true);
      stop?.();
      await store?.close();
      if (chance(0.5) || part === 0) {
        await db.close();
        db = await MinnowDatabase.open({ backend });
        reach.reach("reopened");
        await compare(db, "reopened");
        await step(db);
        await compare(db, "written after a reopen");
      }
      await db.close();
    }
  });
