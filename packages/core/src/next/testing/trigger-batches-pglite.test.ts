/**
 * Row triggers whose bodies run for many rows at a time (owner/trigger-batches.ts), against
 * PostgreSQL (PGlite, bodies translated to plpgsql) and against the same engine firing them row by
 * row.
 *
 * Law: PostgreSQL's rows, row order of an append-only table, row counts and SQLSTATEs. A FOR EACH
 * ROW trigger fires once per row, in row order, and each firing sees what the earlier ones wrote:
 * `trace` columns keep that order, counters and conditions depend on it, and the first row that
 * fails decides the error. A failed statement leaves nothing behind. PostgreSQL plans each body
 * without its values (`plan_cache_mode`): with them, it fails while it plans on an expression that
 * no row would ever need, and its documentation (4.2.14) calls such early evaluation an artefact of
 * planning.
 *
 * Generated: the triggers (timing, event, one to three bodies each, conditions), the foreign key's
 * action, the batch size, the rows, a generated column of a table they write, subqueries of a
 * statement (which read what the triggers write, before they do), statements in transactions and
 * savepoints that roll back.
 * Every history runs on three databases. Row by row is a second oracle: it must agree exactly,
 * also where PostgreSQL's physical order is its own.
 *
 * Limits: cancellation, memory refusals and work counts are trigger-batches-work.test.ts's; nested
 * triggers never run in batches and are native-trigger-*.test.ts's. A statement with a subquery that
 * breaks a body's foreign key and another rule may name the other rule (`late`).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, TRIGGER_BATCH_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { triggerBatchTuning, triggerBatchWork } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { BATCH_ROWS } from "../vector/vector.js";

vi.setConfig({ testTimeout: 240_000 });

const reach = createReach("trigger batches", TRIGGER_BATCH_REACH);
type State = Parameters<typeof reach.reach>[0];
afterAll(() => {
  reach.assertReached();
});

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  await pg.exec("SET plan_cache_mode = force_generic_plan");
}, 60_000);
afterAll(() => pg.close());
afterEach(() => {
  Object.assign(triggerBatchTuning, { enabled: true, rows: BATCH_ROWS });
});

interface Runner {
  execute(sql: string): Promise<{ readonly affectedRows?: number | null }>;
  query(sql: string): Promise<{ tuples(): unknown[][] }>;
  insert(
    table: string,
    rows: ReadonlyArray<Record<string, string | number | null>>,
  ): Promise<{ readonly affectedRows?: number | null }>;
}
/** The database under test, and the one that fires its triggers row by row. */
interface Pair {
  readonly batched: Runner;
  readonly single: Runner;
}

async function rowByRow<T>(work: () => Promise<T>): Promise<T> {
  triggerBatchTuning.enabled = false;
  try {
    return await work();
  } finally {
    triggerBatchTuning.enabled = true;
  }
}

type Outcome = { readonly state: string } | { readonly count: number };
const outcome = (work: Promise<{ readonly affectedRows?: number | null }>): Promise<Outcome> =>
  work.then(
    ({ affectedRows }) => ({ count: affectedRows ?? -1 }),
    (error: unknown) => {
      const { sqlState, code } = error as { sqlState?: string; code?: string };
      return { state: sqlState ?? code ?? String(error) };
    },
  );

const REFUSED: Readonly<Record<string, State>> = {
  "23514": "batch refused by a CHECK",
  "23502": "batch refused by NOT NULL",
  "23503": "batch refused by a foreign key",
  "22012": "batch refused by a division by zero",
};

const EVENTS = ["INSERT", "UPDATE", "DELETE"] as const;
type Event = (typeof EVENTS)[number];

/** Histories of every seed whose INSERT trigger has chosen bodies (numbers of `body`). */
const CHOSEN: Readonly<
  Record<
    number,
    {
      readonly bodies: readonly number[];
      readonly keys?: number;
      readonly limit?: number;
      readonly parents?: boolean;
    }
  >
> = {
  // A value the CHECK or NOT NULL refuses, which a later row of the batch replaces.
  3: { bodies: [6], keys: 1, limit: 57 },
  // A row updated, deleted, and looked for again.
  6: { bodies: [4, 11], keys: 1 },
  // A parent that is not there.
  9: { bodies: [3], parents: true },
  // A division by zero.
  12: { bodies: [10] },
};

interface Body {
  readonly sql: string;
  readonly states: readonly State[];
}

const literal = (value: string | number | null): string =>
  value === null ? "NULL" : typeof value === "string" ? `'${value}'` : String(value);

for (const seed of seedsFor("next-trigger-batches", [0x7b01, 0x7b02, 0x7b03, 0x7b04]))
  it(`fires triggers as PostgreSQL does (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 14; history++) {
      reach.beginHistory();
      const label = `seed ${String(seed)} history ${String(history)}`;
      triggerBatchTuning.rows = one([8, 32, BATCH_ROWS]);
      const backend = new MemoryBackend();
      let batched = await MinnowDatabase.open({ backend });
      const single = await MinnowDatabase.open({ backend: new MemoryBackend() });
      const ran: string[] = [];
      const outside = (): Pair => ({ batched, single });
      const all = async (on: Pair, sql: string, pgSql = sql): Promise<void> => {
        ran.push(sql);
        await on.batched.execute(sql);
        await rowByRow(() => on.single.execute(sql));
        await pg.exec(pgSql);
      };

      const chosen = CHOSEN[history];
      const keys = chosen?.keys ?? one([1, 4, 30]);
      const risky = chosen !== undefined || chance(0.5);
      const action = one(["CASCADE", "SET NULL"] as const);
      const parents = chosen?.parents ?? chance(0.4);
      const limit = chosen === undefined ? one([12, 60, 100_000]) : (chosen.limit ?? 100_000);
      await pg.exec("ROLLBACK");
      await pg.exec("DROP TABLE IF EXISTS src, top, strict, stats, names, audit CASCADE");
      await all(outside(), "CREATE TABLE top (id INT PRIMARY KEY, tag INT)");
      await all(
        outside(),
        `CREATE TABLE src (id INT PRIMARY KEY, k INT, v INT, note TEXT, amount NUMERIC(12,2), top_id INT REFERENCES top (id) ON DELETE ${action})`,
      );
      await all(outside(), "CREATE INDEX src_top ON src (top_id)");
      await all(
        outside(),
        `CREATE TABLE stats (id INT PRIMARY KEY, g INT, n INT NOT NULL CHECK (n < ${String(limit)}), total NUMERIC(14,2), trace TEXT)`,
      );
      await all(outside(), "CREATE INDEX stats_g ON stats (g)");
      // Some histories write a table with a generated column from every trigger.
      const derived = chosen === undefined && history % 4 === 1;
      await all(
        outside(),
        `CREATE TABLE names (code TEXT PRIMARY KEY, hits INT, trace TEXT${
          derived ? ", twice INT GENERATED ALWAYS AS (hits * 2) STORED" : ""
        })`,
      );
      await all(
        outside(),
        "CREATE TABLE audit (phase TEXT, id INT, v INT, note TEXT, amount NUMERIC(14,2), at TIMESTAMPTZ)",
      );
      await all(
        outside(),
        `CREATE TABLE strict (id INT${risky ? " NOT NULL" : ""}, v INT CHECK (v < 900), stat INT${
          parents ? " REFERENCES stats (id)" : ""
        })`,
      );
      await all(
        outside(),
        `INSERT INTO names (code, hits, trace) SELECT 'n' || g, 0, '' FROM generate_series(0, 5) s(g)`,
      );

      /** A body for one event, its columns read from OLD or NEW as the event has them. */
      const body = (event: Event, choice = pick(17)): Body => {
        const at = (column: string): string =>
          `${event === "INSERT" ? "NEW" : event === "DELETE" ? "OLD" : one(["OLD", "NEW"])}.${column}`;
        const trace = `trace = trace || CAST(${at("id")} AS TEXT) || ','`;
        const key = `WHERE id = ${at("k")}`;
        const insert: readonly State[] = ["INSERT body"];
        const update: readonly State[] = ["UPDATE body"];
        switch (choice) {
          case 0:
          case 1:
            return {
              sql: `INSERT INTO audit VALUES ('a', ${at("id")}, ${at("v")}, ${at("note")}, ${at("amount")} * 2, CURRENT_TIMESTAMP)`,
              states: insert,
            };
          case 2:
            return {
              sql: `INSERT INTO audit (phase, id, v) VALUES ('b', ${at("id")}, ${at("k")} + 1), ('c', ${at("v")}, NULL)`,
              states: [...insert, "INSERT body with several rows"],
            };
          case 3:
            return {
              sql: `INSERT INTO strict VALUES (${at("k")}, ${at("v")}, ${parents ? at("k") : "1"})`,
              states: insert,
            };
          case 4:
          case 5:
            return {
              sql: `UPDATE stats SET n = n + 1, total = total + ${at("amount")}, ${trace} ${key}`,
              states: update,
            };
          case 6:
            return { sql: `UPDATE stats SET n = ${at("v")}, ${trace} ${key}`, states: update };
          case 7:
            return {
              sql: `UPDATE stats SET n = n + 1, ${trace} WHERE g = ${at("k")} % 3`,
              states: [...update, "several rows found by one event"],
            };
          case 8:
            return {
              sql: `UPDATE stats SET n = 0, ${trace} ${key} AND n > 5`,
              states: [...update, "condition on the target"],
            };
          case 9:
            return {
              sql: `UPDATE stats SET n = n + 1, ${trace} ${key} AND ${at("v")} % 3 = 0`,
              states: [...update, "condition on the event alone"],
            };
          case 10:
            // (It fails only where the key finds a row.)
            return {
              sql: `UPDATE stats SET total = total + 100 / (${at("v")} - 7), ${trace} ${key}`,
              states: update,
            };
          case 11:
            return {
              sql: `DELETE FROM stats ${key} AND n > 2`,
              states: ["DELETE body", "condition on the target"],
            };
          case 12:
            return {
              sql: `UPDATE names SET hits = hits + 1, ${trace} WHERE code = ${at("note")}`,
              states: [...update, "text key"],
            };
          case 13:
            return {
              sql: `DELETE FROM names WHERE code = ${at("note")}`,
              states: ["DELETE body", "text key"],
            };
          case 14:
            return { sql: `UPDATE stats SET n = n - 3 ${key}`, states: update };
          case 15:
            // No index: the bodies run row by row.
            return { sql: `UPDATE stats SET ${trace} WHERE n = ${at("v")}`, states: update };
          default:
            // Moves a key that bodies may look up: row by row too.
            return { sql: `UPDATE stats SET g = (g + 1) % 3, ${trace} ${key}`, states: update };
        }
      };
      const triggers: Array<{ event: Event; timing: string; bodies: Body[] }> = [];
      const names = ["A_one", "b_two", "c_three"];
      const first = EVENTS[history % 3] ?? "INSERT";
      const count = chosen === undefined ? 1 + pick(3) : 1;
      for (let t = 0; t < count; t++) {
        const event = t === 0 || chance(0.5) ? first : one(EVENTS);
        const timing = chance(0.3) ? "BEFORE" : "AFTER";
        const bodies =
          chosen?.bodies.map((which) => body(event, which)) ??
          Array.from({ length: 1 + pick(3) }, () => body(event));
        if (derived)
          bodies.push({
            sql: `UPDATE names SET hits = hits + 1 WHERE code = ${event === "DELETE" ? "OLD" : "NEW"}.note`,
            states: ["generated column of a body's table"],
          });
        const text = bodies.map(({ sql }) => `${sql};`).join(" ");
        const name = names[t] ?? "";
        const head = `CREATE TRIGGER ${name} ${timing} ${event} ON src FOR EACH ROW`;
        const result = timing === "AFTER" ? "NULL" : event === "DELETE" ? "OLD" : "NEW";
        await all(
          outside(),
          `${head} BEGIN ${text} END`,
          `CREATE OR REPLACE FUNCTION f_${name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${text} RETURN ${result}; END $$; ${head} EXECUTE FUNCTION f_${name}()`,
        );
        triggers.push({ event, timing, bodies });
      }

      const same = async (on: Pair, sql: string, why: string): Promise<void> => {
        const context = `${label}: ${why}: ${sql}\nafter\n${ran.join("\n")}`;
        const text = (rows: readonly unknown[]) => rows.map((row) => JSON.stringify(row));
        const { rows: expected } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
        const native = (await on.batched.query(sql)).tuples();
        const reference = (await on.single.query(sql)).tuples();
        expect(text(reference), `row by row: ${context}`).toEqual(text(expected));
        expect(text(native), context).toEqual(text(expected));
      };
      const compare = async (on: Pair, why: string): Promise<void> => {
        await same(on, "SELECT id, k, v, note, amount::text, top_id FROM src ORDER BY id", why);
        await same(on, "SELECT id, g, n, total::text, trace FROM stats ORDER BY id", why);
        await same(
          on,
          `SELECT code, hits, trace${derived ? ", twice" : ""} FROM names ORDER BY code`,
          why,
        );
        // In the order the triggers wrote them.
        await same(
          on,
          "SELECT phase, id, v, note, amount::text, at IS NOT NULL, (SELECT count(DISTINCT at)::int FROM audit) FROM audit",
          why,
        );
        await same(on, "SELECT id, v, stat FROM strict", why);
        // Rows a trigger wrote lie where it left them, whichever way it ran. (In which order one
        // UPDATE writes several rows is nobody's law.)
        const several = triggers.some(({ bodies }) =>
          bodies.some(({ states }) => states.includes("several rows found by one event")),
        );
        for (const table of several ? [] : ["stats", "names"]) {
          const lying = `SELECT ${table === "stats" ? "id" : "code"} FROM ${table}`;
          const [left, right] = [await on.batched.query(lying), await on.single.query(lying)];
          expect(left.tuples(), `${label}: ${why}: ${lying}\n${ran.join("\n")}`).toEqual(
            right.tuples(),
          );
        }
        // Through the index the bodies read.
        await same(on, "SELECT id, n FROM stats WHERE g = 1 ORDER BY id", why);
      };

      let nextId = 1;
      let nextTop = 1;
      let tops: number[] = [];
      /** `src` was updated: where its rows lie, and so the order they fire in, is each engine's own. */
      let moved = false;
      const addTops = async (on: Pair): Promise<void> => {
        const ids = Array.from({ length: 9 }, () => nextTop++);
        tops = tops.concat(ids);
        await all(on, `INSERT INTO top VALUES ${ids.map((id) => `(${String(id)}, 0)`).join(", ")}`);
      };
      const newRows = (rows: number): Array<Record<string, string | number | null>> =>
        Array.from({ length: rows }, () => ({
          id: nextId++,
          k: chance(0.05) ? null : risky && chance(0.02) ? 99 : pick(keys + 1),
          v: risky && chance(0.02) ? one([7, 950, null]) : 8 + pick(50),
          note: chance(0.1) ? null : `n${String(pick(7))}`,
          amount: pick(500) / 4,
          top_id: chance(0.2) || tops.length === 0 ? null : one(tops),
        }));
      const insertSql = (rows: ReadonlyArray<Record<string, string | number | null>>): string =>
        `INSERT INTO src VALUES ${rows.map((row) => `(${Object.values(row).map(literal).join(", ")})`).join(", ")}`;

      /** Targets back in place, and rows of `src` in the order of their ids in Minnow and PostgreSQL. */
      const prepare = async (on: Pair): Promise<void> => {
        await all(on, "DELETE FROM audit", "TRUNCATE audit");
        await all(on, "DELETE FROM strict", "TRUNCATE strict");
        await all(
          on,
          `INSERT INTO stats SELECT g, g % 3, 0, 0, '' FROM generate_series(0, ${String(keys)}) s(g) WHERE NOT EXISTS (SELECT 1 FROM stats WHERE stats.id = s.g)`,
        );
        await all(
          on,
          `INSERT INTO names (code, hits, trace) SELECT 'n' || g, 0, '' FROM generate_series(0, 5) s(g) WHERE NOT EXISTS (SELECT 1 FROM names WHERE names.code = 'n' || s.g)`,
        );
        if (chance(0.5)) await all(on, "UPDATE stats SET n = 0, total = 0, trace = ''");
        await pg.exec("CLUSTER src USING src_pkey; CLUSTER top USING top_pkey");
        // TRUNCATE fires no row trigger; `step` then fills the table again.
        if (moved) await all(on, "TRUNCATE src");
        if (tops.length < 6) await addTops(on);
      };

      /** One statement on all three; false when it failed. */
      const step = async (on: Pair, inTransaction = false): Promise<boolean> => {
        await prepare(on);
        const part = `id % ${String(one([1, 2, 5]))} = 0`;
        const choice = moved ? pick(4) : pick(10);
        moved = false;
        let event: Event = "INSERT";
        let sql: string;
        let rows: ReadonlyArray<Record<string, string | number | null>> | null = null;
        let actions: State | null = null;
        // Every other statement has subqueries, read once, before any trigger wrote.
        const reads = ran.length % 2 === 0;
        if (choice < 4) {
          const added = newRows(5 + pick(80));
          sql = insertSql(added);
          if (choice === 0) rows = added;
          else if (reads)
            sql =
              "INSERT INTO src SELECT id, k::int, v::int + (SELECT count(*)::int FROM audit), " +
              "note::text, amount::numeric, top_id::int FROM (" +
              sql.replace("INSERT INTO src ", "") +
              ") AS added (id, k, v, note, amount, top_id)";
        } else if (choice < 7) {
          event = "UPDATE";
          const which = pick(3);
          sql =
            (reads
              ? [
                  `UPDATE src SET v = v + 1 + (SELECT count(*)::int FROM audit) WHERE ${part}`,
                  `UPDATE src SET k = (SELECT min(id) FROM stats) WHERE v < (SELECT max(v) FROM src) AND ${part}`,
                  `UPDATE src SET amount = (SELECT count(*)::int FROM strict) WHERE v < 30`,
                ]
              : [
                  `UPDATE src SET v = v + 1, k = (k + 1) % ${String(keys + 1)} WHERE ${part}`,
                  `UPDATE src SET note = 'n' || (id % 6), amount = amount + 1 WHERE ${part}`,
                  `UPDATE src SET amount = 0 WHERE v < 30`,
                ])[which] ?? "";
        } else if (choice < 8) {
          event = "DELETE";
          sql = `DELETE FROM src WHERE ${part}${reads ? " AND v > (SELECT min(v) FROM src)" : ""}`;
        } else {
          event = action === "CASCADE" ? "DELETE" : "UPDATE";
          actions = action === "CASCADE" ? "rows a CASCADE deletes" : "rows a SET NULL updates";
          sql = `DELETE FROM top WHERE ${part}`;
        }
        ran.push(rows === null ? sql : `${sql} -- db.insert`);
        const run = (runner: Runner) =>
          outcome(rows === null ? runner.execute(sql) : runner.insert("src", rows));
        Object.assign(triggerBatchWork, {
          statements: 0,
          batches: 0,
          events: 0,
          writes: 0,
          fallbacks: 0,
        });
        const native = await run(on.batched);
        const work = { ...triggerBatchWork };
        const reference = await rowByRow(() => run(on.single));
        const expected = await outcome(pg.query(sql));
        const context = `${label}: ${sql}\nafter\n${ran.join("\n")}`;
        // Limit of owner/row-trigger-hooks.ts, which runs statements with subqueries and finds the
        // error of a batch: it checks the bodies' foreign keys last. So where rows break another
        // rule too, that error comes first.
        const late = (answer: typeof expected): boolean =>
          sql.includes("(SELECT") &&
          "state" in expected &&
          expected.state === "23503" &&
          "state" in answer &&
          ["23502", "23505", "23514", "22012"].includes(answer.state);
        if (!late(reference)) expect(reference, `row by row: ${context}`).toEqual(expected);
        if (!late(native)) expect(native, context).toEqual(expected);

        const fired = triggers.filter((trigger) => trigger.event === event);
        if (work.statements > 0 && work.events > 0) {
          if (work.fallbacks === 0) {
            const bodies = fired.flatMap((trigger) => trigger.bodies);
            for (const { states } of bodies) for (const state of states) reach.reach(state);
            reach.reach("bodies run in batches");
            reach.reach(`${event} event`);
            if (work.batches > 1) reach.reach("several batches in one statement");
            if (bodies.length > 1) reach.reach("several bodies in one statement");
            if (fired.some(({ timing }) => timing === "BEFORE")) reach.reach("BEFORE body");
            if (actions !== null) reach.reach(actions);
            if (rows !== null) reach.reach("db.insert of rows");
            if (sql.includes("(SELECT")) reach.reach(`subquery in ${event}`);
            const keyed = bodies.filter(({ sql: text }) => text.includes("WHERE id = "));
            if (keyed.length > 0 && work.events > 4 * (keys + 1)) {
              reach.reach("one row updated by many events");
              reach.reach("NULL key");
              if (
                keyed.some(({ sql: text }) => text.startsWith("DELETE")) &&
                keyed.some(({ sql: text }) => text.startsWith("UPDATE"))
              )
                reach.reach("one row updated and deleted");
            }
          } else if ("state" in expected) {
            const state = REFUSED[expected.state];
            if (state !== undefined) reach.reach(state);
            if (sql.includes("(SELECT")) reach.reach("subquery in a statement refused after all");
          }
        } else if (fired.length > 0 && "count" in expected && expected.count > 0) {
          reach.reach("statement with triggers run row by row");
          if (derived && sql.includes("(SELECT")) reach.reach("generated column of a body's table");
        }
        if ("state" in expected) return false;
        moved = event === "UPDATE";
        if (sql.startsWith("DELETE FROM top")) {
          const { rows: left } = await pg.query<{ id: number }>("SELECT id FROM top");
          tops = left.map(({ id }) => id);
        }
        if (!inTransaction) await compare(on, "after the statement");
        return true;
      };

      const watching = "SELECT id, n, trace FROM stats ORDER BY id";
      const live = history % 5 === 0 ? batched.liveQuery(watching) : null;
      const stop = live?.subscribe(() => undefined);
      for (let k = 0; k < 6; k++) {
        if (chance(0.3)) {
          const back = chance(0.5);
          class Undone extends Error {}
          const before = [...tops];
          const order = moved;
          ran.push("BEGIN");
          await pg.exec("BEGIN");
          await batched
            .transaction((left) =>
              single.transaction(async (right) => {
                const on = {
                  batched: left as unknown as Runner,
                  single: right as unknown as Runner,
                };
                const mark = async (sql: string): Promise<void> => {
                  await all(on, sql);
                };
                for (let s = 0; s < 2; s++) {
                  const known = [...tops];
                  const order = moved;
                  await mark("SAVEPOINT s");
                  const done = await step(on, true);
                  if (!done || chance(0.3)) {
                    await mark("ROLLBACK TO SAVEPOINT s");
                    tops = known;
                    moved = order;
                    if (done) reach.reach("savepoint rolled back");
                  }
                  await compare(on, "in its transaction");
                }
                if (back) throw new Undone();
              }),
            )
            .catch((error: unknown) => {
              if (!(error instanceof Undone)) throw error;
              tops = before;
              moved = order;
              reach.reach("transaction rolled back");
            });
          ran.push(back ? "ROLLBACK" : "COMMIT");
          await pg.exec(back ? "ROLLBACK" : "COMMIT");
        } else await step(outside());
        await compare(outside(), "committed");
        if (live !== null) {
          const { rows: expected } = await pg.query(watching);
          await vi.waitFor(
            () => {
              expect(live.getSnapshot().rows, `${label}: live\n${ran.join("\n")}`).toEqual(
                expected,
              );
            },
            { timeout: 30_000, interval: 5 },
          );
          reach.reach("live query");
        }
      }
      stop?.();
      await live?.close();
      expect((await batched.checkIntegrity()).ok, label).toBe(true);
      if (chance(0.3)) {
        await batched.close();
        batched = await MinnowDatabase.open({ backend });
        reach.reach("reopened");
        await compare(outside(), "reopened");
        await step(outside());
      }
      await batched.close();
      await single.close();
    }
  });
