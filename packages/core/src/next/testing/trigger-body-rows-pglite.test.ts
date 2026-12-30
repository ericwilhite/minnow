/**
 * Row triggers that fire one row at a time, their bodies' rows computed without a query
 * (owner/body-rows.ts), against PostgreSQL (PGlite, bodies translated to plpgsql).
 *
 * Law: PostgreSQL's rows, RETURNING rows, row counts and SQLSTATEs. A FOR EACH ROW trigger fires
 * once per row, in row order; each firing sees what the earlier ones wrote (`lab` and `seq` keep
 * that order). A failed statement leaves nothing behind. PostgreSQL plans each body without its
 * values (`plan_cache_mode`): with them, it fails while it plans on an expression that no row would
 * ever need, and its documentation (4.2.14) calls such early evaluation an artefact of planning.
 *
 * Every history runs in five ways that must all agree with PostgreSQL: as the engine chooses, and
 * without batches (1) computing the rows, (2) computing them while memory is refused now and then,
 * (3) asking a query for each body, (4) as native commands.
 *
 * Generated: one to three triggers of one to three bodies: INSERTs of one or two rows with values of
 * every kind and of a sequence, UPDATEs and DELETEs by one key, several keys, two columns, a key
 * that finds several rows, with conditions on the event and on the target, and bodies that move the
 * key others look up; the target's rows in memory, in flushed groups or in both; INSERT, UPDATE,
 * DELETE and ON CONFLICT, with RETURNING or without; NULLs; savepoints rolled back. In half of the
 * histories some rows fail, all for the same reason.
 *
 * Foreign keys between the tables the statement and its bodies write: which row PostgreSQL refuses,
 * and what a delete takes along, in the order of the triggers' names.
 *
 * Limits: which of two different errors comes first is trigger-batches-pglite.test.ts's; the
 * actions ON UPDATE names are referential-batches-pglite.test.ts's; subqueries are
 * trigger-queries-rules-pglite.test.ts's.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, TRIGGER_BODY_ROWS_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { BodyRowsProgram, bodyRowsTuning, bodyRowsWork } from "../owner/body-rows.js";
import { MinnowDatabase } from "../owner/database.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { triggerBatchTuning } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { ByteCharge } from "../vector/varlen.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const HISTORIES = 12;
const STATEMENTS = 4;
const WAYS = ["chosen", "computed", "short of memory", "queries", "native"] as const;
type Way = (typeof WAYS)[number];

const reach = createReach("trigger body rows", TRIGGER_BODY_ROWS_REACH);
type State = Parameters<typeof reach.reach>[0];
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  await pg.exec("SET plan_cache_mode = force_generic_plan");
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});
const tune = (way: Way): void => {
  triggerBatchTuning.enabled = way === "chosen";
  bodyRowsTuning.enabled = way !== "queries";
  rowHooksTuning.enabled = way !== "native";
};
afterEach(() => {
  tune("chosen");
  vi.restoreAllMocks();
});

interface Runner {
  execute(sql: string): Promise<{
    readonly affectedRows?: number | null;
    tuples(): unknown[][];
  }>;
}
type Answer = { readonly state: string } | { readonly count: number; readonly rows: unknown[][] };

/** Why some rows of a history fail. */
const RISKS = {
  division: "22012",
  overflow: "22003",
  text: "22P02",
  check: "23514",
  missing: "23502",
  duplicate: "23505",
} as const;
type Risk = keyof typeof RISKS;

/** A body over the row `r`, and what computing its rows reaches. */
interface Body {
  readonly name: State | null;
  readonly sql: (r: string) => string;
}
const TRACE = (r: string): string => `lab = lab || ${r}.id || ','`;
const LOG = "INSERT INTO log (what, id, v, d, f, j, a, ok)";
const MOVES = "UPDATE that moves the key";
const BODIES: readonly Body[] = [
  {
    name: "INSERT of every type",
    sql: (r) =>
      `${LOG} VALUES ('every', ${r}.id, ${r}.n * 1.5, ${r}.d, ${r}.f, ${r}.j, ${r}.a, ${r}.b)`,
  },
  {
    name: "INSERT of computed values",
    sql: (r) =>
      `${LOG} VALUES (upper(${r}.t) || '#', ${r}.k + 1, ${r}.n / 3, ${r}.d + 1, ${r}.f * 2, NULL, NULL, ${r}.k > 2 OR ${r}.b)`,
  },
  {
    name: "INSERT of two rows",
    sql: (r) =>
      `INSERT INTO log (what, id) VALUES ('first', ${r}.k), (CASE WHEN ${r}.k > 2 THEN ${r}.t END, -${r}.id)`,
  },
  {
    name: "UPDATE by one key",
    sql: (r) => `UPDATE stats SET hits = hits + 1, ${TRACE(r)} WHERE id = ${r}.k`,
  },
  {
    name: "UPDATE by one key",
    sql: (r) => `UPDATE stats SET n = n + ${r}.n, d = ${r}.d, ${TRACE(r)} WHERE ${r}.k + 1 = id`,
  },
  {
    name: "UPDATE by several keys",
    sql: (r) => `UPDATE stats SET hits = hits + 1, ${TRACE(r)} WHERE id IN (${r}.k, ${r}.x, 3)`,
  },
  {
    // Keys that may fail to be computed: a query finds these rows.
    name: null,
    sql: (r) =>
      `UPDATE stats SET hits = hits + 1, ${TRACE(r)} WHERE id = ${r}.k OR id = ${r}.id % 4`,
  },
  {
    name: "UPDATE by two columns",
    sql: (r) =>
      `UPDATE stats SET hits = hits + 1, ${TRACE(r)} WHERE code = ${r}.t AND g = ${r}.k % 3`,
  },
  {
    name: "UPDATE of several rows",
    sql: (r) => `UPDATE stats SET hits = hits + 1, ${TRACE(r)} WHERE g = ${r}.k % 3`,
  },
  {
    name: "condition on the event",
    sql: (r) =>
      `UPDATE stats SET hits = hits + 1, ${TRACE(r)} WHERE id = ${r}.k AND ${r}.b IS NOT TRUE`,
  },
  {
    name: "condition on the target",
    sql: (r) => `UPDATE stats SET hits = 0, ${TRACE(r)} WHERE id = ${r}.k AND hits > 2`,
  },
  { name: "DELETE", sql: (r) => `DELETE FROM stats WHERE id = ${r}.k AND hits > 2` },
  { name: "DELETE", sql: (r) => `DELETE FROM stats WHERE id IN (${r}.k + 3, ${r}.id % 9)` },
  {
    // Where a later row looks for the old key, it finds nothing.
    name: MOVES,
    sql: (r) => `UPDATE stats SET id = id + 1000 * ${r}.id, ${TRACE(r)} WHERE id = ${r}.k`,
  },
  {
    name: "INSERT that later rows find",
    sql: (r) =>
      `INSERT INTO stats (id, g, code, hits, lab) VALUES (500 + ${r}.id, ${r}.k % 3, ${r}.t, 0, 'new'); ` +
      `UPDATE stats SET ${TRACE(r)} WHERE id = 499 + ${r}.id`,
  },
];
/** Bodies that change no key another table may reference. */
const STILL = BODIES.filter(({ name }) => name !== MOVES);
/** Bodies of histories with foreign keys. */
const LINKED: readonly Body[] = [
  {
    // Where the parent is missing, or is deleted by an earlier body.
    name: "INSERT that references",
    sql: (r) => `INSERT INTO child (id, p) VALUES (${r}.id * 10, ${r}.k)`,
  },
  {
    // Before the row itself is there, or after it is gone: refused.
    name: "INSERT that references the row",
    sql: (r) => `INSERT INTO kid (id, p) VALUES (${r}.id * 10, ${r}.id)`,
  },
  {
    name: "DELETE of a parent",
    sql: (r) => `DELETE FROM stats WHERE id = ${r}.k AND hits > 1`,
  },
  {
    name: "UPDATE that references",
    sql: (r) => `UPDATE child SET p = ${r}.k WHERE id = ${r}.id % 9`,
  },
];
const RISKY: Readonly<Record<Risk, (r: string) => string>> = {
  division: (r) => `UPDATE stats SET hits = hits + 10 / (${r}.x - 7) WHERE id = 1`,
  overflow: (r) => `INSERT INTO log (v) VALUES (10000000.0 / (${r}.x - 6))`,
  text: (r) =>
    `INSERT INTO log (id) VALUES (CAST('1' || CASE ${r}.x WHEN 7 THEN 'x' ELSE '' END AS INT))`,
  check: (r) => `INSERT INTO log (what) VALUES (CASE ${r}.x WHEN 7 THEN 'bad' ELSE 'good' END)`,
  missing: (r) => `INSERT INTO deep (id, x) VALUES (${r}.id, CASE WHEN ${r}.x <> 7 THEN 1 END)`,
  duplicate: (r) =>
    `INSERT INTO uniq (id) VALUES (CASE ${r}.x WHEN 7 THEN 0 ELSE nextval('others') END)`,
};
/** Takes a number, and then may fail: the number is gone, and nothing takes a second. */
const NUMBER = "SELECT nextval('others')::int";
const NUMBERED = (r: string): string =>
  `INSERT INTO log (what, id) VALUES ('number', 100 / (nextval('others') * 0 + ${r}.x - 7))`;

const RESTRICT = Array.from({ length: 3 }, () => " ON DELETE RESTRICT");
const EVENTS = ["INSERT", "UPDATE", "DELETE"] as const;
type Event = (typeof EVENTS)[number];

it.each(seedsFor("next-trigger-body-rows", [0x7c01, 0x7c02, 0x7c03, 0x7c04]))(
  "fires triggers as PostgreSQL does, however it finds a body's rows (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    // Memory refused now and then: at any allocation of a body's program, or of its rows.
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const { compile } = BodyRowsProgram;
    let refusing = false;
    let refused = 0;
    let kept = 0;
    const refusals = mulberry32(seed + 1);
    vi.spyOn(BodyRowsProgram, "compile").mockImplementation((body, plan, view, memory, request) => {
      if (!refusing) return compile.call(BodyRowsProgram, body, plan, view, memory, request);
      const odds = refusals() < 0.5 ? 0.02 : 0.1;
      const charge: ByteCharge = {
        allocate: (bytes) => {
          if (refusals() < odds) {
            refused++;
            return false;
          }
          if (!memory.allocate(bytes)) return false;
          kept += bytes;
          return true;
        },
        free: (bytes) => {
          kept -= bytes;
          memory.free(bytes);
        },
      };
      return compile.call(BodyRowsProgram, body, plan, view, charge, request);
    });

    for (let history = 0; history < HISTORIES; history++) {
      reach.beginHistory();
      const ran: string[] = [];
      const label = (): string =>
        `seed ${String(seed)} history ${String(history)}:\n${ran.join(";\n")}`;
      const dbs = await Promise.all(
        WAYS.map(() => MinnowDatabase.open({ backend: new MemoryBackend() })),
      );
      let on: readonly Runner[] = dbs;
      const all = async (sql: string, pgSql = sql): Promise<void> => {
        ran.push(sql);
        for (const db of on) await db.execute(sql);
        await pg.exec(pgSql);
      };

      try {
        await pg.exec("ROLLBACK; DROP SCHEMA public CASCADE; CREATE SCHEMA public");
        await all("CREATE SEQUENCE numbers");
        await all("CREATE SEQUENCE others");
        await all(
          "CREATE TABLE src (id INT PRIMARY KEY, k INT, x INT NOT NULL, t TEXT, n NUMERIC(8,2), b BOOLEAN, d DATE, f DOUBLE PRECISION, j JSONB, a INT[])",
        );
        // Half of the histories fire one body, each in its turn; the others may fail, each its way,
        // or have foreign keys between the tables the statement and its triggers write.
        const alone = history % 2 === 1;
        const turn = seed * (HISTORIES >>> 1) + (history >>> 1);
        const only = alone ? [...BODIES, ...LINKED][turn % (BODIES.length + LINKED.length)] : null;
        const linked = only == null ? chance(0.35) : LINKED.includes(only);
        const risk = alone || linked ? null : (Object.keys(RISKS)[turn % 6] as Risk);
        // A trigger of a trigger's own writes: RETURNING, ON CONFLICT and rules that build text or
        // NUMERIC values are refused there (0A000).
        const nested = !alone && chance(0.25);
        const generated = !nested && chance(0.4);
        await all(
          "CREATE TABLE stats (id INT PRIMARY KEY, g INT, code TEXT, hits INT NOT NULL, n NUMERIC(12,1), d DATE, lab TEXT" +
            (nested ? "" : ", CHECK (n >= 0)") +
            `${generated ? ", twice TEXT GENERATED ALWAYS AS (hits * 2 || '/' || coalesce(code, '')) STORED" : ""})`,
        );
        await all("CREATE INDEX stats_code ON stats (g, code)");
        await all("CREATE INDEX stats_g ON stats (g)");
        await all(
          "CREATE TABLE log (seq INT DEFAULT nextval('numbers'), what TEXT CHECK (what <> 'bad'), id BIGINT, v NUMERIC(8,1), d DATE, f DOUBLE PRECISION, j JSONB, a INT[], ok BOOLEAN DEFAULT true, at TIMESTAMPTZ DEFAULT now())",
        );
        await all("CREATE TABLE deep (id INT, x INT NOT NULL)");
        await all("CREATE TABLE uniq (id INT UNIQUE)");
        const onDelete = (): string =>
          one([...["", " ON DELETE CASCADE", " ON DELETE SET NULL"], ...RESTRICT]);
        if (linked) {
          await all("CREATE SEQUENCE keys");
          await all(
            `CREATE TABLE child (key INT PRIMARY KEY DEFAULT nextval('keys'), id INT, p INT REFERENCES stats (id)${onDelete()})`,
          );
          await all(`CREATE TABLE kid (id INT, p INT REFERENCES src (id)${onDelete()})`);
          await all("CREATE INDEX child_id ON child (id)");
        }
        await all("INSERT INTO uniq VALUES (0)");

        const place = one(["memory", "flushed groups", "both"] as const);
        const stats = (from: number, to: number): string =>
          `INSERT INTO stats (id, g, code, hits, n, d, lab) SELECT g, g % 3, CASE WHEN g % 7 > 0 THEN 'c' || g % 4 END, g % 4, g, DATE '2024-01-01' + g, '' FROM generate_series(${String(from)}, ${String(to)}) s(g)`;
        await all(stats(0, place === "both" ? 5 : 11));
        // One value of the index that a firing finds too many rows for: a query takes them.
        const crowd = !linked && turn % 3 === 0;
        if (crowd)
          await all(
            "INSERT INTO stats (id, g, code, hits, n, lab) SELECT 900000 + g, 1, 'c1', 0, g, '' FROM generate_series(1, 90) s(g)",
          );
        if (place !== "memory") for (const db of dbs) await db.compact();
        if (place === "both") await all(stats(6, 11));

        if (linked)
          await all("INSERT INTO child (id, p) SELECT g, g + 2 FROM generate_series(0, 8) s(g)");
        const first = one(EVENTS);
        const bodies: Array<{ readonly event: Event; readonly name: State | null }> = [];
        for (let t = alone ? 1 : 1 + pick(3); t > 0; t--) {
          const event = t === 1 || chance(0.5) ? first : one(EVENTS);
          const timing = chance(0.4) ? "BEFORE" : "AFTER";
          const text: string[] = [];
          const row = (): string =>
            event === "INSERT" ? "NEW" : event === "DELETE" ? "OLD" : one(["OLD", "NEW"]);
          for (let b = alone ? 1 : 1 + pick(3); b > 0; b--) {
            const { name, sql } = only ?? one(!linked ? BODIES : chance(0.5) ? LINKED : STILL);
            text.push(sql(row()));
            bodies.push({ event, name });
          }
          if (risk !== null && t === 1) {
            const numbered = risk === "division" && chance(0.6);
            text.splice(pick(text.length + 1), 0, numbered ? NUMBERED(row()) : RISKY[risk](row()));
          }
          const body = `${text.join("; ")};`;
          // Foreign keys have their turn by name too, as RI_ConstraintTrigger_….
          const name = `${one(["A", "t"])}${String(t)}`;
          const head = `CREATE TRIGGER "${name}" ${timing} ${event} ON src FOR EACH ROW`;
          const back = event === "DELETE" ? "OLD" : "NEW";
          await all(
            `${head} BEGIN ${body} END`,
            `CREATE FUNCTION f${String(t)}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body} RETURN ${back}; END $$; ${head} EXECUTE FUNCTION f${String(t)}()`,
          );
        }
        if (nested)
          await all(
            "CREATE TRIGGER deeper AFTER INSERT ON log FOR EACH ROW BEGIN INSERT INTO deep VALUES (NEW.id, 1); END",
            "CREATE FUNCTION g() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN INSERT INTO deep VALUES (NEW.id, 1); RETURN NULL; END $$; CREATE TRIGGER deeper AFTER INSERT ON log FOR EACH ROW EXECUTE FUNCTION g()",
          );

        const same = async (why: string): Promise<void> => {
          for (const sql of [
            "SELECT id, k, x, t, n::text, b, d::text, f, j::text, a::text FROM src ORDER BY id",
            `SELECT id, g, code, hits, n::text, d::text, lab${generated ? ", twice" : ""} FROM stats ORDER BY id`,
            "SELECT id, code FROM stats WHERE g = 1 ORDER BY id",
            // In the order the triggers wrote them.
            "SELECT seq - (SELECT min(seq) FROM log), what, id::text, v::text, d::text, f, j::text, a::text, ok, at IS NOT NULL FROM log",
            "SELECT count(DISTINCT at)::int FROM log",
            "SELECT id, x FROM deep",
            "SELECT count(DISTINCT id)::int, min(id) FROM uniq",
            ...(linked
              ? ["SELECT id, p FROM child ORDER BY id, p", "SELECT id, p FROM kid ORDER BY id, p"]
              : []),
          ]) {
            const { rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
            for (const [at, db] of on.entries())
              expect(
                (await db.execute(sql)).tuples(),
                `${why}, ${String(WAYS[at])}: ${sql}\n${label()}`,
              ).toEqual(rows);
          }
        };

        let nextId = 1;
        // (TRUNCATE sets that right, but for a table others reference: its history ends there.)
        let moved = false;
        const ended = (): boolean => moved && linked;
        const rows = (count: number, known: readonly number[] = []): string => {
          const nullable = (value: string, type: string): string =>
            chance(0.1) ? `NULL::${type}` : value;
          return Array.from({ length: count }, (_, at) => {
            const id = known[at] ?? nextId++;
            return `(${[
              id,
              nullable(String(pick(12)), "INT"),
              risk !== null && chance(0.12) ? 7 : 8 + pick(5),
              nullable(`'c${String(pick(5))}'`, "TEXT"),
              nullable(`${String(pick(400))}.${String(10 + pick(80))}`, "NUMERIC"),
              nullable(one(["true", "false"]), "BOOLEAN"),
              nullable(`DATE '2024-02-0${String(1 + pick(9))}'`, "DATE"),
              nullable(`${String(pick(9))}.5::float8`, "FLOAT8"),
              nullable(`'{"k": ${String(pick(9))}}'::jsonb`, "JSONB"),
              nullable(`ARRAY[${String(pick(9))}, NULL]::int[]`, "INT[]"),
            ].join(", ")})`;
          }).join(", ");
        };
        /** One statement in every way; false where it fails. */
        const step = async (): Promise<boolean> => {
          // Rows of `src` lie in the order of their ids in both engines, for they fire in it.
          if (on === dbs) await pg.exec("CLUSTER src USING src_pkey");
          if (moved) await all("TRUNCATE src");
          await all("TRUNCATE log");
          const { rows: ids } = await pg.query<{ id: number }>("SELECT id FROM src ORDER BY id");
          // Most statements are of the kind the first trigger waits for, or all where it is the only one.
          const kinds = { INSERT: [0, 3], UPDATE: [3, 5], DELETE: [8] }[first];
          const choice = ids.length < 6 ? 0 : alone || chance(0.7) ? one(kinds) : pick(10);
          const part = `id % ${String(one([1, 2, 5]))} = 0`;
          const returning = !nested && chance(0.4) ? " RETURNING id, k, t" : "";
          let event: Event = "INSERT";
          let sql: string;
          if (choice < 3) sql = `INSERT INTO src VALUES ${rows(6 + pick(10))}`;
          else if (choice < 5 && !nested) {
            const old = ids.map(({ id }) => id).filter(() => chance(0.4));
            sql = `INSERT INTO src VALUES ${rows(old.length + 4, old)} ON CONFLICT (id) DO ${
              chance(0.7) ? "UPDATE SET k = excluded.k, n = src.n + excluded.n" : "NOTHING"
            }`;
          } else if (choice < 8) {
            event = "UPDATE";
            sql = `UPDATE src SET ${one(["k = (k + 1) % 12", "t = 'c' || id % 5, b = NOT b", "n = n + 1, a = NULL", "k = id % 5 + 8, x = id % 5 + 8"])} WHERE ${part}`;
          } else {
            event = "DELETE";
            sql = `DELETE FROM src WHERE ${part}`;
          }
          sql += returning;
          ran.push(sql);
          const conflict = sql.includes("ON CONFLICT");
          const took = (from: readonly unknown[][], to: readonly unknown[][]): number =>
            Number(to[0]?.[0]) - Number(from[0]?.[0]);
          const number = async (): Promise<unknown[][]> =>
            (await pg.query<unknown[]>(NUMBER, [], { rowMode: "array" })).rows;
          const pgNumber = on === dbs ? await number() : [];
          const expected: Answer = await pg.query<unknown[]>(sql, [], { rowMode: "array" }).then(
            ({ affectedRows, rows: returned }) => ({ count: affectedRows ?? -1, rows: returned }),
            (error: unknown) => ({ state: String((error as { code?: string }).code) }),
          );
          const numbers = on === dbs ? took(pgNumber, await number()) : 0;
          for (const [at, db] of on.entries()) {
            const way = WAYS[at] ?? "chosen";
            // (UNIQUE is checked when the statement ends, after rows PostgreSQL never reaches.)
            const counts = on === dbs && way === "computed" && risk !== "duplicate";
            const from = counts ? (await db.execute(NUMBER)).tuples() : [];
            tune(way);
            refusing = way === "short of memory";
            const before = { ...bodyRowsWork, refused };
            const answer: Answer = await db
              .execute(sql)
              .then(
                (result) => ({
                  count: result.affectedRows ?? -1,
                  rows: returning === "" ? [] : result.tuples(),
                }),
                (error: unknown) => ({
                  state: (error as { sqlState?: string }).sqlState ?? String(error),
                }),
              )
              .finally(() => {
                tune("chosen");
                refusing = false;
              });
            expect(answer, `${way}\n${label()}`).toEqual(expected);
            if (counts)
              expect(took(from, (await db.execute(NUMBER)).tuples()), `numbers\n${label()}`).toBe(
                numbers,
              );
            expect(kept, `memory kept\n${label()}`).toBe(0);
            if (way === "short of memory" && refused > before.refused)
              reach.reach("memory refused");
            if (way !== "computed") continue;
            if (
              crowd &&
              risk !== "division" &&
              risk !== "overflow" &&
              risk !== "text" &&
              bodies.some(
                ({ name }) => name === "UPDATE of several rows" || name === "UPDATE by two columns",
              ) &&
              bodyRowsWork.refused > before.refused
            )
              reach.reach("more rows than are computed");
            if (bodyRowsWork.computed === before.computed) continue;
            if (bodies.length === 1 && only?.name != null) reach.reach(only.name);
            reach.reach(`target rows in ${place}`);
            if (generated) reach.reach("generated column in the target");
            if (generated && only?.name?.startsWith("UPDATE") === true)
              reach.reach("generated column in an updated row");
            if (returning !== "") reach.reach("RETURNING");
            if (conflict) reach.reach("ON CONFLICT");
            if (on !== dbs) reach.reach("in a transaction");
            if (!conflict) reach.reach(`${event} statement`);
            if ("state" in expected) {
              const { state } = expected;
              if (risk !== null && state === RISKS[risk])
                reach.reach(`refused with ${RISKS[risk]}`);
              if (state === "23503" || state === "23001") reach.reach(`refused with ${state}`);
            }
          }
          if ("state" in expected) return false;
          moved = event === "UPDATE" || conflict;
          return true;
        };

        for (let k = 0; k < STATEMENTS && !ended(); k++) {
          if (chance(0.75)) {
            await step();
            await same("after the statement");
            continue;
          }
          await pg.exec("BEGIN");
          const within = async (open: readonly Runner[]): Promise<void> => {
            const next = dbs[open.length];
            if (next !== undefined) {
              await next.transaction((tx) => within([...open, tx as unknown as Runner]));
              return;
            }
            on = open;
            for (let s = 0; s < 2 && !ended(); s++) {
              const order = moved;
              await all("SAVEPOINT s");
              const done = await step();
              if (!done || chance(0.4)) {
                await all("ROLLBACK TO SAVEPOINT s");
                moved = order;
                if (done) reach.reach("savepoint rolled back");
              }
              await same("in the transaction");
            }
          };
          try {
            await within([]);
          } finally {
            on = dbs;
          }
          await pg.exec("COMMIT");
          await same("committed");
        }
        for (const db of dbs) expect((await db.checkIntegrity()).ok, label()).toBe(true);
      } finally {
        for (const db of dbs) await db.close();
      }
    }
  },
);
