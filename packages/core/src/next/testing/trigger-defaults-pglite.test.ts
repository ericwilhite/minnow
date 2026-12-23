/**
 * Values that a statement or a trigger body generates (identity columns, `nextval`, `random()`,
 * `gen_random_uuid()`), with row triggers, against PostgreSQL (PGlite, bodies translated to
 * plpgsql).
 *
 * Law: PostgreSQL computes each such value once per row. The stored row, NEW and OLD in every
 * trigger, RETURNING and the foreign keys all see that value. A sequence hands its values out in
 * the order the rows and the triggers ask for them, and never twice; a statement that fails or is
 * undone may leave a gap.
 *
 * A random value differs between any two runs, so what is compared is where it appears: every
 * dump, with the rows RETURNING gave, has each UUID and random number replaced by a name in order
 * of first appearance, and each sequence value by its rank among that sequence's values. Where
 * nothing failed or ran twice, the sequence values themselves must be PostgreSQL's too.
 *
 * Three databases run every history: one lets triggers run in batches (and, now and then, has a
 * batch given up after its values were computed), one runs them row by row, and PostgreSQL.
 *
 * Refused on purpose, and asserted: several rows whose BEFORE trigger takes values from the
 * sequence their own values come from (`takesShared`).
 *
 * Limits: triggers that fire triggers, and memory refusals of the statement itself, are other
 * suites' (native-trigger-*.test.ts, trigger-batches-work.test.ts).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, TRIGGER_DEFAULT_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { TriggerBatches, triggerBatchTuning, triggerBatchWork } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { Sequences } from "../write/sequences.js";

vi.setConfig({ testTimeout: 240_000 });

const reach = createReach("trigger defaults", TRIGGER_DEFAULT_REACH);
type State = Parameters<typeof reach.reach>[0];
afterAll(() => {
  reach.assertReached();
});

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  // A MERGE that reads its source row by row, so that its rows fire in the source's order.
  await pg.exec("SET enable_hashjoin TO off; SET enable_mergejoin TO off");
}, 60_000);
afterAll(() => pg.close());
afterEach(() => {
  vi.restoreAllMocks();
  Object.assign(triggerBatchTuning, { enabled: true, rows: BATCH_ROWS });
});

type Row = Record<string, string | number | null>;
interface Answer {
  readonly affectedRows?: number | null;
  tuples(): unknown[][];
}
interface Runner {
  execute(sql: string): Promise<Answer>;
  query(sql: string): Promise<Answer>;
  insert(table: string, rows: readonly Row[]): Promise<Answer>;
  upsert(table: string, rows: readonly Row[]): Promise<Answer>;
}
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

type Outcome =
  { readonly state: string } | { readonly count: number; readonly returned: readonly unknown[][] };
const failed = (error: unknown): Outcome => {
  const { sqlState, code } = error as { sqlState?: string; code?: string };
  return { state: sqlState ?? code ?? String(error) };
};

/** What a column holds: compared as it is, by name, or by rank within one sequence. */
type Kind = "plain" | "random" | "n" | "s1" | "s2" | "audit";
interface Dump {
  readonly kinds: readonly Kind[];
  readonly rows: ReadonlyArray<readonly unknown[]>;
}

/** The dumps of one database with every generated value replaced by what the law fixes of it. */
function canonical(dumps: readonly Dump[]): unknown[] {
  const names = new Map<unknown, string>();
  const values = new Map<Kind, Set<number>>();
  for (const { kinds, rows } of dumps)
    for (const row of rows)
      for (const [c, kind] of kinds.entries()) {
        const value = row[c];
        if (value === null || kind === "plain") continue;
        if (kind === "random") {
          if (!names.has(value)) names.set(value, `random ${String(names.size)}`);
        } else {
          const seen = values.get(kind) ?? new Set<number>();
          values.set(kind, seen.add(Number(value)));
        }
      }
  const ranks = new Map(
    [...values].map(([kind, seen]) => [
      kind,
      new Map([...seen].sort((a, b) => a - b).map((value, rank) => [value, rank])),
    ]),
  );
  return dumps.map(({ kinds, rows }) =>
    rows.map((row) =>
      JSON.stringify(
        row.map((value, c) => {
          const kind = kinds[c] ?? "plain";
          if (value === null || kind === "plain") return value;
          if (kind === "random") return names.get(value);
          return `${kind} ${String(ranks.get(kind)?.get(Number(value)))}`;
        }),
      ),
    ),
  );
}

const exactly = (dumps: readonly Dump[]): unknown[] =>
  dumps.map(({ kinds, rows }) =>
    rows.map((row) =>
      row.flatMap((value, c) =>
        kinds[c] === "random" ? [] : [value === null ? null : String(value as string | number)],
      ),
    ),
  );

const EVENTS = ["INSERT", "UPDATE", "DELETE"] as const;
type Event = (typeof EVENTS)[number];
interface Body {
  readonly sql: string;
  readonly states: readonly State[];
  /** It calls `nextval` or `currval` of the sequence `src.n` may take its values from. */
  readonly shares?: boolean;
}

/** Histories of every seed whose first trigger is chosen (`body` by number). */
const CHOSEN: Readonly<
  Record<
    number,
    { readonly event: Event; readonly timing: "BEFORE" | "AFTER"; readonly body: number }
  >
> = {
  1: { event: "INSERT", timing: "AFTER", body: 8 },
  2: { event: "INSERT", timing: "BEFORE", body: 7 },
};

const RETURNED: readonly Kind[] = ["random", "n", "plain", "plain", "random", "random"];
const RETURNING = " RETURNING id, n, k, v, r, token";

for (const seed of seedsFor("next-trigger-defaults", [0xde01, 0xde02, 0xde03, 0xde04]))
  it(`computes each generated value once per row (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 14; history++) {
      reach.beginHistory();
      const label = `seed ${String(seed)} history ${String(history)}`;
      triggerBatchTuning.rows = one([4, 16, BATCH_ROWS]);
      // A sequence whose reservation has to wait for the store hands its values out later.
      const waits = chance(0.3);
      const nextFor = Reflect.get(Sequences.prototype, "nextFor");
      const waiting = waits
        ? vi.spyOn(Sequences.prototype, "nextFor").mockImplementation(async function (
            this: Sequences,
            ...call
          ) {
            await Promise.resolve();
            return nextFor.apply(this, call);
          })
        : null;
      const backend = new MemoryBackend();
      let batched = await MinnowDatabase.open({ backend });
      const single = await MinnowDatabase.open({ backend: new MemoryBackend() });
      const ran: string[] = [];
      const outside = (): Pair => ({
        batched: batched,
        single: single,
      });
      const all = async (on: Pair, sql: string, pgSql = sql): Promise<void> => {
        ran.push(sql);
        await on.batched.execute(sql);
        await rowByRow(() => on.single.execute(sql));
        await pg.exec(pgSql);
      };

      const chosen = CHOSEN[history];
      const numbered: string = one([
        "GENERATED ALWAYS AS IDENTITY",
        "GENERATED BY DEFAULT AS IDENTITY",
        "DEFAULT nextval('s1')",
        "DEFAULT nextval('s1')",
      ]);
      const shared = chosen !== undefined || numbered.startsWith("DEFAULT");
      const byKey = chance(0.6);
      const generated = chance(0.4);
      const references = chance(0.3);
      await pg.exec("ROLLBACK");
      await pg.exec("DROP TABLE IF EXISTS src, audit, plain, stats CASCADE");
      await pg.exec("DROP SEQUENCE IF EXISTS s1; DROP SEQUENCE IF EXISTS s2");
      await all(outside(), "CREATE SEQUENCE s1");
      await all(outside(), "CREATE SEQUENCE s2");
      await all(
        outside(),
        `CREATE TABLE src (id UUID ${byKey ? "UNIQUE NOT NULL" : "PRIMARY KEY"} DEFAULT gen_random_uuid(), n INT ${shared ? "DEFAULT nextval('s1')" : numbered}, k INT ${byKey ? "PRIMARY KEY" : "UNIQUE"}, v INT CHECK (v < 900), r DOUBLE PRECISION DEFAULT random(), token UUID${
          generated ? ", twice INT GENERATED ALWAYS AS (v * 2) STORED" : ""
        })`,
      );
      await all(
        outside(),
        `CREATE TABLE audit (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, what TEXT, src UUID${
          references ? " REFERENCES src (id) ON DELETE CASCADE" : ""
        }, n INT, r DOUBLE PRECISION, token UUID DEFAULT gen_random_uuid(), extra INT DEFAULT nextval('s2'))`,
      );
      await all(
        outside(),
        "CREATE TABLE plain (what TEXT, note UUID, k INT, n INT, own INT, extra INT, twice INT)",
      );
      await all(
        outside(),
        "CREATE TABLE stats (k INT PRIMARY KEY, hits INT, mark UUID, extra INT, trace TEXT)",
      );
      await all(
        outside(),
        "INSERT INTO stats SELECT g, 0, NULL, NULL, '' FROM generate_series(0, 4) s(g)",
      );

      const body = (event: Event, choice = pick(12)): Body => {
        const side = event === "INSERT" ? "NEW" : event === "DELETE" ? "OLD" : one(["OLD", "NEW"]);
        const at = (column: string): string => `${side}.${column}`;
        const trace = `hits = hits + 1, trace = trace || CAST(${at("k")} AS TEXT) || ','`;
        const key = `WHERE k = ${at("v")} % 5`;
        switch (choice) {
          case 0:
          case 1:
            return {
              sql: `INSERT INTO audit (what, src, n, r) VALUES ('a', ${at("id")}, ${at("n")}, ${at("r")})`,
              states: ["body inserts into an identity table"],
            };
          case 2:
            return {
              sql: `INSERT INTO audit (what, src, n, token) VALUES ('b', ${at("id")}, NULL, ${at("token")}), ('c', NULL, ${at("n")}, DEFAULT)`,
              states: [
                "body inserts into an identity table",
                "body inserts several rows with defaults",
              ],
            };
          case 3:
            return {
              sql: `INSERT INTO plain VALUES ('d', ${at("id")}, ${at("k")}, ${at("n")}, NULL, nextval('s2'), ${generated ? at("twice") : "NULL"})`,
              states: ["body calls nextval"],
            };
          case 4:
            return {
              sql: `INSERT INTO plain VALUES ('e', gen_random_uuid(), ${at("k")}, ${at("n")}, NULL, NULL, NULL)`,
              states: ["body calls gen_random_uuid"],
            };
          case 5:
            return {
              sql: `UPDATE stats SET mark = gen_random_uuid(), ${trace} ${key}`,
              states: ["body updates with gen_random_uuid"],
            };
          case 6:
            return {
              sql: `UPDATE stats SET extra = nextval('s2'), ${trace} ${key}`,
              states: ["body calls nextval", "body updates with nextval"],
            };
          case 7:
            return {
              sql: `INSERT INTO plain VALUES ('f', ${at("token")}, ${at("k")}, NULL, nextval('s1'), NULL, NULL)`,
              states: ["body calls nextval"],
              shares: true,
            };
          case 8:
            return {
              sql: `INSERT INTO plain VALUES ('g', ${at("id")}, ${at("k")}, NULL, currval('s1'), NULL, NULL)`,
              states: ["body reads currval"],
              shares: true,
            };
          case 9:
            return {
              sql: `INSERT INTO plain VALUES ('h', gen_random_uuid(), ${at("k")}, NULL, NULL, nextval('s2'), NULL)`,
              states: ["body calls nextval", "body calls gen_random_uuid"],
            };
          case 10:
            return { sql: `UPDATE stats SET mark = ${at("id")}, ${trace} ${key}`, states: [] };
          default:
            return {
              sql: `INSERT INTO plain (what, k) VALUES ('i', CASE WHEN random() < 2 THEN ${at("k")} END)`,
              states: [],
            };
        }
      };
      const triggers: Array<{ event: Event; timing: "BEFORE" | "AFTER"; bodies: Body[] }> = [];
      const count = 1 + pick(3);
      for (let t = 0; t < count; t++) {
        const event: Event =
          t === 0 ? (chosen?.event ?? one(["INSERT", "INSERT", "UPDATE", "DELETE"])) : one(EVENTS);
        const timing = (t === 0 ? chosen?.timing : null) ?? (chance(0.3) ? "BEFORE" : "AFTER");
        const bodies = Array.from({ length: 1 + pick(2) }, (_, at) =>
          body(event, t + at === 0 ? chosen?.body : undefined),
        ).filter(
          ({ sql }) =>
            // `currval` needs a value in this session: the INSERT itself takes one.
            !(sql.includes("currval") && !(shared && event === "INSERT" && timing === "AFTER")) &&
            // A row that is not there yet, or no longer, cannot be referenced.
            !(references && sql.includes("audit") && (timing === "BEFORE" || event === "DELETE")),
        );
        if (bodies.length === 0) continue;
        const text = bodies.map(({ sql }) => `${sql};`).join(" ");
        const name = `t${String(t)}`;
        const head = `CREATE TRIGGER ${name} ${timing} ${event} ON src FOR EACH ROW`;
        const result = timing === "AFTER" ? "NULL" : event === "DELETE" ? "OLD" : "NEW";
        await all(
          outside(),
          `${head} BEGIN ${text} END`,
          `CREATE OR REPLACE FUNCTION f_${name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${text} RETURN ${result}; END $$; ${head} EXECUTE FUNCTION f_${name}()`,
        );
        triggers.push({ event, timing, bodies });
      }

      const TABLES: ReadonlyArray<{ readonly sql: string; readonly kinds: readonly Kind[] }> = [
        {
          sql: `SELECT id, n, k, v, r, token${generated ? ", twice" : ""} FROM src ORDER BY k`,
          kinds: [...RETURNED, "plain"],
        },
        {
          sql: "SELECT id, what, src, n, r, token, extra FROM audit ORDER BY id",
          kinds: ["audit", "plain", "random", "n", "random", "random", "s2"],
        },
        {
          // In the order the triggers wrote them.
          sql: "SELECT what, note, k, n, own, extra, twice FROM plain",
          kinds: ["plain", "random", "plain", "n", shared ? "n" : "s1", "s2", "plain"],
        },
        {
          sql: "SELECT k, hits, mark, extra, trace FROM stats ORDER BY k",
          kinds: ["plain", "plain", "random", "s2", "plain"],
        },
      ];
      /** Nothing has failed or run twice so far: every sequence value is PostgreSQL's. */
      let exact = true;
      const compare = async (
        on: Pair,
        why: string,
        returned?: readonly [unknown[][], unknown[][], unknown[][]],
      ): Promise<void> => {
        const context = `${label}: ${why}\nafter\n${ran.join("\n")}`;
        const dump = async (
          read: (sql: string) => Promise<unknown[][]>,
          rows: unknown[][] = [],
        ): Promise<Dump[]> => {
          const dumps: Dump[] = [{ kinds: RETURNED, rows }];
          for (const { sql, kinds } of TABLES) dumps.push({ kinds, rows: await read(sql) });
          return dumps;
        };
        const expected = await dump(
          async (sql) => (await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows,
          returned?.[2],
        );
        for (const [name, runner, rows] of [
          ["row by row", on.single, returned?.[1]],
          ["in batches", on.batched, returned?.[0]],
        ] as const) {
          const actual = await dump(async (sql) => (await runner.query(sql)).tuples(), rows);
          expect(canonical(actual), `${name}: ${context}`).toEqual(canonical(expected));
          if (exact) expect(exactly(actual), `${name}: ${context}`).toEqual(exactly(expected));
        }
      };

      let nextKey = 1;
      let present: number[] = [];
      let moved = false;
      const newRows = (rows: number, known = 0): Row[] =>
        Array.from({ length: rows }, () => ({
          k: chance(known) && present.length > 0 ? one(present) : nextKey++,
          v: chance(0.004) ? 950 : pick(60),
        }));
      const values = (rows: readonly Row[]): string =>
        rows.map(({ k, v }) => `(${String(k)}, ${String(v)})`).join(", ");
      /** No key twice: ON CONFLICT DO UPDATE refuses to touch a row again. */
      const distinct = (rows: readonly Row[]): Row[] =>
        rows.filter(({ k }, at) => rows.findIndex((row) => row.k === k) === at);

      const step = async (on: Pair): Promise<boolean> => {
        // Where updated rows lie, and so the order the next UPDATE or DELETE fires in, is each
        // engine's own: start over, or, where a foreign key forbids TRUNCATE, read no more in
        // that order.
        if (moved && !references) {
          await all(on, "DELETE FROM audit");
          await all(on, "TRUNCATE src");
          present = [];
          moved = false;
        }
        const states: State[] = [];
        const events = new Set<Event>();
        const returning = chance(0.4);
        const suffix = returning ? RETURNING : "";
        let choice = present.length < 6 ? pick(4) : pick(12);
        if (moved && choice >= 8 && choice < 11) choice = 11;
        let sql: string;
        let rows: Row[] = [];
        let call: "insert" | "upsert" | null = null;
        /** Rows the statement computes a default of `n` for. */
        let numberedRows = 0;
        if (choice < 4) {
          rows = newRows(chance(0.2) ? 1 : 2 + pick(24));
          numberedRows = rows.length;
          events.add("INSERT");
          if (choice === 0 && !returning) {
            const from = nextKey;
            nextKey += 12;
            rows = Array.from({ length: 12 }, (_, at) => ({ k: from + at, v: (from + at) % 50 }));
            numberedRows = rows.length;
            sql = `INSERT INTO src (k, v) SELECT g, g % 50 FROM generate_series(${String(from)}, ${String(from + 11)}) s(g)`;
            states.push("INSERT SELECT");
          } else {
            sql = `INSERT INTO src (k, v) VALUES ${values(rows)}${suffix}`;
            if (choice === 1 && !returning) call = "insert";
            states.push(call === null ? "INSERT VALUES" : "db.insert");
            if (rows.length === 1) states.push("INSERT of one row");
            if (returning) states.push("INSERT RETURNING");
          }
        } else if (choice < 8) {
          rows = distinct(newRows(2 + pick(12), 0.5));
          numberedRows = rows.length;
          events.add("INSERT");
          if (choice === 4) {
            sql = `INSERT INTO src (k, v) VALUES ${values(rows)} ON CONFLICT (k) DO NOTHING${suffix}`;
            states.push("ON CONFLICT DO NOTHING");
          } else if (choice === 5 && byKey && !returning) {
            sql = `INSERT INTO src (k, v) VALUES ${values(rows)} ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v`;
            call = "upsert";
            events.add("UPDATE");
            states.push("db.upsert");
          } else {
            const token = one(["gen_random_uuid()", "EXCLUDED.id", "src.id"]);
            const where = chance(0.4) ? " WHERE src.v % 2 = 0" : "";
            sql = `INSERT INTO src (k, v) VALUES ${values(rows)} ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v, token = ${token}${where}${suffix}`;
            events.add("UPDATE");
            states.push("ON CONFLICT DO UPDATE");
          }
          if (returning) states.push("ON CONFLICT RETURNING");
        } else if (choice < 10) {
          const part = `k % ${String(one([1, 2, 3]))} = 0`;
          const extra = !shared || chance(0.5);
          sql = `UPDATE src SET token = gen_random_uuid()${extra ? "" : ", n = nextval('s1')"}, v = v + 1 WHERE ${part}${suffix}`;
          if (!extra) numberedRows = present.length;
          events.add("UPDATE");
          states.push("UPDATE of generated values");
          if (returning) states.push("UPDATE RETURNING");
        } else if (choice === 10) {
          sql = `DELETE FROM src WHERE k % ${String(one([2, 3]))} = 0${suffix}`;
          events.add("DELETE");
          if (returning) states.push("DELETE RETURNING");
        } else {
          rows = distinct(newRows(2 + pick(12), 0.5));
          sql = `MERGE INTO src USING (VALUES ${values(rows)}) AS s (k, v) ON src.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v, token = gen_random_uuid() WHEN NOT MATCHED THEN INSERT (k, v, token) VALUES (s.k, s.v, gen_random_uuid())`;
          events.add("INSERT").add("UPDATE");
          states.push("MERGE");
        }
        ran.push(call === null ? sql : `${sql} -- db.${call}`);
        const fired = triggers.filter(({ event }) => events.has(event));
        // Minnow computes every row of an INSERT or UPDATE first; PostgreSQL lets the BEFORE
        // trigger of one row take its value before the next row's.
        const takesShared =
          !sql.startsWith("MERGE") &&
          numberedRows > 1 &&
          (events.has("INSERT") ? shared : sql.includes("nextval('s1')")) &&
          fired.some(
            ({ timing, bodies }) => timing === "BEFORE" && bodies.some(({ shares }) => shares),
          );
        const run = (runner: Runner): Promise<Outcome> =>
          (call === null ? runner.execute(sql) : runner[call]("src", rows)).then(
            (answer) => ({
              count: answer.affectedRows ?? -1,
              returned: sql.includes(" RETURNING ") ? answer.tuples() : [],
            }),
            failed,
          );
        for (const key of Object.keys(triggerBatchWork) as Array<keyof typeof triggerBatchWork>)
          triggerBatchWork[key] = 0;
        // Batches given up with the values already computed and shown to the bodies.
        const giveUp = chance(0.2);
        const spy = giveUp
          ? vi.spyOn(TriggerBatches.prototype, "run").mockImplementation(async function (
              this: TriggerBatches,
            ) {
              spy?.mockRestore();
              await this.run();
              throw new Error("batches given up");
            })
          : null;
        const native = await run(on.batched);
        spy?.mockRestore();
        const work = { ...triggerBatchWork };
        const reference = await rowByRow(() => run(on.single));
        const context = `${label}: ${sql}\nafter\n${ran.join("\n")}`;
        if (takesShared && !("state" in reference && reference.state !== "0A000")) {
          const updates = sql.startsWith("UPDATE");
          const matched = updates ? "count" in reference && reference.count < 2 : false;
          if (!matched) {
            expect(reference, `row by row: ${context}`).toEqual({ state: "0A000" });
            expect(native, context).toEqual({ state: "0A000" });
            reach.reach("refused: a sequence shared with a BEFORE trigger");
            exact = false;
            // PostgreSQL skips it, and its place in the transaction is lost with it.
            return false;
          }
        }
        const expected = await pg
          .query<unknown[]>(sql, [], { rowMode: "array" })
          .then(
            (answer): Outcome => ({ count: answer.affectedRows ?? -1, returned: answer.rows }),
            failed,
          );
        if (work.fallbacks > 0 || "state" in expected) exact = false;
        const summary = (result: Outcome): Outcome =>
          "state" in result ? result : { count: result.count, returned: [] };
        expect(summary(reference), `row by row: ${context}`).toEqual(summary(expected));
        expect(summary(native), context).toEqual(summary(expected));
        if ("state" in native || "state" in reference || "state" in expected) {
          reach.reach("statement failed");
          return false;
        }
        for (const row of rows)
          if (!present.includes(row.k as number)) present.push(row.k as number);
        if (events.has("DELETE") || events.has("INSERT")) {
          const { rows: left } = await pg.query<{ k: number }>("SELECT k FROM src ORDER BY k");
          present = left.map(({ k }) => k);
        }
        moved ||= events.has("UPDATE");
        await compare(on, "after the statement", [
          native.returned as unknown[][],
          reference.returned as unknown[][],
          expected.returned as unknown[][],
        ]);

        if (fired.length === 0) return true;
        for (const state of states) reach.reach(state);
        reach.reach(shared ? "nextval default" : "identity column");
        if (generated) reach.reach("generated column");
        if (waits) reach.reach("sequence values waited for");
        for (const { timing, bodies } of fired) {
          reach.reach(`${timing} body`);
          for (const { states: met, shares } of bodies) {
            for (const state of met) reach.reach(state);
            if (shares === true && shared) reach.reach("body shares the statement's sequence");
          }
        }
        if (work.fallbacks > 0) {
          reach.reach("batches given up");
          if (native.returned.length > 0) reach.reach("batches given up with RETURNING");
        } else if (work.events > 0) {
          reach.reach("bodies ran in batches");
          if (native.returned.length > 0) reach.reach("RETURNING in batches");
          if (sql.includes("ON CONFLICT")) reach.reach("ON CONFLICT in batches");
        } else if (native.count > 0) reach.reach("statement ran row by row");
        return true;
      };

      for (let k = 0; k < 7; k++) {
        if (chance(0.25)) {
          ran.push("BEGIN");
          await pg.exec("BEGIN");
          await batched.transaction((left) =>
            single.transaction(async (right) => {
              const on = { batched: left, single: right } as unknown as Pair;
              for (let s = 0; s < 2; s++) {
                const known = [...present];
                const order = moved;
                await all(on, "SAVEPOINT s");
                const done = await step(on);
                if (!done || chance(0.4)) {
                  await all(on, "ROLLBACK TO SAVEPOINT s");
                  present = known;
                  moved = order;
                  if (done) reach.reach("savepoint rolled back");
                }
                await compare(on, "in its transaction");
              }
            }),
          );
          ran.push("COMMIT");
          await pg.exec("COMMIT");
        } else await step(outside());
        await compare(outside(), "committed");
      }
      expect((await batched.checkIntegrity()).ok, label).toBe(true);
      if (chance(0.3)) {
        await batched.close();
        batched = await MinnowDatabase.open({ backend });
        reach.reach("reopened");
        exact = false; // The rest of a reserved block is skipped.
        await compare(outside(), "reopened");
        // `currval` has no value in the new session until the statement takes one.
        await step(outside());
      }
      await batched.close();
      await single.close();
      waiting?.mockRestore();
    }
  });
