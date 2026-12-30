/**
 * ON DELETE SET DEFAULT and the actions ON UPDATE names, run for all parent rows of a statement
 * together (write/transaction.ts `#checkWritten`), against PostgreSQL (PGlite) and against the same
 * engine running them parent by parent, on the ordinary writer (owner/row-trigger-hooks.ts) and by
 * its own commands (owner/referential-mutations.ts).
 *
 * Law: PostgreSQL's rows, row counts and SQLSTATEs. It runs the action of one parent row after the
 * other; the children's own constraints, triggers and references apply to what an action writes,
 * RESTRICT refuses any child of a key that changed, NO ACTION only where no other row took the key,
 * and SET DEFAULT needs the default's parent to be there. A failed statement leaves nothing behind.
 *
 * Generated: the modes of up to three foreign keys (two children, a grandchild), the kind of key,
 * the default, the children's rules, the statement, and which rows it takes. Statements PostgreSQL
 * refuses only because it checks a unique key at each row (Minnow checks at the end,
 * access/modify.ts) are compared with the row-by-row run alone; key-shift-pglite.test.ts has
 * PostgreSQL's rows for them.
 *
 * Without key forwarding (`keyForwardRetentionMs: 0`): the statements put rows on keys that other
 * rows left, which forwarding refuses and PostgreSQL allows.
 *
 * Limits: one row reached by two keys, a table that references itself and defaults that are not
 * constants run row by row (referential-batches-work.test.ts); memory refusals are
 * referential-pressure.test.ts's.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { createReach, REFERENTIAL_BATCH_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { TriggerBatches, triggerBatchTuning, triggerBatchWork } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { StatementImpl } from "../write/transaction.js";

const TEST_TIMEOUT_MS = heavyTestTimeout(240_000);
vi.setConfig({ testTimeout: TEST_TIMEOUT_MS });

/**
 * The engines run a statement one after the other, so the transaction of one is idle while the
 * others work. On a busy machine that takes longer than the default idle time.
 */
const transactionIdleTimeoutMs = TEST_TIMEOUT_MS;

const reach = createReach("referential batches", REFERENTIAL_BATCH_REACH);
type State = Parameters<typeof reach.reach>[0];
afterAll(() => {
  reach.assertReached();
});

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(() => pg.close());
afterEach(() => {
  triggerBatchTuning.enabled = true;
});

interface Runner {
  execute(sql: string): Promise<{ readonly affectedRows?: number | null }>;
  query(sql: string): Promise<{ tuples(): unknown[][] }>;
}
interface Databases {
  readonly batched: Runner;
  readonly writer: Runner;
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

/** The statement's batches stop before its first row. */
async function onItsWriter<T>(work: () => Promise<T>): Promise<T> {
  const attach = vi.spyOn(TriggerBatches.prototype, "attach").mockImplementation(() => {
    throw new Error("no batches");
  });
  try {
    return await work();
  } finally {
    attach.mockRestore();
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

class Undone extends Error {}

const MODES = ["CASCADE", "SET NULL", "SET DEFAULT", "RESTRICT", "NO ACTION"] as const;
type Mode = (typeof MODES)[number];
/** Key columns of the parent, and how its rows' keys are written in SQL over the number `n`. */
const KEYS = {
  int: { columns: ["id"], types: ["INT"], of: (n: string) => [n] },
  text: { columns: ["code"], types: ["TEXT"], of: (n: string) => [`'k' || (${n})`] },
  pair: { columns: ["x", "y"], types: ["INT", "TEXT"], of: (n: string) => [n, "'y'"] },
} as const;
type KeyKind = keyof typeof KEYS;

const FALLBACKS = { there: 0, missing: 7777, leaves: 4 } as const;
type Fallback = keyof typeof FALLBACKS | "none";

type Statement = "delete" | "away" | "far" | "down" | "part" | "chain" | "none";

/** Histories of every seed with a chosen action, few other rules, and a chosen first statement. */
const CHOSEN: Readonly<
  Record<
    number,
    {
      readonly mode: Mode;
      readonly statement: Statement;
      readonly rows?: number;
      readonly fallback?: Fallback;
      readonly rule?: "not null" | "check" | "unique";
      /** Only parents without a child change. */
      readonly childless?: boolean;
      /** Every parent has children, whose triggers log each time an action writes one. */
      readonly logged?: boolean;
      /** The mode of a second table's key, of another parent index. */
      readonly second?: Mode;
      /** The second key is of the later parent index, the first one of the earlier. */
      readonly swapped?: boolean;
      /** One parent of so many has children. */
      readonly every?: number;
    }
  >
> = {
  0: { mode: "SET DEFAULT", statement: "delete", fallback: "there" },
  1: { mode: "CASCADE", statement: "chain" },
  2: { mode: "SET NULL", statement: "away" },
  3: { mode: "SET DEFAULT", statement: "part", fallback: "there" },
  4: { mode: "NO ACTION", statement: "away", childless: true },
  5: { mode: "RESTRICT", statement: "away", childless: true },
  6: { mode: "CASCADE", statement: "away", rows: 1_200 },
  7: { mode: "SET DEFAULT", statement: "away", fallback: "missing" },
  8: { mode: "SET DEFAULT", statement: "delete", fallback: "leaves" },
  9: { mode: "SET NULL", statement: "away", rule: "not null" },
  10: { mode: "CASCADE", statement: "far", rule: "check" },
  11: { mode: "SET DEFAULT", statement: "away", rule: "unique", fallback: "there" },
  12: { mode: "NO ACTION", statement: "down", childless: true },
  // The first parent's children take the key the second one leaves, and the third one takes.
  13: { mode: "SET DEFAULT", statement: "down", fallback: "leaves", logged: true },
  14: { mode: "NO ACTION", statement: "delete", second: "RESTRICT" },
  15: { mode: "RESTRICT", statement: "delete", second: "NO ACTION" },
  // A NULL the column does not take, and a key that is still referenced: of the first parent row.
  24: { mode: "SET NULL", rule: "not null", statement: "delete", second: "NO ACTION", every: 1 },
  25: {
    ...{ mode: "SET NULL", rule: "not null", statement: "delete", second: "NO ACTION", every: 4 },
    swapped: true,
  },
  26: {
    ...{ mode: "SET DEFAULT", rule: "not null", statement: "delete", second: "RESTRICT" },
    ...{ fallback: "none", every: 1 },
  },
  27: {
    ...{ mode: "SET DEFAULT", rule: "not null", statement: "delete", second: "RESTRICT" },
    ...{ fallback: "none", every: 4, swapped: true },
  },
};

for (const seed of seedsFor("next-referential-batches", [0xfa01, 0xfa02, 0xfa03, 0xfa04]))
  it(`runs foreign-key actions as PostgreSQL does (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 28; history++) {
      reach.beginHistory();
      const label = `seed ${String(seed)} history ${String(history)}`;
      const chosen = CHOSEN[history];
      const backend = new MemoryBackend();
      const options = { transactionIdleTimeoutMs, keyForwardRetentionMs: 0 };
      let batched = await MinnowDatabase.open({ backend, ...options });
      const plain = () => MinnowDatabase.open({ backend: new MemoryBackend(), ...options });
      const writer = await plain();
      const single = await plain();
      const outside = (): Databases => ({ batched, writer, single });
      const ran: string[] = [];
      const all = async (on: Databases, sql: string, pgSql = sql): Promise<void> => {
        ran.push(sql);
        await on.batched.execute(sql);
        await onItsWriter(() => on.writer.execute(sql));
        await rowByRow(() => on.single.execute(sql));
        await pg.exec(pgSql);
      };

      const parents = chosen?.rows ?? (chosen?.childless === true ? 40 : one([12, 40]));
      const kind: KeyKind =
        chosen?.rule === "check" || chosen?.swapped === true
          ? "int"
          : chosen?.second !== undefined
            ? "text"
            : one(["int", "int", "text", "pair"] as const);
      const key = KEYS[kind];
      const deleted = chosen?.statement === "delete" ? chosen.mode : one(MODES);
      const updated =
        chosen === undefined || chosen.statement === "delete" ? one(MODES) : chosen.mode;
      // A constant whose parent stays, is not there, or may leave in the statement; or none.
      const fallback =
        chosen?.fallback ?? one<Fallback>(["there", "there", "missing", "leaves", "none"]);
      const defaults =
        fallback === "none"
          ? key.columns.map(() => "")
          : (() => {
              const n = FALLBACKS[fallback];
              return { int: [String(n)], text: [`'k${String(n)}'`], pair: [String(n), "'y'"] }[
                kind
              ].map((value) => ` DEFAULT ${value}`);
            })();
      const free = chosen === undefined;
      const chain = chosen?.rule === "unique" || (free && chance(0.4));
      const notNull = chosen?.rule === "not null" || (free && chance(0.15));
      const generated = kind === "int" && chance(0.3);
      const checked = chosen?.rule === "check" || (free && kind !== "text" && chance(0.3));
      const fired = chosen?.logged === true || chance(0.35);
      const second =
        chosen?.second !== undefined
          ? {
              on: chosen.swapped === true ? ("text" as const) : ("int" as const),
              mode: chosen.second,
            }
          : free && chance(0.4)
            ? { on: one(["int", "text"] as const), mode: one(MODES) }
            : null;
      const refusing: readonly Mode[] = ["RESTRICT", "NO ACTION"];
      // Of a RESTRICT and a NO ACTION key of two parent indexes, the error names the one of the
      // first row PostgreSQL asks, and of that row the key made first.
      const mixed =
        second !== null &&
        second.mode !== deleted &&
        refusing.includes(second.mode) &&
        refusing.includes(deleted) &&
        KEYS[second.on].columns[0] !== key.columns[0];
      const cleared =
        second !== null &&
        notNull &&
        (deleted === "SET NULL" || (deleted === "SET DEFAULT" && fallback === "none")) &&
        refusing.includes(second.mode) &&
        KEYS[second.on].columns[0] !== key.columns[0];
      const third = chain ? one(MODES) : null;
      const fk = key.columns.map((_, c) => `f${String(c)}`);
      await pg.exec("ROLLBACK");
      await pg.exec("DROP TABLE IF EXISTS g, b, a, p, log CASCADE");
      await all(
        outside(),
        "CREATE TABLE p (id INT PRIMARY KEY, code TEXT UNIQUE, x INT, y TEXT, v INT, UNIQUE (x, y))",
      );
      await all(
        outside(),
        `CREATE TABLE a (id INT PRIMARY KEY, ${key.types
          .map(
            (type, c) => `${fk[c] ?? ""} ${type}${notNull ? " NOT NULL" : ""}${defaults[c] ?? ""}`,
          )
          .join(", ")}, v INT${generated ? ", twice INT GENERATED ALWAYS AS (f0 * 2) STORED" : ""}${
          checked ? ", CHECK (f0 < 4000)" : ""
        }${chain ? `, UNIQUE (${fk.join(", ")})` : ""}, FOREIGN KEY (${fk.join(", ")}) REFERENCES p (${key.columns.join(", ")}) ON DELETE ${deleted} ON UPDATE ${updated})`,
      );
      if (second !== null)
        await all(
          outside(),
          `CREATE TABLE b (id INT PRIMARY KEY, r ${KEYS[second.on].types[0]} DEFAULT ${second.on === "int" ? "0" : "'k0'"} REFERENCES p (${KEYS[second.on].columns[0]}) ON DELETE ${second.mode} ON UPDATE ${second.mode})`,
        );
      if (third !== null)
        await all(
          outside(),
          `CREATE TABLE g (id INT PRIMARY KEY, ${key.types.map((type, c) => `${fk[c] ?? ""} ${type}`).join(", ")}, FOREIGN KEY (${fk.join(", ")}) REFERENCES a (${fk.join(", ")}) ON DELETE ${third} ON UPDATE ${third})`,
        );
      await all(outside(), "CREATE TABLE log (event TEXT, id INT, was TEXT, now TEXT)");
      if (fired)
        for (const [event, body] of [
          ["UPDATE", "INSERT INTO log VALUES ('u', NEW.id, OLD.f0::text, NEW.f0::text)"],
          ["DELETE", "INSERT INTO log VALUES ('d', OLD.id, OLD.f0::text, NULL)"],
        ] as const) {
          const head = `CREATE TRIGGER log_${event} AFTER ${event} ON a FOR EACH ROW`;
          await all(
            outside(),
            `${head} BEGIN ${body}; END`,
            `CREATE OR REPLACE FUNCTION log_${event}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$; ${head} EXECUTE FUNCTION log_${event}()`,
          );
        }

      const tables = ["p", "a", ...(second ? ["b"] : []), ...(third ? ["g"] : [])];
      const watching = `SELECT id, ${fk.join(", ")}, v FROM a ORDER BY id`;
      const compare = async (on: Databases, why: string, withPg = true): Promise<void> => {
        for (const sql of [
          ...tables.map((table) => `SELECT * FROM ${table} ORDER BY id`),
          "SELECT * FROM log",
          // Through the index the actions use.
          `SELECT p.id, count(a.id)::int FROM p LEFT JOIN a ON ${key.columns.map((column, c) => `a.${fk[c] ?? ""} = p.${column}`).join(" AND ")} GROUP BY p.id ORDER BY p.id`,
        ]) {
          const context = `${label}: ${why}: ${sql}\nafter\n${ran.join("\n")}`;
          const native = (await on.batched.query(sql)).tuples();
          const reference = (await on.single.query(sql)).tuples();
          expect(native, context).toEqual(reference);
          expect((await on.writer.query(sql)).tuples(), `writer: ${context}`).toEqual(reference);
          if (!withPg) continue;
          const { rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
          expect(native, `PostgreSQL: ${context}`).toEqual(rows);
        }
      };

      /** Every table filled again, so that rows lie by their ids in all three. */
      const fill = async (on: Databases): Promise<void> => {
        for (const table of [...tables].reverse())
          await all(on, `DELETE FROM ${table}`, `TRUNCATE ${table} CASCADE`);
        await all(on, "DELETE FROM log", "TRUNCATE log");
        await all(
          on,
          `INSERT INTO p SELECT n * 2, 'k' || (n * 2), n * 2, 'y', n FROM generate_series(0, ${String(parents)}) s(n)`,
        );
        // Few or many children for a parent; a child of none.
        const every =
          chosen?.every ??
          (chosen?.childless === true ? 3 : chosen?.logged === true ? 1 : one([1, 3]));
        const times = chain ? 1 : chosen?.rows === undefined ? one([1, 2, 3]) : 2;
        const source = `FROM generate_series(1, ${String(times)}) t(m), generate_series(0, ${String(parents)}) s(n) WHERE n % ${String(every)} = 0 ORDER BY n, m`;
        await all(
          on,
          `INSERT INTO a (id, ${fk.join(", ")}, v) SELECT n * 3 + m, ${key.of("n * 2").join(", ")}, n ${source}`,
        );
        if (!notNull) await all(on, "INSERT INTO a (id, f0, v) VALUES (100000, NULL, 1)");
        if (second !== null)
          await all(
            on,
            `INSERT INTO b SELECT n, ${KEYS[second.on].of("n * 2").join()} FROM generate_series(0, ${String(parents)}) s(n) WHERE n % 7 = 3`,
          );
        if (third !== null)
          await all(
            on,
            `INSERT INTO g SELECT a.id, ${fk.map((column) => `a.${column}`).join(", ")} FROM a WHERE a.v % 3 = 0 AND a.f0 IS NOT NULL`,
          );
      };

      /** One statement on all three: whether it was done, and whether PostgreSQL agreed to run it. */
      const step = async (
        on: Databases,
        first: boolean,
        inTransaction = false,
      ): Promise<{ readonly done: boolean; readonly own: boolean }> => {
        const deletes =
          first && chosen !== undefined ? chosen.statement === "delete" : chance(0.35);
        const some =
          first && chosen?.childless === true
            ? "v % 3 = 1"
            : one(["id <> 0", "id <> 0", "v % 3 = 1", "v % 7 <> 3 AND id > 0", "id >= 0"]);
        const chain = inTransaction ? "away" : "chain";
        const statement: Statement =
          first && chosen !== undefined && !(inTransaction && chosen.statement === "chain")
            ? chosen.statement
            : deletes
              ? "delete"
              : one(["away", "away", "far", "down", "part", "none", chain] as const);
        const moveTo = (to: string): string =>
          `UPDATE p SET id = ${to}, code = 'k' || (${to}), x = ${to}`;
        const sql = {
          delete: `DELETE FROM p WHERE ${some}`,
          away: `${moveTo("id + 1001")} WHERE ${some}`,
          far: `${moveTo("id + 5001")} WHERE ${some}`,
          // Ascending rows: each takes the key the one before it left.
          down: `${moveTo("id - 2")} WHERE id > 0 AND NOT EXISTS (SELECT 1 FROM p q WHERE q.id = 0)`,
          part: `${moveTo("CASE WHEN v % 2 = 0 THEN id + 1001 ELSE id END")} WHERE ${some}`,
          chain: `${moveTo("id + 2")} WHERE id > 4`,
          none: `UPDATE p SET v = v + 1, id = id WHERE ${some}`,
        }[statement];
        if (statement === "down")
          for (const table of [...(third ? ["g"] : []), "a", ...(second ? ["b"] : []), "p"])
            await all(
              on,
              table === "p"
                ? "DELETE FROM p WHERE id = 0"
                : table === "b"
                  ? "DELETE FROM b WHERE id = 0"
                  : `DELETE FROM ${table} WHERE f0 = ${kind === "text" ? "'k0'" : "0"}`,
            );
        const [children] = (await on.batched.query("SELECT count(*)::int FROM a")).tuples();
        ran.push(sql);
        Object.assign(triggerBatchWork, { statements: 0, fallbacks: 0 });
        // PostgreSQL refuses it for a key two rows hold for a moment.
        const own = statement === "chain";
        const context = `${label}: ${sql}\nafter\n${ran.join("\n")}`;
        const native = await outcome(on.batched.execute(sql));
        const work = { ...triggerBatchWork };
        const reference = await rowByRow(() => outcome(on.single.execute(sql)));
        expect(native, context).toEqual(reference);
        const settled = vi.spyOn(StatementImpl.prototype, "settleUnique");
        const written = await onItsWriter(() => outcome(on.writer.execute(sql)));
        if (settled.mock.calls.length > 0 && !own && statement !== "none") {
          if (!deletes) reach.reach(`on the ordinary writer, ON UPDATE ${updated}`);
          else if (deleted === "SET DEFAULT")
            reach.reach("on the ordinary writer, ON DELETE SET DEFAULT");
        }
        settled.mockRestore();
        expect(written, `writer: ${context}`).toEqual(reference);
        if (!own) expect(native, `PostgreSQL: ${context}`).toEqual(await outcome(pg.query(sql)));
        const done = "count" in native;
        if (own) {
          if (done && native.count > 0 && work.fallbacks === 0)
            reach.reach("a key taken before it leaves");
          return { done, own };
        }

        const together = work.statements > 0 && work.fallbacks === 0;
        if (work.fallbacks > 0) reach.reach("statement run row by row after all");
        const mode = deletes ? deleted : updated;
        const states: State[] = [];
        if (mixed && deletes && "state" in native && ["23001", "23503"].includes(native.state))
          states.push("refused by a RESTRICT or a NO ACTION key of two parent indexes");
        if (cleared && deletes && "state" in native)
          states.push(
            native.state === "23502"
              ? "refused by NOT NULL before a key still referenced"
              : "refused by a key still referenced before NOT NULL",
          );
        if (work.fallbacks > 0 && done && chosen?.logged === true && first)
          states.push("children set to the default twice");
        if (together && done && native.count > 0) {
          if (deletes && mode === "SET DEFAULT") states.push("ON DELETE SET DEFAULT");
          if (!deletes && statement !== "none") {
            if (mode === "CASCADE" || mode === "SET NULL" || mode === "SET DEFAULT")
              states.push(`ON UPDATE ${mode}`);
            else if (statement === "down" && mode === "NO ACTION")
              states.push("ON UPDATE NO ACTION, another row took the key");
            else states.push(`ON UPDATE ${mode}, no child`);
            if (statement === "down") states.push("keys moved one down");
          }
          if (third !== null) states.push("grandchildren");
          if (second !== null) states.push("two referencing tables");
          if (kind === "text") states.push("text key");
          if (kind === "pair") states.push("two-column key");
          if (generated) states.push("generated column");
          if (fired) states.push("triggers of the children");
          if (Number(children?.[0]) > 2048) states.push("children beyond one write");
        } else if (work.fallbacks > 0 && "state" in native) {
          if (native.state === "23001") states.push("refused: a key still referenced");
          if (native.state === "23503") {
            if (mode === "NO ACTION") states.push("refused: a key still referenced");
            if (mode === "SET DEFAULT" && fallback === "missing")
              states.push("refused: a default without its parent");
            if (mode === "SET DEFAULT" && fallback === "leaves")
              states.push("the default is a key that leaves");
          }
          if (native.state === "23502") states.push("refused by NOT NULL");
          if (native.state === "23514") states.push("refused by a CHECK");
          if (native.state === "23505") states.push("refused by a unique key");
        }
        for (const state of states) reach.reach(state);
        return { done, own };
      };

      const live = chance(0.4) ? batched.liveQuery(watching) : null;
      const stop = live?.subscribe(() => undefined);
      for (let round = 0; round < (chosen?.rows === undefined ? 4 : 2); round++) {
        await fill(outside());
        let own = false;
        if (chance(0.3)) {
          const back = chance(0.5);
          await pg.exec("BEGIN");
          ran.push("BEGIN");
          await batched
            .transaction((left) =>
              writer.transaction((middle) =>
                single.transaction(async (right) => {
                  const on = {
                    batched: left as unknown as Runner,
                    writer: middle as unknown as Runner,
                    single: right as unknown as Runner,
                  };
                  await all(on, "SAVEPOINT s");
                  const { done } = await step(on, round === 0, true);
                  if (!done) await all(on, "ROLLBACK TO SAVEPOINT s");
                  await compare(on, "in its transaction");
                  if (back) throw new Undone();
                }),
              ),
            )
            .catch((error: unknown) => {
              if (!(error instanceof Undone)) throw error;
              reach.reach("transaction rolled back");
            });
          ran.push(back ? "ROLLBACK" : "COMMIT");
          await pg.exec(back ? "ROLLBACK" : "COMMIT");
        } else ({ own } = await step(outside(), round === 0));
        await compare(outside(), "committed", !own);
        if (live !== null && !own) {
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
        batched = await MinnowDatabase.open({ backend, ...options });
        reach.reach("reopened");
        await compare(outside(), "reopened", false);
      }
      await batched.close();
      await writer.close();
      await single.close();
    }
  });

/** With key forwarding, as an application runs: onto keys no row had, the rows are PostgreSQL's. */
const PINNED = [
  ["ON UPDATE CASCADE", "UPDATE p SET id = id + 1000 WHERE id < 30"],
  ["ON UPDATE SET NULL", "UPDATE p SET id = id + 1000 WHERE id < 30"],
  ["ON UPDATE SET DEFAULT", "UPDATE p SET id = id + 1000 WHERE id BETWEEN 1 AND 30"],
  ["ON UPDATE RESTRICT", "UPDATE p SET id = id + 1000 WHERE id < 30"],
  ["ON UPDATE NO ACTION", "UPDATE p SET id = id + 1000 WHERE id >= 38"],
  ["ON DELETE CASCADE", "DELETE FROM p WHERE id < 30"],
] as const;
for (const [actions, statement] of PINNED)
  it(`with the default retention: ${actions}, ${statement}`, async () => {
    const open = () => MinnowDatabase.open({ backend: new MemoryBackend() });
    const [batched, writer, single] = [await open(), await open(), await open()];
    const setup = [
      "DROP TABLE IF EXISTS g, b, a, p, log CASCADE",
      "CREATE TABLE p (id INT PRIMARY KEY, v INT)",
      `CREATE TABLE a (id INT PRIMARY KEY, f INT DEFAULT 0 REFERENCES p (id) ${actions}, v INT)`,
      "INSERT INTO p SELECT n, n FROM generate_series(0, 40) s(n)",
      "INSERT INTO a (id, f, v) SELECT n * 3 + m, n, n FROM generate_series(1, 2) t(m), generate_series(0, 36) s(n) ORDER BY n, m",
    ];
    for (const sql of setup) {
      if (!sql.startsWith("DROP"))
        for (const on of [batched, writer, single]) await on.execute(sql);
      await pg.exec(sql);
    }
    const expected = await outcome(pg.query(statement));
    expect(await outcome(batched.execute(statement))).toEqual(expected);
    expect(await onItsWriter(() => outcome(writer.execute(statement)))).toEqual(expected);
    expect(await rowByRow(() => outcome(single.execute(statement)))).toEqual(expected);
    for (const sql of ["SELECT * FROM p ORDER BY id", "SELECT * FROM a ORDER BY id"]) {
      const { rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
      for (const on of [batched, writer, single])
        expect((await on.query(sql)).tuples(), sql).toEqual(rows);
    }
    for (const on of [batched, writer, single]) {
      expect((await on.checkIntegrity()).ok).toBe(true);
      await on.close();
    }
  });
