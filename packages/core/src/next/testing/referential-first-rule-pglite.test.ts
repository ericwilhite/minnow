/**
 * Which rule refuses a statement that breaks several (write/transaction.ts `#checkWritten`,
 * owner/row-trigger-hooks.ts, owner/native-command.ts), against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's SQLSTATE and constraint name. Every written row meets the unique keys first.
 * Then come the foreign keys, as one queue of AFTER triggers: row by row, of each row the keys that
 * reference it in the order they were made, then its own references. What an action writes meets
 * NOT NULL, CHECK and unique keys at once, row by row, and what it calls for waits behind all that
 * is in the queue. A failed statement leaves nothing behind.
 *
 * Generated: up to three foreign keys to two keys of a parent, in any order and with any modes; a
 * grandchild; rules of the children that only some rows break (NOT NULL, CHECK, a unique key, one
 * reference or two whose parent is not there, a default without a parent); what the statement's own
 * rows break, of two unique keys a different row each; a trigger of the parent; UPDATE of one or both
 * keys, or DELETE. And rows that an INSERT or an UPDATE gives several references, of which some have
 * no parent. Every way of running the statement must name the same rule. And rows that one statement
 * writes twice: a table that references itself, whose rows move with their parents and set another
 * reference; a trigger body that writes the children after or before an action does, with a generated
 * reference or one it sets. No way may leave a reference without its parent.
 *
 * Without key forwarding (`keyForwardRetentionMs: 0`): the statements name keys that rows left,
 * which forwarding follows and PostgreSQL does not find.
 *
 * Limits: Minnow checks the unique keys of one write after it wrote all its rows, so a CHECK of a
 * later row is named before a repeated key of an earlier one, among the statement's own rows and,
 * by native commands, among the children of one parent row: neither has both here. A key without
 * ON UPDATE follows its parent, which PostgreSQL does not have; it is compared with ON UPDATE CASCADE
 * where no trigger makes the native commands run, which move the children of all rows together. A
 * statement that PostgreSQL refuses because two rows hold a key for a moment is
 * key-shift-pglite.test.ts's; the order of thousands of rows is referential-order.test.ts's. Where a
 * body writes children before the action does, and a generated reference has no parent then, Minnow
 * names the key of the action and PostgreSQL the other one: only the SQLSTATE is compared there.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, REFERENTIAL_FIRST_RULE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { TriggerBatches, triggerBatchTuning } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const reach = createReach("referential first rule", REFERENTIAL_FIRST_RULE_REACH);
type State = Parameters<typeof reach.reach>[0];
afterAll(() => {
  reach.assertReached();
});

const open = () => MinnowDatabase.open({ backend: new MemoryBackend(), keyForwardRetentionMs: 0 });

// One for each seed: PGlite answers 54001 to anything after some hundred refused statements.
let pg: PGlite;
beforeEach(async () => {
  pg = await PGlite.create();
}, 60_000);
afterEach(async () => {
  vi.restoreAllMocks();
  Object.assign(triggerBatchTuning, { enabled: true });
  Object.assign(rowHooksTuning, { enabled: true });
  await pg.close();
});

type Outcome = { readonly rows: number } | { readonly state: string; readonly rule: string };
/** The names given below. A primary key and NOT NULL have names of each engine's own. */
const NAMED = /^(k\d|own|(must|one|to|by)_[a-z])$/;
const outcome = (work: Promise<{ readonly affectedRows?: number | null }>): Promise<Outcome> =>
  work.then(
    ({ affectedRows }) => ({ rows: affectedRows ?? 0 }),
    (error: unknown) => {
      const { sqlState, code, constraint, constraintName } = error as {
        sqlState?: string;
        code?: string;
        constraint?: string;
        constraintName?: string;
      };
      const rule = constraint ?? constraintName ?? "";
      return { state: sqlState ?? code ?? String(error), rule: NAMED.test(rule) ? rule : "" };
    },
  );

const WAYS = ["as the engine chooses", "on the ordinary writer", "by native commands"] as const;
type Way = (typeof WAYS)[number];
async function by<T>(way: Way, work: () => Promise<T>): Promise<T> {
  if (way === "as the engine chooses") return work();
  if (way === "by native commands") {
    triggerBatchTuning.enabled = false;
    rowHooksTuning.enabled = false;
  }
  const attach = vi.spyOn(TriggerBatches.prototype, "attach").mockImplementation(() => {
    throw new Error("no batches");
  });
  try {
    return await work();
  } finally {
    attach.mockRestore();
    triggerBatchTuning.enabled = true;
    rowHooksTuning.enabled = true;
  }
}

const MODES = ["CASCADE", "SET NULL", "SET DEFAULT", "RESTRICT", "NO ACTION"] as const;
type Mode = (typeof MODES)[number];
const REFUSED: Readonly<Record<string, State>> = {
  "23001": "refused by RESTRICT",
  "23502": "refused by NOT NULL",
  "23503": "refused by a foreign key",
  "23505": "refused by a unique key",
  "23514": "refused by a CHECK",
};
const PARENTS = 12;

for (const seed of seedsFor("next-referential-first-rule", [0xfc01, 0xfc02, 0xfc03, 0xfc04]))
  it(`names the rule that PostgreSQL meets first (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;
    const other = mulberry32(seed ^ 0x2b1e);

    for (let history = 0; history < 60; history++) {
      reach.beginHistory();
      const db = await open();
      const ran: string[] = [];
      const label = (): string =>
        `seed ${String(seed)} history ${String(history)}\n${ran.join(";\n")}`;
      const both = async (sql: string, pgSql = sql): Promise<void> => {
        ran.push(sql);
        await pg.exec(pgSql);
        await db.execute(sql);
      };
      await pg.exec("DROP TABLE IF EXISTS g, c, d, a, q, r, log CASCADE");

      // ── The definitions ─────────────────────────────────────────────────────────────────────
      const deletes = chance(0.4);
      // Named by the engine's own default, which follows as CASCADE does; or any mode.
      const plain = chance(0.5);
      /** Two rules of the children and no other: the statement breaks one, or one before the other. */
      const two = chance(0.5) ? [pick(6), pick(6)] : null;
      const rule = (child: string, kind: number): boolean =>
        two === null ? chance(0.35) : two.includes(child === "c" ? kind : 3 + kind);
      const deleteModes = plain
        ? two === null
          ? (["CASCADE", "SET NULL", "RESTRICT", "NO ACTION"] as const)
          : (["SET NULL"] as const)
        : MODES;
      let named = 0;
      const key = (
        column: string,
        parent: string,
      ): { readonly mine: string; readonly theirs: string } => {
        const onDelete: Mode = one(deleteModes);
        const onUpdate: Mode = one(MODES);
        const head = `CONSTRAINT k${String(named++)} FOREIGN KEY (${column}) REFERENCES ${parent} ON DELETE ${onDelete}`;
        return plain
          ? { mine: head, theirs: `${head} ON UPDATE CASCADE` }
          : { mine: `${head} ON UPDATE ${onUpdate}`, theirs: `${head} ON UPDATE ${onUpdate}` };
      };
      const table = async (
        name: string,
        columns: readonly string[],
        keys: ReadonlyArray<ReturnType<typeof key>>,
      ): Promise<void> => {
        const text = (which: "mine" | "theirs"): string =>
          `CREATE TABLE ${name} (${[...columns, ...keys.map((one) => one[which])].join(", ")})`;
        await both(text("mine"), text("theirs"));
      };
      await both("CREATE TABLE q (id INT PRIMARY KEY)");
      await both("CREATE TABLE r (id INT PRIMARY KEY)");
      const checked = chance(0.2);
      const parentRules = checked ? ["CONSTRAINT must_a CHECK (id < 1000 OR v <> 4)"] : [];
      await table(
        "a",
        [
          "id INT PRIMARY KEY",
          "u INT",
          "v INT",
          "x INT",
          "CONSTRAINT one_u UNIQUE (u)",
          ...parentRules,
        ],
        chance(0.5)
          ? [
              {
                mine: "CONSTRAINT own FOREIGN KEY (x) REFERENCES q (id)",
                theirs: "CONSTRAINT own FOREIGN KEY (x) REFERENCES q (id)",
              },
            ]
          : [],
      );
      /** A reference that has moved, was cleared or got the default. */
      const moved = "(x IS NULL OR x >= 1000 OR x = 0)";
      const children = two !== null || chance(0.7) ? ["c", "d"] : ["c"];
      if (children.length > 1 && chance(0.5)) children.reverse();
      /** Children whose reference is one to `r` too, which no moved row has. */
      const also = new Set(children.filter(() => other() < 0.2));
      const grand = two === null && chance(0.5);
      for (const child of children) {
        const again = child === "c" && chance(0.4);
        const refs = [key("x", "a (id)"), ...(again ? [key("y", "a (u)")] : [])];
        if (chance(0.5)) refs.reverse();
        const rules = [
          ...(rule(child, 0) ? [`CONSTRAINT must_${child} CHECK (NOT ${moved} OR v <> 1)`] : []),
          ...(rule(child, 1)
            ? [
                `w INT GENERATED ALWAYS AS (CASE WHEN ${moved} AND v = 2 THEN 0 ELSE id END) STORED`,
                `CONSTRAINT one_${child} UNIQUE (w)`,
              ]
            : []),
          ...(rule(child, 2)
            ? [
                `z INT GENERATED ALWAYS AS (CASE WHEN ${moved} AND v = 3 THEN 99 ELSE 0 END) STORED`,
                `CONSTRAINT to_${child} FOREIGN KEY (z) REFERENCES q (id)`,
              ]
            : []),
          ...(also.has(child) ? [`CONSTRAINT by_${child} FOREIGN KEY (x) REFERENCES r (id)`] : []),
        ];
        const fallback = one([" DEFAULT 0", " DEFAULT 0", " DEFAULT 77", " DEFAULT 3", ""]);
        await table(
          child,
          [
            "id INT PRIMARY KEY",
            `x INT${two === null && chance(0.2) ? " NOT NULL" : ""}${fallback}`,
            "y INT",
            "v INT",
            ...(grand && child === "c" ? ["CONSTRAINT one_x UNIQUE (x)"] : []),
            ...rules,
          ],
          refs,
        );
      }
      if (grand)
        await table(
          "g",
          [
            "id INT PRIMARY KEY",
            "x INT",
            "v INT",
            `CONSTRAINT must_g CHECK (NOT ${moved} OR v <> 1)`,
          ],
          [key("x", "c (x)")],
        );

      // ── The rows ─────────────────────────────────────────────────────────────────────────────
      await both("INSERT INTO q SELECT n FROM generate_series(0, 9) s(n)");
      await both(`INSERT INTO r SELECT n FROM generate_series(0, ${String(PARENTS)}) s(n)`);
      await both(
        `INSERT INTO a VALUES ${Array.from({ length: PARENTS + 1 }, (_, n) => `(${String(n)}, ${String(100 + n)}, ${String(pick(6))}, ${String(pick(10))})`).join(", ")}`,
      );
      for (const child of children) {
        const single = grand && child === "c";
        /** What the children of a parent break, for the parents where it is the CHECK or the unique key. */
        const breaks = new Map<number, number>();
        const count = single ? PARENTS : 18;
        const rows = Array.from({ length: count }, (_, n) => {
          // A row at the default's parent counts as moved: it must break no rule from the start.
          const home = !single && chance(0.3);
          const x = home ? 0 : single ? n + 1 : 1 + pick(PARENTS);
          const y = chance(0.5) ? "NULL" : String(101 + pick(PARENTS));
          // `v` says which rule the row breaks once it has moved: one of the two, where only two are.
          let v = home || chance(0.6) ? 5 : two === null ? pick(4) : 1 + (one(two) % 3);
          if (v === 1 || v === 2) {
            v = breaks.get(x) ?? v;
            breaks.set(x, v);
          }
          return `(${String(n + 1)}, ${String(x)}, ${y}, ${String(v)})`;
        });
        await both(`INSERT INTO ${child} (id, x, y, v) VALUES ${rows.join(", ")}`);
      }
      if (grand)
        await both(
          `INSERT INTO g VALUES ${Array.from({ length: 5 }, (_, n) => `(${String(n)}, ${String(1 + pick(PARENTS))}, ${String(chance(0.6) ? 5 : 1)})`).join(", ")}`,
        );
      const fired = chance(0.2);
      if (fired) {
        const event = deletes ? "DELETE" : "UPDATE";
        const head = `CREATE TRIGGER ${one(["zlast", "afirst", '"First"'])} AFTER ${event} ON a FOR EACH ROW`;
        const body = "INSERT INTO log VALUES (OLD.id)";
        await both("CREATE TABLE log (id INT)");
        await both(
          `${head} BEGIN ${body}; END`,
          `CREATE OR REPLACE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$; ${head} EXECUTE FUNCTION f()`,
        );
      }

      // ── The statement ────────────────────────────────────────────────────────────────────────
      for (let step = 0; step < 4; step++) {
        const some = one([
          " WHERE id > 0",
          ` WHERE id > 0 AND v <> ${String(pick(6))}`,
          ` WHERE id IN (${[1, 2, 3].map(() => String(1 + pick(PARENTS))).join(", ")})`,
        ]);
        const to =
          !checked && chance(0.15)
            ? "CASE WHEN id % 5 = 4 THEN 2000 ELSE id + 1000 END"
            : "id + 1000";
        const repeats = `CASE WHEN id % 4 = ${String(Math.floor(other() * 4))} THEN 3000 ELSE u + 1000 END`;
        const sets = [
          ...(chance(0.8) ? [`id = ${to}`] : []),
          ...(chance(0.6) ? [`u = ${other() < 0.2 && !checked ? repeats : "u + 1000"}`] : []),
          ...(chance(0.3) ? [`x = CASE WHEN v = ${String(pick(6))} THEN 88 ELSE x END`] : []),
        ];
        const sql = deletes
          ? `DELETE FROM a${some}`
          : `UPDATE a SET ${sets.length === 0 ? `id = ${to}` : sets.join(", ")}${some}`;
        ran.push(sql);
        const postgres = await outcome(pg.query(sql));
        let done = false;
        for (const way of plain ? WAYS.slice(0, fired ? 2 : 1) : WAYS) {
          const minnow = await by(way, () => outcome(db.execute(sql)));
          expect(minnow, `${way}: ${label()}`).toEqual(postgres);
          reach.reach(way);
          done = "rows" in minnow;
          if (done) break;
        }
        if ("state" in postgres) reach.reach(REFUSED[postgres.state] ?? "accepted");
        else reach.reach("accepted");
        if (
          "rule" in postgres &&
          /^(to|by)_/.test(postgres.rule) &&
          also.has(postgres.rule.slice(3))
        )
          reach.reach("a moved row that has two references");
        if (sql.includes("2000") && sql.includes("3000") && "rule" in postgres)
          if (postgres.state === "23505") reach.reach("two unique keys of the statement's rows");
        if (fired) reach.reach("a trigger of the parent");
        if (grand) reach.reach("grandchildren");
        reach.reach(deletes ? "DELETE" : "UPDATE");
        if (done || step === 3) {
          for (const name of [
            "a",
            ...children,
            ...(grand ? ["g"] : []),
            ...(fired ? ["log"] : []),
          ]) {
            const read = `SELECT * FROM ${name} ORDER BY id`;
            const { rows } = await pg.query<unknown[]>(read, [], { rowMode: "array" });
            expect((await db.query(read)).tuples(), `${read}\n${label()}`).toEqual(rows);
          }
          break;
        }
      }
      await db.close();
    }
  });

for (const seed of seedsFor("next-referential-first-rule", [0xfc01, 0xfc02, 0xfc03, 0xfc04]))
  it(`names the first row whose reference has no parent (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed ^ 0x5eed);
    const pick = (n: number): number => Math.floor(random() * n);
    for (let history = 0; history < 12; history++) {
      reach.beginHistory();
      const keys = ["x", "y", "z"].slice(0, 2 + pick(2));
      // More rows than one write takes, or a few.
      const count = history % 4 === 0 ? 3000 : 6;
      const inserts = pick(2) === 0;
      const fired = pick(3) === 0;
      const setup = [
        "DROP TABLE IF EXISTS e, d, q, log CASCADE",
        "CREATE TABLE q (id INT PRIMARY KEY)",
        `CREATE TABLE d (id INT PRIMARY KEY, ${keys.map((key) => `${key} INT`).join(", ")}, ${keys.map((key, k) => `CONSTRAINT k${String(k)} FOREIGN KEY (${key}) REFERENCES q (id)`).join(", ")})`,
        "CREATE TABLE e (d INT REFERENCES d (id) ON UPDATE CASCADE)",
        "CREATE TABLE log (id INT)",
        "INSERT INTO q SELECT n FROM generate_series(0, 9) s(n)",
        ...(inserts
          ? []
          : [`INSERT INTO d (id) SELECT n FROM generate_series(1, ${String(count)}) s(n)`]),
      ];
      /** For each key the row that breaks it, or 0. */
      const broken = keys.map(() => (pick(4) === 0 ? 0 : 1 + pick(count)));
      const values = keys.map(
        (_, k) => `CASE WHEN id = ${String(broken[k])} THEN 99 ELSE id % 10 END`,
      );
      const sql = inserts
        ? `INSERT INTO d SELECT id, ${values.join(", ")} FROM generate_series(1, ${String(count)}) s(id)`
        : `UPDATE d SET ${pick(2) === 0 ? "id = id + 10000, " : ""}${keys.map((key, k) => `${key} = ${String(values[k])}`).join(", ")}`;
      const trigger = `CREATE TRIGGER t AFTER ${inserts ? "INSERT" : "UPDATE"} ON d FOR EACH ROW`;
      const body = "INSERT INTO log VALUES (NEW.id)";
      for (const text of setup) await pg.exec(text);
      if (fired)
        await pg.exec(
          `CREATE OR REPLACE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$; ${trigger} EXECUTE FUNCTION f()`,
        );
      const postgres = await outcome(pg.query(sql));
      const label = `seed ${String(seed)} history ${String(history)}\n${[...setup, ...(fired ? [trigger] : []), sql].join(";\n")}`;
      for (const way of WAYS) {
        const db = await open();
        for (const text of setup.slice(1)) await db.execute(text);
        if (fired) await db.execute(`${trigger} BEGIN ${body}; END`);
        expect(await by(way, () => outcome(db.execute(sql))), `${way}: ${label}`).toEqual(postgres);
        await db.close();
      }
      if (broken.some((row, k) => row > 0 && broken.some((other, j) => j < k && other > row)))
        reach.reach("a later key without its parent in an earlier row");
    }
  });

for (const seed of seedsFor("next-referential-first-rule", [0xfc01, 0xfc02, 0xfc03, 0xfc04]))
  it(`leaves no reference without its parent where rows are written twice (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed ^ 0x7a1c);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    // Rows in the order they were written, as here: the first one that breaks a rule names it.
    for (const scan of ["indexscan", "indexonlyscan", "bitmapscan"])
      await pg.exec(`SET enable_${scan} = off`);
    for (let history = 0; history < 20; history++) {
      reach.beginHistory();
      /** Rows that move with their parents and set their other reference. */
      const chosen = history % 8 === 0;
      const self = chosen || chance(0.4);
      const parent = self ? "a" : "p";
      const deletes = !chosen && chance(0.5);
      const generated = !chosen && chance(0.5);
      // A trigger cannot write to its own table.
      const fired = !self && chance(0.85);
      // Without ON UPDATE a key follows its parent, as in the test above.
      const plain = chance(chosen ? 0.5 : 0.3);
      const mode: Mode = one([...MODES, "CASCADE", "SET NULL", "SET NULL"]);
      const fallback = one(["", " DEFAULT 0", " DEFAULT 77"]);
      /** A parent that is there, or none. */
      const some = (): string => one(["5", "77"]);
      const x = generated
        ? `x INT GENERATED ALWAYS AS (CASE WHEN up IS NULL OR up >= 1000 THEN ${some()} WHEN up = 0 THEN ${some()} END) STORED`
        : "x INT";
      const up = `CONSTRAINT k0 FOREIGN KEY (up) REFERENCES ${parent} (id) ON DELETE ${mode}`;
      const swapped = chance(0.5);
      const keys = (first: string): string => {
        const both = [first, "CONSTRAINT k1 FOREIGN KEY (x) REFERENCES r (id)"];
        return (swapped ? both.reverse() : both).join(", ");
      };
      const table = (first: string): string =>
        `CREATE TABLE a (id INT PRIMARY KEY, up INT${fallback}, ${x}, v INT, ${keys(first)})`;
      // Parents that every statement may take: a row that is written once has its reference checked,
      // so a statement shows a check that is missing only where it writes each bad row again.
      const rows = Array.from({ length: 9 }, (_, n) =>
        [n, 1 + pick(self ? Math.max(n, 1) : 5), pick(10), pick(4)].map(String),
      ).map(([id, home, r, v]) => `(${[id, home, ...(generated ? [] : [r]), v].join(", ")})`);
      const setup = [
        "CREATE TABLE r (id INT PRIMARY KEY)",
        "CREATE TABLE p (id INT PRIMARY KEY, v INT)",
        "INSERT INTO r SELECT n FROM generate_series(0, 9) s(n)",
        "INSERT INTO p SELECT n, n % 4 FROM generate_series(0, 5) s(n)",
      ];
      const fill = `INSERT INTO a (id, up, ${generated ? "" : "x, "}v) VALUES ${rows.join(", ")}`;

      // A body that writes the children, most often after the action did ("RI_…" is the name of its
      // trigger).
      const name = one(["z", "z", "A"]);
      const event = deletes ? "DELETE" : "UPDATE";
      const trigger = `CREATE TRIGGER "${name}" AFTER ${event} ON ${parent} FOR EACH ROW`;
      const bodySets = ["v = v + 100", ...(!generated && chance(0.6) ? [`x = ${some()}`] : [])];
      const all = chance(0.7);
      const body = `UPDATE a SET ${bodySets.join(", ")}${all ? "" : " WHERE id > OLD.id"}`;

      const onUpdate =
        plain || chosen ? "CASCADE" : one([...MODES, "CASCADE", "CASCADE", "SET NULL"]);
      const ran = [...setup, table(plain ? up : `${up} ON UPDATE ${onUpdate}`), fill];
      await pg.exec("DROP TABLE IF EXISTS a, p, r CASCADE");
      for (const sql of [...setup, table(`${up} ON UPDATE ${onUpdate}`), fill]) await pg.exec(sql);
      if (fired) {
        await pg.exec(
          `CREATE OR REPLACE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$; ${trigger} EXECUTE FUNCTION f()`,
        );
        ran.push(`${trigger} BEGIN ${body}; END`);
      }
      /** The other key where PostgreSQL names one: see the limits above. */
      const early = fired && generated && name === "A";
      const told = (end: Outcome): Outcome =>
        "state" in end && early ? { ...end, rule: "" } : end;
      const databases: Array<readonly [Way, MinnowDatabase]> = [];
      for (const way of plain && fired ? WAYS.slice(0, 2) : WAYS) {
        const db = await open();
        for (const sql of ran) await db.execute(sql);
        databases.push([way, db]);
      }

      for (let step = 0; step < 3; step++) {
        const where = one([
          "id > 0",
          "id > 0",
          `id > 0 AND v <> ${String(pick(4))}`,
          "id IN (1, 2)",
        ]);
        const sets = [
          ...(chance(0.85) ? ["id = id + 1000"] : ["v = v + 0"]),
          ...(self && !generated && chance(0.7)
            ? [
                `x = ${one([some(), some(), "x", `CASE WHEN v = ${String(pick(4))} THEN 99 ELSE x END`])}`,
              ]
            : []),
        ];
        const sql = deletes
          ? `DELETE FROM ${parent} WHERE ${where}`
          : `UPDATE ${parent} SET ${sets.join(", ")} WHERE ${where}`;
        ran.push(sql);
        const label = `seed ${String(seed)} history ${String(history)}\n${ran.join(";\n")}`;
        const taken = `(SELECT id FROM ${parent} WHERE ${where})`;
        /** Rows that the action writes; of a table that references itself, those the statement takes too. */
        const { rows: children } = await pg.query(
          `SELECT id FROM a WHERE up IN ${taken}${self ? ` AND id IN ${taken}` : ""}`,
        );
        const postgres = await outcome(pg.query(sql));
        const after = ["a", "p"].map((name) => `SELECT * FROM ${name} ORDER BY id`);
        const want: unknown[][][] = [];
        for (const read of after)
          want.push((await pg.query<unknown[]>(read, [], { rowMode: "array" })).rows);
        const orphans = `SELECT a.id, a.up, a.x FROM a LEFT JOIN ${parent} b ON b.id = a.up LEFT JOIN r ON r.id = a.x WHERE a.up IS NOT NULL AND b.id IS NULL OR a.x IS NOT NULL AND r.id IS NULL`;
        for (const [way, db] of databases) {
          const minnow = await by(way, () => outcome(db.execute(sql)));
          expect((await db.query(orphans)).tuples(), `${way}: no parent: ${label}`).toEqual([]);
          expect(told(minnow), `${way}: ${label}`).toEqual(told(postgres));
          for (const [n, read] of after.entries())
            expect((await db.query(read)).tuples(), `${way}: ${read}: ${label}`).toEqual(want[n]);
        }

        const written = ["CASCADE", "SET NULL", "SET DEFAULT"].slice(deletes ? 1 : 0);
        if (children.length === 0 || !written.includes(deletes ? mode : onUpdate)) continue;
        const end =
          "rows" in postgres
            ? "accepted"
            : postgres.rule === "k1"
              ? "refused for the other key"
              : null;
        if (end === null) continue;
        if (self && !deletes && sets.length > 1 && onUpdate === "CASCADE")
          reach.reach(`a row that moves with its parent and sets its other reference: ${end}`);
        if (fired && all && name === "z")
          reach.reach(
            `a body writes what an action wrote${generated ? ", with a generated reference" : ""}: ${end}`,
          );
      }
      for (const [, db] of databases) await db.close();
    }
  });

it("does not ask for a reference that an UPDATE sets to what it was", async () => {
  // The body runs before the foreign key acts: its row still holds the key of the deleted parent.
  const setup = [
    "CREATE TABLE p (id INT PRIMARY KEY)",
    "CREATE TABLE c (id INT PRIMARY KEY, x INT REFERENCES p (id) ON DELETE CASCADE, v INT)",
    "INSERT INTO p VALUES (1), (2)",
    "INSERT INTO c VALUES (11, 1, 0), (12, 2, 0)",
  ];
  const trigger = 'CREATE TRIGGER "First" AFTER DELETE ON p FOR EACH ROW';
  const body = "UPDATE c SET x = x + 0, v = 1 WHERE x = OLD.id";
  const sql = "DELETE FROM p WHERE id = 1";
  for (const text of setup) await pg.exec(text);
  await pg.exec(
    `CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$; ${trigger} EXECUTE FUNCTION f()`,
  );
  expect(await outcome(pg.query(sql))).toEqual({ rows: 1 });
  for (const way of WAYS) {
    const db = await open();
    for (const text of setup) await db.execute(text);
    await db.execute(`${trigger} BEGIN ${body}; END`);
    expect(await by(way, () => outcome(db.execute(sql))), way).toEqual({ rows: 1 });
    expect((await db.query("SELECT * FROM c")).tuples(), way).toEqual([[12, 2, 0]]);
    await db.close();
  }
});

it.each([
  [
    "a table that references itself: no trigger, and its rows follow their parent",
    [
      "CREATE TABLE r (id INT PRIMARY KEY)",
      "CREATE TABLE a (id INT PRIMARY KEY, up INT REFERENCES a (id), x INT CONSTRAINT k1 REFERENCES r (id))",
      "INSERT INTO r VALUES (1)",
      "INSERT INTO a SELECT n, 1, 1 FROM generate_series(1, 5000) s(n)",
    ],
    null,
    "UPDATE a SET id = id + 10000, x = 99 WHERE id < 3",
  ],
  [
    "a trigger body that updates what SET NULL wrote",
    [
      "CREATE TABLE p (id INT PRIMARY KEY)",
      "CREATE TABLE r (id INT PRIMARY KEY)",
      "CREATE TABLE a (id INT PRIMARY KEY, up INT REFERENCES p (id) ON DELETE SET NULL, x INT GENERATED ALWAYS AS (CASE WHEN up IS NULL THEN 5 END) STORED CONSTRAINT k1 REFERENCES r (id), v INT)",
      "INSERT INTO p VALUES (1), (2), (3)",
      "INSERT INTO a (id, up, v) VALUES (11, 1, 0), (12, 2, 0)",
    ],
    "UPDATE a SET v = v + 1",
    "DELETE FROM p WHERE id < 3",
  ],
])(
  "leaves no row without its parent where one statement writes it twice: %s",
  async (_, setup, body, sql) => {
    const trigger = 'CREATE TRIGGER "z" AFTER DELETE ON p FOR EACH ROW';
    // PostgreSQL has no key that follows without ON UPDATE.
    for (const text of setup)
      await pg.exec(text.replace("REFERENCES a (id)", "REFERENCES a (id) ON UPDATE CASCADE"));
    if (body !== null)
      await pg.exec(
        `CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$; ${trigger} EXECUTE FUNCTION f()`,
      );
    expect(await outcome(pg.query(sql))).toEqual({ state: "23503", rule: "k1" });
    for (const way of WAYS) {
      const db = await open();
      for (const text of setup) await db.execute(text);
      if (body !== null) await db.execute(`${trigger} BEGIN ${body}; END`);
      const end = await by(way, () => outcome(db.execute(sql)));
      const orphans =
        "SELECT count(*)::int FROM a LEFT JOIN r ON r.id = a.x WHERE a.x IS NOT NULL AND r.id IS NULL";
      expect((await db.query(orphans)).tuples(), way).toEqual([[0]]);
      expect(end, way).toEqual({ state: "23503", rule: "k1" });
      await db.close();
    }
  },
);
