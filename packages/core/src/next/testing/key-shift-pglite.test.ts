/**
 * An UPDATE that hands a parent key from one row to another (a shift, a swap, a rotation), and the
 * children that reference it with ON UPDATE CASCADE or no ON UPDATE clause.
 *
 * Law: unique keys are checked when the statement ends (docs, sql/ddl.mdx), so such an UPDATE is
 * accepted, and ON UPDATE CASCADE gives a child the new key of the row it referenced. PostgreSQL
 * checks each row and refuses the statement (23505), but it accepts the same change in two steps
 * through keys no row holds, and its rows after them are the ones expected here.
 *
 * Generated: the kind of key, one or two foreign keys of the child (over the same column or not), a
 * child whose own key holds the reference, a table that references itself, a grandchild, triggers, which rows change and how, and whether the
 * actions run for all parent rows together or parent by parent, on the ordinary writer or as native
 * commands.
 *
 * The second generated test lets the keys change at random, beside other actions, and its first law is
 * PostgreSQL itself: a statement it accepts gives the same rows. Only what it refuses for its order
 * of the unique checks (23505) is compared with the two steps.
 *
 * A child under two tables is the exception: where a row takes the key of another one, or a key clears the
 * child, an UPDATE of several rows is refused (docs, sql/dml.mdx "When two foreign keys write one
 * column"), also where PostgreSQL accepts it. crossed-keys-pglite.test.ts has more of these.
 *
 * The third generated test follows keys that change to ones no row holds, where the reference is NOT
 * ENFORCED too and the tables have rules that build text, NUMERIC or JSON.
 *
 * Limits: a child with a unique key that two foreign keys or a trigger write is not generated: native
 * commands refuse it as PostgreSQL does (23505, pinned in reused-key-pglite.test.ts). What triggers write is not compared where PostgreSQL
 * refuses the statement, as they fire twice in its two steps; those cases are pinned, as are two
 * composite keys that share a column. SET DEFAULT is not generated: PostgreSQL checks the default after
 * each of the two steps.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, KEY_FOLLOW_REACH, KEY_SHIFT_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { NativePrefixImages } from "../owner/prefix-images.js";
import { TriggerBatches, triggerBatchTuning, triggerBatchWork } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const reach = createReach("key shifts", KEY_SHIFT_REACH);
const followed = createReach("followed keys", KEY_FOLLOW_REACH);
afterAll(() => {
  reach.assertReached();
  followed.assertReached();
});

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(() => pg.close());
afterEach(() => {
  triggerBatchTuning.enabled = true;
  vi.restoreAllMocks();
});

/** Far from every key: PostgreSQL's first step moves the rows there. */
const AWAY = 100_000;
const stateOf = (work: Promise<unknown>): Promise<string | null> =>
  work.then(
    () => null,
    (error: unknown) => {
      const { sqlState, code } = error as { sqlState?: string; code?: string };
      return sqlState ?? code ?? String(error);
    },
  );

it.each(seedsFor("key-shift-pglite", [4401, 4402, 4403, 4404]))(
  "a child stays with its parent when keys change hands (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const below = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const pick = <T>(of: readonly T[]): T => of[below(of.length)] as T;
    for (let history = 0; history < 25; history++) {
      reach.beginHistory();
      const composite = chance(0.25);
      const unique = !composite && chance(0.3);
      const self = !composite && !unique && chance(0.2);
      const mode = (): string => pick(["", " ON UPDATE CASCADE", " ON UPDATE CASCADE"]);
      const key = composite ? "(t, k)" : "(k)";
      const child = composite ? "(ct, a)" : "(a)";
      const second = self || chance(0.6) ? null : pick(["a", "b"] as const);
      const grandchild = !composite && !self && second === null && chance(0.4);
      const childrenKey = grandchild ? " UNIQUE" : "";
      // The parent references itself beside its child, and the child's own key holds its reference.
      const selfToo = !self && !composite && chance(0.35);
      const line =
        !self && !grandchild && second === null && chance(0.4)
          ? pick([", UNIQUE (ct, a, b)", ", UNIQUE (a, b)", ", PRIMARY KEY (a, b)"])
          : "";
      const modes = [mode(), mode(), mode()];
      const ddl = [
        `CREATE TABLE p (id INT PRIMARY KEY, t INT, k INT${self || selfToo ? ", a INT" : ""}, UNIQUE ${key}${
          self || selfToo ? `, FOREIGN KEY (a) REFERENCES p (k)${modes[self ? 0 : 1] ?? ""}` : ""
        })`,
      ];
      if (!self)
        ddl.push(
          `CREATE TABLE c (id INT ${line.includes("PRIMARY") ? "UNIQUE" : "PRIMARY KEY"}, ct INT, a INT${childrenKey}, b INT${line}, CONSTRAINT first FOREIGN KEY ${child} REFERENCES p ${key}${modes[0] ?? ""}${
            second === null
              ? ""
              : `, CONSTRAINT second FOREIGN KEY ${composite ? `(ct, ${second})` : `(${second})`} REFERENCES p ${key}${modes[1] ?? ""}`
          })`,
        );
      if (grandchild)
        ddl.push(
          `CREATE TABLE g (id INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES c (a)${modes[2] ?? ""})`,
        );
      const trigger = chance(selfToo && line !== "" ? 0.6 : 0.25)
        ? pick(self ? ["p"] : ["p", "c"])
        : null;
      const minnowOnly =
        trigger === null
          ? []
          : [
              "CREATE TABLE seen (n INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, id INT)",
              `CREATE TRIGGER s AFTER UPDATE ON ${trigger} FOR EACH ROW BEGIN INSERT INTO seen (id) VALUES (NEW.id); END`,
            ];
      const rows = pick([3, 5, 12, 150]);
      // Rows are stored in another order than their keys.
      const keys = Array.from({ length: rows }, (_, k) => ({ k: k + 1, at: random() }))
        .sort((a, b) => a.at - b.at)
        .map(({ k }) => k);
      const list = (values: readonly string[]): string => values.join(", ");
      const nullable = (value: number): string => (chance(0.1) ? "NULL" : String(value));
      const fill = [
        `INSERT INTO p VALUES ${list(
          keys.map((k, at) => `(${String(at)}, 1, ${String(k)}${self || selfToo ? ", NULL" : ""})`),
        )}`,
      ];
      if (self || selfToo)
        fill.push(`UPDATE p SET a = (k * 7) % ${String(rows)} + 1 WHERE id % 5 > 0`);
      if (!self)
        fill.push(
          `INSERT INTO c VALUES ${list(
            grandchild
              ? keys.map((k) => `(${String(k)}, 1, ${String(k)}, 0)`)
              : Array.from({ length: rows * 2 }, (_, id) =>
                  // (Two lines of each parent; no row holds a line of a parent twice.)
                  line !== ""
                    ? `(${String(id)}, 1, ${String(1 + (id % rows))}, ${String(id < rows ? 0 : 1)})`
                    : `(${String(id)}, 1, ${nullable(1 + below(rows))}, ${second === "b" ? nullable(1 + below(rows)) : "0"})`,
                ),
          )}`,
        );
      if (grandchild)
        fill.push(
          `INSERT INTO g VALUES ${list(
            Array.from(
              { length: rows },
              (_, id) => `(${String(id)}, ${nullable(1 + below(rows))})`,
            ),
          )}`,
        );
      const tables = self ? ["p"] : grandchild ? ["p", "c", "g"] : ["p", "c"];

      const way = pick(["together", "together", "ordinary writer", "native commands"] as const);
      const together = way === "together";
      triggerBatchTuning.enabled = way !== "native commands";
      vi.restoreAllMocks();
      if (way === "ordinary writer")
        vi.spyOn(TriggerBatches.prototype, "attach").mockImplementation(() => {
          throw new Error("no batches");
        });
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      await pg.exec("DROP TABLE IF EXISTS g; DROP TABLE IF EXISTS c; DROP TABLE IF EXISTS p");
      // A key without the clause moves its children in Minnow alone (docs, sql/dml.mdx).
      const cascades = (sql: string): string =>
        sql.replace(/(REFERENCES \w \([^)]*\))(?! ON UPDATE)/g, "$1 ON UPDATE CASCADE");
      for (const sql of ddl) await pg.exec(cascades(sql));
      for (const sql of [...ddl, ...minnowOnly]) await db.execute(sql);
      for (const sql of fill) {
        await pg.exec(sql);
        await db.execute(sql);
      }
      const ran: string[] = [];
      const label = (): string =>
        `seed ${String(seed)}, history ${String(history)}, ${way}\n${[...ddl, ...minnowOnly, ...fill, ...ran].join(";\n")}`;
      for (let round = 0; round < 3; round++) {
        const n = String(rows);
        const changed = composite && chance(0.4) ? "t" : "k";
        const [kind, next, where] =
          changed === "t"
            ? (["a shared column", "t + 1", "t < 90"] as const)
            : pick([
                ["shift up", "k + 1", "k < 90000"],
                ["shift down", "k - 1", "k > -90000"],
                ["swap", `${n} + 1 - k`, `k BETWEEN 1 AND ${n}`],
                ["rotation", `CASE WHEN k = ${n} THEN 1 ELSE k + 1 END`, `k BETWEEN 1 AND ${n}`],
                ["part of the rows", "k + 1", `k >= ${String(1 + below(rows))}`],
                ["part of the rows", "k + 1", `k <= ${String(1 + below(rows))}`],
              ] as const);
        // (Actions that fire triggers refuse it: docs, sql/triggers.mdx.)
        const returning = trigger === "p" && !self && !selfToo && round > 0 ? " RETURNING id" : "";
        const sql = `UPDATE p SET ${changed} = ${next} WHERE ${where}${returning}`;
        ran.push(sql);
        const after = `CASE WHEN ${where} THEN ${next} ELSE ${changed} END`;
        const collides = await pg.query<{ c: boolean }>(
          `SELECT count(*) > count(DISTINCT (${changed === "t" ? `${after}, k` : `t, ${after}`})) AS c FROM p`,
        );
        const expected = collides.rows[0]?.c === true ? "23505" : null;
        if (expected === null) {
          // (Not in one transaction: PostgreSQL checks the references of its own rows again.)
          await pg.exec(`UPDATE p SET ${changed} = (${next}) + ${String(AWAY)} WHERE ${where}`);
          await pg.exec(
            `UPDATE p SET ${changed} = ${changed} - ${String(AWAY)} WHERE ${changed} > ${String(AWAY / 2)}`,
          );
        }
        const fallbacks = triggerBatchWork.fallbacks;
        const actual = await stateOf(db.execute(sql));
        expect(actual, label()).toBe(expected);
        for (const table of tables) {
          const query = `SELECT * FROM ${table} ORDER BY id`;
          expect((await db.execute(query)).tuples(), `${label()}\n${table}`).toEqual(
            (await pg.query<unknown[]>(query, [], { rowMode: "array" })).rows,
          );
        }
        if (expected !== null) {
          reach.reach("two rows would hold one key");
          continue;
        }
        reach.reach(kind);
        reach.reach(
          together && !(selfToo && trigger === "p") ? "all parents together" : "parent by parent",
        );
        if (returning !== "") reach.reach("RETURNING");
        if (way === "ordinary writer") reach.reach("parent by parent on the ordinary writer");
        else expect(triggerBatchWork.fallbacks, label()).toBe(fallbacks);
        if (self) reach.reach("a table that references itself");
        if (selfToo) reach.reach("a table that references itself, with a child");
        if (line !== "") reach.reach("a reference in the child's own key");
        if (selfToo && line !== "" && kind !== "part of the rows")
          reach.reach(`both, ${trigger === null ? "no trigger" : "a trigger"}`);
        if (composite) reach.reach("a composite key");
        if (second === "a") reach.reach("two foreign keys over one column");
        if (second === "b") reach.reach("two foreign keys over two columns");
        if (grandchild) reach.reach("a grandchild");
        if (trigger !== null) reach.reach("a trigger");
      }
      expect((await db.checkIntegrity()).ok, label()).toBe(true);
      await db.close();
    }
  },
);

/** The tables of the second test, and what fills them for `rows` parents. */
const SHAPES = {
  "two keys over one column": {
    tables: ["p", "c"],
    ddl: (mode: () => string) => [
      "CREATE TABLE p (id INT PRIMARY KEY, t INT, k INT UNIQUE)",
      `CREATE TABLE c (id INT PRIMARY KEY, a INT, CONSTRAINT f1 FOREIGN KEY (a) REFERENCES p (k)${mode()}, CONSTRAINT f2 FOREIGN KEY (a) REFERENCES p (k)${mode()})`,
    ],
    fill: ["INSERT INTO c SELECT id * 10 + n, k FROM p, generate_series(1, 2) s(n)"],
  },
  "two keys that share a column": {
    tables: ["p", "c"],
    ddl: (mode: () => string) => [
      "CREATE TABLE p (id INT PRIMARY KEY, t INT, k INT, UNIQUE (t, k))",
      `CREATE TABLE c (id INT PRIMARY KEY, ct INT, a INT, b INT, FOREIGN KEY (ct, a) REFERENCES p (t, k)${mode()}, FOREIGN KEY (ct, b) REFERENCES p (t, k)${mode()})`,
    ],
    fill: [
      "INSERT INTO c SELECT x.id * 10 + y.id, x.t, x.k, CASE WHEN x.id = 2 THEN NULL ELSE y.k END FROM p x, p y WHERE x.t = y.t AND (x.id + y.id) % 3 < 2",
    ],
  },
  "a row that two keys change": {
    tables: ["p", "q", "c"],
    ddl: (mode: () => string) => [
      "CREATE TABLE p (id INT PRIMARY KEY, t INT, k INT UNIQUE)",
      "CREATE TABLE q (id INT PRIMARY KEY, a INT REFERENCES p (k) ON UPDATE CASCADE, b INT REFERENCES p (k) ON UPDATE CASCADE, UNIQUE (a, b))",
      `CREATE TABLE c (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES q (a, b)${mode()})`,
    ],
    fill: [
      "INSERT INTO q SELECT x.id * 10 + y.id, x.k, y.k FROM p x, p y WHERE (x.id + y.id) % 3 < 2",
      "INSERT INTO c SELECT * FROM q",
    ],
  },
  "a child under two tables": {
    tables: ["p", "q", "r", "c"],
    ddl: (mode: () => string) => [
      "CREATE TABLE p (id INT PRIMARY KEY, t INT, k INT UNIQUE)",
      "CREATE TABLE q (id INT PRIMARY KEY, a INT UNIQUE REFERENCES p (k) ON UPDATE CASCADE)",
      "CREATE TABLE r (id INT PRIMARY KEY, a INT UNIQUE REFERENCES p (k) ON UPDATE CASCADE)",
      `CREATE TABLE c (id INT PRIMARY KEY, a INT, CONSTRAINT f1 FOREIGN KEY (a) REFERENCES q (a)${mode()}, CONSTRAINT f2 FOREIGN KEY (a) REFERENCES r (a)${mode()})`,
    ],
    fill: [
      "INSERT INTO q SELECT id, k FROM p",
      "INSERT INTO r SELECT id, k FROM p",
      "INSERT INTO c SELECT id * 10 + n, k FROM p, generate_series(1, 2) s(n)",
    ],
  },
} as const;

it.each(seedsFor("key-shift-pglite any keys", [5501, 5502, 5503]))(
  "gives PostgreSQL's rows for every statement it accepts (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const below = (n: number): number => Math.floor(random() * n);
    const pick = <T>(of: readonly T[]): T => of[below(of.length)] as T;
    const shuffled = <T>(of: readonly T[]): T[] =>
      of
        .map((value) => ({ value, at: random() }))
        .sort((a, b) => a.at - b.at)
        .map(({ value }) => value);
    const names = Object.keys(SHAPES) as Array<keyof typeof SHAPES>;
    for (let history = 0; history < 60; history++) {
      reach.beginHistory();
      const name = pick(names);
      const shape = SHAPES[name];
      const ddl = shape.ddl(() =>
        pick([
          " ON UPDATE CASCADE",
          " ON UPDATE CASCADE",
          " ON UPDATE CASCADE",
          " ON UPDATE SET NULL",
          " ON UPDATE RESTRICT",
        ]),
      );
      const count = 2 + below(5);
      const keys = Array.from({ length: count }, (_, n) => n + 1);
      const held = shuffled(keys);
      const fill = [
        `INSERT INTO p VALUES ${shuffled(held.map((k, n) => `(${String(n + 1)}, ${String(1 + (k % 2))}, ${String(k)})`)).join(", ")}`,
        ...shape.fill,
      ];
      // A shift down, which PostgreSQL accepts in most row orders, or any other keys.
      const next = pick(["down", "down", "up", "other"]);
      const other = shuffled(keys);
      const to = held.map((k, n) =>
        next === "down" ? k - 1 : next === "up" ? k + 1 : (other[n] ?? 0),
      );
      const rows = keys.filter(() => random() < 0.8);
      if (rows.length === 0) continue;
      const update = (of: readonly number[], away: string): string =>
        `UPDATE p SET k = CASE id ${of.map((id) => `WHEN ${String(id)} THEN ${String(to[id - 1])}`).join(" ")} END${away} WHERE id IN (${of.join(", ")})`;
      // (A key that stays is no change: the way out and back would run its actions.)
      const moved = rows.filter((id) => to[id - 1] !== held[id - 1]);
      const change = (away: string): string => update(away === "" ? rows : moved, away);
      const trigger = pick([
        null,
        null,
        `UPDATE c SET a = ${String(1 + below(count))} WHERE a = NEW.k`,
        "INSERT INTO c (id, a) VALUES (NEW.id + 1000, NEW.k)",
      ]);
      const fires = trigger !== null && !name.startsWith("two keys that");
      // A trigger that changes no row here: keys that only follow go row by row beside it.
      const logs = !fires && random() < 0.5;
      await pg.exec(
        ["g", "c", "r", "q", "p"].map((table) => `DROP TABLE IF EXISTS ${table}`).join("; "),
      );
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      for (const sql of [...ddl, ...fill]) {
        await pg.exec(sql);
        await db.execute(sql);
      }
      if (fires) {
        await pg.exec(
          `CREATE OR REPLACE FUNCTION z() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${trigger}; RETURN NULL; END $$;
           CREATE TRIGGER z AFTER UPDATE ON p FOR EACH ROW EXECUTE FUNCTION z()`,
        );
        await db.execute(`CREATE TRIGGER z AFTER UPDATE ON p FOR EACH ROW BEGIN ${trigger}; END`);
      }
      const log = [
        "CREATE TABLE seen (id INT)",
        "CREATE TRIGGER z AFTER UPDATE ON p FOR EACH ROW BEGIN INSERT INTO seen VALUES (NEW.id); END",
      ];
      if (logs) for (const sql of log) await db.execute(sql);
      const label = `seed ${String(seed)}, history ${String(history)}\n${[...ddl, ...fill, ...(fires ? [trigger] : logs ? log : []), change("")].join(";\n")}`;
      let expected = await stateOf(pg.exec(change("")));
      const accepted = expected === null;
      if (expected === "23505" && !fires) {
        expected = await stateOf(pg.exec(change(` + ${String(AWAY)}`)));
        expected ??= await stateOf(
          pg.exec(`UPDATE p SET k = k - ${String(AWAY)} WHERE k > ${String(AWAY / 2)}`),
        );
      }
      triggerBatchTuning.enabled = random() < 0.5;
      const rowsNow = async (): Promise<unknown[]> => {
        const found = [];
        for (const table of shape.tables)
          found.push((await db.execute(`SELECT * FROM ${table} ORDER BY id`)).tuples());
        return found;
      };
      const before = await rowsNow();
      const actual = await stateOf(db.execute(change("")));
      const clauses = ddl.at(-1) ?? "";
      const isCrossed =
        name === "a child under two tables" &&
        moved.length > 1 &&
        !clauses.includes("RESTRICT") &&
        (clauses.includes("SET NULL") ||
          moved.some((id) => moved.some((from) => held[from - 1] === to[id - 1])));
      if (isCrossed && actual !== "23505") {
        expect(actual, label).toBe("0A000");
        expect(await rowsNow(), label).toEqual(before);
        reach.reach("a child under two tables, refused");
      } else if (!accepted && fires) reach.reach("refused by PostgreSQL, with a trigger");
      else if (!accepted && actual === "23505") reach.reach("refused by a unique key");
      else {
        expect(actual, label).toBe(expected);
        for (const table of shape.tables) {
          const query = `SELECT * FROM ${table} ORDER BY id`;
          // (A key that SET NULL left in part keeps the value of PostgreSQL's first step.)
          const rowsOf = (await pg.query<Array<number | null>>(query, [], { rowMode: "array" }))
            .rows;
          expect((await db.execute(query)).tuples(), `${label}\n${table}`).toEqual(
            rowsOf.map((row) => row.map((v) => (v !== null && v > AWAY / 2 ? v - AWAY : v))),
          );
        }
        if (actual === null) {
          if (name !== "a child under two tables") reach.reach(name);
          reach.reach(accepted ? "accepted by PostgreSQL" : "accepted by PostgreSQL in two steps");
          if (fires) reach.reach("accepted by PostgreSQL, with a trigger");
          if (logs && !accepted && name === "a row that two keys change")
            reach.reach("a row that two keys change, in two steps beside a trigger");
        }
      }
      expect((await db.checkIntegrity()).ok, label).toBe(true);
      await db.close();
    }
  },
);

/** The key types of the third test: the key of a number, and of an integer expression. */
const KEYS = {
  TEXT: { of: (n) => `'k${String(n)}'`, from: (n) => `'k' || CAST(${n} AS TEXT)` },
  INT: { of: String, from: (n) => n },
  // Past the integers a double holds.
  BIGINT: {
    of: (n) => String(9007199254750000n + BigInt(n)),
    from: (n) => `9007199254750000 + ${n}`,
  },
  "NUMERIC(12,2)": { of: (n) => `${String(n)}.25`, from: (n) => `${n} + 0.25` },
  UUID: {
    of: (n) => `'00000000-0000-4000-8000-${String(n).padStart(12, "0")}'`,
    from: (n) => `CAST('00000000-0000-4000-8000-' || LPAD(CAST(${n} AS TEXT), 12, '0') AS UUID)`,
  },
  DATE: {
    of: (n) => `'${new Date(Date.UTC(2000, 0, 1 + n)).toISOString().slice(0, 10)}'`,
    from: (n) => `DATE '2000-01-01' + (${n})`,
  },
} as const satisfies Record<
  string,
  { readonly of: (n: number) => string; readonly from: (n: string) => string }
>;

/** The text of a key column in a rule. PostgreSQL has none for a DATE there: it depends on a setting. */
const textOf = (column: string, type: keyof typeof KEYS): string =>
  `CAST(${column}${type === "DATE" ? " - DATE '2000-01-01'" : ""} AS TEXT)`;

/** The rules of the third test: what a table computes or checks beside its key column `k`. */
const RULES = {
  "generated text": (type) =>
    `label TEXT GENERATED ALWAYS AS (name || ':' || ${textOf("k", type)}) STORED`,
  "generated NUMERIC": () => "cost NUMERIC(12,3) GENERATED ALWAYS AS (amount * 1.5) STORED",
  "generated JSON": () => "part JSONB GENERATED ALWAYS AS (body -> 'a') STORED",
  "generated from the key": (type) =>
    `flag INT GENERATED ALWAYS AS (CASE WHEN k = ${KEYS[type].of(10_100)} THEN 1 ELSE 0 END) STORED`,
  "CHECK of the key": (type) => `CHECK (k <> ${KEYS[type].of(10_013)})`,
  "CHECK that builds text": (type) =>
    `CHECK (upper(name || ${textOf("k", type)}) NOT LIKE 'N%0013')`,
  "CHECK of a NUMERIC": () => "CHECK (amount * 2 < 5000.5)",
} as const satisfies Record<string, (type: keyof typeof KEYS) => string>;
type Rule = keyof typeof RULES;
const FOLLOWS = ["NOT ENFORCED", "", "ON UPDATE CASCADE"] as const;
const SETS = ["ON UPDATE SET NULL", "ON UPDATE SET DEFAULT"] as const;

/**
 * Children that follow a changed key: the reference is NOT ENFORCED, has no ON UPDATE clause, or
 * cascades, and the rows written on the way have rules that build text, NUMERIC or JSON. Some of the
 * children set their key NULL or to its default instead.
 *
 * Law: docs, sql/dml.mdx "Rekeying offline records": all three follow alike. So PostgreSQL's rows
 * for ON UPDATE CASCADE are expected of each. References to parents that never existed are only
 * possible NOT ENFORCED; PostgreSQL holds them in a key added NOT VALID.
 */
it.each(seedsFor("key-shift-pglite rules that build values", [6601, 6602, 6603, 6604]))(
  "children follow a changed key beside rules that build values (seed %i)",
  async (seed) => {
    const random = mulberry32(seed);
    const below = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const pick = <T>(of: readonly T[]): T => of[below(of.length)] as T;
    const cleared = "DROP TABLE IF EXISTS c3, c2, c1, p, log, again, s CASCADE";
    for (let history = 0; history < 25; history++) {
      followed.beginHistory();
      const type = pick<keyof typeof KEYS>([
        "TEXT",
        ...(Object.keys(KEYS) as Array<keyof typeof KEYS>),
      ]);
      const { of: key, from: keyOf } = KEYS[type];
      const many = history % 25 === 24;
      const parents = many ? 1_500 : 1 + below(12);
      const rulesOf = (table: "parent" | "child"): string =>
        (Object.keys(RULES) as Rule[])
          .filter(() => chance(0.25))
          .map((rule) => {
            followed.reach(`${rule} of the ${table}`);
            return `, ${RULES[rule](type)}`;
          })
          .join("");
      const columns = "name TEXT, amount NUMERIC(10,2), body JSONB";
      const isPrimary = chance(0.5);
      const identity = isPrimary
        ? `id INT, k ${type} PRIMARY KEY`
        : `id INT PRIMARY KEY, k ${type} UNIQUE`;
      const self = chance(0.2);
      const ofReference = self && chance(0.5);
      const names = self ? [] : ["c1", "c2", "c3"].slice(0, 1 + below(3));
      /** Per table that references: the table it names, and how. */
      const links = (self ? ["p"] : names).map((table, at) => ({
        table,
        column: self ? "up" : "k",
        // A grandchild references the key its parent took over.
        parent: self || at === 0 || chance(0.7) ? "p" : "c1",
        mode: pick<(typeof FOLLOWS)[number] | (typeof SETS)[number]>(FOLLOWS),
        isLoose: false,
      }));
      const heirs = links.some(({ parent }) => parent === "c1");
      for (const link of links)
        if (!self && !(heirs && link.table === "c1") && chance(0.2)) link.mode = pick(SETS);
      // The key of `c1` is then its reference as well.
      const isKey = heirs && chance(0.5);
      const clause = ({ column, parent, mode }: (typeof links)[number]): string =>
        `FOREIGN KEY (${column}) REFERENCES ${parent} (k) ${mode}`;
      const tables = [
        {
          name: "p",
          sql: `CREATE TABLE p (${identity}${self ? `, up ${type}` : ""}${ofReference ? `, above TEXT GENERATED ALWAYS AS (${textOf("k", type)} || '<' || ${textOf("up", type)}) STORED` : ""}, ${columns}${rulesOf("parent")}`,
        },
        ...names.map((name) => ({
          name,
          sql: `CREATE TABLE ${name} (${name === "c1" && isKey ? `id INT, k ${type} PRIMARY KEY` : `id INT PRIMARY KEY, k ${type} DEFAULT ${key(19)}${name === "c1" && heirs ? " UNIQUE" : ""}`}, ${columns}${rulesOf("child")}`,
        })),
      ];
      const audited = tables.map(({ name }) => name).filter(() => chance(0.2));
      const chained = audited.length > 0 && chance(0.3);
      const logs = [
        "CREATE TABLE log (n INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, what TEXT)",
        "CREATE TABLE again (n INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, what TEXT)",
        `CREATE TABLE s (o INT PRIMARY KEY, n ${type})`,
      ];
      const triggers = [
        ...audited.map((table) => ({
          table,
          event: "UPDATE",
          body: `INSERT INTO log (what) VALUES ('${table}' || CAST(NEW.id AS TEXT) || CAST(OLD.k AS TEXT) || CAST(NEW.k AS TEXT))`,
        })),
        ...(chained
          ? [{ table: "log", event: "INSERT", body: "INSERT INTO again (what) VALUES (NEW.what)" }]
          : []),
      ];
      const isLong = !many && chance(0.15);
      const values = (at: number, k: string): string =>
        `(${String(at)}, ${k}, 'n${isLong && chance(0.3) ? "é".repeat(30_000) : chance(0.5) ? "" : "é"}', ${String(below(2000))}.25, '{"a": ${String(below(9))}}')`;
      const fillers = (count: number, k: (at: number) => string): string =>
        Array.from({ length: count }, (_, at) => values(at, k(at))).join(", ");
      const fill = [
        // No statement changes the parent of the default key.
        `INSERT INTO p (id, k, name, amount, body) VALUES ${values(-1, key(19))}, ${fillers(parents, (at) => key(at + 20))}`,
        ...(self
          ? [
              `UPDATE p SET up = ${keyOf(`20 + (id * 7) % ${String(parents)}`)} WHERE id % 4 < 3 AND id >= 0`,
            ]
          : links.map((link) => {
              const isOne = link.table === "c1" && heirs;
              // The keys of `c1` below it are those of the parents.
              const count = isOne ? parents : 1 + below(many ? 2_000 : 30);
              return `INSERT INTO ${link.table} (id, k, name, amount, body) VALUES ${fillers(
                count,
                (at) => {
                  if (isOne) return key(at + 20);
                  if (chance(0.1)) return "NULL";
                  if (link.mode === "NOT ENFORCED" && chance(0.15)) {
                    link.isLoose = true;
                    return key(5_000 + below(5));
                  }
                  return key(20 + below(parents));
                },
              )}`;
            })),
      ];
      const ddl = tables.map(({ name, sql }) => {
        const keys = links.filter(({ table }) => table === name).map((link) => `, ${clause(link)}`);
        return `${sql}${keys.join("")})`;
      });
      const indexes = links.flatMap(({ table, column }) =>
        chance(0.35)
          ? [`CREATE INDEX i_${table} ON ${table} (${column}${chance(0.4) ? ", id" : ""})`]
          : [],
      );
      const minnowTriggers = triggers.map(
        ({ table, event, body }, at) =>
          `CREATE TRIGGER t${String(at)} AFTER ${event} ON ${table} FOR EACH ROW BEGIN ${body}; END`,
      );

      await pg.exec(cleared);
      for (const sql of [...logs, ...tables.map(({ sql }) => `${sql})`), ...fill])
        await pg.exec(sql);
      for (const link of links)
        await pg.exec(
          `ALTER TABLE ${link.table} ADD FOREIGN KEY (${link.column}) REFERENCES ${link.parent} (k) ${link.mode.startsWith("ON") ? link.mode : "ON UPDATE CASCADE"} NOT VALID`,
        );
      for (const [at, { table, event, body }] of triggers.entries())
        await pg.exec(
          `CREATE OR REPLACE FUNCTION f${String(at)}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$;
           CREATE TRIGGER t${String(at)} AFTER ${event} ON ${table} FOR EACH ROW EXECUTE FUNCTION f${String(at)}()`,
        );

      const way = pick(["together", "together", "ordinary writer", "native commands"] as const);
      triggerBatchTuning.enabled = way !== "native commands";
      vi.restoreAllMocks();
      if (way === "ordinary writer")
        vi.spyOn(TriggerBatches.prototype, "attach").mockImplementation(() => {
          throw new Error("no batches");
        });
      const isTight = chance(0.3);
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        ...(isTight ? { memory: { capBytes: 24 * 2 ** 20 } } : {}),
      });
      for (const sql of [...logs, ...ddl, ...indexes, ...fill, ...minnowTriggers])
        await db.execute(sql);
      const isStored = chance(0.5);
      if (isStored) await db.compact();
      const ran: string[] = [];
      const label = (): string =>
        `seed ${String(seed)}, history ${String(history)}, ${way}\n${[...ddl, ...indexes, ...fill, ...minnowTriggers, ...ran].join(";\n").slice(0, 6_000)}`;
      for (let round = 0; round < 3; round++) {
        // No row holds the new keys. One that ends in 0013 breaks a rule; the first keys never do.
        const base = (round + 1) * 10_000 + (chance(0.25) ? 13 - below(parents) : 100);
        const next = keyOf(`id + ${String(base)}`);
        const one = `id = ${String(below(parents))}`;
        const where =
          many && way !== "together"
            ? one // Row by row, each key reads the whole child.
            : pick([one, one, "id % 2 = 0", "id >= 0"]);
        const call = pick(["SQL", "SQL", "db.update()", "a transaction", "rolled back"] as const);
        // (RETURNING is refused where a statement's actions fire triggers: sql/triggers.mdx.)
        const returns =
          audited.length === 0 &&
          links.every(({ mode }) => (FOLLOWS as readonly string[]).includes(mode)) &&
          chance(0.3);
        const form = pick(["UPDATE", "UPDATE", "UPDATE FROM", "MERGE"] as const);
        const inserts = form === "MERGE" && call !== "db.update()" && chance(0.4);
        const sql = {
          UPDATE: `UPDATE p SET k = ${next} WHERE ${where}`,
          "UPDATE FROM": "UPDATE p SET k = s.n FROM s WHERE p.id = s.o",
          MERGE: `MERGE INTO p USING s ON p.id = s.o WHEN MATCHED THEN UPDATE SET k = s.n${inserts ? " WHEN NOT MATCHED THEN INSERT (id, k, name, amount) VALUES (s.o, s.n, 'new', 1)" : ""}`,
        }[form];
        const source = [
          "DELETE FROM s",
          `INSERT INTO s SELECT id, ${next} FROM p WHERE ${where}`,
          ...(inserts
            ? [`INSERT INTO s VALUES (${String(5_000 + round)}, ${key(5_000 + round)})`]
            : []),
        ];
        // A statement that changes no key, whatever references the table.
        const other = pick(
          chained && audited.includes("p")
            ? (["UPDATE"] as const)
            : (["UPDATE", "MERGE", "INSERT"] as const),
        );
        const unrelated = {
          UPDATE: `UPDATE p SET amount = amount + 1 WHERE ${where}`,
          MERGE:
            "MERGE INTO p USING s ON p.id = s.o WHEN MATCHED THEN UPDATE SET amount = amount + 1",
          INSERT: `INSERT INTO p (id, k, amount) SELECT id, k, 7 FROM p WHERE ${where} ON CONFLICT (k) DO UPDATE SET amount = p.amount + 1`,
        }[other];
        for (const setup of [...source, unrelated]) {
          ran.push(setup);
          await pg.exec(setup);
          expect(await stateOf(db.execute(setup)), label()).toBeNull();
        }
        ran.push(`${sql} -- ${call}`);
        const before = await pg.query<{ id: number }>(
          `SELECT id FROM p WHERE ${where} ORDER BY id`,
        );
        const run = async (): Promise<string | null> => {
          if (call === "db.update()" && !isPrimary)
            return stateOf(
              db.update(
                "p",
                (await db.execute("SELECT o, n FROM s ORDER BY o"))
                  .tuples()
                  .map(([id = null, k = null]) => ({ id, k })),
              ),
            );
          if (call === "a transaction" || call === "rolled back")
            return stateOf(
              db.transaction(async (tx) => {
                await tx.execute(sql);
                if (call === "rolled back") throw Object.assign(new Error(), { code: "undone" });
              }),
            );
          if (!returns || form === "MERGE") return stateOf(db.execute(sql));
          let rows: unknown[][] = [];
          const state = await stateOf(
            db.execute(`${sql} RETURNING p.id`).then((result) => (rows = result.tuples())),
          );
          if (state === null) {
            expect(
              rows.map(([id]) => Number(id)).sort((a, b) => a - b),
              label(),
            ).toEqual(before.rows.map(({ id }) => id));
            followed.reach("RETURNING");
          }
          return state;
        };
        const refused = await stateOf(
          pg.exec(call === "rolled back" ? `BEGIN; ${sql}; ROLLBACK` : sql),
        );
        if (refused !== null) await pg.exec("ROLLBACK");
        expect(await run(), label()).toBe(refused ?? (call === "rolled back" ? "undone" : null));
        const read = [
          ...tables.map(({ name }) => ({ name, order: "id" })),
          { name: "log", order: "what" },
          { name: "again", order: "what" },
        ];
        for (const { name, order } of read) {
          const list = ["log", "again"].includes(name)
            ? "what"
            : [
                ...["id", "k", ...(self ? ["up"] : []), "name", "amount"],
                ...["above", "label", "cost", "part", "flag"].filter((column) =>
                  tables.some((table) => table.name === name && table.sql.includes(`, ${column} `)),
                ),
              ]
                .map((column) => `CAST(${column} AS TEXT)`)
                .join(", ");
          const query = `SELECT ${list} FROM ${name} ORDER BY ${order === "what" ? `what COLLATE "C"` : order}`;
          expect((await db.execute(query)).tuples(), `${label()}\n${name}`).toEqual(
            (await pg.query<unknown[]>(query, [], { rowMode: "array" })).rows,
          );
        }
        if (refused !== null) {
          followed.reach("refused by a CHECK");
          continue;
        }
        if (before.rows.length === 0) continue;
        for (const { mode, isLoose } of links) {
          followed.reach(mode === "" ? "without a clause" : mode);
          if (isLoose) followed.reach("references without a parent");
        }
        if (call !== "db.update()" || !isPrimary) followed.reach(call);
        if (call !== "db.update()" || isPrimary) followed.reach(form);
        if (inserts) followed.reach("MERGE that inserts too");
        followed.reach(`${other} of no key`);
        followed.reach(way);
        followed.reach(`${type} key`);
        followed.reach(isStored ? "stored children" : "children in memory");
        if (isTight) followed.reach("a small memory limit");
        if (self) followed.reach("a table that references itself");
        if (ofReference) followed.reach("text built of a key and a reference to it");
        if (isKey) followed.reach("a key that is a reference");
        if (links.length > 1) followed.reach("several children");
        if (heirs) followed.reach("grandchildren");
        if (many) followed.reach("more than one write");
        if (isLong) followed.reach("long text");
        if (audited.length > 0) followed.reach("a trigger");
        if (audited.length > 1) followed.reach("triggers of several tables");
        if (chained) followed.reach("a trigger that fires another");
        const loose = links.filter(({ mode }) => mode === "NOT ENFORCED");
        for (const { table } of loose)
          followed.reach(
            indexes.some((index) => index.includes(` ON ${table} `))
              ? "NOT ENFORCED, found by an index"
              : "NOT ENFORCED, found without an index",
          );
      }
      expect((await db.checkIntegrity()).ok, label()).toBe(true);
      await db.close();
    }
    await pg.exec(cleared);
  },
);

/** Law: docs, sql/ddl.mdx ("A swap is allowed"). PostgreSQL refuses it for the order of its checks. */
it.each(
  [
    "REFERENCES p (id)",
    "REFERENCES p (id) ON UPDATE SET NULL",
    "REFERENCES p (id) NOT ENFORCED",
  ].flatMap((up) =>
    [
      "UPDATE p SET id = CASE id WHEN 7 THEN 9 ELSE 7 END WHERE id IN (7, 9)",
      "UPDATE p SET id = id + 2",
      "MERGE INTO p USING (SELECT 7 AS a, 9 AS b UNION ALL SELECT 9, 7) s ON p.id = s.a WHEN MATCHED THEN UPDATE SET id = s.b",
    ].map((sql) => ({ up, sql })),
  ),
)("a child whose own key holds its reference, and a parent with $up: $sql", async ({ up, sql }) => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const statement of [
    `CREATE TABLE p (id INTEGER PRIMARY KEY, up INTEGER ${up})`,
    "CREATE TABLE d (r INTEGER REFERENCES p (id) ON UPDATE CASCADE, line INTEGER, n INTEGER, PRIMARY KEY (r, line))",
    "INSERT INTO p VALUES (7, NULL), (9, 7)",
    "INSERT INTO d VALUES (7, 3, 1), (9, 3, 2)",
    sql,
  ])
    await db.execute(statement);
  const [seven, nine] = sql.includes("id + 2") ? [9, 11] : [9, 7];
  expect((await db.query("SELECT r, n FROM d ORDER BY n")).tuples()).toEqual([
    [seven, 1],
    [nine, 2],
  ]);
  expect((await db.query("SELECT up FROM p WHERE id = " + String(nine))).tuples()).toEqual([
    [up.includes("NULL") ? null : seven],
  ]);
  await db.close();
});

/**
 * Without an index the children are found in the stored column, whose statistics and dictionary say
 * what to skip. Law: an index changes no result, so `d`, which has one, says what `c` must hold.
 */
it.each([
  { spread: "in runs", parents: 300, of: "g / 70" },
  { spread: "scattered", parents: 300, of: "(g * 7) % 300" },
  { spread: "almost unique", parents: 20_000, of: "(g * 7919) % 20000" },
])("finds stored children without an index as with one, $spread", async ({ parents, of }) => {
  for (const [type, { from }] of Object.entries(KEYS)) {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const series = (n: number): string => `FROM generate_series(0, ${String(n - 1)}) s(g)`;
    await db.execute(`CREATE TABLE p (id INT PRIMARY KEY, k ${type} UNIQUE)`);
    await db.execute(`INSERT INTO p SELECT g, ${from("g")} ${series(parents)}`);
    for (const table of ["c", "d"]) {
      await db.execute(
        `CREATE TABLE ${table} (id INT PRIMARY KEY, k ${type} REFERENCES p (k) NOT ENFORCED)`,
      );
      if (table === "d") await db.execute("CREATE INDEX d_k ON d (k)");
      await db.execute(
        `INSERT INTO ${table} SELECT g, CASE WHEN g % 11 = 0 THEN NULL ELSE ${from(of)} END ${series(20_000)}`,
      );
    }
    await db.compact();
    // Rows that left, and rows not stored yet.
    for (const table of ["c", "d"]) {
      await db.execute(`DELETE FROM ${table} WHERE id % 13 = 5`);
      await db.execute(`UPDATE ${table} SET k = ${from("41")} WHERE id % 1999 = 1`);
    }
    for (const [at, where] of [
      "id = 41",
      "id BETWEEN 280 AND 289",
      "id IN (0, 7, 150)",
      "id = 41",
    ].entries()) {
      const before = await db.execute(
        `SELECT count(*)::int FROM d WHERE k IN (SELECT k FROM p WHERE ${where})`,
      );
      expect(before.tuples()[0]?.[0], `${type}: ${where}`).toBeGreaterThan(0);
      await db.execute(`UPDATE p SET k = ${from(`id + ${String(30_000 + at)}`)} WHERE ${where}`);
      const [c, d] = [
        (await db.execute("SELECT id, k FROM c ORDER BY id")).tuples(),
        (await db.execute("SELECT id, k FROM d ORDER BY id")).tuples(),
      ];
      expect(c, `${type}: ${where}`).toEqual(d);
      expect(
        (
          await db.execute(
            "SELECT count(*)::int FROM c WHERE k IS NOT NULL AND k NOT IN (SELECT k FROM p)",
          )
        ).tuples(),
        `${type}: ${where}`,
      ).toEqual([[0]]);
    }
    await db.close();
  }
});

it.each(["", "CREATE INDEX c_k ON c (k, id)", "CREATE INDEX c_k ON c (id, k)"])(
  "finds children beside a trigger that fires another by an index that starts with the reference: %s",
  async (index) => {
    const scanned = vi.spyOn(NativePrefixImages.prototype, "visit");
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    for (const sql of [
      "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE)",
      "CREATE TABLE c (id INT PRIMARY KEY, k INT REFERENCES p (k) NOT ENFORCED)",
      "CREATE TABLE log (id INT PRIMARY KEY)",
      "CREATE TABLE again (id INT)",
      "CREATE TRIGGER a AFTER UPDATE ON c FOR EACH ROW BEGIN INSERT INTO log VALUES (NEW.id); END",
      "CREATE TRIGGER b AFTER INSERT ON log FOR EACH ROW BEGIN INSERT INTO again VALUES (NEW.id); END",
      "INSERT INTO p SELECT g, g FROM generate_series(1, 9) s(g)",
      "INSERT INTO c SELECT g, g % 10 FROM generate_series(1, 200) s(g)",
      ...(index === "" ? [] : [index]),
    ])
      await db.execute(sql);
    scanned.mockClear();
    await db.execute("UPDATE p SET k = k + 100 WHERE k < 3");
    const read = async (sql: string): Promise<unknown> => (await db.query(sql)).tuples();
    expect(await read("SELECT count(*)::int, sum(k)::int FROM c WHERE k > 100")).toEqual([
      [40, 20 * 101 + 20 * 102],
    ]);
    expect(await read("SELECT count(*)::int FROM again")).toEqual([[40]]);
    // Each of the 200 rows is read for each key without the index, and only the 40 children with it.
    const reads = scanned.mock.calls.length;
    if (index.includes("(k, id)")) expect(reads).toBeLessThan(200);
    else expect(reads).toBeGreaterThanOrEqual(400);
    await db.close();
  },
);

const UUIDS = [1, 2, 9].map((n) => KEYS.UUID.of(n));
const COPY = (key: string): string => `GENERATED ALWAYS AS (${key} || ':x') STORED`;
/** Statements that change a key, or none, beside rules that compare or build such values. */
it.each([
  {
    name: "text built of another column of the parent",
    tables: [
      `CREATE TABLE p (id TEXT PRIMARY KEY, client TEXT, label TEXT ${COPY("client")})`,
      "CREATE TABLE c (n INT PRIMARY KEY, id TEXT, FOREIGN KEY (id) REFERENCES p (id) NOT ENFORCED)",
    ],
    rows: ["INSERT INTO p (id, client) VALUES ('tmp', 'tmp')", "INSERT INTO c VALUES (1, 'tmp')"],
    sql: "UPDATE p SET id = '500' WHERE id = 'tmp'",
  },
  {
    name: "text built of the reference",
    tables: [
      "CREATE TABLE p (id TEXT PRIMARY KEY)",
      `CREATE TABLE c (n INT PRIMARY KEY, id TEXT, label TEXT ${COPY("id")}, FOREIGN KEY (id) REFERENCES p (id) NOT ENFORCED)`,
    ],
    rows: ["INSERT INTO p VALUES ('tmp')", "INSERT INTO c (n, id) VALUES (1, 'tmp')"],
    sql: "UPDATE p SET id = '500' WHERE id = 'tmp'",
  },
  ...["ON UPDATE CASCADE", "NOT ENFORCED"].map((mode) => ({
    name: `a table that references itself, ${mode}`,
    tables: [
      `CREATE TABLE p (id TEXT PRIMARY KEY, up TEXT, label TEXT ${COPY("id")}, above TEXT ${COPY("up")}, FOREIGN KEY (up) REFERENCES p (id) ${mode})`,
    ],
    rows: ["INSERT INTO p (id, up) VALUES ('a', 'a'), ('b', 'a'), ('c', 'b'), ('d', NULL)"],
    sql: "UPDATE p SET id = id || '9'",
  })),
  {
    name: "a grandchild below a key that is a reference",
    tables: [
      `CREATE TABLE p (id TEXT PRIMARY KEY, label TEXT ${COPY("id")})`,
      `CREATE TABLE c (id TEXT PRIMARY KEY, label TEXT ${COPY("id")}, FOREIGN KEY (id) REFERENCES p (id) ON UPDATE CASCADE)`,
      `CREATE TABLE d (n INT PRIMARY KEY, id TEXT, label TEXT ${COPY("id")}, FOREIGN KEY (id) REFERENCES c (id) ON UPDATE CASCADE)`,
    ],
    rows: [
      "INSERT INTO p (id) VALUES ('a'), ('b')",
      "INSERT INTO c (id) VALUES ('a'), ('b')",
      "INSERT INTO d (n, id) VALUES (1, 'a'), (2, 'b'), (3, 'a')",
    ],
    sql: "UPDATE p SET id = '500' WHERE id = 'a'",
  },
  ...["p", "c"].map((table) => ({
    name: `a CHECK that compares a UUID in ${table}`,
    tables: [
      `CREATE TABLE p (id UUID PRIMARY KEY${table === "p" ? `, CHECK (id <> ${String(UUIDS[2])})` : ""})`,
      `CREATE TABLE c (n INT PRIMARY KEY, id UUID${table === "c" ? `, CHECK (id <> ${String(UUIDS[2])})` : ""}, FOREIGN KEY (id) REFERENCES p (id) ON UPDATE CASCADE)`,
    ],
    rows: [
      `INSERT INTO p VALUES (${String(UUIDS[0])})`,
      `INSERT INTO c VALUES (1, ${String(UUIDS[0])})`,
    ],
    sql: `UPDATE p SET id = ${String(UUIDS[1])}`,
  })),
  {
    name: "a NUMERIC key with a grandchild",
    tables: [
      "CREATE TABLE p (id NUMERIC(12,2) PRIMARY KEY)",
      "CREATE TABLE c (id NUMERIC(12,2) PRIMARY KEY, FOREIGN KEY (id) REFERENCES p (id) ON UPDATE CASCADE)",
      "CREATE TABLE d (n INT PRIMARY KEY, id NUMERIC(12,2), FOREIGN KEY (id) REFERENCES c (id) ON UPDATE CASCADE)",
    ],
    rows: [
      "INSERT INTO p VALUES (1), (2), (3.5)",
      "INSERT INTO c VALUES (1), (3.5)",
      "INSERT INTO d VALUES (1, 1), (2, 3.5)",
    ],
    sql: "UPDATE p SET id = id + 1.25",
  },
  ...["NOT ENFORCED", "", "ON UPDATE CASCADE"].flatMap((mode) =>
    [
      "MERGE INTO p USING (SELECT 1 AS k) s ON p.id = s.k WHEN MATCHED THEN UPDATE SET v = 2",
      "INSERT INTO p VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET v = 2",
    ].map((sql) => ({
      name: `${sql.slice(0, 6)} that changes no key above a child with a trigger, ${mode}`,
      tables: [
        "CREATE TABLE p (id INT PRIMARY KEY, v INT)",
        `CREATE TABLE c (n INT PRIMARY KEY, id INT, FOREIGN KEY (id) REFERENCES p (id) ${mode})`,
      ],
      rows: ["INSERT INTO p VALUES (1, 1)", "INSERT INTO c VALUES (1, 1)"],
      sql,
      trigger: true,
    })),
  ),
])("$name", async ({ tables, rows, sql, ...more }) => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  const cleared = "DROP TABLE IF EXISTS d, c, p CASCADE";
  await pg.exec(cleared);
  for (const table of tables) {
    await db.execute(table);
    await pg.exec(
      table.replace(/(REFERENCES \w+ \(id\)) (?:NOT ENFORCED)?(?=\))/u, "$1 ON UPDATE CASCADE"),
    );
  }
  for (const row of rows) {
    await db.execute(row);
    await pg.exec(row);
  }
  if ("trigger" in more) {
    await db.execute("CREATE TABLE log (n INT)");
    await db.execute(
      "CREATE TRIGGER t AFTER UPDATE ON c FOR EACH ROW BEGIN INSERT INTO log VALUES (NEW.n); END",
    );
  }
  await db.execute(sql);
  await pg.exec(sql);
  for (const name of tables.map((table) => /TABLE (\w+)/u.exec(table)?.[1] ?? "")) {
    const columns = /\((.*)\)/u.exec(
      tables.find((table) => table.includes(`TABLE ${name} `)) ?? "",
    );
    const list = ["n", "id", "up", "v", "label", "above"]
      .filter((column) =>
        (columns?.[1] ?? "").split(", ").some((part) => part.startsWith(`${column} `)),
      )
      .map((column) => `CAST(${column} AS TEXT)`)
      .join(", ");
    const query = `SELECT ${list} FROM ${name} ORDER BY 1`;
    expect((await db.execute(query)).tuples(), name).toEqual(
      (await pg.query<unknown[]>(query, [], { rowMode: "array" })).rows,
    );
  }
  await pg.exec(cleared);
  if ("trigger" in more) expect((await db.execute("SELECT n FROM log")).tuples()).toEqual([]);
  expect((await db.checkIntegrity()).ok).toBe(true);
  await db.close();
});

const PARENT = "CREATE TABLE p (id INT PRIMARY KEY, k INT UNIQUE)";
it.each([
  {
    name: "a row that two keys change",
    sql: [
      PARENT,
      "CREATE TABLE q (id INT PRIMARY KEY, a INT REFERENCES p (k) ON UPDATE CASCADE, b INT REFERENCES p (k) ON UPDATE CASCADE, UNIQUE (a, b))",
      "CREATE TABLE c (id INT PRIMARY KEY, a INT, b INT, FOREIGN KEY (a, b) REFERENCES q (a, b) ON UPDATE CASCADE)",
      "INSERT INTO p VALUES (1, 1), (2, 5), (3, 4)",
      "INSERT INTO q VALUES (1, 1, 5), (2, 1, 4)",
      "INSERT INTO c VALUES (1, 1, 5), (2, 1, 4)",
      "UPDATE p SET k = CASE k WHEN 1 THEN 2 ELSE k + 1 END",
    ],
    rows: [
      [1, 2, 6],
      [2, 2, 5],
    ],
  },
  {
    name: "a child that a trigger gives to a row that moves later",
    sql: [
      PARENT,
      "CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p (k) ON UPDATE CASCADE)",
      "INSERT INTO p VALUES (1, 5), (2, 2), (3, 1)",
      "INSERT INTO c VALUES (1, 5), (2, 2), (3, 1)",
      "CREATE TRIGGER z AFTER UPDATE ON p FOR EACH ROW BEGIN UPDATE c SET a = 2 WHERE a = NEW.k AND NEW.k = 6; END",
      "UPDATE p SET k = CASE k WHEN 5 THEN 6 WHEN 2 THEN 3 ELSE 2 END",
    ],
    rows: [
      [1, 3],
      [2, 3],
      [3, 2],
    ],
  },
  {
    name: "a child that a trigger inserts for the row that took the key",
    sql: [
      PARENT,
      "CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p (k) ON UPDATE CASCADE)",
      "INSERT INTO p VALUES (1, 1), (2, 2), (3, 3)",
      "INSERT INTO c VALUES (1, 1), (2, 2), (3, 3)",
      "CREATE TRIGGER z AFTER UPDATE ON p FOR EACH ROW BEGIN INSERT INTO c VALUES (NEW.id + 100, NEW.k); END",
      "UPDATE p SET k = k + 1",
    ],
    rows: [
      [1, 2],
      [2, 3],
      [3, 4],
      [101, 2],
      [102, 3],
      [103, 4],
    ],
  },
  {
    name: "a row that took the key and is deleted by a trigger",
    sql: [
      PARENT,
      "CREATE TABLE l (id INT PRIMARY KEY, k INT)",
      "CREATE TABLE c (id INT PRIMARY KEY, a INT REFERENCES p (k) ON UPDATE CASCADE ON DELETE CASCADE)",
      "INSERT INTO p VALUES (1, 1), (2, 2)",
      "INSERT INTO c VALUES (1, 1), (2, 2)",
      "INSERT INTO l VALUES (1, 2)",
      "CREATE TRIGGER y AFTER DELETE ON l FOR EACH ROW BEGIN DELETE FROM p WHERE k = OLD.k; END",
      "CREATE TRIGGER z AFTER UPDATE ON p FOR EACH ROW BEGIN DELETE FROM l WHERE k = NEW.k; END",
      "UPDATE p SET k = k + 1",
    ],
    rows: [[2, 3]],
  },
  ...["SET NULL", "SET DEFAULT", "RESTRICT"].map((action) => ({
    name: `${action} after CASCADE over one column`,
    sql: [
      PARENT,
      `CREATE TABLE c (id INT PRIMARY KEY, a INT, CONSTRAINT f1 FOREIGN KEY (a) REFERENCES p (k) ON UPDATE CASCADE, CONSTRAINT f2 FOREIGN KEY (a) REFERENCES p (k) ON UPDATE ${action})`,
      "INSERT INTO p VALUES (1, 1), (2, 2), (3, 3)",
      "INSERT INTO c VALUES (1, 1), (2, 2), (3, 3)",
      "UPDATE p SET k = k + 1",
    ],
    rows: [
      [1, 2],
      [2, 3],
      [3, 4],
    ],
  })),
  ...["", " ON UPDATE CASCADE"].map((above) => ({
    name: `a key without a clause beside CASCADE, two tables below (${above === "" ? "none" : "cascades"} above)`,
    sql: [
      PARENT,
      `CREATE TABLE q (id INT PRIMARY KEY, a INT UNIQUE REFERENCES p (k)${above})`,
      `CREATE TABLE r (id INT PRIMARY KEY, a INT UNIQUE REFERENCES p (k)${above})`,
      `CREATE TABLE c (id INT PRIMARY KEY, a INT, CONSTRAINT f1 FOREIGN KEY (a) REFERENCES q (a)${above === "" ? " ON UPDATE CASCADE" : ""}, CONSTRAINT f2 FOREIGN KEY (a) REFERENCES r (a) ON UPDATE CASCADE)`,
      "INSERT INTO p VALUES (1, 3), (2, 2), (3, 1)",
      "INSERT INTO q SELECT * FROM p",
      "INSERT INTO r SELECT * FROM p",
      "INSERT INTO c SELECT * FROM p",
      "UPDATE p SET k = k + 10",
    ],
    rows: [
      [1, 13],
      [2, 12],
      [3, 11],
    ],
  })),
])("whose child it is: $name", async ({ sql, rows }) => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const statement of sql) await db.execute(statement);
  expect((await db.execute("SELECT * FROM c ORDER BY id")).tuples()).toEqual(rows);
  expect((await db.checkIntegrity()).ok).toBe(true);
  await db.close();
});

it.each([true, false])(
  "two composite keys that share the column that shifts (together: %s)",
  async (together) => {
    triggerBatchTuning.enabled = together;
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await db.execute(
      "CREATE TABLE p (id INT PRIMARY KEY, t INT, x INT, y INT, UNIQUE (t, x), UNIQUE (t, y))",
    );
    await db.execute(
      `CREATE TABLE c (id INT PRIMARY KEY, t INT, x INT, y INT,
        FOREIGN KEY (t, x) REFERENCES p (t, x) ON UPDATE CASCADE,
        FOREIGN KEY (t, y) REFERENCES p (t, y) ON UPDATE CASCADE)`,
    );
    await db.execute("INSERT INTO p VALUES (1, 1, 7, 8), (2, 2, 7, 8), (3, 3, 7, 8)");
    await db.execute("INSERT INTO c VALUES (1, 1, 7, 8), (2, 2, 7, 8), (3, 3, 7, 8)");
    await db.execute("UPDATE p SET t = t + 1");
    expect((await db.execute("SELECT id, t FROM c ORDER BY id")).tuples()).toEqual([
      [1, 2],
      [2, 3],
      [3, 4],
    ]);
    await db.close();
  },
);
