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
 * table that references itself, a grandchild, triggers, which rows change and how, and whether the
 * actions run for all parent rows together or parent by parent, on the ordinary writer or as native
 * commands.
 *
 * The second generated test lets the keys change at random, beside other actions, and its first law is
 * PostgreSQL itself: a statement it accepts gives the same rows. Only what it refuses for its order
 * of the unique checks (23505) is compared with the two steps.
 *
 * Limits: parent by parent, a child whose own unique key is the reference may meet the key of a
 * child that has not moved yet: PostgreSQL's 23505. What triggers write is not compared where
 * PostgreSQL refuses the statement, as they fire twice in its two steps; those cases are pinned, as
 * are two composite keys that share a column. SET DEFAULT is not generated: PostgreSQL checks the
 * default after each of the two steps.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, KEY_SHIFT_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { TriggerBatches, triggerBatchTuning, triggerBatchWork } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: 120_000 });

const reach = createReach("key shifts", KEY_SHIFT_REACH);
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
      const modes = [mode(), mode(), mode()];
      const ddl = [
        `CREATE TABLE p (id INT PRIMARY KEY, t INT, k INT${self ? ", a INT" : ""}, UNIQUE ${key}${
          self ? `, FOREIGN KEY (a) REFERENCES p (k)${modes[0] ?? ""}` : ""
        })`,
      ];
      if (!self)
        ddl.push(
          `CREATE TABLE c (id INT PRIMARY KEY, ct INT, a INT${childrenKey}, b INT, CONSTRAINT first FOREIGN KEY ${child} REFERENCES p ${key}${modes[0] ?? ""}${
            second === null
              ? ""
              : `, CONSTRAINT second FOREIGN KEY ${composite ? `(ct, ${second})` : `(${second})`} REFERENCES p ${key}${modes[1] ?? ""}`
          })`,
        );
      if (grandchild)
        ddl.push(
          `CREATE TABLE g (id INT PRIMARY KEY, a INT, FOREIGN KEY (a) REFERENCES c (a)${modes[2] ?? ""})`,
        );
      const trigger = chance(0.25) ? pick(self ? ["p"] : ["p", "c"]) : null;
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
          keys.map((k, at) => `(${String(at)}, 1, ${String(k)}${self ? ", NULL" : ""})`),
        )}`,
      ];
      if (self) fill.push(`UPDATE p SET a = (k * 7) % ${String(rows)} + 1 WHERE id % 5 > 0`);
      else
        fill.push(
          `INSERT INTO c VALUES ${list(
            grandchild
              ? keys.map((k) => `(${String(k)}, 1, ${String(k)}, 0)`)
              : Array.from(
                  { length: rows * 2 },
                  (_, id) =>
                    `(${String(id)}, 1, ${nullable(1 + below(rows))}, ${second === "b" ? nullable(1 + below(rows)) : "0"})`,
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
        // (Named actions, and actions that fire triggers, refuse it: docs, sql/triggers.mdx.)
        const returning =
          trigger === "p" && !self && round > 0 && !ddl.some((table) => table.includes("ON UPDATE"))
            ? " RETURNING id"
            : "";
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
        if (actual === "23505" && expected === null && !together && grandchild) {
          reach.reach("refused by the child's own key, parent by parent");
          break;
        }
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
        reach.reach(together ? "all parents together" : "parent by parent");
        if (returning !== "") reach.reach("RETURNING");
        if (way === "ordinary writer") reach.reach("parent by parent on the ordinary writer");
        else expect(triggerBatchWork.fallbacks, label()).toBe(fallbacks);
        if (self) reach.reach("a table that references itself");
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
      const label = `seed ${String(seed)}, history ${String(history)}\n${[...ddl, ...fill, ...(fires ? [trigger] : []), change("")].join(";\n")}`;
      let expected = await stateOf(pg.exec(change("")));
      const accepted = expected === null;
      if (expected === "23505" && !fires) {
        expected = await stateOf(pg.exec(change(` + ${String(AWAY)}`)));
        expected ??= await stateOf(
          pg.exec(`UPDATE p SET k = k - ${String(AWAY)} WHERE k > ${String(AWAY / 2)}`),
        );
      }
      triggerBatchTuning.enabled = random() < 0.5;
      const actual = await stateOf(db.execute(change("")));
      if (!accepted && fires) reach.reach("refused by PostgreSQL, with a trigger");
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
          reach.reach(name);
          reach.reach(accepted ? "accepted by PostgreSQL" : "accepted by PostgreSQL in two steps");
          if (fires) reach.reach("accepted by PostgreSQL, with a trigger");
        }
      }
      expect((await db.checkIntegrity()).ok, label).toBe(true);
      await db.close();
    }
  },
);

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
      "UPDATE p SET k = k + 1",
    ],
    rows: [
      [1, 4],
      [2, 3],
      [3, 2],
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
