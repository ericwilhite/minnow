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
 * actions run for all parent rows together or parent by parent.
 *
 * Limits: parent by parent, a child whose own unique key is the reference may meet the key of a
 * child that has not moved yet: PostgreSQL's 23505. What triggers write is not compared, as they
 * fire twice in PostgreSQL's two steps. Two composite keys that share a column are pinned below.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, KEY_SHIFT_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { triggerBatchTuning, triggerBatchWork } from "../owner/trigger-batches.js";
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

      const together = chance(0.5);
      triggerBatchTuning.enabled = together;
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
        `seed ${String(seed)}, history ${String(history)}, ${together ? "together" : "one by one"}\n${[...ddl, ...minnowOnly, ...fill, ...ran].join(";\n")}`;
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
        const sql = `UPDATE p SET ${changed} = ${next} WHERE ${where}`;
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
        expect(triggerBatchWork.fallbacks, label()).toBe(fallbacks);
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
