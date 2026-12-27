/**
 * MERGE and ON CONFLICT DO UPDATE on a table that others reference (write/transaction.ts `#update`
 * and `#verify`), against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's rows, SQLSTATE and constraint name. A child whose parent gets a new key moves to
 * that key, whichever other parents the statement changes. Parents that one MERGE deletes and
 * changes are taken row by row, as if each had its own statement.
 *
 * Generated: one or two child tables, each with one or two foreign keys to two keys of the parent,
 * any ON DELETE mode and any ON UPDATE mode or none; a CHECK that some children break once they moved;
 * triggers of the parent, of the children, of the table they write; rows that reference themselves;
 * MERGE with DELETE, UPDATE and INSERT clauses in any selection, an UPDATE, or an upsert that changes
 * the second key; a few parents, or more than one write takes. With a trigger or a named action the
 * statement runs as the engine chooses and by native commands.
 *
 * A join has no order of rows, so a MERGE that breaks several rules may name any that one of its rows
 * breaks alone.
 *
 * Limits: a row that takes a deleted key is only pinned, for a parent without children: Minnow keeps
 * the children of the deleted row, and PostgreSQL deletes or clears them. A key without ON UPDATE
 * follows its parent and is compared with ON UPDATE CASCADE; the two write a child of two keys once and
 * twice, so only children with one key have the CHECK. An upsert has no named action and no trigger of
 * a child: what would need more than one of the engine's ways is refused (0A000). A child of two keys
 * has no trigger where a join deletes parents, whose order PostgreSQL leaves open.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, MERGE_CHILDREN_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { triggerBatchTuning } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const reach = createReach("merge children", MERGE_CHILDREN_REACH);
afterAll(() => {
  reach.assertReached();
});
let pg: PGlite;
beforeEach(async () => {
  pg = await PGlite.create();
}, 60_000);
afterEach(async () => {
  Object.assign(triggerBatchTuning, { enabled: true });
  Object.assign(rowHooksTuning, { enabled: true });
  await pg.close();
});

const UPDATE_ACTIONS = ["CASCADE", "CASCADE", "SET NULL", "NO ACTION", "RESTRICT"] as const;

const outcome = (work: Promise<{ readonly affectedRows?: number | null }>): Promise<unknown> =>
  work.then(
    ({ affectedRows }) => ({ rows: affectedRows ?? 0 }),
    (error: unknown) => {
      const { sqlState, code, constraint, constraintName } = error as Record<string, string>;
      return { state: sqlState ?? code ?? String(error), rule: constraint ?? constraintName };
    },
  );

/** The histories of a seed, ten to a test: hundreds of rows that go one by one take seconds. */
const PARTS = [0, 1, 2, 3];
for (const [seed, part] of seedsFor("next-merge-children", [0x3e01, 0x3e02, 0x3e03]).flatMap(
  (value) => PARTS.map((n) => [value, n] as const),
))
  it(`children keep their own parent (seed ${String(seed)}, part ${String(part)})`, async () => {
    const random = mulberry32(seed + part * 0x10000);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 40 / PARTS.length; history++) {
      reach.beginHistory();
      const parents = chance(0.25) ? 700 : 12;
      const upserts = chance(0.25);
      const modes = chance(0.6)
        ? ["CASCADE", "SET NULL"]
        : ["CASCADE", "SET NULL", "NO ACTION", "RESTRICT"];
      const setup: Array<readonly [string, string]> = [];
      const both = (sql: string, pgSql = sql): void => {
        setup.push([sql, pgSql]);
      };
      // Rows that reference themselves by the key they leave: the reference follows too.
      const own = !upserts && chance(0.3);
      const isNamed = !upserts && chance(0.5);
      both(
        `CREATE TABLE a (id INT PRIMARY KEY, u INT UNIQUE, v INT${own ? `, p INT REFERENCES a (id)${isNamed ? " ON UPDATE CASCADE" : ""})` : ")"}`,
        `CREATE TABLE a (id INT PRIMARY KEY, u INT UNIQUE, v INT${own ? ", p INT REFERENCES a (id) ON UPDATE CASCADE)" : ")"}`,
      );
      both("CREATE TABLE log (id INT)");
      both("CREATE TABLE again (id INT)");
      both(
        `INSERT INTO a SELECT n, 5000 + n, n % ${String(3 + pick(4))} FROM generate_series(1, ${String(parents)}) s(n)`,
      );
      const children = ["c", "d"].slice(0, 1 + pick(2));
      const twoKeys = new Set<string>();
      let named = 0;
      const clausesNamed = new Set<(typeof UPDATE_ACTIONS)[number]>();
      for (const child of children) {
        const two = chance(0.3);
        if (two) twoKeys.add(child);
        const refs = [
          ["x", "a (id)"],
          ["y", "a (u)"],
        ].filter((_, k) => two || (k === 1) === upserts);
        const keys = refs.map(
          ([column, parent]) =>
            `CONSTRAINT k${String(named++)} FOREIGN KEY (${String(column)}) REFERENCES ${String(parent)} ON DELETE ${one(modes)}`,
        );
        const rule =
          !two && chance(0.3)
            ? [
                `CONSTRAINT must_${child} CHECK (v <> 1 OR ${upserts ? "y BETWEEN 5000 AND 6000" : "x < 1000"})`,
              ]
            : [];
        const text = (clause: string): string =>
          `CREATE TABLE ${child} (id INT PRIMARY KEY, x INT, y INT, v INT, ${[...rule, ...keys.map((key) => key + clause)].join(", ")})`;
        const action = isNamed ? one(UPDATE_ACTIONS) : null;
        const clause = action === null ? "" : ` ON UPDATE ${action}`;
        if (action !== null) clausesNamed.add(action);
        both(text(clause), text(clause === "" ? " ON UPDATE CASCADE" : clause));
        const rows = Array.from({ length: parents }, (_, n) => {
          const x = chance(0.1) ? "NULL" : String(1 + pick(parents));
          const y = chance(0.1) ? "NULL" : String(5001 + pick(parents));
          return `(${String(n)}, ${x}, ${y}, ${chance(3 / parents) ? "1" : "0"})`;
        });
        both(`INSERT INTO ${child} VALUES ${rows.join(", ")}`);
      }
      // (NO ACTION and RESTRICT refuse most changes of the key they are for.)
      const asks = clausesNamed.has("NO ACTION") || clausesNamed.has("RESTRICT");
      const moves =
        asks && chance(0.6)
          ? "u = a.u + 10000"
          : one(["id = a.id + 10000", "id = a.id + 10000, u = a.u + 10000", "u = a.u + 10000"]);
      const set = own && moves.startsWith("id") ? `${moves}, p = a.id` : moves;
      const clauses = [
        chance(0.6) ? "WHEN MATCHED AND a.v = 0 THEN DELETE" : "",
        chance(0.9)
          ? `WHEN MATCHED${chance(0.3) ? " AND a.v <> 2" : ""} THEN UPDATE SET ${set}`
          : "",
        chance(0.4) ? "WHEN NOT MATCHED THEN INSERT VALUES (s.n + 20000, s.n + 20000, 9)" : "",
      ].filter((clause) => clause !== "");
      if (clauses.length === 0) clauses.push(`WHEN MATCHED THEN UPDATE SET ${set}`);
      const updates = !upserts && chance(0.25);
      let triggers = 0;
      const trigger = (when: string, table: string, body: string): void => {
        const name = `t${String(triggers++)}`;
        const head = `CREATE TRIGGER ${name} ${when} ON ${table} FOR EACH ROW`;
        both(
          `${head} BEGIN ${body}; END`,
          `CREATE OR REPLACE FUNCTION ${name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN COALESCE(NEW, OLD); END $$; ${head} EXECUTE FUNCTION ${name}()`,
        );
      };
      const when = (events: readonly string[]): string =>
        `${one(["BEFORE", "AFTER"])} ${one(events)}`;
      const ofParent = chance(0.4);
      if (ofParent) trigger(when(["UPDATE", "DELETE"]), "a", "INSERT INTO log VALUES (OLD.id)");
      // (A row whose parents both go is first cleared or first gone by the order of the parents, and
      // the rows of a join have none.)
      const joinDeletes = !updates && clauses.some((clause) => clause.endsWith("DELETE"));
      const heard = upserts
        ? []
        : children.filter((child) => !(joinDeletes && twoKeys.has(child)) && chance(0.4));
      for (const child of heard)
        trigger(when(["UPDATE", "UPDATE", "DELETE"]), child, "INSERT INTO log VALUES (OLD.id)");
      const nests = triggers > 0 && !upserts && chance(0.3);
      if (nests) trigger("AFTER INSERT", "log", "INSERT INTO again VALUES (NEW.id)");
      const byBoth = triggers > 0 || isNamed;
      const sql = updates
        ? `UPDATE a SET ${set} WHERE id > ${String(pick(4))}`
        : upserts
          ? `INSERT INTO a SELECT n, 20000 + n, 9 FROM generate_series(1, ${String(parents + 3)}) s(n) ON CONFLICT (id) DO UPDATE SET u = a.u + 10000`
          : `MERGE INTO a USING (SELECT n FROM generate_series(1, ${String(parents + 3)}) g(n)) s ON a.id = s.n ${clauses.join(" ")}`;

      const label = `seed ${String(seed)} part ${String(part)} history ${String(history)}\n${[...setup.map(([mine]) => mine.slice(0, 1_000)), sql].join(";\n")}`;
      await pg.exec("DROP TABLE IF EXISTS c, d, a, log, again CASCADE");
      for (const [, theirs] of setup) await pg.exec(theirs);
      const postgres = await outcome(pg.query(sql));
      const isRefused = !("rows" in (postgres as object));
      // The first rule broken depends on the order of the parents, which a join leaves open: any that
      // one of its rows breaks alone will do.
      const allowed = [postgres];
      if (isRefused && !updates && !upserts)
        for (let n = 1; n <= parents + 3; n++) {
          await pg.exec("BEGIN");
          const alone = sql.replace(
            /generate_series\(1, \d+\)/,
            `generate_series(${String(n)}, ${String(n)})`,
          );
          const refusal = await outcome(pg.query(alone));
          if (!("rows" in (refusal as object))) allowed.push(refusal);
          await pg.exec("ROLLBACK");
        }
      const tables = ["a", "log", "again", ...children];
      const expected: unknown[] = [];
      for (const table of tables)
        expected.push(
          (await pg.query(`SELECT * FROM ${table} ORDER BY id`, [], { rowMode: "array" })).rows,
        );
      for (const native of byBoth ? [false, true] : [false]) {
        const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
        for (const [mine] of setup) await db.execute(mine);
        Object.assign(triggerBatchTuning, { enabled: !native });
        Object.assign(rowHooksTuning, { enabled: !native });
        expect(allowed, `native ${String(native)} ${label}`).toContainEqual(
          await outcome(db.execute(sql)),
        );
        Object.assign(triggerBatchTuning, { enabled: true });
        Object.assign(rowHooksTuning, { enabled: true });
        for (const [k, table] of tables.entries())
          expect(
            (await db.query(`SELECT * FROM ${table} ORDER BY id`)).tuples(),
            `${table}, native ${String(native)} ${label}`,
          ).toEqual(expected[k]);
        await db.close();
      }

      const accepted = !isRefused;
      reach.reach(accepted ? "accepted" : "refused");
      reach.reach(updates ? "UPDATE" : upserts ? "ON CONFLICT DO UPDATE" : "MERGE");
      if (accepted && sql.includes("p = a.id")) reach.reach("rows that reference themselves");
      if (ofParent) reach.reach("a trigger of the parent");
      if (accepted && !updates && !upserts) {
        if (isNamed && own) reach.reach("MERGE, a named action on rows that reference themselves");
        for (const action of clausesNamed) reach.reach(`MERGE, a key with ON UPDATE ${action}`);
        if (heard.length > 0) reach.reach("MERGE, a trigger of a child");
        if (heard.length > 1) reach.reach("MERGE, triggers of two children");
        if (nests) reach.reach("MERGE, a trigger that fires another");
        if (own && ofParent) reach.reach("MERGE, a trigger on rows that reference themselves");
      }
      if (accepted && parents > 12 && sql.includes("UPDATE SET"))
        reach.reach("more keys changed than one write takes");
      if (sql.includes("THEN DELETE") && sql.includes("UPDATE SET"))
        reach.reach(accepted ? "deletes and changes parents" : "deletes and changes, refused");
    }
  });

it.each(["RESTRICT", "NO ACTION", "CASCADE", "SET NULL"])(
  "ON DELETE %s: a row that takes a deleted key without children brings its own",
  async (action) => {
    const setup = (clause: string): string[] => [
      "CREATE TABLE a (id INT PRIMARY KEY)",
      `CREATE TABLE c (id INT PRIMARY KEY, x INT REFERENCES a (id) ON DELETE ${action}${clause})`,
      "INSERT INTO a VALUES (1), (2), (3)",
      "INSERT INTO c VALUES (1, 2), (2, 3)",
    ];
    const sql =
      "MERGE INTO a USING (SELECT n FROM generate_series(1, 2) g(n)) s ON a.id = s.n WHEN MATCHED AND a.id = 1 THEN DELETE WHEN MATCHED THEN UPDATE SET id = 1";
    const read = "SELECT id, x FROM c ORDER BY id";
    for (const text of setup(" ON UPDATE CASCADE")) await pg.exec(text);
    expect(await outcome(pg.query(sql))).toEqual({ rows: 2 });
    expect((await pg.query(read, [], { rowMode: "array" })).rows).toEqual([
      [1, 1],
      [2, 3],
    ]);
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    for (const text of setup("")) await db.execute(text);
    expect(await outcome(db.execute(sql))).toEqual({ rows: 2 });
    expect((await db.query(read)).tuples()).toEqual([
      [1, 1],
      [2, 3],
    ]);
    await db.close();
  },
);
