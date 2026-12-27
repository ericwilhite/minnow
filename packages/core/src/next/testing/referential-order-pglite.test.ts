/**
 * Which foreign-key action of a DELETE runs first, and which rule of two refuses it
 * (write/transaction.ts `#checkWritten`, write/referential-order.ts), against PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's rows, SQLSTATEs and constraint names. The actions are its AFTER ROW triggers:
 * for each deleted row in order its foreign keys in the order they were made; what an action's own
 * statement calls for waits behind those. A failed statement leaves nothing behind.
 *
 * Generated: up to eight foreign keys among four tables (two of the same child, a grandchild, a
 * table that references itself), to three keys of the parent, one of them of two columns
 * that another key shares; each with a mode; NOT NULL, CHECK and generated columns; children that log through a trigger; and the rows.
 *
 * Limits: SQL makes a key with its table, so a cycle of tables is referential-order.test.ts's. Every table has fewer rows than one write takes (referential-batches-pglite.test.ts has
 * more). A key whose own column another key references follows it (ON UPDATE CASCADE for PostgreSQL).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, REFERENTIAL_ORDER_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { deleteOrderWork } from "../write/referential-order.js";

vi.setConfig({ testTimeout: 240_000 });

const reach = createReach("referential order", REFERENTIAL_ORDER_REACH);
type State = Parameters<typeof reach.reach>[0];
afterAll(() => {
  reach.assertReached();
});

// One for each seed: PGlite answers 54001 to anything after some hundred refused statements.
let pg: PGlite;
beforeEach(async () => {
  pg = await PGlite.create();
}, 60_000);
afterEach(() => pg.close());

/** What a statement did, or the rule that refused it. */
type Outcome = { readonly rows: number } | { readonly state: string; readonly rule: string };
const outcome = (work: Promise<{ readonly affectedRows?: number | null }>): Promise<Outcome> =>
  work.then(
    ({ affectedRows }) => ({ rows: affectedRows ?? -1 }),
    (error: unknown) => {
      const { sqlState, code, constraint, constraintName } = error as {
        sqlState?: string;
        code?: string;
        constraint?: string;
        constraintName?: string;
      };
      const rule = constraint ?? constraintName ?? "";
      // Without a SQLSTATE it is no refusal of PostgreSQL's, whatever it says.
      return { state: sqlState ?? code ?? String(error), rule: NAMED.test(rule) ? rule : "" };
    },
  );

/** The rules the test names itself. */
const NAMED = /^(?:k|must)\d+$/;
const MODES = ["CASCADE", "CASCADE", "SET NULL", "SET NULL", "RESTRICT", "NO ACTION"] as const;
type Mode = (typeof MODES)[number];

type Table = "a" | "c" | "d" | "g";
interface Key {
  readonly name: string;
  readonly child: Table;
  readonly columns: readonly string[];
  readonly parent: Table;
  readonly parentColumns: readonly string[];
  readonly mode: Mode;
}

for (const seed of seedsFor("next-referential-order", [0xfb01, 0xfb02, 0xfb03, 0xfb04]))
  it(`runs the actions of a DELETE in PostgreSQL's order (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const chance = (p: number): boolean => random() < p;
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 100; history++) {
      reach.beginHistory();
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      const ran: string[] = [];
      const both = async (sql: string, pgSql = sql): Promise<Outcome> => {
        ran.push(sql);
        const context = `seed ${String(seed)} history ${String(history)}\n${ran.join(";\n")}`;
        const postgres = await outcome(
          pg.query(pgSql).then((r) => ({ affectedRows: r.affectedRows ?? 0 })),
        );
        const minnow = await outcome(
          db.execute(sql).then((r) => ({ affectedRows: r.affectedRows ?? 0 })),
        );
        expect(minnow, context).toEqual(postgres);
        return postgres;
      };
      await pg.exec("DROP TABLE IF EXISTS a, c, d, g, log CASCADE");

      /** Tables whose `u` is computed from `x`. */
      const generatedTables = new Set<string>();

      // ── The definitions ─────────────────────────────────────────────────────────────────────
      const keys: Key[] = [];
      const add = (child: Table, columns: readonly string[], parent: Table, to?: string): void => {
        const single = to ?? (parent === "a" ? one(["id", "u"]) : one(["id", "id", "u"]));
        const parentColumns = columns.length === 2 ? ["id", "u"] : [single];
        const name = `k${String(keys.length)}`;
        keys.push({ name, child, columns, parent, parentColumns, mode: one(MODES) });
      };
      // A key of two columns: the others over them name the same parent row.
      const pair = chance(0.25);
      const two = chance(0.75);
      add("c", ["x"], "a", pair ? "id" : undefined);
      if (chance(0.8)) add("c", ["y"], "a", pair ? "u" : undefined);
      if (pair) add("c", ["x", "y"], "a");
      if (two) add("d", ["x"], one<Table>(["a", "a", "c"]));
      if (two && chance(0.4)) add("d", ["y"], one<Table>(["a", "c"]));
      const grand = chance(0.5);
      if (grand) add("g", ["x"], one<Table>(["c", "c", two ? "d" : "c"]));
      if (grand && chance(0.4)) add("g", ["y"], one<Table>(["a", "c"]));
      if (chance(0.3)) add("a", ["x"], "a");
      const tables: Table[] = [
        "a",
        "c",
        ...(two ? ["d" as const] : []),
        ...(grand ? ["g" as const] : []),
      ];
      const said = ({ name, columns, parent, parentColumns, mode }: Key): string =>
        `CONSTRAINT ${name} FOREIGN KEY (${columns.join(", ")}) REFERENCES ${parent} (${parentColumns.join(", ")}) ON DELETE ${mode}`;
      const follows = " ON UPDATE CASCADE";
      const notNull = new Set<string>();
      const checks = new Map<string, readonly string[]>();
      for (const table of tables) {
        for (const column of ["x", "y"]) if (chance(0.2)) notNull.add(`${table}.${column}`);
        const rules = [
          "x IS NOT NULL",
          "x IS NOT NULL OR y IS NULL",
          "y IS NOT NULL OR x IS NULL",
          "x IS NOT NULL OR y IS NOT NULL",
        ];
        const chosen = chance(0.5) ? [one(rules), ...(chance(0.3) ? [one(rules)] : [])] : [];
        checks.set(table, chosen);
        // A column computed from a reference, which another table references where it is `u`.
        const generated = table !== "a" && chance(0.15);
        const own = keys.filter((key) => key.child === table);
        if (chance(0.5)) own.reverse();
        const definition = (more: string): string =>
          `CREATE TABLE ${table} (${[
            "id INT PRIMARY KEY",
            generated ? "u INT GENERATED ALWAYS AS (x + 100) STORED UNIQUE" : "u INT UNIQUE",
            ...["x", "y"].map((c) => `${c} INT${notNull.has(`${table}.${c}`) ? " NOT NULL" : ""}`),
            ...chosen.map((rule, k) => `CONSTRAINT must${String(k)} CHECK (${rule})`),
            ...(table === "a" ? ["UNIQUE (id, u)"] : []),
            ...own.map((key) => said(key) + more),
          ].join(", ")})`;
        if (generated) generatedTables.add(table);
        await both(definition(""), definition(follows));
      }
      const logged = chance(0.15);
      await both("CREATE TABLE log (event TEXT, id INT)");

      // ── The rows ─────────────────────────────────────────────────────────────────────────────
      const sizes = { a: 6, c: 7, d: 5, g: 5 };
      const rowsOf = async (table: Table): Promise<void> => {
        for (let id = 1; id <= sizes[table]; id++) {
          const shared = 1 + pick(sizes.a);
          const value = (column: string): string => {
            const key = keys.find((k) => k.child === table && k.columns.includes(column));
            if (key === undefined) return chance(0.3) ? "NULL" : String(pick(5));
            if (!notNull.has(`${table}.${column}`) && chance(0.2)) return "NULL";
            // A row of the parent, of its own table an earlier one (or itself).
            const of =
              pair && table === "c"
                ? shared
                : 1 + pick(key.parent === table ? id : sizes[key.parent]);
            const parentColumn = key.parentColumns[key.columns.indexOf(column)];
            if (parentColumn === "id") return String(of);
            return String(generatedTables.has(key.parent) ? 101 + pick(6) : 100 + of);
          };
          const generated = generatedTables.has(table);
          const columns = ["x", "y"];
          await both(
            `INSERT INTO ${table} (id, ${generated ? "" : "u, "}${columns.join(", ")}) VALUES (${String(id)}, ${generated ? "" : `${String(100 + id)}, `}${columns.map(value).join(", ")})`,
          );
        }
      };
      for (const table of tables) await rowsOf(table);
      if (logged)
        for (const table of tables.slice(1))
          for (const event of ["UPDATE", "DELETE"]) {
            const body = `INSERT INTO log VALUES ('${table} ${event}', OLD.id)`;
            const head = `CREATE TRIGGER log_${table}_${event} AFTER ${event} ON ${table} FOR EACH ROW`;
            await pg.exec(
              `CREATE OR REPLACE FUNCTION log_${table}_${event}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$`,
            );
            await both(
              `${head} BEGIN ${body}; END`,
              `${head} EXECUTE FUNCTION log_${table}_${event}()`,
            );
          }

      // ── The statements ───────────────────────────────────────────────────────────────────────
      for (let step = 0; step < 4; step++) {
        const table = step === 0 ? "a" : one(["a", "a", "a", ...tables]);
        const some = one([
          "",
          " WHERE id > 2",
          ` WHERE id = ${String(1 + pick(6))}`,
          " WHERE id % 2 = 0",
        ]);
        const before = { ...deleteOrderWork };
        const result = await both(`DELETE FROM ${table}${some}`);
        const state: State | null =
          "rows" in result
            ? result.rows > 0
              ? "deleted"
              : null
            : ((
                {
                  "23001": "refused by RESTRICT",
                  "23503": "refused by NO ACTION",
                  "23502": "refused by NOT NULL",
                  "23514": "refused by a CHECK",
                } as const
              )[result.state] ?? null);
        if (state !== null) reach.reach(state);
        if (deleteOrderWork.ordered > before.ordered) reach.reach("run in PostgreSQL's order");
        if (deleteOrderWork.together > before.together) reach.reach("run together");
        if (deleteOrderWork.again > before.again) reach.reach("refused, and asked again in order");
        if (deleteOrderWork.other > before.other) reach.reach("the first rule was another one");
        if (deleteOrderWork.askOnlyBatched > before.askOnlyBatched)
          reach.reach("ask-only chunked refusal");
        if (deleteOrderWork.batchedWrites > before.batchedWrites) reach.reach("chunked writes");
        if (deleteOrderWork.inChunkFiltered > before.inChunkFiltered)
          reach.reach("filtered in chunk");
        if (deleteOrderWork.barriers > before.barriers) reach.reach("mid-chunk barrier");
        if (deleteOrderWork.chunkShrunk > before.chunkShrunk) reach.reach("chunk shrunk");
        for (const name of [...tables, "log"]) {
          const sql = `SELECT * FROM ${name} ORDER BY 1, 2`;
          const minnow = (await db.query(sql)).tuples();
          const { rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
          expect(
            minnow,
            `seed ${String(seed)} history ${String(history)}: ${sql}\n${ran.join(";\n")}`,
          ).toEqual(rows);
        }
      }
      if (keys.some(({ child, parent }) => child === parent))
        reach.reach("a table of its own rows");
      if (logged) reach.reach("triggers of the children");
      if (keys.some(({ columns }) => columns.length === 2)) reach.reach("a shared column");
      await db.close();
    }

    // Multi-chunk ordered DELETE: enough children (> IN_ORDER_CHUNK_CHILDREN / 2 per key) to
    // cross chunk boundaries and trigger `chunkShrunk` against PostgreSQL.
    {
      reach.beginHistory();
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      const ran: string[] = [];
      const both = async (sql: string): Promise<Outcome> => {
        ran.push(sql);
        const context = `seed ${String(seed)} multi-chunk\n${ran.join(";\n")}`;
        const postgres = await outcome(
          pg.query(sql).then((r) => ({ affectedRows: r.affectedRows ?? 0 })),
        );
        const minnow = await outcome(
          db.execute(sql).then((r) => ({ affectedRows: r.affectedRows ?? 0 })),
        );
        expect(minnow, context).toEqual(postgres);
        return postgres;
      };
      await pg.exec("DROP TABLE IF EXISTS a, c, d, g, log CASCADE");
      await both("CREATE TABLE a (id INT PRIMARY KEY, u INT UNIQUE)");
      const lateRefusal = chance(0.5);
      await both(
        "CREATE TABLE c (id INT PRIMARY KEY, x INT REFERENCES a (id) ON DELETE CASCADE, y INT REFERENCES a (u) ON DELETE NO ACTION)",
      );
      await both("INSERT INTO a SELECT n, 10000 + n FROM generate_series(1, 120) s(n)");
      // 15 children per parent (1,800 rows) so a 2-key chunk shrinks past its per-key child cap.
      await both(
        "INSERT INTO c SELECT n, 1 + ((n - 1) % 120), 10001 + ((n - 1) % 120) FROM generate_series(1, 1800) s(n)",
      );
      if (lateRefusal) {
        // One child of the last deleted parent points `x` at a surviving parent and `y` at 119.
        await both("INSERT INTO a VALUES (121, 10121)");
        await both("INSERT INTO c VALUES (9999, 121, 10119)");
      }
      const before = { ...deleteOrderWork };
      await both("DELETE FROM a WHERE id <= 120");
      if (deleteOrderWork.batchedWrites > before.batchedWrites) reach.reach("chunked writes");
      if (deleteOrderWork.inChunkFiltered > before.inChunkFiltered)
        reach.reach("filtered in chunk");
      if (deleteOrderWork.chunkShrunk > before.chunkShrunk) reach.reach("chunk shrunk");
      for (const name of ["a", "c"]) {
        const sql = `SELECT * FROM ${name} ORDER BY 1`;
        const minnow = (await db.query(sql)).tuples();
        const { rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
        expect(minnow, `seed ${String(seed)} multi-chunk: ${sql}`).toEqual(rows);
      }
      await db.close();
    }
  });
