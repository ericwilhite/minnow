/**
 * The names of a table's constraints, against PostgreSQL (PGlite).
 *
 * Law: a constraint without a name gets PostgreSQL's: the table, its columns, and `check`, `key` or
 * `fkey`, with a number where the name is taken. The checks are named first, then the keys, then the
 * foreign keys. A CHECK carries a column's name if it reads that one alone. UNIQUE over the same
 * columns as the primary key or an earlier UNIQUE adds no key. A given name that is taken by then is
 * refused with 42710.
 *
 * Generated: CREATE TABLE with constraints of each kind, at a column or on their own, with no name, a
 * new one, or one that another constraint would get; then ALTER TABLE ADD COLUMN and a reopen.
 *
 * Limits: PostgreSQL chooses a name that no constraint or relation of the schema has, Minnow one that
 * no other constraint of the table has. The primary key is always `<table>_pkey` here: no other
 * constraint is given that name, and no UNIQUE over its column is given any.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { CONSTRAINT_NAMES_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const reach = createReach("constraint names", CONSTRAINT_NAMES_REACH);
let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

const PARENT = "CREATE TABLE p (k INT PRIMARY KEY, u INT UNIQUE, UNIQUE (k, u))";
type Kind = "CHECK" | "UNIQUE" | "FOREIGN KEY";
/** Kind, name and columns; the columns of a CHECK in the order of the table. */
type Constraint = readonly [kind: Kind, name: string, columns: string];

const stateOf = (error: unknown): string => {
  const { sqlState, code } = error as Record<string, string | undefined>;
  return sqlState ?? code ?? String(error);
};

async function postgres(sql: string): Promise<string | Constraint[]> {
  await pg.exec(`DROP SCHEMA public CASCADE; CREATE SCHEMA public; ${PARENT}`);
  try {
    await pg.exec(sql);
  } catch (error) {
    // (A key's name is that of its index too: PostgreSQL may name the relation.)
    return stateOf(error).replace("42P07", "42710");
  }
  const { rows } = await pg.query<[Kind, string, string]>(
    `SELECT CASE contype WHEN 'c' THEN 'CHECK' WHEN 'u' THEN 'UNIQUE' ELSE 'FOREIGN KEY' END, conname,
       COALESCE((SELECT string_agg(attname, ',' ORDER BY CASE contype WHEN 'c' THEN attnum ELSE place END)
         FROM unnest(conkey) WITH ORDINALITY k(num, place)
         JOIN pg_attribute ON attrelid = conrelid AND attnum = num), '')
     FROM pg_constraint WHERE conrelid = 't'::regclass AND contype IN ('c', 'u', 'f')
     ORDER BY contype, pg_constraint.oid`,
    [],
    { rowMode: "array" },
  );
  return rows;
}

async function constraintsOf(db: MinnowDatabase): Promise<Constraint[]> {
  const { tables } = await db.describeCatalog();
  const table = tables.find(({ name }) => name === "t");
  if (table === undefined) throw new Error("no table t");
  const names = (ids: readonly number[]): string =>
    ids.map((id) => table.columns.find((column) => column.id === id)?.name).join();
  const inOrder = (ids: readonly number[]): number[] =>
    table.columns.map(({ id }) => id).filter((id) => ids.includes(id));
  return [
    ...table.checks.map((c): Constraint => ["CHECK", c.name, names(inOrder(c.columnIds))]),
    ...table.foreignKeys.map((f): Constraint => ["FOREIGN KEY", f.name, names(f.columnIds)]),
    ...table.indexes
      .filter(({ role }) => role === "unique")
      .map((u): Constraint => ["UNIQUE", u.name, names(u.columnIds)]),
  ];
}

const CHECKS = ["x > 0", "x < 9 AND x > 1", "y > 0", "x < y", "x_y > x", "1 = 1"] as const;
const NAMES = ["q", "t_x_check", "t_check", "t_x_key", "t_x_y_key", "t_x_fkey", "t_x_fkey1"];

describe.each(seedsFor("next-constraint-names", [0xc001, 0xc002, 0xc003]))("seed %i", (seed) => {
  it("names constraints as PostgreSQL does, and keeps the names", async () => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;

    for (let history = 0; history < 60; history++) {
      reach.beginHistory();
      const given: string[] = [];
      const name = (): string => {
        if (random() < 0.75) return "";
        given.push(one(NAMES));
        return `CONSTRAINT ${String(given.at(-1))} `;
      };
      const written: Array<{ readonly columns: string; readonly named: boolean }> = [];
      const constraint = (column: string | null): string => {
        const kind = one(["CHECK", "UNIQUE", "REFERENCES", "REFERENCES"] as const);
        if (kind === "CHECK") return `${name()}CHECK (${one(CHECKS)})`;
        const columns = column ?? one(["x", "y", "x_y", "x, y", "y, x", "id"]);
        // (Named, the UNIQUE of the primary key's column would name that key.)
        const title = kind === "UNIQUE" && columns === "id" ? "" : name();
        if (kind === "UNIQUE") written.push({ columns, named: title !== "" });
        if (kind === "UNIQUE") return `${title}UNIQUE${column === null ? ` (${columns})` : ""}`;
        const target = columns.includes(", ") ? "p (k, u)" : one(["p", "p (k)", "p (u)"]);
        return `${title}${column === null ? `FOREIGN KEY (${columns}) ` : ""}REFERENCES ${target}`;
      };
      const list = (most: number, column: string | null): string[] =>
        Array.from({ length: pick(most + 1) }, () => constraint(column));
      const sql = `CREATE TABLE t (id INT PRIMARY KEY, ${[
        ...["x", "y", "x_y"].map((column) => [`${column} INT`, ...list(2, column)].join(" ")),
        ...list(4, null),
      ].join(", ")})`;

      const label = `seed ${String(seed)} history ${String(history)}\n${sql}`;
      const expected = await postgres(sql);
      const backend = new MemoryBackend();
      let db = await MinnowDatabase.open({ backend });
      try {
        await db.execute(PARENT);
        const state = await db.execute(sql).then(() => null, stateOf);
        expect(state ?? (await constraintsOf(db)), label).toEqual(expected);
        if (typeof expected === "string") {
          expect(expected, label).toBe("42710");
          reach.reach("a repeated name");
          continue;
        }
        await db.execute("ALTER TABLE t ADD COLUMN more INT DEFAULT 1");
        await db.close();
        db = await MinnowDatabase.open({ backend });
        expect(await constraintsOf(db), `reopened, ${label}`).toEqual(expected);
      } finally {
        await db.close();
      }

      const unnamed = expected.filter(([, title]) => !given.includes(title));
      for (const [kind, title, columns] of unnamed) {
        if (kind === "CHECK")
          reach.reach(
            `a CHECK of ${columns === "" ? "no column" : columns.includes(",") ? "two columns" : "one column"}`,
          );
        if (/\d$/u.test(title)) reach.reach(`a numbered ${kind}`);
        if (title.endsWith("_fkey2")) reach.reach("a third FOREIGN KEY of one name");
      }
      const suffix = { CHECK: "check", UNIQUE: "key", "FOREIGN KEY": "fkey" };
      if (
        expected.some(
          ([kind, title]) => title !== "q" && !new RegExp(`_${suffix[kind]}\\d*$`, "u").test(title),
        )
      )
        reach.reach("a name given to another kind");
      const keys = expected.filter(([kind]) => kind === "UNIQUE");
      if (keys.length < written.length) reach.reach("a UNIQUE that adds no key");
      const isRepeated = ({ columns, named }: (typeof written)[number], at: number): boolean =>
        named && written.findIndex((one) => one.columns === columns && !one.named) === 0 && at > 0;
      if (written.some(isRepeated)) reach.reach("a later name for an unnamed UNIQUE");
    }
  });
});

it("a violation names the numbered constraint", async () => {
  const sql =
    "CREATE TABLE t (id INT PRIMARY KEY, x INT CHECK (x > 0) CHECK (x < 9), a_b INT UNIQUE, a INT, b INT, UNIQUE (a, b), FOREIGN KEY (x) REFERENCES p (k), FOREIGN KEY (x) REFERENCES p (u))";
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await pg.exec(`DROP SCHEMA public CASCADE; CREATE SCHEMA public; ${PARENT}; ${sql}`);
  await db.execute(PARENT);
  await db.execute(sql);
  const rows = "INSERT INTO p VALUES (1, 2); INSERT INTO t VALUES (1, NULL, NULL, 1, 1)";
  await pg.exec(rows);
  for (const part of rows.split("; ")) await db.execute(part);
  try {
    for (const [insert, name] of [
      ["INSERT INTO t VALUES (2, 9, NULL, NULL, NULL)", "t_x_check1"],
      ["INSERT INTO t VALUES (2, NULL, NULL, 1, 1)", "t_a_b_key1"],
      ["INSERT INTO t VALUES (2, 1, NULL, NULL, NULL)", "t_x_fkey1"],
    ] as const) {
      await expect(pg.exec(insert)).rejects.toMatchObject({ constraint: name });
      await expect(db.execute(insert)).rejects.toMatchObject({ constraintName: name });
    }
  } finally {
    await db.close();
  }
});
