/**
 * What a quoted name may hold, wherever a statement or a stored definition reads one.
 *
 * Law (PostgreSQL documentation, 4.1.1 "Identifiers and Key Words" and 4.2.1 "Column References"):
 * a quoted name may hold any character and keeps its case, and only a dot outside quotes separates
 * a qualifier from a column. `"t.a"` is a column of that name, never the column a of t.
 *
 * Each history draws the names of two tables, an alias and their columns: plain ones, ones with a
 * dot, a space, a quote or upper case, and ones that spell another column with its qualifier. It
 * makes the tables, with CHECK constraints at both levels, a default, a generated column, a UNIQUE
 * and a foreign key, runs a few forms of statement beside them, sometimes closing the database and
 * opening it again from storage, and reads both tables. PGlite gives the rows or the SQLSTATE.
 *
 * The second campaign makes the tables with the schema DSL and writes through the batch methods and
 * `typedTable()`, where names are plain strings, beside the same definitions and writes as SQL in
 * PGlite.
 *
 * Left out: ALTER TABLE … ADD CONSTRAINT, ADD COLUMN … CHECK, partial and expression indexes, and
 * a view's column list, which are refused whatever the names are. Queries over odd names in general
 * are name-scopes-pglite.test.ts.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterEach, beforeEach, expect, it } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import {
  createReach,
  QUOTED_NAME_FORMS,
  QUOTED_NAMES_REACH,
  QUOTED_SCHEMA_NAMES_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { typedTable } from "../owner/typed-table.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;

const KINDS = ["plain", "dot", "qualified", "qualified", "space", "quote", "upper case"] as const;
type Kind = (typeof KINDS)[number];
/** The entries a name may seem to be qualified by: 0 to 2 are the tables and the alias. */
const ENTRIES = 6;
const drawn = fc.record({
  kind: fc.constantFrom(...KINDS),
  entry: fc.nat({ max: ENTRIES - 1 }),
  other: fc.constantFrom("a", "b", "c", "id"),
});

/** The names of a history as SQL. */
interface Names {
  /** Tables, and an alias. */
  readonly t: string;
  readonly u: string;
  readonly x: string;
  /** Columns: numbers a, b and g (generated), text c, and one no table has. */
  readonly a: string;
  readonly b: string;
  readonly c: string;
  readonly g: string;
  readonly none: string;
}

function spell(
  kind: Kind,
  plain: string,
  qualifiers: readonly string[],
  entry: number,
  other: string,
): string {
  switch (kind) {
    case "plain":
      return plain;
    case "dot":
      return [`${plain}.x`, `.${plain}`, `${plain}.`, `${plain}.x.y`][entry % 4] ?? plain;
    case "qualified":
      return `${qualifiers[entry % qualifiers.length] ?? ""}.${other}`;
    case "space":
      return `${plain} ${other}`;
    case "quote":
      return `${plain}"${other}.'`;
    case "upper case":
      return plain.toUpperCase();
  }
}

interface Draw {
  readonly kind: Kind;
  readonly entry: number;
  readonly other: string;
}
function named(relations: readonly Draw[], columns: readonly Draw[]): Names {
  const used = new Set<string>();
  // A name drawn twice is made another one, which stays of its kind.
  const unique = (name: string): string => {
    while (used.has(name)) name += "_";
    used.add(name);
    return name;
  };
  const [t = "", u = "", x = ""] = ["t", "u", "x"].map((plain, at) => {
    const draw = relations[at];
    return unique(
      draw === undefined ? plain : spell(draw.kind, plain, ["s"], draw.entry, draw.other),
    );
  });
  used.clear();
  used.add("id");
  const qualifiers = [t, u, x, "new", "old", "excluded"];
  const [a = "", b = "", c = "", g = "", none = ""] = ["a", "b", "c", "g", "n"].map((plain, at) => {
    const { kind, entry, other } = columns[at] ?? { kind: "plain", entry: 0, other: "a" };
    return quote(unique(spell(kind, plain, qualifiers, entry, other)));
  });
  return { t: quote(t), u: quote(u), x: quote(x), a, b, c, g, none };
}

/** One statement, or how each engine writes it. */
type Statement = string | { readonly minnow: string; readonly postgres: string };
const REOPEN = "reopen";

const setup = ({ t, u, a, b, c, g }: Names): Statement[] => [
  `CREATE TABLE ${t} (id INT PRIMARY KEY, ${a} INT CHECK (${a} > 0), ${b} INT DEFAULT 4, ${c} TEXT,
    ${g} INT GENERATED ALWAYS AS (${t}.${a} * 10 + ${b}) STORED, CHECK (${t}.${a} <> ${b}))`,
  `CREATE TABLE ${u} (id INT PRIMARY KEY, ${a} INT, ${b} INT REFERENCES ${t} (id) ON DELETE CASCADE,
    ${c} TEXT DEFAULT 'none', CONSTRAINT k CHECK (${a} < 50 OR ${u}.${b} IS NULL), UNIQUE (${a}, ${c}))`,
  `INSERT INTO ${t} (id, ${a}, ${b}, ${c}) VALUES (1, 5, 6, 'red'), (2, 6, 5, 'blue'), (3, 5, 7, 'red fox')`,
  `INSERT INTO ${t} (id, ${a}) VALUES (4, 9)`,
  `INSERT INTO ${u} (id, ${a}, ${b}) VALUES (1, 5, 1), (2, 6, 2), (3, 8, 2)`,
];
const read = ({ t, u }: Names): Statement[] => [
  `SELECT * FROM ${t} ORDER BY id`,
  `SELECT * FROM ${u} ORDER BY id`,
];

const FORMS: Record<(typeof QUOTED_NAME_FORMS)[number], (names: Names) => Statement[]> = {
  "rows a CHECK refuses": ({ t, u, a, b }) => [
    `INSERT INTO ${t} (id, ${a}, ${b}) VALUES (7, 0, 1)`,
    `INSERT INTO ${t} (id, ${a}, ${b}) VALUES (7, 3, 3)`,
    `UPDATE ${t} SET ${b} = ${a} WHERE id = 1`,
    `INSERT INTO ${u} (id, ${a}, ${b}) VALUES (7, 60, 1)`,
  ],
  "a CHECK that names no column of its table": ({ x, a, b, c, none }) => [
    `CREATE TABLE r (id INT PRIMARY KEY, ${a} INT, CHECK (${b} > 0))`,
    `CREATE TABLE r (id INT PRIMARY KEY, ${a} INT CHECK (${none} > 0))`,
    `CREATE TABLE r (id INT PRIMARY KEY, ${a} INT, CHECK (${x}.${a} > 0))`,
    `CREATE TABLE r (id INT PRIMARY KEY, ${a} INT, ${b} INT GENERATED ALWAYS AS (${none}) STORED)`,
    `CREATE TABLE r (id INT PRIMARY KEY, ${a} INT, UNIQUE (${a}, ${c}))`,
  ],
  "storage opened again": ({ t, a, b, g }) => [
    REOPEN,
    `INSERT INTO ${t} (id, ${a}, ${b}) VALUES (8, 0, 1)`,
    `INSERT INTO ${t} (id, ${a}) VALUES (8, 12) RETURNING ${b}, ${t}.${g}`,
  ],
  "a column renamed": ({ a, b, c, none }) => [
    `CREATE TABLE r (id INT PRIMARY KEY, ${a} INT CHECK (${a} > 0), ${b} INT, ${c} INT UNIQUE)`,
    `INSERT INTO r VALUES (1, 2, 3, 4)`,
    `ALTER TABLE r RENAME COLUMN ${b} TO ${none}`,
    `ALTER TABLE r RENAME COLUMN ${c} TO ${b}`,
    `ALTER TABLE r RENAME COLUMN ${c} TO ${a}`,
    `SELECT ${none}, r.${b}, ${a} FROM r`,
    REOPEN,
    `INSERT INTO r (id, ${b}, ${a}) VALUES (2, 4, 1)`,
    `INSERT INTO r (id, ${b}, ${a}) VALUES (2, 5, 0)`,
    `UPDATE r SET ${none} = r.${none} + ${b} RETURNING *`,
  ],
  "columns added and dropped": ({ a, b, c, none }) => [
    `CREATE TABLE r (id INT PRIMARY KEY, ${a} INT, ${b} INT, CHECK (r.${a} > 0))`,
    `INSERT INTO r VALUES (1, 2, 3)`,
    `ALTER TABLE r ADD COLUMN ${c} INT DEFAULT 6`,
    `ALTER TABLE r ADD COLUMN ${a} INT`,
    `ALTER TABLE r DROP COLUMN ${b}`,
    `ALTER TABLE r DROP COLUMN ${none}`,
    REOPEN,
    `SELECT *, ${c} + r.${a} AS s FROM r`,
    `ALTER TABLE r ALTER COLUMN ${c} SET DEFAULT 9`,
    `INSERT INTO r (id, ${a}) VALUES (2, 1) RETURNING ${c}`,
    `INSERT INTO r (id, ${a}) VALUES (3, 0)`,
  ],
  "an index": ({ t, a, b, c }) => [
    `CREATE INDEX i ON ${t} (${a})`,
    `CREATE UNIQUE INDEX j ON ${t} (${b}, ${c})`,
    `SELECT id FROM ${t} WHERE ${a} = 5 ORDER BY id`,
    `INSERT INTO ${t} (id, ${a}, ${b}, ${c}) VALUES (9, 1, 6, 'red')`,
    `INSERT INTO ${t} AS o (id, ${a}, ${b}, ${c}) VALUES (9, 1, 6, 'red')
      ON CONFLICT (${b}, ${c}) DO UPDATE SET ${a} = o.${a} + excluded.${a} RETURNING *`,
  ],
  "ON CONFLICT": ({ t, a, b, c }) => [
    `INSERT INTO ${t} (id, ${a}, ${b}) VALUES (1, 30, 40)
      ON CONFLICT (id) DO UPDATE SET ${a} = excluded.${a} + ${t}.${a} WHERE ${t}.${b} < excluded.${b}
      RETURNING ${a}, ${t}.${c}`,
    `INSERT INTO ${t} (id, ${a}, ${b}) VALUES (1, 30, 40) ON CONFLICT (id) DO UPDATE SET ${a} = ${b}`,
    `INSERT INTO ${t} (id, ${a}, ${b}) VALUES (1, 30, 40) ON CONFLICT (${a}) DO NOTHING`,
  ],
  "a foreign key": ({ t, u, a, b }) => [
    `INSERT INTO ${u} (id, ${a}, ${b}) VALUES (9, 1, 77)`,
    `DELETE FROM ${t} WHERE ${a} = 6 RETURNING ${t}.${b}`,
    `CREATE TABLE r (id INT PRIMARY KEY, ${b} INT, FOREIGN KEY (${b}) REFERENCES ${t} (${a}))`,
  ],
  "a trigger": ({ t, u, a, b, c }) => {
    const body = `INSERT INTO r (id, ${a}, ${b}) VALUES (NEW.id, NEW.${a} + OLD.${a}, NEW.${b});
      UPDATE ${u} SET ${c} = NEW.${c}, ${a} = ${u}.${a} + 1 WHERE ${b} = OLD.id;`;
    return [
      `CREATE TABLE r (id INT PRIMARY KEY, ${a} INT, ${b} INT CHECK (r.${b} < 90))`,
      {
        minnow: `CREATE TRIGGER g AFTER UPDATE ON ${t} FOR EACH ROW BEGIN ${body} END`,
        postgres: `CREATE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS
          $f$ #variable_conflict use_column
          BEGIN ${body} RETURN NULL; END $f$;
          CREATE TRIGGER g AFTER UPDATE ON ${t} FOR EACH ROW EXECUTE FUNCTION f()`,
      },
      `UPDATE ${t} SET ${b} = 99 WHERE id = 1`,
      REOPEN,
      `UPDATE ${t} SET ${a} = ${a} + 20, ${c} = 'new' WHERE id IN (1, 4)`,
      `SELECT * FROM r ORDER BY id`,
    ];
  },
  "a view": ({ t, x, a, b, c, g }) => [
    `CREATE VIEW v AS SELECT ${a}, ${t}.${b}, ${g} AS ${c} FROM ${t} WHERE ${a} > 5`,
    `SELECT ${a}, v.${b}, ${x}.${c} FROM v JOIN (SELECT ${c} FROM v) ${x} USING (${c}) ORDER BY 1, 2, 3`,
    `SELECT ${x}.${c} FROM v ${x} WHERE ${x}.${b} = 5 ORDER BY 1`,
    `DROP VIEW v`,
  ],
  "a join": ({ t, u, x, a, b, c, none }) => [
    `SELECT ${a}, ${t}.${b}, ${x}.${b} FROM ${t} JOIN ${u} ${x} USING (${a}) ORDER BY 1, 2, 3`,
    `SELECT ${t}.${a}, ${x}.${none} FROM ${t} LEFT JOIN ${u} AS ${x} (id, ${none}) ON ${none} = ${t}.${a} ORDER BY 1, 2, ${t}.id`,
    `SELECT ${b} FROM ${t} JOIN ${u} ON true`,
    `SELECT ${none} FROM ${t}`,
    `SELECT ${x}.${a} FROM ${t}`,
    `SELECT ${x}.${c}, (SELECT max(${a}) FROM ${u} WHERE ${b} = ${x}.id) FROM ${t} ${x} ORDER BY ${x}.id`,
  ],
  "UPDATE FROM and DELETE USING": ({ t, u, x, a, b, c }) => [
    `UPDATE ${t} SET ${c} = ${x}.${c}, ${b} = ${t}.${b} + ${x}.${a} FROM ${u} ${x} WHERE ${x}.${b} = ${t}.id AND ${t}.${a} = 5 AND ${x}.id <> 3 RETURNING ${t}.${b}`,
    `DELETE FROM ${u} USING ${t} ${x} WHERE ${u}.${b} = ${x}.id AND ${x}.${a} = 6 AND ${u}.id = 3 RETURNING ${u}.${a}`,
    `UPDATE ${t} SET (${a}, ${b}) = (${b}, ${a}) WHERE id = 2 RETURNING ${a} AS ${b}, ${b} AS ${a}`,
  ],
  "a value from no row": ({ u, a, b }) => [
    `INSERT INTO ${u} (id, ${a}) VALUES (30, ${b})`,
    `INSERT INTO ${u} (id, ${a}) VALUES (30, ${u}.${b})`,
  ],
  "DISTINCT over groups and windows": ({ t, u, x, a, b }) => [
    `SELECT DISTINCT ${t}.${a}, ${x}.${a}, count(*)::int FROM ${t} JOIN ${u} ${x} ON ${x}.${b} = ${t}.id GROUP BY ${t}.${a}, ${x}.${a} ORDER BY 1, 2`,
    `SELECT DISTINCT ${a}, max(${b}) FROM ${t} GROUP BY ${a} ORDER BY ${a}`,
    `SELECT DISTINCT ${a}, count(*) OVER (PARTITION BY ${t}.${a})::int AS ${b} FROM ${t} ORDER BY ${b}, ${a}`,
  ],
  "DISTINCT ON": ({ t, u, x, a, b, none }) => [
    `SELECT DISTINCT ON (${t}.${a}) ${t}.${a}, ${x}.${a} FROM ${t} JOIN ${u} ${x} ON ${x}.${b} = ${t}.id ORDER BY ${t}.${a}, ${x}.${a} DESC`,
    `SELECT DISTINCT ON (${a}) *, ${b} AS ${none} FROM ${t} ORDER BY ${a}, ${none} DESC, id`,
    `SELECT DISTINCT ON (${a}) ${a}, ${b} FROM ${t} ORDER BY ${t}.${a}, ${t}.${b} DESC`,
    `SELECT DISTINCT ON (${t}.${a} + 1) ${b} FROM ${t} ORDER BY ${a} + 1, ${b}`,
    `SELECT DISTINCT ON (${a}) id FROM ${t} ORDER BY ${b}, ${a}`,
  ],
  "a window ordered by a qualified name": ({ t, a, b, g }) => [
    `SELECT ${a}, ${b}, ${g}, row_number() OVER (ORDER BY ${g}, id)::int FROM ${t} ORDER BY ${t}.${b}, ${t}.${a}, id`,
    `SELECT ${g} AS ${b}, ${b} AS ${a}, rank() OVER (ORDER BY ${a})::int FROM ${t} ORDER BY ${t}.${b}, ${t}.${a}, id`,
  ],
  "an ordered-set aggregate": ({ t, a, b }) => [
    `SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY ${a}) AS p, mode() WITHIN GROUP (ORDER BY ${t}.${a}) AS m FROM ${t}`,
    `SELECT ${a}, percentile_cont(0.5) WITHIN GROUP (ORDER BY ${b} DESC)::int AS p FROM ${t} GROUP BY ${a} ORDER BY 1`,
  ],
  "a row as JSON": ({ t, x, a, b, c }) => [
    `SELECT id, (SELECT row_to_json(${x})::text FROM (SELECT ${t}.${a}, ${t}.${b} AS ${c}) ${x}) AS j FROM ${t} ORDER BY id`,
    `SELECT row_to_json(${x})::text AS j FROM (SELECT ${b}, ${c} FROM ${t}) ${x} ORDER BY ${x}.${b}, ${x}.${c}`,
  ],
  "full text": ({ t, x, a, b, c, none }) => {
    const match = (entry: string, from: string, column: string): Statement => ({
      minnow: `SELECT id FROM ${from} WHERE MATCH(${column}) AGAINST 'red' ORDER BY id`,
      postgres: `SELECT id FROM ${from} WHERE to_tsvector('simple', ${entry}${column}) @@ plainto_tsquery('simple', 'red') ORDER BY id`,
    });
    return [
      match(`${t}.`, t, c),
      match("", `${t} ${x}`, `${x}.${c}`),
      match("", t, none),
      `SELECT ${a}, ${b} FROM ${t} WHERE ${c} LIKE 'red%' ORDER BY ${b}, ${a}`,
    ];
  },
  "grouping sets": ({ t, a, b }) => [
    `SELECT ${a}, ${b}, GROUPING(${a})::int, count(*)::int FROM ${t} GROUP BY ROLLUP (${t}.${a}, ${b}) ORDER BY ${a}, ${b}, 3, 4`,
    `SELECT ${a} FROM ${t} GROUP BY ${t}.${a} HAVING ${a} > 5 ORDER BY ${a}`,
    `SELECT ${a} FROM ${t} GROUP BY ${b}`,
  ],
};
let pg: PGlite;
// One for each seed: every statement PGlite refuses keeps a little of its stack.
beforeEach(async () => {
  pg = await PGlite.create();
}, 60_000);
afterEach(() => pg.close());

const shown = (rows: ReadonlyArray<readonly unknown[]>) =>
  JSON.stringify(rows, (_, value: unknown) => (typeof value === "bigint" ? Number(value) : value));
async function outcome(run: () => Promise<ReadonlyArray<readonly unknown[]>>): Promise<string> {
  try {
    return shown(await run());
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    return state;
  }
}
const postgres = (sql: string) =>
  outcome(async () => {
    const results = await pg.exec(sql, { rowMode: "array" });
    return (results.at(-1)?.rows ?? []) as unknown[][];
  });

it.each(seedsFor("next-quoted-names", [0x9a01, 0x9a02]))(
  "reads quoted names as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<string>("quoted names", QUOTED_NAMES_REACH, { minimum: 3 });
    await fc.assert(
      fc.asyncProperty(
        fc.array(drawn, { minLength: 3, maxLength: 3 }),
        fc.array(drawn, { minLength: 5, maxLength: 5 }),
        fc.uniqueArray(fc.constantFrom(...QUOTED_NAME_FORMS), { minLength: 2, maxLength: 4 }),
        async (relations, columns, forms) => {
          reach.beginHistory();
          const names = named(relations, columns);
          const backend = new MemoryBackend();
          await pg.exec(
            "DROP SCHEMA public CASCADE; CREATE SCHEMA public; SET search_path TO public",
          );
          let db = await MinnowDatabase.open({ backend });
          try {
            const compare = async (statement: Statement): Promise<void> => {
              if (statement === REOPEN) {
                await db.close();
                db = await MinnowDatabase.open({ backend });
                return;
              }
              const sql =
                typeof statement === "string"
                  ? { minnow: statement, postgres: statement }
                  : statement;
              const expected = await postgres(sql.postgres);
              const actual = await outcome(async () => (await db.execute(sql.minnow)).tuples());
              expect({ sql: sql.minnow, answer: actual }).toEqual({
                sql: sql.minnow,
                answer: expected,
              });
            };
            for (const statement of setup(names)) await compare(statement);
            for (const form of forms) {
              for (const statement of FORMS[form](names)) await compare(statement);
              await pg.exec("DROP TABLE IF EXISTS r CASCADE; DROP FUNCTION IF EXISTS f CASCADE");
              await db.execute("DROP TRIGGER IF EXISTS g");
              await db.execute("DROP TABLE IF EXISTS r");
              reach.reach(form);
            }
            for (const statement of read(names)) await compare(statement);
          } finally {
            await db.close();
          }
          for (const { kind } of relations) reach.reach(`relation: ${kind}`);
          for (const { kind } of columns) reach.reach(`column: ${kind}`);
        },
      ),
      { seed, numRuns: 150 },
    );
    reach.assertReached();
  },
  heavyTestTimeout(120_000),
);

it.each(seedsFor("next-quoted-schema-names", [0x9a11, 0x9a12]))(
  "takes any name in a schema and its rows (seed %i)",
  async (seed) => {
    const reach = createReach<string>("quoted schema names", QUOTED_SCHEMA_NAMES_REACH, {
      minimum: 3,
    });
    await fc.assert(
      fc.asyncProperty(
        fc.array(drawn, { minLength: 3, maxLength: 3 }),
        fc.array(drawn, { minLength: 5, maxLength: 5 }),
        fc.array(fc.tuple(fc.integer({ min: 0, max: 5 }), fc.option(fc.constantFrom("v", "a.b"))), {
          minLength: 2,
          maxLength: 6,
        }),
        fc.boolean(),
        async (relations, columns, values, reopen) => {
          reach.beginHistory();
          const names = named(relations, columns);
          const plain = (name: string) => name.slice(1, -1).replaceAll('""', '"');
          const [t, u, a, b, c, g] = [names.t, names.u, names.a, names.b, names.c, names.g].map(
            plain,
          ) as [string, string, string, string, string, string];
          const tables = (added: boolean) => {
            const parent = table(
              t,
              {
                id: column.integer(),
                [a]: column.integer(),
                [b]: column.string().nullable(),
                [g]: column.integer().generatedSql(`${names.t}.${names.a} * 2`),
                ...(added ? { [c]: column.integer().nullable() } : {}),
              },
              {
                primaryKey: ["id"],
                checks: [{ name: "positive", sql: `${names.a} > 0` }],
                indexes: [{ name: "by_a", columns: [a, b] }],
              },
            );
            const child = table(
              u,
              { id: column.integer(), [b]: column.integer() },
              {
                primaryKey: ["id"],
                foreignKeys: [
                  {
                    name: "of_parent",
                    columns: [b],
                    references: { table: t, columns: ["id"] },
                    onDelete: "cascade",
                  },
                ],
              },
            );
            return { parent, child, both: schema([parent, child]) };
          };
          await pg.exec(`DROP SCHEMA public CASCADE; CREATE SCHEMA public; SET search_path TO public;
            CREATE TABLE ${names.t} (id INT PRIMARY KEY, ${names.a} INT NOT NULL, ${names.b} TEXT,
              ${names.g} INT GENERATED ALWAYS AS (${names.a} * 2) STORED, CHECK (${names.a} > 0));
            CREATE TABLE ${names.u} (id INT PRIMARY KEY,
              ${names.b} INT NOT NULL REFERENCES ${names.t} (id) ON DELETE CASCADE)`);
          const backend = new MemoryBackend();
          let db = await MinnowDatabase.open({ backend });
          try {
            const { parent, both } = tables(false);
            await db.migrate(both);
            const same = async (what: string, run: () => Promise<unknown>, sql: string) => {
              const actual = await outcome(async () => {
                await run();
                return [];
              });
              expect({ what, answer: actual }).toEqual({ what, answer: await postgres(sql) });
              if (actual === "23514") reach.reach("a CHECK refuses a row");
              for (const name of [names.t, names.u]) {
                const rows = `SELECT * FROM ${name} ORDER BY id`;
                expect(await outcome(async () => (await db.query(rows)).tuples())).toBe(
                  await postgres(rows),
                );
              }
            };
            const text = (value: string | null) => (value === null ? "NULL" : `'${value}'`);
            for (const [id, [number, word]] of values.entries())
              await same(
                "insert",
                () => db.insert(t, [{ id, [a]: number, [b]: word }]),
                `INSERT INTO ${names.t} (id, ${names.a}, ${names.b}) VALUES (${String(id)}, ${String(number)}, ${text(word)})`,
              );
            await same(
              "child",
              () => db.insert(u, [{ id: 1, [b]: 1 }]),
              `INSERT INTO ${names.u} (id, ${names.b}) VALUES (1, 1)`,
            );
            await same(
              "upsert",
              () => db.upsert(t, [{ id: 1, [a]: 4, [b]: "up" }]),
              `INSERT INTO ${names.t} (id, ${names.a}, ${names.b}) VALUES (1, 4, 'up')
                ON CONFLICT (id) DO UPDATE SET ${names.a} = excluded.${names.a}, ${names.b} = excluded.${names.b}`,
            );
            if (reopen) {
              await db.close();
              db = await MinnowDatabase.open({ backend });
              await db.migrate(tables(true).both);
              await pg.exec(`ALTER TABLE ${names.t} ADD COLUMN ${names.c} INT`);
              reach.reach("a column added to a stored table");
            }
            const typed = typedTable(db, reopen ? tables(true).parent : parent);
            await same(
              "typed update",
              () => typed.update({ keys: [1], changes: { [a]: [9], [b]: [null] } as object }),
              `UPDATE ${names.t} SET ${names.a} = 9, ${names.b} = NULL WHERE id = 1`,
            );
            const found = await typed.all({ where: { [a]: 9 }, orderBy: [[b, "desc"], "id"] });
            expect(
              found.map((row) => {
                const value = row as Record<string, unknown>;
                return [value.id, value[a], value[b], value[g]];
              }),
            ).toEqual([[1, 9, null, 18]]);
            reach.reach("read by a typed table");
            await same(
              "typed delete",
              () => typed.delete({ keys: [1] }),
              `DELETE FROM ${names.t} WHERE id = 1`,
            );
          } finally {
            await db.close();
          }
          for (const { kind } of relations.slice(0, 2)) reach.reach(`relation: ${kind}`);
          for (const { kind } of columns.slice(0, 4)) reach.reach(`column: ${kind}`);
        },
      ),
      { seed, numRuns: 60 },
    );
    reach.assertReached();
  },
  heavyTestTimeout(120_000),
);
