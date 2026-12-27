/**
 * Law: a table or column may have any name PostgreSQL takes in quotes. The same Kysely builders run
 * through this package's dialect and through Kysely's own for PGlite, and give the same rows and
 * the same SQLSTATE.
 *
 * Rows name their columns by plain keys. Kysely itself reads a dot in a reference such as
 * `select("a.b")` as a qualifier, one in a table's name as a schema, and a space in an index's
 * column as a sort direction. So references to drawn columns use `sql.id`, and tables have no dot.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { Kysely, PGliteDialect, sql } from "kysely";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { createReach, KYSELY_NAMES_REACH } from "../../core/dist/testing/reach.js";
import { seedsFor } from "../../core/dist/testing/seeds.js";
import { MinnowDialect } from "./index.js";

type DB = Record<string, Record<string, unknown>>;
let pg: PGlite;
let postgres: Kysely<DB>;
beforeAll(async () => {
  pg = await PGlite.create();
  postgres = new Kysely<DB>({ dialect: new PGliteDialect({ pglite: pg }) });
}, 60_000);
afterAll(() => postgres.destroy());

const KINDS = {
  plain: (name: string) => name,
  dot: (name: string) => `${name}.x`,
  // Another column with the name of a table in front of it.
  qualified: (_: string, other: string, table: string) => `${table}.${other}`,
  space: (name: string, other: string) => `${name} ${other}`,
  quote: (name: string, other: string) => `${name}"${other}'`,
  "upper case": (name: string) => name.toUpperCase(),
};
const drawn = fc.record({
  kind: fc.constantFrom(...(Object.keys(KINDS) as Array<keyof typeof KINDS>)),
  other: fc.constantFrom("a", "b", "c", "id"),
});
const dotted = ["dot", "qualified"];
const row = fc.record({
  id: fc.integer({ min: 1, max: 3 }),
  first: fc.integer({ min: 0, max: 4 }),
  second: fc.option(fc.constantFrom("v", "a.b"), { nil: null }),
});

for (const seed of seedsFor("next-kysely-names", [0x9a21, 0x9a22]))
  it(`reads and writes any name (seed ${String(seed)})`, async () => {
    const reach = createReach<string>("Kysely names", KYSELY_NAMES_REACH, { minimum: 3 });
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          drawn.filter(({ kind }) => !dotted.includes(kind)),
          { minLength: 2, maxLength: 2 },
        ),
        fc.array(drawn, { minLength: 3, maxLength: 3 }),
        fc.array(row, { minLength: 2, maxLength: 5 }),
        async (relations, columns, rows) => {
          reach.beginHistory();
          const used = new Set<string>(["id"]);
          const name = (
            plain: string,
            draw: (typeof columns)[number] | undefined,
            table: string,
          ) => {
            let made = draw === undefined ? plain : KINDS[draw.kind](plain, draw.other, table);
            while (used.has(made)) made += "_";
            used.add(made);
            return made;
          };
          const t = name("t", relations[0], "s"),
            u = name("u", relations[1], "s"),
            a = name("a", columns[0], t),
            b = name("b", columns[1], u),
            c = name("c", columns[2], t);
          await pg.exec(
            "DROP SCHEMA public CASCADE; CREATE SCHEMA public; SET search_path TO public",
          );
          const driver = await MinnowDatabase.open({ backend: new MemoryBackend() });
          const minnow = new Kysely<DB>({ dialect: new MinnowDialect({ driver }) });
          try {
            const answer = async (run: () => Promise<unknown>): Promise<unknown> => {
              try {
                return await run();
              } catch (error) {
                const { code, sqlState } = error as { code?: string; sqlState?: string };
                if (sqlState === undefined && code === undefined) throw error;
                return sqlState ?? code;
              }
            };
            const same = async (what: string, run: (db: Kysely<DB>) => Promise<unknown>) => {
              const expected = await answer(() => run(postgres));
              const actual = await answer(() => run(minnow));
              expect({ what, answer: actual }).toEqual({ what, answer: expected });
              return actual;
            };
            await same("tables", async (db) => {
              await db.schema
                .createTable(t)
                .addColumn("id", "integer", (column) => column.primaryKey())
                .addColumn(a, "integer", (column) => column.check(sql`${sql.id(a)} > 0`))
                .addColumn(b, "text", (column) => column.defaultTo("none"))
                .addCheckConstraint("second", sql`${sql.id(b)} <> 'x' or ${sql.id(t, a)} > 1`)
                .execute();
              await db.schema
                .createTable(u)
                .addColumn("id", "integer", (column) => column.primaryKey())
                .addColumn(a, "integer")
                .addForeignKeyConstraint("of", [a], t, ["id"], (key) => key.onDelete("cascade"))
                .execute();
              await sql`create index by_a on ${sql.id(t)} (${sql.id(b)}, ${sql.id(a)})`.execute(db);
            });
            for (const { id, first, second } of rows) {
              const written = await same("insert", (db) =>
                db
                  .insertInto(t)
                  .values({ id, [a]: first, [b]: second })
                  .onConflict((conflict) =>
                    conflict.column("id").doUpdateSet({ [a]: first + 1, [b]: "again" }),
                  )
                  .returningAll()
                  .execute(),
              );
              if (written === "23514") reach.reach("a CHECK refuses a row");
              if (JSON.stringify(written).includes("again")) reach.reach("a conflict");
            }
            await same("child", (db) =>
              db
                .insertInto(u)
                .values({ id: 1, [a]: 1 })
                .execute()
                .then(() => []),
            );
            await same("update", (db) =>
              db
                .updateTable(t)
                .set({ [a]: sql`${sql.id(t, a)} + 1` })
                .where("id", "=", 1)
                .returning(sql`${sql.id(a)}`.as(c))
                .execute(),
            );
            const joined = await same("join", (db) =>
              db
                .selectFrom(t)
                .innerJoin(u, (join) => join.on(sql<boolean>`${sql.id(t, "id")} = ${sql.id(u, a)}`))
                .select([
                  sql`${sql.id(t, a)}`.as(a),
                  sql`${sql.id(b)}`.as(c),
                  sql`${sql.id(u, a)}`.as(b),
                ])
                .execute(),
            );
            if (Array.isArray(joined) && joined.length > 0) reach.reach("a join");
            await same("rename and drop", async (db) => {
              await db.schema.alterTable(u).renameColumn(a, c).execute();
              await db.schema.alterTable(u).addColumn(a, "integer").execute();
              const all = await db.selectFrom(u).selectAll().orderBy("id").execute();
              await db.schema.alterTable(u).dropColumn(a).execute();
              return all;
            });
            await same("delete", (db) =>
              db.deleteFrom(t).where("id", "=", 1).returningAll().execute(),
            );
            for (const table of [t, u])
              await same("rows", (db) => db.selectFrom(table).selectAll().orderBy("id").execute());
            const tables = await minnow.introspection.getTables();
            expect(
              tables
                .map((table) => [table.name, table.columns.map((column) => column.name)])
                .sort(),
            ).toEqual(
              [
                [t, ["id", a, b]],
                [u, ["id", c]],
              ].sort(),
            );
          } finally {
            await minnow.destroy();
            await driver.close();
          }
          for (const { kind } of relations) reach.reach(`relation: ${kind}`);
          for (const { kind } of columns) reach.reach(`column: ${kind}`);
        },
      ),
      { seed, numRuns: 60 },
    );
    reach.assertReached();
  }, 120_000);
