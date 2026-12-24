/**
 * UNIQUE columns of tables with no PRIMARY KEY against PostgreSQL, whose rows and SQLSTATEs are
 * the authority: a UNIQUE column takes any number of NULLs unless it is NOT NULL.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, KEYLESS_UNIQUE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(async () => {
  await pg.close();
});

async function state(run: () => Promise<unknown>): Promise<string | null> {
  try {
    await run();
    return null;
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    const found = sqlState ?? code;
    if (found === undefined) throw error;
    return found;
  }
}

const cell = fc.oneof(
  { weight: 3, arbitrary: fc.integer({ min: 0, max: 9 }).map(String) },
  { weight: 2, arbitrary: fc.constant("NULL") },
);
const step = fc.oneof(
  {
    weight: 6,
    arbitrary: fc.record({
      kind: fc.constant("insert" as const),
      // One row is the common case: a duplicate among several refuses them all.
      rows: fc.oneof(
        { weight: 3, arbitrary: fc.array(fc.tuple(cell, cell), { minLength: 1, maxLength: 1 }) },
        { weight: 1, arbitrary: fc.array(fc.tuple(cell, cell), { minLength: 2, maxLength: 4 }) },
      ),
      conflict: fc.constantFrom("", "", "nothing", "update"),
    }),
  },
  {
    weight: 3,
    arbitrary: fc.record({
      kind: fc.constant("update" as const),
      column: fc.constantFrom("u", "w"),
      value: cell,
      where: cell,
    }),
  },
  { weight: 1, arbitrary: fc.record({ kind: fc.constant("delete" as const), where: cell }) },
  { weight: 1, arbitrary: fc.record({ kind: fc.constant("settle" as const) }) },
);
/** The states one INSERT of several rows can raise here. */
const ROW_STATES = ["23502", "23505", "21000"];
const is = (column: string, value: string) =>
  value === "NULL" ? `${column} IS NULL` : `${column} = ${value}`;

it.each(seedsFor("next-keyless-unique", [0xe101, 0xe102]))(
  "takes the rows PostgreSQL takes (seed %i)",
  async (seed) => {
    const reach = createReach("keyless UNIQUE", KEYLESS_UNIQUE_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.boolean(),
        fc.constantFrom("column", "table"),
        fc.constantFrom("none", "w", "composite"),
        fc.array(step, { minLength: 10, maxLength: 20 }),
        async (notNull, form, second, steps) => {
          reach.beginHistory();
          const core = await new StorageCore(8).open();
          try {
            const inline = form === "column";
            const create = `CREATE TABLE ku (n INT, u INT${notNull ? " NOT NULL" : ""}${inline ? " UNIQUE" : ""}, w INT${second === "w" ? " UNIQUE" : ""}${inline ? "" : ", UNIQUE (u)"}${second === "composite" ? ", UNIQUE (w, u)" : ""})`;
            // Several rows can break several rules at once. Minnow checks each row's own rules
            // before UNIQUE (`modify-unique-timing`), PostgreSQL goes row by row: there both must
            // refuse, each with a state of its own.
            const both = async (sql: string, rows = 1) => {
              const expected = await state(() => pg.exec(sql));
              const actual = await state(() => core.execute(sql));
              if (rows > 1 && expected !== null && actual !== null)
                expect(ROW_STATES, `${create}; ${sql}`).toContain(actual);
              else expect(actual, `${create}; ${sql}`).toBe(expected);
              return expected;
            };
            await pg.exec("DROP TABLE IF EXISTS ku");
            await both(create);
            // Batch writes address rows by it (docs/sql/ddl.mdx); PostgreSQL has no such key.
            const key = core.harness.path.catalog.tableByName("ku")?.primaryKey ?? null;
            expect(key !== null, `${create}: row key`).toBe(notNull);
            reach.reach(notNull ? "NOT NULL" : "nullable");
            reach.reach(inline ? "column constraint" : "table constraint");
            if (second === "w") reach.reach("two UNIQUE columns");
            if (second === "composite") reach.reach("composite UNIQUE");
            let next = 0;
            for (const s of steps) {
              if (s.kind === "settle") {
                await core.harness.path.recycleLog();
                await core.harness.path.quiesce();
                reach.reach("flushed and compacted");
              } else if (s.kind === "insert") {
                const conflict =
                  s.conflict === ""
                    ? ""
                    : s.conflict === "nothing"
                      ? " ON CONFLICT DO NOTHING"
                      : " ON CONFLICT (u) DO UPDATE SET n = excluded.n + 1000";
                const rows = s.rows.map(([u, w]) => `(${String(++next)}, ${u}, ${w})`);
                const before = conflict === "" ? 0 : await count();
                const refused = await both(
                  `INSERT INTO ku VALUES ${rows.join(", ")}${conflict}`,
                  rows.length,
                );
                if (refused === "23505") reach.reach("duplicate refused");
                if (refused === "23502") reach.reach("NULL refused by NOT NULL");
                if (refused === null && conflict !== "" && (await count()) < before + rows.length)
                  reach.reach(s.conflict === "update" ? "conflict updated" : "conflict skipped");
              } else if (s.kind === "update") {
                // One row, so that a duplicate does not depend on the order of the rows.
                const at = await pg.query<{ n: number }>(
                  `SELECT n FROM ku WHERE ${is(s.column, s.where)} ORDER BY n LIMIT 1`,
                );
                const n = at.rows[0]?.n;
                const refused = await both(
                  `UPDATE ku SET ${s.column} = ${s.value} WHERE n = ${String(n ?? -1)}`,
                );
                if (n !== undefined && refused === null && s.column === "u") {
                  if (s.value === "NULL") reach.reach("set to NULL");
                  else if (s.where === "NULL") reach.reach("set from NULL");
                }
              } else {
                const deleted = `DELETE FROM ku WHERE ${is("u", s.where)}`;
                if (s.where === "NULL" && (await count("u IS NULL")) > 0)
                  reach.reach("NULL rows deleted");
                await both(deleted);
              }
              for (const where of ["true", "u IS NULL", "u = 3", "w = 3 AND u = 3"]) {
                const select = `SELECT n, u, w FROM ku WHERE ${where} ORDER BY n`;
                const rows = await core.execute(select);
                if (!("batches" in rows)) throw new Error("Expected rows");
                const expected = (await pg.query<Record<string, unknown>>(select)).rows;
                expect(oracleRows(rows), `${create}; ${select}`).toEqual(expected);
                if (where === "u IS NULL" && expected.length > 1)
                  reach.reach("several NULLs stored");
              }
            }
          } finally {
            await core.close();
          }
        },
      ),
      { seed, numRuns: 25 },
    );
    reach.assertReached();
  },
  heavyTestTimeout(120_000),
);

async function count(where = "true"): Promise<number> {
  const found = await pg.query<{ c: number }>(`SELECT count(*)::int AS c FROM ku WHERE ${where}`);
  return found.rows[0]?.c ?? 0;
}
