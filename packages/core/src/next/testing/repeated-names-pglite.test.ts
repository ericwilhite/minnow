/**
 * Statements whose tables, aliases, CTEs and columns share a few names at every level
 * (repeated-names.ts), against PostgreSQL: its rows, and what it refuses, are the authority.
 *
 * Law (PostgreSQL documentation, 4.1.1 "Identifiers and Key Words" and 7.8 "WITH Queries"; parse_relation.c):
 * `alias.column` is a column of the nearest query with that alias, and no query further out is
 * asked for it; a column written alone belongs to the nearest query that has one of its name, and
 * is ambiguous if that query has two; a CTE's query sees the queries around its WITH, not those
 * around the place that reads it. A name in lower case means the same with quotes and without.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, REPEATED_NAMES_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import {
  type PlaceGroup,
  REPEATED_NAME_PLACES,
  REPEATED_NAMES_SETUP,
  repeatedNameRows,
  repeatedNames,
  SPELLINGS,
  type Statement,
  writeRepeatedNames,
  writtenRows,
} from "./repeated-names.js";

const STATEMENTS = 60;
/** Every operator reserves its working memory first; nested subqueries have many. */
const MEMORY = 2 ** 34;

/** Documented forms this database refuses, and plans that nested subqueries make too large. */
const UNSUPPORTED = new Set(["0A000", "53200", "54001"]);
/** A name that is not there or not clear. With two faults an engine may name either. */
const NAMES = new Set(["42P01", "42703", "42702", "42803", "42P10"]);

type Outcome = { readonly rows: readonly string[] } | { readonly state: string };
type Run = (sql: string) => Promise<ReadonlyArray<readonly unknown[]>>;

/** The rows of all `statements`, or the first refusal. */
async function outcome(run: Run, statements: readonly string[]): Promise<Outcome> {
  const all: string[] = [];
  for (const sql of statements) {
    try {
      const rows = (await run(sql)).map((row) =>
        JSON.stringify(row.map((value) => (value === null ? null : Number(value)))),
      );
      // Only a statement with a limit has an order.
      all.push(...(sql.endsWith("LIMIT 3") ? rows : rows.sort()), ";");
    } catch (error) {
      const { code, sqlState } = error as { code?: string; sqlState?: string };
      const state = sqlState ?? code;
      if (state === undefined) throw error;
      return { state };
    }
  }
  return { rows: all };
}

const inEngine = (engine: "minnow" | "postgres", statements: readonly Statement[]): string[] =>
  statements.map((statement) => (typeof statement === "string" ? statement : statement[engine]));

const groups = Object.keys(REPEATED_NAME_PLACES) as PlaceGroup[];
it.each(
  seedsFor("next-repeated-names", [0x7e01, 0x7e02]).flatMap((seed) =>
    groups.map((group) => [group, seed] as const),
  ),
)(
  "reads repeated names as PostgreSQL does: %s (seed %i)",
  async (group, seed) => {
    const reached: readonly string[] = [
      ...REPEATED_NAMES_REACH,
      ...REPEATED_NAME_PLACES[group].map(
        (place) => `an entry between a CTE and its WITH with an alias it reads: ${place}`,
      ),
    ];
    const reach = createReach<string>("repeated names", reached);
    const pg = new PGlite();
    const owner = await publicOwner({ capBytes: MEMORY });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const postgres: Run = async (sql) =>
      (await pg.exec(sql, { rowMode: "array" })).at(-1)?.rows as unknown as unknown[][];
    const minnow: Run = async (sql) => [...(await db.execute(sql)).tuples()];
    let unsupported = 0;
    try {
      for (const run of [postgres, minnow]) for (const sql of REPEATED_NAMES_SETUP) await run(sql);
      const property = fc.asyncProperty(repeatedNames(group), async (drawn) => {
        reach.beginHistory();
        const outcomes: Outcome[] = [];
        for (const spelling of SPELLINGS) {
          const { statements, after, reached: states } = writeRepeatedNames(drawn, spelling);
          for (const run of [postgres, minnow])
            for (const sql of repeatedNameRows(spelling)) await run(sql);
          const texts = (engine: "minnow" | "postgres"): string[] => [
            ...inEngine(engine, statements),
            ...writtenRows(spelling),
          ];
          const expected = await outcome(postgres, texts("postgres"));
          const actual = await outcome(minnow, texts("minnow"));
          for (const sql of inEngine("postgres", after)) await postgres(sql);
          for (const sql of inEngine("minnow", after)) await minnow(sql);
          outcomes.push(actual);
          if ("state" in actual && UNSUPPORTED.has(actual.state)) {
            unsupported += 1;
            continue;
          }
          const sameFault =
            "state" in expected &&
            "state" in actual &&
            (!NAMES.has(expected.state) || NAMES.has(actual.state));
          if (sameFault) {
            if (NAMES.has(expected.state)) reach.reach("refused");
            continue;
          }
          expect(actual, inEngine("minnow", statements).join(";\n")).toEqual(expected);
          for (const state of states) if (reached.includes(state)) reach.reach(state);
        }
        const [, plain, quoted] = outcomes;
        // Two refusals can differ: a statement can have two faults, and a pass reports the first.
        if (quoted === undefined || plain === undefined || "rows" in quoted || "rows" in plain)
          expect(quoted).toEqual(plain);
      });
      await fc.assert(property, { seed, numRuns: STATEMENTS });
      expect(unsupported).toBeLessThanOrEqual((STATEMENTS * SPELLINGS.length) / 3);
      reach.assertReached();
    } finally {
      await db.close();
      await owner.close();
      await pg.close();
    }
  },
  240_000,
);
