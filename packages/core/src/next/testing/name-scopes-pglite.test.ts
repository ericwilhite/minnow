/**
 * Which column, table or output a name means: generated statements (name-scopes.ts) against
 * PostgreSQL. Its rows and column names are the authority.
 *
 * Law (PostgreSQL documentation, 4.1.1 "Identifiers and Key Words", 7.2.1.5 "LATERAL Subqueries"
 * and SELECT): a quoted name keeps its case and may hold any character, an unquoted one is folded
 * to lower case; a name is looked up in the nearest query first; a FROM entry sees the entries
 * beside it only if it is LATERAL, and then those to its left; a GROUP BY name is a column of the
 * input before it is an output, an ORDER BY name is an output first.
 *
 * A refusal is no wrong answer, but the reach would then be a claim about statements nobody ran:
 * so refusals are counted, by what they say, and have a limit.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import {
  createReach,
  NAME_SCOPES_LIVE_REACH,
  NAME_SCOPES_REACH,
  NAME_SCOPES_WIDE_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { NAME_PLACES, NAME_SCOPE_SETUP, NameStatements, WIDE_NAME_PLACES } from "./name-scopes.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type Row = Readonly<Record<string, unknown>>;
type Outcome = { readonly rows: readonly string[] } | { readonly state: string };
/** One database: runs a statement and gives its rows as objects, by column name. */
type Run = (sql: string, parameters?: readonly number[]) => Promise<readonly Row[]>;

const STATEMENTS = 200;
/** Every operator reserves its working memory first; nested subqueries have many. */
const MEMORY = 2 ** 32;

/** Unsupported: said so. */
const UNSUPPORTED = new Set(["0A000", "53200"]);
/** A name this database does not find, or finds twice, where PostgreSQL finds one. */
const NOT_FOUND = new Set(["42P01", "42703", "42702"]);

let pg: PGlite;
let postgres: Run;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  for (const sql of NAME_SCOPE_SETUP) await pg.exec(sql);
  postgres = async (sql, parameters = []) => (await pg.query<Row>(sql, [...parameters])).rows;
}, 60_000);
afterAll(() => pg.close());

/** Rows in any order: names and values of each, in the order of its columns. */
const texts = (rows: readonly Row[]): string[] =>
  rows
    .map((row) =>
      JSON.stringify(
        Object.entries(row).map(([name, value]) => [
          name,
          value === null ? null : String(value as number),
        ]),
      ),
    )
    .sort();

async function outcome(run: Run, sql: string, parameters: readonly number[]): Promise<Outcome> {
  try {
    return { rows: texts(await run(sql, parameters)) };
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    // A whole row is JSON here, which has no order or equality: sorting or grouping by one is not
    // supported.
    if ((error as Error).message.endsWith("operator for type json")) return { state: "0A000" };
    return { state };
  }
}

async function minnow() {
  const owner = await publicOwner({ capBytes: MEMORY });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const run: Run = async (sql, parameters = []) =>
    (await db.execute<Row>(sql, [...parameters])).rows();
  for (const sql of NAME_SCOPE_SETUP) await run(sql);
  return {
    db,
    run,
    close: async () => {
      await db.close();
      await owner.close();
    },
  };
}

async function readsTheSameNames(
  names: NameStatements,
  places: typeof NAME_PLACES | typeof WIDE_NAME_PLACES,
  reached: readonly string[],
): Promise<void> {
  const reach = createReach<string>("name scopes", reached);
  const refused = { unsupported: 0, notFound: 0 };
  const { run, close } = await minnow();
  try {
    for (let at = 0; at < STATEMENTS; at += 1) {
      const statement = names.next(places[at % places.length] ?? "query");
      const { written } = statement;
      reach.beginHistory();
      let same = true;
      try {
        // A definition may be refused too; what reads it then says nothing.
        for (const { sql, parameters } of [
          ...statement.before.map((text) => ({ sql: text, parameters: [] })),
          statement,
          ...(written === undefined ? [] : [{ sql: written, parameters: [] }]),
        ]) {
          const expected = await outcome(postgres, sql, parameters);
          const actual = await outcome(run, sql, parameters);
          // GROUP BY of an output that is an aggregate, and the like: not a valid statement.
          same = !("state" in expected) && !("state" in actual);
          if ("state" in expected) break;
          if ("state" in actual && UNSUPPORTED.has(actual.state)) refused.unsupported += 1;
          else if ("state" in actual && NOT_FOUND.has(actual.state)) refused.notFound += 1;
          else
            expect(actual, `${sql} ${JSON.stringify(parameters)} of ${statement.sql}`).toEqual(
              expected,
            );
          if (!same) break;
          // What a write without RETURNING did shows in the rows after it.
          if (sql === (written ?? statement.sql) && "rows" in expected && expected.rows.length > 0)
            for (const state of statement.reached) if (reached.includes(state)) reach.reach(state);
        }
      } finally {
        // Also after a failure: the tests share one PostgreSQL.
        for (const sql of statement.after)
          for (const undo of [postgres, run]) await outcome(undo, sql, []);
      }
    }
    // Statements with sources meet 12 to 22 of the documented 0A000 forms, seldom more.
    expect(refused.unsupported).toBeLessThanOrEqual(STATEMENTS / 6);
    expect(refused.notFound).toBeLessThanOrEqual(STATEMENTS / 25);
    reach.assertReached();
  } finally {
    await close();
  }
}

it.each(seedsFor("next-name-scopes", [0x6e01, 0x6e02, 0x6e03, 0x6e04]))(
  "reads the names PostgreSQL reads (seed %i)",
  (seed) => readsTheSameNames(new NameStatements(seed), NAME_PLACES, NAME_SCOPES_REACH),
  120_000,
);

it.each(seedsFor("next-name-scopes-wide", [0x6e11, 0x6e12, 0x6e13, 0x6e14]))(
  "reads them in longer FROM lists and in writes with sources (seed %i)",
  (seed) =>
    readsTheSameNames(new NameStatements(seed, true), WIDE_NAME_PLACES, NAME_SCOPES_WIDE_REACH),
  120_000,
);

it.each(seedsFor("next-name-scopes-live", [0x6f01, 0x6f02]))(
  "keeps live queries under such names current (seed %i)",
  async (seed) => {
    const reach = createReach<string>("live name scopes", NAME_SCOPES_LIVE_REACH);
    const { db, run, close } = await minnow();
    try {
      const names = new NameStatements(seed);
      const watched = [];
      while (watched.length < 12) {
        const { sql, parameters } = names.next("query");
        const expected = await outcome(postgres, sql, parameters);
        if ("state" in expected || "state" in (await outcome(run, sql, parameters))) continue;
        const store = db.liveQuery<Row>(sql, [...parameters]);
        watched.push({
          sql,
          parameters,
          store,
          stop: store.subscribe(() => undefined),
          rows: expected.rows,
        });
      }
      for (const write of [
        "UPDATE p SET a = 15, k = 2 WHERE id IN (1, 6)",
        "INSERT INTO e VALUES (8, 1, 5), (9, 4, 2)",
        "DELETE FROM q WHERE id = 2",
        'UPDATE "P" SET "ID" = 1, k = 4 WHERE "K" IS NULL OR id = 2',
        'INSERT INTO "x.y" VALUES (5, 1, 2, NULL)',
      ]) {
        reach.beginHistory();
        await postgres(write);
        await run(write);
        for (const query of watched) {
          const expected = texts(await postgres(query.sql, query.parameters));
          await vi.waitFor(
            () => {
              const { rows } = query.store.getSnapshot();
              expect(texts(rows), `${query.sql}\nafter ${write}`).toEqual(expected);
            },
            { timeout: 20_000, interval: 5 },
          );
          if (expected.join() !== query.rows.join())
            reach.reach(`changed by ${write.split(" ")[0] ?? ""}`);
          query.rows = expected;
        }
      }
      for (const { stop } of watched) stop();
      reach.assertReached();
    } finally {
      await close();
      for (const table of ["p", "e", "q", '"P"', '"x.y"']) await postgres(`DELETE FROM ${table}`);
      for (const sql of NAME_SCOPE_SETUP) if (sql.startsWith("INSERT")) await postgres(sql);
    }
  },
  120_000,
);
