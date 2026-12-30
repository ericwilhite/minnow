/**
 * A subquery may be any query (query.ts `#subquery`, engine/correlated-sources.ts): generated
 * statements against PostgreSQL. Its rows, column names, types and SQLSTATEs are the authority.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import {
  createReach,
  SUBQUERY_FORMS_LIVE_REACH,
  SUBQUERY_FORMS_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";
import {
  ONLY_IN_T,
  SUBQUERY_PLACES,
  SubqueryStatements,
  TABLE_COLUMNS,
  type Statement,
} from "./subquery-forms.js";

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(() => pg.close());

interface Outcome {
  readonly state?: string;
  readonly columns?: readonly string[];
  readonly rows?: readonly string[];
}

const PG_TYPES: Readonly<Record<number, string>> = {
  16: "bool",
  20: "int64",
  23: "int32",
  25: "text",
  701: "float64",
  1700: "decimal",
  1007: "array",
  1009: "array",
};
/**
 * PostgreSQL's name for a column. A result here names an unnamed one `expression` and an unnamed
 * cast `cast` (its only one is `$1::int`), at the top level too, and numbers a name it has twice.
 */
const columnName = (name: string): string =>
  ({ expression: "?column?", cast: "int4" })[name] ?? name.replace(/\0.*$/u, "");
/** Every operator reserves its working memory first; nested set operations have many. */
const MEMORY = 2 ** 32;

const textOf = (value: unknown): string => String(value);

const cell = (value: unknown, type: string): unknown =>
  value === null || value === undefined
    ? null
    : Array.isArray(value)
      ? value.map((item) => cell(item, "item"))
      : // `2` and `2.00` are one NUMERIC; which of two equal ones a set operation keeps is open.
        type === "decimal"
        ? String(Number(value))
        : textOf(value);

function outcome(
  columns: ReadonlyArray<{ readonly name: string; readonly type: string }>,
  rows: ReadonlyArray<readonly unknown[]>,
  ordered: boolean,
): Outcome {
  const texts = rows.map((row) =>
    JSON.stringify(row.map((value, at) => cell(value, columns[at]?.type ?? ""))),
  );
  return {
    columns: columns.map(({ name, type }) => `${name}: ${type}`),
    rows: ordered ? texts : texts.sort(),
  };
}

async function attempt(run: () => Promise<Outcome>): Promise<Outcome> {
  try {
    return await run();
  } catch (error) {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    const state = sqlState ?? code;
    if (state === undefined) throw error;
    return { state };
  }
}

const inMinnow = (
  core: StorageCore,
  sql: string,
  parameters: readonly number[] = [],
  ordered = false,
) =>
  attempt(async () => {
    const result = await core.execute(sql, parameters);
    const rows = "batches" in result ? result : result.returning;
    if (!rows) return { columns: [], rows: [] };
    return outcome(
      rows.columns.map(({ name, type }) => ({ name: columnName(name), type: type.kind })),
      oracleRows(rows).map((row) => Object.values(row)),
      ordered,
    );
  });

const inPostgres = (sql: string, parameters: readonly number[] = [], ordered = false) =>
  attempt(async () => {
    const result = await pg.query<unknown[]>(sql, [...parameters], { rowMode: "array" });
    return outcome(
      result.fields.map(({ name, dataTypeID }) => ({
        name,
        type: PG_TYPES[dataTypeID] ?? String(dataTypeID),
      })),
      result.rows,
      ordered,
    );
  });

/** Runs one statement on both databases. */
type Both = (sql: string) => Promise<void>;
const bothOf =
  (run: (sql: string) => Promise<unknown>): Both =>
  async (sql) => {
    await pg.exec(sql);
    await run(sql);
  };

const TABLES = { t: 9, u: 12, w: 6 } as const;

/** Makes and fills the tables, and returns what fills the written ones again. */
async function load(
  statements: SubqueryStatements,
  both: Both,
): Promise<Record<"t" | "z", string[]>> {
  await pg.exec("DROP TABLE IF EXISTS t, u, w, y, z");
  const fill: string[] = [];
  for (const [table, count] of Object.entries(TABLES)) {
    const only = table === "t" ? `, ${ONLY_IN_T} INT` : "";
    await both(`CREATE TABLE ${table} (${TABLE_COLUMNS}${only})`);
    const inserts = [`INSERT INTO ${table} VALUES ${statements.rows(count)}`];
    if (table === "t") inserts.push(`UPDATE t SET ${ONLY_IN_T} = id * 7 % 5`);
    for (const sql of inserts) await both(sql);
    if (table === "t") fill.push(...inserts);
  }
  await both("CREATE TABLE y (a INT, s TEXT)");
  await both("INSERT INTO y VALUES (1, 'x'), (2, NULL), (NULL, 'y'), (2, 'z')");
  await both("CREATE TABLE z (a INT, s TEXT)");
  return { t: ["DELETE FROM t", ...fill], z: ["DELETE FROM z"] };
}

async function check(
  { sql: text, parameters, ordered, writes, view }: Statement,
  core: StorageCore,
  both: Both,
): Promise<Outcome> {
  if (view !== null) await both(`CREATE VIEW v AS ${view}`);
  const sql = view === null ? text : "SELECT * FROM v";
  const expected = await inPostgres(sql, parameters, ordered);
  expect(await inMinnow(core, sql, parameters, ordered), text).toEqual(expected);
  if (view !== null) await both("DROP VIEW v");
  if (writes !== null) {
    const all = `SELECT * FROM ${writes}`;
    expect(await inMinnow(core, all), text).toEqual(await inPostgres(all));
  }
  return expected;
}

it.each(seedsFor("next-subquery-forms", [0x5b01, 0x5b02, 0x5b03, 0x5b04]))(
  "matches PostgreSQL for a subquery of any form in any place (seed %i)",
  async (seed) => {
    const reach = createReach<string>("subquery forms", SUBQUERY_FORMS_REACH);
    const core = await new StorageCore().open();
    Object.defineProperty(core.harness, "governor", { value: new Governor(MEMORY) });
    const both = bothOf((sql) => core.execute(sql));
    try {
      const statements = new SubqueryStatements(seed);
      // Their own stream, so that the statements of the committed seeds stay what they were.
      const levels = new SubqueryStatements(seed);
      const restore = await load(statements, both);
      for (let at = 0; at < 320; at += 1) {
        const statement =
          at < 260
            ? statements.next(SUBQUERY_PLACES[at % SUBQUERY_PLACES.length] ?? "where")
            : levels.next("two levels");
        reach.beginHistory();
        const { rows, state } = await check(statement, core, both);
        if (statement.writes !== null) for (const sql of restore[statement.writes]) await both(sql);
        if (state === "21000") reach.reach("more than one row");
        if (!rows?.length) continue;
        for (const reached of statement.reached) reach.reach(reached);
      }
      reach.assertReached();
    } finally {
      await core.close();
    }
  },
  120_000,
);

/** Places whose statements never fail for the rows they read. */
const WATCHED = ["where", "having", "join on", "lateral", "left join lateral"] as const;

it.each(seedsFor("next-subquery-forms-live", [0x5c01, 0x5c02]))(
  "keeps live queries with such subqueries current as any table in them changes (seed %i)",
  async (seed) => {
    const reach = createReach<string>("live subquery forms", SUBQUERY_FORMS_LIVE_REACH);
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: MEMORY,
    });
    try {
      const statements = new SubqueryStatements(seed);
      const both = bothOf((sql) => db.execute(sql));
      await load(statements, both);
      /** The next statement that can be watched: both databases refuse one with an ambiguous name. */
      const watchable = async (place: (typeof WATCHED)[number]): Promise<Statement> => {
        for (;;) {
          const statement = statements.next(place);
          const { sql, parameters } = statement;
          const { state } = await inPostgres(sql, parameters);
          if (state === undefined) return statement;
          expect(state, sql).toBe("42702");
          await expect(db.query(sql, [...parameters]), sql).rejects.toMatchObject({
            sqlState: state,
          });
        }
      };
      const chosen: Statement[] = [];
      for (let at = 0; at < 15; at += 1)
        chosen.push(await watchable(WATCHED[at % WATCHED.length] ?? "where"));
      const watched = chosen.map(({ sql, parameters }) => {
        const store = db.liveQuery<Record<string, unknown>>(sql, [...parameters]);
        return { sql, parameters, store, stop: store.subscribe(() => undefined), rows: "" };
      });
      const texts = (rows: ReadonlyArray<Readonly<Record<string, unknown>>>) =>
        rows
          .map((row) =>
            JSON.stringify(
              Object.entries(row).map(([name, value]) =>
                name === "c0" && value !== null && !Number.isNaN(Number(value))
                  ? Number(value)
                  : value,
              ),
            ),
          )
          .sort();
      const settled = async (after: string): Promise<void> => {
        for (const query of watched) {
          const { rows } = await pg.query<Record<string, unknown>>(query.sql, [
            ...query.parameters,
          ]);
          const expected = texts(rows);
          await vi.waitFor(
            () => {
              const { rows: shown } = query.store.getSnapshot();
              expect(texts(shown), `${query.sql}\nafter ${after}`).toEqual(expected);
            },
            { timeout: 20_000, interval: 5 },
          );
          const now = JSON.stringify(expected);
          if (query.rows !== "" && query.rows !== now)
            reach.reach(`changed by ${after.split(" ")[0] ?? ""}`);
          query.rows = now;
        }
      };
      reach.beginHistory();
      await settled("opening");
      for (let at = 0; at < 18; at += 1) {
        const write = statements.write();
        reach.beginHistory();
        await both(write);
        await settled(write);
      }
      for (const { stop } of watched) stop();
      reach.assertReached();
    } finally {
      await db.close();
    }
  },
  120_000,
);
