/**
 * Pinned statements about which column, table or output a name means (name-pins.ts), against
 * PostgreSQL: its column names, rows and SQLSTATEs are the authority. name-scopes-pglite.test.ts
 * draws such statements; these are the small ones, a group for each rule.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { NAME_PINS, PIN_ROWS, PIN_TABLES } from "./name-pins.js";
import { StorageCore } from "./storage-core.js";

interface Outcome {
  readonly state?: string;
  readonly columns?: readonly string[];
  readonly rows?: readonly string[];
}

let pg: PGlite;
let core: StorageCore;
const both = async (sql: string): Promise<void> => {
  await pg.exec(sql);
  await core.execute(sql);
};
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  core = await new StorageCore().open();
  // Every operator reserves its working memory first.
  Object.defineProperty(core.harness, "governor", { value: new Governor(2 ** 32) });
  for (const sql of [...PIN_TABLES, ...PIN_ROWS]) await both(sql);
}, 60_000);
afterAll(async () => {
  await core.close();
  await pg.close();
});

/** PostgreSQL's name for a column that has none; here it is `expression`. */
const columnName = (name: string): string =>
  name === "expression" ? "?column?" : name.replace(/\0.*$/u, "");
const outcome = (columns: readonly string[], rows: ReadonlyArray<readonly unknown[]>): Outcome => ({
  columns,
  rows: rows
    .map((row) =>
      JSON.stringify(row.map((value) => (value === null ? null : String(value as number)))),
    )
    .sort(),
});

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

const inPostgres = (sql: string, parameters: readonly number[]) =>
  attempt(async () => {
    const { fields, rows } = await pg.query<unknown[]>(sql, [...parameters], { rowMode: "array" });
    return outcome(
      fields.map(({ name }) => name),
      rows,
    );
  });

const inMinnow = (sql: string, parameters: readonly number[]) =>
  attempt(async () => {
    const result = await core.execute(sql, parameters);
    const rows = "batches" in result ? result : result.returning;
    if (!rows) return outcome([], []);
    // By position: two columns may have one name.
    const columns = rows.columns.map((column, at) => ({ ...column, name: `c${String(at)}` }));
    return outcome(
      rows.columns.map(({ name }) => columnName(name)),
      oracleRows({ ...rows, columns }).map((row) => Object.values(row)),
    );
  });

it.each(Object.entries(NAME_PINS))(
  "%s",
  async (_, pins) => {
    const wrong: Array<{ sql: string; expected: Outcome; actual: Outcome }> = [];
    for (const pin of pins) {
      const [sql, parameters] = typeof pin === "string" ? [pin, []] : pin;
      const expected = await inPostgres(sql, parameters);
      const actual = await inMinnow(sql, parameters);
      if (JSON.stringify(actual) !== JSON.stringify(expected))
        wrong.push({ sql, expected, actual });
      if (/^(?:INSERT|UPDATE|DELETE|MERGE)/u.test(sql))
        for (const undo of ["DELETE FROM p", "DELETE FROM e", "DELETE FROM q", ...PIN_ROWS])
          await both(undo);
    }
    expect(wrong).toEqual([]);
  },
  60_000,
);
