/** One statement run each of the three ways the engine has, and by PostgreSQL. */
import type { PGlite } from "@electric-sql/pglite";
import { MinnowDatabase } from "../owner/database.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { triggerBatchTuning } from "../owner/trigger-batches.js";
import { MemoryBackend } from "../storage/memory-store.js";

export const WAYS = ["as it chooses", "row by row", "native commands"] as const;
export type Way = (typeof WAYS)[number];
/** Has the engine run the next statements this way. */
export const run = (way: Way): void => {
  triggerBatchTuning.enabled = way === "as it chooses";
  rowHooksTuning.enabled = way !== "native commands";
};
export type Rows = readonly unknown[][];
/** The same statement in both dialects. */
export type Text = string | readonly [minnow: string, postgres: string];

const stateOf = (work: Promise<unknown>): Promise<string> =>
  work.then(
    () => "ok",
    (error: unknown) => {
      const { sqlState, code } = error as Record<string, string | undefined>;
      return sqlState ?? code ?? String(error);
    },
  );
export const inMinnow = (text: Text): string => (typeof text === "string" ? text : text[0]);
export const inPostgres = (text: Text): string => (typeof text === "string" ? text : text[1]);

/**
 * Foreign keys without an ON UPDATE clause, whose children follow in Minnow: what PostgreSQL does with
 * ON UPDATE CASCADE. `text` gets the clause.
 */
export const withoutClause = (text: (clause: string) => string): Text => [
  text(""),
  text(" ON UPDATE CASCADE"),
];

export const trigger = (name: string, when: string, body: string): Text => {
  const head = `CREATE TRIGGER ${name} ${when} FOR EACH ROW`;
  return [
    `${head} BEGIN ${body}; END`,
    `CREATE FUNCTION ${name}() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN COALESCE(NEW, OLD); END $$; ${head} EXECUTE FUNCTION ${name}()`,
  ];
};

/** What PostgreSQL makes of the statement. */
export async function postgresRuns(
  pg: PGlite,
  setup: readonly Text[],
  sql: string,
  tables: readonly string[],
) {
  await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
  for (const text of setup) await pg.exec(inPostgres(text));
  const state = await stateOf(pg.exec(sql));
  const rows: Rows[] = [];
  for (const table of tables)
    rows.push((await pg.query<unknown[]>(read(table), [], { rowMode: "array" })).rows);
  return { state, rows };
}

/** What the engine makes of it one way; `before` holds the rows without it. */
export async function minnowRuns(
  way: Way,
  setup: readonly Text[],
  sql: string,
  tables: readonly string[],
) {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    for (const text of setup) await db.execute(inMinnow(text));
    const all = async (): Promise<Rows[]> => {
      const rows: Rows[] = [];
      for (const table of tables) rows.push((await db.query(read(table))).tuples());
      return rows;
    };
    const before = await all();
    run(way);
    const state = await stateOf(db.execute(sql));
    run("as it chooses");
    return { state, before, rows: await all() };
  } finally {
    await db.close();
  }
}

const read = (table: string): string =>
  `SELECT * FROM ${table} ORDER BY ${table === "log" ? "id, o, n" : "id"}`;
