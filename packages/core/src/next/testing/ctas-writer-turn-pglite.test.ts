/**
 * A CREATE TABLE AS that waits for the writer turn resolves whole after the holder (owner/compose.ts
 * `#ddl`): its columns and its rows come from one plan, against the catalog the holder left.
 *
 * Law: the writer-turn rule (#69 r9): a waiting write runs, by name, after the holder; PostgreSQL 18
 * CREATE TABLE AS takes the query's column names, types and rows from one analysis of the query.
 * So the copy equals PostgreSQL running the holder's transaction and then the CTAS, serially: the
 * same outcome (or SQLSTATE), column names and types, and rows. #87 review (Astra): a queued copy
 * persisted `(a, b) = (10, 20)` after the holder swapped the two column names; PostgreSQL's serial
 * outcomes are `(a, b) = (1, 2)` and `(b, a) = (10, 20)`.
 *
 * Generated: the source rows × the holder's transaction (column names swapped, a column added with
 * a default, a column dropped, values updated, a row inserted; then COMMIT or ROLLBACK) × the
 * copy's select list (`*`, the two named columns, an expression over one).
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, CTAS_WRITER_TURN_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { ProtocolClient } from "../owner/client.js";
import { setup, until } from "./live-runtime.test-support.js";

vi.setConfig({ testTimeout: 600_000 });

const ACTIONS = {
  swap: [
    "ALTER TABLE src RENAME COLUMN a TO temp_col",
    "ALTER TABLE src RENAME COLUMN b TO a",
    "ALTER TABLE src RENAME COLUMN temp_col TO b",
  ],
  add: ["ALTER TABLE src ADD COLUMN z INT DEFAULT 7"],
  drop: ["ALTER TABLE src DROP COLUMN b"],
  update: ["UPDATE src SET a = a * 10"],
  insert: ["INSERT INTO src (a) VALUES (99)"],
} as const;
type Action = keyof typeof ACTIONS;

const caseArb = fc.record({
  rows: fc.array(fc.tuple(fc.integer({ min: -5, max: 5 }), fc.integer({ min: -5, max: 5 })), {
    minLength: 1,
    maxLength: 3,
  }),
  actions: fc.array(fc.constantFrom(...(Object.keys(ACTIONS) as Action[])), {
    minLength: 1,
    maxLength: 3,
  }),
  end: fc.constantFrom("COMMIT" as const, "ROLLBACK" as const),
  select: fc.constantFrom("*", "a, b", "a + 1 AS x"),
});
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

/** The holder's statements, in order: an action that no longer applies (b dropped) is skipped. */
function holderScript(c: Case): string[] {
  const out: string[] = [];
  let dropped = false;
  let added = false;
  for (const action of c.actions) {
    if (action === "drop") {
      if (dropped) continue;
      dropped = true;
    }
    if (action === "swap" && dropped) continue;
    if (action === "add") {
      if (added) continue;
      added = true;
    }
    out.push(...ACTIONS[action]);
  }
  return out;
}

type Image =
  | { readonly ok: true; readonly columns: string[]; readonly rows: string }
  | { readonly ok: false; readonly code: string };

const sortedRows = (rows: ReadonlyArray<readonly unknown[]>) =>
  JSON.stringify(rows.map((row) => JSON.stringify(row.map((value) => String(value)))).sort());

const COPY = (c: Case) => `CREATE TABLE copied AS SELECT ${c.select} FROM src`;
const INITIAL = (c: Case) => [
  "CREATE TABLE src (a INT, b INT)",
  ...(c.rows.length === 0
    ? []
    : [
        `INSERT INTO src VALUES ${c.rows.map(([a, b]) => `(${String(a)}, ${String(b)})`).join(", ")}`,
      ]),
];

/** PostgreSQL, serially: the holder's transaction, then the copy. */
async function postgres(pg: PGlite, c: Case): Promise<Image> {
  await pg.exec("DROP TABLE IF EXISTS copied, src");
  for (const sql of INITIAL(c)) await pg.exec(sql);
  await pg.exec("BEGIN");
  for (const sql of holderScript(c)) await pg.exec(sql);
  await pg.exec(c.end);
  try {
    await pg.exec(COPY(c));
  } catch (error) {
    return { ok: false, code: (error as { code?: string }).code ?? String(error) };
  }
  const attributes = await pg.query<{ name: string; type: string }>(
    "SELECT attname AS name, format_type(atttypid, atttypmod) AS type FROM pg_attribute WHERE attrelid = 'copied'::regclass AND attnum > 0 AND NOT attisdropped ORDER BY attnum",
  );
  const rows = await pg.query<Record<string, unknown>>("SELECT * FROM copied");
  return {
    ok: true,
    columns: attributes.rows.map((a) => `${a.name}:${a.type}`),
    rows: sortedRows(rows.rows.map((row) => Object.values(row))),
  };
}

for (const seed of seedsFor("next-ctas-writer-turn", [0xc7b1, 0xc7b2]))
  it(`a queued CREATE TABLE AS equals the serial outcome after the holder (seed ${String(seed)})`, async () => {
    const reach = createReach("CTAS behind a writer", CTAS_WRITER_TURN_REACH);
    const pg = new PGlite();
    try {
      await fc.assert(
        fc.asyncProperty(caseArb, async (c) => {
          reach.beginHistory();
          const expected = await postgres(pg, c);
          const db = await setup();
          const other = new ProtocolClient();
          const ports = new MessageChannel();
          db.server.accept(ports.port1);
          await other.connect(ports.port2);
          const holder = (sql: string) => db.client.query(sql);
          let waiting = false;
          const begin = db.h.path.begin.bind(db.h.path);
          const spy = vi.spyOn(db.h.path, "begin").mockImplementation((...args) => {
            waiting = true;
            return begin(...args);
          });
          try {
            for (const sql of INITIAL(c)) await holder(sql);
            await holder("BEGIN");
            for (const sql of holderScript(c)) await holder(sql);
            waiting = false;
            // The copy is planned now, against the committed catalog, then waits for the turn.
            const copy = other.query(COPY(c)).then(
              (result) => ({ ok: true as const, result }),
              (error: unknown) => ({
                ok: false as const,
                code: (error as { sqlState?: string }).sqlState ?? String(error),
              }),
            );
            await until(() => waiting);
            reach.reach("copy waited for the turn");
            await holder(c.end);
            const answered = await copy;
            let actual: Image;
            if (!answered.ok) actual = { ok: false, code: answered.code };
            else {
              const r = await holder("SELECT * FROM copied");
              actual = {
                ok: true,
                columns: r.columns.map((column) => `${column.name}:${column.sqlType}`),
                rows: sortedRows(r.rows()),
              };
            }
            expect(actual, `serial outcome of ${JSON.stringify(holderScript(c))} ${c.end}`).toEqual(
              expected,
            );
            reach.reach(
              c.end === "COMMIT" ? "after a committed change" : "after a rolled-back change",
            );
            if (c.end === "COMMIT" && c.actions.includes("swap")) reach.reach("names swapped");
            if (!expected.ok) reach.reach("refused as PostgreSQL refuses");
            if (actual.ok) {
              await db.changeOwner();
              const reopened = await holder("SELECT * FROM copied");
              expect(sortedRows(reopened.rows()), "after a reopen").toBe(actual.rows);
              reach.reach("reopened");
            }
          } finally {
            spy.mockRestore();
            other.close();
            ports.port1.close();
            ports.port2.close();
            await db.close();
          }
        }),
        {
          seed,
          numRuns: 24,
          examples: [
            // The review's case.
            [{ rows: [[1, 2]], actions: ["swap", "update"], end: "COMMIT", select: "*" }],
            [{ rows: [[1, 2]], actions: ["drop"], end: "COMMIT", select: "a, b" }],
            [{ rows: [[1, 2]], actions: ["swap"], end: "ROLLBACK", select: "*" }],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  });
