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
 * Generated: the source columns' types (int, bigint, real, double precision, text) × its rows
 * (values that tell real and double apart: 16777216 and 16777217) × the holder's transaction
 * (column names swapped, a column added with a default, a column dropped, values updated, a row
 * inserted; then COMMIT or ROLLBACK) × the copy's select list (`*`, the two named columns, an
 * expression over one) × an optional `WHERE col = $1` on either column, bound to a value of that
 * column's original type. #87 r2 review: with a real and a double column swapped, the queued copy
 * kept the parameter type inferred before the holder and copied row 1 where PostgreSQL copies
 * row 2 (PostgreSQL types a parameter when it analyses the statement, after the holder).
 */
import { PGlite, protocol } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, CTAS_WRITER_TURN_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import {
  COPY_PLANNED_BEFORE_THE_TURN,
  NUMBER_VALUE_FOR_TEXT_PARAMETER,
  REAL_INTEGER_ARITHMETIC_IS_REAL,
  TEXT_VALUE_FOR_NUMERIC_PARAMETER,
} from "./divergences.js";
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

const TYPES = ["INT", "BIGINT", "REAL", "DOUBLE PRECISION", "TEXT"] as const;
type ColumnType = (typeof TYPES)[number];
const VALUES = [-2, 0, 1, 5, 16777216, 16777217] as const;

const caseArb = fc.record({
  types: fc.tuple(fc.constantFrom(...TYPES), fc.constantFrom(...TYPES)),
  rows: fc.array(fc.tuple(fc.constantFrom(...VALUES), fc.constantFrom(...VALUES)), {
    minLength: 1,
    maxLength: 3,
  }),
  /** `WHERE <column> = $1`, bound to the first row's value of that column; or no predicate. */
  predicate: fc.constantFrom("none" as const, "a" as const, "b" as const),
  actions: fc.array(fc.constantFrom(...(Object.keys(ACTIONS) as Action[])), {
    minLength: 1,
    maxLength: 3,
  }),
  end: fc.constantFrom("COMMIT" as const, "ROLLBACK" as const),
  select: fc.constantFrom("*", "a, b", "a + 1 AS x"),
  /** Sent as text, or run from a handle prepared before the holder began. */
  via: fc.constantFrom("text" as const, "prepared" as const),
});
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

/** The holder's statements, in order: an action that no longer applies (b dropped) is skipped. */
function holderScript(c: Case): string[] {
  const out: string[] = [];
  let dropped = false;
  let added = false;
  for (const action of c.actions) {
    // Arithmetic on, or an integer into, a text column is no holder the copy can wait behind.
    if ((action === "update" || action === "insert") && c.types.includes("TEXT")) continue;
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

const literal = (type: ColumnType, value: number) =>
  type === "TEXT" ? `'v${String(value)}'` : String(value);
const COPY = (c: Case) =>
  `CREATE TABLE copied AS SELECT ${c.select} FROM src${c.predicate === "none" ? "" : ` WHERE ${c.predicate} = $1`}`;
/** The bound value: the first row's value of the predicate column, typed as that column was. */
function params(c: Case): Array<number | string> {
  if (c.predicate === "none") return [];
  const column = c.predicate === "a" ? 0 : 1;
  const value = c.rows[0]?.[column] ?? 0;
  return [c.types[column] === "TEXT" ? `v${String(value)}` : value];
}
const INITIAL = (c: Case) => [
  `CREATE TABLE src (a ${c.types[0]}, b ${c.types[1]})`,
  ...(c.rows.length === 0
    ? []
    : [
        `INSERT INTO src VALUES ${c.rows.map(([a, b]) => `(${literal(c.types[0], a)}, ${literal(c.types[1], b)})`).join(", ")}`,
      ]),
];

const failed = (error: unknown) =>
  ({ ok: false, code: (error as { code?: string }).code ?? String(error) }) as const;
const wire = (...messages: Uint8Array[]) => {
  const out = new Uint8Array(messages.reduce((n, m) => n + m.length, 0));
  let at = 0;
  for (const m of messages) {
    out.set(m, at);
    at += m.length;
  }
  return out;
};

/**
 * PostgreSQL, serially: the holder's transaction, then the copy. A prepared copy is a named Parse
 * before the holder began, bound and executed after it: PostgreSQL re-analyses it then with the
 * parameter types Parse fixed (plancache.c `RevalidateCachedQuery`, `plansource->param_types`).
 */
async function postgres(pg: PGlite, c: Case): Promise<Image> {
  await pg.exec("DEALLOCATE ALL; DROP TABLE IF EXISTS copied, src");
  for (const sql of INITIAL(c)) await pg.exec(sql);
  const s = protocol.serialize;
  if (c.via === "prepared")
    try {
      await pg.execProtocol(wire(s.parse({ name: "copy", text: COPY(c), types: [] }), s.sync()));
    } catch (error) {
      return failed(error);
    }
  await pg.exec("BEGIN");
  for (const sql of holderScript(c)) await pg.exec(sql);
  await pg.exec(c.end);
  try {
    if (c.via === "text") await pg.query(COPY(c), params(c));
    else
      await pg.execProtocol(
        wire(s.bind({ statement: "copy", values: params(c).map(String) }), s.execute({}), s.sync()),
      );
  } catch (error) {
    return failed(error);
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

type Db = Awaited<ReturnType<typeof setup>>;
type Handle = { readonly ok: true; readonly id: number } | { readonly ok: false; code: string };

/** A handle for the copy, prepared now; or the code its Parse failed with. */
const prepare = (client: ProtocolClient, c: Case): Promise<Handle> =>
  client.prepare(COPY(c)).then(
    (info) => ({ ok: true as const, id: info.id }),
    (error: unknown) => ({
      ok: false as const,
      code: (error as { sqlState?: string }).sqlState ?? String(error),
    }),
  );
/** The copy, as text or from its handle. */
const run = (client: ProtocolClient, c: Case, handle: Handle | null) =>
  handle?.ok === true ? client.execute(handle.id, params(c)) : client.query(COPY(c), params(c));

/** The copy's outcome read back through `db`. */
async function image(db: Db, answered: { ok: true } | { ok: false; code: string }): Promise<Image> {
  if (!answered.ok) return { ok: false, code: answered.code };
  const r = await db.client.query("SELECT * FROM copied");
  return {
    ok: true,
    columns: r.columns.map((column) => `${column.name}:${column.sqlType}`),
    rows: sortedRows(r.rows()),
  };
}

const settle = (run: Promise<unknown>) =>
  run.then(
    () => ({ ok: true as const }),
    (error: unknown) => ({
      ok: false as const,
      code: (error as { sqlState?: string }).sqlState ?? String(error),
    }),
  );

/**
 * next/ serially, on a fresh owner: the holder's transaction, then the copy. Also the code a copy
 * planned against the catalog before the holder fails with (null when that plan succeeds).
 */
async function serially(
  c: Case,
): Promise<{ readonly image: Image; readonly before: string | null }> {
  const db = await setup();
  try {
    for (const sql of INITIAL(c)) await db.client.query(sql);
    let before: string | null = null;
    try {
      db.engine.plan(COPY(c));
    } catch (error) {
      before = (error as { sqlState?: string }).sqlState ?? String(error);
    }
    const handle = c.via === "prepared" ? await prepare(db.client, c) : null;
    if (handle !== null && !handle.ok) return { image: handle, before };
    await db.client.query("BEGIN");
    for (const sql of holderScript(c)) await db.client.query(sql);
    await db.client.query(c.end);
    return {
      image: await image(db, await settle(run(db.client, c, handle))),
      before,
    };
  } finally {
    await db.close();
  }
}

/**
 * next/'s serial outcome against PostgreSQL's: equal, or one registered entry explains the one
 * difference (divergences.ts), each matched narrowly. Three are known bugs awaiting their own
 * fix (TEXT_VALUE_FOR_NUMERIC_PARAMETER, its mirror NUMBER_VALUE_FOR_TEXT_PARAMETER,
 * REAL_INTEGER_ARITHMETIC_IS_REAL), not accepted divergences;
 * COPY_PLANNED_BEFORE_THE_TURN waits for #69.
 */
function agreesWithPostgres(c: Case, minnow: Image, pg: Image): string | null {
  if (JSON.stringify(minnow) === JSON.stringify(pg)) return null;
  // TEXT_VALUE_FOR_NUMERIC_PARAMETER: a text value bound to a numeric parameter.
  if (
    typeof params(c)[0] === "string" &&
    !minnow.ok &&
    !pg.ok &&
    pg.code === "22P02" &&
    minnow.code === "22023"
  )
    return TEXT_VALUE_FOR_NUMERIC_PARAMETER.id;
  // NUMBER_VALUE_FOR_TEXT_PARAMETER: a copy sent as text, whose number (bound for the predicate
  // column's original, numeric type) meets a parameter now inferred text: the holder swapped in a
  // text column under that name.
  if (
    c.via === "text" &&
    typeof params(c)[0] === "number" &&
    c.types.includes("TEXT") &&
    c.end === "COMMIT" &&
    holderScript(c).some((sql) => sql.includes("RENAME COLUMN b TO a")) &&
    !minnow.ok &&
    minnow.code === "22023" &&
    pg.ok
  )
    return NUMBER_VALUE_FOR_TEXT_PARAMETER.id;
  // REAL_INTEGER_ARITHMETIC_IS_REAL: the one expression column over a real is typed real where
  // PostgreSQL resolves real + integer to double precision; its values are PostgreSQL's rounded
  // to a real (float4).
  const asReal = (rows: string) =>
    JSON.stringify(
      (JSON.parse(rows) as string[])
        .map((row) => (JSON.parse(row) as string[]).map((value) => Math.fround(Number(value))))
        .map((row) => JSON.stringify(row))
        .sort(),
    );
  if (
    c.select === "a + 1 AS x" &&
    minnow.ok &&
    pg.ok &&
    asReal(minnow.rows) === asReal(pg.rows) &&
    JSON.stringify(minnow.columns) === JSON.stringify(["x:real"]) &&
    JSON.stringify(pg.columns) === JSON.stringify(["x:double precision"])
  )
    return REAL_INTEGER_ARITHMETIC_IS_REAL.id;
  return "unexplained";
}

for (const seed of seedsFor("next-ctas-writer-turn", [0xc7b1, 0xc7b2]))
  it(`a queued CREATE TABLE AS equals the serial outcome after the holder (seed ${String(seed)})`, async () => {
    const reach = createReach("CTAS behind a writer", CTAS_WRITER_TURN_REACH);
    /** The registered entries (two known bugs, one awaiting #69) that explained a case. */
    const explanations = new Set<string>();
    const pg = new PGlite();
    try {
      await fc.assert(
        fc.asyncProperty(caseArb, async (c) => {
          reach.beginHistory();
          const expected = await postgres(pg, c);
          const serial = await serially(c);
          const explained = agreesWithPostgres(c, serial.image, expected);
          expect(
            explained,
            `next/'s serial outcome ${JSON.stringify(serial.image)} is PostgreSQL's ${JSON.stringify(expected)}`,
          ).not.toBe("unexplained");
          // A registered entry explains next/'s serial outcome (not a state to reach).
          if (explained !== null) explanations.add(explained);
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
            const handle = c.via === "prepared" ? await prepare(other, c) : null;
            if (handle !== null && !handle.ok) {
              // Its Parse failed before the holder began: nothing is left to queue.
              expect(handle, "refused at Parse as serially").toEqual(serial.image);
              return;
            }
            await holder("BEGIN");
            for (const sql of holderScript(c)) await holder(sql);
            waiting = false;
            // The copy is planned now, against the committed catalog, then waits for the turn.
            const early = { answered: false };
            const copy = settle(run(other, c, handle)).then((result) => {
              if (!waiting) early.answered = true;
              return result;
            });
            await until(() => waiting || early.answered);
            if (early.answered) {
              // COPY_PLANNED_BEFORE_THE_TURN: a copy whose plan fails against the catalog the
              // holder has not changed yet is refused at once, with that plan's code.
              expect(serial.before, "the copy failed to plan before the holder").not.toBeNull();
              expect(await copy, "refused with its plan's code").toEqual({
                ok: false,
                code: serial.before,
              });
              explanations.add(COPY_PLANNED_BEFORE_THE_TURN.id);
              await holder(c.end);
              return;
            }
            reach.reach("copy waited for the turn");
            await holder(c.end);
            const actual = await image(db, await copy);
            // The writer-turn law, exactly: the queued copy is the serial one.
            expect(actual, `serial outcome of ${JSON.stringify(holderScript(c))} ${c.end}`).toEqual(
              serial.image,
            );
            if (!actual.ok && !expected.ok) reach.reach("refused as PostgreSQL refuses");
            reach.reach(
              c.end === "COMMIT" ? "after a committed change" : "after a rolled-back change",
            );
            if (c.end === "COMMIT" && c.actions.includes("swap")) reach.reach("names swapped");
            if (c.via === "prepared") reach.reach("prepared");
            if (c.predicate !== "none") {
              reach.reach("parameterized");
              if (
                c.end === "COMMIT" &&
                holderScript(c).some((sql) => sql.includes("RENAME COLUMN b TO a")) &&
                c.types[0] !== c.types[1]
              )
                reach.reach(
                  c.via === "prepared"
                    ? "prepared, parameter type changed"
                    : "parameter type changed",
                );
            }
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
          numRuns: 64,
          examples: [
            // The review's case.
            [
              {
                types: ["INT", "INT"],
                rows: [[1, 2]],
                predicate: "none",
                actions: ["swap", "update"],
                end: "COMMIT",
                select: "*",
                via: "text",
              },
            ],
            [
              {
                types: ["INT", "INT"],
                rows: [[1, 2]],
                predicate: "none",
                actions: ["drop"],
                end: "COMMIT",
                select: "a, b",
                via: "text",
              },
            ],
            [
              {
                types: ["INT", "INT"],
                rows: [[1, 2]],
                predicate: "none",
                actions: ["swap"],
                end: "ROLLBACK",
                select: "*",
                via: "text",
              },
            ],
            // #87 r2 review: a real and a double column swapped under a parameterized copy (row
            // 2 is the serial outcome), and an int and a text column.
            [
              {
                types: ["REAL", "DOUBLE PRECISION"],
                // $1 is 16777217: a real stores it as 16777216; after the swap `a` is the double
                // column, where only the second row holds 16777217.
                rows: [
                  [16777217, 16777216],
                  [16777216, 16777217],
                ],
                predicate: "a",
                actions: ["swap"],
                end: "COMMIT",
                select: "*",
                via: "text",
              },
            ],
            [
              {
                types: ["INT", "TEXT"],
                rows: [[1, 5]],
                predicate: "b",
                actions: ["swap"],
                end: "COMMIT",
                select: "a, b",
                via: "text",
              },
            ],
            // #87 r4 review: the same swap under a handle prepared before the holder, run after
            // it committed: PostgreSQL re-analyses with the type Parse fixed (real), row 1.
            [
              {
                types: ["REAL", "DOUBLE PRECISION"],
                rows: [
                  [16777217, 16777216],
                  [16777216, 16777217],
                ],
                predicate: "a",
                actions: ["swap"],
                end: "COMMIT",
                select: "*",
                via: "prepared",
              },
            ],
          ],
        },
      );
      reach.assertReached();
      if (explanations.size > 0)
        console.info(
          `known bugs and registered divergences seen: ${[...explanations].sort().join(", ")}`,
        );
    } finally {
      await pg.close();
    }
  });
