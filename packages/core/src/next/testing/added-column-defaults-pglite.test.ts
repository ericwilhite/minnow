/**
 * What existing rows read in a column `ALTER TABLE ... ADD COLUMN ... DEFAULT` adds, against
 * PostgreSQL (PGlite).
 *
 * Law: PostgreSQL's ALTER TABLE page: "When a column is added with ADD COLUMN and a non-volatile
 * DEFAULT is specified, the default value is evaluated at the time of the statement and the result
 * stored in the table's metadata, where it will be returned when any existing rows are accessed."
 * So a row that was there before reads exactly what an INSERT of the default gives, or the
 * statement fails with PostgreSQL's SQLSTATE and changes nothing. A volatile default (`random()`,
 * `gen_random_uuid()`, `clock_timestamp()`, `nextval()`) needs a value for each row: refused with
 * 0A000 where there are rows (docs, SQL, "Altering and dropping objects"). PostgreSQL's catalog
 * says which functions are volatile (`pg_proc.provolatile`).
 *
 * Generated: for every SQL column type, constants PostgreSQL takes and refuses, as literals and
 * inside casts, CASE, COALESCE and functions; NOT NULL; a table without rows, with rows in memory,
 * stored, or written by the same transaction, which commits or rolls back; then later writes, a
 * reopen and a compaction. Some defaults also in CREATE TABLE. And, one by one, every function of
 * PostgreSQL's catalog that can be called without arguments, and the volatile ones that need some.
 *
 * Limits: one owner over an in-memory store. CHAR(n) and BYTEA columns, which SQL cannot write
 * here, and inline constraints on ADD COLUMN, which are syntax errors here, are left out.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { ADDED_DEFAULT_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-added-defaults", ADDED_DEFAULT_REACH);

/** Defaults by column type. Each is used as it stands, and some inside a larger expression. */
const DEFAULTS: Readonly<Record<string, readonly string[]>> = {
  BOOLEAN: ["true", "FALSE", "'t'", "'yes'", "1 < 2", "1", "'maybe'"],
  SMALLINT: ["7", "-32768", "'12'", "3 + 4", "40000", "true"],
  INTEGER: [
    "-5",
    "'7'",
    "1.5",
    "2147483647",
    "2147483648",
    "length('abc')",
    "abs(-3)",
    "1 / 0",
    "'x'",
    "true",
  ],
  BIGINT: [
    "5000000000",
    "9007199254740993",
    "9223372036854775807",
    "-9223372036854775808",
    "9223372036854775808",
    "'12'",
  ],
  REAL: ["1.5", "0.1", "'NaN'", "'-Infinity'", "16777217", "1e40", "-0.0"],
  "DOUBLE PRECISION": ["0.1", "'NaN'", "'Infinity'", "1e308", "pi()", "1 / 3::float8", "3"],
  NUMERIC: [
    "1.500",
    "'NaN'",
    "'-Infinity'",
    "1.0 / 3",
    "123456789012345678901234567890.5",
    "2 ^ 0.5",
  ],
  "NUMERIC(10,2)": ["1.005", "5", "'1.239'", "2 + 3.255", "round(2.345, 2)", "'NaN'", "1e9"],
  "NUMERIC(38,0)": ["99999999999999999999999999999999999999", "-1", "0.5"],
  TEXT: [
    "'x'",
    "''",
    "'it''s'",
    "repeat('ab', 30)",
    "repeat('q', 70000)",
    "'a' || 'b'",
    "upper('é')",
    "5",
    "1.50",
    "true",
    "concat('a', 1, NULL)",
    "E'a\\nb'",
  ],
  "VARCHAR(3)": ["'abc'", "'abcd'", "'abc   '", "'é€x'", "repeat('z', 4)", "'abcd'::varchar(3)"],
  DATE: [
    "'2021-02-03'",
    "DATE '2021-02-03'",
    "'2021-02-03'::date + 1",
    "'infinity'",
    "'0001-01-01'",
    "'2021-02-30'",
  ],
  TIME: ["'12:34:56'", "TIME '12:34:56.789'", "'24:00:00'", "'25:00'"],
  TIMESTAMP: [
    "'2020-01-01 01:02:03'",
    "'2020-01-01 01:02:03.123456'",
    "TIMESTAMP '1900-01-01'",
    "'-infinity'",
  ],
  TIMESTAMPTZ: [
    "'2020-01-01 00:00:00+00'",
    "'2020-01-01 00:00:00.123456+02'",
    "'2020-01-01'",
    "TIMESTAMPTZ '2020-01-01 00:00:00+00'",
    "'infinity'",
    "'2020-01-01'::timestamptz + interval '1 day'",
  ],
  INTERVAL: ["'1 day 02:03:04'", "INTERVAL '-3 months 2 days'", "'-1.5 hours'", "'one'"],
  UUID: ["'00000000-0000-0000-0000-0000000000FF'", "md5('a')::uuid", "'nope'"],
  JSON: [`'{"b":1,  "a":2}'`, "'null'", "'oops'"],
  JSONB: [
    `'{"b":1,"a":[1,null]}'`,
    "'{}'::jsonb",
    "'[]'",
    "'null'",
    "jsonb_build_object('a', 1)",
    "'oops'",
  ],
  mood: ["'ok'", "'ok'::mood", "'bad'"],
  "INTEGER[]": [
    "ARRAY[1,NULL,3]",
    "'{1,NULL,3}'",
    "'{}'",
    "ARRAY[]::integer[]",
    "ARRAY[1,2]::integer[]",
    "'{1'",
  ],
  "TEXT[]": [`ARRAY['a,b','"',NULL,'']`, `'{a,"b c"}'`, "ARRAY['a','b']"],
  "NUMERIC[]": ["ARRAY[1.50,2]", "'{NaN,NULL}'"],
  "TIMESTAMPTZ[]": ["ARRAY[TIMESTAMPTZ '2020-01-01 00:00:00+00', NULL]"],
};
/** Each is one instant for all rows, which PostgreSQL's clock gives another value. */
const CLOCK: ReadonlyArray<readonly [string, string]> = [
  ["TIMESTAMPTZ", "now()"],
  ["TIMESTAMPTZ", "statement_timestamp()"],
  ["TIMESTAMPTZ", "transaction_timestamp()"],
  ["TIMESTAMP", "LOCALTIMESTAMP"],
  ["TIME", "LOCALTIME"],
  ["TEXT", "CURRENT_TIMESTAMP::text"],
];
const VOLATILE: ReadonlyArray<readonly [string, string]> = [
  ["UUID", "gen_random_uuid()"],
  ["DOUBLE PRECISION", "random()"],
  ["INTEGER", "nextval('numbers')"],
  ["TEXT", "'id-' || gen_random_uuid()::text"],
  ["TIMESTAMPTZ", "clock_timestamp()"],
  ["DATE", "COALESCE(NULL, clock_timestamp() + INTERVAL '1 day')::date"],
];

const STATES = [
  "no rows",
  "rows in memory",
  "rows stored",
  "rows of the same transaction",
] as const;
interface Added {
  readonly table: string;
  readonly type: string;
  readonly sql: string;
  readonly notNull: boolean;
  readonly kind: "constant" | "clock" | "volatile";
  readonly state: (typeof STATES)[number];
}

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
  await pg.exec("SET TIME ZONE 'UTC'");
}, heavyTestTimeout(60_000));
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

type Reader = Pick<MinnowDatabaseClient, "query">;
const codeOf = (error: unknown): string => {
  const { sqlState, code } = error as { sqlState?: string; code?: string };
  return sqlState ?? code ?? String(error);
};
const errorCode = async (run: () => Promise<unknown>): Promise<string | null> => {
  try {
    await run();
    return null;
  } catch (error) {
    return codeOf(error);
  }
};
const dump = (table: string) =>
  `SELECT id, c::text AS c, c IS NULL AS missing FROM ${table} ORDER BY id`;
const pgRows = async (sql: string) => (await pg.query<Record<string, unknown>>(sql)).rows;
const rowsOf = async (db: Reader, sql: string) => (await db.query(sql)).rows();

for (const seed of seedsFor("next-added-defaults", [1, 2, 3]))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      chance = (p: number) => random() < p,
      pick = <T>(list: readonly T[]): T => list[Math.floor(random() * list.length)] as T;
    /** `sql` in a larger expression with the same value, or NULL. */
    const inside = (sql: string, type: string): string => {
      const value = `(${sql})::${type}`;
      return pick([
        value,
        `CASE WHEN 1 < 2 THEN ${value} ELSE NULL END`,
        `COALESCE(NULL, ${value})`,
        ...(/JSON|\[/u.test(type) ? [] : [`NULLIF(${value}, ${value})`]),
      ]);
    };

    const columns: Added[] = [];
    const add = (type: string, sql: string, kind: Added["kind"], state = pick(STATES)) =>
      columns.push({
        table: `t${String(columns.length)}`,
        type,
        sql,
        kind,
        state,
        notNull: chance(0.35),
      });
    for (const [type, defaults] of Object.entries(DEFAULTS))
      for (const sql of defaults) {
        add(type, sql, "constant");
        if (chance(0.3)) add(type, inside(sql, type), "constant");
      }
    for (const [type, sql] of CLOCK) add(type, sql, "clock");
    for (const [type, sql] of VOLATILE) {
      add(type, sql, "volatile", "no rows");
      add(type, sql, "volatile");
    }

    const backend = new MemoryBackend();
    let db = await MinnowDatabase.open({ backend });
    await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
    const both = async (sql: string) => {
      await pg.exec(sql);
      await db.execute(sql);
    };
    /** What each table's last write left: PostgreSQL's rows, or this database's own where a clock
     * or random numbers made them. */
    const written = new Map<string, unknown>();
    const check = async (when: string) => {
      for (const { table, sql } of columns)
        if (!dropped.has(table))
          expect(await rowsOf(db, dump(table)), `${table} ${sql} ${when}`).toEqual(
            written.get(table),
          );
    };
    const dropped = new Set<string>();

    await both("CREATE TYPE mood AS ENUM ('sad', 'ok')");
    await both("CREATE SEQUENCE numbers");
    for (const state of ["rows stored", "no rows", "rows in memory"] as const) {
      for (const { table } of columns.filter((column) => column.state === state)) {
        await both(`CREATE TABLE ${table}(id INTEGER PRIMARY KEY, v INTEGER)`);
        if (state !== "no rows") await both(`INSERT INTO ${table} VALUES (1, 1), (2, 2), (3, 3)`);
      }
      if (state === "rows stored") {
        await db.close();
        db = await MinnowDatabase.open({ backend });
      }
    }

    for (const [at, { table, type, sql, notNull, kind, state }] of columns.entries()) {
      const alter = `ALTER TABLE ${table} ADD COLUMN c ${type} DEFAULT ${sql}${notNull ? " NOT NULL" : ""}`;
      reach.reach(state);
      if (state === "rows of the same transaction") {
        await both(`CREATE TABLE ${table}(id INTEGER PRIMARY KEY, v INTEGER)`);
        await both(`INSERT INTO ${table} VALUES (1, 1)`);
        // The column undone with its transaction leaves a table that can take it again.
        const undone = await db
          .transaction(async (tx) => {
            await tx.execute(`INSERT INTO ${table} VALUES (2, 2), (3, 3)`);
            const code = await errorCode(() => tx.execute(alter));
            throw new Undone(code);
          })
          .catch((error: unknown) => {
            if (error instanceof Undone) return error.code;
            throw error;
          });
        if (undone === null) reach.reach("ADD COLUMN undone");
        expect(await rowsOf(db, `SELECT * FROM ${table}`), alter).toEqual([{ id: 1, v: 1 }]);
        await pg.exec(`INSERT INTO ${table} VALUES (2, 2), (3, 3)`);
      }
      const hasRows = state !== "no rows";
      const expected =
        kind === "volatile" && hasRows ? "0A000" : await errorCode(() => pg.exec(alter));
      const before = Date.now();
      let got: string | null = null;
      if (state === "rows of the same transaction")
        await db
          .transaction(async (tx) => {
            await tx.execute(`INSERT INTO ${table} VALUES (2, 2), (3, 3)`);
            await tx.execute(alter);
          })
          .catch(async (error: unknown) => {
            got = codeOf(error);
            await db.execute(`INSERT INTO ${table} VALUES (2, 2), (3, 3)`);
          });
      else got = await errorCode(() => db.execute(alter));
      const after = Date.now();
      expect(got, alter).toBe(expected);
      if (got !== null) {
        if (kind === "volatile") reach.reach("volatile default on rows");
        else if (got === "23502") reach.reach("NULL default refused by NOT NULL");
        else reach.reach("refused as PostgreSQL refuses it");
        // Nothing changed: the table has its rows and no such column.
        expect(await rowsOf(db, `SELECT * FROM ${table} ORDER BY id`), alter).toEqual(
          hasRows ? [1, 2, 3].map((id) => ({ id, v: id })) : [],
        );
        dropped.add(table);
        continue;
      }
      const filled = await rowsOf(db, dump(table));
      if (kind === "clock") {
        reach.reach("default of the statement's time");
        expect(new Set(filled.map((row) => row.c)).size, alter).toBe(hasRows ? 1 : 0);
        const [first] = filled;
        if (first !== undefined && type !== "TIME") {
          const at = Date.parse(`${String(first.c).replace("+00", "").replace(" ", "T")}Z`);
          expect(at, alter).toBeGreaterThanOrEqual(before);
          expect(at, alter).toBeLessThanOrEqual(after);
        }
        expect(
          filled.every((row) => row.missing === false),
          alter,
        ).toBe(true);
      } else if (kind === "volatile") reach.reach("volatile default without rows");
      else
        reach.reach(
          /^(?:-?[\d.]+|'[^']*'|true|false)$/iu.test(sql) ? "literal default" : "computed default",
        );
      if (notNull && hasRows) reach.reach("NOT NULL filled");
      // CREATE TABLE takes the same default, and an INSERT computes the same value.
      if (kind === "constant" && at % 3 === seed % 3) {
        reach.reach("the default of CREATE TABLE");
        await both(`CREATE TABLE ${table}_new(id INTEGER PRIMARY KEY, c ${type} DEFAULT ${sql})`);
        await both(`INSERT INTO ${table}_new VALUES (1, DEFAULT)`);
        await both(`INSERT INTO ${table}_new(id) VALUES (2)`);
        expect(await rowsOf(db, dump(`${table}_new`)), `${type} DEFAULT ${sql}`).toEqual(
          await pgRows(dump(`${table}_new`)),
        );
      }
      if (type.endsWith("[]") && sql.includes("NULL") && hasRows) reach.reach("an array with NULL");

      // Rows written later beside the old ones: the default again, a NULL, an old row changed.
      const writes = [
        `INSERT INTO ${table}(id, v) VALUES (4, 4)`,
        ...(notNull ? [] : [`INSERT INTO ${table}(id, v, c) VALUES (5, 5, NULL)`]),
        `UPDATE ${table} SET v = 20 WHERE id = 2`,
        `DELETE FROM ${table} WHERE id = 3`,
      ];
      // A default that is NULL on a NOT NULL column refuses the first of them, on both sides.
      for (const sql of writes)
        expect(await errorCode(() => db.execute(sql)), `${alter}; ${sql}`).toBe(
          await errorCode(() => pg.exec(sql)),
        );
      written.set(
        table,
        await (kind === "constant" ? pgRows : (sql: string) => rowsOf(db, sql))(dump(table)),
      );
    }

    await check("at once");
    await db.close();
    db = await MinnowDatabase.open({ backend });
    reach.reach("reopened");
    await check("after a reopen");
    await db.compact();
    reach.reach("compacted");
    await check("after a compaction");
    await db.close();
    db = await MinnowDatabase.open({ backend });
    await check("after a compaction and a reopen");
    expect((await db.checkIntegrity()).issues).toEqual([]);
    await db.close();
  });

it("takes no default on a table with rows that PostgreSQL calls volatile", async () => {
  await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES (1), (2)");
  await db.execute("CREATE SEQUENCE numbers");
  const { rows } = await pg.query<{ name: string; volatile: boolean; bare: boolean }>(
    "SELECT proname AS name, bool_or(provolatile = 'v') AS volatile, bool_or(pronargs = pronargdefaults) AS bare FROM pg_proc WHERE prokind = 'f' AND proname ~ '^[a-z][a-z0-9_]*$' GROUP BY proname ORDER BY proname",
  );
  const calls = [
    ...rows.filter(({ bare }) => bare).map(({ name }) => `${name}()`),
    "random(1, 10)",
    "random_normal(0, 1)",
    "setval('numbers', 3)",
    "currval('numbers')",
  ];
  const volatileOf = new Map(rows.map(({ name, volatile }) => [name, volatile]));
  const taken: string[] = [];
  for (const call of calls) {
    const code = await errorCode(() =>
      db.execute(`ALTER TABLE t ADD COLUMN c TEXT DEFAULT (${call})::text`),
    );
    if (code !== null) continue;
    taken.push(call);
    expect(volatileOf.get(call.slice(0, call.indexOf("("))), call).toBe(false);
    await db.execute("ALTER TABLE t DROP COLUMN c");
  }
  // The clocks that stand still in a statement are among those it takes.
  expect(taken).toEqual(
    expect.arrayContaining(["now()", "statement_timestamp()", "transaction_timestamp()"]),
  );
  expect(calls).toEqual(expect.arrayContaining(["clock_timestamp()", "timeofday()", "random()"]));
  await db.close();
});

class Undone extends Error {
  constructor(readonly code: string | null) {
    super("undone");
  }
}
