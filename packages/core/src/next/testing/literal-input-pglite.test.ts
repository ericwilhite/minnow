/**
 * Constants no row reaches, against PostgreSQL: a malformed literal of every type, in every place a
 * statement can hold one, over tables where the condition around it is never true.
 *
 * Law (PostgreSQL documentation, 4.1.2.7 "Constants of Other Types" and 10.2 to 10.5): an untyped
 * literal takes its type while the statement is analysed, and its text is passed to that type's
 * input conversion there. So it fails whatever the rows are. 10.4 "Value Storage": the length or
 * range of the column it is stored in is a conversion of the value, which PostgreSQL also applies to
 * a constant while it plans; a DEFAULT's is applied when a row takes it.
 *
 * Every combination runs with a well-formed literal too, so a check that refuses too much fails.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { need } from "../write/bytes.js";
import { publicOwner } from "./public-owner.test.fixture.js";

interface Case {
  /** The column's type; its table is `t_<name>`. */
  readonly type: string;
  readonly good: string;
  readonly bad: readonly string[];
}
const UUID = "'00000000-0000-0000-0000-000000000001'";
const TYPES: Readonly<Record<string, Case>> = {
  int4: { type: "integer", good: "'1'", bad: ["'x'", "'1.5'", "'99999999999'"] },
  int2: { type: "smallint", good: "'1'", bad: ["'99999'"] },
  int8: { type: "bigint", good: "'1'", bad: ["'1.5'", "''"] },
  num: { type: "numeric", good: "'1.5'", bad: ["'1x'"] },
  n41: { type: "numeric(4,1)", good: "'1.5'", bad: ["'abc'"] },
  float8: { type: "double precision", good: "'1.5'", bad: ["'1..5'", "'1e999'"] },
  float4: { type: "real", good: "'1.5'", bad: ["'bad'", "'1e60'"] },
  bool: { type: "boolean", good: "'t'", bad: ["'maybe'"] },
  date: { type: "date", good: "'2020-01-01'", bad: ["'2020-13-01'", "'bad'"] },
  ts: { type: "timestamp", good: "'2020-01-01'", bad: ["'bad'", "'2020-02-30'"] },
  tz: { type: "timestamptz", good: "'2020-01-01'", bad: ["'bad'"] },
  time: { type: "time", good: "'10:00'", bad: ["'25:00'", "'x'"] },
  iv: { type: "interval", good: "'1 day'", bad: ["'bad'"] },
  uuid: { type: "uuid", good: UUID, bad: ["'zz'"] },
  json: { type: "json", good: "'{}'", bad: ["'{'"] },
  jsonb: { type: "jsonb", good: "'{}'", bad: ["'{'", `'"\\u0000"'`] },
  mood: { type: "mood", good: "'a'", bad: ["'zz'"] },
  v3: { type: "varchar(3)", good: "'a'", bad: ["'abcdef'"] },
  ints: { type: "integer[]", good: "'{1}'", bad: ["'{x}'"] },
  texts: { type: "text[]", good: "'{a}'", bad: ["'{a'"] },
};

/** `t`: the table (id, c, o); `x`: the literal under test; `g`: a well-formed one; `ty`: its type. */
type Form = (t: string, x: string, g: string, ty: string) => string;
const COMPARED: Readonly<Record<string, Form>> = {
  and: (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND c = ${x}`,
  first: (t, x) => `SELECT 1 FROM ${t} WHERE ${x} = c AND id = 99`,
  less: (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND c < ${x}`,
  "false and": (t, x) => `SELECT 1 FROM ${t} WHERE false AND c = ${x}`,
  "true or": (t, x) => `SELECT 1 FROM ${t} WHERE true OR c = ${x}`,
  "limit 0": (t, x) => `SELECT 1 FROM ${t} WHERE c = ${x} LIMIT 0`,
  in: (t, x, g) => `SELECT 1 FROM ${t} WHERE id = 99 AND c IN (${g}, ${x})`,
  "not in": (t, x, g) => `SELECT 1 FROM ${t} WHERE id = 99 AND c NOT IN (${x}, ${g})`,
  "in one": (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND c IN (${x})`,
  "in columns": (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND ${x} IN (c, o)`,
  "in column and literal": (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND c IN (o, ${x})`,
  "null in": (t, x) => `SELECT 1 FROM ${t} WHERE NULL IN (c, ${x})`,
  "null not in": (t, x) => `SELECT 1 FROM ${t} WHERE NULL NOT IN (${x}, c, o)`,
  "null in, two literals": (t, x, g) => `SELECT 1 FROM ${t} WHERE NULL IN (c, ${g}, ${x})`,
  any: (t, x, g) => `SELECT 1 FROM ${t} WHERE id = 99 AND c = ANY (ARRAY[${g}, ${x}])`,
  "any column": (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND c = ANY (ARRAY[o, ${x}])`,
  "null any": (t, x) => `SELECT 1 FROM ${t} WHERE NULL = ANY (ARRAY[c, ${x}])`,
  "null all": (t, x) => `SELECT 1 FROM ${t} WHERE NOT (NULL <> ALL (ARRAY[c, ${x}]))`,
  between: (t, x, g) => `SELECT 1 FROM ${t} WHERE id = 99 AND c BETWEEN ${g} AND ${x}`,
  "between columns": (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND ${x} BETWEEN c AND o`,
  "not between": (t, x, g) => `SELECT 1 FROM ${t} WHERE id = 99 AND c NOT BETWEEN ${x} AND ${g}`,
  distinct: (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND c IS DISTINCT FROM ${x}`,
  nullif: (t, x) => `SELECT NULLIF(c, ${x}) FROM ${t} WHERE id = 99`,
  "case test": (t, x) => `SELECT CASE c WHEN ${x} THEN 1 END FROM ${t} WHERE id = 99`,
  "dead branch": (t, x) => `SELECT CASE WHEN false THEN c = ${x} ELSE true END FROM ${t}`,
  having: (t, x) => `SELECT max(id) FROM ${t} WHERE id = 99 GROUP BY c HAVING c = ${x}`,
  join: (t, x) => `SELECT 1 FROM ${t} a JOIN ${t} b ON a.id = 99 AND b.c = ${x}`,
  exists: (t, x) =>
    `SELECT 1 FROM ${t} WHERE id = 99 AND EXISTS (SELECT 1 FROM ${t} b WHERE b.c = ${x})`,
  "in subquery": (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND ${x} IN (SELECT c FROM ${t})`,
  row: (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND (id, c) = (1, ${x})`,
  "row in": (t, x) => `SELECT 1 FROM ${t} WHERE id = 99 AND (id, c) IN ((1, ${x}))`,
  cast: (t, x, _, ty) => `SELECT 1 FROM ${t} WHERE id = 99 AND c = CAST(${x} AS ${ty})`,
  "update where": (t, x) => `UPDATE ${t} SET o = c WHERE id = 99 AND c = ${x}`,
  delete: (t, x) => `DELETE FROM ${t} WHERE id = 99 AND c = ${x}`,
  view: (t, x) => `CREATE VIEW made AS SELECT id FROM ${t} WHERE c = ${x}`,
  check: (_, x, _g, ty) => `CREATE TABLE made (c ${ty} CHECK (c <> ${x}))`,
};
const VALUES: Readonly<Record<string, Form>> = {
  coalesce: (t, x) => `SELECT COALESCE(c, ${x}) FROM ${t} WHERE id = 99`,
  "case result": (t, x) => `SELECT CASE WHEN id = 99 THEN c ELSE ${x} END FROM ${t} WHERE id = 99`,
  "cast in a branch": (t, x, g, ty) =>
    `SELECT CASE WHEN id = 1 THEN ${g}::${ty} ELSE ${x}::${ty} END FROM ${t} WHERE id = 1`,
  union: (t, x) => `SELECT c FROM ${t} WHERE id = 99 UNION ALL SELECT ${x} FROM ${t} WHERE id = 99`,
  values: (_, x, g, ty) => `SELECT 1 FROM (VALUES (${g}::${ty}), (${x})) q (v) LIMIT 0`,
  "insert select": (t, x) => `INSERT INTO ${t} SELECT 5, ${x} FROM ${t} WHERE id = 99`,
  update: (t, x) => `UPDATE ${t} SET c = ${x} WHERE id = 99`,
  merge: (t, x) =>
    `MERGE INTO ${t} a USING ${t} b ON a.id = b.id AND a.id = 99
     WHEN MATCHED THEN UPDATE SET c = ${x}`,
  default: (_, x, _g, ty) => `CREATE TABLE made (c ${ty} DEFAULT ${x})`,
};

/** What the engine refuses (0A000) whatever the literal is; each is a gap of its own. */
const REFUSED = (name: string, form: string): boolean =>
  // An enum has no comparison in the executor.
  (name === "mood" && Object.hasOwn(COMPARED, form)) || (name === "iv" && form === "nullif");
/** A statement whose refusal has nothing to do with the literal: `integer[] = integer[]` members. */
const NOT_ASKED = (name: string, form: string): boolean =>
  (name === "ints" || name === "texts") &&
  ["any", "any column", "null any", "null all"].includes(form);

let pg: PGlite;
let db: MinnowDatabaseClient;
beforeAll(async () => {
  pg = new PGlite();
  const fixture = await publicOwner({ capBytes: 256 * 1024 * 1024 });
  db = new MinnowDatabaseClient(fixture.client, { ready: Promise.resolve() });
  await pg.waitReady;
  const setup = ["CREATE TYPE mood AS ENUM ('a', 'b')"];
  for (const [name, { type, good }] of Object.entries(TYPES))
    setup.push(
      `CREATE TABLE t_${name} (id int PRIMARY KEY, c ${type}, o ${type})`,
      `INSERT INTO t_${name} VALUES (1, NULL, ${good}), (2, ${good}, NULL)`,
    );
  for (const sql of setup) {
    await pg.exec(sql);
    await db.execute(sql);
  }
}, 60_000);
afterAll(async () => {
  await db.close();
  await pg.close();
});

const failure = (error: unknown): string => {
  const { sqlState, code, message } = error as {
    sqlState?: string;
    code?: string;
    message: string;
  };
  return `${sqlState ?? code ?? "untyped"} ${message}`;
};

it.each(Object.keys(TYPES))("checks a literal of %s where no row reaches it", async (name) => {
  const { type, good, bad } = need(TYPES[name]);
  const seen = { refused: 0, accepted: 0 };
  for (const [form, make] of Object.entries({ ...COMPARED, ...VALUES })) {
    if (NOT_ASKED(name, form)) continue;
    for (const literal of [good, ...bad]) {
      const sql = make(`t_${name}`, literal, good, type);
      await pg.exec("BEGIN");
      const expected = await pg.query(sql).then(() => "accepted", failure);
      await pg.exec("ROLLBACK");
      const actual = await db.execute(sql).then(() => "accepted", failure);
      if (actual === "accepted" && sql.startsWith("CREATE"))
        await db.execute(sql.startsWith("CREATE VIEW") ? "DROP VIEW made" : "DROP TABLE made");
      if (REFUSED(name, form) && actual.startsWith("0A000")) continue;
      expect(actual.slice(0, 5), `${sql}\nours: ${actual}\nPostgreSQL: ${expected}`).toBe(
        expected.slice(0, 5),
      );
      seen[expected === "accepted" ? "accepted" : "refused"] += 1;
    }
  }
  // A malformed literal is refused in nearly every form (a NULL IN keeps it text), a good one is not.
  expect(seen.refused).toBeGreaterThan(0);
  expect(seen.accepted).toBeGreaterThan(5);
});
