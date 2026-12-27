/**
 * JSON_OBJECT with pairs written `k VALUE v` and `k: v`, against PGlite.
 *
 * Law (PostgreSQL documentation, 9.16.1, and `json_name_and_value` in gram.y): both spellings mean
 * the same, one call may mix them, a colon takes any expression before it, and VALUE one without
 * operators outside parentheses. KEY and VALUE can be names of columns.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { sqlStateOf } from "./sql-assert.test-support.js";

const SETUP = [
  "CREATE TABLE kv (key TEXT PRIMARY KEY, value INTEGER)",
  "INSERT INTO kv VALUES ('a', 1), ('b', NULL), ('c', 3)",
];

interface Pair {
  readonly key: string;
  readonly colon: string | null;
  readonly value: string | readonly Pair[];
}
/** Keys that can stand before VALUE and before a colon. */
const KEYS = ["'k'", "key", "kv.key", '"key"', "(key || 'x')", "7", "upper(key)"];
/** Keys that need the colon. */
const OPERATOR_KEYS = ["key || 'x'", "'k' || key", "key::text", "value + 1", "- 1"];
const VALUES = [
  ...["value", "key", "kv.value", "NULL", "-1", "value::text", "value IS NULL", "'a:b'"],
  ...["(SELECT max(value) FROM kv)", "CASE WHEN key = 'a' THEN value END", "1 + value * 2"],
];
const pairs = (depth: number): fc.Arbitrary<readonly Pair[]> => {
  const plain = fc.constantFrom(...VALUES);
  const value: fc.Arbitrary<Pair["value"]> =
    depth === 0 ? plain : fc.oneof({ weight: 4, arbitrary: plain }, pairs(depth - 1));
  const colon = fc.constantFrom(":", ": ", " : ");
  const pair: fc.Arbitrary<Pair> = fc.oneof(
    fc.record({
      key: fc.constantFrom(...KEYS),
      colon: fc.option(colon, { nil: null }),
      value,
    }),
    fc.record({ key: fc.constantFrom(...OPERATOR_KEYS), colon, value }),
  );
  return fc.array(pair, { minLength: 1, maxLength: 3 });
};
const written = (all: readonly Pair[]): string =>
  `JSON_OBJECT(${all
    .map(({ key, colon, value }) => {
      const right = typeof value === "string" ? value : written(value);
      return `${key}${colon ?? " VALUE "}${right}`;
    })
    .join(", ")})`;

describe("JSON_OBJECT pairs against PGlite", () => {
  let pg: PGlite;
  let db: MinnowDatabase;
  beforeAll(async () => {
    pg = new PGlite();
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    for (const sql of SETUP) {
      await pg.exec(sql);
      await db.execute(sql);
    }
  });
  afterAll(async () => {
    await db.close();
    await pg.close();
  });

  /** The rows, or the refusal. */
  const outcomes = (sql: string): Promise<readonly unknown[]> =>
    Promise.all([
      pg.query<{ j: unknown }>(sql).then(
        (result) => result.rows.map((row) => row.j),
        (error: unknown) => sqlStateOf(error),
      ),
      db.query(sql).then(
        (result) => result.rows().map((row) => (row as { j: unknown }).j),
        (error: unknown) => sqlStateOf(error),
      ),
    ]);

  it.each(seedsFor("json-object-pairs-pglite", [0x7811]))(
    "reads both spellings as PostgreSQL does (seed %i)",
    async (seed) => {
      const reach = createReach("JSON_OBJECT pairs", [
        ...["a colon", "VALUE", "both in one call", "a call in a call"],
        ...["a column named key before a colon", "a column named key before VALUE"],
        "a key with an operator",
      ]);
      const note = (all: readonly Pair[]): void => {
        const colons = all.filter(({ colon }) => colon !== null).length;
        if (colons > 0) reach.reach("a colon");
        if (colons < all.length) reach.reach("VALUE");
        if (colons > 0 && colons < all.length) reach.reach("both in one call");
        for (const { key, colon, value } of all) {
          if (key === "key")
            reach.reach(`a column named key before ${colon === null ? "VALUE" : "a colon"}`);
          if (OPERATOR_KEYS.includes(key)) reach.reach("a key with an operator");
          if (typeof value !== "string") {
            reach.reach("a call in a call");
            note(value);
          }
        }
      };
      await fc.assert(
        fc.asyncProperty(pairs(2), async (all) => {
          reach.beginHistory();
          const sql = `SELECT CAST(${written(all)} AS TEXT) AS j FROM kv ORDER BY key`;
          const [expected, actual] = await outcomes(sql);
          expect(actual, sql).toEqual(expected);
          if (Array.isArray(expected)) note(all);
        }),
        { seed, numRuns: 150 },
      );
      reach.assertReached();
    },
  );

  it.each([
    "JSON_OBJECT(key: )",
    "JSON_OBJECT(: 1)",
    "JSON_OBJECT('a': 1, 'b')",
    "JSON_OBJECT('a': 1 'b': 2)",
    "JSON_OBJECT('a': 'b': 'c')",
    "JSON_OBJECT('a' := 1)",
    "JSON_BUILD_OBJECT('a': 1)",
    "upper('a': 'b')",
    "1 : 2",
    ":name",
  ])("refuses %s as a syntax error", async (expression) => {
    expect(await outcomes(`SELECT ${expression} AS j FROM kv`)).toEqual(["42601", "42601"]);
  });

  it("refuses a NULL key", async () => {
    expect(await outcomes("SELECT JSON_OBJECT(value: key) AS j FROM kv")).toEqual([
      "22004",
      "22004",
    ]);
  });

  it("reads the standard's KEY, which PostgreSQL does not have", async () => {
    const result = await db.query(
      `SELECT CAST(JSON_OBJECT(KEY 'a' VALUE 1, KEY value VALUE key, KEY key VALUE value) AS TEXT) AS j
       FROM kv WHERE key = 'a'`,
    );
    expect(result.rows()).toEqual([{ j: `{"a" : 1, "1" : "a", "a" : 1}` }]);
  });
});
