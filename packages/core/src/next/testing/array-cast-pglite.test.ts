/**
 * Casts to an array type, `x::T[]` and `CAST(x AS T[])`, against PostgreSQL (PGlite): over an ARRAY
 * constructor the cast is each member's (transformArrayExpr), so an empty constructor has a type.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  ARRAY_CAST_ELEMENTS,
  ARRAY_CAST_REACH,
  ARRAY_CAST_SOURCES,
  createReach,
} from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

type Element = (typeof ARRAY_CAST_ELEMENTS)[number];
type Answer = { rows: unknown[][] } | { error: unknown };

let pg: PGlite;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;
beforeAll(async () => {
  pg = await PGlite.create();
  owner = await publicOwner({ planCacheBytes: 0 });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  await both("CREATE TABLE t(id INT PRIMARY KEY, i INT, s TEXT)");
  await both("INSERT INTO t VALUES (1, 1, '1'), (2, 0, '0'), (3, NULL, NULL)");
}, 60_000);
afterAll(async () => {
  await Promise.all([pg.close(), owner.close()]);
});

const both = (sql: string) => Promise.all([pg.exec(sql), db.execute(sql)]);
const code = (error: unknown): unknown => {
  const { sqlState, code } = error as { sqlState?: unknown; code?: unknown };
  return sqlState ?? code;
};
const answer = (rows: Promise<unknown[][]>): Promise<Answer> =>
  rows.then(
    (found) => ({ rows: found }),
    (error: unknown) => ({ error: code(error) }),
  );
/** Minnow returns a BIGINT as a bigint, PGlite a small one as a number. */
const plain = (value: unknown): unknown =>
  typeof value === "bigint" ? Number(value) : Array.isArray(value) ? value.map(plain) : value;
async function compare(sql: string, parameters: unknown[] = []): Promise<Answer> {
  const [native, postgres] = await Promise.all([
    answer(
      db
        .query(sql, parameters as never)
        .then((result) => result.tuples().map((row) => plain(row) as unknown[])),
    ),
    answer(
      pg.query<unknown[]>(sql, parameters, { rowMode: "array" }).then((result) => result.rows),
    ),
  ]);
  expect(native, sql).toEqual(postgres);
  return postgres;
}

/** A member, quoted or as a constant, that the element type casts. */
function member(random: () => number, element: Element): string {
  const pick = Math.floor(random() * 6);
  if (pick === 0) return "NULL";
  if (pick === 1) return "'1'";
  if (pick === 2) return "'0'";
  if (element === "boolean") return pick === 3 ? "true" : "false";
  return ["7", "2.5", "-3"][pick - 3] ?? "7";
}

for (const seed of seedsFor("array-cast", [0xa77a, 0xa77b]))
  it(`matches PostgreSQL's array casts, seed ${String(seed)}`, async () => {
    const reach = createReach("array casts", ARRAY_CAST_REACH);
    let table = 0;
    await fc.assert(
      fc.asyncProperty(fc.integer(), async (rowSeed) => {
        reach.beginHistory();
        const random = mulberry32(rowSeed);
        for (const element of ARRAY_CAST_ELEMENTS) {
          const cast = (operand: string): string => {
            const type = `${element}${["[]", "[][]", "[3]"][Math.floor(random() * 3)] ?? "[]"}`;
            return random() < 0.5 ? `${operand}::${type}` : `CAST(${operand} AS ${type})`;
          };
          const members = Array.from({ length: 1 + Math.floor(random() * 4) }, () =>
            member(random, element),
          );
          const operands: Record<(typeof ARRAY_CAST_SOURCES)[number], string> = {
            constructor: `ARRAY[${members.join(", ")}]`,
            "empty constructor": "ARRAY[]",
            "nested constructor": `ARRAY[ARRAY[${members.join(", ")}], ARRAY[${[...members].reverse().join(", ")}]]`,
            "column members": `ARRAY[s, ${members.join(", ")}]`,
            "text literal": random() < 0.3 ? "'{}'" : "'{1, 0, NULL}'",
            "array column": `ARRAY[s, '1']::${element}[]`,
            parameter: "$1",
          };
          for (const source of ARRAY_CAST_SOURCES) {
            const array = cast(operands[source]);
            const parameters =
              source !== "parameter"
                ? []
                : [
                    element === "text"
                      ? ["1", null]
                      : element === "boolean"
                        ? [true, null]
                        : [1, null],
                  ];
            await compare(`SELECT id, ${array} AS a FROM t ORDER BY id`, parameters);
            for (const quantifier of ["ANY", "ALL"] as const) {
              const one = `CAST('1' AS ${element})`;
              const operator = ["=", "<>", ">="][Math.floor(random() * 3)] ?? "=";
              await compare(
                `SELECT id, ${one} ${operator} ${quantifier}(${array}) AS a,
                 CAST(NULL AS ${element}) ${operator} ${quantifier}(${array}) AS b FROM t ORDER BY id`,
                parameters,
              );
              await compare(
                `SELECT id FROM t WHERE CAST(s AS ${element}) ${operator} ${quantifier}(${array}) ORDER BY id`,
                parameters,
              );
              reach.reach(`${quantifier} over NULL operand`);
              if (source === "empty constructor") reach.reach(`${quantifier} over empty`);
              if (source === "parameter") reach.reach(`${quantifier} over parameter`);
              if (operands[source].includes("NULL")) reach.reach(`${quantifier} over NULL member`);
            }
            reach.reach(`${source} as ${element}[]`);
          }
          const bad = await compare(`SELECT ${cast("ARRAY['1', 'x']")} AS a`);
          expect("error" in bad).toBe(element !== "text");
          if ("error" in bad) reach.reach("refused");
          await compare(`SELECT x FROM unnest(${cast(operands.constructor)}) AS u(x)`);
          await compare(`SELECT x FROM unnest(${cast("ARRAY[]")}) AS u(x)`);
          reach.reach("unnested");
          const name = `stored${String(table++)}`;
          await both(
            `CREATE TABLE ${name}(id INT PRIMARY KEY, a ${element}[] DEFAULT ARRAY[]::${element}[])`,
          );
          await both(`INSERT INTO ${name}(id) VALUES (1)`);
          await both(`INSERT INTO ${name} VALUES (2, ${cast("ARRAY['1', NULL]")})`);
          await compare(`SELECT id, a, a::text AS b FROM ${name} ORDER BY id`);
          await both(`UPDATE ${name} SET a = ${cast("ARRAY[]")}`);
          await compare(`SELECT id, a FROM ${name} ORDER BY id`);
          await both(`DROP TABLE ${name}`);
          reach.reach("stored");
        }
      }),
      { seed, numRuns: 4, endOnFailure: true },
    );
    reach.assertReached();
  }, 120_000);

it("names the column after what is cast", async () => {
  for (const sql of [
    "SELECT array_agg(i ORDER BY i)::int[] FROM t",
    "SELECT ARRAY[1]::int[], ARRAY[]::text[] AS b",
  ])
    expect(
      (await db.query(sql)).columns.map(({ name }) => name),
      sql,
    ).toEqual((await pg.query(sql)).fields.map(({ name }) => name));
});

it("a cast list still looks its keys up", async () => {
  for (const array of ["ARRAY['1', '2']::int[]", "$1::int[]", "$1"]) {
    const plan = await db.explain(`SELECT i FROM t WHERE id = ANY(${array})`);
    expect(plan.text, array).toContain("keyLookup");
    expect(plan.text, array).not.toMatch(/\bscan\b/u);
  }
});

it("refuses what it does not cast", async () => {
  for (const sql of [
    "SELECT ARRAY[]",
    "SELECT ARRAY[]::int",
    "SELECT 5::int[]",
    "SELECT ARRAY['x']::int[]",
    "SELECT '{x}'::int[]",
    "SELECT '1'::int[]",
    "SELECT ARRAY[true]::date[]",
    "SELECT ARRAY[ARRAY[1], ARRAY[1, 2]]::text[]",
  ])
    expect(await compare(sql)).toHaveProperty("error");
  // PostgreSQL casts these; the engine says that it does not.
  for (const sql of ["SELECT ARRAY[]::json[]", "SELECT a::text[] FROM (SELECT ARRAY[1] AS a) q"])
    expect(await answer(db.query(sql).then((result) => result.tuples())), sql).toEqual({
      error: "0A000",
    });
});
