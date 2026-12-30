/** PostgreSQL REL_18_STABLE pg_aggregate.dat and numeric.c: aggregate result type and value. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import {
  AGGREGATE_REGISTRY_GROUPING_CAST_REACH,
  AVG_GROUPING_INPUTS,
  AVG_GROUPING_PROJECTIONS,
  createReach,
  INTEGER_AVG_REACH,
  INTEGER_AVG_WINDOW_FRAMES,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { WindowOperator } from "../exec/window.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { required } from "../owner/result-values.js";
import { parseDate, parseTimestamp } from "../temporal.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { outputVector } from "./text-output-cases.test.fixture.js";

let pg: PGlite;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;
beforeAll(async () => {
  pg = await PGlite.create();
  await pg.exec("SET TimeZone = 'UTC'");
  owner = await publicOwner({ planCacheBytes: 0 });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  for (const [type, samples] of Object.entries(otherInput)) {
    const table = `registry_${type}`;
    const create = `CREATE TABLE ${table} (id integer PRIMARY KEY, k integer, x ${type})`;
    await db.execute(create);
    await pg.exec(create);
    const [a, b] = samples;
    const native = required(owner.core.harness.path.catalog.tableByName(table));
    const encoder = new TextEncoder();
    for (const [id, x] of [a, b, a, null, b, b, a, b, null, a].entries()) {
      const k = id % 5 < 3 ? 0 : 1;
      // Several SQL input functions are still refused. Seed the real store with their
      // typed values, then exercise only the public SELECT API.
      const value =
        x === null || typeof x === "boolean"
          ? x
          : type === "date"
            ? parseDate(x)
            : type === "timestamp" || type === "timestamptz"
              ? required(parseTimestamp(x))
              : type === "time"
                ? BigInt(Number(x.slice(0, 2)) * 3600 + 660) * 1_000_000n
                : type === "interval"
                  ? { months: 0, days: 0, micros: BigInt(x.slice(0, 1)) * 3_600_000_000n }
                  : type === "uuid"
                    ? Uint8Array.from({ length: 16 }, (_, i) => (i === 15 ? Number(x.at(-1)) : 0))
                    : encoder.encode(x);
      await owner.core.insertVectors(native, {
        length: 1,
        selection: null,
        columns: [
          outputVector(required(native.columns[0]).type, id),
          outputVector(required(native.columns[1]).type, k),
          outputVector(required(native.columns[2]).type, value),
        ],
      });
      await pg.query(`INSERT INTO ${table} VALUES($1,$2,$3::text::${type})`, [id, k, x]);
    }
  }
});
afterAll(async () => {
  await Promise.all([pg.close(), owner.close()]);
});

async function compare(sql: string, ordering: string) {
  await pg.exec(
    `DROP VIEW IF EXISTS aggregate_answer; CREATE TEMP VIEW aggregate_answer AS ${sql}`,
  );
  const types = (
    await pg.query<{ name: string; type: string }>(
      `SELECT attname AS name, format_type(atttypid, atttypmod) AS type FROM pg_attribute
       WHERE attrelid = 'aggregate_answer'::regclass AND attname LIKE 'a%' ORDER BY attnum`,
    )
  ).rows;
  const actual = await db.query(sql);
  expect(
    actual.columns
      .filter(({ name }) => name.startsWith("a"))
      .map(({ name, sqlType }) => ({ name, type: sqlType })),
    sql,
  ).toEqual(types);
  // Compare NUMERIC's exact coefficient AND its display scale, not its JS number conversion.
  const text = `SELECT ${types.map(({ name }) => `${name}::text`).join(",")} FROM (${sql}) answer ORDER BY ${ordering}`;
  const expected = (await pg.query(text, [], { rowMode: "array" })).rows;
  expect((await db.query(text)).tuples(), sql).toEqual(expected);
}

const SAFE = BigInt(Number.MAX_SAFE_INTEGER);

const frames = {
  "whole partition": "PARTITION BY k",
  "running ROWS": "PARTITION BY k ORDER BY id ROWS UNBOUNDED PRECEDING",
  "running RANGE": "PARTITION BY k ORDER BY peer",
  "moving ROWS": "PARTITION BY k ORDER BY id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW",
  "moving RANGE": "PARTITION BY k ORDER BY peer RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING",
  "moving GROUPS":
    "PARTITION BY k ORDER BY peer GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING EXCLUDE TIES",
} as const;

for (const seed of seedsFor("aggregate-result", [47049, 47050]))
  it(`matches grouped and window integer AVG types and values, seed ${String(seed)}`, async () => {
    const reach = createReach("integer AVG", INTEGER_AVG_REACH);
    // Only lower the test partition threshold; run SQL through the ordinary planner and both
    // real executors. Assert the actual route rather than inferring it from that threshold.
    let streamRows = 1000;
    const actors = new Set<WindowOperator>();
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const push = WindowOperator.prototype.push;
    const spy = vi.spyOn(WindowOperator.prototype, "push").mockImplementation(function (
      this: WindowOperator,
      ...args
    ) {
      Object.assign(this.spec, { streamRows });
      actors.add(this);
      return push.apply(this, args);
    });
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.bigInt({ min: (1n << 53n) + 1n, max: (1n << 62n) - 1n }),
          fc.integer({ min: 3, max: 32767 }),
          fc.integer({ min: 32768, max: 2147483647 }),
          fc.integer({ min: 1, max: 80 }),
          async (big, small, integer, delta) => {
            reach.beginHistory();
            for (const [type, magnitude] of [
              ["smallint", BigInt(small)],
              ["integer", BigInt(integer)],
              ["bigint", big],
            ] as const) {
              const wide = (1n << 62n) + (magnitude & ~1n);
              const partitions = [
                [magnitude, magnitude - 2n],
                [magnitude, -magnitude, -BigInt(delta), null],
                [null, null],
                ...(type === "bigint"
                  ? [
                      [-5_000_000_000_000_000n, 5_000_000_000_000_000n, 5_000_000_000_000_001n, 0n],
                      [wide, wide + 1n, null, null, null, -wide, -wide - 1n],
                      // Every running total is a safe integer; differences of two are not.
                      [-SAFE, SAFE, SAFE - BigInt(delta), null, -SAFE, BigInt(delta)],
                    ]
                  : []),
              ];
              let id = 0;
              const input = `(VALUES ${partitions.flatMap((rows, k) => rows.map((x, i) => `(${[id++, k, Math.floor(i / 2)].join(",")},${x === null ? "NULL" : `'${String(x)}'`}::${type})`)).join(",")}) t(id,k,peer,x)`;
              await compare(
                `SELECT k, avg(x) AS a, sum(x) AS a_sum, count(x) AS a_count, avg(DISTINCT x) AS a_distinct,
                 avg(x) FILTER (WHERE peer = 0) AS a_filter FROM ${input} GROUP BY k`,
                "k",
              );
              reach.reach(`grouped ${type}`);
              for (const route of ["resident", "streamed"] as const) {
                streamRows = route === "streamed" ? 1 : 1000;
                for (const frame of INTEGER_AVG_WINDOW_FRAMES) {
                  actors.clear();
                  await compare(
                    `SELECT id, avg(x) OVER (${frames[frame]}) AS a, sum(x) OVER (${frames[frame]}) AS a_sum
                     FROM ${input}`,
                    "id",
                  );
                  expect(actors.size).toBeGreaterThan(0);
                  for (const actor of actors) {
                    const { streamedPartitions, partitions } = actor.profile;
                    expect(partitions).toBeGreaterThan(0);
                    expect(streamedPartitions).toBe(route === "streamed" ? partitions : 0);
                  }
                  reach.reach(`${route} ${type} ${frame}`);
                  if (type === "bigint" && frame === "moving ROWS")
                    reach.reach(`${route} wide frame empties and refills`);
                }
              }
            }
            reach.reach("beyond 2^53");
            reach.reach("mixed signs");
            reach.reach("all NULL");
          },
        ),
        { seed, numRuns: 12, endOnFailure: true },
      );
      reach.assertReached();
    } finally {
      spy.mockRestore();
    }
  }, 60_000);

/** SQL-callable overloads that the 1.0 executor runs. Interval arithmetic/order, non-numeric
 * ordered sets, BYTEA SQL types and nested array_agg are not in that surface. */
const numeric = ["smallint", "integer", "bigint", "real", "double precision", "numeric"] as const;
const registryTypes = [
  ...numeric,
  "boolean",
  "text",
  "date",
  "time",
  "timestamp",
  "timestamptz",
  "interval",
  "uuid",
  "json",
  "jsonb",
] as const;
type RegistryType = (typeof registryTypes)[number];
const otherInput: Partial<Record<RegistryType, readonly [string | boolean, string | boolean]>> = {
  boolean: [true, false],
  text: ["first", "last"],
  date: ["2001-01-01", "2001-01-03"],
  time: ["12:11:00", "13:11:00"],
  timestamp: ["2001-01-01 12:11:00", "2001-01-02 12:11:00"],
  timestamptz: ["2001-01-01 12:11:00+00", "2001-01-02 12:11:00+00"],
  interval: ["1 hour", "2 hours"],
  uuid: ["00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"],
  json: ['{"a":1}', "[2]"],
  jsonb: ['{"a":1}', "[2]"],
};

for (const seed of seedsFor("aggregate-registry", [47049, 47050]))
  it(`matches grouped aggregate registry signatures and values, seed ${String(seed)}`, async () => {
    const reach = createReach("aggregate registry", [
      ...registryTypes,
      ...AGGREGATE_REGISTRY_GROUPING_CAST_REACH,
    ]);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 1, max: 1000 }),
        fc.boolean(),
        async (magnitude, reverse) => {
          reach.beginHistory();
          const signed = reverse ? -magnitude : magnitude;
          const populated = `(VALUES (0,${String(signed)}), (0,${String(1 - signed)}),
            (1,${String(signed + 5)}), (2,NULL)) t(k,x)`;
          const projections = {
            cast: "avg(x)::text",
            "coalesce numeric": "COALESCE(avg(x), 0)::text",
            "coalesce text": "COALESCE(avg(x)::text, 'n/a')",
            "is null": "avg(x)::text IS NULL",
            arithmetic: "(avg(x) + 1)::text",
            "having count": "avg(x)::text",
            "having avg": "avg(x)::text",
          } as const;
          for (const shape of AVG_GROUPING_PROJECTIONS) {
            const having =
              shape === "having count"
                ? "HAVING count(*) > 0"
                : shape === "having avg"
                  ? "HAVING avg(x) > 0"
                  : "";
            for (const input of AVG_GROUPING_INPUTS) {
              const source = input === "empty" ? "(SELECT 0 AS k, 0 AS x LIMIT 0) t" : populated;
              const where = input === "where false" ? "WHERE false" : "";
              const sql = `SELECT k, ${projections[shape]} AS a FROM ${source}
                ${where} GROUP BY GROUPING SETS ((k), ()) ${having} ORDER BY k`;
              const expected = (await pg.query(sql, [], { rowMode: "array" })).rows;
              await expect(
                db.query(sql).then((result) => result.tuples()),
                sql,
              ).resolves.toEqual(expected);
              reach.reach(`${shape} over ${input}`);
            }
          }
          for (const type of registryTypes) {
            const samples = [
              `(${String(magnitude)})::${type}`,
              `(${String(-magnitude + 1)})::${type}`,
              `NULL::${type}`,
            ] as const;
            const first = samples[reverse ? 1 : 0];
            const second = samples[reverse ? 0 : 1];
            const missing = samples[2];
            const input =
              type in otherInput
                ? `(SELECT id % 5 AS id,k,x FROM registry_${type} WHERE id ${reverse ? ">=" : "<"} 5) t`
                : `(VALUES(0,0,${first}),(1,0,${second}),(2,0,${first}),(3,1,${missing}),(4,1,${second})) t(id,k,x)`;
            const ordinary = ["count(*)", "count(x)"];
            const retaining =
              type === "time" || type === "uuid"
                ? []
                : [
                    "json_agg(x ORDER BY id)",
                    "jsonb_agg(x ORDER BY id)",
                    "json_object_agg(id,x ORDER BY id)",
                    "jsonb_object_agg(id,x ORDER BY id)",
                  ];
            const ordered: string[] = [];
            if (type !== "json" && type !== "jsonb") retaining.push("array_agg(x ORDER BY id)");
            if (type in otherInput) {
              // Grouped Boolean aggregates already mishandle NULLs on main. Exercise their
              // signatures and non-NULL transitions without folding that fix into integer AVG.
              if (type === "boolean")
                ordinary.push("bool_and(coalesce(x, true))", "bool_or(coalesce(x, false))");
              if (type === "text") retaining.push("string_agg(x, ',' ORDER BY id)");
              if (["text", "date", "time", "timestamp", "timestamptz"].includes(type))
                ordinary.push("min(x)", "max(x)");
            } else {
              ordinary.push("sum(x)", "avg(x)", "min(x)", "max(x)");
              ordered.push(
                "percentile_cont(0.5) WITHIN GROUP (ORDER BY x)",
                "percentile_disc(0.5) WITHIN GROUP (ORDER BY x)",
                "mode() WITHIN GROUP (ORDER BY x)",
              );
            }
            // Ordered-set and retaining implementations have separate supported query shapes.
            for (const calls of [ordinary, retaining, ordered]) {
              if (calls.length === 0) continue;
              const expressions = calls.map((call, i) => `${call} AS a${String(i)}`).join(",");
              const sql = `SELECT k, ${expressions} FROM ${input} GROUP BY k`;
              try {
                await compare(sql, "k");
              } catch (error) {
                throw new Error(sql, { cause: error });
              }
            }
            reach.reach(type);
          }
        },
      ),
      { seed, numRuns: 6, endOnFailure: true },
    );
    reach.assertReached();
  }, 60_000);
