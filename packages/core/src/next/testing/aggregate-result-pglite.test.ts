/** PostgreSQL REL_18_STABLE pg_aggregate.dat and numeric.c: aggregate result type and value. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import {
  AGGREGATE_REGISTRY_GROUPING_CAST_REACH,
  AGGREGATE_REGISTRY_REACH,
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
  owner = await publicOwner({ planCacheBytes: 0 });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  for (const [type, samples] of Object.entries(otherInput)) {
    const table = registryTable(type);
    const create = `CREATE TABLE ${table} (id integer PRIMARY KEY, k integer, x ${type})`;
    await db.execute(create);
    await pg.exec(create);
    const [a, b] = samples;
    const native = required(owner.core.harness.path.catalog.tableByName(table));
    const encoder = new TextEncoder();
    for (const [id, x] of [a, b, a, null, b, null, b, a, b, null, a, null].entries()) {
      const k = id % 6 < 3 ? 0 : id % 6 < 5 ? 1 : 2;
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

async function compare(
  sql: string,
  ordering: string,
  knownGaps: Readonly<Record<string, { pg: string; minnow: string }>> = {},
) {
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
  ).toEqual(
    types.map(({ name, type }) => {
      const gap = knownGaps[name];
      if (gap === undefined) return { name, type };
      expect(type, sql).toBe(gap.pg);
      return { name, type: gap.minnow };
    }),
  );
  // Compare NUMERIC's exact coefficient AND its display scale, not its JS number conversion.
  const text = `SELECT ${types.map(({ name }) => `${name}::text`).join(",")} FROM (${sql}) answer ORDER BY ${ordering}`;
  const expected = (await pg.query(text, [], { rowMode: "array" })).rows;
  expect((await db.query(text)).tuples(), sql).toEqual(expected);
}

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
              const partitions = [
                [magnitude, magnitude - 2n],
                [magnitude, -magnitude, -BigInt(delta), null],
                [null, null],
                ...(type === "bigint"
                  ? [[-5_000_000_000_000_000n, 5_000_000_000_000_000n, 5_000_000_000_000_001n, 0n]]
                  : []),
              ];
              let id = 0;
              const input = `(VALUES ${partitions.flatMap((rows, k) => rows.map((x, i) => `(${[id++, k, Math.floor(i / 2)].join(",")},${x === null ? "NULL" : `'${String(x)}'`}::${type})`)).join(",")}) t(id,k,peer,x)`;
              await compare(
                `SELECT k, avg(x) AS a, sum(x) AS a_sum, count(x) AS a_count FROM ${input} GROUP BY k`,
                "k",
              );
              reach.reach(`grouped ${type}`);
              for (const route of ["resident", "streamed"] as const) {
                streamRows = route === "streamed" ? 1 : 1000;
                for (const frame of INTEGER_AVG_WINDOW_FRAMES) {
                  actors.clear();
                  await compare(
                    `SELECT id, avg(x) OVER (${frames[frame]}) AS a FROM ${input}`,
                    "id",
                  );
                  expect(actors.size).toBeGreaterThan(0);
                  for (const actor of actors) {
                    const { streamedPartitions, partitions } = actor.profile;
                    expect(partitions).toBeGreaterThan(0);
                    expect(streamedPartitions).toBe(route === "streamed" ? partitions : 0);
                  }
                  reach.reach(`${route} ${type} ${frame}`);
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
  "numeric(9,2)",
  "boolean",
  "text",
  "varchar(5)",
  "char(5)",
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
  "varchar(5)": ["first", "lasts"],
  "char(5)": ["first", "lasts"],
  date: ["2001-01-01", "2001-01-03"],
  time: ["12:11:00", "13:11:00"],
  timestamp: ["2001-01-01 12:11:00", "2001-01-02 12:11:00"],
  timestamptz: ["2001-01-01 12:11:00+00", "2001-01-02 12:11:00+00"],
  interval: ["1 hour", "2 hours"],
  uuid: ["00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"],
  json: ['{"a":1}', "[2]"],
  jsonb: ['{"a":1}', "[2]"],
};

const registryTable = (type: string) => `registry_${type.replace(/\W/g, "_")}`;

for (const seed of seedsFor("aggregate-registry", [47049, 47050]))
  it(`matches grouped and window aggregate registry signatures and values, seed ${String(seed)}`, async () => {
    const reach = createReach("aggregate registry", [
      ...registryTypes,
      ...AGGREGATE_REGISTRY_GROUPING_CAST_REACH,
      ...AGGREGATE_REGISTRY_REACH,
    ]);
    const integers = "(VALUES (1), (NULL::integer)) t(x)";
    // PG refuses ordered-set windows, unlike ordinary aggregates used as windows.
    await expect(
      pg.query(`SELECT mode() WITHIN GROUP (ORDER BY x) OVER () FROM ${integers}`),
    ).rejects.toMatchObject({ code: "0A000" });
    // These are existing Minnow refusals, not PostgreSQL restrictions.
    for (const [sql, refusal] of [
      [`SELECT array_agg(x) OVER () FROM ${integers}`, /window use is not supported/i],
      [`SELECT jsonb_agg(x) OVER () FROM ${integers}`, /window use is not supported/i],
      [
        `SELECT string_agg(x, ',') OVER () FROM ${registryTable("varchar(5)")}`,
        /window use is not supported/i,
      ],
      [`SELECT min(x::numeric(9,2)) OVER () FROM ${integers}`, /window min over decimal/i],
      [
        `SELECT mode() WITHIN GROUP (ORDER BY x) FROM ${registryTable("char(5)")}`,
        /non-numeric ordered-set input/i,
      ],
    ] as const) {
      await expect(pg.query(sql)).resolves.toBeDefined();
      await expect(db.query(sql)).rejects.toThrow(refusal);
    }
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 2, max: 1000 }),
        fc.bigInt({ min: (1n << 53n) + 1n, max: (1n << 54n) - 1n }),
        fc.boolean(),
        async (magnitude, large, reverse) => {
          reach.beginHistory();
          for (const shape of AGGREGATE_REGISTRY_GROUPING_CAST_REACH) {
            const where = shape === "empty grouping sets cast" ? " WHERE false" : "";
            const signed = reverse ? -magnitude : magnitude;
            const sql = `SELECT k, avg(x)::text AS a
              FROM (VALUES (0,${String(signed)}), (0,${String(1 - signed)}),
                (1,${String(signed + 5)}), (2,NULL)) t(k,x)
              ${where} GROUP BY GROUPING SETS ((k), ()) ORDER BY k`;
            const expected = (await pg.query(sql, [], { rowMode: "array" })).rows;
            await expect(
              db.query(sql).then((result) => result.tuples()),
              sql,
            ).resolves.toEqual(expected);
            reach.reach(shape);
          }
          for (const type of registryTypes) {
            const value = type === "bigint" ? large : BigInt(magnitude);
            const literal = (n: bigint) =>
              type === "bigint" ? `'${String(n)}'` : `(${String(n)})`;
            const samples = [
              `${literal(value)}::${type}`,
              `${literal(1n - value)}::${type}`,
              `NULL::${type}`,
            ] as const;
            const first = samples[reverse ? 1 : 0];
            const second = samples[reverse ? 0 : 1];
            const missing = samples[2];
            const input =
              type in otherInput
                ? `(SELECT id % 6 AS id,k,x FROM ${registryTable(type)} WHERE id ${reverse ? ">=" : "<"} 6) t`
                : `(SELECT id,k,x::${type} AS x FROM (VALUES(0,0,${first}),(1,0,${second}),
                  (2,0,${first}),(3,1,${missing}),(4,1,${second}),(5,2,${missing})) v(id,k,x)) t`;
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
            const width = type === "varchar(5)" || type === "char(5)";
            if (type !== "json" && type !== "jsonb" && !width)
              retaining.push("array_agg(x ORDER BY id)");
            if (type in otherInput) {
              if (type === "boolean") {
                ordinary.push("bool_and(x)", "bool_or(x)");
                const groups = `(VALUES(0,0,0,true),(1,0,1,NULL::boolean),
                  (2,1,0,false),(3,1,0,NULL::boolean),
                  (4,2,0,NULL::boolean),(5,2,1,NULL::boolean)) t(id,k,peer,x)`;
                const calls = `bool_and(x) AS a_and, bool_or(x) AS a_or, every(x) AS a_every`;
                await compare(
                  `SELECT k, ${calls} FROM ${groups} GROUP BY GROUPING SETS ((k),())`,
                  "k NULLS LAST",
                );
                await compare(`SELECT ${calls} FROM ${groups} WHERE false`, "a_and");
                await compare("SELECT bool_and(NULL) AS a, bool_or('true') AS a_or", "a");
                await compare(
                  "SELECT bool_and(NULL) OVER () AS a, every('true') FILTER (WHERE true) OVER () AS a_or",
                  "a",
                );
                for (const over of ["", " OVER ()"]) {
                  const sql = `SELECT bool_or('true'::text)${over}`;
                  await expect(pg.query(sql)).rejects.toMatchObject({ code: "42883" });
                  await expect(db.query(sql)).rejects.toMatchObject({ sqlState: "42883" });
                }
                await compareBooleanWindows(groups, calls);
                reach.reach("resident Boolean windows");
                reach.reach("streamed Boolean windows");
                reach.reach("empty Boolean frame");
              }
              if (type === "text" || width) retaining.push("string_agg(x, ',' ORDER BY id)");
              if (
                type === "varchar(5)" ||
                ["text", "date", "time", "timestamp", "timestamptz"].includes(type)
              )
                ordinary.push("min(x)", "max(x)");
              if (width) {
                // WIDTHLESS_VARCHAR_BPCHAR_TYPES: represent every real value and pin both
                // type names; until the base types exist, these results still have a typmod.
                const pg = type === "char(5)" ? "bpchar" : "character varying";
                const minnow = type === "char(5)" ? "character(5)" : "character varying(5)";
                await compare(
                  `SELECT k, array_agg(x ORDER BY id) AS a FROM ${input} GROUP BY k`,
                  "k",
                  {
                    a: { pg: `${pg}[]`, minnow: `${minnow}[]` },
                  },
                );
                if (type === "char(5)")
                  await compare(
                    `SELECT k, min(x) AS a_min, max(x) AS a_max FROM ${input} GROUP BY k`,
                    "k",
                    {
                      a_min: { pg, minnow },
                      a_max: { pg, minnow },
                    },
                  );
              }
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
              await compare(sql, "k");
              // An aggregate query still emits one row when its input has no rows.
              await compare(`SELECT ${expressions} FROM ${input} WHERE false`, "1");
            }
            const aliases = ordinary.map((call, i) => `${call} AS a${String(i)}`).join(",");
            await compare(
              `SELECT k, ${aliases} FROM ${input} GROUP BY GROUPING SETS ((k),())`,
              "k NULLS LAST",
            );
            // Native windows currently refuse decimal accumulators and variable-width extrema.
            // The ordinary supported signatures still compare above in those grouped forms.
            const window = ordinary
              .filter((call) =>
                type === "numeric" || type === "numeric(9,2)" || type === "text" || width
                  ? call.startsWith("count(")
                  : true,
              )
              .map((call, i) => `${call} OVER (PARTITION BY k) AS a${String(i)}`)
              .join(",");
            await compare(`SELECT id, ${window} FROM ${input}`, "id");
            reach.reach(type);
            if (type === "bigint") reach.reach("beyond 2^53 with mixed signs");
            if (type === "numeric(9,2)") reach.reach("numeric typmod");
            if (type === "varchar(5)") reach.reach("varchar typmod");
            if (type === "char(5)") reach.reach("bpchar typmod");
          }
          reach.reach("NULL-bearing group");
          reach.reach("all-NULL group");
          reach.reach("empty input");
          reach.reach("grand total");
        },
      ),
      { seed, numRuns: 6, endOnFailure: true },
    );
    reach.assertReached();
  }, 60_000);

async function compareBooleanWindows(input: string, calls: string) {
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
    for (streamRows of [1000, 1]) {
      for (const frame of [
        ...Object.values(frames),
        "PARTITION BY k ORDER BY id ROWS BETWEEN CURRENT ROW AND CURRENT ROW EXCLUDE CURRENT ROW",
      ]) {
        actors.clear();
        await compare(
          `SELECT id, ${calls.replaceAll("(x) AS", `(x) OVER (${frame}) AS`)} FROM ${input}`,
          "id",
        );
        expect(actors.size).toBeGreaterThan(0);
        for (const actor of actors) {
          const { streamedPartitions, partitions } = actor.profile;
          expect(partitions).toBeGreaterThan(0);
          expect(streamedPartitions).toBe(streamRows === 1 ? partitions : 0);
        }
      }
    }
  } finally {
    spy.mockRestore();
  }
}
