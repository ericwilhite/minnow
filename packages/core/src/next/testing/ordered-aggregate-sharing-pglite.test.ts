/**
 * Several ordered aggregates over the same groups, against PostgreSQL (PGlite). Calls with one
 * ORDER BY share the sort by group (exec/agg/json.ts `sharedOrder`); the others sort by
 * themselves. The combination may not change any call's value: PostgreSQL is the authority for the
 * ordered calls, and a call that takes its rows as they come must give what it gives alone.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, ORDERED_AGGREGATE_SHARING_REACH } from "../../testing/reach.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

/** Every order is total (`i` is unique), so PostgreSQL's result is defined. */
const ORDERS = [
  "i",
  "i DESC",
  "w, i",
  "w DESC NULLS LAST, i",
  "w DESC NULLS FIRST, i",
  'w COLLATE "C" DESC NULLS FIRST, i DESC',
  "f, i DESC",
] as const;
const ORDERED = {
  string_agg: (order: string) => `string_agg(w, ',' ORDER BY ${order})`,
  "string_agg by row": (order: string) => `string_agg(w, i::text ORDER BY ${order})`,
  "array_agg integer": (order: string) => `array_agg(i ORDER BY ${order})::text`,
  "array_agg text": (order: string) => `array_agg(w ORDER BY ${order})::text`,
  json_agg: (order: string) => `json_agg(w ORDER BY ${order})::text`,
  jsonb_agg: (order: string) => `jsonb_agg(i ORDER BY ${order})::text`,
  "jsonb_object_agg, last key wins": (order: string) =>
    `jsonb_object_agg(i % 3, i ORDER BY ${order})::text`,
  filtered: (order: string) => `string_agg(w, '-' ORDER BY ${order}) FILTER (WHERE i % 2 = 0)`,
  distinct: () => "string_agg(DISTINCT w, ',' ORDER BY w)",
} as const;
type Ordered = keyof typeof ORDERED;
const PLAIN = ["count(*)", "count(w)", "sum(i)", "max(w)", "count(DISTINCT w)"] as const;
type State = (typeof ORDERED_AGGREGATE_SHARING_REACH)[number];

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  core = await new StorageCore(64).open();
  for (const statement of [
    "CREATE TABLE t(i INT PRIMARY KEY, g INT, h TEXT, w TEXT, f DOUBLE PRECISION)",
    // `f` sums to different doubles in different orders.
    `INSERT INTO t SELECT i, CASE WHEN i % 13 = 0 THEN NULL ELSE i % 7 END, 'h' || i % 2,
       CASE WHEN i % 11 = 0 THEN NULL ELSE 'w' || (i * 37) % 23 END,
       CASE i % 3 WHEN 0 THEN 1e16 WHEN 1 THEN -1e16 ELSE i * 0.1 END
     FROM generate_series(1, 300) AS s(i)`,
  ]) {
    await pg.exec(statement);
    await core.execute(statement);
  }
}, 120_000);
afterAll(async () => {
  await core.close();
  await pg.close();
});

async function rows(sql: string): Promise<unknown[][]> {
  const result = await core.execute(sql);
  if (!("batches" in result)) throw new Error(`no rows: ${sql}`);
  return oracleRows(result).map((row) =>
    Object.values(row).map((value) => (typeof value === "bigint" ? Number(value) : value)),
  );
}

it.each(seedsFor("next-ordered-aggregate-sharing", [0x0a66, 0x0a67]))(
  "gives PostgreSQL's values in any combination (seed %i)",
  async (seed) => {
    const reach = createReach<State>("ordered aggregate sharing", ORDERED_AGGREGATE_SHARING_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.record({
            call: fc.constantFrom(...(Object.keys(ORDERED) as Ordered[])),
            order: fc.nat(ORDERS.length - 1),
          }),
          { minLength: 1, maxLength: 3 },
        ),
        fc.boolean(),
        fc.option(fc.constantFrom(...PLAIN)),
        fc.constantFrom("", "g", "g, h"),
        async (calls, sameOrder, plain, keys) => {
          reach.beginHistory();
          const orders = calls.map(({ order }) => (sameOrder ? (calls[0]?.order ?? 0) : order));
          const list = calls.map(({ call }, c) => ORDERED[call](ORDERS[orders[c] ?? 0] ?? "i"));
          if (plain !== null) list.push(plain);
          const sql = `SELECT ${[...(keys === "" ? [] : [keys]), ...list.map((sql, c) => `${sql} AS a${String(c)}`)].join(", ")}
            FROM t WHERE i <= 200 ${keys === "" ? "" : `GROUP BY ${keys} ORDER BY ${keys}`}`;
          const expected = (await pg.query<Record<string, unknown>>(sql)).rows.map((row) =>
            Object.values(row),
          );
          expect(await rows(sql), sql).toEqual(expected);
          for (const { call } of calls) reach.reach(call);
          reach.reach(keys === "" ? "one group" : keys === "g" ? "one key" : "two keys");
          if (calls.length > 1)
            reach.reach(new Set(orders).size === 1 ? "one shared order" : "different orders");
          if (plain !== null) reach.reach("a call without an order");
        },
      ),
      { seed, numRuns: 120 },
    );
    reach.assertReached();
  },
  240_000,
);

it.each(["sum(f)", "avg(f)", "string_agg(w, ',')", "array_agg(i)", "json_agg(i)::text"])(
  "%s keeps its value beside an ordered call",
  async (call) => {
    const alone = await rows(`SELECT g, ${call} AS a FROM t GROUP BY g ORDER BY g`);
    const beside = await rows(
      `SELECT g, ${call} AS a, string_agg(w, ',' ORDER BY i DESC) AS b, array_agg(i ORDER BY i DESC) AS c
       FROM t GROUP BY g ORDER BY g`,
    );
    // An ordinary sum runs in the hash aggregation alone and as a sibling here; both read the
    // rows in input order.
    expect(beside.map((row) => row.slice(0, 2))).toEqual(alone);
  },
);
