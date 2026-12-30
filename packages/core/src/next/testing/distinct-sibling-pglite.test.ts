/**
 * DISTINCT aggregates beside array_agg, string_agg and the JSON aggregates, against PostgreSQL
 * (PGlite), the authority: every scalar function, groups longer than a batch, and spilled sorts.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import {
  createReach,
  DISTINCT_SIBLING_REACH,
  DISTINCT_SIBLING_TYPES,
  DISTINCT_SIBLINGS,
} from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { SortOperator } from "../exec/sort.js";
import { Governor } from "../memory/governor.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

type Type = (typeof DISTINCT_SIBLING_TYPES)[number];
const AGGREGATES: Record<(typeof DISTINCT_SIBLINGS)[number], string> = {
  array_agg: "array_agg(id ORDER BY id DESC)",
  string_agg: "string_agg(id::text, ',' ORDER BY id)",
  json_agg: "json_agg(id ORDER BY id)::text",
  jsonb_object_agg: "jsonb_object_agg(id, id)::text",
};
const NUMERIC_CALLS = ["sum", "avg", "stddev_pop", "var_samp"];

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = await PGlite.create();
  core = await new StorageCore().open();
}, 60_000);
afterAll(async () => {
  await Promise.all([pg.close(), core.close()]);
});

async function write(sql: string): Promise<void> {
  await Promise.all([pg.exec(sql), core.execute(sql)]);
}
async function rowsOf(sql: string): Promise<unknown[]> {
  const result = await core.execute(sql);
  if (!("batches" in result)) throw new Error("Rows required");
  return oracleRows(result);
}
async function compare(sql: string): Promise<unknown[]> {
  const [actual, expected] = [await rowsOf(sql), (await pg.query(sql)).rows];
  expect(actual, sql.slice(0, 300)).toEqual(expected);
  expect(core.spill.bytesInUse).toBe(0);
  return expected;
}

/** A small domain, so most values repeat. Floats are quarters: their sums are exact. */
function value(type: Type, n: number): string {
  switch (type) {
    case "integer":
      return String(n * 1000 - 3000);
    case "bigint":
      return String(BigInt(n) * 1_000_000_000_000_000n);
    case "numeric":
      return `${String(n)}.${String(n)}0`;
    case "real":
    case "double precision":
      return String(n / 4 - 1);
    case "text":
      return ["", "a", "A", "ab", "汉", "é", "a b"][n % 7] ?? "";
    case "date":
      return `2024-02-0${String((n % 9) + 1)}`;
    case "jsonb":
      return [`{"a":1}`, `{"a": 1.0}`, "[]", "null", `"a"`][n % 5] ?? "null";
  }
}

for (const seed of seedsFor("distinct-sibling", [18181, 18182]))
  it(`DISTINCT beside array, text and JSON aggregates seed ${String(seed)}`, async () => {
    const reach = createReach("distinct sibling", DISTINCT_SIBLING_REACH);
    await fc.assert(
      fc.asyncProperty(fc.integer(), async (rowSeed) => {
        reach.beginHistory();
        const random = mulberry32(rowSeed);
        const pick = (n: number): number => Math.floor(random() * n);
        for (const type of DISTINCT_SIBLING_TYPES) {
          const sizes = [1, 2 + pick(9), 5, BATCH_ROWS + 1 + pick(BATCH_ROWS)];
          let id = 0;
          const rows = sizes.flatMap((size, k) =>
            Array.from({ length: size }, () => {
              const x = k === 2 || random() < 0.2 ? "NULL" : `'${value(type, pick(9))}'`;
              return `(${String(id++)}, ${String(k)}, ${x})`;
            }),
          );
          for (let at = rows.length - 1; at > 0; at--) {
            const other = pick(at + 1);
            [rows[at], rows[other]] = [rows[other] ?? "", rows[at] ?? ""];
          }
          const from = "samples";
          await write(`DROP TABLE IF EXISTS ${from}`);
          await write(`CREATE TABLE ${from}(id INT PRIMARY KEY, k INT, x ${type})`);
          for (let at = 0; at < rows.length; at += 1000)
            await write(`INSERT INTO ${from} VALUES ${rows.slice(at, at + 1000).join(", ")}`);
          const calls = [
            "count(DISTINCT x) AS n",
            "count(x) AS every",
            ...(["text", "date", "jsonb"].includes(type)
              ? []
              : NUMERIC_CALLS.map((fn) => `${fn}(DISTINCT x) AS ${fn}`)),
            ...(type === "jsonb" || type === "text" ? [] : ["max(DISTINCT x)::text AS high"]),
          ].join(", ");
          const sibling = DISTINCT_SIBLINGS[pick(DISTINCT_SIBLINGS.length)] ?? "array_agg";
          const both = `${calls}, ${AGGREGATES[sibling]} AS sibling`;

          const grouped = await compare(`SELECT k, ${both} FROM ${from} GROUP BY k ORDER BY k`);
          expect(grouped).toHaveLength(4);
          expect(grouped[2]).toMatchObject({ n: 0 });
          reach.reach("NULL only group");
          reach.reach("repeat across sorted batches");
          await compare(`SELECT ${both} FROM ${from}`);
          await compare(`SELECT k, ${both} FROM ${from} GROUP BY ROLLUP(k) ORDER BY k`);
          await compare(`SELECT ${both} FROM ${from} WHERE id < 0`);
          await compare(
            `SELECT k, count(DISTINCT x) FILTER (WHERE id % 2 = 0) AS n, ${AGGREGATES[sibling]} AS sibling
             FROM ${from} GROUP BY k ORDER BY k`,
          );
          reach.reach(`count ${type}`);
          reach.reach(sibling);
          for (const shape of ["grouped", "ungrouped", "rollup", "no rows", "FILTER"] as const)
            reach.reach(shape);
        }
      }),
      { seed, numRuns: 4, endOnFailure: true },
    );
    reach.assertReached();
  }, 120_000);

it("refuses what PostgreSQL refuses, and names what it does not run", async () => {
  const from = "(VALUES (1, '{}'::json, 1.5::float8)) AS t(id, j, f)";
  const json = `SELECT count(DISTINCT j) AS n, array_agg(id) AS a FROM ${from}`;
  await expect(pg.query(json)).rejects.toMatchObject({ code: "42883" });
  await expect(core.execute(json)).rejects.toMatchObject({ sqlState: "42883" });
  await expect(
    core.execute(
      `SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY f) AS p, array_agg(id) AS a FROM ${from}`,
    ),
  ).rejects.toThrow("percentile_cont beside array_agg, string_agg or a JSON aggregate");
  // The sums of a group fail inside its sorted pass, which must still give everything back.
  const overflow = `SELECT k, sum(DISTINCT x) AS s, array_agg(x) AS a
    FROM (VALUES (1, 1::float8), (2, 1.5e308), (2, 1.6e308)) AS t(k, x) GROUP BY k`;
  await expect(pg.query(overflow)).rejects.toMatchObject({ code: "22003" });
  await expect(core.execute(overflow)).rejects.toMatchObject({ sqlState: "22003" });
  expect(core.spill.bytesInUse).toBe(0);
});

it("sorts more DISTINCT values than its memory holds", async () => {
  const governor = new Governor(16 << 20);
  const sorts = new Set<SortOperator>();
  const push = Object.getOwnPropertyDescriptor(SortOperator.prototype, "push")
    ?.value as SortOperator["push"];
  const pushed = vi.spyOn(SortOperator.prototype, "push").mockImplementation(function (
    this: SortOperator,
    ...args
  ) {
    sorts.add(this);
    return push.apply(this, args);
  });
  const prepare = core.executor.prepare.bind(core.executor);
  const prepared = vi.spyOn(core.executor, "prepare").mockImplementation((plan) => {
    const query = prepare(plan);
    return { ...query, execute: (request) => query.execute({ ...request, governor }) };
  });
  try {
    await compare(`SELECT count(DISTINCT x) AS n, count(DISTINCT length(x)) AS lengths,
        length(string_agg(left(x, 1), '')) AS b
      FROM (SELECT repeat((i % 15000)::text, 100) AS x FROM generate_series(1, 40000) AS g(i)) AS t`);
    expect([...sorts].some((sort) => sort.profile.spilledBytes > 0)).toBe(true);
    expect(governor.peakBytes).toBeLessThanOrEqual(governor.capBytes);
    expect(governor.usedBytes).toBe(0);
  } finally {
    prepared.mockRestore();
    pushed.mockRestore();
  }
}, 60_000);
