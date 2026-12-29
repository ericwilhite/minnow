/**
 * Filters over one to seven columns of a table that has stored rows, and often recent rows in
 * memory too, against PostgreSQL (PGlite). The scans run alone and in chains of joins, under caps
 * of 16 to 256 MiB.
 *
 * Law (next/memory/README.md, "The minimum of a plan"): a statement that is alone in the database
 * runs, or its minimum is above the cap and the refusal says so (`overCap`). A scan that is
 * admitted has room for what its filter decodes, whatever the size of its batches. A small cap makes
 * the steps of a scan smaller, not the pieces of its result: they are about as many as under a large
 * one.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, FILTERED_SCAN_MEMORY_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { StorageCore } from "./storage-core.js";

// A chain of 30 joins under 24 MiB alone takes a minute, and three with coverage.
vi.setConfig({ testTimeout: heavyTestTimeout(600_000) });
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(async () => {
  await pg.close();
});

/** Conditions on one column each: most rows pass the first of a pair, few the second. */
const CONDITIONS = [
  ["id >= 0", "id % 7 = 0"],
  ["b > 5000000000", "b < 5000090000"],
  ["n >= 0.01", "n <= 12.34"],
  ["ts > '2001-01-01'", "ts < '2001-01-01 02:00:00'"],
  ["d >= DATE '2001-01-02'", "d = DATE '2001-01-03'"],
  ["f > 0.5", "f < 30.25"],
  ["s <> 'v3'", "s = 'v5'"],
] as const;
const COLUMNS = CONDITIONS.length;
const filter = fc
  .uniqueArray(fc.integer({ min: 0, max: COLUMNS - 1 }), { minLength: 1, maxLength: COLUMNS })
  .chain((columns) =>
    fc
      .array(fc.constantFrom(0, 0, 0, 1), { minLength: columns.length, maxLength: columns.length })
      .map((few) => ({
        columns: columns.length,
        /** The filter over the table that `alias` names. */
        on: (alias: string) =>
          columns
            .map((c, k) => `${alias}.${String(CONDITIONS[c]?.[few[k] === 1 ? 1 : 0])}`)
            .join(" AND "),
      })),
  );
const query = fc
  .record({
    filters: fc.array(filter, { minLength: 1, maxLength: 4 }),
    joins: fc.constantFrom(0, 0, 0, 3, 12, 30),
    out: fc.constantFrom("count", "rows", "groups"),
  })
  .map(({ filters, joins, out }) => {
    const on = (k: number) => String(filters[k % filters.length]?.on(`x${String(k)}`));
    const from =
      "t x0 " +
      Array.from({ length: joins }, (_, j) => {
        const k = String(j + 1);
        return `JOIN t x${k} ON x${k}.id = x${String(j)}.id AND ${on(j + 1)}`;
      }).join(" ");
    const select = {
      count: ["count(*)::int AS c", ""],
      rows: ["x0.id, x0.s, x0.n", ""],
      groups: ["x0.s, count(*)::int AS c, max(x0.b) AS b", "GROUP BY x0.s"],
    }[out];
    return {
      sql: `SELECT ${String(select[0])} FROM ${from} WHERE ${on(0)} ${String(select[1])}`,
      joins,
      columns: Math.max(...filters.slice(0, joins + 1).map(({ columns }) => columns)),
    };
  });
const CAPS = [16, 24, 32, 64, 256];
// eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
const reserve = QueryRuntime.prototype.reserve;
const bag = (rows: readonly unknown[]): string[] => rows.map((row) => JSON.stringify(row)).sort();

const reach = createReach("filtered scans in their memory", FILTERED_SCAN_MEMORY_REACH);
afterAll(() => {
  reach.assertReached();
});

it.each(seedsFor("filtered-scan-memory", [0xf501, 0xf502, 0xf503]))(
  "have room for what their filters decode (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          stored: fc.constantFrom(0, 2_500, 6_000, 20_000),
          recent: fc.constantFrom(50, 3_000, 20_000, 70_000),
          queries: fc.array(query, { minLength: 4, maxLength: 4 }),
        }),
        async ({ stored, recent, queries }) => {
          const core = await new StorageCore().open();
          let view: ReturnType<typeof core.harness.path.pin> | undefined;
          try {
            const both = async (sql: string) => {
              await core.execute(sql);
              await pg.exec(sql);
            };
            const insert = (from: number, to: number) =>
              both(
                "INSERT INTO t SELECT g, 5000000000 + g * 10, (g % 5000) * 0.01, " +
                  "TIMESTAMP '2001-01-01' + g * INTERVAL '1 second', DATE '2001-01-01' + g % 40, " +
                  `(g % 977) * 0.25, 'v' || g % 11 FROM generate_series(${String(from)}, ${String(to)}) s(g)`,
              );
            await pg.exec("DROP TABLE IF EXISTS t");
            await both(
              "CREATE TABLE t(id INTEGER PRIMARY KEY, b BIGINT, n NUMERIC(12,2), ts TIMESTAMP, d DATE, f FLOAT8, s TEXT)",
            );
            if (stored > 0) await insert(1, stored);
            await core.harness.path.flush();
            await insert(stored + 1, stored + recent);
            view = core.harness.path.pin();
            for (const { sql, joins, columns } of queries) {
              const expected = bag((await pg.query(sql)).rows);
              const lowered = core.lowerer.lower(sql, core.context());
              if (lowered.kind !== "query") throw new Error("Expected a query");
              const prepared = core.executor.prepare(lowered.plan);
              /** The pieces of the result, by whether the query ends by itself. */
              const pieces = new Map<boolean, number>();
              for (const [cap, endsByItself] of CAPS.flatMap((cap) => [
                [cap, true] as const,
                [cap, false] as const,
              ])) {
                reach.beginHistory();
                core.endsByItself = endsByItself;
                const governor = new Governor(cap << 20);
                const where = `${sql} at ${String(cap)} MiB, ${String(stored)} + ${String(recent)} rows${endsByItself ? "" : ", a cursor"}`;
                let smaller = 1;
                const reserving = vi
                  .spyOn(QueryRuntime.prototype, "reserve")
                  .mockImplementation(function (this: QueryRuntime, ...args) {
                    smaller = Math.max(smaller, this.smallerBatches);
                    return reserve.apply(this, args);
                  });
                let actual: string[] | null = null,
                  count = 0;
                try {
                  const result = await core.read(prepared, [], undefined, governor, view);
                  if (!("batches" in result)) throw new Error("Expected rows");
                  count = result.batches.length;
                  actual = bag(oracleRows(result));
                } catch (error) {
                  if (!(error instanceof MemoryAdmissionError && error.overCap))
                    throw new Error(`${String(error)}: ${where}`, { cause: error });
                } finally {
                  reserving.mockRestore();
                }
                expect(governor.usedBytes, where).toBe(0);
                expect(core.spill.bytesInUse, where).toBe(0);
                if (actual === null) continue;
                expect(actual, where).toEqual(expected);
                if (joins === 0) {
                  const first = pieces.get(endsByItself) ?? count;
                  pieces.set(endsByItself, first);
                  // Where a batch ends at a page, it can be one more or less.
                  expect(
                    Math.abs(count - first),
                    `${where}: ${String(count)} pieces, ${String(first)} at the least cap`,
                  ).toBeLessThanOrEqual(1 + first / 4);
                  if (cap <= 32 && count > 9) reach.reach("a long result under a small cap");
                }
                reach.reach(joins === 0 ? "one table" : "joins");
                reach.reach(stored > 0 ? "stored and recent rows" : "recent rows only");
                reach.reach(endsByItself ? "a query" : "a cursor");
                if (columns >= 5) reach.reach("a filter over five columns and more");
                if (smaller > 1) reach.reach("smaller batches");
              }
            }
          } finally {
            view?.release();
            await core.close();
          }
        },
      ),
      { seed, numRuns: 8, endOnFailure: true },
    );
  },
);
