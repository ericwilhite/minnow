/**
 * One query on one table at every memory cap from 12 to 64 MiB, a MiB at a time, and at the default
 * caps: each operator, for a statement that ends by itself and for a cursor, over rows of one to
 * four values of 270 KB to 2.2 MB.
 *
 * Law (next/memory/README.md, "The minimum of a plan"): a statement that is alone in the database
 * and runs at one cap runs at every larger one. Below that it is refused because its minimum is
 * above the cap, and the refusal says so (`overCap`).
 *
 * Only the number of rows is compared here: `wide-rows-small-table` compares the rows themselves
 * with PostgreSQL's.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { CAP_WALK_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { ColumnTarget } from "../exec/column-target.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { segmentKinds } from "./segment-kinds.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const QUERIES = [
  ["all rows", "SELECT * FROM t"],
  ["filtered rows", "SELECT * FROM t WHERE w <> 'x' AND k >= 0"],
  ["a limit", "SELECT w, k FROM t WHERE k % 3 > 0 LIMIT 3"],
  ["an expression", "SELECT id, upper(w) AS u FROM t"],
  ["distinct values", "SELECT DISTINCT w FROM t"],
  ["distinct rows", "SELECT DISTINCT * FROM t"],
  ["groups", "SELECT k, max(w) AS w FROM t GROUP BY k"],
  ["sorted", "SELECT * FROM t ORDER BY k, id"],
  ["sorted with a limit", "SELECT id, w FROM t ORDER BY k, id LIMIT 4"],
  ["a window", "SELECT id, w, row_number() OVER (PARTITION BY k ORDER BY id) AS n FROM t"],
  ["a join", "SELECT a.id, b.w FROM t a JOIN t b ON a.id = b.id"],
  ["a union", "SELECT w FROM t WHERE k > 3 UNION ALL SELECT w FROM t WHERE k <= 3"],
  ["one key", "SELECT * FROM t WHERE id = 2"],
  ["an index", "SELECT id, w FROM t WHERE i BETWEEN 2 AND 3"],
] as const;
const WIDTHS: ReadonlyArray<readonly [columns: number, least: number]> = [
  [1, 270_000],
  [1, 530_000],
  [1, 900_000],
  [1, 1_300_000],
  [2, 530_000],
  [2, 1_700_000],
  [4, 300_000],
  [4, 530_000],
];
/** Each MiB up to where all of these fit without a smaller form, then the default caps. */
const CAPS = [...Array.from({ length: 53 }, (_, k) => 12 + k), 128, 256, 512];

/** Scan buffers that went back to the memory after a batch. */
const givenBack = new WeakSet<ColumnTarget>();
let alone = false;
let originalDecode: typeof ColumnTarget.prototype.decode | null = null;
let originalShrink: typeof ColumnTarget.prototype.shrink | null = null;
beforeAll(() => {
  /* eslint-disable @typescript-eslint/unbound-method -- called with their receiver and restored in afterAll */
  const { decode, shrink } = ColumnTarget.prototype;
  /* eslint-enable @typescript-eslint/unbound-method */
  originalDecode = decode;
  originalShrink = shrink;
  // Wrap directly instead of vi.spyOn, which keeps every call's pages and multi-MB decoded vectors
  // in mock history across thousands of cap steps.
  ColumnTarget.prototype.shrink = function (this: ColumnTarget) {
    if (this.chargedBytes > 0) givenBack.add(this);
    shrink.call(this);
  };
  ColumnTarget.prototype.decode = function (this: ColumnTarget, pages, spec) {
    const vector = decode.call(this, pages, spec);
    alone ||= givenBack.delete(this) && vector.length === 1;
    return vector;
  };
});
const reach = createReach("a walk over the memory caps", CAP_WALK_REACH);
afterAll(() => {
  if (originalShrink !== null) ColumnTarget.prototype.shrink = originalShrink;
  if (originalDecode !== null) ColumnTarget.prototype.decode = originalDecode;
  reach.assertReached();
});

it.each(seedsFor("cap-walk", [0xca01, 0xca02, 0xca03, 0xca04]))(
  "a query that runs at a cap runs at every larger one (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          rows: fc.integer({ min: 4, max: 10 }),
          /** Rows of one INSERT. */
          each: fc.integer({ min: 1, max: 5 }),
          /** Wide values of a row, and the least width of one. */
          wide: fc.constantFrom(...WIDTHS),
          span: fc.constantFrom(1, 200_000, 500_000),
          /** The first row has the least width and every other one the greatest. */
          alike: fc.boolean(),
          /** Two rows of every three are this many times narrower, so a batch may hold them both. */
          narrower: fc.constantFrom(1, 1, 5),
          /** How many INSERTs follow once the rows so far are stored; null when none ever are. */
          after: fc.constantFrom(null, 0, 1),
          queries: fc.uniqueArray(fc.constantFrom(...QUERIES), { minLength: 3, maxLength: 3 }),
        }),
        async ({ rows, each, wide: [columns, least], span, alike, narrower, after, queries }) => {
          const core = await new StorageCore().open();
          try {
            const names = Array.from({ length: columns }, (_, c) =>
              c === 0 ? "w" : `w${String(c)}`,
            );
            await core.execute(
              `CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, i INTEGER, ${names.map((name) => `${name} TEXT`).join(", ")})`,
            );
            await core.execute("CREATE INDEX t_i ON t(i)");
            for (let from = 1; from <= rows; from += each) {
              const more = alike
                ? `least(g - 1, 1) * ${String(span)}`
                : `(g * 37777) % ${String(span)}`;
              const width = `(${String(least)} + ${more}) / CASE WHEN g % 3 = 0 THEN 1 ELSE ${String(narrower)} END`;
              const values = names.map(
                (_, c) => `repeat(chr(97 + (g + ${String(c)}) % 26), ${width} + ${String(c)})`,
              );
              await core.execute(
                `INSERT INTO t SELECT g, (g * 7) % 17, g % 5, ${values.join(", ")} FROM generate_series(${String(from)}, ${String(Math.min(rows, from + each - 1))}) s(g)`,
              );
              if (after !== null && Math.ceil((rows + 1 - from) / each) - 1 === after) {
                await core.harness.path.recycleLog();
                await core.harness.path.quiesce();
              }
            }
            const kinds = segmentKinds(core, "t");
            for (const [name, sql] of queries)
              for (const ends of [true, false]) {
                core.endsByItself = ends;
                let count: number | null = null,
                  refused = false;
                for (const cap of CAPS) {
                  const governor = new Governor(cap << 20);
                  const where = `${sql} at ${String(cap)} MiB, ${ends ? "ends by itself" : "a cursor"}`;
                  try {
                    const result = await core.execute(sql, [], undefined, governor);
                    if (!("batches" in result)) throw new Error("Expected rows");
                    const found = result.batches.reduce(
                      (sum, batch) => sum + (batch.selection?.count ?? batch.length),
                      0,
                    );
                    expect(found, where).toBe(count ?? found);
                    count = found;
                  } catch (error) {
                    const tooSmall = error instanceof MemoryAdmissionError && error.overCap;
                    if (!tooSmall || count !== null)
                      throw new Error(`${String(error)}: ${where}`, { cause: error });
                    refused = true;
                  }
                  expect(governor.usedBytes, where).toBe(0);
                }
                const wider = alone;
                alone = false;
                if (count === null) continue;
                reach.beginHistory();
                reach.reach(name);
                reach.reach(ends ? "ends by itself" : "a cursor");
                if (refused) reach.reach("refused at the smaller caps");
                if (wider) reach.reach("a row alone, in new buffers");
                if (columns > 1) reach.reach("several wide values in a row");
                reach.reach(
                  !kinds.has("group")
                    ? "rows in memory only"
                    : kinds.has("memory")
                      ? "stored rows, then rows in memory"
                      : "stored rows only",
                );
              }
          } finally {
            await core.close();
          }
        },
      ),
      {
        seed,
        numRuns: 10,
        endOnFailure: true,
        examples: [
          [
            {
              // A window writes a wide row while the sort under it holds the step that made it.
              rows: 4,
              each: 3,
              wide: [2, 1_700_000],
              span: 200_000,
              alike: false,
              narrower: 5,
              after: 0,
              queries: [QUERIES[9]],
            },
          ],
          [
            {
              // A row read alone where the buffers of the batch before it take its room.
              rows: 5,
              each: 5,
              wide: [4, 300_000],
              span: 200_000,
              alike: false,
              narrower: 1,
              after: 1,
              queries: [QUERIES[7]],
            },
          ],
          [
            {
              // Rows that an aggregate saved and reads again, wider than its spill buffers.
              rows: 10,
              each: 1,
              wide: [4, 530_000],
              span: 200_000,
              alike: true,
              narrower: 1,
              after: 0,
              queries: [QUERIES[5]],
            },
          ],
          [
            {
              // The first cap with room for the usual result, but not for one upper(w) beside it.
              rows: 5,
              each: 2,
              wide: [2, 1_700_000],
              span: 500_000,
              alike: true,
              narrower: 1,
              after: 0,
              queries: [QUERIES[3]],
            },
          ],
          [
            {
              // Recent rows that take the room of an upper(w) when they are kept.
              rows: 5,
              each: 5,
              wide: [1, 530_000],
              span: 200_000,
              alike: false,
              narrower: 5,
              after: null,
              queries: [QUERIES[3]],
            },
          ],
        ],
      },
    );
  },
);
