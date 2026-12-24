/**
 * Statements beside a cursor whose caller has stopped reading.
 *
 * Law (docs/engine/memory.mdx: an open `cursor()` keeps its working memory while it waits, a
 * statement that does not fit beside it is refused at once with 53200, and the cursor keeps
 * working):
 * - a statement that waits for memory takes none from the cursor: it still makes its next frames;
 * - every statement ends, with its rows or with 53200, and never with an internal error;
 * - the cursor then delivers its snapshot, whole;
 * - a refused statement changed nothing, and succeeds once the cursor has finished.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

const MIB = 1 << 20;
const SHAPES = {
  order: "SELECT id,w FROM t ORDER BY w,id",
  group: "SELECT w,count(*)::int n FROM t GROUP BY w",
  distinct: "SELECT DISTINCT w FROM t",
  window: "SELECT id,w,row_number() OVER (ORDER BY w,id) n FROM t",
  partition: "SELECT id,count(*) OVER (PARTITION BY w) n FROM t",
  join: "SELECT a.id,b.w FROM t a JOIN t b ON a.w=b.w",
  // Its projection needs more memory for a row while it runs.
  expression: "SELECT id,md5(w) h FROM t WHERE w>''",
  // The same for rows of more than the reserve lends one step.
  wide: "SELECT id,upper(w) h FROM t WHERE w>''",
} as const;
const WRITES = [
  "UPDATE u SET w='b' WHERE id=7",
  "INSERT INTO u VALUES (5000,'c')",
  "INSERT INTO u SELECT g,repeat('z',200) FROM generate_series(6001,8000) x(g)",
];
const READS = [
  "SELECT count(*)::int n FROM (SELECT DISTINCT w FROM u) q",
  "SELECT w FROM u GROUP BY w ORDER BY w",
];
const WIDE_READ = "SELECT DISTINCT w FROM t";
type Shape = keyof typeof SHAPES;
const shapes = Object.keys(SHAPES) as Shape[];

const reach = createReach("beside a cursor", [
  ...shapes.map((shape) => `${shape} paused` as const),
  "rows past half of the memory",
  "a read beside the cursor",
  "a write beside the cursor",
  "a read of the cursor's table while its next frames are made",
  "a refused write",
]);
afterAll(() => reach.assertReached());

/** The statement's own end: "ok", or its SQLSTATE (an error without one fails the test). */
async function outcome(work: Promise<unknown>): Promise<string> {
  try {
    await work;
    return "ok";
  } catch (error) {
    const state = (error as { sqlState?: unknown }).sqlState;
    if (typeof state !== "string" || state.startsWith("XX")) throw error;
    return state;
  }
}

it.each(seedsFor("next-beside-cursor", [0xbc1, 0xbc2]))(
  "a paused cursor fails nothing beside it and loses no row (seed %i)",
  async (seed) => {
    // Every shape in each seed: the shape is not left to the draw.
    for (const [index, shape] of shapes.entries())
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            cap: fc.constantFrom(32, 48, 64),
            // The table's bytes against the cap: resident, near the bound, spilled.
            share: fc.integer({ min: 10, max: 60 }),
            width: fc.constantFrom(...(shape === "wide" ? [100_000, 150_000] : [120, 330, 1000])),
          }),
          async ({ cap, share, width }) => {
            reach.beginHistory();
            const db = await MinnowDatabase.open({
              backend: new MemoryBackend(),
              memoryLimitBytes: cap * MIB,
            });
            try {
              await db.execute("CREATE TABLE t(id INT PRIMARY KEY,w TEXT)");
              await db.execute("CREATE TABLE u(id INT PRIMARY KEY,w TEXT)");
              const rows = Math.floor((cap * MIB * share) / 100 / width);
              for (let from = 1; from <= rows; from += 10_000)
                await db.execute(
                  `INSERT INTO t SELECT g,md5(g::text)||repeat('y',${String(width - 40)}) FROM generate_series(${String(from)},${String(Math.min(rows, from + 9_999))}) x(g)`,
                );
              await db.execute(
                "INSERT INTO u SELECT g,'a'||(g%5)::text FROM generate_series(1,2000) x(g)",
              );
              let seen = 0;
              let paused = false;
              const refused: string[] = [];
              for await (const frame of db.queryCursor(SHAPES[shape])) {
                seen += frame.rows().length;
                if (paused) continue;
                paused = true;
                // Asked for at once, while the cursor still makes the frames it keeps ready.
                expect(["ok", "53200"]).toContain(await outcome(db.query(WIDE_READ)));
                reach.reach("a read of the cursor's table while its next frames are made");
                for (const sql of WRITES) {
                  const end = await outcome(db.execute(sql));
                  expect(["ok", "53200"], sql).toContain(end);
                  if (end !== "ok") refused.push(sql);
                  reach.reach(end === "ok" ? "a write beside the cursor" : "a refused write");
                }
                for (const sql of READS)
                  expect(["ok", "53200"], sql).toContain(await outcome(db.query(sql)));
                reach.reach("a read beside the cursor");
              }
              expect(seen, `${shape} over ${String(rows)} rows`).toBe(rows);
              reach.reach(`${shape} paused`);
              if (share > 50) reach.reach("rows past half of the memory");
              // Nothing of a refused insert is there: its rows would fail with 23505.
              for (const sql of refused) expect(await outcome(db.execute(sql)), sql).toBe("ok");
              expect((await db.query("SELECT count(*)::int n FROM u")).rows()).toEqual([
                { n: 4001 },
              ]);
              expect(
                (
                  await db.query("SELECT count(*)::int n,min(w) w FROM u WHERE id IN (7,5000)")
                ).rows(),
              ).toEqual([{ n: 2, w: "b" }]);
            } finally {
              await db.close();
            }
          },
        ),
        {
          seed: seed * 16 + index,
          numRuns: 3,
          endOnFailure: true,
          // The read waits for memory here while the cursor makes its frames, or holds all of it.
          examples:
            shape === "expression"
              ? [[{ cap: 64, share: 58, width: 120 }], [{ cap: 64, share: 55, width: 330 }]]
              : [],
        },
      );
  },
);
