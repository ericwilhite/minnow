/**
 * Joins that a plan gives compact buffers (exec/join.ts `COMPACT_BUFFERS`), as they run in plans.
 *
 * Law (exec/run.ts `COMPACT_JOIN_STEP_BYTES`, next/memory/README.md): such a join reserves the step
 * that its own widest stored row needs, instead of 1 MiB at least, and runs to its end with that.
 * So every request for more memory is refused here, over rows of a few bytes to 300 KB on
 * either side, and the rows are PostgreSQL's.
 *
 * Limits: up to four joins and rows of up to 300 KB. join-replay-passes.test.ts bounds how often a
 * join reads its spilled rows, and many-operators-pglite.test.ts has plans of many joins.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { COMPACT_JOIN_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { HashJoin } from "../exec/join.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { BATCH_ROWS } from "../vector/vector.js";
import { segmentKinds } from "./segment-kinds.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(async () => {
  await pg.close();
});
const reach = createReach("compact joins", COMPACT_JOIN_REACH);
afterAll(() => {
  reach.assertReached();
});

const SUBQUERIES = ["EXISTS", "NOT EXISTS", "IN", "NOT IN"];
const isIn = (kind: string): boolean => kind === "IN" || kind === "NOT IN";
/** Bytes of a wide value, and how many rows a table of them has at most. */
const WIDTHS = [
  [0, 3000],
  [40, 3000],
  [3000, 1200],
  [20_000, 200],
  [70_000, 80],
  [300_000, 16],
] as const;
/** So little that most plans here use compact buffers, and enough for rows of `widest` bytes. */
const capFor = (widest: number): number => (widest >= 300_000 ? 64 << 20 : 16 << 20);

const table = fc.record({
  width: fc.constantFrom(...WIDTHS),
  /** One row in so many has the wide value, the others a short one. */
  every: fc.constantFrom(1, 3, 10),
  /** Few rows on one side and many on the other make many pairs of one key. */
  rows: fc.oneof(fc.integer({ min: 1, max: 60 }), fc.integer({ min: 1, max: 3000 })),
  /** Different keys: one, a few, or about as many as rows. */
  keys: fc.constantFrom(1, 7, 2000),
});
const joins = (...kinds: string[]) =>
  fc.array(fc.constantFrom(...kinds), { minLength: 1, maxLength: 4 });
const anyQuery = fc
  .record({
    form: fc.oneof(
      joins("JOIN", "LEFT JOIN", ...SUBQUERIES).map((kinds) => ({ kinds, page: null })),
      // A RIGHT or FULL JOIN is the only one of its FROM clause.
      fc
        .tuple(
          fc.constantFrom("RIGHT JOIN", "FULL JOIN"),
          fc.array(fc.constantFrom(...SUBQUERIES), { maxLength: 2 }),
        )
        .map(([kind, others]) => ({ kinds: [kind, ...others], page: null })),
      // The LEFT JOIN of a page runs as a RIGHT JOIN with the page as the build side.
      fc.record({ kinds: joins("JOIN", "LEFT JOIN"), page: fc.constantFrom(90, 900, 3000) }),
    ),
    key: fc.constantFrom("k", "t"),
    residual: fc.boolean(),
    /** Whether a row shows its numbers alone. */
    narrow: fc.boolean(),
  })
  .map(({ form, ...rest }) => ({ ...form, ...rest }));
type Query = typeof anyQuery extends fc.Arbitrary<infer Q> ? Q : never;
const query: fc.Arbitrary<Query> = fc.oneof(
  { weight: 4, arbitrary: anyQuery },
  // Numbers of one join alone: a loop of its own makes these pairs once the batches are full-sized.
  {
    weight: 1,
    arbitrary: fc.constantFrom("JOIN", "LEFT JOIN", "LEFT JOIN").map((kind) => ({
      kinds: [kind],
      page: null,
      key: "k" as const,
      residual: false,
      narrow: true,
    })),
  },
);
const bag = (rows: readonly unknown[]): string[] => rows.map((row) => JSON.stringify(row)).sort();

/** `a` joined with `b`, then with `a` and `b` in turn under other names. */
function sqlOf({ kinds, key, residual, narrow, page }: Query) {
  const from = ["a x0"],
    where: string[] = [],
    shown = ["x0.id AS i0", ...(narrow ? [] : ["length(x0.w) AS l0", "md5(x0.w) AS w0"])];
  kinds.forEach((kind, at) => {
    const name = `x${String(at + 1)}`,
      other = at % 2 === 0 ? "b" : "a",
      // Later joins are by row number, so that the rows of one key do not multiply.
      on =
        (at === 0 ? `${name}.${key}=x0.${key}` : `${name}.id=x0.id`) +
        (residual ? ` AND (${name}.id+x0.id)%3<>0` : "");
    if (isIn(kind))
      where.push(
        `x0.${key} ${kind} (SELECT ${name}.${key} FROM ${other} ${name} WHERE ${name}.${key} IS NOT NULL AND ${name}.id%2=0${residual ? ` AND length(${name}.w)<>x0.id` : ""})`,
      );
    else if (kind.endsWith("EXISTS"))
      where.push(`${kind} (SELECT 1 FROM ${other} ${name} WHERE ${on})`);
    else {
      // PostgreSQL has a FULL JOIN on equal keys alone.
      from.push(
        `${kind} ${other} ${name} ON ${kind === "FULL JOIN" ? on.replace(/ AND .*/, "") : on}`,
      );
      shown.push(`${name}.id AS i${String(at + 1)}`);
      if (!narrow) shown.push(`md5(${name}.w) AS w${String(at + 1)}`);
    }
  });
  const ids = shown.flatMap((column) => / AS (i\d+)$/.exec(column)?.[1] ?? []);
  return `SELECT ${shown.join(",")} FROM ${from.join(" ")}${where.length === 0 ? "" : ` WHERE ${where.join(" AND ")}`}${page !== null ? ` ORDER BY ${ids.join(",")} LIMIT ${String(page)}` : ""}`;
}

it.each(seedsFor("compact-join", [0xc301, 0xc302, 0xc303, 0xc304]))(
  "return PostgreSQL's rows in the memory they reserve (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        table,
        table,
        fc.array(query, { minLength: 8, maxLength: 8 }),
        fc.boolean(),
        fc.integer(),
        async (a, b, queries, stored, history) => {
          const random = mulberry32(history);
          const core = await new StorageCore().open(),
            prepare = core.executor.prepare.bind(core.executor);
          let governor = new Governor(256 << 20);
          core.executor.prepare = (plan) => {
            const prepared = prepare(plan);
            return {
              ...prepared,
              execute: (request) => prepared.execute({ ...request, governor }),
            };
          };
          const joins = new Set<HashJoin>();
          // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
          const { probe } = HashJoin.prototype;
          vi.spyOn(HashJoin.prototype, "probe").mockImplementation(function (
            this: HashJoin,
            ...of
          ) {
            joins.add(this);
            return probe.apply(this, of);
          });
          try {
            const widest: number[] = [],
              tables: number[] = [];
            await pg.exec("DROP TABLE IF EXISTS a; DROP TABLE IF EXISTS b");
            for (const [name, { width, every, rows, keys }] of Object.entries({ a, b })) {
              const bytes = width[0],
                count = Math.min(rows, width[1] * every, 3000);
              widest.push(bytes);
              tables.push(count);
              const w = `CASE WHEN g%${String(every)}=0 THEN repeat(chr(97+g%26),${String(bytes)}+g%7) WHEN g%5=1 THEN NULL ELSE 's'||g END`;
              for (const sql of [
                `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,k INTEGER,t TEXT,w TEXT)`,
                `INSERT INTO ${name} SELECT g,nullif((g*7919)%${String(keys)},3),'key '||((g*7919)%${String(keys)}),${w} FROM generate_series(1,${String(count)}) s(g)`,
              ]) {
                await core.execute(sql);
                await pg.exec(sql);
              }
            }
            if (stored) {
              await core.harness.path.recycleLog();
              await core.harness.path.quiesce();
            }
            const kinds = [segmentKinds(core, "a"), segmentKinds(core, "b")];
            for (const drawn of queries) {
              const sql = sqlOf(drawn);
              // Rows of one key multiply: a result of many MB takes PostgreSQL too long, and so do
              // the rows of `a` that an IN compares with each other under its condition.
              const itself =
                drawn.residual && drawn.kinds.some((kind, at) => isIn(kind) && at % 2 === 1);
              const { rows: sizes } = await pg.query<{ n: number }>(
                (itself ? ["a", "b"] : ["b"])
                  .map(
                    (other) =>
                      `SELECT count(*)::int n FROM a x0 JOIN ${other} x1 ON x0.${drawn.key}=x1.${drawn.key}`,
                  )
                  .join(" UNION ALL "),
              );
              const pairs = Math.max(...sizes.map(({ n }) => n));
              if (pairs > (drawn.narrow ? 60_000 : 20_000)) continue;
              if (!drawn.narrow && pairs * Math.max(...widest) > 3e7) continue;
              // An IN with a condition on the outer row reads its table once for every outer row.
              const [outer = 0, inner = 0] = tables;
              const reread = drawn.residual
                ? drawn.kinds.map((kind, at) => (isIn(kind) ? at % 2 : null))
                : [];
              if (
                (reread.includes(0) && outer * inner * (widest[1] ?? 0) > 3e8) ||
                (reread.includes(1) && outer * outer * (widest[0] ?? 0) > 3e8)
              )
                continue;
              reach.beginHistory();
              const expected = bag((await pg.query(sql)).rows);
              // What a join asks for past its reservation is refused, or all but the first few
              // times, or never.
              const most =
                [0, 0, Math.floor(random() * 20), Infinity][Math.floor(random() * 4)] ?? 0;
              for (const ends of [false, true]) {
                core.endsByItself = ends;
                governor = new Governor(capFor(Math.max(...widest)));
                joins.clear();
                let given = 0;
                // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
                const { grow } = governor;
                vi.spyOn(governor, "grow").mockImplementation(
                  (...of) =>
                    (joins.size === 0 || (given < most && ++given > 0)) && grow.apply(governor, of),
                );
                const where = `${sql} [a: ${JSON.stringify(a)}, b: ${JSON.stringify(b)}${stored ? ", stored" : ""}, ${ends ? "ends by itself" : "a cursor"}]`;
                let actual: string[];
                try {
                  const result = await core.execute(sql);
                  if (!("batches" in result)) throw new Error("Expected rows");
                  actual = bag(oracleRows(result));
                } catch (error) {
                  throw new Error(`${String(error)}: ${where}`, { cause: error });
                }
                expect(governor.usedBytes, where).toBe(0);
                expect(core.spill.bytesInUse, where).toBe(0);
                expect(actual.length, where).toBe(expected.length);
                expect(
                  actual.every((row, k) => row === expected[k]),
                  where,
                ).toBe(true);
                for (const { spec, profile } of joins) {
                  if (spec.compact !== true) continue;
                  reach.reach(spec.kind);
                  if (kinds.every((of) => of.has("group"))) reach.reach("stored rows");
                  if (kinds.every((of) => of.has("memory"))) reach.reach("rows in memory");
                  if (spec.kind === "left" && drawn.narrow && pairs > BATCH_ROWS && given > 0)
                    reach.reach("left, of numbers alone, larger batches after the first");
                  if (profile.spilledBytes === 0) continue;
                  reach.reach(`${spec.kind} spilled`);
                  reach.reach(
                    ends ? "spilled in a query that ends by itself" : "spilled in a cursor",
                  );
                  if (profile.loans > 0) reach.reach("a step was lent");
                  if (Math.max(...widest) >= 300_000)
                    reach.reach("rows of 300 KB and more spilled");
                  if (profile.chunkPasses > 0) reach.reach("joined in chunks");
                  if ((profile.maxLevel ?? 0) > 1) reach.reach("a partition split again");
                }
              }
            }
          } finally {
            vi.restoreAllMocks();
            await core.close();
          }
        },
      ),
      { seed, numRuns: 14, endOnFailure: true },
    );
  },
);
