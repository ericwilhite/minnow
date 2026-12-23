/**
 * A scan of wide rows reads a shorter interval of them at once, so its pages leave the other
 * operators their memory (page/read-bounds.ts boundSpan, exec/table-scan.ts `intervalRows`).
 * PostgreSQL is the authority for every answer: the interval is only a matter of memory.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, SCAN_INTERVAL_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });
let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(async () => {
  await pg.close();
});

const DDL = "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, w TEXT, v TEXT)";
/** Rows `from … to` whose values are up to `width` bytes, a few of them NULL or empty. */
const load = (from: number, to: number, width: number): string =>
  `INSERT INTO t SELECT g,g%11,repeat(md5(g::text),1+(g*7)%${String(Math.ceil(width / 32))}),CASE WHEN g%7=0 THEN NULL ELSE repeat('é',(g*13)%${String(width >> 1)}) END FROM generate_series(${String(from)},${String(to)}) x(g)`;

type Reach = (typeof SCAN_INTERVAL_REACH)[number];
interface Filter {
  readonly sql: string;
  readonly reach: Reach;
}
const row = fc.integer({ min: 1, max: 5000 });
const filter: fc.Arbitrary<Filter> = fc.oneof(
  fc.constant<Filter>({ sql: "TRUE", reach: "every row" }),
  fc.tuple(row, row).map(([a, b]): Filter => ({
    sql: `id BETWEEN ${String(Math.min(a, b))} AND ${String(Math.max(a, b))}`,
    reach: "range of rows",
  })),
  fc.tuple(fc.integer({ min: 2, max: 97 }), fc.nat(96)).map(([m, r]): Filter => ({
    sql: `id%${String(m)}=${String(r % m)}`,
    reach: "scattered rows",
  })),
  fc.nat(255).map((n): Filter => ({
    sql: `w LIKE '${n.toString(16).padStart(2, "0")}%'`,
    reach: "scattered rows",
  })),
  fc
    .nat(10)
    .map((k): Filter => ({ sql: `k=${String(k)} AND v IS NOT NULL`, reach: "scattered rows" })),
  fc.array(row, { minLength: 1, maxLength: 9 }).map((ids): Filter => ({
    sql: `id IN (${ids.join(",")})`,
    reach: "scattered rows",
  })),
  fc.constant<Filter>({ sql: "length(w)<0", reach: "no row" }),
);
const statement: fc.Arbitrary<{ readonly sql: string; readonly reach: readonly Reach[] }> = fc
  .tuple(filter, fc.constantFrom("rows", "LIMIT", "GROUP BY", "join"), fc.nat(300))
  .map(([where, shape, n]) => {
    const wide = "length(w) l,md5(w) h,length(v) m,md5(v) i";
    switch (shape) {
      case "LIMIT":
        return {
          sql: `SELECT id,k,${wide} FROM t WHERE ${where.sql} ORDER BY id LIMIT ${String(n)}`,
          reach: [where.reach, "LIMIT"],
        };
      case "GROUP BY":
        return {
          sql: `SELECT k,count(*)::int c,sum(length(w))::int l,max(v COLLATE "C") m FROM t WHERE ${where.sql} GROUP BY k ORDER BY k`,
          reach: [where.reach, "GROUP BY"],
        };
      case "join":
        return {
          sql: `SELECT a.id,length(a.w) l,md5(b.v) h FROM t a JOIN t b ON a.w=b.w AND a.id=b.id WHERE a.${where.sql === "TRUE" ? "id>0" : `id IN (SELECT id FROM t WHERE ${where.sql})`} ORDER BY a.id`,
          reach: [where.reach, "join"],
        };
      default:
        return {
          sql: `SELECT id,k,${wide} FROM t WHERE ${where.sql} ORDER BY id`,
          reach: [where.reach],
        };
    }
  });

it.each(seedsFor("scan-interval", [0x5ca0, 0x5ca1]))(
  "reads the same rows whatever the interval (seed %i)",
  async (seed) => {
    const reach = createReach<Reach>("scan interval", SCAN_INTERVAL_REACH);
    const spans = new Set<number | undefined>();
    // eslint-disable-next-line @typescript-eslint/unbound-method -- receiver supplied with call
    const span = QueryRuntime.prototype.sourceSpanRows;
    vi.spyOn(QueryRuntime.prototype, "sourceSpanRows").mockImplementation(function (
      this: QueryRuntime,
      id: number,
    ) {
      const rows = span.call(this, id);
      spans.add(rows);
      return rows;
    });
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          width: fc.constantFrom(64, 1200, 4000),
          rows: fc.integer({ min: 500, max: 5000 }),
          recent: fc.integer({ min: 0, max: 400 }),
          mib: fc.constantFrom(28, 32, 64),
          update: fc.integer({ min: 2, max: 40 }),
          remove: fc.integer({ min: 2, max: 40 }),
        }),
        fc.array(statement, { minLength: 5, maxLength: 9 }),
        async ({ width, rows: most, recent, mib, update, remove }, statements) => {
          reach.beginHistory();
          const rows = Math.min(most, Math.ceil(6_000_000 / width));
          const core = await new StorageCore().open(),
            governor = new Governor(mib << 20),
            prepare = core.executor.prepare.bind(core.executor);
          core.executor.prepare = (plan) => {
            const prepared = prepare(plan);
            return {
              ...prepared,
              execute: (request) => prepared.execute({ ...request, governor }),
            };
          };
          const both = async (sql: string): Promise<void> => {
            await core.execute(sql);
            await pg.exec(sql);
          };
          try {
            await pg.exec("DROP TABLE IF EXISTS t");
            await both(DDL);
            await both(load(1, rows, width));
            await core.harness.path.recycleLog();
            await core.harness.path.quiesce();
            reach.reach("stored groups");
            await both(`UPDATE t SET v=w,k=k+1 WHERE id%${String(update)}=1`);
            await both(`DELETE FROM t WHERE id%${String(remove)}=0`);
            reach.reach("updated rows");
            reach.reach("deleted rows");
            if (recent > 0) {
              await both(load(5001, 5000 + recent, width));
              reach.reach("recent rows");
            }
            for (const { sql, reach: states } of statements) {
              spans.clear();
              const actual = await core.execute(sql);
              if (!("batches" in actual)) throw new Error("Expected rows");
              expect(oracleRows(actual), sql).toEqual((await pg.query(sql)).rows);
              expect(governor.usedBytes, sql).toBe(0);
              expect(core.spill.bytesInUse, sql).toBe(0);
              for (const state of states) reach.reach(state);
              for (const rows of spans)
                reach.reach(rows === undefined ? "whole interval" : "shorter interval");
            }
          } finally {
            await core.close();
          }
        },
      ),
      { seed, numRuns: 12 },
    );
    reach.assertReached();
  },
);

/**
 * Law: a statement whose cap is too small is refused with 53200 before it runs, and one that is
 * admitted finishes. A join over wide keys must not stop in the middle because one batch's keys
 * need more than the room its first step asked for.
 */
it("runs a join over wide keys at every cap it is admitted to", async () => {
  const core = await new StorageCore().open(),
    prepare = core.executor.prepare.bind(core.executor);
  let cap = 0;
  core.executor.prepare = (plan) => {
    const prepared = prepare(plan);
    return {
      ...prepared,
      execute: (request) =>
        prepared.execute(cap === 0 ? request : { ...request, governor: new Governor(cap) }),
    };
  };
  try {
    await pg.exec("DROP TABLE IF EXISTS t");
    for (const width of [1200, 4000]) {
      const sql =
        "SELECT a.id,length(a.w) l,md5(b.v) h FROM t a JOIN t b ON a.w=b.w AND a.id=b.id ORDER BY a.id";
      for (const statement of [DDL, load(1, Math.ceil(2_400_000 / width), width)]) {
        await core.execute(statement);
        await pg.exec(statement);
      }
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();
      const expected = (await pg.query(sql)).rows;
      for (let mib = 12; mib <= 32; mib++) {
        cap = mib << 20;
        let actual;
        try {
          actual = await core.execute(sql);
        } catch (error) {
          // Refused before it ran, and only at a cap below any owner's.
          if (!(error instanceof MemoryAdmissionError) || mib > 13) throw error;
          continue;
        }
        if (!("batches" in actual)) throw new Error("Expected rows");
        expect(oracleRows(actual), `${String(mib)} MiB`).toEqual(expected);
      }
      cap = 0;
      await core.execute("DROP TABLE t");
      await pg.exec("DROP TABLE t");
    }
  } finally {
    await core.close();
  }
});
