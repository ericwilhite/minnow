/**
 * Groups that hold wider values than the statement read, handed to a later phase, against PostgreSQL.
 *
 * Law (next/memory/README.md, "Read steps"): the operators over an aggregate take the step that its
 * widest group needs. A sort, a join or a projection has no smaller step to fall back to, so it is
 * never refused one in a phase that was admitted.
 *
 * Limits: values of up to 2 MB, and one aggregate below the other operators. The aggregate itself
 * was admitted for the rows it reads: it can be refused the step of a wider value that it computes.
 * So can a window that moves such a row to scratch pages while it holds a step for another.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, PHASE_WIDE_ROWS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const TABLES = [
  "CREATE TABLE t(id INTEGER PRIMARY KEY,k INTEGER,s TEXT)",
  "CREATE TABLE o(id INTEGER PRIMARY KEY,k INTEGER)",
  "INSERT INTO t SELECT g,g%17,'v'||(g%13) FROM generate_series(1,300) s(g)",
  "INSERT INTO o SELECT g,g FROM generate_series(1,40) s(g)",
];
let pg: PGlite, core: StorageCore, governor: Governor;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  core = await new StorageCore().open();
  const prepare = core.executor.prepare.bind(core.executor);
  core.executor.prepare = (plan) => {
    const prepared = prepare(plan);
    return { ...prepared, execute: (request) => prepared.execute({ ...request, governor }) };
  };
  governor = new Governor(256 << 20);
  for (const sql of TABLES) {
    await pg.exec(sql);
    await core.execute(sql);
  }
}, 60_000);
afterAll(async () => {
  await pg.close();
  await core.close();
});
const reach = createReach("wide rows of a phase", PHASE_WIDE_ROWS_REACH);
afterAll(() => {
  reach.assertReached();
});

/** Groups of `t` with a value `v` of about `$n` bytes. */
const GROUPS = {
  "a wide key":
    "SELECT k,repeat(s,$n) v,count(*)::int c FROM t WHERE id<$r GROUP BY k,repeat(s,$n)",
  "a document":
    "SELECT k,json_agg(repeat(s,$n) ORDER BY id)::text v,1 c FROM t WHERE id<$r GROUP BY k",
};
const OVER = {
  sort: 'SELECT o.id,md5(q.v) v,q.c FROM o JOIN ($q) q ON q.k=o.k ORDER BY q.v COLLATE "C",o.id',
  window:
    'SELECT o.id,md5(q.v) v,row_number() OVER (PARTITION BY q.v COLLATE "C" ORDER BY o.id)::int c FROM o JOIN ($q) q ON q.k=o.k',
  projection: "SELECT o.id,md5(q.v||'y') v,q.c FROM o JOIN ($q) q ON q.k=o.k",
};
const names = <T extends object>(of: T) => fc.constantFrom(...(Object.keys(of) as Array<keyof T>));
const bag = (rows: readonly unknown[]): string[] => rows.map((row) => JSON.stringify(row)).sort();

it.each(seedsFor("phase-wide-rows", [0x9a51, 0x9a52, 0x9a53]))(
  "run in the phase they are admitted to (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        names(GROUPS),
        names(OVER),
        fc.constantFrom(300, 60_000, 200_000, 600_000),
        fc.integer({ min: 15, max: 45 }),
        fc.integer({ min: 16, max: 64 }),
        async (groups, over, times, rows, cap) => {
          reach.beginHistory();
          const sql = OVER[over]
            .replace("$q", GROUPS[groups])
            .replaceAll("$n", String(times))
            .replaceAll("$r", String(rows));
          const expected = bag((await pg.query(sql)).rows);
          for (const ends of [false, true]) {
            core.endsByItself = ends;
            const where = `${sql} [${String(cap)} MiB, ${ends ? "ends by itself" : "a cursor"}]`;
            governor = new Governor(cap << 20);
            let phases = 0;
            // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
            const { phaseMinimum } = QueryRuntime.prototype;
            vi.spyOn(QueryRuntime.prototype, "phaseMinimum").mockImplementation(function (
              this: QueryRuntime,
              ...sizes
            ) {
              phases++;
              phaseMinimum.apply(this, sizes);
            });
            const outcome = await core.execute(sql).catch((error: unknown) => error);
            vi.restoreAllMocks();
            expect(governor.usedBytes, where).toBe(0);
            expect(core.spill.bytesInUse, where).toBe(0);
            if (outcome instanceof MemoryAdmissionError) {
              if (outcome.bytes <= governor.capBytes - governor.reserveBytes)
                expect(outcome.label, `${where}: ${outcome.message}`).toMatch(
                  /\/(aggregate|window)#/,
                );
              continue;
            }
            if (typeof outcome !== "object" || outcome === null || !("batches" in outcome))
              throw outcome;
            expect(bag(oracleRows(outcome as Parameters<typeof oracleRows>[0])), where).toEqual(
              expected,
            );
            if (phases === 0) continue;
            reach.reach(ends ? "a query that ends by itself" : "a cursor");
            reach.reach(`${over} over ${groups}`);
            if (times >= 600_000) reach.reach("a value of 1 MB and more");
          }
        },
      ),
      { seed, numRuns: 30, endOnFailure: true },
    );
  },
);
