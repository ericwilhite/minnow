/**
 * Live queries and reads whose plan starts over with a subquery computed first, side by side.
 *
 * Law (site docs, live queries; exec/executor.ts `ResultRoom`): a query that runs at a memory cap
 * is also ready as a live query there, with the same rows, and what runs beside it ends. A run that
 * starts over, or waits for other reads, does not keep the room for a result it has not begun.
 *
 * A request that nothing can serve is named by the stall detector (`Governor.stallAfterMs`), so a
 * hang fails with what waits and who holds the memory.
 *
 * The query run once has the whole cap; beside what is kept for a live query its plan may lack a
 * little of it, which the error then says.
 *
 * Limits: the owner and its page share one thread here, and small tables.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { until } from "../async.test-support.js";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { bag, startingOverStatement, startingOverTables } from "./start-over.test-support.js";

vi.setConfig({ testTimeout: 240_000 });
const CAPS = [24, 28, 32, 40, 48, 64, 128] as const;
const reach = createReach("live queries that start over", [
  "a live query computes a subquery first",
  "a large result",
  "at 64 MiB and more",
  "a read beside it",
  "a write beside it",
  "after a write",
]);
afterAll(() => reach.assertReached());
const BESIDE = "needs memory open live queries keep";
const { stallAfterMs } = Governor;
/** Slots of the run that computed the most first. */
let first = 0;
beforeEach(() => {
  Governor.stallAfterMs = 5_000;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
  const { computeFirst } = QueryRuntime.prototype;
  vi.spyOn(QueryRuntime.prototype, "computeFirst").mockImplementation(function (
    this: QueryRuntime,
    slots,
    next,
  ) {
    const all = [...slots];
    first = Math.max(first, all.length);
    computeFirst.call(this, all, next);
  });
});
afterEach(() => {
  Governor.stallAfterMs = stallAfterMs;
  vi.restoreAllMocks();
});

for (const seed of seedsFor(
  "next-live-start-over",
  Array.from({ length: 14 }, (_, at) => 0x1570 + at),
))
  it(`they are ready where the query runs (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const cap = CAPS[seed % CAPS.length] ?? 24;
    const owner = await publicOwner({ capBytes: cap << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const once = async (
      sql: string,
      params: string[],
    ): Promise<string[] | MemoryAdmissionError> => {
      try {
        return bag((await db.query(sql, params)).rows());
      } catch (error) {
        // It says how much it needs, and never that it waited in vain.
        expect(String(error)).toContain("needs");
        expect(String(error)).not.toContain("stall");
        return error as MemoryAdmissionError;
      }
    };
    try {
      for (const sql of startingOverTables) await db.execute(sql);
      let version = 0;
      for (const { sql: plain, parameter } of fc.sample(startingOverStatement, {
        seed,
        numRuns: 8,
      })) {
        // The parameter is part of what is kept for the live query.
        if (parameter * 16 > cap << 20) continue;
        const params = ["p".repeat(parameter)];
        const small = await once(plain, params);
        if (!Array.isArray(small)) continue;
        // A part of what all live queries together may keep.
        const large = small.length > 0 && random() < 0.6;
        const sql = large
          ? plain.replace(
              "SELECT x.id,",
              `SELECT x.id,repeat('x',${String(Math.floor(((cap << 20) * (0.03 + 0.07 * random())) / small.length))}) AS big,`,
            )
          : plain;
        const where = `${sql} [${String(cap)} MiB, a parameter of ${String(parameter)} bytes]`;
        const errors: unknown[] = [];
        const expected = await once(sql, params);
        const tooLittle = () =>
          errors.length > 0 && errors.every((error) => String(error).includes(BESIDE));
        if (!Array.isArray(expected)) continue;
        first = 0;
        const store = db.liveQuery(sql, params);
        store.subscribe(() => {
          const now = store.getSnapshot();
          if (now.status === "error") errors.push(now.error);
        });
        const work: Array<Promise<unknown>> = [];
        if (random() < 0.5) {
          reach.reach("a read beside it");
          work.push(once(sql, params), once(plain, params));
        }
        if (random() < 0.5) {
          reach.reach("a write beside it");
          work.push(db.execute(`UPDATE b SET w = w WHERE id = ${String(1 + (version % 300))}`));
        }
        const shown = (rows: readonly string[]) => {
          const now = store.getSnapshot();
          return now.status === "ready" && bag(now.rows).join() === rows.join();
        };
        await until(() => shown(expected) || errors.length > 0, 60_000);
        if (!tooLittle()) expect(errors.map(String), where).toEqual([]);
        await Promise.all(work);
        if (cap >= 64 && large) reach.reach("at 64 MiB and more");
        if (first > 0 && errors.length === 0) {
          reach.reach("a live query computes a subquery first");
          if (large) reach.reach("a large result");
        }
        // The next run asks for the room that its result takes.
        await db.execute(`UPDATE a SET w = 'w${String(++version)}' WHERE id % 9 = 0`);
        const next = await once(sql, params);
        if (Array.isArray(next)) {
          await until(() => shown(next) || errors.length > 0, 60_000);
          if (!tooLittle()) expect(errors.map(String), where).toEqual([]);
          if (first > 0 && errors.length === 0) reach.reach("after a write");
        }
        await store.close();
      }
    } finally {
      await db.close();
      await owner.close();
    }
  });
