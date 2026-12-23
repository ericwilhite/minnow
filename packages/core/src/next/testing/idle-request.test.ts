/**
 * When the write path gives its spare memory to a query that asks for more.
 *
 * Law (memory/governor.ts, `Grant.onIdleRequest`): it returns only what it keeps while it does
 * nothing. An open transaction, between its statements too, keeps what its commit was promised:
 * else the commit waits for the memory of a query that may itself wait for the transaction.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { Grant } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const MIB = 1 << 20;
const reach = createReach("idle request", [
  "idle gives",
  "open before a statement",
  "open after a statement",
  "commits beside the query",
]);
afterAll(() => reach.assertReached());

/** Everything ordinary requests may take, in pieces as a sort takes it. */
function takeAll(grant: Grant): number {
  for (let step = 4 * MIB; step >= 1024; step /= 2) while (grant.tryGrow(step));
  grant.allocate(grant.held);
  return grant.held;
}

it.each(seedsFor("next-idle-request", [0x1d11, 0x1d12]))(
  "gives idle memory to a query, and none of an open transaction's (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          cap: fc.integer({ min: 32, max: 96 }),
          rows: fc.integer({ min: 1, max: 3_000 }),
          width: fc.integer({ min: 1, max: 400 }),
          indexed: fc.boolean(),
          state: fc.constantFrom("idle", "before", "after"),
        }),
        async ({ cap, rows, width, indexed, state }) => {
          reach.beginHistory();
          const store = await publicOwner({ capBytes: cap * MIB });
          const db = new MinnowDatabaseClient(store.client, { ready: Promise.resolve() });
          const { governor } = store.core.harness;
          const insert = (from: number) =>
            `INSERT INTO t SELECT g,repeat('word ',${String(width)}) FROM generate_series(${String(from)},${String(from + rows - 1)}) x(g)`;
          let query: Grant | undefined;
          /** Takes every byte the query may have; how much more than was free before it asked. */
          const pressure = async () => {
            query = await governor.admit({ label: "query", minimumBytes: 0, spillable: true });
            const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
            return takeAll(query) - free;
          };
          const release = () => {
            query?.free(query.allocated);
            query?.close();
            query = undefined;
          };
          try {
            await db.execute("CREATE TABLE t(id INT PRIMARY KEY,w TEXT)");
            if (indexed) await db.execute("CREATE INDEX t_w ON t (w)");
            await db.execute(insert(1));
            await store.core.harness.path.flush();
            await store.core.harness.path.quiesce();
            if (state === "idle") {
              expect(await pressure(), "memory kept for the next write").toBeGreaterThan(MIB);
              release();
              reach.reach("idle gives");
            } else {
              const done = db.transaction(async (transaction) => {
                await transaction.query("SELECT 1");
                if (state === "after") await transaction.execute(insert(rows + 1));
                await pressure();
              });
              const outcome = await Promise.race([
                done.then(() => "commits"),
                new Promise<string>((resolve) =>
                  setTimeout(() => {
                    resolve("waits for the query");
                  }, 10_000),
                ),
              ]);
              release();
              await done;
              expect(outcome).toBe("commits");
              reach.reach("commits beside the query");
              reach.reach(state === "after" ? "open after a statement" : "open before a statement");
            }
            const expected = state === "after" ? 2 * rows : rows;
            expect((await db.query("SELECT count(*)::int n FROM t")).rows()).toEqual([
              { n: expected },
            ]);
          } finally {
            release();
            await db.close();
            await store.close();
          }
        },
      ),
      { seed, numRuns: 12, endOnFailure: true },
    );
  },
  120_000,
);
