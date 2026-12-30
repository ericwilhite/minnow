/**
 * When the write path gives its spare memory to a query that asks for more.
 *
 * Law (memory/governor.ts, `Grant.onIdleRequest`): it returns only what it keeps while it does
 * nothing. An open transaction, between its statements too, keeps what its commit was promised:
 * else the commit waits for the memory of a query that may itself wait for the transaction.
 * And only work that ends by itself may take it (`Grant.takesIdle`): a cursor keeps its memory
 * while its caller runs other statements, and those writes were refused for it.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, type Grant } from "../memory/governor.js";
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

it("lends idle memory to a query, never to a cursor", async () => {
  const probe = await new Governor(MIB).admit({ label: "any", minimumBytes: 0, spillable: true });
  const prototype = Object.getPrototypeOf(probe) as Required<Grant>;
  probe.close();
  let asked = 0;

  const register = prototype.onIdleRequest;
  const spy = vi.spyOn(prototype, "onIdleRequest").mockImplementation(function (
    this: Required<Grant>,
    callback,
  ) {
    register.call(this, (bytes) => {
      asked += 1;
      callback(bytes);
    });
  });
  const store = await publicOwner({ capBytes: 32 * MIB });
  const db = new MinnowDatabaseClient(store.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE t(id INT PRIMARY KEY,w TEXT)");
    for (let from = 1; from <= 30_000; from += 10_000)
      await db.execute(
        `INSERT INTO t SELECT g,md5(g::text)||repeat('y',290) FROM generate_series(${String(from)},${String(from + 9_999)}) x(g)`,
      );
    await store.core.harness.path.flush();
    await store.core.harness.path.quiesce();
    const sql = "SELECT id,w FROM t ORDER BY w,id";
    asked = 0;
    let rows = 0;
    for await (const frame of db.queryCursor(sql)) {
      if (rows === 0) {
        await db.execute("UPDATE t SET w='changed' WHERE id=5");
        expect(asked, "while the cursor waits").toBe(0);
      }
      rows += frame.rows().length;
    }
    expect(rows).toBe(30_000);
    expect((await db.query(sql)).rows()).toHaveLength(30_000);
    expect(asked, "for a query that ends by itself").toBeGreaterThan(0);
  } finally {
    spy.mockRestore();
    await db.close();
    await store.close();
  }
  expect(store.core.harness.governor.usedBytes).toBe(0);
}, 120_000);

/** Everything ordinary requests may take, in pieces as a sort takes it. */
function takeAll(grant: Grant): number {
  for (let step = 4 * MIB; step >= 1024; step /= 2) while (grant.tryGrow(step));
  grant.allocate(grant.held);
  return grant.held;
}

it("writes rows it keeps in memory out for a query that met its limit", async () => {
  // Rows of finished writes stay in memory until a flush. A query that meets the limit starts
  // one, so that the next growth, and the next query, has their memory.
  const store = await publicOwner({ capBytes: 32 * MIB });
  const db = new MinnowDatabaseClient(store.client, { ready: Promise.resolve() });
  const { governor, path } = store.core.harness;
  const most = async () => {
    const query = await governor.admit({ label: "query", minimumBytes: 0, spillable: true });
    query.takesIdle = true;
    const bytes = takeAll(query);
    query.free(query.allocated);
    query.close();
    return bytes;
  };
  try {
    await db.execute("CREATE TABLE t(id INT PRIMARY KEY,w TEXT)");
    await db.execute(
      "INSERT INTO t SELECT g,md5(g::text)||repeat('y',470) FROM generate_series(1,7000) x(g)",
    );
    const before = await most();
    await path.quiesce();
    expect((await most()) - before, "3.5 MB of rows left memory").toBeGreaterThan(3 * MIB);
    expect((await db.query("SELECT count(*)::int n FROM t")).rows()).toEqual([{ n: 7000 }]);
  } finally {
    await db.close();
    await store.close();
  }
}, 120_000);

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
            query.takesIdle = true;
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
