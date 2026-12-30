/** Snapshot/locator authority: access/snapshot.ts and vector/locator.ts lifetime. */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach } from "../../testing/reach.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
import type { Snapshot } from "../access/snapshot.js";
import { LateFetchOperator } from "../exec/late-fetch.js";
import { SortOperator } from "../exec/sort.js";
import { RadixScratch } from "../exec/sort-keys.js";
import type { Transfer } from "../exec/pipeline.js";
import type { Batch } from "../vector/vector.js";

/**
 * When the memtable publishes: while a statement that ends by itself is sized (it reads its rows
 * from the snapshot), or once the narrow scan has given the winners' locators and before their wide
 * rows are fetched (a cursor, which keeps its rows before it is sized).
 */
const MOMENTS = ["sizing", "fetch"] as const;

it.each(seedsFor("next-executor-late-sort-publish", [0xd109, 0xd10a]))(
  "fetches the pinned winners after their memtable publishes (seed %i)",
  async (seed) => {
    const reach = createReach("late sort publication", [
      "published while sizing",
      "published before the fetch",
      "repointed",
      "two-chunks",
      "snapshot rows",
      "released",
    ]);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 2305, max: 4096 }),
        fc.integer({ min: 8, max: 63 }),
        fc.integer({ min: 0, max: 7 }),
        fc.boolean(),
        async (count, limit, offset, descending) => {
          for (const moment of MOMENTS) {
            reach.beginHistory();
            const core = await new StorageCore(8192).open();
            const names = Array.from({ length: 24 }, (_, i) => `c${String(i)}`);
            const input: Array<Record<string, number>> = Array.from({ length: count }, (_, i) =>
              Object.fromEntries(
                names.map((n, j) => [n, j === 0 ? (i * 7919) % count : i * 1000 + j]),
              ),
            );
            let publications = 0;
            let beforeFetch: (() => Promise<void>) | null = null;
            // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its operator.
            const { push, ready } = LateFetchOperator.prototype;
            const held = new Map<LateFetchOperator, [Batch, Transfer | undefined]>();
            LateFetchOperator.prototype.push = function (batch, transfer) {
              if (beforeFetch === null) return push.call(this, batch, transfer);
              held.set(this, [batch, transfer]);
              return "blocked";
            };
            LateFetchOperator.prototype.ready = async function () {
              const batch = held.get(this);
              if (batch !== undefined) {
                held.delete(this);
                const publish = beforeFetch;
                beforeFetch = null;
                await publish?.();
                push.call(this, ...batch);
              }
              await ready.call(this);
            };
            try {
              await core.execute(`CREATE TABLE t(${names.map((n) => `${n} INTEGER`).join(",")})`);
              await core.writeBatch("insertBatch", "t", input);
              const prepare = core.executor.prepare.bind(core.executor);
              core.executor.prepare = (plan) => {
                const prepared = prepare(plan);
                return {
                  ...prepared,
                  execute: (request) => {
                    const pin = request.snapshot;
                    if (!pin) throw new Error("query pin");
                    let tables = 0;
                    const publish = async () => {
                      // The locators must survive publication, including the old view's partial tail
                      // of this now larger memtable.
                      await core.writeBatch(
                        "insertBatch",
                        "t",
                        Array.from({ length: 17 }, (_, i) =>
                          Object.fromEntries(names.map((n, j) => [n, 1000000000 + i * 1000 + j])),
                        ),
                      );
                      await core.harness.path.recycleLog();
                      await core.harness.path.quiesce();
                      publications++;
                      expect(core.harness.path.stats().repointedReaders).toBeGreaterThan(0);
                    };
                    beforeFetch = moment === "fetch" ? publish : null;
                    const snapshot: Snapshot = new Proxy(pin, {
                      get(target, name) {
                        if (name === "table")
                          return async (...args: Parameters<Snapshot["table"]>) => {
                            if (++tables === 2 && moment === "sizing") await publish();
                            return target.table(...args);
                          };
                        const value: unknown = Reflect.get(target, name, target);
                        return typeof value === "function"
                          ? (value.bind(target) as unknown)
                          : value;
                      },
                    });
                    return prepared.execute({
                      ...request,
                      snapshot,
                      statement: null,
                      ...(moment === "sizing" ? { endsByItself: true as const } : {}),
                    });
                  },
                };
              };
              const expected = [...input]
                .sort(
                  (a, b) =>
                    (descending ? -1 : 1) * ((a.c0 ?? 0) - (b.c0 ?? 0)) ||
                    (a.c1 ?? 0) - (b.c1 ?? 0),
                )
                .slice(offset, offset + limit);
              const result = await core.execute(
                `SELECT * FROM t ORDER BY c0 ${descending ? "DESC" : "ASC"},c1 LIMIT ${String(limit)} OFFSET ${String(offset)}`,
              );
              if (!("batches" in result)) throw new Error("query rows");
              expect(oracleRows(result)).toEqual(expected);
              expect(publications).toBe(1);
              expect(core.lastProfile?.pipelines).toBe(2);
              expect(core.harness.path.stats().repointPins).toBe(0);
              expect(core.harness.path.stats().borrowedChunkBytes).toBe(0);
              reach.reach(
                moment === "sizing" ? "published while sizing" : "published before the fetch",
              );
              reach.reach("repointed");
              const indices = expected.map((row) => Math.floor((row.c1 ?? 0) / 1000));
              if (indices.some((i) => i < 2048) && indices.some((i) => i >= 2048))
                reach.reach("two-chunks");
              reach.reach("snapshot rows");
              expect(core.spill.bytesInUse).toBe(0);
            } finally {
              LateFetchOperator.prototype.push = push;
              LateFetchOperator.prototype.ready = ready;
              await core.close();
              expect(core.harness.governor.usedBytes).toBe(0);
              reach.reach("released");
            }
          }
        },
      ),
      { seed, numRuns: 4, examples: [[2305, 63, 3, true]] },
    );
    reach.assertReached();
  },
  120000,
);

it("permutes small single-batch and multi-batch late-fetch winners directly without an inner SortOperator and lazily sizes RadixScratch", async () => {
  const scratch = new RadixScratch();
  expect(scratch.countsFor(256).length).toBe(257);
  expect(scratch.startsFor(256).length).toBe(257);
  expect(scratch.countsFor(65_536).length).toBe(65_537);
  expect(scratch.startsFor(65_536).length).toBe(65_537);

  for (const groupRows of [256, 64]) {
    const core = await new StorageCore(groupRows).open();
    try {
      const extraCols = Array.from({ length: 18 }, (_, i) =>
        i % 2 === 0 ? `t${String(i)} TEXT` : `n${String(i)} INT`,
      );
      await core.execute(
        `CREATE TABLE lf_fast (id INT PRIMARY KEY, f INT NOT NULL, ${extraCols.join(", ")})`,
      );
      const rows = Array.from({ length: 200 }, (_, id) => {
        const row: Record<string, number | string | null> = { id, f: (id * 37 + 11) % 97 };
        for (let i = 0; i < 18; i++)
          row[i % 2 === 0 ? `t${String(i)}` : `n${String(i)}`] =
            (id + i) % 4 === 0
              ? null
              : i % 2 === 0
                ? `val_${String(i)}_${String(id)}`
                : id * 10 + i;
        return row;
      });
      await core.writeBatch("insertBatch", "lf_fast", rows);
      await core.harness.path.recycleLog();
      await core.harness.path.quiesce();

      let sortFinishes = 0;
      // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with receiver
      const origFinish = SortOperator.prototype.finish;
      const spyFinish = vi.spyOn(SortOperator.prototype, "finish").mockImplementation(function (
        this: SortOperator,
      ) {
        sortFinishes += 1;
        return origFinish.call(this);
      });
      try {
        const res = await core.execute("SELECT * FROM lf_fast ORDER BY f DESC, id ASC LIMIT 12");
        if (!("batches" in res)) throw new Error("expected rows");
        const expected = [...rows]
          .sort((a, b) => Number(b.f) - Number(a.f) || Number(a.id) - Number(b.id))
          .slice(0, 12);
        expect(oracleRows(res), `groupRows=${String(groupRows)}`).toEqual(expected);
        // Only the outer Top-N SortOperator finishes; LateFetchOperator permutes directly.
        expect(sortFinishes, `groupRows=${String(groupRows)}`).toBe(1);
      } finally {
        spyFinish.mockRestore();
      }
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }
});
