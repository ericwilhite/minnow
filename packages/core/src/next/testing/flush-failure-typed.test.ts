/**
 * What still fails a flush fails the write path typed (write/engine.ts `typedFailure`): an
 * invariant's bare TypeError or RangeError arrives as `WritePathInvariantError` (SQLSTATE XX000,
 * the original as its cause); a store's own error is kept as it is. #86 review: the flush loop
 * kept a bare TypeError as the write path's failure, and every later write failed with it, untyped
 * (owner/errors.ts serializes it without a SQLSTATE). A cut that no longer fits no longer throws
 * at all (maintenance-cut-ddl.test.ts).
 *
 * Law: memory/governor.ts and owner/errors.ts (every error a client sees carries its class); the
 * write path's fail-stop on a failed publication is unchanged (write/catalog-drop-checkpoint
 * .test.ts, extent-deltas.test.ts); a reopen replays the committed rows the failed flush held.
 *
 * Generated: the error a flush meets after preparing its root (an invariant TypeError or
 * RangeError, a plain Error or a string rejection, a store's typed error, a classified RangeError)
 * × who ran the flush (the flush loop, or a log recycle flushing a table the loop left alone: #86
 * r3 review, a recycle's flush failure arrived bare) × rows per write × writes before it.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, FLUSH_FAILURE_TYPED_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MetadataAllocationTooLargeError } from "../write/budget.js";
import { WritePathInvariantError, type WritePathImpl } from "../write/engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rowsOf,
  tableInput,
} from "../write/test-support.js";

vi.setConfig({ testTimeout: 600_000 });

async function keys(path: WritePathImpl, table: number): Promise<number[]> {
  const pin = path.pin();
  try {
    return (await rowsOf(pin, table)).map((row) => Number(row[0])).sort((a, b) => a - b);
  } finally {
    pin.release();
  }
}

const caseArb = fc.record({
  error: fc.constantFrom(
    "TypeError" as const,
    "RangeError" as const,
    "store" as const,
    "typed RangeError" as const,
    "plain Error" as const,
    "string rejection" as const,
  ),
  entry: fc.constantFrom("flush loop" as const, "recycle" as const),
  rows: fc.integer({ min: 3, max: 9 }),
  writes: fc.integer({ min: 1, max: 5 }),
});

for (const seed of seedsFor("next-flush-failure-typed", [0x86d, 0x86e]))
  it(`a failed flush fails the write path typed (seed ${String(seed)})`, async () => {
    const reach = createReach("flush failure typed", FLUSH_FAILURE_TYPED_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        const hook = { armed: false }; // cleared by the hook
        const stillArmed = (): boolean => hook.armed;
        const store = Object.assign(new Error("the store refused a write"), {
          code: "TEST_STORE",
          sqlState: "58030",
        });
        const h = new Harness("strict", "sim", 2, undefined, {
          merges: { mode: "off" },
          afterDeltaPrepared: (kind) => {
            if (kind !== "flush" || !hook.armed) return;
            hook.armed = false;
            if (c.error === "TypeError") throw new TypeError("a test invariant");
            if (c.error === "RangeError") throw new RangeError("a test bound");
            if (c.error === "typed RangeError") throw typedRange;
            if (c.error === "plain Error") throw new Error("a plain internal error");
            // eslint-disable-next-line @typescript-eslint/only-throw-error -- the case under test
            if (c.error === "string rejection") throw "a string rejection";
            throw store;
          },
        });
        // A RangeError that carries its own class (53200): kept, not wrapped (#86 r2 review).
        const typedRange = new MetadataAllocationTooLargeError(512 << 20, 256 << 20);
        let path = await h.open();
        const model: number[] = [];
        try {
          let table = 0;
          await autocommit(path, async (st) => {
            table =
              (
                await st.changeCatalog({
                  kind: "createTable",
                  table: tableInput("t", [column("id", INT, false), column("v", INT)]),
                })
              ).id ?? 0;
          });
          hook.armed = true;
          if (c.entry === "recycle") {
            // One row: below the memtable's threshold, the flush loop leaves it; the recycle
            // flushes it itself.
            await autocommit(path, (st) =>
              st.table(table).insert(batch(ints([7]), ints([7])), null),
            );
            model.push(7);
            expect(path.maintenance.flushes, "the flush loop ran no flush").toBe(0);
            await path.recycleLog().catch(() => undefined);
          }
          for (let w = 0; c.entry === "flush loop" && w < c.writes; w++) {
            const ids = Array.from({ length: c.rows }, (_, k) => w * 100 + k);
            const done = await autocommit(path, (st) =>
              st.table(table).insert(batch(ints(ids), ints(ids)), null),
            ).then(
              () => true,
              () => false,
            );
            if (!done) break;
            model.push(...ids);
          }
          await path.quiesce().catch(() => undefined);
          if (stillArmed()) return; // no flush ran (too few rows to fill a memtable): nothing to check
          const failure = path.failure;
          if (c.error === "store") {
            expect(failure, "a store's error is kept as it is").toBe(store);
            reach.reach("store error kept");
          } else if (c.error === "typed RangeError") {
            expect(failure, "a classified RangeError is kept as it is").toBe(typedRange);
            expect(failure).toMatchObject({ sqlState: "53200" });
            reach.reach("classified refusal kept");
          } else {
            expect(failure).toBeInstanceOf(WritePathInvariantError);
            expect(failure).toMatchObject({
              sqlState: "XX000",
              code: "MINNOW_WRITE_PATH_INVARIANT",
            });
            if (c.error === "string rejection") {
              expect(failure?.cause).toBe("a string rejection");
              reach.reach("unclassified error typed");
            } else if (c.error === "plain Error") {
              expect(failure?.cause).toBeInstanceOf(Error);
              expect((failure?.cause as Error).message).toBe("a plain internal error");
              reach.reach("unclassified error typed");
            } else {
              expect(failure?.cause).toBeInstanceOf(
                c.error === "TypeError" ? TypeError : RangeError,
              );
              reach.reach("invariant typed");
            }
            if (c.entry === "recycle") reach.reach("recycle's flush typed");
          }
          const later = await autocommit(path, (st) =>
            st.table(table).insert(batch(ints([99_999]), ints([99_999])), null),
          ).catch((error: unknown) => error);
          expect(later, "a later write sees the same typed failure").toBe(failure);
          // The committed rows the failed flush held are replayed.
          path = await h.reopen();
          expect(await keys(path, table)).toEqual([...model].sort((a, b) => a - b));
          await h.space.audit();
          reach.reach("reopened");
        } finally {
          await h.close().catch(() => undefined);
        }
      }),
      {
        seed,
        numRuns: 16,
        examples: [
          [{ error: "TypeError", entry: "flush loop", rows: 5, writes: 3 }],
          [{ error: "RangeError", entry: "flush loop", rows: 5, writes: 3 }],
          [{ error: "store", entry: "flush loop", rows: 5, writes: 3 }],
          [{ error: "typed RangeError", entry: "flush loop", rows: 5, writes: 3 }],
          [{ error: "plain Error", entry: "flush loop", rows: 5, writes: 3 }],
          [{ error: "string rejection", entry: "flush loop", rows: 5, writes: 3 }],
          // #86 r3 review: a recycle's own flush, and an unclassified error there.
          [{ error: "TypeError", entry: "recycle", rows: 5, writes: 3 }],
          [{ error: "plain Error", entry: "recycle", rows: 5, writes: 3 }],
        ],
      },
    );
    reach.assertReached();
  });
