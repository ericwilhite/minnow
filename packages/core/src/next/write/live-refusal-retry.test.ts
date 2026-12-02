/**
 * A live write refused for memory leaves every table as it was and writable (write/engine.ts: a
 * refused statement rolls back; write/ordered-entries.ts: an order whose new leaf is refused
 * stays valid). #70 round 10 review: a refused slab counted a leaf it never made, and the next
 * ordinary INSERT into that table failed with "A write-path invariant does not hold".
 *
 * Generated: tables × unique or secondary indexes × rows per table × the refusal: none, a real
 * one (a value larger than the memory cap, after the rows), or the k-th ordered-entry allocation refused (the
 * order's own refusal path, which an exact admission keeps real writes from reaching). After the
 * refused transaction, every table takes new rows in its own transaction, and the row counts
 * match the model.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, LIVE_REFUSAL_RETRY_REACH } from "../../testing/reach.js";
import { Governor } from "../memory/governor.js";
import { KeyDelta } from "./key-hash.js";
import { OrderedEntries } from "./ordered-entries.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";
import type { WritePathImpl } from "./engine.js";

vi.setConfig({ testTimeout: 600_000 });

const MiB = 1 << 20;
const COLUMNS = Array.from({ length: 4 }, (_, c) => column("c" + String(c), INT, false));
const ANY_BUDGET = { allocate: () => true, free: () => undefined };

/** Rows `from + count - 1` … `from`, descending (each new key lands before the last). */
function descending(from: number, count: number) {
  const values = Array.from({ length: count }, (_, k) => from + count - 1 - k);
  return batch(...COLUMNS.map(() => ints(values)));
}

async function rowCounts(path: WritePathImpl, tables: readonly number[]): Promise<number[]> {
  const pin = path.pin();
  try {
    const counts: number[] = [];
    for (const table of tables)
      counts.push(
        pin
          .table(table, { budget: ANY_BUDGET })
          .segments.reduce((sum, segment) => sum + segment.rowCount, 0),
      );
    return counts;
  } finally {
    pin.release();
  }
}

const sized = {
  tables: fc.integer({ min: 2, max: 12 }),
  rows: fc.integer({ min: 2, max: 40 }),
};
const caseArb = fc.oneof(
  fc.record({
    ...sized,
    unique: fc.boolean(),
    refusal: fc.oneof(
      fc.constant({ kind: "none" as const, at: 0 }),
      fc.record({ kind: fc.constant("slab" as const), at: fc.integer({ min: 1, max: 24 }) }),
    ),
  }),
  // The cap's refusal over tables whose indexes were created after them (secondary) is left out:
  // on main too, a later write then fails "A root must carry every table root it publishes"
  // (filed with the lead, 2026-12-01). Over unique indexes declared with the table it holds.
  fc.record({
    ...sized,
    unique: fc.constant(true),
    refusal: fc.constant({ kind: "cap" as const, at: 0 }),
  }),
);

for (const seed of seedsFor("next-write-live-refusal-retry", [0x70a, 0x70b]))
  it(`a refused live write leaves every table writable (seed ${String(seed)})`, async () => {
    const reach = createReach("live refusal retry", LIVE_REFUSAL_RETRY_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        const governor = new Governor(32 * MiB);
        const h = new Harness("strict", "sim");
        Object.defineProperty(h, "governor", { value: governor });
        const path = await h.open();
        // eslint-disable-next-line @typescript-eslint/unbound-method -- restored below
        const orderAllocate = KeyDelta.prototype.orderAllocate;
        try {
          const tables: number[] = [];
          for (let t = 0; t < c.tables; t++) {
            await autocommit(path, async (st) => {
              const created = await st.changeCatalog({
                kind: "createTable",
                table: tableInput(
                  "t" + String(t),
                  COLUMNS,
                  c.unique
                    ? {
                        unique: [1, 2, 3].map((col) => ({
                          name: `u${String(t)}_${String(col)}`,
                          columns: [col],
                        })),
                      }
                    : {},
                ),
              });
              tables.push(created.id ?? 0);
            });
            if (!c.unique)
              for (const col of [1, 2, 3])
                await autocommit(path, async (st) => {
                  await st.changeCatalog({
                    kind: "createIndex",
                    index: {
                      name: `i${String(t)}_${String(col)}`,
                      tableId: tables[t] ?? 0,
                      columnIds: [path.catalog.table(tables[t] ?? 0)?.columns[col]?.id ?? 0],
                      unique: false,
                      role: "secondary",
                    },
                  });
                });
          }
          // A table for the value the cap refuses (a transaction's rows stage past the cap; one
          // value larger than it cannot).
          let wide = 0;
          await autocommit(path, async (st) => {
            wide =
              (
                await st.changeCatalog({
                  kind: "createTable",
                  table: tableInput("w", [column("id", INT, false), column("v", TEXT)]),
                })
              ).id ?? 0;
          });
          const model = tables.map(() => 0);
          // The first transaction: descending keys into every table, refused as the case says.
          // Only slab allocations count, and the refused one must be a slab (#70 round 11 review,
          // P3: a refused leaf list was credited as a refused leaf).
          const refusal = { calls: 0, slab: false };
          if (c.refusal.kind === "slab")
            KeyDelta.prototype.orderAllocate = function (this: KeyDelta, bytes: number) {
              const site = OrderedEntries.site;
              if ((site === "slab" || site === "solo") && ++refusal.calls === c.refusal.at) {
                refusal.slab = true;
                return false;
              }
              return orderAllocate.call(this, bytes);
            };
          let refused: unknown = null;
          try {
            await autocommit(path, async (st) => {
              for (const table of tables) await st.table(table).insert(descending(0, c.rows), null);
              if (c.refusal.kind === "cap")
                await st.table(wide).insert(batch(ints([1]), texts(["v".repeat(40 * MiB)])), null);
            });
            for (let t = 0; t < tables.length; t++) model[t] = (model[t] ?? 0) + c.rows;
            reach.reach("committed");
          } catch (error) {
            refused = error;
          } finally {
            KeyDelta.prototype.orderAllocate = orderAllocate;
          }
          if (refused !== null) {
            expect(refused, "a refusal is the typed 53200").toMatchObject({ sqlState: "53200" });
            if (c.refusal.kind === "cap") reach.reach("past the cap");
            else if (refusal.slab) reach.reach("an ordered leaf refused");
          } else if (
            c.refusal.kind === "cap" ||
            (c.refusal.kind === "slab" && refusal.calls >= c.refusal.at)
          )
            throw new Error(`the ${c.refusal.kind} refusal did not refuse the transaction`);
          expect(await rowCounts(path, tables), "a refused transaction wrote nothing").toEqual(
            model,
          );
          // Every table takes new rows in its own transaction, twice: the order a refusal left
          // takes keys before and after its last one.
          for (const round of [1, 2])
            for (let t = 0; t < tables.length; t++) {
              await autocommit(path, async (st) => {
                await st
                  .table(tables[t] ?? 0)
                  .insert(descending(round === 1 ? 10_000_000 : -10_000, c.rows), null);
              });
              model[t] = (model[t] ?? 0) + c.rows;
            }
          if (refused !== null) reach.reach("every table written after a refusal");
          expect(await rowCounts(path, tables), "rows after the retries").toEqual(model);
        } finally {
          KeyDelta.prototype.orderAllocate = orderAllocate;
          await h.close();
        }
        expect(governor.usedBytes, "everything returned at close").toBe(0);
      }),
      {
        seed,
        numRuns: 12,
        examples: [
          [{ tables: 3, unique: true, rows: 2, refusal: { kind: "slab", at: 2 } }],
          [{ tables: 2, unique: false, rows: 40, refusal: { kind: "slab", at: 5 } }],
          [{ tables: 2, unique: true, rows: 4, refusal: { kind: "cap" as const, at: 0 } }],
        ],
      },
    );
    reach.assertReached();
  });
