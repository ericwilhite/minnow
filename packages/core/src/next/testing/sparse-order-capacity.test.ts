/**
 * A transaction that writes two out-of-order rows into each of many small indexed tables fits a
 * small cap (256 tables of a primary key and three unique indexes, two descending rows each,
 * commit at 24,064 and 24,256 KiB; each order's first leaf is a solo slab `ORDERED_SOLO_BYTES`
 * rather than a full slab with a leaf list and directory). Law: write/ordered-entries.ts.
 */
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  tableInput,
} from "../write/test-support.js";

const TABLES = 256;

it.each([24_064, 24_256])(
  "two descending rows in each of 256 tables fit %i KiB",
  async (kib) => {
    const columns = Array.from({ length: 4 }, (_, i) => column(`c${String(i)}`, INT, false));
    const input = batch(...columns.map(() => ints([2, 1])));
    const h = new Harness("strict", "sim");
    const governor = new Governor(kib * 1024);
    Object.defineProperty(h, "governor", { value: governor });
    const path = await h.open();
    try {
      const tables: number[] = [];
      for (let t = 0; t < TABLES; t++)
        await autocommit(path, async (s) => {
          const created = await s.changeCatalog({
            kind: "createTable",
            table: tableInput(`t${String(t)}`, columns, {
              unique: [1, 2, 3].map((c) => ({ name: `u${String(t)}_${String(c)}`, columns: [c] })),
            }),
          });
          tables.push(created.id ?? 0);
        });
      await path.quiesce();
      await autocommit(path, async (s) => {
        for (const table of tables) await s.table(table).insert(input, null);
      });
      const pin = path.pin();
      try {
        for (const table of tables) {
          const view = pin.table(table, {
            budget: { allocate: () => true, free: () => undefined },
          });
          expect(view.segments.reduce((rows, segment) => rows + segment.rowCount, 0)).toBe(2);
        }
      } finally {
        pin.release();
      }
    } finally {
      await h.close();
    }
    expect(governor.usedBytes, "everything returned").toBe(0);
  },
  300_000,
);
