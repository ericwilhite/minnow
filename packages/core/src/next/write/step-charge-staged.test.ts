/**
 * A staged group's memtable is admitted for what replay makes (write/engine.ts, staged commits):
 * `stagedGroupBytes` covers the memtable, its key deltas (their objects included) and its
 * deletion marks, and asks for the key deltas' objects once (#70 round 13 review, P2: they were
 * asked twice, 3,328 B more per index per step than the memtable charges).
 *
 * Law: memtable rule 2 (write/memtable.ts): every buffer is charged before it exists, and a quote
 * is what the step makes plus its stated slack, here the summaries `emptyMemtableBytes` sizes for
 * the memtable's first rows (none for integer columns beyond 4 B each).
 */
import { expect, it } from "vitest";
import type { ColumnDef, TableDef } from "../access/catalog.js";
import { KEY_DELTA_OBJECT_BYTES } from "./key-hash.js";
import { Memtable } from "./memtable.js";
import { stagedGroupBytes } from "./step-charge.js";
import { column, INT } from "./test-support.js";

it("admits a staged group's memtable for what it makes, its key deltas' objects once", () => {
  const columns = [column("id", INT), column("k", INT)].map(
    (c, id) => ({ ...c, id }) as unknown as ColumnDef,
  );
  for (const indexes of [0, 1, 4, 12])
    for (const deleted of [0, 1, 6, 7, 768, 65_536]) {
      const ids = Array.from({ length: indexes }, (_, k) => k + 1);
      const def = { id: 1, columns, indexes: ids.map((id) => ({ id })) } as unknown as TableDef;
      let held = 0,
        peak = 0;
      const charge = {
        allocate: (bytes: number) => {
          held += bytes;
          peak = Math.max(peak, held);
          return true;
        },
        free: (bytes: number) => {
          held -= bytes;
        },
      };
      const memtable = new Memtable(
        1,
        0,
        1,
        columns,
        ids,
        charge,
        undefined,
        undefined,
        false,
        undefined,
        KEY_DELTA_OBJECT_BYTES,
      );
      for (let position = 0; position < deleted; position++) memtable.deletions.set(position, 1);
      const quoted = stagedGroupBytes({ def, memtableRows: undefined, replay: true }, deleted);
      const label = `${String(indexes)} indexes, ${String(deleted)} deleted`;
      // Its peak: the marks' last resize holds the old array beside the new one.
      expect(peak, `${label}: within its admission`).toBeLessThanOrEqual(quoted);
      // The slack: four bytes a column of summaries; less than one index's objects.
      expect(quoted - peak, `${label}: asked once`).toBe(columns.length * 4);
    }
});
