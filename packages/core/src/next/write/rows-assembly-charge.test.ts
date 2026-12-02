/**
 * An index build's row read charges the chunk it assembles at its real size (#70 round 8 review:
 * a one-row integer key's assembled chunk held 8,192 bytes of backing buffers against 260
 * charged, its size estimated from the values instead of the arrays the chunk allocates).
 *
 * Law (memory/governor.ts rule 2): every buffer is charged before it exists. `readIndexedRows`
 * returns what stays charged (`charged`); it must cover every backing buffer of the returned key
 * vectors, read from rows still in memory and from a stored group. And it reads only the indexed
 * columns (#70 round 8 review: over rows still in memory, 32 rows of four columns made a view of
 * every column for each row, 96 of them unsolicited).
 */
import { expect, it } from "vitest";
import { ColumnChunk } from "./columns.js";
import { readIndexedRows } from "./rows.js";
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

for (const stored of [false, true])
  for (const size of [0, 513, 8193])
    it(`charges the backing buffers of a one-row key (${size === 0 ? "an integer" : `${String(size)} bytes of text`}, ${stored ? "stored" : "in memory"})`, async () => {
      // One-row memtables: the first row is folded into a stored group by the second.
      const h = new Harness("strict", "sim", stored ? 1 : undefined);
      const path = await h.open();
      let id = 0;
      await autocommit(path, async (s) => {
        id =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("v", size > 0 ? TEXT : INT, false)]),
            })
          ).id ?? 0;
      });
      for (let row = 0; row < (stored ? 2 : 1); row++)
        await autocommit(path, (s) =>
          s
            .table(id)
            .insert(batch(size > 0 ? texts([String(row).repeat(size)]) : ints([3 + row])), null),
        );
      if (stored) await path.quiesce();
      const view = path.pin();
      try {
        let held = 0;
        const budget = {
          allocate: (bytes: number) => {
            held += bytes;
            return true;
          },
          free: (bytes: number) => {
            held -= bytes;
          },
        };
        const table = view.table(id, { budget });
        if (stored) expect(table.segments[0]?.kind, "the row is in a stored group").toBe("group");
        const key = table.columns[0]?.id ?? -1;
        const read = await readIndexedRows(table, [table.rowId(0)], budget, new Set([key]));
        const vector = read.vectors[0];
        if (vector?.form !== "flat") throw new Error("the key vector is flat");
        const buffers = new Set<ArrayBufferLike>();
        for (const part of Object.values(vector.data))
          if (ArrayBuffer.isView(part)) buffers.add(part.buffer);
        let backing = 0;
        for (const buffer of buffers) backing += buffer.byteLength;
        expect(backing, "the key vector has backing buffers").toBeGreaterThan(0);
        expect(read.charged, `${String(backing)} bytes of backing buffers`).toBeGreaterThanOrEqual(
          backing,
        );
        budget.free(read.charged);
        expect(held, "everything else the read charged is returned").toBeGreaterThanOrEqual(0);
      } finally {
        view.release();
        await h.close();
      }
    });

it("reads only the indexed columns of rows still in memory", async () => {
  const h = new Harness("strict", "sim");
  const path = await h.open();
  let id = 0;
  await autocommit(path, async (s) => {
    id =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput(
            "t",
            ["id", "payload1", "payload2", "payload3"].map((name) => column(name, INT, false)),
          ),
        })
      ).id ?? 0;
  });
  const ids = Array.from({ length: 32 }, (_, k) => k);
  await autocommit(path, (s) =>
    s.table(id).insert(batch(ints(ids), ints(ids), ints(ids), ints(ids)), null),
  );
  const snapshot = path.pin();
  const view = Object.getOwnPropertyDescriptor(ColumnChunk.prototype, "view");
  const calls = new Map<ColumnChunk, number>();
  try {
    const budget = { allocate: () => true, free: () => undefined };
    const table = snapshot.table(id, { budget });
    expect(table.segments[0]?.kind, "the rows are in memory").toBe("memory");
    const memtable = table.tableView.memtables[0];
    if (memtable === undefined) throw new Error("the rows are in a memtable");
    const sources = memtable.chunks.map((chunks) => chunks[0]);
    // Wrapped and called with its own `this` (restored from the descriptor below).
    // eslint-disable-next-line @typescript-eslint/unbound-method
    const original = ColumnChunk.prototype.view;
    ColumnChunk.prototype.view = function (
      this: ColumnChunk,
      ...args: Parameters<ColumnChunk["view"]>
    ) {
      calls.set(this, (calls.get(this) ?? 0) + 1);
      return original.apply(this, args);
    };
    const read = await readIndexedRows(
      table,
      ids.map((k) => table.rowId(k)),
      budget,
      new Set([table.columns[0]?.id ?? -1]),
    );
    expect(read.vectors[0]?.length).toBe(32);
    const byColumn = sources.map((chunk) => (chunk === undefined ? 0 : (calls.get(chunk) ?? 0)));
    expect(byColumn[0], "the indexed column is read").toBeGreaterThan(0);
    expect(byColumn.slice(1), "views of the other columns").toEqual([0, 0, 0]);
  } finally {
    if (view !== undefined) Object.defineProperty(ColumnChunk.prototype, "view", view);
    snapshot.release();
    await h.close();
  }
});
