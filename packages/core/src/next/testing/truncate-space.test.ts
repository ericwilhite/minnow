/**
 * Truncating a large table frees its storage through the ordinary publication path, without
 * reading its rows (write/engine.ts `#finalizeTruncate`: the replaced root's extents are walked
 * from its metadata and retired by the next root).
 *
 * Law: the lead's ruling for TRUNCATE (2026-12-01): a truncate of a large table frees its
 * storage through the normal maintenance path, with charged memory and no full-table read;
 * R25 (access/write-path.ts `ExtentDeltaSink`): every root reaches what its extent list names
 * (the audit). Repeated load-and-truncate cycles keep the store's used bytes bounded.
 */
import { expect, it, vi } from "vitest";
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

it("truncating a large table frees its storage without reading its rows", async () => {
  const h = new Harness("strict", "sim", 64);
  let counting = false;
  let readBytes = 0;
  h.onSpace = (space) => {
    const read = space.read.bind(space);
    space.read = (refs, options) => {
      if (counting) for (const ref of refs) readBytes += ref.length;
      return read(refs, options);
    };
    const peek = space.peek.bind(space);
    space.peek = (ref, options) => {
      const hit = peek(ref, options);
      if (counting && hit !== null) readBytes += ref.length;
      return hit;
    };
  };
  const path = await h.open();
  try {
    let t = 0;
    await autocommit(path, async (st) => {
      t =
        (
          await st.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", INT)]),
          })
        ).id ?? 0;
    });
    const v = path.catalog.table(t)?.columns[1]?.id ?? 0;
    await autocommit(path, (st) =>
      st.changeCatalog({
        kind: "createIndex",
        index: { tableId: t, name: "t_v", columnIds: [v], unique: false, role: "secondary" },
      }),
    );
    const used = () => h.space.stats.dataBytes - h.space.stats.freeBytes;
    const after: number[] = [];
    let next = 0;
    for (let cycle = 0; cycle < 6; cycle++) {
      const rows = 40 * 256;
      for (let b = 0; b < 40; b++) {
        const ids = Array.from({ length: 256 }, () => next++);
        await autocommit(path, (st) => st.table(t).insert(batch(ints(ids), ints(ids)), null));
      }
      await path.quiesce();
      // The yardstick: what reading the whole table costs, measured the same way.
      counting = true;
      readBytes = 0;
      const view = path.pin();
      expect((await rowsOf(view, t)).length).toBe(rows + (cycle > 0 ? 1 : 0));
      view.release();
      const tableBytes = readBytes;
      expect(tableBytes, "a full read reads the stored rows").toBeGreaterThan(16 * 1024);
      readBytes = 0;
      await autocommit(path, (st) => st.changeCatalog({ kind: "truncateTable", tableId: t }));
      // The next root carries the empty table and retires the replaced one's extents.
      await autocommit(path, (st) => st.table(t).insert(batch(ints([next]), ints([next++])), null));
      await path.quiesce();
      counting = false;
      expect(
        readBytes,
        `no full-table read (a full read is ${String(tableBytes)} bytes)`,
      ).toBeLessThan(tableBytes / 4);
      await h.space.audit();
      after.push(used());
    }
    const first = after[0] ?? 0;
    for (const bytes of after)
      expect(bytes, `used bytes stay bounded: ${JSON.stringify(after)}`).toBeLessThan(
        first * 1.25 + 64 * 1024,
      );
  } finally {
    await h.close();
  }
  expect(h.governor.usedBytes, "everything returned at close").toBe(0);
});

/**
 * The retirement walk's inventory grows with the replaced table's extent count (#88 review: it
 * was uncharged, one reference and one key per extent). Each entry is charged to the metadata
 * budget for the life of the publication that retires it: while that publication prepares its
 * extent list, the charge covers every extent it releases, and it is returned when the
 * publication settles.
 */
it("the retirement walk's inventory is charged per extent while it is held", async () => {
  const measured: Array<{ released: number; charged: number; after: number }> = [];
  for (const rows of [1024, 16_384]) {
    const h = new Harness("strict", "sim", 64, undefined, { merges: { mode: "manual" } });
    let counting = false;
    let released = 0;
    let charged = 0;
    let path: Awaited<ReturnType<Harness["open"]>> | null = null;
    h.extentDeltas = {
      prepare(_attempt, delta) {
        if (counting && delta.released.length > released) {
          released = delta.released.length;
          charged = path?.retirementInventoryBytes ?? 0;
        }
        return null;
      },
      commit: () => undefined,
      abort: () => undefined,
    };
    try {
      path = await h.open();
      let t = 0;
      await autocommit(path, async (st) => {
        t =
          (
            await st.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0;
      });
      const v = path.catalog.table(t)?.columns[1]?.id ?? 0;
      await autocommit(path, (st) =>
        st.changeCatalog({
          kind: "createIndex",
          index: { tableId: t, name: "t_v", columnIds: [v], unique: false, role: "secondary" },
        }),
      );
      for (let from = 0; from < rows; from += 64) {
        const ids = Array.from({ length: 64 }, (_, k) => from + k);
        await autocommit(path, (st) => st.table(t).insert(batch(ints(ids), ints(ids)), null));
      }
      await path.recycleLog();
      await path.quiesce();
      await autocommit(path, (st) => st.changeCatalog({ kind: "truncateTable", tableId: t }));
      counting = true;
      // The retiring root: the table is empty, so its old extents are what it releases.
      await path.recycleLog();
      counting = false;
      measured.push({ released, charged, after: path.retirementInventoryBytes });
      await h.space.audit();
    } finally {
      await h.close();
    }
    expect(h.governor.usedBytes, "everything returned at close").toBe(0);
  }
  const [small, large] = measured as [
    { released: number; charged: number; after: number },
    { released: number; charged: number; after: number },
  ];
  expect(large.released, JSON.stringify(measured)).toBeGreaterThan(small.released * 4);
  for (const each of measured) {
    // Every extent the walk found is released by that root (its list pages add a few more).
    expect(each.charged, `charged per walked extent: ${JSON.stringify(measured)}`).toBeGreaterThan(
      (each.released - 8) * 128,
    );
    expect(each.after, "returned when the publication settled").toBe(0);
  }
});
