/**
 * What a lookup of one key is admitted with, and what it then needs, beside a statement's own rows.
 *
 * Law (access/key-index.ts, `pointProbeMinimumBytes`): the bytes it names are enough for a probe of
 * any complete key, or it names none and the caller asks for a range cursor's. A reader that sees
 * the pending rows of its transaction probes with a range cursor, which needs more.
 */
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { encodeEqualityKey } from "../keys/key-encoding.js";
import { need } from "./bytes.js";
import { StatementImpl } from "./transaction.js";
import type { ViewIndex } from "./view.js";
import { autocommit, batch, column, Harness, INT, ints, tableInput } from "./test-support.js";

const keyOf = (id: number) => encodeEqualityKey([{ type: INT, value: id }]);

/** The rows of `id`, read in a grant of exactly the bytes the index names for it. */
async function lookup(index: ViewIndex, id: number): Promise<number> {
  const plan = index.planProbe(keyOf(id));
  const minimumBytes = index.pointProbeMinimumBytes() ?? plan.minimumBytes;
  expect(plan.minimumBytes, `key ${String(id)}`).toBeLessThanOrEqual(minimumBytes);
  const governor = new Governor(minimumBytes + (2 << 20));
  const grant = await governor.admit({ label: "lookup", minimumBytes, spillable: false });
  const cursor = plan.open({ budget: grant, signal: new AbortController().signal });
  try {
    const out = new Float64Array(4);
    return await cursor.next(out);
  } finally {
    cursor.close();
    grant.close();
    expect(governor.usedBytes).toBe(0);
  }
}

it("names enough room for a probe that sees the statement's own rows", async () => {
  const harness = new Harness("strict", "memory", 16);
  const path = await harness.open();
  try {
    let tableId = 0;
    await autocommit(path, async (s) => {
      const table = tableInput("t", [column("id", INT, false)], { primaryKey: [0] });
      tableId = need((await s.changeCatalog({ kind: "createTable", table })).id);
    });
    const ids = (from: number) => batch(ints(Array.from({ length: 16 }, (_, i) => from + i)));
    for (const from of [0, 16, 32])
      await autocommit(path, (s) => s.table(tableId).insert(ids(from), null));
    await path.quiesce();
    const indexId = need(path.catalog.table(tableId)?.primaryKey);

    const view = path.pin();
    const committed = view.index(tableId, indexId);
    expect(committed.pointProbeMinimumBytes(), "a snapshot's probe is a small one").not.toBeNull();
    for (const [id, rows] of [
      [5, 1],
      [40, 1],
      [48, 0],
    ] as const)
      expect(await lookup(committed, id)).toBe(rows);
    view.release();

    await autocommit(path, async (s) => {
      if (!(s instanceof StatementImpl)) throw new Error("Not a native statement");
      await s.table(tableId).insert(ids(48), null);
      const pending = s.current().index(tableId, indexId);
      for (const [id, rows] of [
        [5, 1],
        [48, 1],
        [64, 0],
      ] as const)
        expect(await lookup(pending, id), `pending key ${String(id)}`).toBe(rows);
    });
  } finally {
    await harness.close();
  }
});
