/**
 * A flush writes each memtable as one row group and publishes the memtable's row count with it.
 * `GroupWriter.append` may take only a prefix of the rows it is offered (a column chunk at its
 * byte limit, `page/writer.ts` MAX_CHUNK_BYTES). The flush ignored that count: the group was
 * published with every row counted but only the prefix stored, and the next open refused the
 * store as corrupt. A group that stops short must now fail the flush, typed, before anything is
 * published, so the committed rows stay in the log and the store reopens with all of them.
 *
 * The 1 GiB chunk limit is not reachable in a unit test, so the group writer is made to take one
 * row of each offer, as it does at that limit.
 */
import { afterEach, expect, it, vi } from "vitest";
import { GroupWriter } from "../page/writer.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rowsOf,
  tableInput,
} from "./test-support.js";
import type { WritePathImpl } from "./engine.js";

afterEach(() => {
  vi.restoreAllMocks();
});

async function rows(path: WritePathImpl, tableId: number): Promise<unknown[][]> {
  const view = path.pin();
  try {
    return await rowsOf(view, tableId);
  } finally {
    view.release();
  }
}

it("fails a flush whose group took only some rows, and keeps every row", async () => {
  const harness = new Harness("strict", "memory", 4);
  let path = await harness.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false)]),
        })
      ).id ?? 0;
  });
  // The group writer takes one row of each offer, as it does at its chunk byte limit.
  const original: GroupWriter["append"] = Reflect.get(GroupWriter.prototype, "append");
  const spy = vi.spyOn(GroupWriter.prototype, "append").mockImplementation(function (
    this: GroupWriter,
    columns,
    count,
    from,
  ) {
    return Reflect.apply(original, this, [columns, Math.min(count, 1), from]);
  });
  // One statement per memtable (4 rows each): a flush never splits one statement's rows.
  // Once the flush fails the write path refuses later writes: only committed rows count.
  const committed: number[][] = [];
  for (const ids of [[1, 2, 3, 4], [5, 6, 7, 8], [9]]) {
    const refused = await autocommit(path, (s) => s.table(t).insert(batch(ints(ids)), null)).then(
      () => null,
      (error: unknown) => error,
    );
    if (refused === null) committed.push(...ids.map((id) => [id]));
  }
  expect(committed.length).toBeGreaterThanOrEqual(4);
  const failed = await path.quiesce().then(
    () => null,
    (error: unknown) => error,
  );
  expect(spy).toHaveBeenCalled();
  expect(failed).toMatchObject({ code: "MINNOW_WRITE_PATH_INVARIANT", sqlState: "XX000" });
  spy.mockRestore();
  path = await harness.crash();
  expect(path.failure).toBeNull();
  expect(await rows(path, t)).toEqual(committed);
  await harness.close();
}, 60_000);
