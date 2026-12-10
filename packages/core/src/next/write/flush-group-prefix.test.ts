/**
 * A flush writes each memtable as one row group and publishes the memtable's row count with it.
 * `GroupWriter.append` may take only a prefix of the rows it is offered: a varlen column chunk
 * stops before its byte limit (`page/writer.ts` MAX_CHUNK_BYTES, 1 GiB). The flush ignored that
 * count, so the group was published with every row counted but only the prefix stored, and the
 * next open refused the store as corrupt ("A group root's row count disagrees with its group").
 * A group that stops short must now fail the flush, typed, before anything is published: the
 * committed rows stay in the log, and the store reopens with every one of them.
 *
 * The real limit is lowered to 64 KiB through the engine's test tuning (`maxChunkBytes`), so
 * four 20 kB text values pass it: the chunk takes three.
 */
import { expect, it } from "vitest";
import type { SimDisk } from "../storage/sim-disk.js";
import type { WritePathImpl } from "./engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rowsOf,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

const LIMIT = 64 * 1024;
const MEMTABLE_ROWS = 4;

async function rows(path: WritePathImpl, tableId: number): Promise<unknown[][]> {
  const view = path.pin();
  try {
    return await rowsOf(view, tableId);
  } finally {
    view.release();
  }
}

const harness = (disk?: SimDisk, maxChunkBytes?: number) =>
  new Harness(
    "strict",
    "sim",
    MEMTABLE_ROWS,
    disk,
    maxChunkBytes === undefined ? {} : { maxChunkBytes },
  );

it("refuses a flush whose column chunk passed its byte limit, and keeps every row", async () => {
  const limited = harness(undefined, LIMIT);
  let path = await limited.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", TEXT, true)]),
        })
      ).id ?? 0;
  });
  // One statement per memtable: a flush never splits one statement's rows. Once the flush fails
  // the write path refuses later writes, so only the statements that committed count.
  const value = (id: number) => String(id % 10).repeat(20_000);
  const committed: unknown[][] = [];
  for (const ids of [
    [1, 2, 3, 4],
    [5, 6, 7, 8],
    [9, 10, 11, 12],
  ]) {
    const refused = await autocommit(path, (s) =>
      s.table(t).insert(batch(ints(ids), texts(ids.map(value))), null),
    ).then(
      () => null,
      (error: unknown) => error,
    );
    if (refused === null) committed.push(...ids.map((id) => [id, value(id)]));
  }
  expect(committed.length).toBeGreaterThanOrEqual(MEMTABLE_ROWS);
  const failed = await path.quiesce().then(
    () => null,
    (error: unknown) => error,
  );
  expect(failed).toMatchObject({ code: "MINNOW_WRITE_PATH_INVARIANT", sqlState: "XX000" });
  await limited.abandon();

  // The same disk without the lowered limit: every committed row is back, from the log.
  const plain = harness(limited.disk);
  path = await plain.open();
  expect(path.failure).toBeNull();
  expect(await rows(path, t)).toEqual(committed);
  // They now flush whole, and a second reopen reads them from the published groups.
  await path.quiesce();
  path = await plain.reopen();
  expect(await rows(path, t)).toEqual(committed);
  await plain.close();
}, 60_000);
