/**
 * The room that a caller wants for the rows of a query beside its plan (exec/executor.ts
 * `ResultRoom`), when the query fails.
 *
 * Law (`ResultRoom`): an attempt that ends before it gave a frame closes the room itself, for the
 * read may wait for others and run once more (owner/starting-over.ts). Once there was a frame, the
 * caller has something in it and closes it.
 */
import { afterAll, beforeAll, expect, it } from "vitest";
import type { ExecuteRequest } from "../exec/executor.js";
import { type Grant, Governor } from "../memory/governor.js";
import { StorageCore } from "./storage-core.js";

const governor = new Governor(64 << 20);
let core: StorageCore, room: Grant | null;
beforeAll(async () => {
  core = await new StorageCore().open();
  await core.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)");
  await core.execute("INSERT INTO t SELECT g, g FROM generate_series(1, 5000) s(g)");
  const prepare = core.executor.prepare.bind(core.executor);
  core.executor.prepare = (plan) => {
    const prepared = prepare(plan);
    const execute = (request: ExecuteRequest) =>
      prepared.execute({
        ...request,
        governor,
        resultFrameRows: 10,
        resultRoom: {
          bytes: 4 << 20,
          granted: (grant) => {
            room = grant;
          },
        },
      });
    return { ...prepared, execute };
  };
});
afterAll(() => core.close());

it.each([
  ["before its first frame closes the room", "SELECT id, 1 / (n - 1) FROM t ORDER BY id", 0],
  ["after a frame leaves the room to its caller", "SELECT id, 1 / (n - 4000) FROM t", 4 << 20],
])("a query that fails %s", async (_, sql, held) => {
  room = null;
  await expect(core.execute(sql)).rejects.toThrow("division by zero");
  expect(room).not.toBeNull();
  expect((room as Grant | null)?.held).toBe(held);
  (room as Grant | null)?.close();
  expect(governor.usedBytes).toBe(0);
});
