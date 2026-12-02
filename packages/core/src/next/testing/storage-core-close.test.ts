/**
 * The storage adapter's close ends what it started: an execution whose result nobody reads is
 * cancelled, not waited for (#83 round 4 review, P3: a constant SELECT's queued frame held the
 * close through 2,000 turns; main's adapter closed). A write whose statement ended and whose
 * commit has begun is the write's to finish: the close waits for its commit and its RETURNING
 * rows, and the caller gets its success (#83 round 5 review, P2: a one-row INSERT RETURNING held
 * at its WAL append was reported cancelled, and its row survived reopen). Law:
 * testing/storage-core.ts `close()` (it owns its executions; a commit is the completion point)
 * and memory/governor.ts rule 8.
 */
import { expect, it, vi } from "vitest";
import { FileStoreSession } from "../storage/file-store.js";
import { StorageCore } from "./storage-core.js";

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

it("closing the adapter with a result left unread finishes, at zero", async () => {
  const core = await new StorageCore().open();
  const run = core.start(core.prepare("SELECT 1"));
  await run.execution.executed;
  run.release();
  const state = { closed: false };
  const close = core.close().then(() => {
    state.closed = true;
  });
  for (let i = 0; i < 2000 && !state.closed; i++) await turn();
  expect(state.closed, "the close finished with the frame still queued").toBe(true);
  await close;
  expect(core.harness.governor.usedBytes).toBe(0);
});

it.each(["", " RETURNING id"])(
  "closing the adapter during a committing INSERT%s reports the commit",
  async (suffix) => {
    const core = await new StorageCore().open();
    const gate = deferred(),
      entered = deferred();
    try {
      await core.execute("CREATE TABLE t(id INT)");
      // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
      const append = FileStoreSession.prototype.appendLog;
      vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementation(async function (
        this: FileStoreSession,
        ...args: Parameters<FileStoreSession["appendLog"]>
      ) {
        entered.resolve();
        await gate.promise;
        return append.apply(this, args);
      });
      const state: { outcome: unknown; closed: boolean } = { outcome: "pending", closed: false };
      const run = core.execute(`INSERT INTO t VALUES (1)${suffix}`).then(
        (result) => (state.outcome = result),
        (error: unknown) => (state.outcome = error),
      );
      await entered.promise;
      const close = core.close().then(() => {
        state.closed = true;
      });
      for (let i = 0; i < 200; i++) await turn();
      expect(state, "the close waits for the commit underway").toEqual({
        outcome: "pending",
        closed: false,
      });
      gate.resolve();
      await Promise.all([run, close]);
      vi.restoreAllMocks();
      expect(state.outcome, "the caller gets the commit").toMatchObject({
        kind: "insert",
        rowCount: 1,
      });
      expect(core.harness.governor.usedBytes).toBe(0);
      await core.open();
      const rows = await core.execute("SELECT id FROM t");
      expect(rows.kind === "rows" && "batches" in rows ? rows.batches[0]?.length : -1).toBe(1);
    } finally {
      gate.resolve();
      vi.restoreAllMocks();
      await core.close();
    }
  },
);
