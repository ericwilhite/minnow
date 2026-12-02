/**
 * The storage adapter's close ends what it started: an execution whose result nobody reads is
 * cancelled, not waited for (#83 round 4 review, P3: a constant SELECT's queued frame held the
 * close through 2,000 turns; main's adapter closed). Law: testing/storage-core.ts `close()` (it
 * owns its executions) and memory/governor.ts rule 8.
 */
import { expect, it } from "vitest";
import { StorageCore } from "./storage-core.js";

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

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
