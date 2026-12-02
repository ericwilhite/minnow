/**
 * The engine's memoized pin figures follow every change they cover (#71 r9 perf).
 *
 * Law (memory/README.md "Execution admission", the memo list): a memo may only save reading an
 * unchanged figure again. A view's pin set's union (`ViewPinSpace`, kept under the reader
 * registry's version plus the engine's state-pin version) equals what the view keeps read fresh
 * (`Snapshot.blockedBytes`) after a commit supersedes its state, after a hold is registered for
 * it, and after an older reader closes. A waiting query's holdings (`QueryRuntime.waitingHoldings`,
 * kept while its writer is the same) name the writer it waits beside now.
 */
import { expect, it } from "vitest";
import { QueryRuntime } from "../exec/run.js";
import { chunkReads } from "../exec/scan.js";
import type { LentHoldings } from "../memory/governor.js";
import { StorageCore } from "./storage-core.js";

it("a view's memoized union follows a superseding commit, a new hold and an older reader's close", async () => {
  // Memtables of 4 rows: the inserts below flush, so a new root supersedes the view's state.
  const db = await new StorageCore(4).open();
  const path = db.harness.path;
  try {
    await db.execute("CREATE TABLE t (v INT)");
    await db.execute("INSERT INTO t VALUES (1)");
    const older = path.pin();
    const view = path.pin();
    const union = () => view.pinSet().space.union([view.pinSet()]);
    const agree = (stage: string) => {
      // Read twice: the second read is the memoized one.
      expect(union(), stage).toBe(view.blockedBytes());
      expect(union(), `${stage}, memoized`).toBe(view.blockedBytes());
    };
    agree("current state");
    // A commit supersedes the view's state: its root is kept for it now.
    const before = union();
    for (let i = 0; i < 20; i++) await db.execute("INSERT INTO t VALUES ($1)", [i]);
    await path.quiesce();
    agree("superseded");
    expect(union(), "a superseded state keeps its root").toBeGreaterThan(before);
    // A hold registered after both readers opened keeps its bytes for them.
    let released = false;
    path.shared.readers.holdUntilOlderClose(
      () => {
        released = true;
      },
      () => 4096,
    );
    agree("with a hold");
    // The older reader closes: the hold still waits for this view.
    older.release();
    agree("an older reader closed");
    expect(released).toBe(false);
    view.release();
    expect(released).toBe(true);
  } finally {
    await db.close();
  }
});

it("a waiting query's holdings name the writer it waits beside now", async () => {
  const db = await new StorageCore().open();
  try {
    await db.execute("CREATE TABLE t (v INT)");
    const view = db.harness.path.pin();
    const lowered = db.lowerer.lower("SELECT v FROM t", db.context());
    if (lowered.kind !== "query") throw new Error("a query lowers to a plan");
    let writer: LentHoldings | null = null;
    const stop = new AbortController();
    const runtime = new QueryRuntime(
      lowered.plan,
      {
        snapshot: view,
        statement: null,
        writerHoldings: () => writer,
        parameters: [],
        statementTime: 0n,
        governor: db.harness.governor,
        reads: chunkReads,
        spill: db.spill,
        queryId: 1,
        sequences: null,
        sequenceSession: null,
        returning: "atExecuted",
      },
      view,
      stop.signal,
    );
    try {
      expect(runtime.waitingHoldings().lent).toBeUndefined();
      const first: LentHoldings = { grants: [], retained: () => 1 };
      writer = first;
      expect(runtime.waitingHoldings().lent).toBe(first);
      expect(runtime.waitingHoldings().lent).toBe(first);
      const second: LentHoldings = { grants: [], retained: () => 2 };
      writer = second;
      expect(runtime.waitingHoldings().lent).toBe(second);
      writer = null;
      expect(runtime.waitingHoldings().lent).toBeUndefined();
    } finally {
      await runtime.close();
      view.release();
    }
  } finally {
    await db.close();
  }
});
