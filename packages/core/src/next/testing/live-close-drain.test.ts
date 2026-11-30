/**
 * An owner's close returns every byte its runs charged before it resolves (#83). Law: the
 * governor contract (memory/governor.ts rule 8, "Close returns every holding") and the owner's
 * own: once `close()` resolves, nothing is charged, checked at once.
 *
 * The race it pins: a run cancelled by the close can still have its scan's memtable read in
 * flight, parked at a task yield. The driver stops waiting for it on cancellation
 * (exec/pipeline.ts `abortable`), and the read frees its scan memory only when it resumes
 * (write/memory-read.ts `execute`'s finally). That was after the plan retired the scan's grant, the
 * run's cleanup fence (`Run.cleaned`) and the close resolved: under load, live-runtime.test.ts saw
 * 4.4 MB still charged right after close, 3 runs in 120.
 *
 * Here the read is parked on purpose: a memtable read called from a table scan
 * (exec/memory-scan) finds its task due, and the task yield it takes is held until the test lets
 * it go. Nothing else is slowed or held.
 */
import { expect, it } from "vitest";
import { taskClock } from "../task.js";
import { autocommit, batch, texts } from "../write/test-support.js";
import { setup, until } from "./live-runtime.test-support.js";

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

function stack(): string {
  const limit = Error.stackTraceLimit;
  Error.stackTraceLimit = 40;
  const trace = new Error().stack ?? "";
  Error.stackTraceLimit = limit;
  return trace;
}

/** A scan's memtable reads pause at once, and the task yields they take wait for `release`. */
function parkScanReads() {
  /* eslint-disable @typescript-eslint/unbound-method -- restored below */
  const due = taskClock.due;
  const original = globalThis.setImmediate;
  /* eslint-enable @typescript-eslint/unbound-method */
  const held: Array<() => void> = [];
  let holding = true;
  taskClock.due = function (this: typeof taskClock, interval?: number) {
    return (holding && stack().includes("exec/memory-scan")) || due.call(this, interval);
  };
  globalThis.setImmediate = ((callback: () => void, ...args: unknown[]) => {
    if (holding) {
      const trace = stack();
      if (trace.includes("write/memory-read") && trace.includes("exec/memory-scan")) {
        held.push(callback);
        return undefined as unknown as NodeJS.Immediate;
      }
    }
    return original(callback, ...(args as []));
  }) as typeof setImmediate;
  return {
    held: () => held.length,
    release() {
      if (!holding) return;
      holding = false;
      taskClock.due = due;
      globalThis.setImmediate = original;
      for (const callback of held.splice(0)) original(callback);
    },
  };
}

it("returns a cancelled run's scan memory before the owner's close resolves", async () => {
  const active = await setup(64 * 1024 * 1024);
  const governor = active.h.governor;
  let parked: ReturnType<typeof parkScanReads> | null = null;
  let closing: Promise<void> | null = null;
  try {
    await active.client.query("CREATE TABLE t (v TEXT)");
    const table = active.h.path.catalog.tables.find((def) => def.name === "t");
    if (table === undefined) throw new Error("Table t missing");
    for (let i = 0; i < 3; i++)
      await autocommit(active.h.path, (statement) =>
        statement.table(table.id).insert(batch(texts(["a".repeat(1024 * 1024)])), null),
      );
    const reads = (parked = parkScanReads());
    const query = active.client.query("SELECT v FROM t");
    query.catch(() => undefined);
    // The query's scan is parked in its memtable read.
    await until(() => reads.held() > 0);
    const before = governor.usedBytes;
    closing = active.close();
    const raced = await Promise.race([
      closing.then(() => "closed" as const),
      sleep(200).then(() => "waiting" as const),
    ]);
    // Whenever close resolves, nothing is charged: checked at once, the read still parked.
    if (raced === "closed")
      expect(governor.usedBytes, "charged when close resolved, the scan's read parked").toBe(0);
    expect(raced, "close waits for the parked read to return the scan's memory").toBe("waiting");
    expect(governor.usedBytes, "the parked read still holds memory").toBeGreaterThan(0);
    expect(before).toBeGreaterThan(0);
    reads.release();
    await closing;
    expect(governor.usedBytes, "charged when close resolved").toBe(0);
  } finally {
    parked?.release();
    if (closing === null) await active.close();
    else await closing.catch(() => undefined);
  }
});
