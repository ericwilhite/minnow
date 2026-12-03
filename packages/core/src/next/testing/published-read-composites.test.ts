/**
 * Reads of a published memtable make no native composite per cold page read (#84 round 3 review,
 * P2: each read's own controller met the step's long-lived signal in a new `AbortSignal.any`, and
 * another for the I/O; a SELECT made 2, 10 and 20 composites for 1, 5 and 10 cold reads, and 64
 * point reads through a read step 129 with the memo and 385 without). Law: next/README.md's
 * bounded-work rule (a statement's signals compose a bounded number of times, whatever its rows)
 * and next/signals.ts. The counts below are of `AbortSignal.any` calls while the statement runs.
 */
import { afterEach, expect, it } from "vitest";
import { ReaderMemo } from "../access/reader-memo.js";
import type { SpaceReader } from "../access/space.js";
import { ReadStep } from "../exec/read-step.js";
import { ChunkReader } from "../page/reader.js";
import { countingBudget } from "../storage/space-test-support.js";
import { fixture, memorySegments, readRow, ROWS } from "./published-read.test-support.js";
import { StorageCore } from "./storage-core.js";

const any = AbortSignal.any.bind(AbortSignal);
afterEach(() => {
  AbortSignal.any = any;
});
/** Counts the `AbortSignal.any` calls from now on. */
function countComposites(): () => number {
  let calls = 0;
  AbortSignal.any = (signals) => {
    calls++;
    return any(signals);
  };
  return () => calls;
}

it("a SELECT over a published memtable composes a bounded number of times, whatever its size", async () => {
  const counts: number[] = [];
  for (const n of [4096, 32_768]) {
    const core = await new StorageCore(n).open();
    let pin: ReturnType<typeof core.harness.path.pin> | undefined;
    try {
      await core.execute("CREATE TABLE t(id int PRIMARY KEY, v text)");
      await core.execute(
        `INSERT INTO t SELECT i, '${"x".repeat(240)}' || i FROM generate_series(1, ${String(n)}) i`,
      );
      // An older pin keeps the memtable; the next insert publishes it.
      pin = core.harness.path.pin();
      await core.execute(`INSERT INTO t VALUES (${String(n + 1)}, 'last')`);
      await core.harness.path.quiesce();
      const prepared = core.prepare("SELECT id, v FROM t ORDER BY v");
      const composites = countComposites();
      const run = prepared.execute({
        snapshot: pin,
        statement: null,
        parameters: [],
        statementTime: 0n,
        governor: core.harness.governor,
        spill: core.spill,
        queryId: 50,
        reads: { open: (pages, chunk, options) => ChunkReader.open(pages, chunk, options) },
        sequences: null,
        sequenceSession: null,
        returning: "atExecuted",
      });
      let rows = 0;
      for (let frame = await run.results.next(); frame !== null; frame = await run.results.next()) {
        rows += frame.payload.rowCount;
        frame.release();
      }
      await run.delivered;
      counts.push(composites());
      AbortSignal.any = any;
      expect(rows).toBe(n);
    } finally {
      AbortSignal.any = any;
      pin?.release();
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }
  expect(counts[1], `composites at 4,096 and 32,768 rows: ${JSON.stringify(counts)}`).toBe(
    counts[0],
  );
  expect(counts[0], "composites of one statement").toBeLessThanOrEqual(3);
}, 120_000);

it.each([true, false])(
  "64 cold point reads through a read step compose a bounded number of times (memo %s)",
  async (memoized) => {
    const { h, id, columns, insert } = await fixture();
    const caller = new AbortController();
    const budget = countingBudget(Infinity);
    const step = new ReadStep(budget, caller.signal);
    const memo = new ReaderMemo(budget, caller.signal);
    let pin: ReturnType<typeof h.path.pin> | undefined;
    try {
      await insert(0, ROWS, "a");
      await insert(ROWS, ROWS, "b");
      pin = h.path.pin();
      await insert(2 * ROWS, 1);
      await h.path.quiesce();
      const segments = await memorySegments(pin, id);
      // Every read cold: the bytes still come from the real extent space.
      const cold = {
        peek: () => null,
        read: (refs, options) => h.space.read(refs, { ...options, retain: false }),
      } as SpaceReader;
      const context = {
        budget,
        pages: step.reader(cold),
        signal: caller.signal,
        ...(memoized ? { readers: memo } : {}),
      };
      const composites = countComposites();
      for (let i = 0; i < 64; i++) {
        const offset = (i % 2) * ROWS;
        const segment = segments[i % 2];
        if (segment === undefined) throw new Error("two published segments expected");
        expect(await readRow(segment, columns, 0, context)).toEqual([
          offset,
          (i % 2 === 1 ? "b" : "a") + String(offset),
        ]);
        step.beforeDownstream();
      }
      expect(composites(), "composites over 64 cold reads").toBeLessThanOrEqual(3);
    } finally {
      AbortSignal.any = any;
      memo.close();
      await step.closed;
      pin?.release();
      await h.close();
    }
    expect(budget.used).toBe(0);
    expect(h.governor.usedBytes).toBe(0);
  },
);
