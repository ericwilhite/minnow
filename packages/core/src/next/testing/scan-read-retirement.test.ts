/**
 * A cancelled query's resources are all given back once its execution has settled
 * (`Execution.settled()`, the owner's resource fence), even when the cancel arrives while a scan
 * is suspended inside a read. LIVE-RUNTIME-GOVERNOR-LEAK: a cancelled live re-execution's scan
 * was streaming a 1 MiB value from a memtable when the live query closed; the drive ended at once
 * on the abort, the execution settled, and the read finished after it, keeping the scan's grant
 * (3,216,940 B, closing) and the view pin that holds the write path's memory (1,192,456 B) past
 * the owner's close: `live-runtime`'s pressure test then found 4,409,396 B held. Law: once
 * `settled()` resolves, every grant of the query is closed, no read the query started is still
 * running, and the governor holds what it held before the query (exec/executor.ts "Native
 * `settled()` is a separate resource fence for owner retirement").
 *
 * Every case passes a caller signal, as the live runtime does: a read registered on that signal
 * rather than the execution's own is not waited for. The cases hold a read at different points:
 * the first streamed value of recent rows, the second (a later suspension of the same scan), a
 * stored group's value load, and the value load of a late fetch (`ORDER BY k LIMIT 1`).
 */
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { Governor, type Grant } from "../memory/governor.js";
import { ChunkReader } from "../page/reader.js";
import { taskClock } from "../task.js";
import { MemoryReads } from "../write/memory-read.js";
import { MemorySegmentScan } from "../exec/memory-scan.js";
import { autocommit, batch, ints, texts } from "../write/test-support.js";
import { StorageCore } from "./storage-core.js";

/** The task yield the next armed call takes instead of the worker's (`holdHintYield`). */
const yields = vi.hoisted(() => ({ next: null as Promise<void> | null }));
vi.mock("../task.js", async (original) => {
  const task = await original<typeof import("../task.js")>();
  return {
    ...task,
    yieldTask: () => {
      const held = yields.next;
      yields.next = null;
      return held ?? task.yieldTask();
    },
  };
});

const held = new Map<Grant, number>();
Governor.observeHoldings = (grant, delta) => {
  held.set(grant, (held.get(grant) ?? 0) + delta);
};
afterAll(() => {
  Governor.observeHoldings = null;
});
afterEach(() => {
  vi.restoreAllMocks();
  held.clear();
});

/** The query's grants that still hold bytes. */
function queryHeld(queryId: number): Record<string, number> {
  const out: Record<string, number> = {};
  for (const [grant, bytes] of held)
    if (bytes !== 0 && grant.label.startsWith(`query#${String(queryId)}/`))
      out[grant.label] = bytes;
  return out;
}

interface Hold {
  readonly reached: Promise<void>;
  release(): void;
}

function gate(): Hold & { reach(): void; wait: Promise<void> } {
  let reach = (): void => undefined,
    release = (): void => undefined;
  const reached = new Promise<void>((resolve) => {
    reach = resolve;
  });
  const wait = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { reached, release, reach, wait };
}

/** Holds the `skip + 1`-th streamed value read after its first part until `release`. */
function holdStream(skip: number): Hold {
  const original = Object.getOwnPropertyDescriptor(ChunkReader.prototype, "valueParts")?.value as (
    this: ChunkReader,
    row: number,
  ) => AsyncGenerator<Uint8Array>;
  const hold = gate();
  let streams = 0;
  vi.spyOn(ChunkReader.prototype, "valueParts").mockImplementation(async function* (
    this: ChunkReader,
    row: number,
  ) {
    const index = streams++;
    let first = true;
    for await (const part of original.call(this, row)) {
      yield part;
      if (first && index === skip) {
        hold.reach();
        await hold.wait;
      }
      first = false;
    }
  });
  return hold;
}

/** Holds the first value load that suspends, once its values are loaded and charged. */
function holdValueLoad(): Hold {
  const original = Object.getOwnPropertyDescriptor(ChunkReader.prototype, "loadValues")?.value as (
    this: ChunkReader,
    from: number,
    to: number,
  ) => unknown;
  const hold = gate();
  let hit = false;
  vi.spyOn(ChunkReader.prototype, "loadValues").mockImplementation(function (
    this: ChunkReader,
    from: number,
    to: number,
  ) {
    const result = original.call(this, from, to) as Promise<void> | void;
    if (hit || !(result instanceof Promise)) return result;
    hit = true;
    return result.then(async () => {
      hold.reach();
      await hold.wait;
    });
  });
  return hold;
}

/**
 * Holds the first recent-rows sizing hint of a scan at its first task yield: the task clock is
 * due as the hint starts, so it yields (memory-read.ts `pause`) with its scratch charged and the
 * view's cursor watched. LIVE_CLOSE_GOVERNOR_RESIDUE: the live re-execution's scan was cancelled
 * here on CI (`live-runtime` seed 8821), at a yield only a loaded runner takes.
 */
function holdHintYield(): Hold {
  const original = Object.getOwnPropertyDescriptor(MemoryReads.prototype, "hint")?.value as (
    this: MemoryReads,
    ...args: unknown[]
  ) => unknown;
  const scanNext = Object.getOwnPropertyDescriptor(MemorySegmentScan.prototype, "next")?.value as (
    this: MemorySegmentScan,
    ...args: unknown[]
  ) => unknown;
  const hold = gate();
  // Only the scan's own hint: the query's sizing reads hints too, and fences them already.
  let scanning = false,
    hit = false;
  vi.spyOn(MemorySegmentScan.prototype, "next").mockImplementation(function (
    this: MemorySegmentScan,
    ...args: unknown[]
  ) {
    scanning = true;
    try {
      return scanNext.apply(this, args) as never;
    } finally {
      scanning = false;
    }
  });
  vi.spyOn(MemoryReads.prototype, "hint").mockImplementation(function (
    this: MemoryReads,
    ...args: unknown[]
  ) {
    if (hit || !scanning) return original.apply(this, args) as never;
    hit = true;
    const now = taskClock.now;
    taskClock.now = () => Number.MAX_SAFE_INTEGER;
    yields.next = hold.wait;
    try {
      const result = original.apply(this, args);
      expect(yields.next, "the hint yielded a task").toBe(null);
      hold.reach();
      return result as never;
    } finally {
      yields.next = null;
      taskClock.now = now;
    }
  });
  return hold;
}

const turns = async (count: number): Promise<void> => {
  for (let i = 0; i < count; i++) await new Promise((resolve) => setImmediate(resolve));
};

const BIG = "x".repeat(1 << 20);

interface Case {
  readonly name: string;
  readonly sql: string;
  /** Values of v for k = 1, 2, …: each row its own memtable write. */
  readonly rows: readonly string[];
  /** recent: the view pinned before the flush publishes its memtable, so it reads the rows as
   * recent rows through the published group's pages (a streamed read). stored: pinned after.
   * memtable: pinned while the memtables are unpublished, so it reads them in memory. */
  readonly layout: "recent" | "stored" | "memtable";
  readonly hold: () => Hold;
  readonly abort: "cancel" | "signal";
  /** Run once in full first, so the page cache's bytes are not the query's (a warmed stored
   * value load would not suspend). */
  readonly warm: boolean;
}

const cases: readonly Case[] = [
  {
    name: "a recent value's stream, cancelled",
    sql: "SELECT v FROM t",
    rows: [BIG, "y"],
    layout: "recent",
    hold: () => holdStream(0),
    abort: "cancel",
    warm: true,
  },
  {
    name: "a recent value's stream, the caller's signal aborted",
    sql: "SELECT v FROM t",
    rows: [BIG, "y"],
    layout: "recent",
    hold: () => holdStream(0),
    abort: "signal",
    warm: true,
  },
  {
    // The scan's first suspension has already ended: only a retirement of the step in flight at
    // the abort, not of the scan's first step, waits for this one.
    name: "the second recent value's stream",
    sql: "SELECT v FROM t",
    rows: [BIG, BIG, "y"],
    layout: "recent",
    hold: () => holdStream(1),
    abort: "signal",
    warm: true,
  },
  {
    name: "a stored group's value load",
    sql: "SELECT v FROM t",
    rows: [BIG, "y"],
    layout: "stored",
    hold: holdValueLoad,
    abort: "signal",
    warm: false,
  },
  {
    name: "a memtable read's sizing hint at a task yield",
    sql: "SELECT v FROM t",
    rows: [BIG, "y"],
    layout: "memtable",
    hold: holdHintYield,
    abort: "cancel",
    warm: false,
  },
  {
    // The late fetch's own TableScan (exec/late-fetch.ts), not the plan's.
    name: "a late fetch's value load",
    sql: "SELECT v FROM t ORDER BY k LIMIT 1",
    rows: [BIG, "y"],
    layout: "recent",
    hold: holdValueLoad,
    abort: "cancel",
    warm: true,
  },
];

it.each(cases)(
  "a query cancelled while its scan reads ($name) settles only once the read ends",
  async (c) => {
    // A background flush publishes only once this gate opens: in the recent layout, the
    // memtables the writes below fill are published after the pin, never before it (otherwise a
    // value may already be a stored group's, and the hold below never comes).
    let open: (() => void) | null = null,
      gate: Promise<void> = Promise.resolve();
    const core = await new StorageCore(1, { beforeFlushPublish: () => gate }).open();
    if (c.layout !== "stored")
      gate = new Promise<void>((resolve) => {
        open = resolve;
      });
    try {
      await core.execute("CREATE TABLE t (k int PRIMARY KEY, v text)");
      const table = core.harness.path.catalog.tables.find((def) => def.name === "t");
      if (table === undefined) throw new Error("table t missing");
      // Written by the write API: SQL text is capped at 1 MiB. Each row starts a memtable, so the
      // ones before the last are full and flushable.
      for (let k = 0; k < c.rows.length; k++)
        await autocommit(core.harness.path, (statement) =>
          statement.table(table.id).insert(batch(ints([k + 1]), texts([c.rows[k] ?? ""])), null),
        );
      const prepared = core.prepare(c.sql);
      let snapshot;
      if (c.layout === "recent") {
        snapshot = core.harness.path.pin();
        gate = Promise.resolve();
        (open as (() => void) | null)?.();
        await core.harness.path.quiesce();
      } else if (c.layout === "stored") {
        await core.harness.path.quiesce();
        snapshot = core.harness.path.pin();
      } else snapshot = core.harness.path.pin();
      const governor = core.harness.governor;
      const run = (queryId: number, signal: AbortSignal) =>
        prepared.execute({
          snapshot,
          statement: null,
          parameters: [],
          statementTime: 0n,
          governor,
          spill: core.spill,
          queryId,
          signal,
          reads: { open: (pages, chunk, options) => ChunkReader.open(pages, chunk, options) },
          sequences: null,
          sequenceSession: null,
          returning: "atExecuted",
        });
      if (c.warm) {
        const warm = run(1, new AbortController().signal);
        for (let frame; (frame = await warm.results.next()) !== null;) frame.release();
        await (warm.settled?.() ?? warm.delivered);
      }
      const before = governor.usedBytes;
      const hold = c.hold();
      const controller = new AbortController();
      const execution = run(2, controller.signal);
      let atSettle: Record<string, number> | null = null;
      const fence = (execution.settled?.() ?? execution.delivered)
        .catch(() => undefined)
        .then(() => {
          atSettle = queryHeld(2);
        });
      void execution.executed.catch(() => undefined);
      const consume = (async () => {
        try {
          for (let frame; (frame = await execution.results.next()) !== null;) frame.release();
        } catch {
          /* cancelled */
        }
      })();
      const reached = await Promise.race([
        hold.reached.then(() => true),
        consume.then(() => false),
      ]);
      expect(reached, "the hold was reached before the query ended").toBe(true);
      const reason = new Error("cancelled mid-read");
      if (c.abort === "cancel") execution.cancel(reason);
      else controller.abort(reason);
      await turns(32);
      expect(atSettle, "settled while its scan's read was still in flight").toBe(null);
      hold.release();
      await fence;
      await consume;
      expect(atSettle, "a grant of the query held at its settlement").toEqual({});
      snapshot.release();
      if (c.warm) expect(governor.usedBytes, "held once the query settled").toBe(before);
    } finally {
      (open as (() => void) | null)?.();
      await core.close();
    }
  },
);
