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
import fc from "fast-check";
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { createReach, SCAN_ABORT_POINT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { chunkReads, type ChunkReads } from "../exec/scan.js";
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
      const result = scanNext.apply(this, args);
      if (result instanceof Promise)
        return result.finally(() => {
          scanning = false;
        }) as never;
      scanning = false;
      return result as never;
    } catch (error) {
      scanning = false;
      throw error;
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
  readonly hold: (() => Hold) | "inside open";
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
    name: "a chunk reader cancelling its caller before open returns",
    sql: "SELECT v FROM t",
    rows: [BIG, "y"],
    layout: "stored",
    hold: "inside open",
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
    const submitting = gate();
    // A background flush publishes only once this gate opens: in the recent layout, the
    // memtables the writes below fill are published after the pin, never before it (otherwise a
    // value may already be a stored group's, and the hold below never comes).
    let open: (() => void) | null = null,
      flush: Promise<void> = Promise.resolve();
    const core = await new StorageCore(1, { beforeFlushPublish: () => flush }).open();
    if (c.layout !== "stored")
      flush = new Promise<void>((resolve) => {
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
        flush = Promise.resolve();
        (open as (() => void) | null)?.();
        await core.harness.path.quiesce();
      } else if (c.layout === "stored") {
        await core.harness.path.quiesce();
        snapshot = core.harness.path.pin();
      } else snapshot = core.harness.path.pin();
      const governor = core.harness.governor;
      const controller = new AbortController();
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
          // Read in place: a cursor its caller paces copies recent rows first (exec/plan.ts), and
          // its scan then reads none of their pages. The generated points draw both.
          endsByItself: c.layout === "recent",
          reads: {
            open: (pages, chunk, options) => {
              const read = ChunkReader.open(pages, chunk, options);
              if (c.hold !== "inside open" || controller.signal.aborted) return read;
              submitting.reach();
              controller.abort(new Error("cancelled while submitting the read"));
              return Promise.resolve(read).then(
                (r) => submitting.wait.then(() => r),
                (error: unknown) =>
                  submitting.wait.then(() => {
                    throw error;
                  }),
              );
            },
          },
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
      const hold = typeof c.hold === "function" ? c.hold() : submitting;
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
      const beforeRelease = atSettle;
      hold.release();
      await fence;
      await consume;
      expect(beforeRelease, "settled while its scan's read was still in flight").toBe(null);
      expect(atSettle, "a grant of the query held at its settlement").toEqual({});
      snapshot.release();
      if (c.warm) expect(governor.usedBytes, "held once the query settled").toBe(before);
    } finally {
      (open as (() => void) | null)?.();
      await core.close();
    }
  },
);

/**
 * Where a read can meet its cancellation: inside its submission (the caller's signal aborted by a
 * reader before it returns its promise: an injected `ChunkReads` is code outside the engine) or
 * while the scan waits on it. Each history draws one point of a query's run, among every
 * `reads.open`, `loadTogether`, page or value load (`load`, `loadValues`, `loadValuesOf`,
 * `loadDictionary`) and streamed value part that returns a promise, and holds that read open
 * across the cancellation. The law is the pinned cases': `settled()` waits for the read and then
 * no grant of the query holds bytes (exec/executor.ts, the resource fence).
 */
type Point = "open" | "together" | "load" | "part";
interface Injection {
  armed: boolean;
  count: number;
  target: number;
  timing: "inside" | "suspended";
  hit: Point | null;
  readonly hold: ReturnType<typeof gate>;
  abort: () => void;
}

function inject<T>(inj: Injection, point: Point, result: Promise<T>): Promise<T> {
  if (!inj.armed || inj.count++ !== inj.target) return result;
  inj.hit = point;
  const { hold } = inj;
  const later = (reach: boolean) => ({
    ok: (value: T) => {
      if (reach) hold.reach();
      return hold.wait.then(() => value);
    },
    fail: (error: unknown) => {
      if (reach) hold.reach();
      return hold.wait.then(() => {
        throw error;
      });
    },
  });
  if (inj.timing === "inside") {
    hold.reach();
    inj.abort();
    const { ok, fail } = later(false);
    return result.then(ok, fail);
  }
  const { ok, fail } = later(true);
  return result.then(ok, fail);
}

/** Every promise a scan's readers return passes `inject`. */
function injectReaders(inj: Injection): ChunkReads {
  type Method = (this: ChunkReader, ...args: unknown[]) => unknown;
  const proto = ChunkReader.prototype as unknown as Record<string, Method>;
  for (const name of ["load", "loadValues", "loadValuesOf", "loadDictionary"]) {
    const original = proto[name];
    if (original === undefined) throw new Error(`ChunkReader.${name} missing`);
    vi.spyOn(proto, name).mockImplementation(function (this: ChunkReader, ...args: unknown[]) {
      const result = original.apply(this, args);
      return result instanceof Promise ? inject(inj, "load", result) : result;
    });
  }
  const parts = proto.valueParts;
  if (parts === undefined) throw new Error("ChunkReader.valueParts missing");
  vi.spyOn(proto, "valueParts").mockImplementation(function (
    this: ChunkReader,
    ...args: unknown[]
  ) {
    const inner = parts.apply(this, args) as AsyncGenerator<Uint8Array>;
    const outer = {
      next: () => inject(inj, "part", inner.next()),
      return: (value?: unknown) => inner.return(value),
      throw: (error?: unknown) => inner.throw(error),
      [Symbol.asyncIterator]: () => outer,
    };
    return outer;
  });
  return {
    open: (pages, chunk, options) =>
      inject(inj, "open", Promise.resolve(ChunkReader.open(pages, chunk, options))),
    loadTogether: (loads) => {
      const result = chunkReads.loadTogether?.(loads);
      return result instanceof Promise ? inject(inj, "together", result) : result;
    },
  };
}

const abortReach = createReach("scan abort points", SCAN_ABORT_POINT_REACH);
interface AbortHistory {
  readonly layout: "recent" | "stored";
  /** Values of v, comma-separated; `big` is a 1 MiB value. */
  readonly rows: string;
  readonly sql: string;
  readonly timing: "inside" | "suspended";
  readonly abort: "cancel" | "signal";
  /** The caller paces it, as an open cursor's does; else it ends by itself. */
  readonly paced: boolean;
  readonly pick: number;
}

/** One query over a fresh store; returns the points it met, or null when `target` was not met. */
async function abortAt(h: AbortHistory, target: number): Promise<number | null> {
  let open: (() => void) | null = null,
    flush: Promise<void> = Promise.resolve();
  const core = await new StorageCore(1, { beforeFlushPublish: () => flush }).open();
  if (h.layout === "recent")
    flush = new Promise<void>((resolve) => {
      open = resolve;
    });
  const inj: Injection = {
    armed: false,
    count: 0,
    target,
    timing: h.timing,
    hit: null,
    hold: gate(),
    abort: () => undefined,
  };
  try {
    await core.execute("CREATE TABLE t (k int PRIMARY KEY, v text)");
    const table = core.harness.path.catalog.tables.find((def) => def.name === "t");
    if (table === undefined) throw new Error("table t missing");
    const rows = h.rows.split(",").map((v) => (v === "big" ? BIG : v));
    for (let k = 0; k < rows.length; k++)
      await autocommit(core.harness.path, (statement) =>
        statement.table(table.id).insert(batch(ints([k + 1]), texts([rows[k] ?? ""])), null),
      );
    const prepared = core.prepare(h.sql);
    let snapshot;
    if (h.layout === "recent") {
      snapshot = core.harness.path.pin();
      flush = Promise.resolve();
      (open as (() => void) | null)?.();
      await core.harness.path.quiesce();
    } else {
      await core.harness.path.quiesce();
      snapshot = core.harness.path.pin();
    }
    const reads = injectReaders(inj);
    const controller = new AbortController();
    const reason = new Error("cancelled at a read point");
    // Set once execute returns: an abort inside its synchronous start takes the caller's signal.
    const started: { execution?: ReturnType<typeof prepared.execute> } = {};
    let via: "caller signal" | "execution cancel" = "caller signal";
    inj.abort = () => {
      if (h.abort === "cancel" && started.execution !== undefined) {
        via = "execution cancel";
        started.execution.cancel(reason);
      } else controller.abort(reason);
    };
    inj.armed = true;
    const execution = (started.execution = prepared.execute({
      snapshot,
      statement: null,
      parameters: [],
      statementTime: 0n,
      governor: core.harness.governor,
      spill: core.spill,
      queryId: 2,
      signal: controller.signal,
      endsByItself: !h.paced,
      reads,
      sequences: null,
      sequenceSession: null,
      returning: "atExecuted",
    }));
    let atSettle: Record<string, number> | null = null;
    const fence = (execution.settled?.() ?? execution.delivered)
      .catch(() => undefined)
      .then(() => {
        atSettle = queryHeld(2);
      });
    void execution.executed.catch(() => undefined);
    const results = execution.results;
    const consume = (async () => {
      try {
        for (let frame; (frame = await results.next()) !== null;) frame.release();
      } catch {
        /* cancelled */
      }
    })();
    const reached = await Promise.race([
      inj.hold.reached.then(() => true),
      consume.then(() => false),
    ]);
    if (!reached) {
      // Not met (a counting history, or the point fell past the query's end): still a query.
      await fence;
      expect(atSettle, "a grant of the query held at its settlement").toEqual({});
      snapshot.release();
      return target < 0 ? inj.count : null;
    }
    if (h.timing === "suspended") inj.abort();
    await turns(32);
    const beforeRelease = atSettle;
    inj.hold.release();
    await fence;
    await consume;
    expect(
      beforeRelease,
      `settled while a read was still in flight (${String(inj.hit)} ${h.timing})`,
    ).toBe(null);
    expect(atSettle, "a grant of the query held at its settlement").toEqual({});
    snapshot.release();
    abortReach.reach(`${String(inj.hit)} ${h.timing}` as (typeof SCAN_ABORT_POINT_REACH)[number]);
    abortReach.reach(h.layout);
    abortReach.reach(via);
    abortReach.reach(h.paced ? "paced by its caller" : "ends by itself");
    return inj.count;
  } finally {
    inj.hold.release();
    vi.restoreAllMocks();
    (open as (() => void) | null)?.();
    await core.close();
  }
}

for (const seed of seedsFor("next-scan-abort-points", [0x5ca9]))
  it(`a query cancelled at any read submission or suspension settles only once the read ends (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          layout: fc.constantFrom("recent" as const, "stored" as const),
          rows: fc.constantFrom("big,y", "big,big,y", "a,b,c", "a,big,c"),
          sql: fc.constantFrom(
            "SELECT v FROM t",
            "SELECT v FROM t ORDER BY k LIMIT 1",
            "SELECT k, v FROM t WHERE k > 1",
            // A terminal full-table scan: the only form that prefetches through loadTogether.
            "SELECT * FROM t",
          ),
          timing: fc.constantFrom("inside" as const, "suspended" as const),
          abort: fc.constantFrom("cancel" as const, "signal" as const),
          paced: fc.boolean(),
          pick: fc.nat(1023),
        }),
        async (h) => {
          abortReach.beginHistory();
          // A first run over an identical fresh store counts the points; the second meets one.
          const points = await abortAt(h, -1);
          if (points === null || points === 0) return;
          await abortAt(h, h.pick % points);
        },
      ),
      { seed, numRuns: 96 },
    );
  }, 240000);

it("reaches every scan abort point", () => abortReach.assertReached());
