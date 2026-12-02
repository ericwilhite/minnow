/**
 * Parks one table scan's memtable read at its task yield, by scan kind, for close and
 * cancellation tests (#83). The read finds its task due at once (`taskClock.due`), and the task
 * yield it then takes (`setImmediate`, called from write/memory-read) is held until `release`.
 * Nothing else is slowed or held.
 *
 * - `selection`: a plan's own scan (exec/memory-scan, not under a late fetch).
 * - `payload`: a late fetch's payload scan (exec/late-fetch), which reads the winners' columns
 *   after a top-N sort.
 *
 * Also watches the event a cancelled execution's cleanup reaches when it waits for a read still
 * in flight (`QueryRuntime.readFenced`), so a test can release the read on that event, never on
 * a timer. A build without the event never fires it.
 */
import { expect } from "vitest";
import { QueryRuntime } from "../exec/run.js";
import { taskClock } from "../task.js";
import { autocommit, batch, ints, texts } from "../write/test-support.js";
import { setup, until } from "./live-runtime.test-support.js";

export type ParkedScan = "selection" | "payload";

function stack(): string {
  const limit = Error.stackTraceLimit;
  Error.stackTraceLimit = 64;
  const trace = new Error().stack ?? "";
  Error.stackTraceLimit = limit;
  return trace;
}

function matches(kind: ParkedScan, trace: string): boolean {
  if (!trace.includes("exec/memory-scan")) return false;
  const payload = trace.includes("exec/late-fetch");
  return kind === "payload" ? payload : !payload;
}

export interface ParkedRead {
  /** Whether the read is parked now. */
  readonly parked: boolean;
  /** Lets the parked read go on, and stops parking. */
  release(): void;
}

/** Parks the first memtable read of a `kind` scan from now on. */
export function parkScanRead(kind: ParkedScan): ParkedRead {
  /* eslint-disable @typescript-eslint/unbound-method -- restored by `release` */
  const due = taskClock.due;
  const original = globalThis.setImmediate;
  /* eslint-enable @typescript-eslint/unbound-method */
  let held: (() => void) | null = null;
  let holding = true;
  taskClock.due = function (this: typeof taskClock, interval?: number) {
    return (holding && held === null && matches(kind, stack())) || due.call(this, interval);
  };
  globalThis.setImmediate = ((callback: () => void, ...args: unknown[]) => {
    if (holding && held === null) {
      const trace = stack();
      if (trace.includes("write/memory-read") && matches(kind, trace)) {
        held = callback;
        return undefined as unknown as NodeJS.Immediate;
      }
    }
    return original.apply(globalThis, [callback, ...(args as [])]);
  }) as typeof setImmediate;
  return {
    get parked() {
      return held !== null && holding;
    },
    release() {
      if (!holding) return;
      holding = false;
      taskClock.due = due;
      globalThis.setImmediate = original;
      const callback = held;
      held = null;
      if (callback !== null) original(callback);
    },
  };
}

export interface ReadFenceWatch {
  /** Settles when a cleanup first waits for a read in flight; never, on a build without it. */
  readonly reached: Promise<void>;
  readonly count: number;
  restore(): void;
}

/** Watches `QueryRuntime.readFenced` (#83 round 3), when this build has it. */
export function watchReadFence(): ReadFenceWatch {
  const prototype = QueryRuntime.prototype as unknown as { readFenced?: () => void };
  const original = prototype.readFenced;
  let count = 0;
  let reach: () => void = () => undefined;
  const reached = new Promise<void>((resolve) => {
    reach = resolve;
  });
  if (original !== undefined)
    prototype.readFenced = function (this: unknown) {
      count++;
      reach();
      original.call(this);
    };
  return {
    reached,
    get count() {
      return count;
    },
    restore() {
      if (original !== undefined) prototype.readFenced = original;
    },
  };
}

/** Event-loop turns a test allows for an event before it reports it missing (a bound on a hang,
 * never what orders a passing run). */
export const EVENT_TURNS = 2000;

/** `count` event-loop turns (macrotasks), not a duration. */
export async function turns(count: number): Promise<void> {
  for (let i = 0; i < count; i++) await new Promise<void>((resolve) => setImmediate(resolve));
}

const PAYLOAD_COLUMNS = Array.from({ length: 24 }, (_, c) => `c${String(c)}`);

const QUERIES: Record<ParkedScan, string> = {
  selection: "SELECT v FROM big",
  payload: "SELECT * FROM wide ORDER BY c0, c1 LIMIT 5",
};

async function fill(active: Awaited<ReturnType<typeof setup>>): Promise<void> {
  await active.client.query("CREATE TABLE big (v TEXT)");
  await active.client.query(
    `CREATE TABLE wide (id INT PRIMARY KEY, ${PAYLOAD_COLUMNS.map((c) => `${c} INT`).join(", ")})`,
  );
  const big = active.h.path.catalog.tableByName("big");
  const wide = active.h.path.catalog.tableByName("wide");
  if (big === undefined || wide === undefined) throw new Error("tables missing");
  for (let i = 0; i < 3; i++)
    await autocommit(active.h.path, (statement) =>
      statement.table(big.id).insert(batch(texts(["a".repeat(1024 * 1024)])), null),
    );
  const ids = Array.from({ length: 64 }, (_, i) => i);
  await autocommit(active.h.path, (statement) =>
    statement
      .table(wide.id)
      .insert(
        batch.apply(null, [
          ints(ids),
          ...PAYLOAD_COLUMNS.map((_, c) => ints(ids.map((i) => (64 - i) * 2 + c))),
        ]),
        null,
      ),
  );
}

/** One close beside a parked `kind` read; returns what was charged when close resolved. */
export async function closeBesideParkedRead(
  kind: ParkedScan,
  consumer: "ordinary" | "live",
  /** Work before the read is parked (a generated history's). */
  history?: (active: Awaited<ReturnType<typeof setup>>) => Promise<void>,
): Promise<{ atClose: number; fenced: number }> {
  const active = await setup(64 * 1024 * 1024);
  const governor = active.h.governor;
  let closing: Promise<void> | null = null;
  const fence = watchReadFence();
  let read: ReturnType<typeof parkScanRead> | null = null;
  try {
    await fill(active);
    await history?.(active);
    read = parkScanRead(kind);
    let outcome: "pending" | "settled" = "pending";
    if (consumer === "ordinary")
      void active.client.query(QUERIES[kind]).then(
        () => (outcome = "settled"),
        () => (outcome = "settled"),
      );
    else
      active.client.subscribeLive(QUERIES[kind], [], {
        onResult: () => undefined,
        onError: () => undefined,
      });
    const parked = read;
    await until(() => parked.parked);
    expect(governor.usedBytes, "the parked read holds memory").toBeGreaterThan(0);
    const closed: { bytes: number | null } = { bytes: null };
    closing = active.close().then(() => {
      closed.bytes = governor.usedBytes;
    });
    // The first event: the close resolved, or the cancelled run's cleanup waits for the read.
    // A build with neither (its close waits for the read, its cleanup has no fence) would hang
    // here: after that many event-loop turns, it fails instead.
    const missed = await Promise.race([
      closing.then(() => false),
      fence.reached.then(() => false),
      turns(EVENT_TURNS).then(() => true),
    ]);
    expect(missed, "neither the close nor its cleanup's read fence came").toBe(false);
    if (closed.bytes !== null)
      expect(closed.bytes, "charged when close resolved, the scan's read parked").toBe(0);
    expect(closed.bytes, "close resolved before the parked read returned its memory").toBeNull();
    expect(parked.parked, "the read is still parked").toBe(true);
    // The outcome does not wait for the read: an ordinary query's settles while it is parked.
    if (consumer === "ordinary") await until(() => outcome === "settled");
    expect(closed.bytes, "close waits for the parked read").toBeNull();
    parked.release();
    await closing;
    return { atClose: closed.bytes ?? Number.NaN, fenced: fence.count };
  } finally {
    read?.release();
    fence.restore();
    if (closing === null) await active.close();
    else await closing.catch(() => undefined);
  }
}
