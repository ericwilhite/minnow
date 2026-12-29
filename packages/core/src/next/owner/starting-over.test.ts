/**
 * Law (`starting-over.ts`): a read refused memory because the owner's own work goes first, or because
 * other reads run beside it, runs again once it holds nothing and those reads have ended, unless its
 * caller has seen some of it or has cancelled it. Any other error is the read's.
 */
import { expect, it } from "vitest";
import { QueryCancelledError } from "../exec/errors.js";
import type { Execution, ExecutionSummary } from "../exec/executor.js";
import type { ResultFrame } from "../exec/result.js";
import { BehindOwnWorkError, BesideOthersError } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { READ_RESTARTS, RunningReads, startingOver } from "./starting-over.js";

const beside = () => new BesideOthersError("result", 1, 2);
const behind = () => new BehindOwnWorkError("result", 1, 2);
const frame = { rowCount: 1 } as unknown as ResultFrame;
const summary = { rowCount: 1 } as unknown as ExecutionSummary;

interface Plan {
  readonly frames: number;
  readonly end: Error | null;
}

/** Executions that deliver `frames` and then end with `end`; `log` names what happens to them. */
function executions(...plans: readonly Plan[]) {
  const log: string[] = [];
  let started = 0;
  const start = (): Execution => {
    const n = started++;
    const { frames, end } = plans[Math.min(n, plans.length - 1)] ?? { frames: 0, end: null };
    log.push(`start ${String(n)}`);
    let left = frames;
    let settled: Promise<void> | null = null;
    const executed = end === null ? Promise.resolve(summary) : Promise.reject(end);
    executed.catch(() => undefined);
    const take = () => {
      if (left > 0) {
        left--;
        return frame;
      }
      if (end !== null) throw end;
      return null;
    };
    return {
      results: {
        columns: [],
        next: () => new Promise((resolve) => resolve(take())),
        poll: take,
        cancel: () => log.push(`cancel ${String(n)}`),
        pacedByCaller: () => log.push(`paced ${String(n)}`),
      },
      executed,
      settled: () =>
        (settled ??= new Promise<void>((resolve) =>
          setTimeout(() => {
            log.push(`settled ${String(n)}`);
            resolve();
          }, 5),
        )),
    } as unknown as Execution;
  };
  return { start, log };
}

const never = new AbortController().signal;

/** The read that `start` runs. */
const reading = (
  { start, log }: ReturnType<typeof executions>,
  { signal = never, running = new RunningReads(), endsByItself = true, sameStatement = true } = {},
) =>
  startingOver(start(), {
    start: () => (sameStatement ? start() : null),
    rest: () => log.push("rest"),
    signal,
    running,
    endsByItself,
  });

/** A read that runs until `end` is called. */
function other(running: RunningReads) {
  let end!: () => void;
  const settled = new Promise<void>((resolve) => {
    end = resolve;
  });
  running.add({ settled: () => settled } as unknown as Execution);
  return end;
}
const soon = () => new Promise((resolve) => setTimeout(resolve, 20));
/** `work`, or an error when it waits for what never comes. */
const ended = <T>(work: Promise<T>): Promise<T> =>
  Promise.race([
    work,
    new Promise<never>((_, reject) => {
      setTimeout(() => {
        reject(new Error("It still waits"));
      }, 1_000);
    }),
  ]);

it("starts again only after the refused execution has given back what it held", async () => {
  const runs = executions({ frames: 0, end: behind() }, { frames: 1, end: null });
  const read = reading(runs);
  read.results.pacedByCaller?.();
  expect(await read.results.next()).toBe(frame);
  expect(await read.results.next()).toBeNull();
  expect(await read.executed).toBe(summary);
  expect(runs.log).toEqual(["start 0", "paced 0", "settled 0", "rest", "start 1", "paced 1"]);
});

it("tells a caller that polls to wait for the next execution", async () => {
  const read = reading(executions({ frames: 0, end: behind() }, { frames: 1, end: null }));
  expect(read.results.poll()).toBeUndefined();
  expect(await read.results.next()).toBe(frame);
  expect(read.results.poll()).toBeNull();
});

it("does not start again once a frame was read", async () => {
  const runs = executions({ frames: 1, end: behind() });
  const read = reading(runs);
  expect(read.results.poll()).toBe(frame);
  await expect(read.results.next()).rejects.toBeInstanceOf(BehindOwnWorkError);
  await expect(read.executed).rejects.toBeInstanceOf(BehindOwnWorkError);
  expect(runs.log).toEqual(["start 0"]);
});

it.each([behind, beside])(
  "does not start again when its caller took a frame that was made before the refusal",
  async (refusal) => {
    const running = new RunningReads();
    const end = other(running);
    const runs = executions({ frames: 2, end: refusal() }, { frames: 2, end: null });
    const read = reading(runs, { running });
    // The refusal is known before the caller asks for the first frame.
    await Promise.resolve();
    const frames = [read.results.poll(), read.results.poll()];
    setTimeout(end, 10);
    expect(frames).toEqual([frame, frame]);
    await expect(ended(read.results.next())).rejects.toBeInstanceOf(MemoryAdmissionError);
    await expect(read.executed).rejects.toBeInstanceOf(MemoryAdmissionError);
    expect(runs.log.filter((entry) => entry.startsWith("start"))).toEqual(["start 0"]);
  },
);

it("ends with any other error, and with the refusal after a few starts", async () => {
  const refusal = executions({ frames: 0, end: new MemoryAdmissionError("result", 1, 2) });
  const read = reading(refusal);
  await expect(read.executed).rejects.toBeInstanceOf(MemoryAdmissionError);
  expect(() => read.results.poll()).toThrow(MemoryAdmissionError);
  expect(refusal.log).toEqual(["start 0"]);

  const always = executions({ frames: 0, end: behind() });
  const refused = reading(always);
  await expect(refused.executed).rejects.toBeInstanceOf(BehindOwnWorkError);
  await expect(refused.results.next()).rejects.toBeInstanceOf(BehindOwnWorkError);
  expect(always.log.filter((entry) => entry.startsWith("start"))).toHaveLength(1 + READ_RESTARTS);
});

it.each(["cancel", "abort"])("does not start again after %s", async (how) => {
  const runs = executions({ frames: 0, end: behind() }, { frames: 1, end: null });
  const stop = new AbortController();
  const read = reading(runs, { signal: stop.signal });
  if (how === "cancel") read.results.cancel();
  else stop.abort();
  await expect(read.executed).rejects.toBeInstanceOf(QueryCancelledError);
  await expect(read.results.next()).rejects.toBeInstanceOf(QueryCancelledError);
  expect(runs.log.filter((entry) => entry.startsWith("start"))).toEqual(["start 0"]);
});

it("waits for the reads that run beside it, and for no read that starts later", async () => {
  const running = new RunningReads();
  const ends = [other(running), other(running)];
  const runs = executions({ frames: 0, end: beside() }, { frames: 1, end: null });
  const read = reading(runs, { running });
  await soon();
  other(running);
  ends[0]?.();
  await soon();
  expect(runs.log).toEqual(["start 0", "settled 0", "rest"]);
  ends[1]?.();
  expect(await read.results.next()).toBe(frame);
  expect(await read.executed).toBe(summary);
});

it("runs the reads that start over one at a time", async () => {
  const running = new RunningReads();
  const end = other(running);
  const all = [1, 2, 3].map(() =>
    executions({ frames: 0, end: beside() }, { frames: 1, end: null }),
  );
  const reads = all.map((runs) => reading(runs, { running }));
  await soon();
  end();
  const order: string[] = [];
  for (const [n, runs] of all.entries())
    runs.log.push = (...entries) => {
      order.push(...entries.map((entry) => `${entry} of ${String(n)}`));
      return order.length;
    };
  for (const read of reads) expect(await read.results.next()).toBe(frame);
  await Promise.all(reads.map((read) => read.settled()));
  expect(order).toEqual(
    [0, 1, 2].flatMap((n) => [`start 1 of ${String(n)}`, `settled 1 of ${String(n)}`]),
  );
});

it("does not keep the others waiting for a caller that reads slowly", async () => {
  const running = new RunningReads();
  const end = other(running);
  const slow = executions({ frames: 0, end: beside() }, { frames: 1, end: null });
  const next = executions({ frames: 0, end: beside() }, { frames: 1, end: null });
  const paced = startingOver(slow.start(), {
    start: () => ({ ...slow.start(), settled: () => new Promise<void>(() => undefined) }),
    rest: () => undefined,
    signal: never,
    running,
    endsByItself: false,
  });
  await soon();
  const read = reading(next, { running });
  await soon();
  end();
  expect(await ended(paced.results.next())).toBe(frame);
  expect(await ended(read.results.next())).toBe(frame);
});

it("ends with the refusal when no other read runs, or the statement is another one now", async () => {
  const alone = reading(executions({ frames: 0, end: beside() }, { frames: 1, end: null }));
  await expect(alone.executed).rejects.toBeInstanceOf(BesideOthersError);
  await expect(alone.results.next()).rejects.toBeInstanceOf(BesideOthersError);

  const running = new RunningReads();
  const end = other(running);
  const runs = executions({ frames: 0, end: beside() }, { frames: 1, end: null });
  const changed = reading(runs, { running, sameStatement: false });
  await soon();
  end();
  await expect(changed.executed).rejects.toBeInstanceOf(BesideOthersError);
  const endLater = other(running);
  await expect(ended(changed.results.next())).rejects.toBeInstanceOf(BesideOthersError);
  endLater();
  await soon();
  // The next in line is not held up.
  const after = reading(executions({ frames: 0, end: beside() }, { frames: 1, end: null }), {
    running,
  });
  await expect(after.executed).rejects.toBeInstanceOf(BesideOthersError);
});

it.each(["cancel", "abort"])("ends at once on %s while it waits for other reads", async (how) => {
  const running = new RunningReads();
  const end = other(running);
  const stop = new AbortController();
  const runs = executions({ frames: 0, end: beside() }, { frames: 1, end: null });
  const read = reading(runs, { running, signal: stop.signal });
  await soon();
  const next = reading(executions({ frames: 0, end: beside() }, { frames: 1, end: null }), {
    running,
  });
  if (how === "cancel") read.results.cancel();
  else stop.abort();
  await expect(ended(read.executed)).rejects.toBeInstanceOf(QueryCancelledError);
  await expect(read.results.next()).rejects.toBeInstanceOf(QueryCancelledError);
  expect(runs.log.filter((entry) => entry.startsWith("start"))).toEqual(["start 0"]);
  // Its turn has passed to the one behind it.
  end();
  expect(await ended(next.results.next())).toBe(frame);
});
