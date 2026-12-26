/**
 * Law (`starting-over.ts`): a read refused memory because the owner's own work goes first runs again
 * once it holds nothing, unless its caller has seen some of it or has cancelled it. Any other error
 * is the read's.
 */
import { expect, it } from "vitest";
import type { Execution, ExecutionSummary } from "../exec/executor.js";
import type { ResultFrame } from "../exec/result.js";
import { BehindOwnWorkError } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { READ_RESTARTS, startingOver } from "./starting-over.js";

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
        new Promise<void>((resolve) =>
          setTimeout(() => {
            log.push(`settled ${String(n)}`);
            resolve();
          }, 5),
        ),
    } as unknown as Execution;
  };
  return { start, log };
}

const never = new AbortController().signal;

it("starts again only after the refused execution has given back what it held", async () => {
  const { start, log } = executions({ frames: 0, end: behind() }, { frames: 1, end: null });
  const read = startingOver(start, never);
  read.results.pacedByCaller?.();
  expect(await read.results.next()).toBe(frame);
  expect(await read.results.next()).toBeNull();
  expect(await read.executed).toBe(summary);
  expect(log).toEqual(["start 0", "paced 0", "settled 0", "start 1", "paced 1"]);
});

it("tells a caller that polls to wait for the next execution", async () => {
  const { start } = executions({ frames: 0, end: behind() }, { frames: 1, end: null });
  const read = startingOver(start, never);
  expect(read.results.poll()).toBeUndefined();
  expect(await read.results.next()).toBe(frame);
  expect(read.results.poll()).toBeNull();
});

it("does not start again once a frame was read", async () => {
  const { start, log } = executions({ frames: 1, end: behind() });
  const read = startingOver(start, never);
  expect(read.results.poll()).toBe(frame);
  await expect(read.results.next()).rejects.toBeInstanceOf(BehindOwnWorkError);
  await expect(read.executed).rejects.toBeInstanceOf(BehindOwnWorkError);
  expect(log).toEqual(["start 0"]);
});

it("ends with any other error, and with the refusal after a few starts", async () => {
  const other = executions({ frames: 0, end: new MemoryAdmissionError("result", 1, 2) });
  const read = startingOver(other.start, never);
  await expect(read.executed).rejects.toBeInstanceOf(MemoryAdmissionError);
  expect(() => read.results.poll()).toThrow(MemoryAdmissionError);
  expect(other.log).toEqual(["start 0"]);

  const always = executions({ frames: 0, end: behind() });
  const refused = startingOver(always.start, never);
  await expect(refused.executed).rejects.toBeInstanceOf(BehindOwnWorkError);
  await expect(refused.results.next()).rejects.toBeInstanceOf(BehindOwnWorkError);
  expect(always.log.filter((entry) => entry.startsWith("start"))).toHaveLength(1 + READ_RESTARTS);
});

it.each(["cancel", "abort"])("does not start again after %s", async (how) => {
  const { start, log } = executions({ frames: 0, end: behind() }, { frames: 1, end: null });
  const stop = new AbortController();
  const read = startingOver(start, stop.signal);
  if (how === "cancel") read.results.cancel();
  else stop.abort();
  await expect(read.executed).rejects.toBeInstanceOf(BehindOwnWorkError);
  expect(log.filter((entry) => entry.startsWith("start"))).toEqual(["start 0"]);
});
