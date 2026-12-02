/**
 * Two read steps under one statement signal, each with its own operation signal: when the
 * statement is cancelled and the first reader's I/O listener stops the abort event, the sibling
 * reader still drains, so both reads fail with the reason and no budget stays held (#84 round 3
 * review).
 */
import { expect, it } from "vitest";
import { ReadStep } from "../exec/read-step.js";

function need<T>(value: T | undefined): T {
  if (value === undefined) throw new Error("missing");
  return value;
}

it("an independently cancellable sibling reader drains when the first reader consumes its event", async () => {
  let held = 0;
  const budget = {
    allocate(n: number) {
      held += n;
      return true;
    },
    free(n: number) {
      held -= n;
    },
  };
  const statement = new AbortController(),
    operation = new AbortController();
  const reason = new Error("statement cancelled");
  const steps = [new ReadStep(budget, statement.signal), new ReadStep(budget, statement.signal)];
  const finish: Array<() => void> = [],
    io: Array<AbortSignal | undefined> = [],
    reads: Array<Promise<unknown>> = [];
  for (const [i, step] of steps.entries()) {
    const reader = step.reader({
      peek: () => null,
      async read(_refs, { signal, budget: leaseBudget }) {
        io.push(signal);
        leaseBudget.allocate(4096);
        await new Promise<void>((resolve) => {
          finish.push(resolve);
          need(signal).addEventListener(
            "abort",
            (event) => {
              if (i === 0) event.stopImmediatePropagation();
              resolve();
            },
            { once: true },
          );
        });
        return {
          bytes: [],
          release() {
            leaseBudget.free(4096);
          },
        };
      },
    });
    reads.push(reader.read([], { budget, signal: operation.signal }).catch((e: unknown) => e));
  }
  statement.abort(reason);
  try {
    expect(await Promise.all(reads)).toEqual([reason, reason]);
    await new Promise((r) => setImmediate(r));
    console.log({
      sameIoTarget: io[0] === io[1],
      busy: steps.map((s) => s.busy),
      held,
    });
    expect(need(steps[1]).busy).toBe(false);
    expect(held).toBe(0);
  } finally {
    finish.forEach((f) => f());
    await Promise.all(steps.map((s) => s.closed));
    expect(held).toBe(0);
  }
});
