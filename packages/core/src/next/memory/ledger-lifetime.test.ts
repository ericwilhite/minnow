/**
 * F4: the knot ledger (`KnotLedger`) and `#allFitOwners` keep the last waiting members' holdings
 * after nothing waits, when the last waiter leaves by cancellation or refusal: `#drain` returns at
 * once when every queue is empty, so `#breakKnots` (which clears them) never runs.
 *
 * Law: memory/README.md (the #71 r9 review P3 rule the PR cites): "a memo saves reading an
 * unchanged figure; it never keeps what it was read from beyond the waiters that use it"; the
 * PR: "The ledger lets go of every member once nothing waits".
 */
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { Governor, type LentHoldings, type PinSet, type PinSpace } from "./governor.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const SPACE: PinSpace = { union: () => 1024, version: () => 0 };

async function lastWaiterCancelled(
  g: Governor,
  shape: "pin set" | "lent owner",
): Promise<WeakRef<Uint8Array>> {
  const bytes = new Uint8Array(8 << 20).fill(1);
  // A space that reaches nothing of the waiter (the engine's lives as long as its engine).
  const space = SPACE;
  // A pin set that reaches a large graph (a snapshot's states, readers, a view's rows).
  const set = { space, graph: bytes } as PinSet & { graph: Uint8Array };
  const own = await g.admit({ label: "own", minimumBytes: 1 << 20, spillable: false });
  // A lent owner whose object reaches the same graph (the writer's holdings, a finished engine's).
  const owner = { grants: [own], retained: () => 0, graph: bytes } as LentHoldings & {
    graph: Uint8Array;
  };
  const finite = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  const stop = new AbortController();
  const reader = g
    .admitGroup({
      label: "reader",
      signal: stop.signal,
      grants: [{ label: "step", minimumBytes: 1 << 20, spillable: false }],
      holdings: () =>
        shape === "pin set" ? { grants: [own], pins: () => set } : { grants: [], lent: owner },
    })
    .catch((error: unknown) => error);
  await turn();
  // A drain pass that serves nothing runs the knot check: the ledger reads the reader.
  g.give(0);
  // The only waiter is cancelled: nothing waits now.
  stop.abort();
  await reader;
  finite.close();
  own.close();
  expect(g.usedBytes).toBe(0);
  return new WeakRef(bytes);
}

for (const shape of ["pin set", "lent owner"] as const)
  it(`lets go of the last waiter's holdings once it is cancelled (${shape})`, async () => {
    const g = new Governor(32 << 20);
    const ref = await lastWaiterCancelled(g, shape);
    for (let i = 0; i < 6; i++) {
      await turn();
      gc();
    }
    if ("queueLengths" in g)
      expect(g.queueLengths).toEqual({ loans: 0, reads: 0, holders: 0, session: 0, admissions: 0 });
    expect(ref.deref()?.length ?? 0, "the waiter's graph is collected").toBe(0);
  });
