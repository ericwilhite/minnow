/**
 * The governor keeps no finished owner alive once nothing waits (#71 r9 review P3): the last walk
 * (`BoundMemo`'s shared walk) is dropped when the holder and admission queues empty, whether or
 * not the owner reports a pin space.
 *
 * Law (memory/README.md "Execution admission", the memo list): a memo saves reading an unchanged
 * figure; it never keeps what it was read from beyond the waiters that use it. The reviewer found a
 * withdrawn reader's walk kept a finished owner's 8 MiB backing array with 0 B charged until the
 * next `servableNow`.
 */
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { Governor, type LentHoldings, type PinSpace } from "./governor.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

async function finishedOwner(g: Governor, withSpace: boolean): Promise<WeakRef<Uint8Array>> {
  const account = await g.admit({ label: "owner", minimumBytes: 8 << 20, spillable: false });
  expect(account.allocate(8 << 20)).toBe(true);
  const bytes = new Uint8Array(8 << 20).fill(1);
  const space: PinSpace = { union: () => 0 };
  const owner: LentHoldings = {
    grants: [account],
    ...(withSpace ? { pins: space } : {}),
    retained: () => Math.min(account.held, bytes.length),
  };
  const finite = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  const stop = new AbortController(),
    readerStop = new AbortController();
  const chain = g.openHolderChain("writer", "writer");
  const holder = g
    .admitGroup({
      label: "holder",
      holdsCredit: chain,
      owner,
      signal: stop.signal,
      grants: [{ label: "growth", minimumBytes: 1 << 20, spillable: false }],
    })
    .catch((error: unknown) => error);
  const reader = g
    .admit({
      label: "reader",
      minimumBytes: 1 << 20,
      spillable: false,
      holdings: () => ({ grants: [] }),
      signal: readerStop.signal,
    })
    .catch((error: unknown) => error);
  // The reader's drain memoizes the holder's walk; the reader is withdrawn first.
  readerStop.abort();
  await reader;
  stop.abort();
  await holder;
  chain.close();
  account.free(bytes.length);
  account.close();
  finite.close();
  expect(g.usedBytes).toBe(0);
  return new WeakRef(bytes);
}

for (const withSpace of [false, true])
  it(`releases a finished owner once its queue empties (${withSpace ? "with" : "without"} a pin space)`, async () => {
    const g = new Governor(32 << 20);
    const ref = await finishedOwner(g, withSpace);
    for (let i = 0; i < 6; i++) {
      await turn();
      gc();
    }
    expect(ref.deref()?.length ?? 0, "the owner's graph is collected").toBe(0);
    // The governor stays usable.
    expect(g.servableNow({ grants: [] })).toBe(g.capBytes - g.reserveBytes);
  });
