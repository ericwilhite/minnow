/**
 * A transaction's composites of its signal and its calls' signals go with the transaction
 * (owner/database-client.ts). #84 round 4 review: in the module's cache, 32 retired read-only
 * transactions over the same 32 call signals kept all 1,024 pairs while the signals lived, where
 * main kept none.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only listener count.
import { getEventListeners } from "node:events";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

it("retired transactions keep none of their signal pairs while the signals live", async () => {
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const scopes = Array.from({ length: 32 }, () => new AbortController().signal);
  const calls = Array.from({ length: 32 }, () => new AbortController().signal);
  const pairs: Array<WeakRef<AbortSignal>> = [];
  // eslint-disable-next-line @typescript-eslint/unbound-method -- restored below
  const any = AbortSignal.any;
  AbortSignal.any = (sources: Iterable<AbortSignal>) => {
    const list = [...sources];
    const made = any.call(AbortSignal, list);
    const [scope, call] = list;
    if (list.length === 2 && scope !== undefined && call !== undefined)
      if (scopes.includes(scope) && calls.includes(call)) pairs.push(new WeakRef(made));
    return made;
  };
  const live = async (): Promise<number> => {
    for (let i = 0; i < 12; i++) {
      await new Promise((resolve) => setImmediate(resolve));
      gc();
    }
    return pairs.filter((ref) => ref.deref() !== undefined).length;
  };
  try {
    for (const signal of scopes)
      await db.transaction(
        async (tx) => {
          for (const call of calls)
            expect((await tx.query("SELECT 1 AS n", [], { signal: call })).rows()[0]).toEqual({
              n: 1,
            });
        },
        { readOnly: true, signal },
      );
    expect(pairs.length, "one composite per pair").toBe(1024);
    expect(await live(), "pairs alive after every transaction ended").toBe(0);
    expect(owner.client.retainedSessionCount).toBe(0);
    expect(
      [...scopes, ...calls].reduce((n, s) => n + getEventListeners(s, "abort").length, 0),
      "listeners on the callers' signals",
    ).toBe(0);
  } finally {
    AbortSignal.any = any;
    await owner.close();
  }
  expect(owner.core.harness.governor.usedBytes).toBe(0);
});
