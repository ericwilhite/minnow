/**
 * A published memtable read cancelled by its caller ends at once with the caller's reason, and its
 * memory with it, whatever its page reader or the caller's other listeners do with the abort
 * event (#84 round 3 review). Law: the pipeline contract (cancellation reaches waits and I/O at
 * once and ends with the caller's reason), main's results, and the lead's rule (no engine
 * listener on a signal code outside the engine also listens on).
 *
 * - P1: a page reader stopped its read's signal and borrowed through a scoped grant with it while
 *   the grant's governor was full: the read stayed pending, 2,623,240 B charged, until another
 *   holder repaid. Its signal was the read's owned signal; it now gets a target of its own.
 * - P2: a caller listener that released the snapshot or closed the memo ended the read with a
 *   default AbortError; a reader that failed after the abort replaced the caller's reason.
 *
 * Generated: memo or not, what the reader does (borrows through a blocked scoped grant, waits for
 * its abort, or fails once aborted), what an earlier caller listener does (stops the event, also
 * releasing the snapshot or closing the memo, or nothing), and the reason (an Error or 17).
 */
import fc from "fast-check";
import { getEventListeners } from "node:events"; // eslint-disable-line no-restricted-imports
import { afterAll, expect, it } from "vitest";
import { createReach, PUBLISHED_READ_SIGNALS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { ReaderMemo } from "../access/reader-memo.js";
import type { SpaceReader } from "../access/space.js";
import { scopedGrant } from "../exec/late-fetch.js";
import { Governor } from "../memory/governor.js";
import { countingBudget } from "../storage/space-test-support.js";
import { fixture, memorySegments, readRow, ROWS } from "./published-read.test-support.js";

const reach = createReach("published read signals", PUBLISHED_READ_SIGNALS_REACH);
afterAll(() => {
  reach.assertReached();
});

interface Case {
  readonly memo: boolean;
  readonly reader: "borrow" | "wait" | "fail";
  readonly listener: "none" | "stop" | "release pin" | "close memo";
  readonly primitive: boolean;
}

const caseArb: fc.Arbitrary<Case> = fc.record({
  memo: fc.boolean(),
  reader: fc.constantFrom<Case["reader"]>("borrow", "wait", "fail"),
  listener: fc.constantFrom<Case["listener"]>("none", "stop", "release pin", "close memo"),
  primitive: fc.boolean(),
});

/** The review's cases: the blocked loan with and without the memo, and its reason races. */
const PINNED: Array<[Case]> = [
  [{ memo: true, reader: "borrow", listener: "stop", primitive: false }],
  [{ memo: false, reader: "borrow", listener: "stop", primitive: false }],
  [{ memo: true, reader: "wait", listener: "release pin", primitive: false }],
  [{ memo: false, reader: "wait", listener: "release pin", primitive: false }],
  [{ memo: true, reader: "wait", listener: "close memo", primitive: false }],
  [{ memo: true, reader: "fail", listener: "stop", primitive: false }],
  [{ memo: false, reader: "fail", listener: "stop", primitive: false }],
];

const PENDING = Symbol("pending");
const turn = () =>
  new Promise<typeof PENDING>((resolve) =>
    setImmediate(() => {
      resolve(PENDING);
    }),
  );

async function run(c: Case): Promise<void> {
  const { h, id, columns, insert } = await fixture();
  const caller = new AbortController();
  const reason: unknown = c.primitive ? 17 : new Error("caller");
  const budget = countingBudget(Infinity);
  const memo = new ReaderMemo(budget, caller.signal);
  // A governor whose progress reserve another holder has lent out: a borrow through it waits.
  const g = new Governor(4 << 20);
  const holder = await g.admit({
    label: "foreign holder",
    minimumBytes: g.capBytes - g.reserveBytes,
    spillable: false,
  });
  holder.allocate(holder.held);
  const grant = await g.admit({ label: "reader", minimumBytes: 0, spillable: true });
  const view = scopedGrant(grant, 0);
  const foreign = await holder.borrow(g.reserveBytes);
  let repaid = false;
  let pin: ReturnType<typeof h.path.pin> | undefined;
  try {
    await insert(0, ROWS);
    pin = h.path.pin();
    await insert(ROWS, 1);
    await h.path.quiesce();
    const [segment] = await memorySegments(pin, id);
    if (segment === undefined) throw new Error("no published memory segment");
    caller.signal.addEventListener(
      "abort",
      (event) => {
        if (c.listener === "none") return;
        if (c.listener === "release pin") pin?.release();
        if (c.listener === "close memo") memo.close();
        event.stopImmediatePropagation();
      },
      { once: true },
    );
    let inner: AbortSignal | null = null;
    const entered: { resolve: () => void; promise: Promise<void> } = {
      resolve: () => undefined,
      promise: Promise.resolve(),
    };
    entered.promise = new Promise<void>((resolve) => {
      entered.resolve = resolve;
    });
    const pages = {
      peek: () => null,
      read: async (_refs: unknown, options: { signal?: AbortSignal }) => {
        const signal = options.signal;
        if (signal === undefined) throw new Error("a read without a signal");
        inner = signal;
        // Its own wait first (so it still returns once aborted), then a listener that stops the
        // event, as the caller's does: no later listener on this signal runs.
        const aborted = new Promise<void>((resolve) => {
          signal.addEventListener("abort", () => {
            resolve();
          });
        });
        signal.addEventListener(
          "abort",
          (event) => {
            event.stopImmediatePropagation();
          },
          { once: true },
        );
        if (c.reader === "borrow") {
          const wait = view.borrow(1, signal);
          entered.resolve();
          const loan = await wait;
          loan.repay();
          signal.throwIfAborted();
          throw new Error("the borrow was served uncancelled");
        }
        entered.resolve();
        await aborted;
        if (c.reader === "fail") throw new Error("independent I/O failure");
        signal.throwIfAborted();
        throw new Error("unreachable");
      },
    } as unknown as SpaceReader;
    const pending = readRow(segment, columns, 0, {
      budget,
      pages,
      signal: caller.signal,
      ...(c.memo ? { readers: memo } : {}),
    }).then(
      () => "read",
      (error: unknown) => error,
    );
    await entered.promise;
    caller.abort(reason);
    const first = await Promise.race([pending, turn()]);
    expect(first, "settled with the caller's reason by the next turn").toBe(reason);
    expect((inner as AbortSignal | null)?.reason, "the reader's signal carries it").toBe(reason);
    foreign.repay();
    repaid = true;
    expect(await pending).toBe(reason);
    expect(getEventListeners(caller.signal, "abort").length, "listeners left on the caller").toBe(
      0,
    );
    expect(budget.used, "read bytes").toBe(0);
    reach.reach(`reader ${c.reader}`);
    if (c.listener !== "none") reach.reach("stopped caller listener");
    if (c.listener === "release pin" || c.listener === "close memo")
      reach.reach("cleanup in the caller's listener");
    if (c.memo) reach.reach("memoized read");
    if (c.primitive) reach.reach("primitive reason");
  } finally {
    if (!repaid) foreign.repay();
    view.close();
    grant.close();
    holder.close();
    memo.close();
    pin?.release();
    await h.close();
  }
  expect(budget.used).toBe(0);
  expect(g.usedBytes).toBe(0);
  expect(h.governor.usedBytes).toBe(0);
}

for (const seed of seedsFor("next-published-read-signals", [0x84b1, 0x84b2]))
  it(`a cancelled published read ends with its caller's reason (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        await run(c);
      }),
      { seed, numRuns: 24, endOnFailure: true, examples: PINNED },
    );
  }, 120_000);
