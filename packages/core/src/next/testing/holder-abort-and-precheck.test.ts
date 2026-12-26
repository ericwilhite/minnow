/**
 * `waitOnly` abort semantics, unreported holder refusal on every entry point, owner-minimum
 * precheck accounting, `StatementHoldings` pin typing, and unregistered cache bounds.
 *
 * Laws:
 * - `AdmitOptions.endsWaitOnly` (`waitOnly`): a signal ends a wait only. An admission that fits
 *   when it is made is served and kept, single or grouped, even when the signal has already
 *   aborted; the governor distinguishes one served before the abort arrives (kept) from one still
 *   queued (withdrawn at that moment), with no grace period.
 * - memory/README.md "Holder inventory" (`REQUIRE_HOLDER_REPORTS`): in test builds, holder growth
 *   that reports nothing it keeps is refused XX000 on every entry point, served at once or queued.
 * - `WriteCredits.open`: the owner minimum's precheck counts the grants its caller keeps beside it
 *   (an import's transport), by value.
 * - `StatementHoldings`: an engine statement reports its snapshots' pins by identity, never as a
 *   figure (which could not say two statements keep one hold), and no retained input; the type
 *   refuses both.
 * - `WaitingHoldings.retainedInput` (a portable load's exclusive input): it stays while its holder
 *   waits and counts once, in no owner, for the waiter that reports it and for a queued holder's
 *   statement ahead of a reader.
 * - `MemoryGovernor.registerCache`: an unregistered cache can never be asked to evict, so it holds
 *   nothing; a borrowed root released after its query roots closed charges nothing.
 */
import { afterEach, expect, it } from "vitest";
import { preparationGovernor, PreparationWouldWait } from "../exec/preparation.js";
import { encodeGroupRoot } from "../format/manifest-codec.js";
import { Governor, waitOnly, type Grant, type StatementHoldings } from "../memory/governor.js";
import { MemoryExtentSpace } from "../page/memory-extents.js";
import { QueryRoots } from "../page/query-roots.js";
import { WriteCredits } from "../write/credits.js";

const M = 1 << 20;

afterEach(() => {
  WriteCredits.observeComplete = null;
});

const admitWaitOnly = (
  g: Governor,
  kind: "single" | "group",
  bytes: number,
  signal: AbortSignal,
) => {
  const part = { label: "owner minimum", minimumBytes: bytes, spillable: false };
  return (
    kind === "group"
      ? g.admitGroup({ label: "owner minimum", grants: [part], ...waitOnly(signal) })
      : g.admit({ ...part, ...waitOnly(signal) }).then((grant) => [grant])
  ).then(
    (grants) => {
      for (const grant of grants) grant.close();
      return "served";
    },
    (error: unknown) => error,
  );
};

it.each(["single", "group"] as const)(
  "serves and keeps an immediate %s admission whose signal has already aborted",
  async (kind) => {
    const g = new Governor(64 * M),
      stop = new AbortController();
    stop.abort(new Error("cancelled by the caller"));
    expect(g.canAdmitNow(16_384, false)).toBe(true);
    expect(await admitWaitOnly(g, kind, 16_384, stop.signal)).toBe("served");
    expect(g.usedBytes).toBe(0);
  },
);

// The governor decides at the moment the abort arrives, with no grace period. A signal already
// aborted at an admission that cannot fit then withdraws it at once, even if room frees a
// microtask later; one served before the abort arrives is kept.
for (const kind of ["single", "group"] as const) {
  it(`${kind}: withdrawn when aborted before it could be served, though room frees just after`, async () => {
    const g = new Governor(20 * M),
      stop = new AbortController(),
      reason = new Error("cancelled by the caller");
    const other = await g.admit({ label: "other", minimumBytes: 17 * M, spillable: false });
    stop.abort(reason);
    const answer = admitWaitOnly(g, kind, 2 * M, stop.signal);
    queueMicrotask(() => {
      other.close();
    });
    expect(await answer).toBe(reason);
    expect(g.usedBytes).toBe(0);
  });
  it(`${kind}: kept when served before the abort arrives`, async () => {
    const g = new Governor(20 * M),
      stop = new AbortController(),
      reason = new Error("cancelled by the caller");
    const other = await g.admit({ label: "other", minimumBytes: 17 * M, spillable: false });
    const answer = admitWaitOnly(g, kind, 2 * M, stop.signal);
    other.close();
    stop.abort(reason);
    expect(await answer).toBe("served");
    expect(g.usedBytes).toBe(0);
  });
}

it("withdraws a queued admission when its signal aborts", async () => {
  const g = new Governor(20 * M),
    stop = new AbortController(),
    reason = new Error("cancelled by the caller");
  const filler = await g.admit({ label: "finite", minimumBytes: 17 * M, spillable: false });
  const answer = admitWaitOnly(g, "group", 2 * M, stop.signal);
  stop.abort(reason);
  expect(await answer).toBe(reason);
  filler.close();
  expect(g.usedBytes).toBe(0);
});

it("refuses unreported holder growth on every immediate entry point (XX000)", async () => {
  expect(process.env.MINNOW_REQUIRE_HOLDER_REPORTS).toBe("1");
  const g = new Governor(20 * M),
    chain = g.openHolderChain("writer", "writer"),
    p = preparationGovernor(g);
  if (p === null) throw new Error("no preparation facade");
  const options = { label: "one byte", minimumBytes: 1, spillable: false, holdsCredit: chain };
  const result = async (
    start: () => Grant | readonly Grant[] | null | Promise<Grant | readonly Grant[]>,
  ) => {
    try {
      const served = await start();
      if (served !== null) for (const grant of "close" in served ? [served] : served) grant.close();
      return "served";
    } catch (error) {
      return (error as { sqlState?: string }).sqlState ?? String(error);
    }
  };
  // A preparation credit with room: the facade serves from it without asking the governor.
  await p.regrow(
    new PreparationWouldWait("restart", M, false, 0, [
      { label: "restart", minimumBytes: M, spillable: false },
    ]),
    new AbortController().signal,
  );
  const actual = {
    facadeCredit: await result(() => p.tryAdmit(options)),
    admit: await result(() => g.admit(options)),
    tryAdmit: await result(() => g.tryAdmit(options)),
    facadeAdmit: await result(() => p.admit(options)),
    facadeTryAdmit: await result(() => p.tryAdmit(options)),
    facadeGroup: await result(() =>
      p.admitGroup({ label: options.label, grants: [options], holdsCredit: chain }),
    ),
  };
  p.close();
  chain.close();
  expect(actual).toEqual({
    facadeCredit: "XX000",
    admit: "XX000",
    tryAdmit: "XX000",
    facadeAdmit: "XX000",
    facadeTryAdmit: "XX000",
    facadeGroup: "XX000",
  });
  expect(g.usedBytes).toBe(0);
});

it("the owner minimum's precheck counts the import transport it keeps, by value", async () => {
  const g = new Governor(64 * M),
    transport = await g.admit({ label: "transport", minimumBytes: 1024, spillable: false });
  const minimum = { rows: 65_536, metadata: 65_536, merge: 65_536, commits: 65_536 };
  let complete = 0;
  WriteCredits.observeComplete = (step) => {
    complete = step.complete;
  };
  try {
    const credits = await WriteCredits.open(g, minimum, undefined, () => 0, undefined, {
      kept: () => [transport],
    });
    credits.close();
  } finally {
    transport.close();
  }
  expect(complete).toBe(4 * 65_536 + 1024);
  expect(g.usedBytes).toBe(0);
});

it.each([false, true])(
  "charges nothing for a borrowed root released after its query roots closed (late: %s)",
  async (late) => {
    const governor = new Governor(8 * M),
      space = new MemoryExtentSpace();
    const bytes = encodeGroupRoot({ rowCount: 1, rowIds: { kind: "dense" }, columns: [] });
    const ref = (await space.beginWrite("root").write([bytes])).blobs[0];
    if (ref === undefined) throw new Error("no blob");
    const grant = await governor.admit({ label: "scan", minimumBytes: M, spillable: false });
    const queries = new QueryRoots(governor, [{ tableId: 1, columns: [] }]);
    const borrowed = await queries.read(1, ref, space, grant, []);
    if (late) queries.close();
    borrowed.release();
    queries.close();
    grant.close();
    expect(governor.usedBytes).toBe(0);
    // The closed cache keeps nothing either: nothing is left for no one to evict.
    expect(queries.roots.evictableBytes).toBe(0);
  },
);

it("statement holdings take pins by identity only (checked by the compiler)", () => {
  const byIdentity: StatementHoldings = { grants: [] };
  // @ts-expect-error -- A figure cannot say that two statements keep one hold.
  const figure: StatementHoldings = { grants: [], pinned: () => 0 };
  // @ts-expect-error -- Retained input is a portable load's own, never a statement's.
  const input: StatementHoldings = { grants: [], retainedInput: () => 0 };
  expect([byIdentity, figure, input].map((h) => h.grants.length)).toEqual([0, 0, 0]);
});

it("counts a waiter's own retained input in its bound", () => {
  const g = new Governor(20 * M);
  const plain = g.servableNow({ grants: [] }),
    loading = g.servableNow({ grants: [], retainedInput: () => 4 * M });
  expect(plain - loading).toBe(4 * M);
  expect(g.usedBytes).toBe(0);
});

it("counts a queued holder's retained input until it is served", async () => {
  const g = new Governor(20 * M),
    chain = g.openHolderChain("load", "owner");
  const reader = await g.admit({ label: "reader", minimumBytes: M, spillable: false });
  // Ordinary room is 17.5 MiB; the finite holder takes the rest, so the load queues.
  const finite = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  const stop = new AbortController();
  const load = g
    .admit({
      label: "portable snapshot load",
      minimumBytes: M,
      spillable: false,
      holdsCredit: chain,
      signal: stop.signal,
      holdings: () => ({ grants: [], retainedInput: () => 16 * M }),
    })
    .then(
      (grant) => {
        grant.close();
        return "served";
      },
      (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
    );
  await new Promise<void>((resolve) => setImmediate(resolve));
  // Its input stays while it waits: the reader's bound counts it, in no owner. Under R*'s safety
  // order (memory/README.md "Admission order (R*)") the reader may be served before the load,
  // beside it: 17.5 − 1 (its own grant) − 16 (the load's input) = 0.5 MiB, not 16.5.
  expect(g.servableNow({ grants: [reader] })).toBe(M / 2);
  stop.abort(new Error("cleanup"));
  expect(await load).toMatch(/cleanup/);
  finite.close();
  reader.close();
  chain.close();
  expect(g.usedBytes).toBe(0);
});

it("an unregistered cache's charge takes nothing", () => {
  const governor = new Governor(8 * M);
  const cache = governor.registerCache({ evictableBytes: 0, evict: () => 0 });
  expect(cache.charge(1024)).toBe(true);
  cache.release(1024);
  cache.unregister();
  expect(cache.charge(1024)).toBe(false);
  expect(governor.usedBytes).toBe(0);
});
