/**
 * The #77 r3 review's minimized governor repros (a8b52af0), each with the law it checks. Cap 20 MiB
 * everywhere: reserve 2.5 MiB, so an ordinary request fits up to 17.5 MiB in use.
 *
 * F-describe-figure is in testing/inspection-shared-pin.test.ts in its identity form (owner
 * inspection now reports by identity); F-shared-account's shape is generated in
 * memory/holder-grants-generated.test.ts (`readerKeeps`) and pinned here.
 */
import { expect, it } from "vitest";
import {
  Governor,
  SESSION_BYPASS_LIMIT,
  type Grant,
  type PinSet,
  type PinSpace,
} from "./governor.js";

const M = 1 << 20;
const tick = () => new Promise<void>((resolve) => setImmediate(resolve));
const take = (g: Governor, label: string, mib: number) =>
  g.admit({ label, minimumBytes: mib * M, spillable: false });
const ask = (g: Governor, label: string, mib: number, options: Record<string, unknown> = {}) =>
  g
    .admitGroup({ label, grants: [{ label, minimumBytes: mib * M, spillable: false }], ...options })
    .then(
      (gs) => {
        gs.forEach((x) => x.close());
        return "served";
      },
      (e: unknown) => {
        const error = e as { sqlState?: string; name?: string };
        return error.sqlState ?? error.name ?? "error";
      },
    );

it("F-stale: refusing a job whose owner figure throws must not also refuse the statement it blocked", async () => {
  // Law: governor.ts `GovernorCallbackError` doc: the faulty request is refused, typed, "the drain
  // goes on"; a statement is refused 53200 only when no order serves it (README "Knots").
  const g = new Governor(20 * M);
  const w = await take(g, "owner account", 8);
  const f = await take(g, "finite", 9.5);
  const chain = g.openHolderChain("writer", "writer");
  // The owner's pin space: a reader's pin by identity lies in its owner (a figure pin of a
  // statement lending none counts beside every owner since #77 r3, so is read at no owner's pin).
  const space: PinSpace = { union: (sets) => (sets.length > 0 ? M : 0) };
  const job = ask(g, "job", 11, {
    holdsCredit: chain,
    returns: () => [],
    owner: {
      grants: [w],
      pins: space,
      retained: (p: number) => {
        if (p > 0) throw new Error("figure");
        return 0;
      },
    },
  });
  // A reader whose 1 MiB pin lies in the only owner: the order reads the figure at 1 MiB.
  const pin: PinSet = { space };
  const reader = ask(g, "reader", 2, { holdings: () => ({ grants: [], pins: () => pin }) });
  await tick();
  f.close();
  const out = await Promise.all([job, reader]);
  w.close();
  chain.close();
  expect(out).toEqual(["XX000", "served"]);
});

it("F-pins-throw: a `pins` callback that throws is refused typed, never escapes, never leaks", async () => {
  // Law: governor.ts `GovernorCallbackError` (#71 r4 H2): a callback that throws in the drain
  // refuses its own request, typed; nothing escapes through whichever release ran the drain.
  const g = new Governor(20 * M);
  const finite = await take(g, "finite", 17);
  const holdings = () => ({
    grants: [],
    pins: () => {
      throw new Error("pins unavailable");
    },
  });
  const answer = await ask(g, "own", 2, { holdings });
  const queuedAfterReject = g.queueLengths.admissions;
  let escaped: string | undefined;
  const other = await g
    .admitGroup({
      label: "unrelated",
      includesProgress: true,
      grants: [{ label: "u", minimumBytes: 1 * M, spillable: false }],
    })
    .catch((e: unknown) => {
      escaped = `admit: ${(e as Error).message}`;
      return [];
    });
  try {
    for (const x of other) x.close();
  } catch (e) {
    escaped = `close: ${(e as Error).message}`;
  }
  finite.close(); // the zombie request now fits and is served to nobody
  await tick();
  const leaked = g.usedBytes / M;
  expect({ answer, queuedAfterReject, escaped, leaked }).toEqual({
    answer: "XX000",
    queuedAfterReject: 0,
    escaped: undefined,
    leaked: 0,
  });
});

it("F-union-throw: a pin union that throws is never counted as nothing (no larger bound, no stall)", async () => {
  // Law: README "Holder inventory"/#71 r4 H2 and r6: a throwing figure never gives a larger
  // bound; the drain refuses that request, typed. On #71 c72d8d00 this request is refused XX000.
  const g = new Governor(20 * M);
  const backing = await take(g, "pinned backing", 10); // what the statement's pin keeps
  const space = {
    union: () => {
      throw new Error("union unavailable");
    },
  };
  const holdings = { grants: [], pins: () => ({ space }) };
  let bound: number | string;
  try {
    bound = g.servableNow(holdings) / M;
  } catch (e) {
    bound = (e as { sqlState?: string }).sqlState ?? "threw";
  }
  Governor.stallAfterMs = 400;
  const s = ask(g, "S keeps the pin", 10, { holdings: () => holdings });
  const out = await s;
  Governor.stallAfterMs = null;
  backing.close();
  expect(bound).toBe("XX000");
  expect(out).not.toBe("GovernorStallError");
});

it("F-cache-overlap: the knot cache misses a change in pin overlap (production: cached 'no knot', a stall)", async () => {
  // Law: README "Knots": the cache's inputs are everything the order reads. The order reads the
  // union of every subset of members it leaves behind; the key holds only the whole union and
  // each member's `pinned`. Verify mode throws KnotCacheInvariantError here; production skips.
  const g = new Governor(20 * M);
  const backing = await take(g, "regions a, b", 2);
  const finite = await take(g, "finite", 15.5);
  // A space with a version (`PinSpace.version`) and one set object per member, as the engine's
  // views keep theirs: the cache is used, and must see the overlap change.
  let version = 0;
  const space = {
    union: (sets: ReadonlyArray<{ region?: string }>) =>
      new Set(sets.map((x) => x.region)).size * M,
    version: () => version,
  };
  const chain = g.openHolderChain("w", "writer");
  const stop = new AbortController();
  const names = ["A", "B", "C"];
  const sets = ["b", "a", "a"].map((region) => ({ space, region }));
  const outcomes: string[][] = [];
  const jobs = [15, 16, 16].map((n, i) => {
    const name = names[i] ?? "?";
    return ask(g, name, n, {
      holdsCredit: chain,
      signal: stop.signal,
      holdings: () => ({ grants: [], pins: () => sets[i] }),
    }).then((v) => {
      outcomes.push([name, v]);
    });
  });
  await tick();
  g.give(0);
  const stats = { hits: 0, misses: 0 };
  Governor.knotCacheStats = stats;
  // Singletons 1 MiB each and the union of all (2 MiB) unchanged; {B, C} grows 1 → 2.
  const c = sets[2];
  if (c !== undefined) c.region = "b";
  version += 1;
  let escaped: string | undefined;
  try {
    g.give(0);
  } catch (e) {
    escaped = (e as Error).name;
  }
  await tick();
  Governor.knotCacheStats = null;
  const seen = [...outcomes];
  stop.abort();
  await Promise.all(jobs);
  finite.close();
  backing.close();
  chain.close();
  // After A (15 ≤ 17.5 − 2), B and C keep {a, b} = 2 MiB and each asks 16: a knot; C is youngest.
  expect({ seen, escaped }).toEqual({ seen: [["C", "53200"]], escaped: undefined });
  // Decided by the order, not a cached "no knot".
  expect(stats.misses).toBeGreaterThan(0);
});

it("F-bypass-pin: the bypass budget counts a pin shared by session waiters once", async () => {
  // Law: README "Bounded fairness": a new admission that fits beside everything waiting session
  // requests keep goes first after SESSION_BYPASS_LIMIT session grants past it. #needsSession
  // sums each waiter's `pinned`, so one 6 MiB hold kept by two waiters counts 12.
  const g = new Governor(20 * M);
  const pin = await take(g, "shared pin", 6);
  const finite = await take(g, "finite", 8);
  const set = { space: { union: (sets: readonly unknown[]) => (sets.length > 0 ? pin.held : 0) } };
  const opts = { holdings: () => ({ grants: [], pinned: () => pin.held, pins: () => set }) };
  const head = ask(g, "new admission", 9); // 6 + 9 = 15 fits once the finite holder goes
  const a = ask(g, "s1", 10, opts);
  const b = ask(g, "s2", 10, opts); // keep the session tier non-empty
  const served: string[] = [];
  const stop = g.observeGrants((e) => served.push(e.label));
  const small = Array.from({ length: 6 }, (_, i) => ask(g, `small${String(i)}`, 0.25, opts));
  await tick();
  stop();
  finite.close();
  await Promise.all([head, a, b, ...small]);
  pin.close();
  expect(g.usedBytes).toBe(0);
  expect(served.length).toBeLessThanOrEqual(SESSION_BYPASS_LIMIT);
});

it("F-bypass-tail: the fairness exception serves only the aged head ahead of the session tier", async () => {
  // Law: README "Bounded fairness": "A new admission ... goes first" (the head). The code serves
  // the whole admissions FIFO ahead (`#serve(admissions, …, ahead)`), so 'new' passes 'session'.
  const g = new Governor(20 * M);
  const held = await take(g, "keeper", 1);
  const finite = await take(g, "finite", 14);
  const order: string[] = [];
  g.observeGrants((e) => order.push(e.label));
  const head = ask(g, "aged", 6);
  const tail = ask(g, "new", 1);
  const opts = { holdings: () => ({ grants: [held] }) };
  for (let i = 0; i < SESSION_BYPASS_LIMIT; i++) await ask(g, "bypass", 1, opts);
  const session = ask(g, "session", 1, opts);
  finite.close();
  await Promise.all([head, tail, session]);
  held.close();
  expect(order.slice(-3)).toEqual(["aged", "session", "new"]);
});

it("F-session-starve: a large session-tier request is overtaken without bound by small session requests", async () => {
  // Law (stated goal, README "Bounded fairness"; task: no tier waits forever while others are
  // served): every bypass is bounded. The session tier is scanned with no aging, so a stream of
  // small requests from sessions that keep credit passes a large one indefinitely.
  const g = new Governor(20 * M);
  const keep = await take(g, "big's own grant", 1);
  const keeps = await Promise.all([0, 1, 2].map((i) => take(g, `session ${String(i)} keeps`, 2)));
  // Changed inside callbacks the compiler cannot follow.
  const state = { bigServed: false, bigQueued: false, servedWhileBigWaits: 0 };
  const ROUNDS = 200;
  // Three sessions, each keeping 2 MiB, run 3 MiB steps back to back, issuing the next before
  // ending the last: 1 + 3 × 2 + 3 × 3 = 16 MiB in use at steady state.
  const session = async (i: number) => {
    const kept = keeps[i];
    if (kept === undefined) throw new Error("session");
    let prev: readonly Grant[] | null = null;
    for (let r = 0; r < ROUNDS && !state.bigServed; r++) {
      const next = g.admitGroup({
        label: `step ${String(i)}`,
        grants: [{ label: "s", minimumBytes: 3 * M, spillable: false }],
        holdings: () => ({ grants: [kept] }),
      });
      if (prev !== null) for (const x of prev) x.close();
      prev = await next;
      // The loop runs only while it waits (`state.bigServed`, checked above).
      if (state.bigQueued) state.servedWhileBigWaits++;
      await tick();
    }
    if (prev !== null) for (const x of prev) x.close();
  };
  const sessions = [0, 1, 2].map(session);
  for (let i = 0; i < 5; i++) await tick();
  // The large request arrives into the busy system: 16 + 8 > 17.5; it fits once two steps end.
  state.bigQueued = true;
  const big = ask(g, "big", 8, { holdings: () => ({ grants: [keep] }) }).then((v) => {
    state.bigServed = true;
    return v;
  });
  await Promise.all(sessions);
  for (const k of keeps) k.close();
  const out = await big;
  keep.close();
  expect(out).toBe("served");
  expect(g.usedBytes).toBe(0);
  // Aging: passed at most SESSION_BYPASS_LIMIT times plus one pass of each session's steps.
  expect(state.servedWhileBigWaits).toBeLessThanOrEqual(SESSION_BYPASS_LIMIT + 3);
});

it("F-shared-account: a statement grant also named by maintenance's owner is counted once", async () => {
  // Law: README "Knots": each object once (a grant kept by a waiting statement and lent through
  // an owner's figure is one grant). Pre-existing in #71 c72d8d00 (24 of 90 in the earlier sweep).
  const g = new Governor(20 * M);
  const chain = g.openHolderChain("worker", "owner");
  const W = await take(g, "shared account", 4);
  const F = await take(g, "finite", 13.5);
  const job = ask(g, "job", 10, {
    holdsCredit: chain,
    owner: { grants: [W], retained: () => W.held },
    returns: () => [],
  });
  const reader = ask(g, "reader", 2, { holdings: () => ({ grants: [W] }) });
  F.close();
  const out = await Promise.all([job, reader]);
  W.close();
  chain.close();
  // 4 + 10 = 14 ≤ 17.5: the job is served, then the reader (4 + 2).
  expect(out).toEqual(["served", "served"]);
});
