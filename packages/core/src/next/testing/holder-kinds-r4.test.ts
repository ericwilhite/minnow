/**
 * #71 round-4 independent review scenarios (7e25a8d5). Pure governor plus the real WriteCredits,
 * wired as the engine wires them (`bindOwner` puts the writer's figure on its holder chain).
 *
 * Law: GOVERNOR-WAIT-POLICY point 5 (packages/core/src/next/memory/README.md): a request is refused
 * (53200) only when it could never be served beside what its statement keeps, and never left
 * waiting. "A queued holder holds what its work holds until it is served ... so that counts as
 * kept."
 */
import { afterEach, expect, it } from "vitest";
import {
  Governor,
  type Grant,
  type HolderChain,
  type LentHoldings,
  type WaitingHoldings,
} from "../memory/governor.js";
import { WriteCredits } from "../write/credits.js";

/** The review recorded each scenario's figures; kept as a no-op so the scenarios read as written. */
const out = (...a: unknown[]) => {
  void a;
};
const M = 1024 * 1024;
type Failure = Error & { sqlState?: string };
const reason = (e: unknown) => (e as Failure).sqlState ?? `${(e as Failure).name}(no sqlState)`;
const turn = () => new Promise<"pending">((resolve) => setImmediate(() => resolve("pending")));
const after = (ms: number) =>
  new Promise<"still waiting">((resolve) => setTimeout(() => resolve("still waiting"), ms));
const outcome = (promise: Promise<readonly Grant[]>) =>
  promise.then(
    (grants) => {
      grants.forEach((item) => item.close());
      return "served";
    },
    (e: unknown) => reason(e),
  );
const group = (label: string, bytes: number) => ({
  label,
  grants: [{ label, minimumBytes: bytes, spillable: false }],
});
afterEach(() => {
  Governor.stallAfterMs = null;
});

/**
 * E1: a writer-chain holder that names nothing itself (range-cursor.ts:168 `admit({holdsCredit})`,
 * catalog-migration.ts:68, native-root-credits.ts:279) holds its own statement's grants while it
 * waits ("inside a write statement the writer holds its floors and the statement its rows"). The
 * engine binds the writer's figure to the chain (credits.ts:226), so `#holderSnapshot` gives the
 * holder the chain's owner (governor.ts:890-893): it is no longer "naming nothing", the
 * conservative default (blockedNow) does not apply, and the walk counts only the writer's figure,
 * not the holder's statement's grants. The cursor can never be served (T 6 + writer 4 + S 4 + 5 =
 * 19 > 17.5); a reader behind it is left waiting.
 */
async function e1(bounded: boolean, wiring: "pure" | "credits", chainBound: boolean) {
  // The stall guard watches only the reader's step (armed just before it queues).
  Governor.stallAfterMs = null;
  const g = new Governor(20 * M);
  let chain: HolderChain;
  let close: () => void;
  if (wiring === "pure") {
    chain = g.openHolderChain("write engine", "writer");
    const W = await g.admit({ label: "writer floors", minimumBytes: 4 * M, spillable: false });
    if (chainBound)
      chain.holdings = (): LentHoldings => ({
        grants: [W],
        retained: (pinned) => Math.max(0, W.held - pinned),
      });
    close = () => {
      W.close();
      chain.close();
    };
  } else {
    const credits = await WriteCredits.open(g, { rows: 4 * M, metadata: 0, commits: 0, merge: 0 });
    expect(credits.rows.allocate(4 * M)).toBe(true);
    // As engine.ts:765 binds `writerHoldings` (with growth queued: held − lifetime − pinned).
    if (chainBound)
      credits.bindOwner(() => ({
        grants: credits.grants(),
        retained: (pinned) =>
          Math.max(0, credits.grants().reduce((sum, grant) => sum + grant.held, 0) - pinned),
      }));
    chain = credits.holderChain;
    close = () => {
      credits.rows.free(4 * M);
      credits.close();
    };
  }
  // T holds the writer turn; its own fixed (non-spillable) buffers stay while its cursor waits.
  const T = await g.admit({
    label: "write statement buffers",
    minimumBytes: 6 * M,
    spillable: false,
  });
  const S = await g.admit({ label: "read-only statement", minimumBytes: 4 * M, spillable: false });
  const stopCursor = new AbortController();
  const cursor = g
    .admit({
      label: "write index range",
      minimumBytes: 5 * M,
      spillable: false,
      holdsCredit: chain,
      nameless: true,
      signal: stopCursor.signal,
    })
    .then(
      (grant) => {
        grant.close();
        return "served";
      },
      (e: unknown) => reason(e),
    );
  const cursorFirst = await Promise.race([cursor, turn()]);
  const holdings = (): WaitingHoldings => ({ grants: [S] });
  const bound = g.servableNow(holdings()) / M;
  const stopStep = new AbortController();
  if (bounded) Governor.stallAfterMs = 1_000;
  const step = outcome(
    g.admitGroup({
      ...group("reader step", 1 * M),
      signal: stopStep.signal,
      ...(bounded ? { holdings } : {}),
    }),
  );
  const first = await Promise.race([step, turn()]);
  const final = await Promise.race([step, after(2_500)]);
  const cursorThen = await Promise.race([cursor, turn()]);
  // Cleanup: the reader ends (its step withdrawn), so the cursor fits; T ends.
  stopStep.abort(new Error("reader ended"));
  await step;
  S.close();
  const cursorFinal = await Promise.race([cursor, after(500)]);
  stopCursor.abort(new Error("cleanup"));
  await cursor;
  T.close();
  close();
  await turn();
  return { cursorFirst, bound, first, final, cursorThen, cursorFinal, used: g.usedBytes };
}

it("E1 range-cursor-shaped holder in the engine-bound writer chain: reader left waiting", async () => {
  const results: Record<string, unknown> = {};
  for (const wiring of ["pure", "credits"] as const)
    for (const chainBound of [false, true]) {
      const bounded = await e1(true, wiring, chainBound);
      const unbounded = await e1(false, wiring, chainBound);
      results[`${wiring}/${chainBound ? "bound chain" : "unbound chain"}`] = { bounded, unbounded };
    }
  out("E1", JSON.stringify(results));
  for (const value of Object.values(results)) {
    const { bounded, unbounded } = value as {
      bounded: Awaited<ReturnType<typeof e1>>;
      unbounded: Awaited<ReturnType<typeof e1>>;
    };
    // The truth: unbounded, the reader is never served while it keeps its 4 (the cursor never fits).
    expect(unbounded.final).toBe("still waiting");
    expect(unbounded.used).toBe(0);
    expect(bounded.used).toBe(0);
    // So the law requires 53200 for the bounded reader, never a wait.
    expect(bounded.final, JSON.stringify(value)).toBe("53200");
  }
});

/**
 * E2: a nameless holder's credit is held while it waits, so a named holder AHEAD of it needs room
 * beside that credit too. The default (blockedNow) judges only the nameless holder itself against
 * what is held now; the walk checks the holder ahead without the nameless holder's credit.
 * Two owner chains (exclusive owner work), H1 named (returns its account), H2 naming nothing.
 * Cap 20 (ordinary 17.5). GA 2 (H1's), GB 6 (H2's owner keeps it until H2 is served), S 4.
 * H1 asks 9: 2 + 6 + 4 + 9 = 21 > 17.5, never; H2 (1) waits behind H1 (FIFO): S never served.
 * R* (#77): the maintenance tier is served work-conserving, so a nameless H2 that fits now is
 * served at once and leaves the queue (its credit is then a finite holder's); H2 asks 6 here
 * (12 + 6 > 17.5), so it stays queued beside H1, the case this is about.
 */
async function e2(bounded: boolean) {
  // The stall guard watches only the reader's step (armed just before it queues).
  Governor.stallAfterMs = null;
  const g = new Governor(20 * M);
  const a = g.openHolderChain("owner A", "owner");
  const b = g.openHolderChain("owner B", "owner");
  const GA = await g.admit({ label: "A account", minimumBytes: 2 * M, spillable: false });
  const GB = await g.admit({ label: "B retained input", minimumBytes: 6 * M, spillable: false });
  const S = await g.admit({ label: "read-only statement", minimumBytes: 4 * M, spillable: false });
  const stop = new AbortController();
  const h1 = outcome(
    g.admitGroup({
      ...group("H1 named", 9 * M),
      holdsCredit: a,
      signal: stop.signal,
      returns: () => [{ grant: GA, bytes: GA.held }],
    }),
  );
  const h2 = outcome(
    g.admitGroup({
      ...group("H2 nameless", 6 * M),
      holdsCredit: b,
      nameless: true,
      signal: stop.signal,
    }),
  );
  const queued = [await Promise.race([h1, turn()]), await Promise.race([h2, turn()])];
  const holdings = (): WaitingHoldings => ({ grants: [S] });
  const bound = g.servableNow(holdings()) / M;
  const stopStep = new AbortController();
  if (bounded) Governor.stallAfterMs = 1_000;
  const step = outcome(
    g.admitGroup({
      ...group("reader step", 1 * M),
      signal: stopStep.signal,
      ...(bounded ? { holdings } : {}),
    }),
  );
  const first = await Promise.race([step, turn()]);
  const final = await Promise.race([step, after(2_500)]);
  stopStep.abort(new Error("reader ended"));
  await step;
  stop.abort(new Error("cleanup"));
  await Promise.all([h1, h2]);
  for (const grant of [S, GA, GB]) grant.close();
  a.close();
  b.close();
  await turn();
  return { queued, bound, first, final, used: g.usedBytes };
}

it("E2 a named holder ahead of a nameless holder's credit: reader left waiting", async () => {
  const bounded = await e2(true);
  const unbounded = await e2(false);
  out("E2", JSON.stringify({ bounded, unbounded }));
  expect(unbounded.final, "never served unbounded").toBe("still waiting");
  expect(bounded.used).toBe(0);
  expect(bounded.final, "so the law requires 53200").toBe("53200");
});

/**
 * F1: the conservative default refuses a reader that waiting serves. A snapshot-load-shaped owner
 * chain holder that holds nothing of its own (an owner chain is opened only when it retains
 * input; here 1 MiB), asking 6, behind an independent finite holder F 8: 1 + 4 + 8 + 6 = 19 >
 * 17.5 now; once F releases, 1 + 4 + 6 = 11 fits. The reader (asks 1) is served unbounded.
 * Bounded: refused at once (the acknowledged cost of the default). Recorded, not a defect claim.
 */
async function f1(bounded: boolean) {
  Governor.stallAfterMs = bounded ? 1_500 : null;
  const g = new Governor(20 * M);
  const load = g.openHolderChain("portable snapshot load", "owner");
  const retained = await g.admit({
    label: "load retained input",
    minimumBytes: 1 * M,
    spillable: false,
  });
  const S = await g.admit({ label: "read-only statement", minimumBytes: 4 * M, spillable: false });
  const F = await g.admit({ label: "finite", minimumBytes: 8 * M, spillable: false });
  const holder = outcome(
    g.admitGroup({ ...group("snapshot complete step", 6 * M), holdsCredit: load, nameless: true }),
  );
  const queued = await Promise.race([holder, turn()]);
  const step = outcome(
    g.admitGroup({
      ...group("reader step", 1 * M),
      ...(bounded ? { holdings: () => ({ grants: [S] }) } : {}),
    }),
  );
  const first = await Promise.race([step, turn()]);
  F.close();
  const final = await Promise.race([step, after(1_000)]);
  const h = await Promise.race([holder, after(500)]);
  S.close();
  retained.close();
  load.close();
  await turn();
  return { queued, first, final, holder: h, used: g.usedBytes };
}

it("F1 the conservative default: a reader behind a nameless holder that waiting would serve", async () => {
  const bounded = await f1(true);
  const unbounded = await f1(false);
  out("F1", JSON.stringify({ bounded, unbounded }));
  expect(unbounded.final).toBe("served");
  expect(bounded.used).toBe(0);
  // The default's documented cost: refused, never left waiting.
  expect(bounded.final).toBe("53200");
});

/**
 * F1 (#71 r4, the second half): beside what is held now, a statement's own spillable grant whose
 * reclaim is not asked yet counts nothing: the reclaim its wait asks for returns it. Cap 20, so
 * ordinary 17.5: the statement's spillable X 4 and another statement's F 8 are held; a nameless
 * holder H asks 6, which fits beside what is held now only without X (8 + 6 = 14, with X 18).
 * H's wait asks X's reclaim, which returns X a little later (an asynchronous spill), so the step
 * (1, naming X) is checked while X is still held: it is not refused, and once X returns H is
 * served, then the step.
 */
it("F1 a waiting statement's own unasked spillable grant counts nothing beside what is held now", async () => {
  Governor.stallAfterMs = 1_500;
  const g = new Governor(20 * M);
  const load = g.openHolderChain("portable snapshot load", "owner");
  const X = await g.admit({ label: "statement spill", minimumBytes: 4 * M, spillable: true });
  let asked = 0;
  // (Like every spill of the engine, it returns a promise: `Grant.onReclaimRequest`.)
  X.onReclaimRequest(async () => {
    asked++;
    await after(50);
    X.release(X.held);
  });
  const F = await g.admit({ label: "finite", minimumBytes: 8 * M, spillable: false });
  const holder = outcome(
    g.admitGroup({ ...group("nameless holder", 6 * M), holdsCredit: load, nameless: true }),
  );
  const queued = await Promise.race([holder, turn()]);
  const step = outcome(
    g.admitGroup({ ...group("reader step", 1 * M), holdings: () => ({ grants: [X] }) }),
  );
  const first = await Promise.race([step, turn()]);
  const final = await Promise.race([step, after(1_000)]);
  const h = await Promise.race([holder, after(500)]);
  F.close();
  X.close();
  load.close();
  await turn();
  out("F1b", JSON.stringify({ queued, first, final, holder: h, asked, used: g.usedBytes }));
  expect(first).not.toBe("53200");
  expect(final).toBe("served");
  expect(h).toBe("served");
  expect(asked).toBeGreaterThan(0);
  expect(g.usedBytes).toBe(0);
});

/**
 * G1: lent and queued at once, engine-shaped: the statement holds the turn (lent = writerHoldings
 * object L1), the writer's growth names a separate figure object L2 (credits.ts:816 calls
 * `this.#owner()` once per growth), and a nameless chain holder gets a third (chain.holdings()).
 * One figure must count once. Writer accounts 6 (lifetime 2 in rows, pin 1 in rows), S 2 + pin 1,
 * F 5. Growth 4 queued behind F; a chain holder (cursor) 1 queued too.
 * The figure: 6 − 2 − 1 = 3; walk used = lifetime 2 + pin 1 + 3 + S 2 = 8. Growth: 8 + 4 = 12 fits;
 * it returns rows above its floor (capped at the figure: 3), cursor fits; bound 17.5 − 5 = 12.5.
 * Double counted it would be 9.5 or less.
 */
it("G1 lent + queued + a chain holder carrying its statement's holdings: the writer's one figure counts once", async () => {
  Governor.stallAfterMs = 1_500;
  const g = new Governor(20 * M);
  const credits = await WriteCredits.open(g, { rows: 6 * M, metadata: 0, commits: 0, merge: 0 });
  expect(credits.rows.allocate(6 * M)).toBe(true); // lifetime 2 + pinned retired memtable 1 + rows 3
  const unregister = g.registerPermanent(() => 2 * M, "write path lifetime");
  const figure = (): LentHoldings => ({
    grants: credits.grants(),
    retained: (pinned) =>
      Math.max(0, credits.grants().reduce((sum, grant) => sum + grant.held, 0) - 2 * M - pinned),
  });
  credits.bindOwner(figure);
  const S = await g.admit({ label: "write statement", minimumBytes: 2 * M, spillable: false });
  const F = await g.admit({ label: "finite", minimumBytes: 5 * M, spillable: false });
  // used 15 (rows all allocated: no idle to fund from). Growth 4 → 19 > 17.5: queued.
  const F2 = await g.admit({ label: "finite 2", minimumBytes: 2 * M, spillable: false });
  const stop = new AbortController();
  const grew = credits.growTo(credits.metadata, 4 * M, stop.signal, false).then(
    () => "served",
    (e: unknown) => reason(e),
  );
  const growthFirst = await Promise.race([grew, turn()]);
  const stopCursor = new AbortController();
  // As the engine opens a write statement's range cursor (#71 r5): it carries its statement's
  // holdings (the write statement S, holding the writer's turn).
  const cursor = g
    .admitGroup({
      label: "write index range",
      grants: [{ label: "write index range", minimumBytes: 1 * M, spillable: false }],
      holdsCredit: credits.holderChain,
      holdings: () => ({ grants: [S], lent: figure() }),
      signal: stopCursor.signal,
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served";
      },
      (e: unknown) => reason(e),
    );
  const cursorFirst = await Promise.race([cursor, turn()]);
  const holdings = (): WaitingHoldings => ({ grants: [S], lent: figure(), pinned: () => 1 * M });
  const turnHolder = g.servableNow(holdings()) / M;
  const turnless = g.servableNow({ grants: [S], pinned: () => 1 * M }) / M;
  out(
    "G1",
    JSON.stringify({
      growthFirst,
      cursorFirst,
      turnHolder,
      turnless,
      queued: credits.queuedGrowth,
    }),
  );
  stop.abort(new Error("stop"));
  stopCursor.abort(new Error("stop"));
  await Promise.all([grew, cursor]);
  for (const grant of [S, F, F2]) grant.close();
  credits.rows.free(6 * M);
  unregister();
  credits.close();
  await turn();
  expect(g.usedBytes).toBe(0);
  // The growth's returns (rows above its floor) credit the whole figure (3) once served: the lent
  // writer then keeps nothing beyond lifetime and pin: 17.5 − (2 + 1 + 2) = 12.5. Counted twice
  // (lent + the growth's figure, or + the chain's), it would be 9.5 or less.
  expect(turnHolder, "lent and queued: counted once").toBe(12.5);
  // Turn-less: the writer's figure is free once its last queued holder (the cursor) is served:
  // 17.5 − (lifetime 2 + pin 1 + S 2) = 12.5.
  expect(turnless).toBe(12.5);
});

/** H1: callbacks that throw: servableNow refuses nothing; the drain refuses only the holder, typed. */
it("H1 a throwing owner.retained / chain.holdings: servableNow side-effect free, drain typed", async () => {
  const g = new Governor(20 * M);
  const chain = g.openHolderChain("write engine", "writer");
  const W = await g.admit({ label: "writer", minimumBytes: 4 * M, spillable: false });
  const S = await g.admit({ label: "S", minimumBytes: 1 * M, spillable: false });
  const blocker = await g.admit({ label: "blocker", minimumBytes: 12 * M, spillable: false });
  let throwing = false;
  chain.holdings = () => {
    if (throwing) throw new Error("chain figure failed");
    return { grants: [W], retained: (pinned) => Math.max(0, W.held - pinned) };
  };
  const ownerFigure: LentHoldings = {
    grants: [W],
    retained: (pinned) => {
      if (throwing) throw new Error("owner figure failed");
      return Math.max(0, W.held - pinned);
    },
  };
  const named = g
    .admitGroup({
      ...group("growth", 3 * M),
      holdsCredit: chain,
      owner: ownerFigure,
      returns: () => [],
    })
    .then(
      () => "served",
      (e: unknown) =>
        `${(e as Failure).name}/${(e as Failure).sqlState ?? "-"}/${(e as Error).message}`,
    );
  const nameless = g
    .admit({
      label: "cursor",
      minimumBytes: 1 * M,
      spillable: false,
      holdsCredit: chain,
      nameless: true,
    })
    .then(
      () => "served",
      (e: unknown) =>
        `${(e as Failure).name}/${(e as Failure).sqlState ?? "-"}/${(e as Error).message}`,
    );
  expect(await Promise.race([named, turn()])).toBe("pending");
  throwing = true;
  const bound = g.servableNow({ grants: [] });
  const still = [await Promise.race([named, turn()]), await Promise.race([nameless, turn()])];
  // A drain with a waiter carrying holdings reads the snapshot with refusal on.
  const step = outcome(
    g.admitGroup({ ...group("reader step", 1 * M), holdings: () => ({ grants: [S] }) }),
  );
  const results = [await named, await nameless, await Promise.race([step, turn()])];
  blocker.close();
  const stepFinal = await Promise.race([step, after(500)]);
  S.close();
  W.close();
  chain.close();
  await turn();
  out("H1", JSON.stringify({ bound, still, results, stepFinal, used: g.usedBytes }));
  expect(still).toEqual(["pending", "pending"]);
  expect(results[0]).toMatch(/^GovernorCallbackError\/XX000/u);
  expect(results[1]).toMatch(/^GovernorCallbackError\/XX000/u);
  expect(stepFinal).toBe("served");
  expect(g.usedBytes).toBe(0);
});

/**
 * C2: cancellation around the new paths: the last named holder of an owner withdrawn while a
 * reader waits; the reader's own step withdrawn behind a nameless-chain holder; a growth
 * cancelled from inside owner.retained. usedBytes and queuedGrowth back to 0.
 */
it("C2 cancellations: last owner holder withdrawn, step withdrawn, abort inside retained", async () => {
  Governor.stallAfterMs = 1_500;
  const g = new Governor(20 * M);
  const credits = await WriteCredits.open(g, { rows: 6 * M, metadata: 0, commits: 0, merge: 0 });
  expect(credits.rows.allocate(6 * M)).toBe(true);
  const stopGrowth = new AbortController();
  let abortInside = false;
  credits.bindOwner(() => ({
    grants: credits.grants(),
    retained: (pinned) => {
      if (abortInside) {
        abortInside = false;
        stopGrowth.abort(new Error("cancelled inside retained"));
      }
      return Math.max(0, credits.grants().reduce((sum, grant) => sum + grant.held, 0) - pinned);
    },
  }));
  const S = await g.admit({ label: "reader", minimumBytes: 4 * M, spillable: false });
  const F = await g.admit({ label: "finite", minimumBytes: 6 * M, spillable: false });
  // used 16; growth 4 → 20 > 17.5 queued; after F: 6 + 4 + 4 = 14 fits.
  const grew = credits.growTo(credits.metadata, 4 * M, stopGrowth.signal, false).then(
    () => "served",
    (e: unknown) => (e as Error).message,
  );
  const g1 = await Promise.race([grew, turn()]);
  // Reader step A (withdrawn while waiting).
  const stopA = new AbortController();
  const a = outcome(
    g.admitGroup({
      ...group("step A", 1 * M),
      signal: stopA.signal,
      holdings: () => ({ grants: [S] }),
    }),
  );
  const aFirst = await Promise.race([a, turn()]);
  stopA.abort(new Error("A withdrawn"));
  const aResult = await a;
  // Reader step B; then the growth is cancelled from inside the owner's figure during a drain.
  abortInside = true;
  const b = outcome(g.admitGroup({ ...group("step B", 1 * M), holdings: () => ({ grants: [S] }) }));
  const bFirst = await Promise.race([b, turn()]);
  const growthResult = await grew;
  F.close();
  const bFinal = await Promise.race([b, after(1_000)]);
  S.close();
  credits.rows.free(6 * M);
  credits.close();
  await turn();
  out(
    "C2",
    JSON.stringify({
      g1,
      aFirst,
      aResult,
      bFirst,
      growthResult,
      bFinal,
      queued: credits.queuedGrowth,
      used: g.usedBytes,
    }),
  );
  expect(g.usedBytes).toBe(0);
  expect(credits.queuedGrowth).toEqual({ ordinary: 0, progress: 0 });
  expect(bFinal).toBe("served");
});

/**
 * H2: the callbacks inside a waiter's `WaitingHoldings` (`pinned`, `lent.retained`) are called by
 * `#servable` unguarded (governor.ts:949, :1025): one that throws escapes the drain into whatever
 * released memory, untyped, instead of refusing its own request (README: "A holdings, returns,
 * owner or onLeave callback that throws refuses only its own request, typed").
 */
it("H2 a throwing pinned / lent.retained inside a waiter's holdings", async () => {
  const results: Record<string, unknown> = {};
  for (const which of ["pinned", "lent.retained"] as const) {
    const g = new Governor(20 * M);
    const blocker = await g.admit({ label: "blocker", minimumBytes: 16 * M, spillable: false });
    const other = await g.admit({ label: "other", minimumBytes: 1 * M, spillable: false });
    let throwing = false;
    const fail = () => {
      if (throwing) throw new Error(`${which} failed`);
      return 0;
    };
    const step = outcome(
      g.admitGroup({
        ...group("step", 2 * M),
        holdings: () =>
          which === "pinned"
            ? { grants: [], pinned: fail }
            : { grants: [], lent: { grants: [], retained: fail } },
      }),
    );
    const first = await Promise.race([step, turn()]);
    throwing = true;
    let releaseThrew: string | null = null;
    try {
      other.close(); // any release runs the drain
    } catch (error) {
      releaseThrew = (error as Error).message;
    }
    const stepNow = await Promise.race([step, turn()]);
    throwing = false;
    blocker.close();
    const stepFinal = await Promise.race([step, after(300)]);
    await turn();
    results[which] = { first, releaseThrew, stepNow, stepFinal, used: g.usedBytes };
  }
  out("H2", JSON.stringify(results));
  for (const value of Object.values(results)) {
    const r = value as { releaseThrew: string | null; stepNow: string };
    expect(r.releaseThrew, "nothing escapes through the release").toBeNull();
    expect(r.stepNow, "its own request is refused, typed").toBe("XX000");
  }
});

/**
 * E3 (design note): `retained(pinned)` receives the statement's whole pin for every owner. With two
 * owners (no second one exists in the engine today), the pin inside A is subtracted from B too.
 * Cap 20 (17.5). A 6 (S's pin 4 inside), B 8, S 2 + pin 4, F 1. Job A (1, owner A) then job B (4,
 * owner B). Job A fits once F goes; A's work then frees A beyond the pin; job B needs 4 beside pin 4
 * + B 8 + S 2 = 18 > 17.5: never. Walk: B counted 8 − 4 = 4: fits, bound 11.5, the reader waits.
 */
async function e3(bounded: boolean) {
  // The stall guard watches only the reader's step (armed just before it queues).
  Governor.stallAfterMs = null;
  const g = new Governor(20 * M);
  const ca = g.openHolderChain("owner A", "owner");
  const cb = g.openHolderChain("owner B", "owner");
  const A = await g.admit({ label: "A", minimumBytes: 6 * M, spillable: false });
  const B = await g.admit({ label: "B", minimumBytes: 8 * M, spillable: false });
  const S = await g.admit({ label: "S", minimumBytes: 2 * M, spillable: false });
  const F = await g.admit({ label: "F", minimumBytes: 1 * M, spillable: false });
  const figure = (grant: Grant): LentHoldings => ({
    grants: [grant],
    retained: (pinned) => Math.max(0, grant.held - pinned),
  });
  const stop = new AbortController();
  const jobA = g
    .admitGroup({
      ...group("job A", 1 * M),
      holdsCredit: ca,
      owner: figure(A),
      returns: () => [],
      signal: stop.signal,
    })
    .then(
      (grants) => {
        grants.forEach((x) => x.close());
        A.release(A.held - 4 * M); // its work ends: A keeps only the reader's pin
        return "served";
      },
      (e: unknown) => reason(e),
    );
  const jobB = outcome(
    g.admitGroup({
      ...group("job B", 4 * M),
      holdsCredit: cb,
      owner: figure(B),
      returns: () => [],
      signal: stop.signal,
    }),
  );
  await turn();
  const holdings = (): WaitingHoldings => ({ grants: [S], pinned: () => 4 * M });
  const bound = g.servableNow(holdings()) / M;
  const stopStep = new AbortController();
  if (bounded) Governor.stallAfterMs = 1_000;
  const step = outcome(
    g.admitGroup({
      ...group("reader step", 1 * M),
      signal: stopStep.signal,
      ...(bounded ? { holdings } : {}),
    }),
  );
  const first = await Promise.race([step, turn()]);
  F.close();
  const a = await Promise.race([jobA, after(300)]);
  const final = await Promise.race([step, after(2_500)]);
  stopStep.abort(new Error("reader ended"));
  await step;
  stop.abort(new Error("cleanup"));
  await Promise.all([jobA, jobB]);
  for (const grant of [S, A, B]) grant.close();
  ca.close();
  cb.close();
  await turn();
  return { bound, first, jobA: a, final, used: g.usedBytes };
}

it("E3 a pin passed whole to two owners' figures (design note)", async () => {
  const bounded = await e3(true);
  const unbounded = await e3(false);
  out("E3", JSON.stringify({ bounded, unbounded }));
  expect(unbounded.final).toBe("still waiting");
  expect(bounded.final).toBe("53200");
});
