/**
 * #71 round-3 review scenarios: what a queued holder keeps beside a waiting statement.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5, memory/README.md): a request is refused (53200) only when it
 * could never be served beside what its statement keeps, and never left waiting.
 * - A1, A2, A3 (P1): the owner's holdings a queued holder holds count once, by the owner's one
 *   figure (`NativeGrantGroupOptions.owner`, `LentHoldings.retained`), beyond its lifetime holding
 *   and the statement's pin inside them: never twice (a false 53200).
 * - B1, B2 (P2): a queued holder that names neither `returns` nor `owner` holds credit nobody named:
 *   refused (53200), never a stall.
 * - D (P3): a lent grant's loan a served job returns lowers the loans too.
 * - C1: cancellations around them leave nothing held.
 */
import { afterEach, expect, it } from "vitest";
import { Governor, type Grant, type WaitingHoldings } from "../memory/governor.js";
import { WriteCredits } from "../write/credits.js";

type Failure = Error & { sqlState?: string };
const reasonNoState = (e: unknown) =>
  (e as Failure).sqlState ?? `${(e as Failure).name}(no sqlState)`;
const reasonName = (e: unknown) => (e as Failure).sqlState ?? (e as Failure).name;
const reasonMessage = (e: unknown) => (e as Failure).sqlState ?? (e as Failure).message;
const M = 1024 * 1024;
const turn = () => new Promise<"pending">((resolve) => setImmediate(() => resolve("pending")));
const outcome = (promise: Promise<readonly Grant[]>) =>
  promise.then(
    (grants) => {
      grants.forEach((item) => item.close());
      return "served";
    },
    (e: unknown) => reasonNoState(e),
  );
const group = (label: string, bytes: number) => ({
  label,
  grants: [{ label, minimumBytes: bytes, spillable: false }],
});
afterEach(() => {
  Governor.stallAfterMs = null;
});

/**
 * A1: the writer's registered lifetime holding lies inside its accounts (engine.ts #lifetimeBytes:
 * rows lifetime, commits lifetime, metadata). `#servable` starts `used` at permanentBytes and then,
 * for a turn-less waiter, adds every named account's whole `held`: the lifetime part twice.
 */
async function a1(bounded: boolean) {
  Governor.stallAfterMs = 1_000;
  const g = new Governor(20 * M);
  const writer = g.openHolderChain("writer", "writer");
  // Writer rows account: 6 MiB, of which 4 MiB is its registered lifetime holding.
  const W = await g.admit({ label: "writer rows", minimumBytes: 6 * M, spillable: false });
  const unregister = g.registerPermanent(() => 4 * M, "write path lifetime");
  const S = await g.admit({ label: "read-only statement", minimumBytes: 6 * M, spillable: false });
  const F = await g.admit({ label: "independent finite", minimumBytes: 5 * M, spillable: false });
  // used 17. Flush growth 4: 21 > 20 now; once F releases, 12 + 4 = 16 <= 17.5: served. Its work
  // then returns W's 2 above the lifetime floor and its own 4: used 10 -> a 1 MiB step fits.
  const growth = g
    .admitGroup({
      ...group("flush metadata growth", 4 * M),
      holdsCredit: writer,
      returns: () => [{ grant: W, bytes: Math.max(0, W.held - 4 * M) }],
      // The writer's figure (the engine's `writerHoldings`): its rows beyond its lifetime holding.
      owner: { grants: [W], retained: (pinned) => Math.max(0, W.held - 4 * M - pinned) },
    })
    .then(
      async (grants) => {
        await turn();
        W.release(W.held - 4 * M);
        grants.forEach((x) => x.close());
        return "served";
      },
      (e: unknown) => reasonName(e),
    );
  expect(await Promise.race([growth, turn()])).toBe("pending");
  const holdings = (): WaitingHoldings => ({ grants: [S] });
  const bound = g.servableNow(holdings()) / M;
  const step = outcome(
    g.admitGroup({ ...group("statement step", 1 * M), ...(bounded ? { holdings } : {}) }),
  );
  const first = await Promise.race([step, turn()]);
  F.close();
  const final = await step;
  const grew = await growth;
  S.close();
  unregister();
  W.close();
  writer.close();
  return { bound, first, final, grew, used: g.usedBytes };
}

it("A1 lifetime inside a named account is counted twice for a turn-less waiter", async () => {
  const bounded = await a1(true);
  const unbounded = await a1(false);
  expect(unbounded.final, "the drain serves it unbounded").toBe("served");
  expect(bounded.final, "so a bound refusal is false").toBe("served");
});

/** A2: the same with the real WriteCredits owner (growTo background growth names all four accounts). */
async function a2(bounded: boolean) {
  Governor.stallAfterMs = 1_000;
  const g = new Governor(20 * M);
  const credits = await WriteCredits.open(g, { rows: 6 * M, metadata: 0, commits: 0, merge: 0 });
  expect(credits.rows.allocate(4 * M)).toBe(true); // lifetime controls charged to rows
  const unregister = g.registerPermanent(() => 4 * M, "write path lifetime");
  // As the engine binds it (`writerHoldings`): the accounts beyond the lifetime inside them.
  credits.bindOwner(() => ({
    grants: credits.grants(),
    retained: (pinned) =>
      Math.max(0, credits.grants().reduce((sum, grant) => sum + grant.held, 0) - 4 * M - pinned),
  }));
  const S = await g.admit({ label: "read-only statement", minimumBytes: 6 * M, spillable: false });
  const F = await g.admit({ label: "independent finite", minimumBytes: 5 * M, spillable: false });
  const stop = new AbortController();
  const grew = credits.growTo(credits.metadata, 5 * M, stop.signal, false).then(
    () => "served",
    (e: unknown) => reasonName(e),
  );
  const pending = await Promise.race([grew, turn()]);
  const holdings = (): WaitingHoldings => ({ grants: [S] });
  const bound = g.servableNow(holdings()) / M;
  const step = outcome(
    g.admitGroup({ ...group("statement step", 1 * M), ...(bounded ? { holdings } : {}) }),
  );
  const first = await Promise.race([step, turn()]);
  F.close();
  const grewNow = await Promise.race([grew, turn()]);
  // The flush work finishes: metadata credit back to idle and released.
  const final = await Promise.race([
    step,
    new Promise<string>((r) => setTimeout(() => r("still waiting"), 1_500)),
  ]);
  stop.abort(new Error("stop"));
  await grew;
  S.close();
  credits.rows.free(4 * M);
  unregister();
  credits.close();
  await turn();
  return { pending, bound, first, grewNow, final, used: g.usedBytes };
}

it("A2 real WriteCredits: lifetime inside rows counted twice -> false 53200", async () => {
  const bounded = await a2(true);
  const unbounded = await a2(false);
  expect(unbounded.final).toBe("served");
  expect(bounded.final).toBe("served");
});

/**
 * B1: a queued holder that names no `returns` (range cursor of a write statement, native root's
 * retained base, catalog migration, snapshot load, a statement step) still counts as finite for a
 * turn-less waiter: the r2 N1 knot with a different holder kind.
 */
it("B1 holder growth without returns (range-cursor shape) beside a turn-less statement", async () => {
  Governor.stallAfterMs = 600;
  const g = new Governor(20 * M);
  const writer = g.openHolderChain("writer", "writer");
  const writerAccount = await g.admit({
    label: "writer floors",
    minimumBytes: 8 * M,
    spillable: false,
  });
  const statement = await g.admit({
    label: "read-only statement",
    minimumBytes: 8 * M,
    spillable: false,
  });
  // A write statement's range cursor waits as holder growth (it holds the writer's floors and its
  // statement's rows); 8 + 8 + 5 > 20.
  const cursor = g
    .admit({
      label: "range cursor",
      minimumBytes: 5 * M,
      spillable: false,
      holdsCredit: writer,
      nameless: true,
    })
    .then(
      (grant) => {
        grant.close();
        return "served";
      },
      (e: unknown) => reasonNoState(e),
    );
  expect(await Promise.race([cursor, turn()])).toBe("pending");
  const holdings = (): WaitingHoldings => ({ grants: [statement] });
  const bound = g.servableNow(holdings()) / M;
  const step = outcome(g.admitGroup({ ...group("statement step", 1 * M), holdings }));
  const first = await Promise.race([step, turn()]);
  const final = await step;
  statement.close();
  const c = await cursor;
  writerAccount.close();
  writer.close();
  expect(g.usedBytes).toBe(0);
  expect(
    bound,
    "the cursor holds credit nobody named: nothing behind it counts",
  ).toBeLessThanOrEqual(0);
  expect(first, "refused at once").toBe("53200");
  expect(final).toBe("53200");
  expect(c, "the cursor is served once the statement ends").toBe("served");
});

it("B2 the turn holder's statement step (WriteCredits.growTo with holdings) beside a turn-less statement", async () => {
  Governor.stallAfterMs = 600;
  const g = new Governor(20 * M);
  const credits = await WriteCredits.open(g, { rows: 8 * M, metadata: 0, commits: 0, merge: 0 });
  expect(credits.rows.allocate(8 * M)).toBe(true);
  const reader = await g.admit({
    label: "read-only statement",
    minimumBytes: 8 * M,
    spillable: false,
  });
  // The write statement holding the turn grows its metadata: a step with its holdings (lent writer).
  const stop = new AbortController();
  const writerStatement: WaitingHoldings = {
    grants: [],
    lent: {
      grants: credits.grants(),
      retained: () => credits.grants().reduce((s, x) => s + x.held, 0),
    },
  };
  const stepW = Promise.resolve(
    credits.prepareMetadata(5 * M, stop.signal, false, () => writerStatement),
  ).then(
    () => "served",
    (e: unknown) => reasonNoState(e),
  );
  const wFirst = await Promise.race([stepW, turn()]);
  const holdings = (): WaitingHoldings => ({ grants: [reader] });
  const bound = g.servableNow(holdings()) / M;
  const step = outcome(g.admitGroup({ ...group("reader step", 1 * M), holdings }));
  const first = await Promise.race([step, turn()]);
  const final = await step;
  reader.close();
  const w = await Promise.race([
    stepW,
    new Promise<string>((r) => setTimeout(() => r("still waiting"), 1_000)),
  ]);
  stop.abort(new Error("stop"));
  await stepW;
  credits.rows.free(8 * M);
  credits.close();
  expect(g.usedBytes).toBe(0);
  expect(wFirst, "the turn holder's step waits").toBe("pending");
  // The reader and the turn holder's step need each other's credit: a knot, its youngest member
  // (the reader) refused at once (the R* knot check; `bound` is what servableNow reports beside it).
  void bound;
  expect(first, "the reader is refused at once").toBe("53200");
  expect(final === "53200" || w === "53200").toBe(true);
});

/**
 * A3: a turn-less read-only transaction's snapshot pin (`WaitingHoldings.pinned`, e.g. a flushed
 * memtable kept for it) is charged to the writer's rows account. `#servable` adds `pinned` and then
 * the whole named account again: the pin twice (the lent path subtracts it in `retained(pinned)`).
 */
async function a3(bounded: boolean) {
  Governor.stallAfterMs = 1_000;
  const g = new Governor(20 * M);
  const writer = g.openHolderChain("writer", "writer");
  // Writer rows: 7 MiB, of which 4 MiB is a retired memtable kept for the old reader below.
  const W = await g.admit({ label: "writer rows", minimumBytes: 7 * M, spillable: false });
  const S = await g.admit({ label: "read-only statement", minimumBytes: 4 * M, spillable: false });
  const F = await g.admit({ label: "independent finite", minimumBytes: 5 * M, spillable: false });
  // used 16. Flush growth 3: 19 > 17.5 now; once F releases, 11 + 3 = 14 <= 17.5: served; its
  // work returns 3 of W (what the reader does not pin) and its own 3: used 8.
  const growth = g
    .admitGroup({
      ...group("flush metadata growth", 3 * M),
      holdsCredit: writer,
      returns: () => [{ grant: W, bytes: Math.max(0, W.held - 4 * M) }],
      // The writer's figure: its rows beyond the reader's pin inside them (no lifetime here).
      owner: { grants: [W], retained: (pinned) => Math.max(0, W.held - pinned) },
    })
    .then(
      async (grants) => {
        await turn();
        W.release(W.held - 4 * M);
        grants.forEach((x) => x.close());
        return "served";
      },
      (e: unknown) => reasonName(e),
    );
  expect(await Promise.race([growth, turn()])).toBe("pending");
  const holdings = (): WaitingHoldings => ({ grants: [S], pinned: () => 4 * M });
  const bound = g.servableNow(holdings()) / M;
  const step = outcome(
    g.admitGroup({ ...group("statement step", 1 * M), ...(bounded ? { holdings } : {}) }),
  );
  const first = await Promise.race([step, turn()]);
  F.close();
  const final = await step;
  const grew = await growth;
  S.close();
  W.close();
  writer.close();
  return { bound, first, final, grew, used: g.usedBytes };
}

// A declared limit under R* (#77 r3): a figure pin of a statement that lends no owner counts on
// its own, beside the owner's figure, so this reader is refused early, typed, never left waiting.
// Placed in the one owner counted (#71 r3 A3's fix, which #71's FIFO walk keeps), it hid that
// owner's account when the pin lay in an owner no waiter names, and a knot went unrefused
// (serving-orders-generated, `two` with figures). Engine statements pin by identity in their
// space's owner, where A3's law holds (the identity cases above).
it("A3 a turn-less reader's figure pin inside the writer's account: early under R*, declared", async () => {
  const bounded = await a3(true);
  const unbounded = await a3(false);
  expect(unbounded.final).toBe("served");
  expect(bounded.final).toBe("53200");
});

/**
 * D: a queued job names a lent grant that carries a loan (WriteCredits names `held − floor`, the
 * loan included). The credit lowers `used` by the loan's bytes but never `loaned` (the non-lent
 * path does `state.loaned -= grant.loan`): the ordinary room is over-stated by the loan.
 */
it("D a lent grant's loan credited by a served job leaves loaned unchanged", async () => {
  Governor.stallAfterMs = 1_500;
  const g = new Governor(20 * M);
  const writer = g.openHolderChain("writer", "writer");
  const W = await g.admit({ label: "writer commits", minimumBytes: 4 * M, spillable: false });
  const loan = await W.borrow(g.reserveBytes); // 2.5, inside held
  const S = await g.admit({ label: "statement", minimumBytes: 4 * M, spillable: false });
  const F = await g.admit({ label: "finite", minimumBytes: 3 * M, spillable: false });
  const growth = g
    .admitGroup({
      ...group("flush growth", 7 * M),
      holdsCredit: writer,
      returns: () => [{ grant: W, bytes: W.held }],
    })
    .then(
      async (grants) => {
        await turn();
        loan.repay();
        W.close();
        grants.forEach((x) => x.close());
        return "served";
      },
      (e: unknown) => reasonName(e),
    );
  expect(await Promise.race([growth, turn()])).toBe("pending");
  const holdings = (): WaitingHoldings => ({
    grants: [S],
    lent: { grants: [W], retained: () => (g.isOpen(W) ? W.held : 0) },
  });
  const bound = g.servableNow(holdings()) / M;
  // What can ever be served beside S alone (the writer gone): ordinary 17.5 − 4 = 13.5.
  const step = outcome(g.admitGroup({ ...group("statement step", 15 * M), holdings }));
  const first = await Promise.race([step, turn()]);
  F.close();
  const final = await step;
  const grew = await growth;
  S.close();
  writer.close();
  expect(g.usedBytes).toBe(0);
  expect({ bound, first }).toEqual({ bound: 13.5, first: "53200" });
  expect({ final, grew }).toEqual({ final: "53200", grew: "served" });
});

/** C: cancellation paths around turn-less waiters and named growth: no stall, nothing left held. */
it("C1 cancel the turn-less step, then the growth, then inside returns(): usedBytes 0", async () => {
  Governor.stallAfterMs = 1_500;
  const g = new Governor(20 * M);
  const credits = await WriteCredits.open(g, { rows: 6 * M, metadata: 0, commits: 0, merge: 0 });
  expect(credits.rows.allocate(6 * M)).toBe(true);
  const S = await g.admit({ label: "read-only statement", minimumBytes: 5 * M, spillable: false });
  const F = await g.admit({ label: "finite", minimumBytes: 5 * M, spillable: false });
  const stopGrowth = new AbortController();
  const grew = credits.growTo(credits.metadata, 4 * M, stopGrowth.signal, false).then(
    () => "served",
    (e: unknown) => reasonMessage(e),
  );
  expect(await Promise.race([grew, turn()])).toBe("pending");
  const stopStep = new AbortController();
  const step = outcome(
    g.admitGroup({
      ...group("statement step", 1 * M),
      signal: stopStep.signal,
      holdings: () => ({ grants: [S] }),
    }),
  );
  const first = await Promise.race([step, turn()]);
  stopStep.abort(new Error("statement cancelled"));
  const stepResult = await step;
  // A second step whose own holdings callback cancels the growth mid-drain.
  let fired = false;
  const step2 = outcome(
    g.admitGroup({
      ...group("statement step 2", 1 * M),
      holdings: () => {
        if (!fired) {
          fired = true;
          stopGrowth.abort(new Error("flush cancelled"));
        }
        return { grants: [S] };
      },
    }),
  );
  const s2 = await Promise.race([step2, turn()]);
  const growthResult = await grew;
  F.close();
  const s2final = await step2;
  S.close();
  credits.rows.free(6 * M);
  credits.close();
  await turn();
  expect(g.usedBytes).toBe(0);
  expect(credits.queuedGrowth).toEqual({ ordinary: 0, progress: 0 });
  expect(first, "the step waits beside the growth").toBe("pending");
  expect(stepResult, "its cancel answers it").not.toBe("served");
  expect(growthResult, "the growth cancelled inside a drain").toBe("flush cancelled");
  expect([s2, s2final]).toEqual(["served", "served"]);
});

it("B3 a nameless step of the writer chain counts the chain's owner, so a reader waits and is served", async () => {
  // As B2, with the writer's holdings bound to its chain (as the engine binds them) and a finite
  // holder: the step names nothing, so the reader counts the chain's owner (4) as kept until the
  // step is served: 4 + 4 + 5 fits once F releases; the reader waits and is then served. Counted
  // as credit nobody named, it would be refused at once (it does not fit beside what is held now).
  Governor.stallAfterMs = 1_500;
  const g = new Governor(20 * M);
  const credits = await WriteCredits.open(g, { rows: 4 * M, metadata: 0, commits: 0, merge: 0 });
  expect(credits.rows.allocate(4 * M)).toBe(true);
  credits.bindOwner(() => ({
    grants: credits.grants(),
    retained: (pinned) =>
      Math.max(0, credits.grants().reduce((sum, grant) => sum + grant.held, 0) - pinned),
  }));
  const reader = await g.admit({
    label: "read-only statement",
    minimumBytes: 4 * M,
    spillable: false,
  });
  const F = await g.admit({ label: "finite", minimumBytes: 8 * M, spillable: false });
  const stop = new AbortController();
  const writerStatement: WaitingHoldings = {
    grants: [],
    lent: { grants: credits.grants(), retained: () => 4 * M },
  };
  const stepW = Promise.resolve(
    credits.prepareMetadata(5 * M, stop.signal, false, () => writerStatement),
  ).then(
    () => "served",
    (e: unknown) => reasonNoState(e),
  );
  expect(await Promise.race([stepW, turn()])).toBe("pending");
  const step = outcome(
    g.admitGroup({ ...group("reader step", 1 * M), holdings: () => ({ grants: [reader] }) }),
  );
  expect(await Promise.race([step, turn()]), "the reader waits").toBe("pending");
  F.close();
  expect(await step, "served once F releases").toBe("served");
  expect(await stepW).toBe("served");
  reader.close();
  credits.rows.free(4 * M);
  credits.close();
  await turn();
  expect(g.usedBytes).toBe(0);
});

it("servableNow has no side effects: a holder whose returns throw stays queued", async () => {
  const g = new Governor(20 * M);
  const writer = g.openHolderChain("writer", "writer");
  const blocker = await g.admit({ label: "blocker", minimumBytes: 16 * M, spillable: false });
  let throwing = false;
  const stop = new AbortController();
  const holder = g
    .admitGroup({
      ...group("holder", 4 * M),
      holdsCredit: writer,
      signal: stop.signal,
      returns: () => {
        if (throwing) throw new Error("returns failed");
        return [];
      },
    })
    .then(
      () => "served",
      (e: unknown) => reasonMessage(e),
    );
  expect(await Promise.race([holder, turn()])).toBe("pending");
  throwing = true;
  // Counted as a holder that named nothing; not refused by this call.
  expect(g.servableNow({ grants: [] })).toBeLessThanOrEqual(0);
  expect(await Promise.race([holder, turn()]), "still queued").toBe("pending");
  throwing = false;
  stop.abort(new Error("done"));
  expect(await holder).toBe("done");
  blocker.close();
  writer.close();
  expect(g.usedBytes).toBe(0);
});

it("N1 with the owner named: its kept figure counts until its growth is served (r3)", async () => {
  // r2 N1 through the owner path: the writer keeps 8 (its figure), queues 5; a statement without
  // the turn keeps 8 and asks 1. 8 + 8 + 5 > 20: the growth never fits beside the statement, so
  // the step is refused at once. Counted as nothing, the bound would let it wait (a stall).
  Governor.stallAfterMs = 1_000;
  const g = new Governor(20 * M);
  const writer = g.openHolderChain("writer", "writer");
  const W = await g.admit({ label: "writer rows", minimumBytes: 8 * M, spillable: false });
  const S = await g.admit({ label: "statement", minimumBytes: 8 * M, spillable: false });
  const stop = new AbortController();
  const growth = g
    .admitGroup({
      ...group("writer growth", 5 * M),
      holdsCredit: writer,
      signal: stop.signal,
      returns: () => [],
      owner: { grants: [W], retained: (pinned) => Math.max(0, W.held - pinned) },
    })
    .then(
      (grants) => {
        grants.forEach((x) => x.close());
        return "served";
      },
      (e: unknown) => reasonMessage(e),
    );
  expect(await Promise.race([growth, turn()])).toBe("pending");
  const step = outcome(
    g.admitGroup({ ...group("statement step", 1 * M), holdings: () => ({ grants: [S] }) }),
  );
  expect(await Promise.race([step, turn()]), "refused at once").toBe("53200");
  S.close();
  expect(await growth).toBe("served");
  W.close();
  writer.close();
  expect(g.usedBytes).toBe(0);
});

it("credits a grant two queued holders name once, and frees it whole at its last holder (no owner)", async () => {
  // Holder growth outside the engine names `returns` but no owner: the grant counts whole until
  // the last holder naming it is served, then it is free; two holders naming it credit it once.
  // Cap 20 (ordinary 17.5): A 6 named by each job (each returns 2 of it); statement 4. Two jobs
  // of 3: 6 + 4 + 3 fits, the first returns 2; 4 + 4 + 3 fits, and after the second (A's last
  // holder) A is free whole: the bound is 17.5 − 4 = 13.5 (never freed: 9.5).
  const g = new Governor(20 * M);
  const writer = g.openHolderChain("writer", "writer");
  const A = await g.admit({ label: "account", minimumBytes: 6 * M, spillable: false });
  const S = await g.admit({ label: "statement", minimumBytes: 4 * M, spillable: false });
  const F = await g.admit({ label: "finite", minimumBytes: 7 * M, spillable: false });
  const stop = new AbortController();
  const job = (label: string, ask: number) =>
    g
      .admitGroup({
        ...group(label, ask * M),
        holdsCredit: writer,
        signal: stop.signal,
        returns: () => [{ grant: A, bytes: 2 * M }],
      })
      .catch(() => undefined);
  const jobs = [job("job 1", 3), job("job 2", 3)];
  await turn();
  expect(g.servableNow({ grants: [S] }) / M, "free whole at its last holder").toBe(13.5);
  // A third, larger job naming it: after two credits of 2 (once: A keeps 4), 4 + 4 + 10 > 17.5:
  // it never fits beside the statement. Summed, A would keep 2 and it would fit.
  jobs.push(job("job 3", 10));
  await turn();
  expect(g.servableNow({ grants: [S] }), "credited once, never summed").toBeLessThanOrEqual(0);
  stop.abort(new Error("done"));
  await Promise.all(jobs);
  for (const grant of [F, S, A]) grant.close();
  writer.close();
  expect(g.usedBytes).toBe(0);
});

it("B4 a writer-chain cursor carrying its statement's holdings counts the writer once, so a reader waits and is served", async () => {
  // A range cursor of the writer chain carries its statement's holdings, the writer's figure lent
  // (#71 r4: as the engine's cursor does; a cursor naming nothing is credit nobody named whatever
  // its chain carries). Writer 4, reader 4, finite 8; the cursor asks 5: 4 + 4 + 5 fits once F
  // releases, so the reader's step waits and is served. Counted as credit nobody named, the cursor
  // would not fit beside what is held now: the reader refused at once.
  Governor.stallAfterMs = 1_500;
  const g = new Governor(20 * M);
  const credits = await WriteCredits.open(g, { rows: 4 * M, metadata: 0, commits: 0, merge: 0 });
  expect(credits.rows.allocate(4 * M)).toBe(true);
  credits.bindOwner(() => ({
    grants: credits.grants(),
    retained: (pinned) =>
      Math.max(0, credits.grants().reduce((sum, grant) => sum + grant.held, 0) - pinned),
  }));
  const reader = await g.admit({ label: "reader", minimumBytes: 4 * M, spillable: false });
  const F = await g.admit({ label: "finite", minimumBytes: 8 * M, spillable: false });
  const cursor = g
    .admit({
      label: "range cursor",
      minimumBytes: 5 * M,
      spillable: false,
      holdsCredit: credits.holderChain,
      holdings: () => ({
        grants: [],
        lent: {
          grants: credits.grants(),
          retained: (pinned) =>
            Math.max(0, credits.grants().reduce((sum, grant) => sum + grant.held, 0) - pinned),
        },
      }),
    })
    .then(
      (grant) => {
        grant.close();
        return "served";
      },
      (e: unknown) => reasonNoState(e),
    );
  expect(await Promise.race([cursor, turn()])).toBe("pending");
  const step = outcome(
    g.admitGroup({ ...group("reader step", 1 * M), holdings: () => ({ grants: [reader] }) }),
  );
  expect(await Promise.race([step, turn()]), "the reader waits").toBe("pending");
  F.close();
  expect(await cursor).toBe("served");
  expect(await step, "served once F releases").toBe("served");
  reader.close();
  credits.rows.free(4 * M);
  credits.close();
  await turn();
  expect(g.usedBytes).toBe(0);
});
