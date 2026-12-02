/**
 * #71 round-5 independent review scenarios (093cd21b), ported (X1, the pairwise sweep S, X5; X2 is
 * in write/range-cursor.test.ts, X4 in testing/holder-inventory.test.ts).
 *
 * Law: GOVERNOR-WAIT-POLICY point 5 (packages/core/src/next/memory/README.md): a request is refused
 * (53200) only when it could never be served beside what its statement keeps, and never left
 * waiting; "each byte counted once, by the one figure its owner gives". LentHoldings.retained
 * (governor.ts): `pinned` is "the statement's WaitingHoldings.pinned, which these grants hold too:
 * retired rows and run readers kept for its snapshots"; engine.ts writerHoldings: "What the
 * statement's snapshots pin (retired memtables, run readers, superseded state) is charged to these
 * grants too".
 */
import { afterEach, expect, it } from "vitest";
import {
  Governor,
  type Grant,
  type HolderChain,
  type LentHoldings,
  type WaitingHoldings,
} from "../memory/governor.js";

// The review wrote its observations to a file; the ported assertions stand alone.
const out = (...parts: unknown[]): void => {
  void parts;
};
const M = 1024 * 1024;
type Failure = Error & { sqlState?: string };
const reason = (e: unknown) => (e as Failure).sqlState ?? `${(e as Failure).name}(no sqlState)`;
const turn = () => new Promise<"pending">((resolve) => setImmediate(() => resolve("pending")));
const turns = async (n: number) => {
  for (let i = 0; i < n; i++) await turn();
};
const after = (ms: number) =>
  new Promise<"still waiting">((resolve) => setTimeout(() => resolve("still waiting"), ms));
afterEach(() => {
  Governor.stallAfterMs = null;
});

/**
 * X1: a queued writer-chain holder (a range cursor of T, the turn holder) reports its statement's
 * holdings: the writer lent and its view's pin. By the contract that pin lies inside the writer's
 * grants. A turn-less reader R beside it counts the writer by `retained(R's pin)` (which leaves
 * T's pin in) and then T's pin again (`keeps.pinned`): T's pin is counted twice.
 *
 * Cap 20 (ordinary 17.5). W 8 (of which T's pin 4), R own 2, F (finite, another read) 5. T's cursor
 * asks 6: waits for F (8+2+5+6 = 21), then fits (8+2+6 = 16). R asks 1: fits after the cursor
 * (17 ≤ 17.5), even before T ends. So R must be served; the walk says the cursor never fits
 * (8 + 4 + 2 + 6 = 20 > 17.5) and refuses R.
 */
async function x1(bounded: boolean, pinInside: boolean) {
  const g = new Governor(20 * M);
  const chain: HolderChain = g.openHolderChain("write engine", "writer");
  chain.transactionOpen = true;
  const W = await g.admit({ label: "writer rows", minimumBytes: 8 * M, spillable: false });
  // Not inside W: separate memory T's view keeps (only to show the governor answers the same).
  const outside = pinInside
    ? null
    : await g.admit({ label: "pinned elsewhere", minimumBytes: 4 * M, spillable: false });
  const writer: LentHoldings = {
    grants: [W],
    retained: (pinned) => Math.max(0, W.held - pinned),
  };
  chain.holdings = () => writer;
  const R0 = await g.admit({ label: "reader R", minimumBytes: 2 * M, spillable: false });
  const F = await g.admit({ label: "finite F", minimumBytes: 5 * M, spillable: false });
  const stopCursor = new AbortController();
  let cursorGrant: Grant | null = null;
  const cursor = g
    .admit({
      label: "write index range",
      minimumBytes: 6 * M,
      spillable: false,
      holdsCredit: chain,
      // As range-cursor.ts passes `SnapshotImpl.holdings` (StatementImpl.waitingHoldings): the
      // writer lent, its view's pin.
      holdings: (): WaitingHoldings => ({ grants: [], lent: writer, pinned: () => 4 * M }),
      signal: stopCursor.signal,
    })
    .then(
      (grant) => {
        cursorGrant = grant;
        return "served";
      },
      (e: unknown) => reason(e),
    );
  const cursorFirst = await Promise.race([cursor, turn()]);
  const holdings = (): WaitingHoldings => ({ grants: [R0] });
  const bound = g.servableNow(holdings()) / M;
  const stopStep = new AbortController();
  if (bounded) Governor.stallAfterMs = 1_000;
  let stepGrants: readonly Grant[] = [];
  const step = g
    .admitGroup({
      label: "reader step",
      grants: [{ label: "reader step", minimumBytes: 1 * M, spillable: false }],
      signal: stopStep.signal,
      ...(bounded ? { holdings } : {}),
    })
    .then(
      (grants) => {
        stepGrants = grants;
        return "served";
      },
      (e: unknown) => reason(e),
    );
  const first = await Promise.race([step, turn()]);
  F.close();
  await turns(3);
  const cursorThen = await Promise.race([cursor, turn()]);
  const final = await Promise.race([step, after(1_500)]);
  stopStep.abort(new Error("cleanup"));
  await step;
  for (const grant of stepGrants) grant.close();
  stopCursor.abort(new Error("cleanup"));
  await cursor;
  (cursorGrant as Grant | null)?.close();
  R0.close();
  W.close();
  outside?.close();
  chain.close();
  await turn();
  return { cursorFirst, bound, first, cursorThen, final, used: g.usedBytes };
}

it("X1 a queued cursor's statement pin is counted twice beside a turn-less reader", async () => {
  const result = {
    "pin inside W (the contract): bounded": await x1(true, true),
    "pin inside W: unbounded": await x1(false, true),
  };
  out("X1", JSON.stringify(result));
  // The law: with the pin inside W (as the contract and the engine say), waiting serves R.
  expect(result["pin inside W: unbounded"].final).toBe("served");
  expect(result["pin inside W (the contract): bounded"].final).toBe("served");
});

/**
 * S: a pairwise sweep of the engine's holder kinds, pure governor, each run twice: R bounded (its
 * holdings) and R unbounded (none; no stall guard). Holders keep their reports in both runs.
 *
 * Kinds (as the engine builds them):
 * - J "owner work": owner W (retained(p) = W.held − p), returns W above its floor 1; served, the
 *   work releases W to its floor.
 * - C "held grants and a lent owner" (a range cursor, migration, root step): holdings {grants:
 *   [Tq], lent W, pinned p} with p inside W; served, T ends: Tq closes and W drops to its floor.
 * - K "kept bytes" (a snapshot load): holdings {grants: [], pinned: kin.held}, kin a grant of its
 *   own; served, the load ends and kin closes.
 * - P "permanent only" (a startup step): holdings {grants: []} beside a registered permanent 1.
 * Writer-chain kinds (J, C) run with a transaction open; owner-chain kinds (K, P) with none, so
 * C never meets K or P (the chain invariant).
 *
 * Outcomes for R: false53200 (bounded 53200, unbounded served), stall (bounded still waiting or
 * GovernorStallError, unbounded still waiting), else ok. A holder still pending once R and F are
 * gone is "holder left waiting".
 */
type Kind = "J" | "C" | "K" | "P" | "N";
interface Case {
  readonly kinds: readonly Kind[];
  readonly w: number;
  readonly ask: number;
  readonly tq: number;
  readonly pin: number;
  readonly f: number;
  readonly r0: number;
  readonly r1: number;
}

async function sweepCase(c: Case, bounded: boolean) {
  const g = new Governor(20 * M);
  const writerChain = g.openHolderChain("write engine", "writer");
  const writing = c.kinds.includes("C");
  writerChain.transactionOpen = writing;
  // The writer exists only beside writer-chain work (a load or startup runs with the path closed).
  // Its floor (1) is its registered lifetime holding, inside W (as the engine's #lifetimeBytes).
  const hasWriter = c.kinds.includes("J") || c.kinds.includes("C");
  // N "nameless" (an external holder): keeps a grant of its own it reports to no one.
  const Nq = c.kinds.includes("N")
    ? await g.admit({ label: "Nq", minimumBytes: 3 * M, spillable: false })
    : null;
  const W = await g.admit({
    label: "writer rows",
    minimumBytes: (hasWriter ? c.w : 0) * M,
    spillable: false,
  });
  const lifetime = hasWriter ? g.registerPermanent(() => 1 * M, "writer lifetime") : null;
  const writer: LentHoldings = {
    grants: [W],
    retained: (pinned) => Math.max(0, W.held - 1 * M - pinned),
  };
  writerChain.holdings = () => writer;
  const unregister = c.kinds.includes("P") ? g.registerPermanent(() => 1 * M, "scratch") : null;
  const R0 =
    c.r0 > 0 ? await g.admit({ label: "R", minimumBytes: c.r0 * M, spillable: false }) : null;
  const Tq =
    c.tq > 0 ? await g.admit({ label: "Tq", minimumBytes: c.tq * M, spillable: false }) : null;
  const kin = c.kinds.includes("K")
    ? await g.admit({ label: "kept input", minimumBytes: 1 * M, spillable: false })
    : null;
  const F = c.f > 0 ? await g.admit({ label: "F", minimumBytes: c.f * M, spillable: false }) : null;
  const stops: AbortController[] = [];
  const holders: Array<Promise<string>> = [];
  const ownerChains: HolderChain[] = [];
  const shrink = () => {
    if (!g.isOpen(W)) return;
    const extra = W.held - 1 * M;
    if (extra > 0 && g.isOpen(W)) W.release(extra);
  };
  for (const kind of c.kinds) {
    const stop = new AbortController();
    stops.push(stop);
    const grants = [{ label: kind, minimumBytes: c.ask * M, spillable: false }];
    let request: Promise<readonly Grant[]>;
    let served: () => void = () => undefined;
    // A refused statement ends too (its error rolls it back); a refused load or startup ends.
    let refused: () => void = () => undefined;
    if (kind === "J") {
      request = g.admitGroup({
        label: "complete grow (owner work)",
        grants,
        holdsCredit: writerChain,
        owner: writer,
        returns: () => [{ grant: W, bytes: Math.max(0, W.held - 1 * M) }],
        signal: stop.signal,
      });
      served = shrink;
    } else if (kind === "N") {
      request = g.admitGroup({
        label: "external holder",
        grants,
        holdsCredit: writerChain,
        nameless: true,
        signal: stop.signal,
      });
      served = () => Nq?.close();
      refused = served;
    } else if (kind === "C") {
      request = g.admitGroup({
        label: "write index range",
        grants,
        holdsCredit: writerChain,
        holdings: () => ({
          grants: Tq === null ? [] : [Tq],
          lent: writer,
          pinned: () => c.pin * M,
        }),
        signal: stop.signal,
      });
      served = () => {
        Tq?.close();
        shrink();
      };
      refused = served;
    } else {
      const chain = g.openHolderChain(kind === "K" ? "snapshot load" : "startup", "owner");
      ownerChains.push(chain);
      request = g.admitGroup({
        label: kind === "K" ? "portable snapshot load" : "native owner startup",
        grants,
        holdsCredit: chain,
        holdings: () =>
          kind === "K" && kin !== null ? { grants: [], pinned: () => kin.held } : { grants: [] },
        signal: stop.signal,
      });
      served = () => {
        if (kind === "K") kin?.close();
      };
      refused = served;
    }
    holders.push(
      request.then(
        (grants) => {
          for (const grant of grants) grant.close();
          served();
          return "served";
        },
        (e: unknown) => {
          if (!stop.signal.aborted) refused();
          return reason(e);
        },
      ),
    );
  }
  await turns(2);
  const stopStep = new AbortController();
  let stepGrants: readonly Grant[] = [];
  const holdings = (): WaitingHoldings => ({ grants: R0 === null ? [] : [R0] });
  const step = g
    .admitGroup({
      label: "reader step",
      grants: [{ label: "reader step", minimumBytes: c.r1 * M, spillable: false }],
      signal: stopStep.signal,
      ...(bounded ? { holdings } : {}),
    })
    .then(
      (grants) => {
        stepGrants = grants;
        return "served";
      },
      (e: unknown) => reason(e),
    );
  await turns(2);
  F?.close();
  await turns(6);
  const final = await Promise.race([step, turn()]);
  // R goes (withdrawn or done): do the holders finish without it?
  stopStep.abort(new Error("cleanup"));
  await step;
  for (const grant of stepGrants) grant.close();
  R0?.close();
  await turns(6);
  const holderStates = await Promise.all(holders.map((h) => Promise.race([h, turn()])));
  for (const stop of stops) stop.abort(new Error("cleanup"));
  await Promise.all(holders);
  Tq?.close();
  kin?.close();
  Nq?.close();
  W.close();
  unregister?.();
  lifetime?.();
  for (const chain of ownerChains) chain.close();
  writerChain.close();
  await turn();
  return { final, holderStates, used: g.usedBytes };
}

it("S pairwise sweep of holder kinds beside a turn-less reader: bounded vs unbounded", async () => {
  const pairs: Kind[][] = [
    ["J"],
    ["C"],
    ["K"],
    ["P"],
    ["J", "C"],
    ["C", "J"],
    ["J", "J"],
    ["J", "K"],
    ["K", "J"],
    ["J", "P"],
    ["P", "J"],
    ["K", "P"],
    ["P", "K"],
    ["K", "K"],
    ["N"],
    ["J", "N"],
    ["N", "J"],
    ["C", "N"],
    ["N", "C"],
  ];
  const counts: Record<string, number> = {};
  const examples: Record<string, unknown[]> = {};
  let leaked = 0;
  const byKinds: Record<string, number> = {};
  const note = (key: string, c: Case, detail: unknown) => {
    counts[key] = (counts[key] ?? 0) + 1;
    if (key !== "ok")
      byKinds[`${key} ${c.kinds.join("")}`] = (byKinds[`${key} ${c.kinds.join("")}`] ?? 0) + 1;
    const at = key === "ok" ? key : `${key} ${c.kinds.join("")}`;
    const list = (examples[at] ??= []);
    if (list.length < 2) list.push({ ...c, detail });
  };
  let total = 0;
  for (const kinds of pairs)
    for (const w of [2, 6])
      for (const ask of [2, 5, 9])
        for (const tq of kinds.includes("C") ? [0, 3] : [0])
          for (const pin of kinds.includes("C") ? [0, 1] : [0])
            for (const f of [0, 4])
              for (const r0 of [0, 3])
                for (const r1 of [1, 4]) {
                  const c: Case = { kinds, w, ask, tq, pin, f, r0, r1 };
                  // The setup's own grants must be admitted at once (cap − reserve = 17.5).
                  const setup =
                    (kinds.includes("J") || kinds.includes("C") ? w : 0) +
                    r0 +
                    tq +
                    f +
                    (kinds.includes("K") ? 1 : 0) +
                    (kinds.includes("N") ? 3 : 0) +
                    (kinds.includes("J") || kinds.includes("C") || kinds.includes("P") ? 1 : 0);
                  if (setup > 17) continue;
                  total++;
                  const b = await sweepCase(c, true);
                  const u = await sweepCase(c, false);
                  if (b.used !== 0 || u.used !== 0) leaked++;
                  if (b.final === "53200" && u.final === "served")
                    note(kinds.includes("N") ? "documented53200 (nameless)" : "false53200", c, {
                      b,
                      u,
                    });
                  else if (b.final === "pending" && u.final === "pending")
                    note("stall", c, { b, u });
                  else if (b.final !== "served" && b.final !== "53200" && b.final !== "pending")
                    note(`other:${b.final}`, c, { b, u });
                  else if (b.final === "pending" && u.final === "served")
                    note("bounded pending, unbounded served", c, { b, u });
                  else note("ok", c, null);
                  for (const [at, state] of b.holderStates.entries())
                    if (state === "pending")
                      note(`holder left waiting (${kinds[at] ?? "?"})`, c, b);
                    else if (state !== "served" && state !== "53200")
                      note(`holder other:${state}`, c, b);
                }
  out("S", JSON.stringify({ total, leaked, counts, byKinds }));
  for (const [key, list] of Object.entries(examples))
    if (key !== "ok") out("S example", key, JSON.stringify(list.slice(0, 3)));
  expect(leaked).toBe(0);
  expect(counts.stall ?? 0).toBe(0);
  expect(counts.false53200 ?? 0).toBe(0);
}, 600_000);

/**
 * X5: README "in `servableNow` (which has no side effects) a holder whose callback throws counts
 * as one that named nothing". A holder whose own `holdings` (or its `pinned`) throws is not
 * counted as naming nothing there (`nameless` tests `request.holdings === null`): its statement's
 * grants count for nothing, so the bound is too large. The drain itself refuses that holder
 * (typed), so this is the side-effect-free API only.
 */
it("X5 servableNow beside a holder whose holdings or pinned throws", async () => {
  const results: Record<string, unknown> = {};
  for (const which of ["holdings", "pinned", "none"] as const) {
    const g = new Governor(20 * M);
    const chain = g.openHolderChain("write engine", "writer");
    chain.transactionOpen = true;
    const Tq = await g.admit({ label: "T's grants", minimumBytes: 6 * M, spillable: false });
    const R0 = await g.admit({ label: "R", minimumBytes: 4 * M, spillable: false });
    const stop = new AbortController();
    // Can never fit beside T's 6 and R's 4: 6 + 4 + 9 = 19 > 17.5.
    let failing = false;
    const held = (): WaitingHoldings => {
      if (failing && which === "holdings") throw new Error("holdings failed");
      return {
        grants: [Tq],
        pinned: () => {
          if (failing && which === "pinned") throw new Error("pinned failed");
          return 0;
        },
      };
    };
    const cursor = g
      .admitGroup({
        label: "write index range",
        grants: [{ label: "cursor", minimumBytes: 9 * M, spillable: false }],
        holdsCredit: chain,
        holdings: held,
        signal: stop.signal,
      })
      .then(
        () => "served",
        (e: unknown) => reason(e),
      );
    const cursorFirst = await Promise.race([cursor, turn()]);
    // Its callback starts throwing after it queued; servableNow runs no drain.
    failing = true;
    const bound = g.servableNow({ grants: [R0] }) / M;
    failing = false;
    stop.abort(new Error("cleanup"));
    const cursorEnd = await cursor;
    Tq.close();
    R0.close();
    chain.close();
    results[which] = { cursorFirst, cursorEnd, bound, used: g.usedBytes };
  }
  out("X5", JSON.stringify(results));
  // The cursor can never fit beside what T keeps. In R* (#77) it is a maintenance-tier member
  // whose knot with the reader the knot check breaks, so `servableNow` reports the order's state
  // beside it (not at most 0, as #71's FIFO walk does). A holder whose callback throws counts as
  // naming nothing (README): never a larger bound than the same holder's report gives.
  const none = (results.none as { bound: number }).bound;
  for (const which of ["holdings", "pinned"])
    expect((results[which] as { bound: number }).bound, which).toBeLessThanOrEqual(none);
});

/**
 * E3, the attribution beside two owners (#71 r6): a turn-less reader's pin (4) lies in A. Beside
 * two owners no figure can say which holds it, so neither leaves it out. Taken out of the wrong
 * one (B, whose job B0 queued first) the total stays right until A's last job is served and A's
 * figure goes: then the pin's bytes in A are lost. Cap 20 (17.5). A 6 (pin 4 inside), B 8, S 2,
 * F 1. Jobs: B0 (1, owner B), job A (1, owner A; its work leaves A only the pin), job B (4, owner
 * B). Once F goes, B0 and A are served; job B needs 4 beside A's 4, B 8 and S 2 = 18 > 17.5:
 * never. The reader behind it must be refused, never left waiting.
 */
async function e3b(bounded: boolean) {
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
  const job = (
    label: string,
    bytes: number,
    chain: HolderChain,
    owner: Grant,
    after?: () => void,
  ) =>
    g
      .admitGroup({
        label,
        grants: [{ label, minimumBytes: bytes, spillable: false }],
        holdsCredit: chain,
        owner: figure(owner),
        returns: () => [],
        signal: stop.signal,
      })
      .then(
        (grants) => {
          for (const grant of grants) grant.close();
          after?.();
          return "served";
        },
        (e: unknown) => reason(e),
      );
  const b0 = job("job B0", 1 * M, cb, B);
  const jobA = job("job A", 1 * M, ca, A, () => {
    A.release(A.held - 4 * M); // its work ends: A keeps only the reader's pin
  });
  const jobB = job("job B", 4 * M, cb, B);
  await turn();
  const holdings = (): WaitingHoldings => ({ grants: [S], pinned: () => 4 * M });
  const bound = g.servableNow(holdings()) / M;
  const stopStep = new AbortController();
  if (bounded) Governor.stallAfterMs = 1_000;
  const step = g
    .admitGroup({
      label: "reader step",
      grants: [{ label: "reader step", minimumBytes: 1 * M, spillable: false }],
      signal: stopStep.signal,
      ...(bounded ? { holdings } : {}),
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served";
      },
      (e: unknown) => reason(e),
    );
  await turn();
  F.close();
  const final = await Promise.race([step, after(2_000)]);
  stopStep.abort(new Error("reader ended"));
  await step;
  stop.abort(new Error("cleanup"));
  await Promise.all([b0, jobA, jobB]);
  for (const grant of [S, A, B]) grant.close();
  ca.close();
  cb.close();
  await turn();
  return { bound, final, used: g.usedBytes };
}

it("E3b a pin beside two owners leaves neither figure, whichever queued first", async () => {
  const bounded = await e3b(true);
  const unbounded = await e3b(false);
  out("E3b", JSON.stringify({ bounded, unbounded }));
  expect(unbounded.final, "never served unbounded").toBe("still waiting");
  expect(bounded.used).toBe(0);
  expect(bounded.final, "so the law requires 53200").toBe("53200");
  // It can never be served: its bound says so from the start (no owner's figure leaves the pin).
  expect(bounded.bound, "the bound").toBeLessThanOrEqual(0);
});

/**
 * K2 (#77, R*): a holder's kept bytes (a snapshot load's retained input) lie in no owner's
 * accounts, so no figure leaves them out; only a waiting statement's pin lies in the one owner.
 * Cap 20 (17.5). The writer W 8, the load's retained input K 4, the reader's S 2, finite F 2.
 * Queued: the writer's own job J (6, owner W) and the load L (6, keeps K). Each needs 6 beside W 8,
 * K 4 and S 2 = 20 > 17.5. The load and the reader are a knot: the knot check refuses the load (its
 * member), which releases its input, and J and the reader are served. Taking K out of W's figure,
 * the order would serve J (4 + 4 + 2 + 6 = 16), free W, serve L, refuse nothing, and leave the
 * reader waiting (J never fits while K is held).
 */
async function k2(bounded: boolean) {
  Governor.stallAfterMs = null;
  const g = new Governor(20 * M);
  const writer = g.openHolderChain("write engine", "writer");
  const load = g.openHolderChain("portable snapshot load", "owner");
  const W = await g.admit({ label: "writer", minimumBytes: 8 * M, spillable: false });
  const K = await g.admit({ label: "load input", minimumBytes: 4 * M, spillable: false });
  const S = await g.admit({ label: "reader", minimumBytes: 2 * M, spillable: false });
  const F = await g.admit({ label: "finite", minimumBytes: 2 * M, spillable: false });
  const stop = new AbortController();
  const settle = (request: Promise<readonly Grant[]>) =>
    request.then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served";
      },
      (e: unknown) => reason(e),
    );
  const job = settle(
    g.admitGroup({
      label: "writer growth",
      grants: [{ label: "writer growth", minimumBytes: 6 * M, spillable: false }],
      holdsCredit: writer,
      owner: { grants: [W], retained: (pinned) => Math.max(0, W.held - pinned) },
      returns: () => [],
      signal: stop.signal,
    }),
  );
  // A load releases its retained input once it is served or refused (its attempt unwinds).
  const loaded = settle(
    g.admitGroup({
      label: "portable snapshot load",
      grants: [{ label: "snapshot complete step", minimumBytes: 6 * M, spillable: false }],
      holdsCredit: load,
      holdings: () => ({ grants: [], pinned: () => K.held }),
      signal: stop.signal,
    }),
  ).finally(() => {
    K.close();
  });
  await turn();
  const holdings = (): WaitingHoldings => ({ grants: [S] });
  const bound = g.servableNow(holdings()) / M;
  const stopStep = new AbortController();
  if (bounded) Governor.stallAfterMs = 1_000;
  const step = settle(
    g.admitGroup({
      label: "reader step",
      grants: [{ label: "reader step", minimumBytes: 1 * M, spillable: false }],
      signal: stopStep.signal,
      ...(bounded ? { holdings } : {}),
    }),
  );
  await turn();
  F.close();
  const final = await Promise.race([step, after(2_000)]);
  const loadOutcome = await Promise.race([loaded, after(100)]);
  stopStep.abort(new Error("reader ended"));
  await step;
  stop.abort(new Error("cleanup"));
  await Promise.all([job, loaded]);
  for (const grant of [S, W]) grant.close();
  writer.close();
  load.close();
  await turn();
  return { bound, final, load: loadOutcome, used: g.usedBytes };
}

it("K2 a load's kept bytes lie in no owner, beside the writer's own work", async () => {
  // The load is bounded in either run (it carries holdings), so only the bounded reader is told.
  const bounded = await k2(true);
  out("K2", JSON.stringify({ bounded }));
  expect(bounded.used).toBe(0);
  // R*: the load, a knot member, is refused; then the reader is served, never left waiting.
  expect(bounded.load).toBe("53200");
  expect(bounded.final).toBe("served");
});
