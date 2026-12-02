/**
 * Generated serving orders against an exact oracle (#71 r6 review, the reviewer's brute force
 * `orders.test.ts` as a seeded property): two queued holders and two waiting statements over a
 * writer account of eight 1 MiB regions, each pin a set of regions.
 *
 * Law (GOVERNOR-WAIT-POLICY points 5–6, memory/README.md "Holder inventory", "Admission order
 * (R*)"): a statement is refused 53200 only when no safety order could serve it once everything
 * finite is released. So no statement is refused, or left waiting, when the FIFO serving order
 * finishes: here, every request is served. (#71's FIFO governor also checks each bound against
 * the exact FIFO bound, `exactBound`; R*'s safety order is not FIFO.)
 *
 * The oracle is physical and independent of the governor: what each live request holds, region
 * by region, in the FIFO order (holders first: H, then J; then R, then S). Each must fit beside
 * what the live ones hold (cap − reserve). The writer account W stays whole while H holds the
 * writer's turn, or while J (its own queued work) waits; once both are gone it keeps only the
 * regions a live pin keeps. With two owners, J is another owner's work (account B), and W is
 * freed once H is served.
 *
 * - H: a statement holding the writer's turn (lent W), its cursor's growth queued as holder
 *   growth, its snapshot pinning `hPins`.
 * - J: owner work (W's, or B's with two owners), returning nothing.
 * - R: a statement keeping `rHeld` and a snapshot pinning `rPins`; S: one keeping `sHeld`.
 *
 * With `listed`, the writer lists R's own account among its grants (`LentHoldings.grants`) while
 * its figure lies in W (#71 r10 review P1 3): R keeps that account whole, and the writer places
 * its figure in W (`retainedIn`, the placement contract), so it counts beside it, exactly.
 *
 * Once every finite holder has finished, no request is left waiting: R* refuses a knot's member
 * (memory/README.md "Knots"), and a bound above what can come back is no bound (#71 r10 review
 * P1 3).
 *
 * Pins are reported by identity (`WaitingHoldings.pins` in W's `PinSpace`), or as figures
 * (`pinned`), which are exact only when the pins are disjoint and one owner is counted (beside
 * two owners a figure cannot say which holds it): the law is checked where the reports can carry
 * it; elsewhere every request still settles and everything drains to zero.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, SERVING_ORDER_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import {
  Governor,
  type Grant,
  type LentHoldings,
  type PinSet,
  type PinSpace,
  type WaitingHoldings,
} from "./governor.js";

const M = 1 << 20;
const HALF = M / 2;
/** Ordinary room at a 20 MiB cap: cap − reserve (2.5 MiB). */
const ORDINARY = 17.5 * M;
const REGIONS = 8;

interface Case {
  readonly two: boolean;
  /** The writer lists R's own account among its grants (its figure still lies in W). */
  readonly listed: boolean;
  readonly identity: boolean;
  readonly hPins: readonly number[];
  readonly rPins: readonly number[];
  /** Each request's ask, in half MiB. */
  readonly h: number;
  readonly j: number;
  readonly r: number;
  readonly s: number;
  /** What R and S keep while they wait, in half MiB. */
  readonly rHeld: number;
  readonly sHeld: number;
}

const names = ["H", "J", "R", "S"] as const;
type Name = (typeof names)[number];

const ask = (c: Case, n: Name) => HALF * { H: c.h, J: c.j, R: c.r, S: c.s }[n];

/** What the live requests hold, region by region (the oracle). */
function physical(c: Case, live: readonly Name[]): number {
  const regions = new Set<number>();
  if (live.includes("H")) for (const r of c.hPins) regions.add(r);
  if (live.includes("R")) for (const r of c.rPins) regions.add(r);
  const whole = live.includes("H") || (!c.two && live.includes("J"));
  const w = (whole ? REGIONS : regions.size) * M;
  const b = c.two && live.includes("J") ? 2 * M : 0;
  return (
    w + b + (live.includes("R") ? c.rHeld * HALF : 0) + (live.includes("S") ? c.sHeld * HALF : 0)
  );
}

/**
 * The exact bound of a waiting statement (`servableNow`, GOVERNOR-WAIT-POLICY point 5): from the
 * state it could reach (the finite holder and the other waiting statement released), the holders
 * served FIFO, each fitting beside what the live requests hold; then what is left beside the
 * statement alone. At most 0 when a holder cannot fit.
 */
function exactBound(c: Case, waiter: "R" | "S"): number {
  // H is a statement holder bounded by what it keeps (the writer's account and its pin) and by
  // what J, queued behind it and served only after it, keeps: above that it is refused as it
  // queues (or as J queues), and gone.
  const refused = ask(c, "H") > ORDINARY - physical(c, ["H", "J"]);
  let live: Name[] = refused ? ["J", waiter] : ["H", "J", waiter];
  for (const n of refused ? (["J"] as const) : (["H", "J"] as const)) {
    if (physical(c, live) + ask(c, n) > ORDINARY) return 0;
    live = live.filter((k) => k !== n);
  }
  return ORDINARY - physical(c, live);
}

/** Whether the FIFO order (H, J, R, S) serves every request. */
function fifoFinishes(c: Case): boolean {
  let live: Name[] = [...names];
  for (const n of names) {
    if (physical(c, live) + ask(c, n) > ORDINARY) return false;
    live = live.filter((k) => k !== n);
  }
  return true;
}

/** Every order of `xs`. */
function permutations<T>(xs: readonly T[]): T[][] {
  if (xs.length <= 1) return [[...xs]];
  return xs.flatMap((x, i) =>
    permutations([...xs.slice(0, i), ...xs.slice(i + 1)]).map((rest) => [x, ...rest]),
  );
}

/**
 * Whether some order R* may serve in finishes (#77 r3 review: the governor must serve wherever its
 * own order would, not only where FIFO does): the maintenance tier first (H's growth and J), then
 * the session tier (a statement that keeps credit: R, and S when it keeps any), then the
 * admissions, in any order within a tier; each request fitting beside what the live ones hold.
 */
function tierOrderFinishes(c: Case): boolean {
  const session: Name[] = c.sHeld > 0 ? ["R", "S"] : ["R"];
  const admissions: Name[] = c.sHeld > 0 ? [] : ["S"];
  for (const first of permutations<Name>(["H", "J"]))
    for (const second of permutations(session))
      for (const third of permutations(admissions)) {
        let live: Name[] = [...names];
        let ok = true;
        for (const n of [...first, ...second, ...third]) {
          if (physical(c, live) + ask(c, n) > ORDINARY) {
            ok = false;
            break;
          }
          live = live.filter((k) => k !== n);
        }
        if (ok) return true;
      }
  return false;
}

/** W's regions as a pin space: a set's union counts each region once. */
class Regions implements PinSpace {
  union(sets: readonly PinSet[]): number {
    const all = new Set<number>();
    for (const set of sets) for (const r of (set as RegionSet).regions) all.add(r);
    return all.size * M;
  }
}
interface RegionSet extends PinSet {
  readonly regions: readonly number[];
}

const turns = async () => {
  for (let i = 0; i < 6; i++) await new Promise<void>((resolve) => setImmediate(resolve));
};

async function replay(c: Case, bounded: boolean) {
  const g = new Governor(20 * M);
  const take = (label: string, bytes: number) =>
    g.admit({ label, minimumBytes: bytes, spillable: false });
  const W = await take("W", REGIONS * M);
  const B = c.two ? await take("B", 2 * M) : null;
  const RH = c.rHeld > 0 ? await take("R holds", c.rHeld * HALF) : null;
  const SH = c.sHeld > 0 ? await take("S holds", c.sHeld * HALF) : null;
  const F = await take("finite", ORDINARY - g.usedBytes);
  const space = new Regions();
  const w: LentHoldings = {
    grants: c.listed && RH !== null ? [W, RH] : [W],
    pins: space,
    retained: (p) => Math.max(0, W.held - p),
    // Its figure lies in W, placed by account (the contract once it lists R's account).
    retainedIn: (grant, p) => (grant === W ? Math.max(0, W.held - p) : 0),
  };
  const b: LentHoldings | null =
    B === null ? null : { grants: [B], retained: (p) => Math.max(0, B.held - p) };
  const pins = (regions: readonly number[]): Pick<WaitingHoldings, "pins" | "pinned"> =>
    regions.length === 0
      ? {}
      : c.identity
        ? // The figure too, which a governor that reads no identity counts (the same bytes).
          { pins: () => ({ space, regions }) as RegionSet, pinned: () => regions.length * M }
        : { pinned: () => regions.length * M };
  const chain = g.openHolderChain("writer", "writer");
  const other = c.two ? g.openHolderChain("other owner", "owner") : chain;
  const stop = new AbortController();
  const live = new Set<Name>(names);
  const outcomes = new Map<Name, string>();
  const finish = (n: Name) => {
    live.delete(n);
    if (n === "R") RH?.close();
    if (n === "S") SH?.close();
    // The writer keeps only what live pins keep once its turn and its own work are gone.
    if (!live.has("H") && (c.two || !live.has("J"))) {
      const keep = new Set([...(live.has("R") ? c.rPins : []), ...(live.has("H") ? c.hPins : [])])
        .size;
      if (W.held > keep * M) W.release(W.held - keep * M);
    }
    if (c.two && !live.has("J")) B?.close();
  };
  const own = (grant: Grant | null, regions: readonly number[]) => (): WaitingHoldings => ({
    grants: grant === null ? [] : [grant],
    ...pins(regions),
  });
  const jobs: Array<Promise<void>> = [];
  // Each statement's bound as it queues, behind the holders and the finite holder.
  const bounds = { R: 0, S: 0 };
  for (const n of names) {
    if (n === "R") bounds.R = g.servableNow(own(RH, c.rPins)());
    if (n === "S") bounds.S = g.servableNow(own(SH, [])());
    const options =
      n === "H"
        ? {
            holdsCredit: chain,
            holdings: (): WaitingHoldings => ({ grants: [], lent: w, ...pins(c.hPins) }),
          }
        : n === "J"
          ? { holdsCredit: other, owner: b ?? w, returns: () => [] }
          : bounded
            ? { holdings: n === "R" ? own(RH, c.rPins) : own(SH, []) }
            : {};
    jobs.push(
      g
        .admitGroup({
          label: n,
          grants: [{ label: n, minimumBytes: ask(c, n), spillable: false }],
          signal: stop.signal,
          ...options,
        })
        .then(
          (grants) => {
            outcomes.set(n, "served");
            for (const grant of grants) grant.close();
            finish(n);
          },
          (error: unknown) => {
            outcomes.set(n, String((error as { sqlState?: string }).sqlState ?? error));
            finish(n);
          },
        ),
    );
  }
  await turns();
  F.close();
  // Until each request is served or refused (a refusal frees what its statement held, so another
  // may go): one still waiting after that waits for room that cannot come back.
  for (let i = 0; i < 200 && outcomes.size < names.length; i++)
    await new Promise<void>((resolve) => setImmediate(resolve));
  await turns();
  const settled = names.map((n) => outcomes.get(n) ?? "pending");
  stop.abort(new Error("cleanup"));
  await Promise.all(jobs);
  W.close();
  B?.close();
  RH?.close();
  SH?.close();
  chain.close();
  if (other !== chain) other.close();
  return { settled, bounds, used: g.usedBytes };
}

const region = fc.integer({ min: 0, max: REGIONS - 1 });
const pinsOf = fc.uniqueArray(region, { maxLength: 6 }).map((r) => [...r].sort((a, b) => a - b));
const cases: fc.Arbitrary<Case> = fc.record({
  two: fc.boolean(),
  listed: fc.boolean(),
  identity: fc.boolean(),
  hPins: pinsOf,
  rPins: pinsOf,
  h: fc.integer({ min: 1, max: 20 }),
  j: fc.integer({ min: 1, max: 16 }),
  r: fc.integer({ min: 1, max: 22 }),
  s: fc.integer({ min: 1, max: 14 }),
  rHeld: fc.integer({ min: 0, max: 6 }),
  sHeld: fc.integer({ min: 0, max: 3 }),
});

/** Figures carry the law only where they are exact: disjoint pins, one owner. */
const exact = (c: Case) => c.identity || (!c.two && !c.hPins.some((r) => c.rPins.includes(r)));
/**
 * Where R*'s refusals carry the FIFO law: as `exact`, and R's pin (it lends no owner) by identity
 * or none. A figure pin that lies in no owner the order can name counts on its own in R* (#77 r3:
 * placed in the one owner counted, it hid that owner's account and left a knot unrefused), so
 * there R may be refused early, never left waiting (memory/README.md "Knots").
 */
const rStarExact = (c: Case) => exact(c) && (c.identity || c.rPins.length === 0);

/** The reviewer's grid (orders.test.ts): 576 cases a report kind, each pin of 2 or 4 regions. */
it("refuses none of the reviewer's grid when the FIFO order finishes", async () => {
  let finishes = 0;
  const refused: string[] = [];
  for (const identity of [true, false])
    for (const two of [false, true])
      for (const overlap of [false, true])
        for (const pin of [2, 4])
          for (const h of [3, 5, 7, 9])
            for (const j of [3, 5, 7])
              for (const r of [1, 6, 10])
                for (const s of [1, 6]) {
                  const hPins = [...Array(pin).keys()];
                  const rPins = overlap ? hPins : hPins.map((k) => REGIONS - pin + k);
                  const c: Case = {
                    two,
                    listed: false,
                    identity,
                    hPins,
                    rPins,
                    h: 2 * h,
                    j: 2 * j,
                    r: 2 * r,
                    s: 2 * s,
                    rHeld: 4,
                    sHeld: 2,
                  };
                  const bounded = await replay(c, true);
                  expect(bounded.used).toBe(0);
                  expect(bounded.settled, JSON.stringify(c)).not.toContain("pending");
                  if (!fifoFinishes(c)) continue;
                  if (identity) finishes += 1;
                  if (rStarExact(c) && bounded.settled.some((outcome) => outcome !== "served"))
                    refused.push(JSON.stringify({ c, settled: bounded.settled }));
                }
  // 168 of the 576 finish in FIFO order (the reviewer's count).
  expect(finishes).toBe(168);
  expect(refused).toEqual([]);
}, 180_000);

for (const seed of seedsFor("next-serving-orders", [0x71b1, 0x71b2]))
  it(`refuses no statement when the FIFO serving order finishes (${String(seed)})`, async () => {
    const reach = createReach("serving orders", SERVING_ORDER_REACH);
    await fc.assert(
      fc.asyncProperty(cases, async (c) => {
        reach.beginHistory();
        const context = JSON.stringify(c);
        const fifo = fifoFinishes(c);
        const bounded = await replay(c, true);
        expect(bounded.used, `${context}: drains to zero`).toBe(0);
        // R* (memory/README.md "Admission order (R*)") serves in its safety order, work-
        // conserving, not FIFO: a statement's bound is judged beside the waiting statements its
        // tier serves first, and may serve it ahead of a holder that cannot fit, so the FIFO
        // bound (`exactBound`, #71's law) is not its bound either way. Its law here is the one
        // below: no request is refused or left waiting when the FIFO order finishes.
        void exactBound;
        // R*'s liveness (memory/README.md "Knots"): once the finite holder goes, every request
        // is served or refused 53200, never left waiting, whether or not any order finishes.
        expect(bounded.settled, `${context}: none left waiting`).not.toContain("pending");
        if (c.listed && c.rHeld > 0) {
          reach.reach("the writer lists a waiting statement's own account");
          if (bounded.settled[2] === "53200")
            reach.reach("a statement whose own account the writer lists, refused");
        }
        if (fifo) {
          // The oracle agrees with the governor's own unbounded replay.
          const unbounded = await replay(c, false);
          expect(unbounded.settled, `${context}: unbounded FIFO`).toEqual(
            names.map(() => "served"),
          );
          reach.reach("the FIFO order finishes");
          if (rStarExact(c)) {
            expect(bounded.settled, `${context}: no false refusal`).toEqual(
              names.map(() => "served"),
            );
            if (c.two) reach.reach("the FIFO order finishes beside two owners");
            if (c.hPins.some((r) => c.rPins.includes(r)))
              reach.reach("the FIFO order finishes with one region in both pins");
            if (c.hPins.length > 0 && !c.two)
              reach.reach("a holder's pin retired at its service, the owner's work queued");
            if (c.hPins.length > 0 && c.two)
              reach.reach("a holder's sole pin retired at its service, its owner freed");
            if (!c.identity) reach.reach("pins reported as figures, exactly");
          }
        } else {
          reach.reach("the FIFO order does not finish");
          if (bounded.settled.includes("53200")) reach.reach("a statement refused");
        }
        // Wherever an order R* may serve in finishes (exhaustive over the tiers' orders), every
        // request is served, though FIFO's would not finish.
        if (tierOrderFinishes(c) && rStarExact(c)) {
          expect(bounded.settled, `${context}: served where R*'s order finishes`).toEqual(
            names.map(() => "served"),
          );
          if (!fifo) reach.reach("an R* order finishes where FIFO's does not");
        }
      }),
      { seed, numRuns: 400 },
    );
    reach.assertReached();
  }, 180_000);
