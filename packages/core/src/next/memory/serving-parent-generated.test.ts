/**
 * The serving-order property (memory/serving-orders-generated.test.ts: its model, oracle and
 * `leftWaiting`, copied unchanged) with a finite holder F2 whose bytes return to R's own grant when
 * it ends: carved from it, or adopted by it (`Governor.carve`, `adopt`), or independent; closing
 * before or after the other finite holder (#71 r11 review P2, the reviewer's extension, kept in the
 * suite at the lead's ruling).
 *
 * Law (GOVERNOR-WAIT-POLICY point 5; `NativeGrantGroupOptions.holdings`: "a group above its bound
 * is refused with 53200 wherever it sits in its queue, never left waiting"): once every finite
 * holder has finished, a request is left waiting only in a knot. The oracle counts what R keeps
 * then: rHeld plus what F2 returned to it. Before the fix, bytes returned to a waiter's own grant
 * ran no drain: 9 of 5,000 histories left a request waiting outside a knot.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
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

/**
 * Why requests are left waiting once every finite holder has finished, or null when that is a
 * knot (R*, #77): the first one waiting (holders first, FIFO) waits for room that comes back only
 * when another one waiting ends: it fits once they end (`exactBound`, or a holder's own bound),
 * and does not fit beside what they keep. With figures that are not exact, a statement's bound is
 * not checked.
 */
function leftWaiting(c: Case, settled: readonly string[]): string | null {
  const waiting = names.filter((_, i) => settled[i] === "pending");
  const first = waiting[0];
  if (first === undefined) return null;
  const alone =
    first === "H"
      ? ORDINARY - physical(c, ["H", "J"])
      : first === "J"
        ? ORDINARY - physical(c, ["J"])
        : exact(c)
          ? exactBound(c, first)
          : Infinity;
  if (ask(c, first) > alone) return `${first} waits for room that cannot come back`;
  if (physical(c, waiting) + ask(c, first) <= ORDINARY) return `${first} waits though it fits`;
  return null;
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

// Law: GOVERNOR-WAIT-POLICY point 5 (memory/governor.ts NativeGrantGroupOptions.holdings): "a group
// above its bound is refused with 53200 wherever it sits in its queue, never left waiting"; the
// committed property's rule that once every finite holder has finished nothing waits but in a knot.
// New dimension: a finite holder F2 whose bytes return to R's own grant when it ends (carved from
// it, or adopted by it: `Governor.carve`/`adopt`), closing before or after the other finite holder.
// The oracle counts what R keeps once every finite holder has finished: rHeld plus what F2 returned.
interface Parent {
  readonly mode: "independent" | "carve" | "adopt";
  readonly ret: number;
  readonly last: boolean;
}
async function replayParent(c: Case, p: Parent) {
  const mode = c.rHeld > 0 ? p.mode : "independent";
  const g = new Governor(20 * M);
  const take = (label: string, bytes: number) =>
    g.admit({ label, minimumBytes: bytes, spillable: false });
  const W = await take("W", REGIONS * M);
  const B = c.two ? await take("B", 2 * M) : null;
  const RH =
    c.rHeld > 0 ? await take("R holds", (c.rHeld + (mode === "carve" ? p.ret : 0)) * HALF) : null;
  const SH = c.sHeld > 0 ? await take("S holds", c.sHeld * HALF) : null;
  let F2: Grant;
  if (mode !== "independent" && RH === null) throw new Error("R keeps nothing to return to");
  if (mode === "carve" && RH !== null) {
    const carved = g.carve(RH, "finite, returns to R's grant", false, p.ret * HALF);
    if (carved === null) throw new Error("no carve");
    F2 = carved;
  } else {
    F2 = await take("finite, independent or adopted", p.ret * HALF);
    if (mode === "adopt" && RH !== null) expect(g.adopt(RH, F2)).toBe(true);
  }
  const F = await take("finite", ORDINARY - g.usedBytes);
  const space = new Regions();
  const w: LentHoldings = {
    grants: c.listed && RH !== null ? [W, RH] : [W],
    pins: space,
    retained: (q) => Math.max(0, W.held - q),
    // Its figure lies in W, placed by account (the contract once it lists R's account).
    retainedIn: (grant, q) => (grant === W ? Math.max(0, W.held - q) : 0),
  };
  const b: LentHoldings | null =
    B === null ? null : { grants: [B], retained: (q) => Math.max(0, B.held - q) };
  const pins = (regions: readonly number[]): Pick<WaitingHoldings, "pins" | "pinned"> =>
    regions.length === 0
      ? {}
      : c.identity
        ? { pins: () => ({ space, regions }) as RegionSet, pinned: () => regions.length * M }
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
  for (const n of names) {
    const options =
      n === "H"
        ? {
            holdsCredit: chain,
            holdings: (): WaitingHoldings => ({ grants: [], lent: w, ...pins(c.hPins) }),
          }
        : n === "J"
          ? { holdsCredit: other, owner: b ?? w, returns: () => [] }
          : { holdings: n === "R" ? own(RH, c.rPins) : own(SH, []) };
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
  if (p.last) {
    F.close();
    await turns();
    F2.close();
  } else {
    F2.close();
    await turns();
    F.close();
  }
  for (let i = 0; i < 200 && outcomes.size < names.length; i++)
    await new Promise<void>((resolve) => setImmediate(resolve));
  await turns();
  const settled = names.map((n) => outcomes.get(n) ?? "pending");
  stop.abort(new Error("cleanup"));
  await Promise.all(jobs);
  F2.close();
  W.close();
  B?.close();
  RH?.close();
  SH?.close();
  chain.close();
  if (other !== chain) other.close();
  return { settled, used: g.usedBytes, mode };
}
const parents: fc.Arbitrary<Parent> = fc.record({
  mode: fc.constantFrom("independent", "carve", "adopt"),
  ret: fc.integer({ min: 1, max: 4 }),
  last: fc.boolean(),
});
it("leaves nothing waiting but a knot once every finite holder has finished, bytes returned to a waiter's grant included", async () => {
  const t = { histories: 0, pendingHistories: 0, pending: 0, knotHistories: 0, nonKnot: 0 };
  const byMode: Record<string, { histories: number; nonKnot: number; knot: number }> = {};
  let first: unknown;
  for (const seed of seedsFor("next-serving-parent", [0x71e1, 0x71e2]))
    for (const [c, p] of fc.sample(fc.tuple(cases, parents), { seed, numRuns: 400 })) {
      const result = await replayParent(c, p);
      expect(result.used).toBe(0);
      const returned = result.mode === "independent" ? 0 : p.ret;
      const after: Case = { ...c, rHeld: c.rHeld + returned };
      const key = `${result.mode}/${p.last ? "after F" : "before F"}`;
      const m = (byMode[key] ??= { histories: 0, nonKnot: 0, knot: 0 });
      m.histories++;
      t.histories++;
      const pending = result.settled.filter((x) => x === "pending").length;
      if (pending === 0) continue;
      t.pendingHistories++;
      t.pending += pending;
      const why = leftWaiting(after, result.settled);
      if (why === null) {
        t.knotHistories++;
        m.knot++;
      } else {
        t.nonKnot++;
        m.nonKnot++;
        first ??= { c, p, settled: result.settled, why };
      }
    }
  expect(first, JSON.stringify({ totals: t, byMode })).toBeUndefined();
  expect(t.nonKnot).toBe(0);
  // Every mode and order reached.
  expect(Object.keys(byMode).sort()).toEqual([
    "adopt/after F",
    "adopt/before F",
    "carve/after F",
    "carve/before F",
    "independent/after F",
    "independent/before F",
  ]);
}, 600_000);
