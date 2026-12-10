/**
 * Generated histories of up to four waiting statements and queued maintenance for the knot check
 * (`Governor.#breakKnots`), #77 reviews P1 (round 1) and P2 (round 2). knot-bystander.test.ts and
 * knot-chain.test.ts hold the pinned histories.
 *
 * Each history: 0–2 finite holders; maybe a queued maintenance job (holder growth that holds
 * nothing, asking 1–20); three or four statements, each keeping 0–10 units (a grant; none one
 * time in three) and a pin of 0–6, asking 1–30, queued in order; then one statement's pin
 * changes (a drop it is older than, or a hold released) and the queue is woken; then one statement
 * may be cancelled; then the finite holders release one at a time, and every statement that was
 * refused or cancelled ends (its grant closes). A served statement ends at once.
 *
 * Laws (memory/README.md "Admission order (R*)", "Knots"; GOVERNOR-WAIT-POLICY point 5), each
 * checked at every point against the waiting statements as they were before it:
 * - Spared: no refused statement could have been spared. With the point's other refusals applied,
 *   it would still never be served.
 * - Youngest first: when a statement is refused, no younger waiting statement's going alone would
 *   have untied everything (it would belong to every knot, and be the one refused).
 * - Complete: after the point's refusals, no knot is left.
 * - Every statement not refused or cancelled is served once the finite holders and the ended
 *   statements release.
 *
 * The shadow model is written from the policy, not from the governor's rule: a reachable state
 * (every finite holder released) serves queued maintenance first, whenever it fits beside what
 * the waiting statements keep (it holds nothing and returns its growth when done), then any
 * statement that fits beside what the waiting statements keep (the cap; every request here is a
 * private-progress group, so the reserve does not apply), a statement that keeps nothing only
 * once no statement that keeps credit waits.
 */
import fc from "fast-check";
import { afterEach, expect, it } from "vitest";
import { createReach, KNOT_REACH, KNOT_RESPILL_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, RESPILL_LIMIT, type Grant, type PinSet, type PinSpace } from "./governor.js";

/** A pin by identity over shared regions (`identity` histories); its regions may change. */
interface RegionPin extends PinSet {
  regions: readonly number[];
}
import { failure, take, turn } from "./servable-queue.test-support.js";

const UNIT = 1 << 19;
const C = 40;
const CAP = C * UNIT;

afterEach(() => {
  Governor.stallAfterMs = null;
});

interface Statement {
  readonly keep: number;
  readonly pin: number;
  readonly ask: number;
  /** Pins by identity (`identity` histories): the regions of a shared space it keeps. */
  readonly regions?: readonly number[];
}

/** Units a shared region keeps (`identity` histories): counted once however many pins keep it. */
const RG = 3;

interface History {
  readonly finite: readonly number[];
  /** A queued maintenance job's growth (holds nothing), or none. */
  readonly job: number | null;
  readonly statements: readonly Statement[];
  /** The statement whose pin changes, and to what (its regions, in `identity` histories). */
  readonly change: {
    readonly statement: number;
    readonly pin: number;
    readonly regions?: readonly number[];
  } | null;
  readonly cancel: number | null;
  /**
   * Pins by identity over regions several statements share (#77 r3 review finding 5): a change
   * moves one statement's pin to other regions of the same size, so every statement's own pin and
   * the whole union may stay while the overlap, and so a knot, changes.
   */
  readonly identity?: boolean;
}

const statement = fc.record({
  // A statement that keeps nothing (an autocommit read's preparation) one time in three.
  keep: fc.oneof(fc.constant(0), fc.integer({ min: 1, max: 10 }), fc.integer({ min: 1, max: 10 })),
  pin: fc.oneof(fc.constant(0), fc.integer({ min: 1, max: 6 })),
  ask: fc.integer({ min: 1, max: 30 }),
});

const anyHistory: fc.Arbitrary<History> = fc
  .record({
    finite: fc.array(fc.integer({ min: 1, max: 12 }), { maxLength: 2 }),
    job: fc.option(fc.integer({ min: 1, max: 20 }), { nil: null }),
    statements: fc.array(statement, { minLength: 3, maxLength: 4 }),
    change: fc.option(
      fc.record({
        statement: fc.integer({ min: 0, max: 3 }),
        pin: fc.integer({ min: 0, max: 12 }),
      }),
      { nil: null },
    ),
    cancel: fc.option(fc.integer({ min: 0, max: 3 }), { nil: null }),
  })
  .map((h) => ({
    ...h,
    change: h.change !== null && h.change.statement < h.statements.length ? h.change : null,
    cancel: h.cancel !== null && h.cancel < h.statements.length ? h.cancel : null,
  }))
  // Everything held at the start fits the cap (ordinary grants: cap − reserve).
  .filter(
    (h) =>
      h.finite.reduce((sum, bytes) => sum + bytes, 0) +
        h.statements.reduce((sum, s) => sum + s.keep, 0) <=
      C - 5,
  );

/**
 * Histories shaped toward a chain hanging off a knot (#77 r2 review (a)): S1 and S2 come to need
 * each other's credit (a pin change), C needs one of theirs, D only C's. Sizes in units of the
 * cap 40, around the review's 100-unit history.
 */
const chainShaped: fc.Arbitrary<History> = fc
  .record({
    s: fc.integer({ min: 3, max: 5 }),
    sPin: fc.integer({ min: 6, max: 8 }),
    sAsk: fc.integer({ min: 17, max: 19 }),
    c: fc.integer({ min: 3, max: 4 }),
    cAsk: fc.integer({ min: 13, max: 15 }),
    d: fc.integer({ min: 3, max: 4 }),
    dAsk: fc.integer({ min: 9, max: 11 }),
    finite: fc.integer({ min: 12, max: 16 }),
  })
  .map(({ s, sPin, sAsk, c, cAsk, d, dAsk, finite }) => ({
    finite: [finite],
    job: null,
    statements: [
      { keep: s, pin: 0, ask: sAsk },
      { keep: s, pin: 0, ask: sAsk },
      { keep: c, pin: 0, ask: cAsk },
      { keep: d, pin: 0, ask: dAsk },
    ],
    // One pin change: the knot forms once both pins grow (the second statement's here; the first
    // keeps its pin from the start below).
    change: { statement: 1, pin: sPin },
    cancel: null,
  }))
  .map((h) => ({
    ...h,
    statements: h.statements.map((st, i) => (i === 0 ? { ...st, pin: h.change.pin } : st)),
  }));

const regionsOf = fc.subarray([0, 1, 2], { minLength: 0, maxLength: 2 });

/** Pins by identity over three shared regions, and a change in their overlap after queueing. */
const overlapShaped: fc.Arbitrary<History> = fc
  .record({
    finite: fc.array(fc.integer({ min: 1, max: 12 }), { maxLength: 2 }),
    statements: fc.array(
      fc.record({
        keep: fc.integer({ min: 0, max: 8 }),
        regions: regionsOf,
        ask: fc.integer({ min: 1, max: 30 }),
      }),
      { minLength: 3, maxLength: 4 },
    ),
    change: fc.record({ statement: fc.integer({ min: 0, max: 3 }), regions: regionsOf }),
    cancel: fc.option(fc.integer({ min: 0, max: 3 }), { nil: null }),
  })
  .map((h) => {
    const moved = h.statements[h.change.statement];
    return {
      finite: h.finite,
      job: null,
      statements: h.statements.map((st) => ({ ...st, pin: 0 })),
      // The same number of regions: its own pin keeps what it kept; only the overlap changes.
      change:
        moved?.regions.length !== h.change.regions.length
          ? null
          : { statement: h.change.statement, pin: 0, regions: h.change.regions },
      cancel: h.cancel !== null && h.cancel < h.statements.length ? h.cancel : null,
      identity: true,
    };
  })
  .filter(
    (h) =>
      h.finite.reduce((sum, bytes) => sum + bytes, 0) +
        h.statements.reduce((sum, s) => sum + s.keep, 0) +
        RG * 3 <=
      C - 5,
  );

/**
 * The review's overlap knot (F-cache-overlap): S0 keeps region 0, S1 and S2 share region 1; S2's
 * pin moves to region 0. Every pin's own size and the union of all stay; the pair S1, S2 now
 * keeps two regions, not one, and each asks what fits beside one: a knot of two forms.
 */
const overlapKnot: fc.Arbitrary<History> = fc
  .record({
    finite: fc.integer({ min: 8, max: 12 }),
    first: fc.integer({ min: 20, max: C - 2 * RG }),
    ask: fc.integer({ min: C - 2 * RG + 1, max: C - RG }),
    bystander: fc.boolean(),
  })
  .map(({ finite, first, ask, bystander }) => ({
    finite: [finite],
    job: null,
    statements: [
      { keep: 0, pin: 0, ask: first, regions: [0] },
      { keep: 0, pin: 0, ask, regions: [1] },
      { keep: 0, pin: 0, ask, regions: [1] },
      ...(bystander ? [{ keep: 1, pin: 0, ask: 2, regions: [] }] : []),
    ],
    change: { statement: 2, pin: 0, regions: [0] },
    cancel: null,
    identity: true,
  }));

const history: fc.Arbitrary<History> = fc.oneof(
  { weight: 4, arbitrary: anyHistory },
  { weight: 1, arbitrary: chainShaped },
  { weight: 2, arbitrary: overlapShaped },
  { weight: 1, arbitrary: overlapKnot },
);

interface Shadow {
  /** What it keeps on its own (its grant, a figure). */
  readonly kept: number;
  /** Shared regions its pin keeps (`identity`): each counted once among the live. */
  readonly regions: readonly number[];
  readonly ask: number;
}

/** What `live` keep together: each one's own, and each shared region once. */
function keptBy(live: Iterable<Shadow>): number {
  let used = 0;
  const regions = new Set<number>();
  for (const s of live) {
    used += s.kept;
    for (const r of s.regions) regions.add(r);
  }
  return used + RG * regions.size;
}

const keepsCredit = (s: Shadow) => s.kept > 0 || s.regions.length > 0;

/**
 * The statements of `live` a reachable state never serves (every finite holder released), with
 * `job` queued maintenance (served first when it fits; while it waits no statement is reached).
 */
function blockedOf(live: ReadonlyMap<number, Shadow>, job: number | null): Set<number> {
  const left = new Map(live);
  let jobLeft = job;
  for (let moved = true; moved;) {
    moved = false;
    const used = keptBy(left.values());
    if (jobLeft !== null) {
      if (used + jobLeft <= C) {
        jobLeft = null;
        moved = true;
      }
      continue;
    }
    const keeping = [...left.values()].some(keepsCredit);
    for (const [id, s] of left) {
      if (!keepsCredit(s) && keeping) continue;
      if (used + s.ask > C) continue;
      left.delete(id);
      moved = true;
      break;
    }
  }
  return new Set(left.keys());
}

const without = (live: ReadonlyMap<number, Shadow>, gone: Iterable<number>) => {
  const out = new Map(live);
  for (const id of gone) out.delete(id);
  return out;
};

async function run(h: History, reach: ReturnType<typeof createReach<(typeof KNOT_REACH)[number]>>) {
  Governor.stallAfterMs = 4_000;
  const g = new Governor(CAP);
  const chain = g.openHolderChain("writer", "writer");
  const finite: Grant[] = [];
  for (const bytes of h.finite) finite.push(await take(g, "finite holder", bytes * UNIT));
  const keeps: Grant[] = [];
  for (const s of h.statements) keeps.push(await take(g, "statement keeps", s.keep * UNIT));
  const pins = h.statements.map((s) => s.pin);
  // `identity`: each statement's pin as one set object of a shared space whose version moves
  // with any change (`PinSpace.version`), as the engine's views keep theirs.
  let version = 0;
  const space: PinSpace = {
    union: (sets) => {
      const all = new Set<number>();
      for (const set of sets) for (const r of (set as RegionPin).regions) all.add(r);
      return RG * all.size * UNIT;
    },
    version: () => version,
  };
  const sets: RegionPin[] = h.statements.map((st) => ({ space, regions: st.regions ?? [] }));
  const regionPin = (i: number): RegionPin => {
    const set = sets[i];
    if (set === undefined) throw new Error(`no pin ${String(i)}`);
    return set;
  };
  const outcome: Array<string | null> = h.statements.map(() => null);
  const order: number[] = [];
  const stops = h.statements.map(() => new AbortController());
  const queued = h.statements.map(() => false);
  const answers: Array<Promise<void>> = [];
  // The maintenance job: holder growth naming what it holds (nothing), served when it fits.
  const stopJob = new AbortController();
  let jobQueued = false;
  let jobDone = false;
  const job =
    h.job === null
      ? Promise.resolve("none")
      : g
          .admitGroup({
            label: "maintenance",
            grants: [{ label: "maintenance", minimumBytes: h.job * UNIT, spillable: false }],
            includesProgress: true,
            holdsCredit: chain,
            signal: stopJob.signal,
            returns: () => [],
          })
          .then(
            (grants) => {
              for (const grant of grants) grant.close();
              jobDone = true;
              return "served";
            },
            (error: unknown) => {
              jobDone = true;
              return failure(error);
            },
          );
  if (h.job !== null) {
    await turn();
    jobQueued = !jobDone;
  }
  const enqueue = (i: number) => {
    const s = h.statements[i],
      stop = stops[i],
      keep = keeps[i];
    if (s === undefined || stop === undefined || keep === undefined) throw new Error("statement");
    queued[i] = true;
    answers.push(
      g
        .admitGroup({
          label: `statement ${String(i)}`,
          grants: [
            { label: `statement ${String(i)}`, minimumBytes: s.ask * UNIT, spillable: false },
          ],
          includesProgress: true,
          signal: stop.signal,
          holdings: () =>
            h.identity === true
              ? { grants: [keep], pins: () => regionPin(i) }
              : { grants: [keep], pinned: () => (pins[i] ?? 0) * UNIT },
        })
        .then(
          (grants) => {
            for (const grant of grants) grant.close();
            keep.close();
            outcome[i] = "served";
          },
          (error: unknown) => {
            outcome[i] = failure(error);
            order.push(i);
          },
        ),
    );
  };
  const context = JSON.stringify(h);
  const cancelled = new Set<number>();
  /** The waiting statements now, as the shadow sees them. */
  const waiting = () =>
    new Map(
      h.statements.flatMap((s, i) =>
        queued[i] === true && outcome[i] === null && !cancelled.has(i)
          ? [
              [
                i,
                {
                  kept: s.keep + (h.identity === true ? 0 : (pins[i] ?? 0)),
                  regions: h.identity === true ? (sets[i]?.regions ?? []) : [],
                  ask: s.ask,
                },
              ] as const,
            ]
          : [],
      ),
    );
  const jobWaiting = () => (jobQueued && !jobDone && h.job !== null ? h.job : null);
  /** Applies `change`, runs `act` (what wakes the queue), then checks the point's refusals. */
  const point = async (label: string, change: () => void, act: () => void) => {
    change();
    const live = waiting();
    const jobBefore = jobWaiting();
    const refusedBefore = order.length;
    act();
    await turn();
    await turn();
    const refused = order.slice(refusedBefore).filter((id) => outcome[id] === "53200");
    for (const [k, id] of refused.entries()) {
      // Spared: with the point's other refusals applied, it would still never be served.
      const others = refused.filter((other) => other !== id);
      expect(
        blockedOf(without(live, others), jobBefore).has(id),
        `${context} ${label}: statement ${String(id)} refused, yet served once the others are`,
      ).toBe(true);
      // Youngest first: with the earlier refusals applied, no younger waiting statement's going
      // alone would have untied every knot.
      const before = without(live, refused.slice(0, k));
      for (const younger of before.keys())
        if (younger > id && !refused.includes(younger))
          expect(
            blockedOf(without(before, [younger]), jobBefore).size,
            `${context} ${label}: statement ${String(id)} refused where the younger ${String(younger)} unties it`,
          ).toBeGreaterThan(0);
      const blocked = blockedOf(before, jobBefore);
      if (blocked.size > 1) reach.reach("a knot of two");
      if (
        blockedOf(
          without(
            before,
            [...blocked].filter((other) => other !== id),
          ),
          jobBefore,
        ).has(id)
      )
        reach.reach("a member alone unservable");
      if (label === "pin change") reach.reach("knot formed by a pin change");
      if (label === "pin change" && h.identity === true)
        reach.reach("knot formed by a change in pin overlap");
      if (jobBefore !== null) reach.reach("maintenance queued beside a knot");
      for (const other of blocked)
        if (other !== id && !refused.includes(other))
          reach.reach(
            (live.get(other)?.kept ?? 0) === 0
              ? "bystander of a lower tier"
              : "bystander waiting on a member's credit",
          );
    }
    // Complete: no knot is left.
    expect(blockedOf(waiting(), jobWaiting()).size, `${context} ${label}: no knot is left`).toBe(0);
  };
  const nothing = () => undefined;
  // Each statement queued in turn; its queueing is the point its knot may form.
  for (let i = 0; i < h.statements.length; i++)
    await point(
      `queue ${String(i)}`,
      () => {
        queued[i] = true;
      },
      () => {
        enqueue(i);
      },
    );
  if (h.change !== null) {
    const { statement: id, pin, regions } = h.change;
    await point(
      "pin change",
      () => {
        pins[id] = pin;
        const set = sets[id];
        if (h.identity === true && set !== undefined && regions !== undefined) {
          set.regions = regions;
          version += 1;
        }
      },
      () => {
        const first = finite[0];
        if (first === undefined) g.give(0);
        else first.release(0);
      },
    );
  }
  if (h.cancel !== null && outcome[h.cancel] === null) {
    const id = h.cancel;
    await point(
      "cancel",
      () => cancelled.add(id),
      () => {
        stops[id]?.abort(new Error("cancelled"));
      },
    );
    reach.reach("waiter cancelled");
  }
  for (const grant of finite)
    await point("finite release", nothing, () => {
      grant.close();
    });
  // Refused or cancelled statements end: their grants close.
  for (let i = 0; i < h.statements.length; i++)
    if (outcome[i] !== null && outcome[i] !== "served")
      await point("statement ends", nothing, () => {
        keeps[i]?.close();
      });
  await Promise.all(answers);
  expect(await job, `${context}: maintenance served`).toMatch(/^(served|none)$/u);
  for (let i = 0; i < h.statements.length; i++)
    if (outcome[i] !== "53200" && outcome[i] !== "cancelled")
      expect(outcome[i], `${context}: statement ${String(i)} served once all release`).toBe(
        "served",
      );
  if (outcome.every((o) => o === "served")) reach.reach("all served after the releases");
  reach.reach(h.statements.length === 4 ? "four waiters" : "three waiters");
  for (const keep of keeps) keep.close();
  stopJob.abort(new Error("done"));
  chain.close();
  expect(g.usedBytes, context).toBe(0);
}

for (const seed of seedsFor("next-knot-generated", [0x7b01, 0x7b02]))
  it(`refuses only a knot's members among waiting statements (${String(seed)})`, async () => {
    const reach = createReach("knots", KNOT_REACH);
    await fc.assert(
      fc.asyncProperty(history, async (h) => {
        reach.beginHistory();
        await run(h, reach);
      }),
      { seed, numRuns: 800 },
    );
    reach.assertReached();
  }, 600_000);

/*
 * Spill answers after credit reaches the spill's grant (memory/README.md "Spill answers"). One
 * statement waits for `demand` units beside a spillable grant it keeps (`held` units, `allocated`
 * of them in use) and a finite blocker. The spill's callback answers now or after a turn, and
 * does one thing with the grant's idle credit: returns it, keeps it, hands it to a finite peer,
 * or moves it through a relay and back (recycled scratch). Then up to four units reach the grant,
 * each freed by its operator or donated by a finite holder, while the first answer is pending or
 * after it. Then the blocker releases.
 *
 * Laws (GOVERNOR-WAIT-POLICY point 5; the shadow is written from the callback's declared
 * behaviour, not the governor's rule):
 * - The statement ends: served, or refused with 53200. It never stays waiting.
 * - Exact: a refusal is right only if the spill, asked once more, would still keep more than the
 *   statement can wait beside: its allocated bytes if its callback gives idle credit away, else all
 *   it holds. Four arrivals stay within `RESPILL_LIMIT`.
 * - Bounded and yielding: at most 1 + `RESPILL_LIMIT` asks, each after the first in a later task.
 */
type Idle = "returns" | "keeps" | "hands" | "relays";
interface Arrival {
  readonly kind: "free" | "donate";
  readonly pending: boolean;
}

for (const seed of seedsFor("next-knot-respill", [0x7b21, 0x7b22]))
  it(`asks a spill again only for credit its answer did not see (${String(seed)})`, async () => {
    const reach = createReach("knot respill", KNOT_RESPILL_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom<Idle>("returns", "keeps", "hands", "relays"),
        fc.boolean(),
        fc.integer({ min: 4, max: 10 }),
        fc.integer({ min: 0, max: 3 }),
        fc.integer({ min: 1, max: 4 }),
        fc.array(fc.record({ kind: fc.constantFrom("free", "donate"), pending: fc.boolean() }), {
          maxLength: 4,
        }),
        fc.integer({ min: 0, max: 8 }),
        async (idle, later, held, spare, blockerUnits, arrivals: Arrival[], over) => {
          reach.beginHistory();
          const g = new Governor(CAP);
          const allocated = held - spare;
          const donations = arrivals.filter((a) => a.kind === "donate").length;
          const spill = await take(g, "spill", held * UNIT, true);
          expect(spill.allocate(allocated * UNIT)).toBe(true);
          const blocker = await take(g, "blocker", blockerUnits * UNIT);
          const donor = await take(g, "donor", donations * UNIT);
          const peer = await take(g, "peer", 0);
          const relay = await take(g, "relay", 0);
          let turns = 0,
            ticking = true;
          const tick = () => {
            turns++;
            if (ticking) setImmediate(tick);
          };
          setImmediate(tick);
          const asks: number[] = [];
          // Set in the callback (an object: a closure write does not widen a `let`'s type).
          const peerGot = { credit: false };
          let opened!: () => void;
          const firstAnswer = new Promise<void>((resolve) => {
            opened = resolve;
          });
          const pendingFirst = later || idle === "relays";
          spill.onReclaimRequest(() => {
            asks.push(turns);
            // A failsafe far above the bound, so a mutant ends instead of starving the worker.
            if (asks.length > 64) return;
            const unused = spill.held - spill.allocated;
            if (idle === "returns" && unused > 0) spill.release(unused);
            if (idle === "hands" && unused > 0) {
              expect(g.transferCredit(spill, peer, unused)).toBe(true);
              peerGot.credit = true;
            }
            if (idle === "relays") {
              if (unused > 0) expect(g.transferCredit(spill, relay, unused)).toBe(true);
              const back = async () => {
                if (asks.length === 1) await firstAnswer;
                else await Promise.resolve();
                if (relay.held > 0) expect(g.transferCredit(relay, spill, relay.held)).toBe(true);
              };
              return back();
            }
            if (asks.length === 1 && pendingFirst) return firstAnswer;
            return undefined;
          });
          // It does not fit beside the spill and the blocker, and at most fits beside nothing.
          const demand = Math.min(C, C - held - blockerUnits + 1 + over);
          let outcome = "pending";
          const waiting = g
            .admitGroup({
              label: "statement",
              includesProgress: true,
              grants: [{ label: "space", minimumBytes: demand * UNIT, spillable: false }],
              holdings: () => ({ grants: [spill] }),
            })
            .then(
              (grants) => {
                for (const grant of grants) grant.close();
                outcome = "served";
              },
              (error: unknown) => {
                outcome = failure(error);
              },
            );
          const arrive = (arrival: Arrival) => {
            // Nothing more arrives once the statement has ended: the oracle reads the state it
            // ended in.
            if (outcome !== "pending") return;
            if (arrival.kind === "free") {
              if (spill.allocated < UNIT) return;
              spill.free(UNIT);
            } else expect(g.transferCredit(donor, spill, UNIT)).toBe(true);
            reach.reach(
              `a unit ${arrival.kind === "free" ? "freed" : "donated"} ${
                arrival.pending && pendingFirst ? "while an answer was pending" : "after an answer"
              }`,
            );
          };
          // External events four loop turns apart: an ask they cause never shares a loop turn with
          // a retry another one scheduled (a retry waits two), so asks in one turn are a spin.
          const apart = async () => {
            for (let i = 0; i < 4; i++) await turn();
          };
          const settle = async () => {
            for (let i = 0; i < 4 * (RESPILL_LIMIT + 4) && outcome === "pending"; i++) await turn();
          };
          const context = () =>
            JSON.stringify({ idle, later, held, spare, blockerUnits, arrivals, demand, asks });
          try {
            await turn();
            expect(asks.length, context()).toBe(1);
            for (const arrival of arrivals) if (arrival.pending && pendingFirst) arrive(arrival);
            opened();
            await settle();
            for (const arrival of arrivals)
              if (!(arrival.pending && pendingFirst)) {
                arrive(arrival);
                await apart();
              }
            // Every finite holder releases, each in its own task (the relay returns its unit by
            // itself). A release is a drain call, which asks an answer given at once again.
            for (const holder of [blocker, peer, donor]) {
              holder.close();
              await apart();
            }
            await settle();
            expect(outcome, `${context()}: the statement ends`).not.toBe("pending");
            // What the spill keeps if asked once more, the blocker gone (its relay returned).
            const kept =
              idle === "returns" || idle === "hands" ? spill.allocated : spill.held + relay.held;
            if (outcome === "53200") {
              expect(
                demand * UNIT,
                `${context()}: refused only beside what no ask returns`,
              ).toBeGreaterThan(CAP - kept);
              reach.reach(
                idle === "relays"
                  ? "recycled scratch refused within the bound"
                  : "refused beside credit no ask returns",
              );
            } else {
              expect(outcome, context()).toBe("served");
              if (asks.length > 1) reach.reach("served after another ask");
            }
            if (peerGot.credit) reach.reach("idle credit handed to a finite holder");
            expect(asks.length, context()).toBeLessThanOrEqual(1 + RESPILL_LIMIT);
            for (let i = 1; i < asks.length; i++)
              expect(asks[i], `${context()}: ask ${String(i + 1)} in a later task`).toBeGreaterThan(
                asks[i - 1] ?? Infinity,
              );
          } finally {
            opened();
            ticking = false;
            blocker.close();
            await settle();
            spill.close();
            for (const grant of [donor, peer, relay]) grant.close();
            await waiting;
          }
          expect(g.usedBytes).toBe(0);
        },
      ),
      { seed, numRuns: 150 },
    );
    reach.assertReached();
  }, 600_000);
