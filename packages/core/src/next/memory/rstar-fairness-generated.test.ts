/**
 * Bounded fairness in the R* order (#77 r3 review findings 3 and 4), generated: two to four
 * sessions keep credit (a grant and a snapshot pin, by identity, of one region every session
 * shares or of regions of their own) and issue small steps back to back; beside them wait a new
 * admission (a statement that keeps nothing) and a large session request. Both fit beside
 * everything the sessions keep, so neither needs their credit.
 *
 * Law (memory/README.md "Bounded fairness"; GOVERNOR-WAIT-POLICY): a waiting request that does not
 * need the session tier's credit is passed only a bounded number of times. The admissions head
 * goes first once the session tier has been served past it `SESSION_BYPASS_LIMIT` times, and the
 * oldest session request once younger session requests have been served past it that many times.
 * One drain pass serves at most one step of each session, so each is served once at most
 * `SESSION_BYPASS_LIMIT` + sessions steps were served past it. Every request settles and nothing
 * stays held.
 *
 * Counted shared, a pin every session keeps made the head "need" the session tier with each new
 * waiter (6 grants passed where the limit is 2, the review's F-bypass-pin); without aging, the
 * large request waited while 585 small steps were served (F-session-starve).
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, RSTAR_FAIRNESS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, SESSION_BYPASS_LIMIT, type PinSet, type PinSpace } from "./governor.js";

const M = 1 << 20;
const HALF = M / 2;

interface History {
  /** Each session's kept grant and step, in half MiB. */
  readonly sessions: ReadonlyArray<{ readonly keep: number; readonly step: number }>;
  /** Whether every session's pin keeps one shared region (else regions of their own). */
  readonly shared: boolean;
  /** A region's size, in half MiB. */
  readonly region: number;
  /** The new admission's ask, the large session request's ask and keep (half MiB), or none. */
  readonly head: number | null;
  readonly large: { readonly ask: number; readonly keep: number } | null;
}

const history: fc.Arbitrary<History> = fc
  .record({
    sessions: fc.array(
      fc.record({ keep: fc.integer({ min: 1, max: 3 }), step: fc.integer({ min: 2, max: 6 }) }),
      { minLength: 2, maxLength: 4 },
    ),
    shared: fc.boolean(),
    region: fc.integer({ min: 2, max: 8 }),
    head: fc.option(fc.integer({ min: 4, max: 16 }), { nil: null }),
    large: fc.option(
      fc.record({ ask: fc.integer({ min: 6, max: 16 }), keep: fc.integer({ min: 1, max: 2 }) }),
      { nil: null },
    ),
  })
  .filter((h) => h.head !== null || h.large !== null)
  // Everything kept, one step of each session, and each waiter fit (35 half MiB ordinary):
  // neither waiter needs the session tier's credit, and the sessions alone always progress.
  .filter((h) => {
    const regions = h.shared ? 1 : h.sessions.length;
    const kept =
      h.sessions.reduce((sum, s) => sum + s.keep, 0) + regions * h.region + (h.large?.keep ?? 0);
    const steps = h.sessions.reduce((sum, s) => sum + s.step, 0);
    return (
      kept + steps <= 35 &&
      kept + (h.head ?? 0) <= 35 &&
      kept + (h.large?.ask ?? 0) <= 35 &&
      kept + Math.max(h.head ?? 0, h.large?.ask ?? 0) + steps > 35
    );
  });

interface RegionPin extends PinSet {
  readonly regions: readonly number[];
}

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

async function run(h: History) {
  const g = new Governor(20 * M);
  const space: PinSpace = {
    union: (sets) => {
      const all = new Set<number>();
      for (const set of sets) for (const r of (set as RegionPin).regions) all.add(r);
      return all.size * h.region * HALF;
    },
    version: () => 0,
  };
  const keeps = await Promise.all(
    h.sessions.map((s) =>
      g.admit({ label: "session keeps", minimumBytes: s.keep * HALF, spillable: false }),
    ),
  );
  const pins: RegionPin[] = h.sessions.map((_, i) => ({ space, regions: [h.shared ? 0 : i] }));
  const largeKeep =
    h.large === null
      ? null
      : await g.admit({
          label: "large keeps",
          minimumBytes: h.large.keep * HALF,
          spillable: false,
        });
  // A finite holder leaves no room, so everyone queues; it releases once all are queued.
  const finite = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  let stop = false;
  let served = 0;
  const servedAt: { head: number | null; large: number | null } = { head: null, large: null };
  const outcomes: string[] = [];
  const settle = (label: string) => (error: unknown) => {
    outcomes.push(`${label} ${(error as { sqlState?: string }).sqlState ?? String(error)}`);
  };
  // Each session: a step, then the next once it ends, until the waiters are served (or 200 steps:
  // unbounded passing).
  const streams = h.sessions.map(async (s, i) => {
    const keep = keeps[i],
      pin = pins[i];
    if (keep === undefined || pin === undefined) throw new Error("session");
    for (let n = 0; n < 200 && !stop; n++) {
      const grants = await g.admitGroup({
        label: `session ${String(i)} step`,
        grants: [{ label: "step", minimumBytes: s.step * HALF, spillable: false }],
        holdings: () => ({ grants: [keep], pins: () => pin }),
      });
      served += 1;
      await turn();
      for (const grant of grants) grant.close();
    }
  });
  const head =
    h.head === null
      ? Promise.resolve()
      : g
          .admitGroup({
            label: "new admission",
            grants: [{ label: "head", minimumBytes: h.head * HALF, spillable: false }],
            holdings: () => ({ grants: [] }),
          })
          .then((grants) => {
            servedAt.head = served;
            for (const grant of grants) grant.close();
          }, settle("head"));
  const large =
    h.large === null || largeKeep === null
      ? Promise.resolve()
      : g
          .admitGroup({
            label: "large session request",
            grants: [{ label: "large", minimumBytes: h.large.ask * HALF, spillable: false }],
            holdings: () => ({ grants: [largeKeep] }),
          })
          .then((grants) => {
            servedAt.large = served;
            for (const grant of grants) grant.close();
          }, settle("large"));
  await turn();
  const before = served;
  finite.close();
  await Promise.all([head, large]);
  stop = true;
  await Promise.all(streams);
  for (const grant of [...keeps, ...(largeKeep === null ? [] : [largeKeep])]) grant.close();
  return {
    outcomes,
    passedHead: servedAt.head === null ? null : servedAt.head - before,
    passedLarge: servedAt.large === null ? null : servedAt.large - before,
    used: g.usedBytes,
  };
}

for (const seed of seedsFor("next-rstar-fairness", [0x77f1, 0x77f2]))
  it(`passes a request that needs no session credit only a bounded number of times (${String(seed)})`, async () => {
    const reach = createReach("R* fairness", RSTAR_FAIRNESS_REACH);
    await fc.assert(
      fc.asyncProperty(history, async (h) => {
        reach.beginHistory();
        const context = JSON.stringify(h);
        const out = await run(h);
        expect(out.outcomes, `${context}: every request served`).toEqual([]);
        expect(out.used, `${context}: nothing stays held`).toBe(0);
        const bound = SESSION_BYPASS_LIMIT + h.sessions.length;
        if (out.passedHead !== null) {
          expect(out.passedHead, `${context}: the head passed`).toBeLessThanOrEqual(bound);
          if (out.passedHead >= SESSION_BYPASS_LIMIT) reach.reach("the admissions head goes first");
        }
        if (out.passedLarge !== null) {
          expect(out.passedLarge, `${context}: the large request passed`).toBeLessThanOrEqual(
            bound,
          );
          if (out.passedLarge >= SESSION_BYPASS_LIMIT)
            reach.reach("a large session request goes first");
        }
        if (h.shared) reach.reach("a pin every session keeps");
      }),
      { seed, numRuns: 120 },
    );
    reach.assertReached();
  }, 600_000);
