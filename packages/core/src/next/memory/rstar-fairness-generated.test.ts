/**
 * Bounded fairness in the R* order (#77 r3 review findings 3 and 4), generated: two to four
 * sessions keep credit (a grant and a snapshot pin, by identity, of one region every session
 * shares or of regions of their own) and issue small steps back to back; beside them wait a new
 * admission (a statement that keeps nothing) and a large session request. Both fit beside
 * everything the sessions keep, so neither needs their credit. In half of the histories the first
 * session writes: the writer holds the pinned regions, and holdings of its own for good.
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
 *
 * The second property adds an open write transaction, and a large request that fits only once it
 * ends. Going first must not hold the transaction's own steps back: then neither would ever end.
 * The writer's figure (`LentHoldings.retained`) is never more than stays, and may be far less.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import {
  createReach,
  RSTAR_FAIRNESS_REACH,
  RSTAR_WRITER_FAIRNESS_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import {
  Governor,
  type Grant,
  SESSION_BYPASS_LIMIT,
  type PinSet,
  type PinSpace,
  type WaitingHoldings,
} from "./governor.js";

const M = 1 << 20;
const HALF = M / 2;

interface History {
  /** Each session's kept grant and step, in half MiB. */
  readonly sessions: ReadonlyArray<{ readonly keep: number; readonly step: number }>;
  /** Whether every session's pin keeps one shared region (else regions of their own). */
  readonly shared: boolean;
  /** A region's size, in half MiB. */
  readonly region: number;
  /** The first session writes: the writer holds what it keeps, every region and its own lifetime
   * holdings (half MiB), and a progress loan, which takes no ordinary room. `both`: a grant of the
   * writer that the session names among its own too. Null: no writer. */
  readonly writer: {
    readonly lifetime: number;
    readonly loan: number;
    readonly both: number;
  } | null;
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
    writer: fc.option(
      fc.record({
        lifetime: fc.integer({ min: 0, max: 6 }),
        loan: fc.integer({ min: 0, max: 5 }),
        both: fc.integer({ min: 0, max: 6 }),
      }),
      { nil: null },
    ),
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
      h.sessions.reduce((sum, s) => sum + s.keep, 0) +
      regions * h.region +
      (h.writer?.lifetime ?? 0) +
      (h.writer?.both ?? 0) +
      (h.large?.keep ?? 0);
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
  const regions = (h.shared ? 1 : h.sessions.length) * h.region * HALF;
  const lifetime = (h.writer?.lifetime ?? 0) * HALF;
  const keeps = await Promise.all(
    h.sessions.map((s, i) =>
      g.admit({
        label: "session keeps",
        minimumBytes: s.keep * HALF + (h.writer !== null && i === 0 ? regions + lifetime : 0),
        spillable: false,
      }),
    ),
  );
  const [writer] = keeps;
  if (writer === undefined) throw new Error("no session");
  if (lifetime > 0)
    g.registerPermanent(() => lifetime, "writer lifetime", undefined, {
      grants: [writer],
      bytes: () => lifetime,
    });
  const both =
    h.writer === null || h.writer.both === 0
      ? null
      : await g.admit({
          label: "the writer's and the session's",
          minimumBytes: h.writer.both * HALF,
          spillable: false,
        });
  // Its figure, placed by account: all of the shared grant stays.
  const inWriter = (pinned: number) => Math.max(0, writer.held - lifetime - pinned);
  const lent = {
    pins: space,
    grants: both === null ? [writer] : [writer, both],
    retained: (pinned: number) => inWriter(pinned) + (both?.held ?? 0),
    ...(both === null
      ? {}
      : {
          retainedIn: (grant: Grant, pinned: number) =>
            grant === writer ? inWriter(pinned) : both.held,
        }),
  };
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
  // It uses the reserve, which the finite holder leaves.
  const loan =
    h.writer === null || h.writer.loan === 0 ? null : await writer.borrow(h.writer.loan * HALF);
  let stop = false;
  let served = 0;
  /** Of those, the steps asked for after the large request: only these pass it. */
  let younger = 0;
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
        holdings: () =>
          h.writer !== null && i === 0
            ? { grants: both === null ? [] : [both], pins: () => pin, lent }
            : { grants: [keep], pins: () => pin },
      });
      served += 1;
      // Each session's first step is queued before the large request.
      if (n > 0) younger += 1;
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
            servedAt.large = younger;
            for (const grant of grants) grant.close();
          }, settle("large"));
  await turn();
  const before = served;
  finite.close();
  await Promise.all([head, large]);
  stop = true;
  await Promise.all(streams);
  loan?.repay();
  both?.close();
  for (const grant of [...keeps, ...(largeKeep === null ? [] : [largeKeep])]) grant.close();
  return {
    outcomes,
    passedHead: servedAt.head === null ? null : servedAt.head - before,
    passedLarge: servedAt.large,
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
        if (h.writer !== null) reach.reach("pins that lie in the writer");
        if ((h.writer?.lifetime ?? 0) > 0) reach.reach("a writer with lifetime holdings");
        if ((h.writer?.loan ?? 0) > 0) reach.reach("a writer with a progress loan");
        if ((h.writer?.both ?? 0) > 0) reach.reach("a grant both the writer and its session name");
      }),
      { seed, numRuns: 120 },
    );
    reach.assertReached();
  }, 600_000);

interface WriterHistory {
  readonly sessions: ReadonlyArray<{ readonly keep: number; readonly step: number }>;
  /** What the open transaction's writer holds, and its step (half MiB). */
  readonly held: number;
  readonly step: number;
  readonly steps: number;
  /** Eighths of `held` its figure says stay. */
  readonly figure: number;
  /** The large session request's ask (half MiB). It keeps half a MiB. */
  readonly ask: number;
}

const ORDINARY = 35;
const writerHistory: fc.Arbitrary<WriterHistory> = fc
  .record({
    sessions: fc.array(
      fc.record({ keep: fc.integer({ min: 1, max: 3 }), step: fc.integer({ min: 1, max: 4 }) }),
      { minLength: 1, maxLength: 3 },
    ),
    held: fc.integer({ min: 4, max: 20 }),
    step: fc.integer({ min: 1, max: 4 }),
    steps: fc.integer({ min: 1, max: 8 }),
    figure: fc.integer({ min: 0, max: 8 }),
    ask: fc.integer({ min: 8, max: 28 }),
  })
  // Every step fits beside all that is kept; the large request does only without the writer.
  .filter((h) => {
    const kept = 1 + h.sessions.reduce((sum, s) => sum + s.keep, 0);
    const steps = h.step + h.sessions.reduce((sum, s) => sum + s.step, 0);
    return (
      kept + h.held + steps <= ORDINARY &&
      kept + h.ask <= ORDINARY &&
      kept + h.held + h.ask > ORDINARY
    );
  });

/** Turns without governor progress after which nothing here can go on: no timer or I/O is used. */
const STUCK_TURNS = 20;

async function runBesideWriter(h: WriterHistory) {
  const g = new Governor(20 * M);
  const take = (label: string, half: number) =>
    g.admit({ label, minimumBytes: half * HALF, spillable: false });
  const step = async (label: string, half: number, holdings: () => WaitingHoldings) => {
    const grants = await g.admitGroup({
      label,
      grants: [{ label: "step", minimumBytes: half * HALF, spillable: false }],
      holdings,
    });
    await turn();
    for (const grant of grants) grant.close();
  };
  const keeps = await Promise.all(h.sessions.map((s) => take("session keeps", s.keep)));
  const writer = await take("writer holds", h.held);
  const largeKeep = await take("large keeps", 1);
  const state = { served: 0, writerEndedAt: -1, largeAt: -1 };
  const lent = {
    grants: [writer],
    retained: () => (writer.held * h.figure) / 8,
  };
  const sessions = h.sessions.map(async (s, i) => {
    const keep = keeps[i];
    if (keep === undefined) throw new Error("session");
    for (let n = 0; n < 200 && state.largeAt < 0; n++) {
      await step(`session ${String(i)} step`, s.step, () => ({ grants: [keep] }));
      state.served++;
    }
  });
  const large = step("large session request", h.ask, () => ({ grants: [largeKeep] })).then(() => {
    state.largeAt = state.served;
  });
  const transaction = (async () => {
    for (let n = 0; n < h.steps; n++)
      await step("writer step", h.step, () => ({ grants: [], lent }));
    state.writerEndedAt = state.served;
    writer.close();
  })();
  const all = Promise.all([large, transaction, ...sessions]).then(() => "ended" as const);
  all.catch(() => undefined);
  const watch = (async () => {
    for (let quiet = 0, stamp = -1; quiet < STUCK_TURNS; quiet++) {
      if (g.progressStamp !== stamp) quiet = 0;
      stamp = g.progressStamp;
      await turn();
    }
    return "stuck" as const;
  })();
  const outcome = await Promise.race([all, watch]);
  for (const grant of [...keeps, largeKeep]) grant.close();
  return { outcome, ...state, used: g.usedBytes };
}

for (const seed of seedsFor("next-rstar-writer-fairness", [0x77f3, 0x77f4]))
  it(`never holds an open transaction back for a request that waits for its end (${String(seed)})`, async () => {
    const reach = createReach("R* fairness beside a writer", RSTAR_WRITER_FAIRNESS_REACH);
    await fc.assert(
      fc.asyncProperty(writerHistory, async (h) => {
        reach.beginHistory();
        const context = JSON.stringify(h);
        const out = await runBesideWriter(h);
        expect(out.outcome, context).toBe("ended");
        expect(out.used, `${context}: nothing stays held`).toBe(0);
        // Once the transaction ended, the large request needs no other's credit: the bound above.
        const passed = out.largeAt - out.writerEndedAt;
        expect(passed, `${context}: passed after the transaction ended`).toBeLessThanOrEqual(
          SESSION_BYPASS_LIMIT + h.sessions.length,
        );
        if (out.writerEndedAt > SESSION_BYPASS_LIMIT)
          reach.reach("passed often while the transaction was open");
        if (h.figure === 8) reach.reach("a figure that names all the writer holds");
        if (h.figure <= 2) reach.reach("a figure that names little of what the writer holds");
      }),
      { seed, numRuns: 120 },
    );
    reach.assertReached();
  }, 600_000);
