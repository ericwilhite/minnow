/**
 * The plan-stale-wait histories against live PostgreSQL 18.3 (#69 r7 review: the PGlite model
 * accepted a lost trigger and rejected real PostgreSQL histories). 345 histories, frozen in
 * `plan-stale-wait-live.json`, each recorded twice from independent PostgreSQL backends:
 * - the 36 the review found the model wrong on;
 * - the generator's pinned histories (plan-stale-wait.test-support.ts `PINNED`);
 * - 150 generated histories from each of the generator's two default seeds, and the first few
 *   draws of its regression seeds (4 to 8 each; #69 r8 review: the header said 150 from every
 *   committed seed). The PGlite model (plan-stale-wait-pglite and -2) runs all nine seeds in full.
 * Each history keeps every outcome it was recorded with; where PostgreSQL resolves a race either
 * way (the winner of concurrent creators, a deadlock's victim), next/'s is declared below.
 * Cancellations happen at observed points: each waiter is answered or reported blocked
 * (`pg_blocking_pids`) before the next is sent, and again after each cancellation. The final probe
 * (`finalState`) fires any trigger that survived. This machine's CI has no PostgreSQL server, so
 * the traces are frozen here; `~/.cache/minnow-lp` holds the recorder.
 *
 * Law (lead rulings 2026-11-30; owner/locks.ts): next/ answers every waiter as live PostgreSQL did,
 * and leaves its data and names. When an answer comes may differ only where testing/divergences.ts
 * declares it:
 * - a waiter PostgreSQL ran at once waits for next/'s turn, and so does one behind it that names
 *   what it changed (`SINGLE_WRITER_TURN_WAIT`);
 * - next/'s `DROP TRIGGER name` of a trigger nobody has is 42704 at once, where PostgreSQL's
 *   `… ON t` waits for t first (the generator's header).
 * The histories in `DECLARED` differ beyond that: next/'s outcome is pinned there, beside the
 * divergence that names it, so a change that makes next/ match, or moves it further, fails here.
 */
import { expect, it } from "vitest";
import recorded from "./plan-stale-wait-live.json" with { type: "json" };
import {
  LIVE_CONCURRENT_CREATORS,
  WAITING_WRITE_RUNS_AFTER_HOLDER,
  LIVE_LOCK_UPGRADE_DEADLOCK,
  LIVE_LOCK_UPGRADE_ORDER,
  LIVE_PREPARED_REPLAN_ORDER,
  SINGLE_WRITER_TURN_WAIT,
} from "./divergences.js";
import { minnow, steps, type Answer, type History } from "./plan-stale-wait.test-support.js";

interface Outcome {
  readonly early: readonly boolean[];
  readonly answers: readonly Answer[];
  readonly state: string;
}
interface Entry {
  readonly h: History;
  readonly outcomes: readonly Outcome[];
}
const ENTRIES = (recorded as unknown as { histories: readonly Entry[] }).histories;

/** next/'s outcome where it differs from live PostgreSQL beyond lateness, and why. */
const DECLARED: Readonly<
  Record<
    number,
    {
      readonly why: string;
      readonly answers: ReadonlyArray<Answer | null>;
      readonly state?: string;
    }
  >
> = {
  // Two waiters granted together create one name: PostgreSQL's loser is 23505 (its catalog row
  // waits on the winner's), next/'s later one 42P07; and which one wins is a race in PostgreSQL.
  0: { why: LIVE_CONCURRENT_CREATORS.id, answers: ["42703", "ok [] []", "42P07"] },
  3: { why: LIVE_CONCURRENT_CREATORS.id, answers: ["ok [] []", "ok [] []", "42P07"] },
  26: { why: LIVE_CONCURRENT_CREATORS.id, answers: ["ok [] []", "42P07"] },
  // A waiter behind one PostgreSQL ran at once decides on its turn, after A (#69 r9 review P1 1):
  // A dropped u, so the CREATE TABLE u AS creates it (the serial order "A, then the waiters");
  // PostgreSQL ran it before A's commit, while u stood (42P07).
  64: {
    why: WAITING_WRITE_RUNS_AFTER_HOLDER.id,
    answers: ["ok [] []", "ok [] []", "ok [] []"],
    state:
      'ok ["id","k","v"] [[1,1,"a"],[2,2,"a"],[3,3,"a"],[4,4,"a"]]\nok [] []\nok ["n"] [[0]]\nu,spare,t_k,t_k_0',
  },
  // Two DROP TRIGGERs upgrade compatible locks: PostgreSQL detects a deadlock (40P01); next/'s
  // turns serialize them, and the later finds no trigger (42704).
  6: { why: LIVE_LOCK_UPGRADE_DEADLOCK.id, answers: ["ok [] []", "42704", "42704"] },
  20: { why: LIVE_LOCK_UPGRADE_DEADLOCK.id, answers: ["ok [] []", "42704"] },
  // A prepared statement whose plan A's change invalidated: PostgreSQL releases its locks to plan
  // again, and a conflicting waiter behind it goes first; next/ keeps its place.
  5: { why: LIVE_PREPARED_REPLAN_ORDER.id, answers: ['ok ["d"] [[2]]', "ok [] []"] },
  8: { why: LIVE_PREPARED_REPLAN_ORDER.id, answers: ["ok [] []", "ok [] []", "ok [] []"] },
  18: {
    why: LIVE_PREPARED_REPLAN_ORDER.id,
    answers: ['ok ["id","k","v","w"] [[1,1,"a",null]]', "ok [] []", "ok [] []"],
    state: 'ok ["id","k","v"] [[2,2,"a"],[3,3,"a"],[4,4,"a"]]\nok [] []\nok ["n"] [[0]]\n',
  },
  23: {
    why: LIVE_PREPARED_REPLAN_ORDER.id,
    answers: ['ok ["id","k","v","w"] [[201,201,"a",null]]', "ok [] []"],
    state:
      'ok ["id","k","v"] [[1,1,"a"],[2,2,"a"],[3,3,"a"],[4,4,"a"],[201,201,"a"]]\nok [] []\nok ["n"] [[0]]\nspare',
  },
  // DROP TRIGGER locks t AccessShare, then AccessExclusive: an INSERT queued behind it is granted
  // with its first lock and runs first, firing the trigger; next/ runs the DROP first.
  7: {
    why: LIVE_LOCK_UPGRADE_ORDER.id,
    answers: ["ok [] []", "ok [] []"],
    state:
      'ok ["id","k","v"] [[1,1,"a"],[2,2,"a"],[3,3,"a"],[4,4,"a"],[202,202,"a"]]\nok [] []\nok ["n"] [[0]]\nspare',
  },
};

/** What a waiter may change the catalog object of (creates, drops, alters), and every name. */
const changed = (h: History, i: number): string[] => {
  const w = h.waiters[i];
  if (w === undefined) return [];
  return steps(w, i).flatMap((step) =>
    "create" in step
      ? [step.create]
      : "trigger" in step
        ? ["t"]
        : step.mode === "AS" || step.mode === "RS" || step.mode === "RX"
          ? []
          : [step.lock],
  );
};
const named = (h: History, i: number): string[] => {
  const w = h.waiters[i];
  if (w === undefined) return [];
  return steps(w, i).map((step) =>
    "create" in step ? step.create : "trigger" in step ? "t" : step.lock,
  );
};

/**
 * Whether next/ may answer waiter i later than live PostgreSQL: PostgreSQL ran it at once (it was
 * served while A was open), or it names what such an earlier waiter changed.
 */
function mayBeLate(h: History, live: Outcome, i: number, ran: ReadonlySet<string>): boolean {
  if ((live.answers[i] ?? "").startsWith("ok ")) return true;
  return named(h, i).some((name) => ran.has(name));
}

for (const [n, entry] of ENTRIES.entries())
  it(`history ${String(n)} answers as live PostgreSQL 18.3 did`, async () => {
    const h = entry.h;
    const live = entry.outcomes[0];
    if (live === undefined) throw new Error("no outcome");
    const context = `${String(n)} ${JSON.stringify(h)}`;
    // Cancelled while it waited there; one PostgreSQL finished first is not cancelled.
    const cancelled = new Set(
      h.waiters.flatMap((w, i) => (w.cancel && live.answers[i] === "57014" ? [i] : [])),
    );
    const actual = await minnow(h, cancelled);
    const declared = DECLARED[n];
    const answers = live.answers.map((a, i) => (cancelled.has(i) ? null : a));
    expect(actual.answers, `${context}: answers${declared ? ` (${declared.why})` : ""}`).toEqual(
      declared?.answers ?? answers,
    );
    expect(actual.state, `${context}: t, the probe INSERT, audit and the names`).toBe(
      declared?.state ?? live.state,
    );
    if (declared !== undefined) return;
    // When: next/ is never earlier than PostgreSQL (but its DROP TRIGGER of no trigger), and later
    // only where the single writer turn makes it (SINGLE_WRITER_TURN_WAIT).
    const ran = new Set<string>();
    for (const [i] of h.waiters.entries()) {
      if (cancelled.has(i)) continue;
      const liveEarly = live.early[i] === true;
      const early = actual.early.has(i);
      const answer = live.answers[i] ?? "";
      if (early && !liveEarly)
        expect(
          h.waiters[i]?.verb === "drop trigger" && answer === "42704",
          `${context}: waiter ${String(i)} answered while A was open, PostgreSQL's only after`,
        ).toBe(true);
      if (liveEarly && !early) {
        expect(
          mayBeLate(h, live, i, ran),
          `${context}: waiter ${String(i)} answered after A, PostgreSQL's while A was open (${SINGLE_WRITER_TURN_WAIT.id})`,
        ).toBe(true);
        for (const name of changed(h, i)) ran.add(name);
      }
    }
  });

it("records every history once, and declares only histories it has", () => {
  const seen = new Set(ENTRIES.map((e) => JSON.stringify(e.h)));
  expect(seen.size).toBe(ENTRIES.length);
  for (const n of Object.keys(DECLARED)) expect(ENTRIES[Number(n)], n).toBeDefined();
});
