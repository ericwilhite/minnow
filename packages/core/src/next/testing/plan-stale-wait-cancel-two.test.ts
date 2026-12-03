/**
 * The first of two blockers ahead of a DROP TRIGGER is cancelled; the second still blocks it
 * (#69 r8 review P1 3: the queue took every surviving waiter out and put it back, the DROP TRIGGER
 * passed the second ALTER, answered 42704 while A was open, and the trigger A committed survived).
 *
 * Law: live PostgreSQL 18.3 (the review's cancel-two-blockers.jsonl, recorded with blockers
 * observed through `pg_blocking_pids`): A creates trigger t_bump; B `ALTER TABLE t DROP COLUMN v`
 * and C `ALTER TABLE t ADD COLUMN …` wait for A; D `DROP TRIGGER t_bump ON t` waits behind them. B
 * is cancelled. D still waits (behind C). On COMMIT, C and D are served and a probe INSERT leaves
 * audit at 0; on ROLLBACK, D is 42704 (no trigger), audit 0. PostgreSQL keeps a waiter's queue
 * place when one ahead of it is cancelled (lock.c's wait queue).
 */
import { expect, it } from "vitest";
import { ddl, minnow, tx } from "./plan-stale-wait.test-support.js";

for (const end of ["COMMIT", "ROLLBACK"] as const)
  it(`keeps a DROP TRIGGER behind the blocker left when the first is cancelled (${end})`, async () => {
    const h = tx("add trigger", end, [
      { ...ddl("drop column"), cancel: true },
      ddl("add column"),
      ddl("drop trigger"),
    ]);
    const actual = await minnow(h, new Set([0]));
    expect(actual.cancelledWaiting.has(0), "B cancelled while it waited").toBe(true);
    // D answered only after A ended, as PostgreSQL's (it waits behind C there).
    expect(actual.early.has(2), "the DROP TRIGGER answered while A was open").toBe(false);
    expect(actual.answers[1], "C").toBe("ok [] []");
    expect(actual.answers[2], "D").toBe(end === "COMMIT" ? "ok [] []" : "42704");
    // The probe INSERT fires no trigger: audit 0 at either end.
    expect(actual.state.split("\n")[2], "audit after the probe INSERT").toBe('ok ["n"] [[0]]');
  });
