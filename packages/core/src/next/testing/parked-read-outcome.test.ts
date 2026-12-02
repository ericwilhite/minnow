/**
 * A cancelled statement's outcome does not wait for a read in flight; its memory does (#83 round
 * 3 review). Each case parks one read of a statement, cancels the statement with the caller's
 * reason, closes the owner, and only then releases the read.
 *
 * Generated over the parked read's kind (plan scan chunk open and physical backend read, late
 * fetch payload in memory and at the backend, range cursor sizing and execution, indexed row
 * read, ON CONFLICT point fetch, dictionary probe, FTS scan, prefix image, command check, the
 * source scans of INSERT … SELECT, UPDATE … FROM, DELETE … IN (SELECT …) and INSERT … SELECT … ON
 * CONFLICT, a CREATE INDEX backfill, and the spill reads of sort, hash join and grouped
 * aggregate), the consumer (ordinary or live, where a read can be live), autocommit or an
 * explicit transaction for writes, and the abort reason (a unique Error or the primitive 17).
 * Every kind is pinned once, ordinary and autocommit.
 *
 * Findings it pins (review83-r3 REVIEW.md):
 * - P1: the owner closed with 34.3 MB (INSERT … SELECT) to 51.7 MB (UPDATE … FROM) charged after
 *   a cancelled write that reads, in autocommit and in a transaction: those runs left out
 *   `Run.cleaned`.
 * - P1: `executed` stayed pending through 2,000 turns while a physical scan read
 *   (`FileStoreSession.readDataInto`), an indexed row read, a point fetch, a dictionary probe or
 *   a range cursor read was parked.
 *
 * Law: the lead's ruling on #83. A cancelled run's outcome (`Execution.executed`, `Run.done`, and
 * through the owner the client's request) rejects promptly with the caller's reason, whatever
 * read it waits on. Retirement waits for the read: `Execution.settled()`, `Run.cleaned` and the
 * owner's close settle only once every byte the run charged is back (memory/governor.ts rule 8,
 * "Close returns every holding"). A cancelled write leaves the original rows.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, PARKED_READ_OUTCOME_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import {
  kindSpec,
  originalData,
  PARKED_READ_KIND_NAMES,
  runParkedReadCase,
  type ParkedReadCase,
} from "./parked-read-outcome.test-support.js";

const reach = createReach("next-parked-read-outcome", PARKED_READ_OUTCOME_REACH);
afterAll(() => reach.assertReached());

const caseArbitrary: fc.Arbitrary<ParkedReadCase> = fc
  .record({
    kind: fc.constantFrom(...PARKED_READ_KIND_NAMES),
    live: fc.boolean(),
    transaction: fc.boolean(),
    reason: fc.constantFrom("error" as const, "primitive" as const),
  })
  .map(({ kind, live, transaction, reason }) => {
    const spec = kindSpec(kind);
    return {
      kind,
      consumer: spec.live && live ? "live" : "ordinary",
      transaction: spec.write && transaction,
      reason,
    };
  });

const pinned: Array<[ParkedReadCase]> = PARKED_READ_KIND_NAMES.map((kind) => [
  { kind, consumer: "ordinary", transaction: false, reason: "error" },
]);

/** A run's outcome carries the reason as itself or as the cause of a cancellation error. */
function carries(error: unknown, reason: unknown): boolean {
  return error === reason || (error instanceof Error && error.cause === reason);
}

async function check(testCase: ParkedReadCase): Promise<void> {
  reach.beginHistory();
  const spec = kindSpec(testCase.kind);
  const label = JSON.stringify(testCase);
  const reason = testCase.reason === "error" ? new Error(`caller of ${label}`) : 17;
  const seen = await runParkedReadCase(testCase, reason);
  expect(seen.parked, `${label}: reached the read`).toBe(true);
  expect(seen.executions, `${label}: executions running at the read`).toBe(spec.executions);
  // The outcome, while the read is parked.
  expect(seen.executedWhileParked, `${label}: executed rejected while parked`).toBe(
    seen.executions,
  );
  expect(
    seen.executedCauses.map((cause) => cause === reason),
    `${label}: executed carries the caller's reason`,
  ).toEqual(Array.from({ length: seen.executions }, () => true));
  // Every run, with an execution or not (a native command's, a DDL's): before its commit, the
  // outcome is the caller's (#83 round 4 review, P1: the native writes and the index backfill,
  // with no execution at the read, kept their run and the connected request pending).
  expect(seen.doneWhileParked, `${label}: Run.done rejected while parked`).toBe("rejected");
  if (seen.clientWhileParked !== null)
    expect(seen.clientWhileParked, `${label}: the request rejected while parked`).toBe("rejected");
  reach.reach("outcome rejected while parked");
  if (seen.executions === 0) reach.reach("no execution at the parked read");
  expect(seen.runs, `${label}: the statement's run`).toBeGreaterThan(0);
  for (const error of seen.doneErrors)
    expect(carries(error, reason), `${label}: Run.done carries the caller's reason`).toBe(true);
  // Retirement waits for the read.
  expect(seen.earlyClosed, `${label}: owner close resolved while the read was parked`).toBe(false);
  expect(seen.earlySettled, `${label}: settled() resolved while the read was parked`).toBe(0);
  expect(seen.earlyCleaned, `${label}: Run.cleaned resolved while the read was parked`).toBe(0);
  expect(seen.atSettled, `${label}: query grants at settled()`).toEqual(
    Array.from({ length: seen.executions }, () => 0),
  );
  expect(seen.atCleaned, `${label}: query grants at Run.cleaned`).toEqual(
    Array.from({ length: seen.runs }, () => 0),
  );
  expect(seen.atClose, `${label}: governor at owner close`).toBe(0);
  reach.reach("retired at zero after release");
  if (spec.write) {
    expect(seen.data, `${label}: data after reopen`).toEqual(originalData(testCase.kind));
    reach.reach("original data after reopen");
    reach.reach(testCase.transaction ? "explicit transaction write" : "autocommit write");
  }
  reach.reach(testCase.consumer === "live" ? "live consumer" : "ordinary consumer");
  reach.reach(testCase.reason === "error" ? "error reason" : "primitive reason");
  reach.reach(`parked ${testCase.kind}`);
}

for (const seed of seedsFor("next-parked-read-outcome", [0x83c1, 0x83c2]))
  it(`a cancelled run's outcome leaves its parked read; its memory waits seed=${String(seed)}`, async () => {
    await fc.assert(fc.asyncProperty(caseArbitrary, check), {
      seed,
      examples: pinned,
      numRuns: pinned.length + 8,
    });
  }, 120000);
