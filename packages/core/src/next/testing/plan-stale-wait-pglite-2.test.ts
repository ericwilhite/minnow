/**
 * Part 2 of 2 of the plan-stale-wait PGlite campaign: its histories, oracle and reach are in
 * plan-stale-wait-pglite.test-support.ts; part 1 is plan-stale-wait-pglite.test.ts. The seeds are split between
 * the two files (each its own registry key, each seed with its reach asserted) so the test
 * sharder can place them apart: together they took 949 s under coverage, past the oldest-Node
 * shard's 30 minutes beside another long file (#69 r16 review P2).
 */
import fc from "fast-check";
import { it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import {
  checkHistory,
  freshPostgres,
  planStaleReach,
} from "./plan-stale-wait-pglite.test-support.js";
import {
  analysisHistory,
  grantedCreatorHistory,
  history,
  PINNED,
  quotedHistory,
  RELEASE_PINNED,
  releaseHistory,
} from "./plan-stale-wait.test-support.js";

for (const seed of seedsFor("next-plan-stale-wait-2", [0x69a2]))
  it(`writes arriving behind another writer answer as PostgreSQL's (seed ${String(seed)})`, async () => {
    const reach = planStaleReach();
    await freshPostgres();
    await fc.assert(
      fc.asyncProperty(history, (h) => checkHistory(h, reach)),
      // fast-check counts examples in numRuns. Reach needs the 500 generated histories too.
      { seed, numRuns: 500 + PINNED.length, examples: PINNED.map((h) => [h]) },
    );
    await fc.assert(
      fc.asyncProperty(grantedCreatorHistory, (h) => checkHistory(h, reach)),
      {
        seed,
        numRuns: 24,
      },
    );
    // Analysis against execution locks, and trigger reads at any depth (#69 r18 review P1-1–3):
    // here only, beside part 2's lighter generated run (scripts/test-durations.json).
    await fc.assert(
      fc.asyncProperty(analysisHistory, (h) => checkHistory(h, reach)),
      { seed, numRuns: 200 },
    );
    // PostgreSQL's analysis order against each relation's lock, and every way a lock ends; a DDL
    // behind the lock a trigger takes through a quoted column (#69 r19 review P1-1, P1-2, P2-3).
    await fc.assert(
      fc.asyncProperty(releaseHistory, (h) => checkHistory(h, reach)),
      { seed, numRuns: 200 + RELEASE_PINNED.length, examples: RELEASE_PINNED.map((h) => [h]) },
    );
    await fc.assert(
      fc.asyncProperty(quotedHistory, (h) => checkHistory(h, reach)),
      { seed, numRuns: 40 },
    );
    reach.reach.assertReached();
    reach.arms.assertReached();
    reach.analysis.assertReached();
    reach.release.assertReached();
  }, 1_800_000);
