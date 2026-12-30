/**
 * The odd-indexed seeds of the constraints-and-schema simulator suite over IndexedDB. They run in
 * a file of their own so Vitest runs them beside interaction-simulator-schema.test.ts, which runs
 * the even-indexed ones and the other stores; the plan, the driver, and the assertions are the
 * same there. Replay a seed with MINNOW_SEED (it then runs in the main schema file).
 */
import { afterAll, describe, expect, it, vi } from "vitest";
import {
  generateInteractionPlan,
  runInteractionPlan,
  type InteractionReachState,
} from "./interaction-simulator.js";
import { createNextInteractionDriver } from "./next-driver.js";
import { createReach } from "./reach.js";
import { seedsFor } from "./seeds.js";

vi.setConfig({ testTimeout: process.env.MINNOW_COVERAGE_RUN === "1" ? 300_000 : 240_000 });

const DECLARED_REACH = [
  "update-matched",
  "delete-matched",
  "write-refused",
  "limit-truncated",
  "rollback-discarded",
  "concurrent-read",
  "fault-landed",
  "fault-discarded",
  "fault-no-effect",
  "fault-unknown-landed",
  "reopen-with-rows",
  "unique-refused",
  "alter-populated",
  "index-lookup-rows",
] as const satisfies readonly InteractionReachState[];

// The defaults must match interaction-simulator-schema.test.ts.
const suite = "interaction-simulator-schema";
const oddSeeds = seedsFor(suite, [0x5c4e, 0xd00d]).filter((_, index) => index % 2 === 1);

describe("interaction simulator with constraints and schema changes over 'indexeddb' (odd seeds)", () => {
  if (oddSeeds.length === 0) {
    it.skip("has no odd-indexed seed when MINNOW_SEED picks one", () => undefined);
    return;
  }
  const reach = createReach(
    "interaction-simulator-schema over indexeddb (odd seeds)",
    DECLARED_REACH,
  );
  afterAll(() => {
    reach.assertReached();
  });
  it.each(oddSeeds)("seed %i", async (seed) => {
    const driver = await createNextInteractionDriver("indexeddb", { crashes: true });
    try {
      const plan = generateInteractionPlan(seed, {
        length: 200,
        connections: 3,
        tables: 3,
        keySpace: 16,
        constraints: true,
        schemaChanges: true,
        fullText: true,
        burstCommits: 60,
        faultsDuringCompaction: true,
        dropColumnTakesOwnObjects: true,
      });
      const result = await runInteractionPlan(plan, driver);
      expect(result.interactions).toBe(plan.interactions.length);
      expect(result.acceptedWrites).toBeGreaterThan(20);
      expect(result.expectedFailures).toBeGreaterThan(0);
      expect(result.rejectedConflicts).toBe(0);
      expect(result.burstCommits).toBeGreaterThanOrEqual(30);
      expect(result.indexPathQueries).toBeGreaterThan(0);
      reach.recordHistory(result.reached);
    } finally {
      await driver.close();
    }
  });
});
