/**
 * The interaction-plan simulator with UNIQUE and foreign-key constraints, schema changes on
 * populated tables, full-text search, and commit bursts, over every 1.0 storage backend. Split
 * from interaction-simulator.test.ts so its seeds run in parallel with the other suites; replay
 * a seed with MINNOW_SEED.
 */
import { afterAll, describe, expect, it, vi } from "vitest";
import type { StoreKind } from "./differential-harness.js";
import {
  generateInteractionPlan,
  runInteractionPlan,
  type InteractionReachState,
} from "./interaction-simulator.js";
import { createNextInteractionDriver } from "./next-driver.js";
import { createReach } from "./reach.js";
import { seedsFor } from "./seeds.js";

vi.setConfig({ testTimeout: process.env.MINNOW_COVERAGE_RUN === "1" ? 300_000 : 240_000 });

/**
 * The states this campaign's seeds must reach on every store: the base campaign's, refused unique
 * values, schema changes on populated tables, and lookups the secondary index answered.
 */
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

const stores: ReadonlyArray<{ name: StoreKind }> = [
  { name: "memory" },
  { name: "indexeddb" },
  { name: "opfs" },
];

/**
 * fake-indexeddb runs these plans several times slower than the other stores, and Vitest runs one
 * file's tests in sequence, so IndexedDB's seeds alternate with
 * interaction-simulator-schema-indexeddb.test.ts: this file runs the even-indexed ones. A seed
 * chosen with MINNOW_SEED is index 0, so it runs here on every store.
 */
const schemaSeeds = seedsFor("interaction-simulator-schema", [0x5c4e, 0xd00d]);
const seedsOver = (name: string): number[] =>
  name === "indexeddb" ? schemaSeeds.filter((_, index) => index % 2 === 0) : schemaSeeds;

describe.each(stores)(
  "interaction simulator with constraints and schema changes over $name",
  ({ name }) => {
    const reach = createReach(`interaction-simulator-schema over ${name}`, DECLARED_REACH);
    afterAll(() => {
      reach.assertReached();
    });
    it.each(seedsOver(name))("seed %i", async (seed) => {
      const driver = await createNextInteractionDriver(name, { crashes: true });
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
  },
);
