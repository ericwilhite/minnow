/**
 * The interaction-plan simulator with primary-key changes, retired keys, and self-references,
 * over every 1.0 storage backend. Split from interaction-simulator.test.ts so its seeds run in
 * parallel with the other suites; replay a seed with MINNOW_SEED.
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

/** The states this campaign's seeds must reach on every store: the base campaign's and rekeys'. */
const DECLARED_REACH = [
  "update-matched",
  "delete-matched",
  "write-refused",
  "limit-truncated",
  "rollback-discarded",
  "concurrent-read",
  "fault-landed",
  "fault-discarded",
  "reopen-with-rows",
  "rekey-moved",
  "rekey-refused",
  "retired-key-read",
] as const satisfies readonly InteractionReachState[];

const stores: ReadonlyArray<{ name: StoreKind }> = [
  { name: "memory" },
  { name: "indexeddb" },
  { name: "opfs" },
];

/** With unique columns, whose upserts name the primary key beside another arbiter. */
const campaigns = [
  {
    constraints: false,
    seeds: seedsFor("interaction-simulator-rekeying", [0x4e4b, 0xbeef]),
    reached: DECLARED_REACH,
  },
  {
    constraints: true,
    seeds: seedsFor("interaction-simulator-rekeying-constraints", [4, 14]),
    reached: [...DECLARED_REACH, "retired-key-proposed"],
  },
] as const;

const cases = stores.flatMap(({ name }) => campaigns.map((campaign) => ({ name, ...campaign })));

describe.each(cases)(
  "interaction simulator with rekeying over $name, constraints $constraints",
  ({ name, constraints, seeds, reached }) => {
    const reach = createReach<InteractionReachState>(
      `rekeying simulator over ${name}, constraints ${String(constraints)}`,
      reached,
    );
    afterAll(() => {
      reach.assertReached();
    });
    it.each(seeds)("seed %i", async (seed) => {
      const driver = await createNextInteractionDriver(name);
      try {
        const plan = generateInteractionPlan(seed, {
          length: 200,
          connections: 3,
          tables: 2,
          keySpace: 16,
          rekeying: true,
          constraints,
        });
        expect(plan.interactions.some((interaction) => interaction.kind === "rekey")).toBe(true);
        const result = await runInteractionPlan(plan, driver);
        expect(result.interactions).toBe(plan.interactions.length);
        expect(result.acceptedWrites).toBeGreaterThan(20);
        expect(result.rejectedConflicts).toBe(0);
        reach.recordHistory(result.reached);
      } finally {
        await driver.close();
      }
    });
  },
);
