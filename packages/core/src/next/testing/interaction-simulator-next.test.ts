/**
 * The interaction-plan simulator's generated plans, shadow model and judgments over Minnow,
 * through the public owner path (simulator-driver.ts). Every plan must run to the end with no
 * skipped or gap-stopped interactions. Replay a seed with MINNOW_SEED.
 */
import { afterAll, describe, expect, it } from "vitest";
import {
  generateInteractionPlan,
  runInteractionPlan,
  type InteractionPlan,
  type InteractionPlanOptions,
  type InteractionReachState,
} from "../../testing/interaction-simulator.js";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { createNextDriver } from "./simulator-driver.js";

const COMMON: readonly InteractionReachState[] = [
  "update-matched",
  "delete-matched",
  "write-refused",
  "limit-truncated",
  "rollback-discarded",
  "concurrent-read",
  "reopen-with-rows",
  "read-bypassed-queued-write",
];
/**
 * The states each family's seeds must reach; faults, crashes and index-path explains do not run
 * here. Rekeying plans run without key forwards (the driver's `keyForwarding: false`), so a
 * retired key reads nothing; testing/interaction-simulator-rekeying.test.ts runs them with forwards.
 */
const DECLARED: Readonly<Record<string, readonly InteractionReachState[]>> = {
  base: COMMON,
  constraints: [...COMMON, "unique-refused"],
  rekeying: [...COMMON, "rekey-moved", "rekey-refused", "retired-key-read"],
  "schema changes": [...COMMON, "alter-populated"],
  "full text": COMMON,
};

const SETS: ReadonlyArray<[string, InteractionPlanOptions, readonly number[]]> = [
  [
    "base",
    { length: 120, connections: 3, tables: 2, keySpace: 16 },
    seedsFor("interaction-simulator-next-base", [1, 2, 3, 4]),
  ],
  [
    "constraints",
    { length: 120, connections: 3, tables: 3, keySpace: 16, constraints: true },
    seedsFor("interaction-simulator-next-constraints", [1, 2, 3, 4]),
  ],
  [
    "rekeying",
    { length: 120, connections: 3, tables: 2, keySpace: 16, rekeying: true },
    seedsFor("interaction-simulator-next-rekeying", [1, 2, 3, 4]),
  ],
  [
    "schema changes",
    {
      length: 120,
      connections: 2,
      tables: 2,
      keySpace: 16,
      schemaChanges: true,
      dropColumnTakesOwnObjects: true,
    },
    seedsFor("interaction-simulator-next-schema", [1, 2, 3, 4]),
  ],
  [
    "full text",
    { length: 80, connections: 2, tables: 2, keySpace: 16, fullText: true },
    seedsFor("interaction-simulator-next-full-text", [1, 2, 3, 4]),
  ],
];
describe.each(SETS)("interaction simulator: %s", (name, options, seeds) => {
  const reach = createReach(`interaction simulator over next/: ${name}`, DECLARED[name] ?? []);
  afterAll(() => {
    if (process.env.MINNOW_SEED === undefined) reach.assertReached();
  });
  it.each(seeds)(
    "seed %i",
    async (seed) => {
      const plan = generateInteractionPlan(seed, options);
      const driver = await createNextDriver({ transactionIdleTimeoutMs: 2000 });
      try {
        const result = await runInteractionPlan(plan, driver);
        reach.recordHistory(result.reached);
        expect(result.gapsSkipped ?? {}).toEqual({});
        expect(result.stoppedByGap).toBeUndefined();
        expect(result.interactions).toBe(plan.interactions.length);
      } finally {
        await driver.close();
      }
    },
    120_000,
  );
});

/**
 * Both foreign-key sides, pinned (the generated plans rarely delete a RESTRICT-referenced parent):
 * an insert naming no parent is refused as the referencing side, and a delete of a referenced
 * parent as the referenced side. Each must be judged by its own side (PostgreSQL's 23503 "is not
 * present in table" vs "is still referenced from table"; Minnow's typed `problem`).
 */
it("judges each foreign-key side by its own refusal (pinned plan)", async () => {
  const parent = { name: "p", columns: [{ name: "c0", type: "integer" as const, nullable: true }] };
  const child = {
    name: "c",
    columns: [
      {
        name: "f",
        type: "integer" as const,
        nullable: true,
        references: { table: "p", onDelete: "restrict" as const },
      },
    ],
  };
  const plan: InteractionPlan = {
    version: 1,
    seed: 0,
    connections: 1,
    interactions: [
      { kind: "createTable", connection: 0, table: parent, expectExisting: false },
      { kind: "createTable", connection: 0, table: child, expectExisting: false },
      { kind: "insert", connection: 0, table: "p", rows: [{ id: 1, c0: 1 }], viaParameters: false },
      { kind: "insert", connection: 0, table: "c", rows: [{ id: 1, f: 1 }], viaParameters: false },
      // The referencing side: no parent row 9.
      { kind: "insert", connection: 0, table: "c", rows: [{ id: 2, f: 9 }], viaParameters: true },
      // The referenced side: child 1 still references parent 1 under RESTRICT.
      {
        kind: "delete",
        connection: 0,
        table: "p",
        predicate: { kind: "compare", column: "id", op: "=", value: 1 },
      },
    ],
  };
  const driver = await createNextDriver();
  const result = await runInteractionPlan(plan, driver);
  expect(result.interactions).toBe(plan.interactions.length);
  expect(result.reached).toContain("write-refused");
});
