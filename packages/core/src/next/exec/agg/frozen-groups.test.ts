/**
 * Frozen membership uses SQL equality and never creates a group after spill mode begins.
 *
 * Law: PostgreSQL's GROUP BY puts two rows in one group exactly when their keys are not distinct,
 * whatever the values and however a batch stores them. A row whose group a frozen pass holds must
 * find it: a miss spills the row, and the group comes out twice.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, FROZEN_GROUPS_REACH } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import { Governor } from "../../memory/governor.js";
import type { PhysicalType } from "../../types.js";
import { batchesOf, INT, DBL, TEXT, BIG, NUM, type Row, type Value } from "../join-fixtures.js";
import { GroupTable } from "./groups.js";
import { HashWorkspace } from "./hash-workspace.js";
import { FrozenGroups } from "./frozen-groups.js";

const TIMESTAMP: PhysicalType = { kind: "timestamp", zoned: true };
const TWO31 = 2n ** 31n;
const TWO32 = 2n ** 32n;
const SAFE = BigInt(Number.MAX_SAFE_INTEGER);

/** Ways to spread distinct 64-bit integers: the word each half has, its sign, and its size. */
const SPREADS = {
  small: (k: bigint) => k,
  negative: (k: bigint) => -k * 37n,
  "low word past 2^31": (k: bigint) => TWO31 - 700n + k,
  "epoch milliseconds": (k: bigint) => 1_700_000_000_000n + k * 1_234_567n,
  "past 2^53": (k: bigint) => 2n ** 60n + k * 2_147_483_659n,
  "below -2^53": (k: bigint) => -(2n ** 61n) - k * 2_147_483_659n,
} as const;
type Spread = keyof typeof SPREADS;
const spreads = Object.keys(SPREADS) as Spread[];
const exact = (spread: Spread) => spread === "past 2^53" || spread === "below -2^53";

/** The k-th distinct value of `type`. */
function valueOf(type: PhysicalType, spread: Spread, k: number): Value {
  const wide = SPREADS[spread](BigInt(k));
  switch (type.kind) {
    case "text":
      return `key-${String(wide)}`;
    case "int32":
      return Number(BigInt.asIntN(32, wide * 5n));
    case "float64":
      return Number(wide % TWO32) / 8;
    case "decimal":
      return wide % 1_000_000_000_000n;
    default:
      return wide;
  }
}

it.each(seedsFor("aggregate-frozen-groups", [0xb4b3, 0xb4b4]))(
  "finds only resident groups across encodings, selections and growth (seed %i)",
  async (seed) => {
    const reach = createReach("hybrid frozen membership", FROZEN_GROUPS_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 1500, max: 3500 }),
        fc.shuffledSubarray(spreads, { minLength: spreads.length }),
        fc.boolean(),
        async (count, order, safeFirst) => {
          reach.beginHistory();
          const families = [
            [INT],
            [DBL],
            [TEXT],
            [NUM],
            [INT, TEXT, DBL],
            ...order.flatMap((): PhysicalType[][] => [[BIG]]),
            [TIMESTAMP],
            [BIG, TIMESTAMP],
          ];
          for (const [at, types] of families.entries()) {
            const spread = order[at % order.length] ?? "small";
            const gov = new Governor(256 << 20),
              grant = await gov.admit({ label: "hash", minimumBytes: 1 << 20, spillable: true }),
              workspace = new HashWorkspace(grant, 1 << 20),
              table = new GroupTable(types, workspace),
              gids = new Int32Array(2048),
              expected: number[] = [];
            let frozen: FrozenGroups | null = null;
            const row = (k: number): Row =>
              types.map((t) => (k % 97 === 0 ? null : valueOf(t, spread, k)));
            const rows = Array.from({ length: count }, (_, k) => row(k));
            /** The same rows as safe numbers or as exact 64-bit words: one key either way. */
            const stored = (listed: readonly Row[], safe: boolean) => [
              ...batchesOf(types, listed, {
                batchRows: 512,
                skip: 3,
                dictionary: true,
                int64: safe && !exact(spread) ? "safe" : "int64",
              }),
            ];
            try {
              const built = stored(rows, safeFirst);
              for (const batch of built) {
                expect(
                  await workspace.prepare(
                    workspace.used +
                      table.growthBytes(batch.columns, batch.selection?.count ?? batch.length),
                  ),
                ).toBe(true);
                table.assign(batch.columns, batch.length, batch.selection, gids);
                for (let k = 0; k < (batch.selection?.count ?? batch.length); k++)
                  expected.push(gids[batch.selection?.rows[k] ?? k] ?? -1);
              }
              reach.reach("growth funded");
              // Freeze uses already-admitted room, never a synchronous grant expansion.
              expect(await workspace.prepare(workspace.used + 32 * 1024 * 1024)).toBe(true);
              frozen = new FrozenGroups(workspace, table.groupCount);
              frozen.build(table, () => undefined);
              for (const safe of [safeFirst, !safeFirst]) {
                const found: number[] = [];
                for (const batch of stored(rows, safe)) {
                  frozen.encode(batch, batch.columns);
                  for (let k = 0; k < (batch.selection?.count ?? batch.length); k++)
                    found.push(frozen.find(k));
                }
                expect(found, `${spread}, ${safe ? "safe numbers" : "words"}`).toEqual(expected);
                if (types.some(({ kind }) => kind === "int64" || kind === "timestamp")) {
                  reach.reach(`64-bit keys ${spread}`);
                  if (safe !== safeFirst && !exact(spread))
                    reach.reach("64-bit keys found in the other representation");
                }
              }
              reach.reach("resident");
              reach.reach("selection");
              reach.reach("dictionary");
              // New keys, and for 64-bit ones those that share a word with a group.
              const resident = new Set(rows.map((values) => values.join()));
              const absent = Array.from({ length: 200 }, (_, k) => row(count + k)).filter(
                (values) => values[0] !== null,
              );
              for (const values of rows.slice(1, 90))
                for (const shift of [TWO31, TWO32, -TWO32])
                  absent.push(values.map((v) => (typeof v === "bigint" ? v + shift : v)));
              const probes = absent.filter(
                (values) =>
                  !resident.has(values.join()) &&
                  (exact(spread) ||
                    values.every((v) => typeof v !== "bigint" || (v <= SAFE && v >= -SAFE))),
              );
              expect(probes.length).toBeGreaterThan(100);
              for (const safe of [true, false])
                for (const batch of stored(probes, safe)) {
                  frozen.encode(batch, batch.columns);
                  for (let k = 0; k < (batch.selection?.count ?? batch.length); k++)
                    expect(frozen.find(k)).toBe(-1);
                }
              reach.reach("new group");
              reach.reach("all key families");
            } finally {
              frozen?.close();
              table.close();
              workspace.close();
              grant.close();
            }
            expect(gov.usedBytes).toBe(0);
            reach.reach("released");
          }
        },
      ),
      { seed, numRuns: 5 },
    );
    reach.assertReached();
  },
);
