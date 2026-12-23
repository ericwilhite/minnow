/** A denied speculative key resize must split before any aggregate transition. */
import fc from "fast-check";
import { afterEach, expect, it, vi } from "vitest";
import { seedsFor } from "../../../testing/seeds.js";
import { createReach, BYTE_GROWTH_REACH } from "../../../testing/reach.js";
import { Governor } from "../../memory/governor.js";
import { MemorySpillService } from "../../spill/memory-spill.js";
import { ArraySource, CollectSink } from "../join-fixtures.js";
import { OutputArena } from "../kernels/vectors.js";
import { drive } from "../pipeline.js";
import { HybridAggregateOperator } from "./hybrid.js";
import { HashWorkspace, HashHeadroomError } from "./hash-workspace.js";
import { GroupValues } from "./values.js";
import { TEXT, I64, texts, dictionary } from "../kernels/test-support.js";
import type { Batch } from "../../vector/vector.js";
// eslint-disable-next-line @typescript-eslint/unbound-method -- captured once; wrapper preserves receiver
const allocate = HashWorkspace.prototype.allocate;
afterEach(() => vi.restoreAllMocks());

it.each(seedsFor("hash-byte-transition", [0xb7bd, 0xb7be]))(
  "retires incomplete keys and splits before transitions seed%i",
  async (seed) => {
    const reach = createReach("byte transition peak", BYTE_GROWTH_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 4095, max: 810000 }),
        fc.integer({ min: 1, max: 16 }),
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        async (width, columns, encoded, selected, reverse) => {
          reach.beginHistory();
          const governor = new Governor(256 << 20),
            hashMinimum = 1 << 20;
          // Native fixture's complete I/O envelope: one wide tuple plus bounded
          // decode/writer/lookup copies. Production derives it from source bounds.
          const ioMinimum = Math.max(2 << 20, 8 * columns * (width + 32) + (1 << 20));
          const grant = await governor.admit({
            label: "hybrid",
            minimumBytes: hashMinimum + ioMinimum,
            spillable: true,
          });
          const extras = await governor.admitGroup({
            label: "growth",
            grants: [0, 1].map((i) => ({ label: String(i), minimumBytes: 0, spillable: true })),
          });
          const spill = new MemorySpillService(),
            sink = new CollectSink(),
            arena = new OutputArena(grant, 2048);
          const types = Array.from({ length: columns }, () => TEXT);
          let denials = 0;
          const allocation = vi
            .spyOn(HashWorkspace.prototype, "allocate")
            .mockImplementation(function (this: HashWorkspace, bytes: number) {
              try {
                return allocate.call(this, bytes);
              } catch (error) {
                if (error instanceof HashHeadroomError) denials++;
                throw error;
              }
            });
          const operator = new HybridAggregateOperator(
            {
              op: "aggregate",
              id: 2,
              input: { op: "values", id: 1, output: [], rows: [] },
              output: [],
              groupBy: types.map((_, i) => i),
              groupingSets: null,
              aggregates: [
                {
                  fn: "count_star",
                  args: [],
                  type: I64,
                  filter: null,
                  distinct: false,
                  orderBy: [],
                },
              ],
            },
            { arena, input: types, params: { slots: [] } },
            { grant, extras, hashMinimum, ioMinimum, spill, queryId: 1 },
            sink,
          );
          try {
            const batches: Batch[] = [];
            // The first speculative step has no committed state. Later small input
            // proves its failed IDs/partial arrays were discarded before retrying.
            for (const prefix of [false, true]) {
              const keys = types.map((_, c) => {
                const values = prefix
                  ? ["p" + String(c), null]
                  : ["x".repeat(width) + String(c), "z" + String(c)];
                const entries = texts(prefix ? ["p" + String(c), "q" + String(c)] : values);
                return encoded
                  ? dictionary(
                      entries,
                      selected ? [0, prefix ? null : 1, 0, 1] : [0, prefix ? null : 1],
                    )
                  : texts(selected ? [values[0] ?? null, values[1] ?? null, null, null] : values);
              });
              batches.push({
                columns: keys,
                length: selected ? 4 : 2,
                selection: selected
                  ? { rows: Uint16Array.from(reverse ? [1, 0] : [0, 1]), count: 2 }
                  : null,
              });
            }
            await drive(new ArraySource(batches), operator);
            expect(sink.rows).toHaveLength(4);
            expect(sink.rows.map((r) => Number(r[columns]))).toEqual([1, 1, 1, 1]);
            if (denials > 0) reach.reach("key denial split");
            if (width === 800000 && columns === 1 && !reverse) expect(denials).toBeGreaterThan(0);
            reach.reach("funded transition");
            reach.reach(encoded ? "dictionary" : "flat");
            reach.reach(columns === 1 ? "single key" : "compound keys");
            if (selected) reach.reach("selected");
            if (!reverse) reach.reach("large then small");
          } finally {
            allocation.mockRestore();
            operator.abort(new Error("cleanup"));
            await operator.closed;
            arena.close();
            for (const extra of extras) extra.close();
            grant.close();
            expect(governor.usedBytes).toBe(0);
            expect(spill.bytesInUse).toBe(0);
            reach.reach("zero");
          }
        },
      ),
      {
        seed,
        numRuns: 17, // Five fixed cases plus twelve generated cases.
        endOnFailure: true,
        examples: [
          [800000, 1, false, false, false],
          [800000, 3, true, false, false],
          [131071, 16, false, true, false],
          [65535, 3, true, true, true],
          [4095, 1, false, false, false],
        ],
      },
    );
    reach.assertReached();
  },
  120000,
);

it("bounds GroupValues varlen growthBytes tightly across overwrites and compaction", () => {
  let held = 0;
  let peak = 0;
  let limit = Number.POSITIVE_INFINITY;
  const charge = {
    allocate(bytes: number): boolean {
      if (held + bytes > limit) return false;
      held += bytes;
      if (held > peak) peak = held;
      return true;
    },
    free(bytes: number): void {
      held -= bytes;
    },
  };
  const values = new GroupValues(TEXT, charge);
  try {
    // Grow arena to > 2 MiB with 64 groups, then repeatedly overwrite with slightly larger strings
    // so dead bytes exceed 50% and trigger compaction into current capacity as well as doubling.
    const groups = 64;
    let width = 32;
    for (let round = 0; round < 10; round++) {
      const nextWidth = width + 400;
      const rows = Array.from(
        { length: groups },
        (_, i) => `${String(round)}-${String(i)}-${"a".repeat(nextWidth)}`,
      );
      const vec = texts(rows);
      const payload = rows.reduce((s, r) => s + r.length, 0);
      const before = held;
      const budget = values.growthBytes(groups, payload);
      // Must stay strictly below the old 4x overestimate once the arena is large.
      if (round >= 6) expect(budget).toBeLessThan(3.5 * Math.max(before, payload));
      limit = before + budget;
      peak = before;
      for (let i = 0; i < groups; i++) {
        if (round === 0) values.append(vec, i);
        else values.set(i, vec, i);
      }
      expect(peak - before, `round ${String(round)} peak exceeded growthBytes`).toBeLessThanOrEqual(
        budget,
      );
      width = nextWidth;
    }
    // Verify live values survived compaction and growth without corruption.
    const decoder = new TextDecoder();
    for (let i = 0; i < groups; i++) {
      const got = decoder.decode(values.bytes(i));
      expect(got).toBe(`9-${String(i)}-${"a".repeat(width)}`);
    }
    limit = Number.POSITIVE_INFINITY;
  } finally {
    values.close();
    expect(held).toBe(0);
  }
});
