/**
 * A replayed step's coarse bound (write/step-charge.ts `coarseLiveBound`, #70 round 16) is at least
 * what the step's precise bound (`liveStepBound`) and its exact charge (`stepCharge` +
 * `replayEntryBytes`) price, and at least what its rows allocate in the live memtable's chunks.
 *
 * Law: memtable rule 2 (write/memtable.ts): every buffer is charged before it exists, and replay
 * admits a step before it stores it (write/engine.ts `#replayRows`). A step that fits its coarse
 * bound runs at once on it, so the coarse bound must cover every term of the precise one: the
 * chunks' lazy arrays (`ColumnChunk.lazyBytes`, an int64 input's bitmap and widening), the arenas'
 * growth, each valid index's key delta growth and ordered-entry leaves, and the key batch. It is
 * coarse in the first two only (the lazy arrays at their most, an arena's growth at three times
 * what it wants); the others it computes as the precise bound does. Where it does not price a step
 * (not into the live chunks, input not flat, keys past the batch target) it is Infinity, and that
 * step takes the precise path.
 *
 * Generated over step shapes: column layouts (int32, int64 in either representation, text), NULLs
 * in the input and in the chunk, one or several indexes on fixed and varlen columns, invalid
 * indexes, live chunks and key deltas filled to any point, and values up to past 64 KiB.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import type { ColumnDef, TableDef } from "../access/catalog.js";
import { createReach, REPLAY_COARSE_BOUND_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import { need } from "./bytes.js";
import { Memtable } from "./memtable.js";
import {
  coarseLiveBound,
  coarseTable,
  liveStepBound,
  replayEntryBytes,
  stepCharge,
  type StepTable,
} from "./step-charge.js";
import { column, INT, ints, TEXT, texts } from "./test-support.js";

const BIGINT: PhysicalType = { kind: "int64" };
type Kind = "int" | "bigint" | "text";
const TYPES: Record<Kind, PhysicalType> = { int: INT, bigint: BIGINT, text: TEXT };

/** An int64 vector: safe integers, or (`wide`) the BigInt representation. */
function int64s(values: ReadonlyArray<number | null>, wide: boolean): FlatVector {
  const vector = ints(values, BIGINT);
  if (!wide || vector.data.layout !== "int64") return vector;
  return {
    ...vector,
    data: {
      layout: "int64",
      values: { repr: "int64", values: BigInt64Array.from(values, (v) => BigInt(v ?? 0)) },
    },
  };
}

interface Shape {
  readonly kinds: readonly Kind[];
  readonly indexes: ReadonlyArray<{
    readonly columns: readonly number[];
    readonly invalid: boolean;
  }>;
  /** Rows in the live memtable before the step; its key deltas' entries. */
  readonly filled: number;
  readonly deltaKeys: number;
  readonly from: number;
  readonly count: number;
  /** Value lengths: small, up to 4 KiB, or one past 64 KiB. */
  readonly lengths: readonly number[];
  readonly nulls: boolean;
  readonly filledNulls: boolean;
  readonly wide: boolean;
}

const shapes: fc.Arbitrary<Shape> = fc
  .record({
    kinds: fc.array(fc.constantFrom<Kind>("int", "bigint", "text", "text"), {
      minLength: 1,
      maxLength: 4,
    }),
    indexCount: fc.integer({ min: 0, max: 3 }),
    indexPicks: fc.array(fc.array(fc.nat(), { minLength: 1, maxLength: 2 }), {
      minLength: 3,
      maxLength: 3,
    }),
    invalid: fc.array(fc.boolean(), { minLength: 3, maxLength: 3 }),
    filled: fc.oneof(fc.integer({ min: 1, max: 64 }), fc.integer({ min: 1, max: 2047 })),
    deltaKeys: fc.oneof(
      fc.constant(0),
      fc.integer({ min: 1, max: 40 }),
      fc.integer({ min: 1, max: 3000 }),
    ),
    from: fc.integer({ min: 0, max: 8 }),
    count: fc.oneof(fc.integer({ min: 1, max: 40 }), fc.integer({ min: 1, max: 2100 })),
    length: fc.oneof(
      fc.integer({ min: 0, max: 64 }),
      fc.integer({ min: 0, max: 4096 }),
      fc.integer({ min: 64 * 1024 + 1, max: 300 * 1024 }),
    ),
    spread: fc.integer({ min: 0, max: 512 }),
    nulls: fc.boolean(),
    filledNulls: fc.boolean(),
    wide: fc.boolean(),
  })
  .map((r) => {
    const indexes = r.indexPicks.slice(0, r.indexCount).map((picks, i) => ({
      columns: [...new Set(picks.map((p) => p % r.kinds.length))],
      invalid: r.invalid[i] === true && i > 0,
    }));
    // A long value is one row's; the others stay small, so a step's keys may still fit a batch.
    const lengths = Array.from({ length: r.from + r.count }, (_, k) =>
      r.length > 64 * 1024
        ? k === r.from
          ? r.length
          : (k * 7) % 64
        : r.length + ((k * 7919) % (r.spread + 1)),
    );
    return { ...r, indexes, lengths };
  });

function vectorOf(
  kind: Kind,
  rows: number,
  s: Pick<Shape, "lengths" | "wide">,
  nulls: boolean,
  offset: number,
): Vector {
  const isNull = (k: number) => nulls && (k + offset) % 5 === 3;
  if (kind === "text")
    return texts(
      Array.from({ length: rows }, (_, k) =>
        isNull(k) ? null : String(k + offset).padEnd(s.lengths[k % s.lengths.length] ?? 0, "x"),
      ),
    );
  const values = Array.from({ length: rows }, (_, k) => (isNull(k) ? null : (k + offset) * 977));
  return kind === "bigint" ? int64s(values, s.wide) : ints(values, INT);
}

/** Records the most a charge held past its start. */
function counting() {
  let held = 0,
    peak = 0;
  return {
    charge: {
      allocate(bytes: number): boolean {
        held += bytes;
        peak = Math.max(peak, held);
        return true;
      },
      free(bytes: number): void {
        held -= bytes;
      },
    },
    mark(): void {
      peak = held;
    },
    peakFrom: (start: number) => peak - start,
    held: () => held,
  };
}

const reach = createReach("replay coarse bound", REPLAY_COARSE_BOUND_REACH);

for (const seed of seedsFor("next-step-charge-coarse", [0x7c01, 0x7c02, 0x7c03]))
  it(`a replay step's coarse bound covers its precise bound and its stored rows (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(shapes, (s) => {
        reach.beginHistory();
        const columns = s.kinds.map(
          (kind, id) => ({ ...column(`c${String(id)}`, TYPES[kind]), id }) as unknown as ColumnDef,
        );
        const indexes = s.indexes.map((index, i) => ({
          id: 100 + i,
          tableId: 1,
          columnIds: index.columns,
          unique: false,
          role: "secondary",
        }));
        const invalid = new Set(s.indexes.flatMap((index, i) => (index.invalid ? [100 + i] : [])));
        const def = { id: 1, schemaVersion: 1, columns, indexes } as unknown as TableDef;
        const counter = counting();
        const memtable = new Memtable(
          1,
          0,
          1,
          columns,
          indexes.map((index) => index.id),
          counter.charge,
        );
        // The live memtable as earlier steps left it: `filled` rows, and key deltas of
        // `deltaKeys` keys.
        const before = s.kinds.map((kind) =>
          vectorOf(kind, s.filled, { lengths: [3, 40, 200], wide: false }, s.filledNulls, 10_000),
        );
        memtable.append(before, null, 0, s.filled);
        for (const index of indexes) {
          const delta = need(memtable.deltas.get(index.id));
          for (let k = 0; k < s.deltaKeys; k++) {
            const key = new TextEncoder().encode(`key-${String(k)}`.padEnd(8 + (k % 23), "k"));
            delta.add(key, 0, key.length, k, 1, false);
          }
        }
        const input = s.kinds.map((kind) => vectorOf(kind, s.from + s.count, s, s.nulls, 0));
        const t: StepTable = {
          def,
          invalid: (id) => invalid.has(id),
          live: () => memtable,
          memtableRows: undefined,
          replay: true,
          key: (vectors, columnId) => need(vectors[columnId]),
        };
        const bound: StepTable = { ...t, bound: true };
        const plan = { rows: null, from: s.from, count: s.count };
        const coarse = coarseLiveBound(
          coarseTable(t, (columnId) => ({
            position: columnId,
            type: need(columns[columnId]).type,
          })),
          memtable,
          input,
          input,
          s.from,
          s.count,
        );
        const precise = liveStepBound(bound, input, plan);
        if (precise === null) {
          reach.reach("not into live chunks");
          expect(coarse, "a step the precise bound does not price is not priced").toBe(Infinity);
          return;
        }
        if (coarse === Infinity) {
          reach.reach("coarse not priced");
          return;
        }
        reach.reach("coarse priced");
        if (indexes.length - invalid.size > 1) reach.reach("several indexes");
        if (
          s.indexes.some(
            (index) => !index.invalid && index.columns.some((c) => s.kinds[c] === "text"),
          )
        )
          reach.reach("varlen key");
        if (s.nulls) reach.reach("null input");
        if (s.wide && s.kinds.includes("bigint")) reach.reach("int64 widening input");
        if (s.lengths.some((length, k) => k >= s.from && length > 64 * 1024))
          reach.reach("value past 64 KiB");
        const exact = stepCharge(t, input, plan) + replayEntryBytes(t, input, plan);
        expect(coarse, "at least the precise bound").toBeGreaterThanOrEqual(precise);
        expect(coarse, "at least the exact charge").toBeGreaterThanOrEqual(exact);
        // What the step's rows allocate in the live chunks (its arenas and lazy arrays): the
        // memtable's own charge while it appends them.
        const arenas = memtable.chunks.map((chunks) => chunks.at(-1)?.arena?.length ?? 0);
        // A key delta the step's entries resize (its arrays' capacity, as the bound prices them).
        for (const index of indexes)
          if (
            !invalid.has(index.id) &&
            need(memtable.deltas.get(index.id)).appendBytes(s.count, s.count, 0) > 0
          )
            reach.reach("key delta resizes");
        const start = counter.held();
        counter.mark();
        memtable.append(input, null, s.from, s.count);
        if (
          memtable.chunks.some(
            (chunks, c) => (chunks.at(-1)?.arena?.length ?? 0) > (arenas[c] ?? 0),
          )
        )
          reach.reach("arena grows");
        expect(counter.peakFrom(start), "at least what the rows allocate").toBeLessThanOrEqual(
          coarse,
        );
      }),
      { seed, numRuns: 200 },
    );
  }, 120_000);

it("reaches the step shapes it checks", () => {
  reach.assertReached();
});
