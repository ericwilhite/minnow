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
 * Generated over step shapes: column layouts (int32, int64 in either representation, text, NUMERIC
 * at each coefficient tier with or without specials, INTERVAL), NULLs in the input and in the
 * chunk, one or several indexes on fixed and varlen columns, invalid indexes, index IDs past 32
 * bits, live chunks and key deltas filled to any point, and values up to past 64 KiB. What a step
 * allocates is measured on the real memtable append and the real key entries (`KeyBatch`, each
 * index's `KeyDelta.add`, as write/engine.ts `#putEntries` stores them), and must be within the
 * precise bound too: a step the coarse bound declines takes the precise one (#70 round 16 review,
 * P1 and P2). A step that crosses into a new chunk is not priced by either bound; its exact
 * charge (`stepCharge` + `replayEntryBytes`) must cover what it allocates.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import type { ColumnDef, TableDef } from "../access/catalog.js";
import {
  createReach,
  REPLAY_COARSE_BOUND_REACH,
  REPLAY_CROSSING_ARENA_REACH,
  REPLAY_LIVE_COLUMNS_REACH,
  REPLAY_STEP_KEYS_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { setInt128 } from "../vector/int128.js";
import { BATCH_TARGET_BYTES, DecimalSpecial } from "../vector/vector.js";
import { need } from "./bytes.js";
import { KEY_DELTA_OBJECT_BYTES, KeyDelta } from "./key-hash.js";
import { Memtable, MEMTABLE_ROWS } from "./memtable.js";
import { orderedSlabBytes } from "./ordered-entries.js";
import {
  coarseLiveBound,
  coarseTable,
  decimalKeyBytes,
  deltaKeys,
  liveStepBound,
  KeyLookup,
  LookupBytes,
  lookupBatchBytes,
  LOOKUP_HITS,
  lookupWidth,
  putKeys,
  replayEntryBytes,
  stepCharge,
  takesRows,
  type StepTable,
} from "./step-charge.js";
import { column, INT, ints, tableDef, TEXT, texts } from "./test-support.js";

const BIGINT: PhysicalType = { kind: "int64" };
type Kind = "int" | "bigint" | "text" | "numeric" | "interval";
const TYPES: Record<Kind, PhysicalType> = {
  int: INT,
  bigint: BIGINT,
  text: TEXT,
  numeric: { kind: "decimal", precision: null, scale: null },
  interval: { kind: "interval" },
};
/** A NUMERIC vector's coefficient tier (vector/vector.ts). */
type Tier = "safe" | "int64" | "int128";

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
  /** NUMERIC coefficients' tier in the step's input and in the rows before it, and whether
   * either holds a special (NaN). */
  readonly tier: Tier;
  readonly filledTier: Tier;
  readonly specials: boolean;
  readonly filledSpecials: boolean;
  /** The first index's ID (the others follow it): ordinary, or past 2^31 or 2^32. */
  readonly idBase: number;
}

const shapes: fc.Arbitrary<Shape> = fc
  .record({
    // Mixed layouts, or one layout in every column (several NUMERIC columns' lazy arrays sum past
    // the step's fixed slack).
    kinds: fc.oneof(
      fc.array(fc.constantFrom<Kind>("int", "bigint", "text", "text", "numeric", "interval"), {
        minLength: 1,
        maxLength: 4,
      }),
      fc
        .tuple(
          fc.constantFrom<Kind>("int", "bigint", "text", "numeric", "interval"),
          fc.integer({ min: 2, max: 4 }),
        )
        .map(([kind, n]) => Array.from({ length: n }, () => kind)),
    ),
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
    tier: fc.constantFrom<Tier>("safe", "int64", "int128"),
    filledTier: fc.constantFrom<Tier>("safe", "safe", "int64", "int128"),
    specials: fc.boolean(),
    filledSpecials: fc.boolean(),
    idBase: fc.constantFrom(100, 100, 2 ** 31, 2 ** 32 + 7),
  })
  .map((r) => {
    const indexes = r.indexPicks.slice(0, r.indexCount).map((picks, i) => ({
      columns: [...new Set(picks.map((p) => p % r.kinds.length))],
      invalid: r.invalid[i] === true,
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

const textEncoder = new TextEncoder();
const deltaKeyCache: Uint8Array[] = [];
function deltaKeyAt(k: number): Uint8Array {
  let key = deltaKeyCache[k];
  if (key === undefined) {
    key = textEncoder.encode(`key-${String(k)}`.padEnd(8 + (k % 23), "k"));
    deltaKeyCache[k] = key;
  }
  return key;
}

function digitCount(n: number): number {
  if (n < 10) return 1;
  if (n < 100) return 2;
  if (n < 1000) return 3;
  if (n < 10_000) return 4;
  if (n < 100_000) return 5;
  return String(n).length;
}

function writeAsciiUint(buf: Uint8Array, at: number, n: number, digits: number): void {
  let v = n;
  for (let i = digits - 1; i >= 0; i--) {
    buf[at + i] = 48 + (v % 10);
    v = (v / 10) | 0;
  }
}

/**
 * Builds a flat TEXT vector whose non-null row `k` holds `String(prefix(k)).padEnd(len(k), "x")`
 * (or `"w".repeat(len(k))` when `prefix(k) < 0`), bit-for-bit identical to `texts(...)` without
 * allocating intermediate strings or running `TextEncoder`.
 */
function asciiTexts(
  rows: number,
  isNull: (k: number) => boolean,
  lengthAt: (k: number) => number,
  prefixAt: (k: number) => number,
): FlatVector {
  const offsets = new Int32Array(rows + 1);
  let validity: Uint32Array | null = null;
  let total = 0;
  for (let k = 0; k < rows; k++) {
    if (isNull(k)) {
      if (validity === null) {
        validity = new Uint32Array((rows + 31) >>> 5);
        for (let j = 0; j < k; j++) validity[j >>> 5] = (validity[j >>> 5] ?? 0) | (1 << (j & 31));
      }
      offsets[k + 1] = total;
    } else {
      if (validity !== null) validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
      const p = prefixAt(k);
      const target = lengthAt(k);
      const len = p < 0 ? target : Math.max(digitCount(p), target);
      total += len;
      offsets[k + 1] = total;
    }
  }
  const bytes = new Uint8Array(total);
  bytes.fill(0x78); // 'x'
  for (let k = 0; k < rows; k++) {
    const start = offsets[k] ?? 0;
    const end = offsets[k + 1] ?? 0;
    if (end === start) continue;
    const p = prefixAt(k);
    if (p < 0) {
      bytes.fill(0x77, start, end); // 'w'
    } else {
      writeAsciiUint(bytes, start, p, digitCount(p));
    }
  }
  return {
    form: "flat",
    type: TEXT,
    length: rows,
    validity,
    data: { layout: "varlen", bytes, offsets },
  };
}

function buildValidity(rows: number, isNull: (k: number) => boolean): Uint32Array | null {
  let validity: Uint32Array | null = null;
  for (let k = 0; k < rows; k++) {
    if (isNull(k)) {
      if (validity === null) {
        validity = new Uint32Array((rows + 31) >>> 5);
        for (let j = 0; j < k; j++) validity[j >>> 5] = (validity[j >>> 5] ?? 0) | (1 << (j & 31));
      }
    } else if (validity !== null) {
      validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
    }
  }
  return validity;
}

function vectorOf(
  kind: Kind,
  rows: number,
  s: Pick<Shape, "lengths" | "wide" | "tier" | "specials">,
  nulls: boolean,
  offset: number,
): Vector {
  const isNull = nulls ? (k: number) => (k + offset) % 5 === 3 : () => false;
  if (kind === "text") {
    const lens = s.lengths;
    const nLens = lens.length;
    return asciiTexts(
      rows,
      isNull,
      (k) => lens[k % nLens] ?? 0,
      (k) => k + offset,
    );
  }
  const validity = nulls ? buildValidity(rows, isNull) : null;
  if (kind === "int") {
    const values = new Int32Array(rows);
    for (let k = 0; k < rows; k++) values[k] = isNull(k) ? 0 : (k + offset) * 977;
    return { form: "flat", type: INT, length: rows, validity, data: { layout: "i32", values } };
  }
  if (kind === "bigint") {
    if (s.wide) {
      const values = new BigInt64Array(rows);
      for (let k = 0; k < rows; k++) values[k] = isNull(k) ? 0n : BigInt((k + offset) * 977);
      return {
        form: "flat",
        type: BIGINT,
        length: rows,
        validity,
        data: { layout: "int64", values: { repr: "int64", values } },
      };
    }
    const values = new Float64Array(rows);
    for (let k = 0; k < rows; k++) values[k] = isNull(k) ? 0 : (k + offset) * 977;
    return {
      form: "flat",
      type: BIGINT,
      length: rows,
      validity,
      data: { layout: "int64", values: { repr: "safe", values } },
    };
  }
  if (kind === "interval") {
    const months = new Int32Array(rows);
    const days = new Int32Array(rows);
    if (s.wide) {
      const micros = new BigInt64Array(rows);
      for (let k = 0; k < rows; k++) {
        const v = isNull(k) ? 0 : (k + offset) * 977;
        months[k] = v % 12;
        days[k] = v % 31;
        micros[k] = BigInt(v);
      }
      return {
        form: "flat",
        type: TYPES.interval,
        length: rows,
        validity,
        data: { layout: "interval", months, days, micros: { repr: "int64", values: micros } },
      };
    }
    const micros = new Float64Array(rows);
    for (let k = 0; k < rows; k++) {
      const v = isNull(k) ? 0 : (k + offset) * 977;
      months[k] = v % 12;
      days[k] = v % 31;
      micros[k] = v;
    }
    return {
      form: "flat",
      type: TYPES.interval,
      length: rows,
      validity,
      data: { layout: "interval", months, days, micros: { repr: "safe", values: micros } },
    };
  }
  // numeric
  let coefficients:
    | { readonly repr: "safe"; readonly values: Float64Array }
    | { readonly repr: "int64"; readonly values: BigInt64Array }
    | { readonly repr: "int128"; readonly limbs: Uint32Array };
  if (s.tier === "safe") {
    const values = new Float64Array(rows);
    for (let k = 0; k < rows; k++) values[k] = isNull(k) ? 0 : (k + offset) * 977;
    coefficients = { repr: "safe", values };
  } else if (s.tier === "int64") {
    const base = 2n ** 60n;
    const values = new BigInt64Array(rows);
    for (let k = 0; k < rows; k++) values[k] = BigInt(isNull(k) ? 0 : (k + offset) * 977) + base;
    coefficients = { repr: "int64", values };
  } else {
    const base = 2n ** 100n;
    const limbs = new Uint32Array(4 * rows);
    for (let k = 0; k < rows; k++)
      setInt128(limbs, k, BigInt(isNull(k) ? 0 : (k + offset) * 977) + base);
    coefficients = { repr: "int128", limbs };
  }
  let specials: Uint8Array | null = null;
  if (s.specials) {
    for (let k = 0; k < rows; k++) {
      if (!isNull(k) && (k + offset) % 7 === 5) {
        specials ??= new Uint8Array(rows);
        specials[k] = DecimalSpecial.nan;
      }
    }
  }
  return {
    form: "flat",
    type: TYPES.numeric,
    length: rows,
    validity,
    data: { layout: "decimal", scale: 0, scales: null, coefficients, specials },
  };
}

/**
 * The step's key entries, as write/engine.ts `#putEntries` stores them: one key batch for the
 * step, each valid index's keys encoded from it into the index's key delta (`putKeys`, the
 * engine's own).
 */
function putEntries(
  memtable: Memtable,
  indexes: ReadonlyArray<{ readonly id: number; readonly columnIds: readonly number[] }>,
  invalid: ReadonlySet<number>,
  input: readonly Vector[],
  from: number,
  to: number,
  charge: { allocate(bytes: number): boolean; free(bytes: number): void },
  lookup?: KeyLookup,
): number {
  if (indexes.every((index) => invalid.has(index.id))) return 0;
  let added = 0;
  const keys = new KeyBatch(charge);
  try {
    for (const index of indexes) {
      if (invalid.has(index.id)) continue;
      const delta = need(memtable.deltas.get(index.id));
      const columns = index.columnIds.map((c) => ({
        vector: need(input[c]),
        direction: "asc" as const,
        nulls: "first" as const,
      }));
      added += putKeys(delta, columns, from, to, keys, null, 0, 1, lookup);
    }
  } finally {
    keys.close();
  }
  return added;
}

/** Records the most a charge held past its start. */
/** Replay's lookup batch for `def` (write/engine.ts `#holdLookup`), here uncounted: pricing runs
 * before the step and holds nothing it allocates. */
function lookupOf(def: TableDef): () => KeyLookup {
  const lookup = new KeyLookup({ allocate: () => true, free: () => undefined }, lookupWidth(def));
  return () => lookup;
}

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
          id: s.idBase + i,
          columnIds: index.columns,
        }));
        const invalid = new Set(
          s.indexes.flatMap((index, i) => (index.invalid ? [s.idBase + i] : [])),
        );
        const def = tableDef(columns, indexes);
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
          vectorOf(
            kind,
            s.filled,
            {
              lengths: [3, 40, 200],
              wide: false,
              tier: s.filledTier,
              specials: s.filledSpecials,
            },
            s.filledNulls,
            10_000,
          ),
        );
        memtable.append(before, null, 0, s.filled);
        for (const index of indexes) {
          const delta = need(memtable.deltas.get(index.id));
          for (let k = 0; k < s.deltaKeys; k++) {
            const key = deltaKeyAt(k);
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
        /** What the step's rows and key entries allocate, measured on the real memtable. */
        const allocate = () => {
          const start = counter.held();
          counter.mark();
          memtable.append(input, null, s.from, s.count);
          const append = counter.peakFrom(start);
          if (
            putEntries(
              memtable,
              indexes,
              invalid,
              input,
              s.from,
              s.from + s.count,
              counter.charge,
            ) > 0
          )
            reach.reach("key entries added");
          return { append, total: counter.peakFrom(start) };
        };
        if (s.kinds.includes("numeric")) {
          if (s.tier === "int64") reach.reach("numeric coefficients past 2^53 input");
          if (s.tier === "int128") reach.reach("numeric limbs input");
          if (s.specials) reach.reach("numeric special input");
          if (s.specials && s.filledTier === "int128" && !s.filledSpecials)
            reach.reach("numeric special after limbs");
        }
        if (s.kinds.includes("interval")) reach.reach("interval input");
        if (indexes.length - invalid.size > 0 && s.idBase > 2 ** 31)
          reach.reach("index id past 2^31");
        if (precise === null) {
          reach.reach("not into live chunks");
          expect(coarse, "a step the precise bound does not price is not priced").toBe(Infinity);
          // A step that fills the live memtable's last chunk and opens the next: its exact charge.
          if (memtable.capacity < s.count || memtable.rowCount % 2048 === 0) return;
          reach.reach("crosses into a new chunk");
          if (s.nulls && !s.filledNulls) reach.reach("first NULL in the old chunk while crossing");
          const exact = stepCharge(t, input, plan) + replayEntryBytes(t, input, plan);
          const used = allocate().total;
          expect(used, "a crossing step allocates within its exact charge").toBeLessThanOrEqual(
            exact,
          );
          // Its exact charge is what a wait or a refusal names: at most the replay campaign's
          // factor over what it uses plus one step's slack (testing/replay-admission.test-support.ts
          // `QUOTE_FACTOR`, `slackBound`; docs/engine/memory.mdx "Opening after a crash"). Rows
          // that stay in the old chunk do not grow the new chunk's arena, nor the rows past it
          // the old one's.
          const valid = indexes.filter((index) => !invalid.has(index.id)).length;
          const slack =
            1.5 * 2 ** 20 +
            64 * 1024 +
            valid * (orderedSlabBytes(2049) + 512 + 16 * (2049 + Math.ceil(s.deltaKeys / 32)));
          expect(
            exact,
            "a crossing step's exact charge within the quote factor and one step's slack of its use",
          ).toBeLessThanOrEqual(1.25 * used + slack);
          return;
        }
        if (coarse === Infinity) {
          reach.reach("coarse not priced");
          return;
        }
        reach.reach("coarse priced");
        if (indexes.length - invalid.size > 1) reach.reach("several indexes");
        // The engine decides "no valid index" from every index, not the first (#70 round 17 gate).
        const first = indexes[0];
        if (first !== undefined && invalid.has(first.id) && invalid.size < indexes.length)
          reach.reach("first index invalid, a later one valid");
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
        // The same rows inserted live (not replayed): their charge (`stepCharge`), which prices a
        // chunk's lazy arrays by `ColumnChunk.lazyBytes`, covers what the append allocates.
        const live = stepCharge({ ...t, replay: false }, input, plan);
        const { append, total: used } = allocate();
        expect(append, "a live insert's charge covers its append").toBeLessThanOrEqual(live);
        if (
          memtable.chunks.some(
            (chunks, c) => (chunks.at(-1)?.arena?.length ?? 0) > (arenas[c] ?? 0),
          )
        )
          reach.reach("arena grows");
        expect(used, "at least what the rows allocate").toBeLessThanOrEqual(coarse);
        expect(used, "the precise bound covers what the step allocates").toBeLessThanOrEqual(
          precise,
        );
      }),
      { seed, numRuns: 200 },
    );
  }, 120_000);

it("reaches the step shapes it checks", () => {
  reach.assertReached();
});

/**
 * A step that fills the live memtable's last chunk and opens the next (#70 round 17 gate, P2):
 * `Memtable.append` splits it there, so the old chunk's arenas take only the rows that fit them and
 * reach their peak first, then hold their final size while the new chunk's arenas grow. Its exact
 * charge prices that order: the old arenas' growth to their peak, or their final growth beside the
 * new arenas' peak, whichever is larger (`stepCharge`); not the step's every row in each chunk
 * (the gate's 505×), and not the two peaks summed (the gate's candidate, up to the new arena more).
 *
 * Law: memtable rule 2 (write/memtable.ts): every buffer is charged before it exists; and the
 * memory page (docs/engine/memory.mdx "Opening after a crash"): a step is sized exactly but for its
 * named parts sized at their peaks. Here the step has one of those parts only (one varlen column,
 * INT columns, no index: no key batch, key delta, entries or widening arrays): each column's list
 * of NULLs, 256 B in each of the two chunks, charged even when no NULL arrives (up to 65 columns:
 * 33,280 B). So its exact charge is at least what it allocates at its peak, measured on the real
 * `Memtable.append`, and at most that plus the fixed arrays' slack of 64 KiB.
 */
const crossingReach = createReach("replay crossing arenas", REPLAY_CROSSING_ARENA_REACH);
const crossings = fc.record({
  // INT columns beside the text one: a few, or enough that the new chunk's fixed arrays (8 KiB
  // each) pass the law's 64 KiB (#70 round 18 gate: summed beside the old arenas' peak, 8 MiB
  // over at 1,020 columns).
  ints: fc.oneof(fc.integer({ min: 0, max: 2 }), fc.integer({ min: 8, max: 64 })),
  filled: fc.integer({ min: 1, max: 2047 }),
  filledLength: fc.oneof(fc.integer({ min: 0, max: 64 }), fc.integer({ min: 0, max: 4096 })),
  // The rows past the old chunk: 1 to `filled` (a step takes at most 2,048 rows).
  past: fc.integer({ min: 1, max: 2047 }),
  from: fc.integer({ min: 0, max: 8 }),
  length: fc.oneof(fc.integer({ min: 0, max: 64 }), fc.integer({ min: 0, max: 4096 })),
  spread: fc.integer({ min: 0, max: 512 }),
  nulls: fc.boolean(),
});

for (const seed of seedsFor("next-step-charge-crossing", [0x7c11, 0x7c12, 0x7c13]))
  it(`a step that crosses into a new chunk is charged its arenas in order (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(crossings, (c) => {
        crossingReach.beginHistory();
        const kinds: Kind[] = ["text", ...Array.from({ length: c.ints }, () => "int" as const)];
        const columns = kinds.map(
          (kind, id) => ({ ...column(`c${String(id)}`, TYPES[kind]), id }) as unknown as ColumnDef,
        );
        const def = tableDef(columns);
        const counter = counting();
        const memtable = new Memtable(1, 0, 1, columns, [], counter.charge);
        const lengthsOf = (length: number, rows: number) =>
          Array.from({ length: rows }, (_, k) => length + ((k * 7919) % (c.spread + 1)));
        const fixed = { wide: false, tier: "safe" as const, specials: false };
        memtable.append(
          kinds.map((kind) =>
            vectorOf(
              kind,
              c.filled,
              { ...fixed, lengths: lengthsOf(c.filledLength, c.filled) },
              false,
              10_000,
            ),
          ),
          null,
          0,
          c.filled,
        );
        const count = 2048 - c.filled + Math.min(c.past, c.filled);
        const lengths = lengthsOf(c.length, c.from + count);
        const input = kinds.map((kind) =>
          vectorOf(kind, c.from + count, { ...fixed, lengths }, c.nulls, 0),
        );
        const t: StepTable = {
          def,
          invalid: () => false,
          live: () => memtable,
          memtableRows: undefined,
          replay: true,
          key: (vectors, columnId) => need(vectors[columnId]),
        };
        const plan = { rows: null, from: c.from, count };
        // The live memtable takes the step only as the engine admits it (a full one is replaced).
        if (!takesRows(t, memtable, count)) return;
        expect(liveStepBound({ ...t, bound: true }, input, plan), "not into the live chunks").toBe(
          null,
        );
        const exact = stepCharge(t, input, plan) + replayEntryBytes(t, input, plan);
        const old = need(memtable.chunks[0]?.at(-1));
        const before = old.arena?.length ?? 0;
        const start = counter.held();
        counter.mark();
        memtable.append(input, null, c.from, count);
        const used = counter.peakFrom(start);
        const opened = need(memtable.chunks[0]?.at(-1));
        expect(opened, "the step opened a new chunk").not.toBe(old);
        crossingReach.reach("crosses into a new chunk");
        const grew = (old.arena?.length ?? 0) > before;
        const fresh = (opened.arena?.length ?? 0) >= 64 * 1024;
        if (grew) crossingReach.reach("old arena resizes");
        if (fresh) crossingReach.reach("new arena past 64 KiB");
        if (grew && fresh) crossingReach.reach("both arenas grow");
        if (c.nulls) crossingReach.reach("NULL input");
        if (c.ints > 0) crossingReach.reach("INT columns beside the varlen one");
        if (c.ints >= 8 && grew)
          crossingReach.reach("a new chunk's INT arrays past 64 KiB beside a resize");
        expect(used, "the step allocates within its exact charge").toBeLessThanOrEqual(exact);
        expect(
          exact,
          "its exact charge within 64 KiB of what it allocates at its peak",
        ).toBeLessThanOrEqual(used + 64 * 1024);
      }),
      { seed, numRuns: 100 },
    );
  });

it("reaches the crossing shapes it checks", () => {
  crossingReach.assertReached();
});

/**
 * Several text columns in the live chunk (REPLAY_LIVE_COLUMNS_SUMMED, #123 r2 Opus gate P2-1):
 * `Memtable.append` fills a step's rows one column after another (each column's chunk, then the
 * next), and a resize frees the replaced arena once it is copied (`ColumnChunk`). So when one
 * column's arena peaks, the columns before it are at their final sizes and the ones after it have
 * not grown: the step peaks at the largest of those prefixes, not at every column's peak summed.
 * The sum charged four text columns of 8,180 B, 2,047 rows with every fifth value NULL,
 * 100,675,940 B for 75,497,472 B used, 4,665,700 B past even the replay campaign's 1.25 law.
 *
 * Law: as the crossing property above (memtable rule 2; the memory page's tight step law: sized
 * exactly, each buffer as it grows in the order its values arrive, but for the lists of NULLs, in
 * the fixed arrays' 64 KiB, with no index). Generated over one to four text columns, each its own
 * width and NULL pattern (none: a dense append, one resize; every second or fifth value from a
 * phase, the first value only, or scattered: value by value), INT columns beside them, steps into
 * the live chunk or across into the next.
 */
const columnsReach = createReach("replay live text columns", REPLAY_LIVE_COLUMNS_REACH);
const columnSteps = fc.record({
  texts: fc.array(
    fc.record({
      length: fc.oneof(
        fc.integer({ min: 0, max: 64 }),
        fc.integer({ min: 0, max: 8192 }),
        fc.integer({ min: 2048, max: 8192 }),
      ),
      nulls: fc.constantFrom(
        "none" as const,
        "none" as const,
        "every second" as const,
        "every fifth" as const,
        "first" as const,
        "scattered" as const,
      ),
      phase: fc.integer({ min: 0, max: 4 }),
    }),
    { minLength: 1, maxLength: 4 },
  ),
  ints: fc.integer({ min: 0, max: 2 }),
  filled: fc.oneof(fc.integer({ min: 1, max: 64 }), fc.integer({ min: 1, max: 2047 })),
  filledLength: fc.oneof(fc.integer({ min: 0, max: 64 }), fc.integer({ min: 0, max: 4096 })),
  mode: fc.constantFrom("into" as const, "into" as const, "cross" as const),
  rows: fc.integer({ min: 1, max: 2048 }),
  from: fc.integer({ min: 0, max: 4 }),
  spread: fc.integer({ min: 0, max: 512 }),
  scatter: fc.integer({ min: 0, max: 0x7fffffff }),
});

for (const seed of seedsFor("next-step-charge-live-columns", [0x7c31, 0x7c32, 0x7c33]))
  it(`a replay step is charged its live text columns one after another (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(columnSteps, (c) => {
        columnsReach.beginHistory();
        const kinds: Kind[] = [
          ...c.texts.map(() => "text" as const),
          ...Array.from({ length: c.ints }, () => "int" as const),
        ];
        const columns = kinds.map(
          (kind, id) => ({ ...column(`c${String(id)}`, TYPES[kind]), id }) as unknown as ColumnDef,
        );
        const def = tableDef(columns);
        const counter = counting();
        const memtable = new Memtable(1, 0, 1, columns, [], counter.charge);
        const fixed = { wide: false, tier: "safe" as const, specials: false };
        const filledLengths = Array.from(
          { length: c.filled },
          (_, k) => c.filledLength + ((k * 7919) % (c.spread + 1)),
        );
        memtable.append(
          kinds.map((kind) =>
            vectorOf(kind, c.filled, { ...fixed, lengths: filledLengths }, false, 10_000),
          ),
          null,
          0,
          c.filled,
        );
        const room = 2048 - c.filled;
        const count =
          c.mode === "into" ? Math.min(c.rows, room) : room + 1 + ((c.rows - 1) % c.filled);
        const isNull = (shape: (typeof c.texts)[number], k: number) => {
          const r = k - c.from;
          switch (shape.nulls) {
            case "none":
              return false;
            case "every second":
              return (r + shape.phase) % 2 === 0;
            case "every fifth":
              return (r + shape.phase) % 5 === 0;
            case "first":
              return r === 0;
            case "scattered":
              return ((Math.imul(r + 1, 0x9e3779b1) ^ c.scatter) >>> 0) % 7 === shape.phase;
          }
        };
        const input = kinds.map((kind, col) => {
          const shape = c.texts[col];
          if (shape === undefined)
            return vectorOf(kind, c.from + count, { ...fixed, lengths: [0] }, false, 0);
          return asciiTexts(
            c.from + count,
            (k) => k >= c.from && isNull(shape, k),
            (k) => shape.length + ((k * 7919) % (c.spread + 1)),
            (k) => k,
          );
        });
        const t: StepTable = {
          def,
          invalid: () => false,
          live: () => memtable,
          memtableRows: undefined,
          replay: true,
          key: (vectors, columnId) => need(vectors[columnId]),
        };
        const plan = { rows: null, from: c.from, count };
        if (!takesRows(t, memtable, count)) return;
        const precise = liveStepBound({ ...t, bound: true }, input, plan);
        expect(precise === null, "into the live chunk only when the step stays there").toBe(
          c.mode !== "into",
        );
        const exact = stepCharge(t, input, plan) + replayEntryBytes(t, input, plan);
        if (precise !== null) {
          const bound = { ...t, bound: true };
          expect(precise, "the fused bound is the bound charge").toBe(
            stepCharge(bound, input, plan) + replayEntryBytes(bound, input, plan),
          );
        }
        const old = c.texts.map((_, col) => need(memtable.chunks[col]?.at(-1)));
        const before = old.map((chunk) => chunk.arena?.length ?? 0);
        const start = counter.held();
        counter.mark();
        memtable.append(input, null, c.from, count);
        const used = counter.peakFrom(start);
        if (c.mode === "cross")
          expect(memtable.chunks[0]?.at(-1), "the step opened a new chunk").not.toBe(old[0]);
        columnsReach.reach(c.mode === "into" ? "into the live chunk" : "crosses into a new chunk");
        const after = old.map((chunk) => chunk.arena?.length ?? 0);
        const resized = after.flatMap((size, col) =>
          size > (before[col] ?? 0) ? [{ col, size }] : [],
        );
        if (resized.length >= 2) {
          columnsReach.reach(
            c.mode === "into"
              ? "two text arenas resize in the live chunk"
              : "two text arenas resize in a chunk the step fills",
          );
          const first = need(resized[0]).size,
            last = need(resized.at(-1)).size;
          if (first > last) columnsReach.reach("the larger arena resizes first");
          if (last > first) columnsReach.reach("the larger arena resizes last");
        }
        if (resized.length >= 3) columnsReach.reach("three or more text arenas resize");
        // A NULL among the rows that reach the resized chunk makes its append value by value.
        const reached = c.mode === "into" ? count : room;
        for (const { col } of resized) {
          const shape = need(c.texts[col]);
          columnsReach.reach(
            Array.from({ length: reached }, (_, r) => c.from + r).some((k) => isNull(shape, k))
              ? "a resized column with NULLs (value by value)"
              : "a resized column without NULLs",
          );
        }
        if (resized.some(({ size }) => size >= 2 ** 21))
          columnsReach.reach("a text arena past 1 MiB");
        if (c.ints > 0 && resized.length > 0) columnsReach.reach("INT columns beside resized text");
        expect(used, "the step allocates within its exact charge").toBeLessThanOrEqual(exact);
        expect(
          exact,
          "its exact charge within 64 KiB of what it allocates at its peak",
        ).toBeLessThanOrEqual(used + 64 * 1024);
      }),
      { seed, numRuns: 100 },
    );
  }, 300_000);

it("reaches the live text column shapes it checks", () => {
  columnsReach.assertReached();
});

/**
 * A replayed step's keys (REPLAY_DUP_TEXT_INDEX_SLACK): write/engine.ts `#replayRows` appends a
 * step's rows (`Memtable.append`), then puts their keys (`#putEntries`), one index's key delta
 * after another. A resize charges its new arrays before it frees the old ones, so the step peaks at
 * its arenas' peak, or at every chunk at its final size beside the key deltas' growths and the
 * largest replaced half of any one of them, whichever is larger. Its exact charge used to sum each
 * at its own peak: two indexes over one text column of 4 KiB values, each key arena's replaced
 * 8 MiB half beside the other's and the text arena's, charged up to 1.08 MB past even the replay
 * campaign's 1.25 times its use plus `slackBound` (#70 round 18 gate, P3-2).
 *
 * Law: memtable rule 2 (write/memtable.ts): every buffer is charged before it exists, so what the
 * step allocates at its peak, measured on the real `Memtable.append` and `KeyDelta.add`, is within
 * its exact charge (`stepCharge` + `replayEntryBytes`); and the memory page
 * (docs/engine/memory.mdx "Opening after a crash"): a step is sized exactly, each buffer as it
 * grows in the order its values and keys arrive, but for the key batch (up to 1.5 MiB), the
 * leaves its rows may split (per index, about 1.2 MiB plus 16 bytes for every 32 entries) and the
 * lists of NULLs (256 B a column per block; two columns here, inside the 64 KiB), so its exact
 * charge is at most what it uses plus those and the fixed arrays' 64 KiB (the replay
 * campaign's `slackBound`, testing/replay-admission.test-support.ts, without its quote factor: a
 * step's keys at their own peaks beside the arenas' replaced halves stayed within the factor).
 * Generated over steps that stay in the live chunk, cross into the next, or open a new memtable,
 * with one to three indexes on a text column, an INT column or both, and keys up to 8 KiB.
 *
 * Step keys that repeat stored keys (REPLAY_EXISTING_KEY_RECHARGE): `KeyDelta.add` adds an entry
 * to a key the live delta holds, so such a key grows no key array or arena. Generated as the
 * step's first rows taking earlier steps' keys, in any of the shapes above, and at a key arena
 * filled to within one key of its capacity (1 or 2 MiB, every key one width), where one new key
 * would double it: every row repeating, or one or two new keys after them.
 */
const keysReach = createReach("replay step keys", REPLAY_STEP_KEYS_REACH);
const keyShapes = fc.record({
  // Each index on the text column (often), the INT column, or both.
  indexes: fc.array(fc.constantFrom<readonly number[]>([0], [0], [1], [0, 1]), {
    minLength: 1,
    maxLength: 3,
  }),
  filled: fc.oneof(fc.integer({ min: 1, max: 64 }), fc.integer({ min: 1, max: 2047 })),
  filledLength: fc.oneof(fc.integer({ min: 0, max: 64 }), fc.integer({ min: 0, max: 4096 })),
  mode: fc.constantFrom("into" as const, "cross" as const, "fresh" as const),
  rows: fc.integer({ min: 1, max: 2048 }),
  length: fc.oneof(
    fc.integer({ min: 0, max: 64 }),
    fc.integer({ min: 0, max: 8192 }),
    fc.integer({ min: 4096, max: 8192 }),
  ),
  spread: fc.integer({ min: 0, max: 512 }),
  nulls: fc.boolean(),
});
/** One generated replay step over the key tables below. */
interface KeyStep {
  readonly mode: "into" | "cross" | "fresh";
  readonly indexes: ReadonlyArray<readonly number[]>;
  readonly filled: number;
  readonly filledLength: number;
  readonly rows: number;
  readonly length: number;
  readonly spread: number;
  readonly nulls: boolean;
  readonly repeat: number;
  readonly fresh: number;
  /** Each key column's own NULL rows (row k NULL when k mod n is 1 for text, 2 for the INT). */
  readonly textNulls?: number;
  readonly intNulls?: number;
  /** A last tuple of this much text beside a NULL INT. */
  readonly wide?: number;
}
const keySteps = keyShapes.map((c) => ({ ...c, repeat: 0, fresh: 0 }));

// The scalar key fits a power-of-two arena. Adding the INT to the same text key tips
// the composite into the next size. Generate both index orders; their peaks differ.
const unequalKeySteps = fc
  .record({
    mode: fc.constantFrom("into" as const, "cross" as const, "fresh" as const),
    largeFirst: fc.boolean(),
    capacity: fc.constantFrom(4 * 2 ** 20, 8 * 2 ** 20, 16 * 2 ** 20),
    below: fc.integer({ min: 1, max: 4 }),
  })
  .map(({ mode, largeFirst, capacity, below }) => ({
    mode,
    indexes: largeFirst ? [[0, 1], [0]] : [[0], [0, 1]],
    filled: 1,
    filledLength: 1,
    rows: 2048,
    length: Math.floor(capacity / (mode === "into" ? 2047 : 2048)) - 3 - below,
    spread: 0,
    nulls: false,
    repeat: 0,
    fresh: 0,
  }));

// The step's first `repeat` rows (all but its last `fresh`) take stored keys.
const repeatedKeySteps = fc.oneof(
  fc
    .tuple(keyShapes, fc.integer({ min: 1, max: 2048 }))
    .map(([c, repeat]) => ({ ...c, repeat, fresh: 0 })),
  fc
    .record({
      mode: fc.constantFrom("into" as const, "cross" as const),
      indexes: fc.constantFrom<ReadonlyArray<readonly number[]>>(
        [[0], [0]],
        [[0], [0, 1]],
        [[0, 1], [0]],
        [[0]],
      ),
      capacity: fc.constantFrom(2 ** 20, 2 * 2 ** 20),
      width: fc.integer({ min: 0, max: 4096 }),
      rows: fc.integer({ min: 1, max: 64 }),
      fresh: fc.constantFrom(0, 0, 1, 2),
    })
    .map(({ mode, indexes, capacity, width, rows, fresh }) => {
      // A text key of `key` bytes (3 beside its value); `filled` of them fill all but less than
      // one key of the arena, and at most 2,047 rows.
      const least = Math.floor(capacity / 2047) + 1;
      const key = least + Math.floor(((8191 - least) * width) / 4096);
      return {
        mode,
        indexes,
        filled: Math.floor(capacity / key),
        filledLength: key - 3,
        rows: rows + fresh,
        length: key - 3,
        spread: 0,
        nulls: false,
        repeat: 4096,
        fresh,
      };
    }),
);

// #124 review P1-1: a composite key's columns each NULL on rows of their own, and last a tuple whose
// text is past the batch target beside a NULL INT, after the step's held keys. Replay stores no
// entry for a tuple with a NULL, so it must not encode one: a 2 MiB text grew the key batch past
// the catalog key limit that prices it. Every index takes the INT column, so the wide text is only
// ever in a tuple with a NULL (alone it is past the key limit, and replay skips the index).
const nullTupleSteps = fc
  .record({
    mode: fc.constantFrom("into" as const, "cross" as const),
    indexes: fc.constantFrom<ReadonlyArray<readonly number[]>>(
      [[0, 1]],
      [[1], [0, 1]],
      [[0, 1], [1]],
    ),
    filled: fc.integer({ min: 1, max: 256 }),
    filledLength: fc.integer({ min: 0, max: 8188 }),
    rows: fc.integer({ min: 1, max: 64 }),
    repeat: fc.integer({ min: 0, max: 4 }),
    textNulls: fc.constantFrom(0, 2, 3, 5),
    intNulls: fc.constantFrom(0, 2, 3, 7),
    wide: fc.constantFrom(0, 2 ** 20 + 1, 2 ** 21),
  })
  .map(({ wide, rows, ...c }) => ({
    ...c,
    rows: rows + (wide > 0 ? 1 : 0),
    length: c.filledLength,
    spread: 0,
    nulls: false,
    fresh: wide > 0 ? 1 : 0,
    wide,
  }));

for (const { seed, label, steps, numRuns } of seedsFor(
  "next-step-charge-keys",
  [0x7c21, 0x7c22, 0x7c23],
).flatMap((seed) => [
  { seed, label: "", steps: keySteps, numRuns: 100 },
  { seed, label: " with unequal key arenas", steps: unequalKeySteps, numRuns: 20 },
  { seed, label: " repeating stored keys", steps: repeatedKeySteps, numRuns: 40 },
  { seed, label: " with NULLs in composite keys", steps: nullTupleSteps, numRuns: 40 },
]))
  it(`a replay step is charged its keys after its rows${label} (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(steps as fc.Arbitrary<KeyStep>, (c) => {
        keysReach.beginHistory();
        const kinds: Kind[] = ["text", "int"];
        const columns = kinds.map(
          (kind, id) => ({ ...column(`c${String(id)}`, TYPES[kind]), id }) as unknown as ColumnDef,
        );
        const indexes = c.indexes.map((columnIds, i) => ({
          id: 100 + i,
          columnIds,
        }));
        const def = tableDef(columns, indexes);
        const counter = counting();
        // Replay's memtables charge their key deltas' objects (`KEY_DELTA_OBJECT_BYTES`).
        const create = () =>
          new Memtable(
            1,
            0,
            1,
            columns,
            indexes.map((index) => index.id),
            counter.charge,
            MEMTABLE_ROWS,
            undefined,
            false,
            undefined,
            KEY_DELTA_OBJECT_BYTES,
          );
        const spreadPlus1 = c.spread + 1;
        const fixed = { wide: false, tier: "safe" as const, specials: false };
        const none = new Set<number>();
        // The live memtable as earlier steps left it: their rows, then their keys.
        // A "fresh" step opens a brand-new memtable (`t.live() === undefined`) and never touches
        // the prior memtable, so skip building and discarding an unused one.
        let memtable: Memtable | undefined;
        if (c.mode !== "fresh") {
          memtable = create();
          const beforeLengths = Array.from(
            { length: c.filled },
            (_, k) => c.filledLength + ((k * 7919) % spreadPlus1),
          );
          const before = kinds.map((kind) =>
            vectorOf(kind, c.filled, { ...fixed, lengths: beforeLengths }, false, 10_000),
          );
          memtable.append(before, null, 0, c.filled);
          putEntries(memtable, indexes, none, before, 0, c.filled, counter.charge);
        }
        const room = 2048 - c.filled;
        const count =
          c.mode === "into"
            ? Math.min(c.rows, room)
            : c.mode === "cross"
              ? room + 1 + ((c.rows - 1) % c.filled)
              : c.rows;
        // Rows before `repeated` take stored row `stored(k)`'s values (no NULLs), the rest new ones.
        const repeated = Math.max(0, Math.min(c.repeat, count - c.fresh));
        const lengths = Array.from(
          { length: count },
          (_, k) => c.length + ((k * 7919) % spreadPlus1),
        );
        const stored = (k: number) => (k * 131) % c.filled;
        const isNull = (k: number) => c.nulls && k % 5 === 3;
        // Each column's own NULLs, and the wide tuple last, when the step draws them.
        const own = c.textNulls !== undefined;
        const wideRow = (c.wide ?? 0) > 0 ? count - 1 : -1;
        const textNull = (k: number) =>
          own ? (c.textNulls ?? 0) > 0 && k % (c.textNulls ?? 1) === 1 : isNull(k);
        const intNull = (k: number) =>
          k === wideRow || (own ? (c.intNulls ?? 0) > 0 && k % (c.intNulls ?? 1) === 2 : isNull(k));
        const input = kinds.map((kind) =>
          repeated === 0 && !own
            ? vectorOf(kind, count, { ...fixed, lengths }, c.nulls, 0)
            : kind === "text"
              ? asciiTexts(
                  count,
                  (k) => k >= repeated && k !== wideRow && textNull(k),
                  (k) =>
                    k < repeated
                      ? c.filledLength + ((stored(k) * 7919) % spreadPlus1)
                      : k === wideRow
                        ? (c.wide ?? 0)
                        : (lengths[k] ?? 0),
                  (k) => (k < repeated ? stored(k) + 10_000 : k === wideRow ? -1 : k),
                )
              : (() => {
                  const isIntNull = (k: number) => k >= repeated && intNull(k);
                  const validity = buildValidity(count, isIntNull);
                  const values = new Int32Array(count);
                  for (let k = 0; k < count; k++)
                    values[k] =
                      k < repeated ? (stored(k) + 10_000) * 977 : intNull(k) ? 0 : k * 977;
                  return {
                    form: "flat",
                    type: INT,
                    length: count,
                    validity,
                    data: { layout: "i32", values },
                  } satisfies FlatVector;
                })(),
        );
        const lookup = lookupOf(def);
        const t: StepTable = {
          def,
          invalid: () => false,
          live: () => (c.mode === "fresh" ? undefined : memtable),
          memtableRows: MEMTABLE_ROWS,
          replay: true,
          lookup,
          key: (vectors, columnId) => need(vectors[columnId]),
        };
        const plan = { rows: null, from: 0, count };
        // The live memtable takes the step only as the engine admits it (a full one is replaced).
        if (memtable !== undefined && !takesRows(t, memtable, count)) return;
        const precise = liveStepBound({ ...t, bound: true }, input, plan);
        expect(precise === null, "into the live chunks only when the step stays there").toBe(
          c.mode !== "into",
        );
        const exact = stepCharge(t, input, plan) + replayEntryBytes(t, input, plan);
        // The fused bound is the general bound charge, its keys in the same prefix order (the
        // engine's test-build check, write/engine.ts `#replayRows`).
        if (precise !== null) {
          const bound = { ...t, bound: true };
          expect(precise, "the fused bound is the bound charge").toBe(
            stepCharge(bound, input, plan) + replayEntryBytes(bound, input, plan),
          );
        }
        const text = memtable?.chunks[0]?.at(-1)?.arena?.length ?? 0;
        const start = counter.held();
        counter.mark();
        const activeMemtable = memtable ?? create();
        const arenas = () =>
          indexes.map((index) => need(activeMemtable.deltas.get(index.id)).keyArena().length);
        const keysBefore = arenas();
        // Whether the first repeated key, were it new, would resize each key arena.
        const first = need(input[0]);
        const textLength =
          first.form === "flat" && first.data.layout === "varlen"
            ? (first.data.offsets[1] ?? 0) - (first.data.offsets[0] ?? 0)
            : 0;
        const wouldResize = indexes.map(
          (index) =>
            repeated > 0 &&
            need(activeMemtable.deltas.get(index.id)).appendKeyBytes(
              index.columnIds.reduce((sum, id) => sum + (id === 0 ? 3 + textLength : 5), 0),
            ) > 0,
        );
        const chunks = activeMemtable.chunks[0]?.length ?? 0;
        activeMemtable.append(input, null, 0, count);
        const textGrew =
          c.mode === "into" && (activeMemtable.chunks[0]?.at(-1)?.arena?.length ?? 0) > text;
        const added = putEntries(
          activeMemtable,
          indexes,
          none,
          input,
          0,
          count,
          counter.charge,
          lookup(),
        );
        const used = counter.peakFrom(start);
        keysReach.reach(
          c.mode === "into"
            ? "into the live chunks"
            : c.mode === "cross"
              ? "crosses into a new chunk"
              : "opens a new memtable",
        );
        if (c.mode === "cross")
          expect(activeMemtable.chunks[0]?.length, "the step opened a new chunk").toBe(chunks + 1);
        if (indexes.some((index) => index.columnIds.includes(1)))
          keysReach.reach("an index on the INT column");
        if (added < count * indexes.length) keysReach.reach("NULL keys");
        if (own && indexes.some((index) => index.columnIds.length === 2)) {
          for (let k = repeated; k < count; k++)
            if (k !== wideRow && textNull(k) !== intNull(k)) {
              keysReach.reach("a composite key NULL in one column only");
              break;
            }
          if (wideRow >= 0 && (c.wide ?? 0) > BATCH_TARGET_BYTES && repeated > 0)
            keysReach.reach("a NULL tuple past the batch target beside a held key");
        }
        const textIndexes = c.indexes.filter((ids) => ids.includes(0)).length;
        keysReach.reach(
          indexes.length === 1
            ? "one index"
            : indexes.length === 2
              ? "two indexes"
              : "three indexes",
        );
        if (textIndexes > 1) {
          keysReach.reach("two indexes over the text column");
          keysReach.reach(
            c.mode === "into"
              ? "two indexes over the text column into the live chunks"
              : c.mode === "cross"
                ? "two indexes over the text column crossing into a new chunk"
                : "two indexes over the text column in a new memtable",
          );
        }
        const keysAfter = arenas();
        const grew = keysAfter.filter((after, i) => after > (keysBefore[i] ?? 0)).length;
        if (textIndexes > 1 && grew > 1) keysReach.reach("two key arenas resize");
        if (textIndexes === 2 && indexes.length === 2 && grew === 2) {
          const first = need(keysAfter[0]),
            second = need(keysAfter[1]);
          if (first > second && second >= 2 ** 21) keysReach.reach("larger key arena first");
          if (second > first && first >= 2 ** 21) keysReach.reach("larger key arena last");
        }
        if (keysAfter.some((after, i) => after > (keysBefore[i] ?? 0) && after >= 2 ** 21))
          keysReach.reach("a key arena resize past 1 MiB");
        if (textGrew && grew > 0) keysReach.reach("a text arena resize beside a key arena resize");
        if (repeated > 0)
          keysReach.reach(
            c.mode === "fresh"
              ? "stored keys repeated in a new memtable"
              : "stored keys repeated in the live memtable",
          );
        if (c.mode !== "fresh")
          for (let i = 0; i < indexes.length; i++) {
            if (wouldResize[i] !== true) continue;
            keysReach.reach(
              keysAfter[i] === keysBefore[i]
                ? "a repeated key at a full key arena"
                : "a repeated key at a full key arena beside a new key",
            );
          }
        expect(used, "the step allocates within its exact charge").toBeLessThanOrEqual(exact);
        if (precise !== null) expect(used, "within its precise bound").toBeLessThanOrEqual(precise);
        const slack =
          1.5 * 2 ** 20 +
          64 * 1024 +
          indexes.length *
            (orderedSlabBytes(2049) + 512 + 16 * (2049 + Math.ceil((c.filled + count) / 32)));
        expect(
          exact,
          "its exact charge within one step's slack of what it allocates at its peak",
        ).toBeLessThanOrEqual(used + slack);
      }),
      { seed, numRuns },
    );
  }, 300_000);

it("reaches the key shapes it checks", () => {
  keysReach.assertReached();
});

/**
 * A repeated stored key at full key arrays (REPLAY_EXISTING_KEY_RECHARGE): four indexes over one
 * INT column, each delta holding 32,768 keys, the most a memtable filled by its own rows can hold
 * and still take a step (a fifth index puts it past `MEMTABLE_BYTES`; 65,536 rows is its row
 * limit). A row-empty memtable whose deltas an index backfill filled takes a step at any size, so
 * replay reaches more: six such deltas in testing/replay-stored-keys.test.ts (#124 review P3-3),
 * which rejects counting the key new with the generic slack. One new key
 * would double every delta's key arrays and slots while its arena (5 bytes a key) has room. The
 * step repeats a stored key: it adds an entry to each delta and grows no key array.
 *
 * Law: the memory page (docs/engine/memory.mdx "Opening after a crash"): a step is sized exactly,
 * a key the index already holds counted as one more entry for it, but for the key batch, the
 * leaves and the NULL lists; so its exact charge is at most what it uses plus those and the fixed
 * arrays' 64 KiB (the property above). Here the key batch is the one this step can make: one
 * 5-byte key per index never grows it past its first 4,096 bytes and 65 offsets, not the 1.5 MiB
 * a step's keys may reach. Priced as a new key in each delta (a lookup only when the arena would
 * resize), the step is charged about 0.94 MB an index of key arrays it never makes.
 */
it("a replay step repeating a stored key at full key arrays is charged no key growth", () => {
  const columns = [{ ...column("c0", INT), id: 0 } as unknown as ColumnDef];
  const indexes = Array.from({ length: 4 }, (_, i) => ({
    id: 100 + i,
    columnIds: [0],
  }));
  const def = tableDef(columns, indexes);
  const counter = counting();
  const memtable = new Memtable(
    1,
    0,
    1,
    columns,
    indexes.map((index) => index.id),
    counter.charge,
    MEMTABLE_ROWS,
    undefined,
    false,
    undefined,
    KEY_DELTA_OBJECT_BYTES,
  );
  const shape = { wide: false, tier: "safe" as const, specials: false, lengths: [0] };
  const none = new Set<number>();
  for (let at = 0; at < 32_768; at += 2048) {
    const rows = [vectorOf("int", 2048, shape, false, 10_000 + at)];
    memtable.append(rows, null, 0, 2048);
    putEntries(memtable, indexes, none, rows, 0, 2048, counter.charge);
  }
  // Row 12,345's key again.
  const input = [vectorOf("int", 1, shape, false, 10_000 + 12_345)];
  const lookup = lookupOf(def);
  const t: StepTable = {
    def,
    invalid: () => false,
    live: () => memtable,
    memtableRows: MEMTABLE_ROWS,
    replay: true,
    lookup,
    key: (vectors, columnId) => need(vectors[columnId]),
  };
  expect(takesRows(t, memtable, 1), "the live memtable takes the step").toBe(true);
  const delta = need(memtable.deltas.get(100));
  expect(delta.keyCount).toBe(32_768);
  expect(delta.appendKeyBytes(5), "a new key leaves the arena as it is").toBe(0);
  expect(delta.appendBytes(1, 1, 5), "a new key grows the key arrays").toBeGreaterThan(
    delta.appendBytes(0, 1, 0),
  );
  const plan = { rows: null, from: 0, count: 1 };
  const exact = stepCharge(t, input, plan) + replayEntryBytes(t, input, plan);
  const start = counter.held();
  counter.mark();
  memtable.append(input, null, 0, 1);
  putEntries(memtable, indexes, none, input, 0, 1, counter.charge, lookup());
  const used = counter.peakFrom(start);
  expect(delta.keyCount, "the key was stored").toBe(32_768);
  const slack =
    4096 +
    4 * 65 +
    64 * 1024 +
    indexes.length * (orderedSlabBytes(2049) + 512 + 16 * (2049 + Math.ceil(32_769 / 32)));
  expect(used, "the step allocates within its exact charge").toBeLessThanOrEqual(exact);
  expect(
    exact,
    "its exact charge within this step's slack of what it allocates at its peak",
  ).toBeLessThanOrEqual(used + slack);
});

/**
 * The long row at the chunk boundary (#70 round 18 gate, P3-1): 2,000 rows of 10 bytes in the
 * live memtable, then a step with one 1 MiB row. Row 47 fills the chunk: the step ends there (it
 * lands in the live chunk) or two rows more open the next chunk. Row 48 is the next chunk's first.
 * The old chunk's arena is priced for the rows that fit it (`arenaGrowth`'s `room`), and a new
 * chunk's from the rows after them (`openingParts`' `skip`), the long one included in each: one
 * row off either way, the step is charged a few KB for the 2 MiB arena it grows. Law: memtable
 * rule 2 (write/memtable.ts): every buffer is charged before it exists.
 */
it.each([
  [48, 47, false],
  [48, 47, true],
  [50, 47, false],
  [50, 47, true],
  [50, 48, false],
  [50, 48, true],
] as const)(
  "charges a long row at the chunk boundary (a step of %i rows, row %i long, NULLs %s)",
  (count, long, nulls) => {
    const columns = [{ ...column("v", TEXT), id: 0 } as unknown as ColumnDef];
    const def = tableDef(columns);
    const counter = counting();
    const memtable = new Memtable(1, 0, 1, columns, [], counter.charge);
    memtable.append(
      [texts(Array.from({ length: 2000 }, (_, k) => String(k).padEnd(10, "x")))],
      null,
      0,
      2000,
    );
    const input = [
      texts(
        Array.from({ length: count }, (_, k) =>
          k === long
            ? "y".repeat(2 ** 20)
            : nulls && k % 5 === 3
              ? null
              : String(k).padEnd(10, "x"),
        ),
      ),
    ];
    const t: StepTable = {
      def,
      invalid: () => false,
      live: () => memtable,
      memtableRows: undefined,
      replay: true,
      key: (vectors, columnId) => need(vectors[columnId]),
    };
    const plan = { rows: null, from: 0, count };
    const exact = stepCharge(t, input, plan) + replayEntryBytes(t, input, plan);
    const precise = liveStepBound({ ...t, bound: true }, input, plan);
    const start = counter.held();
    counter.mark();
    memtable.append(input, null, 0, count);
    const used = counter.peakFrom(start);
    expect(used, "the arena grows for the long row").toBeGreaterThanOrEqual(2 ** 21);
    expect(used, "the step allocates within its exact charge").toBeLessThanOrEqual(exact);
    // And no more than 64 KiB past it: one row too many priced into the old chunk charges the
    // long row's arena twice (#70 round 19 gate: 4,174,876 B for 2,105,604 B used).
    expect(exact, "its exact charge within 64 KiB of its peak").toBeLessThanOrEqual(
      used + 64 * 1024,
    );
    if (count === 48) {
      expect(memtable.chunks[0]?.length, "the step stays in the live chunk").toBe(1);
      expect(used, "within its precise bound").toBeLessThanOrEqual(need(precise));
    } else expect(memtable.chunks[0]?.length, "the step opens the next chunk").toBe(2);
  },
);

/** One row's equality key, as replay encodes it. */
function encodedKey(columns: readonly Vector[], row: number): Uint8Array {
  const batch = new KeyBatch({ allocate: () => true, free: () => undefined });
  try {
    const result = encodeKeyBatch(
      "equality",
      columns.map((vector) => ({ vector, direction: "asc" as const, nulls: "first" as const })),
      { length: row + 1, selection: null },
      batch,
      row,
    );
    expect(result.encoded).toBe(1);
    return batch.key(0).slice();
  } finally {
    batch.close();
  }
}

/**
 * Replay's entries skip a NULL tuple without encoding it and keep every other row's position
 * (#124 review P1-1). Rows: a key, (NULL, 1), a key, (x, NULL), (NULL, NULL), a key; row ids from
 * a list, so a row shifted by a skipped run lands on the wrong id.
 */
it("puts a step's keys past its NULL tuples at their own row ids", () => {
  const v = texts(["a", null, "b", "x", null, "c"]);
  const n = ints([1, 1, 2, null, null, 3], INT);
  const delta = new KeyDelta();
  const keys = new KeyBatch({ allocate: () => true, free: () => undefined });
  const rowIds = [70, 71, 72, 73, 74, 75];
  try {
    expect(
      putKeys(
        delta,
        [v, n].map((vector) => ({ vector, direction: "asc" as const, nulls: "first" as const })),
        0,
        6,
        keys,
        rowIds,
        0,
        9,
      ),
    ).toBe(3);
  } finally {
    keys.close();
  }
  for (const row of [0, 2, 5]) {
    const key = encodedKey([v, n], row);
    const slot = delta.find(key);
    expect(slot, `row ${String(row)}'s key`).toBeGreaterThanOrEqual(0);
    const entry = delta.head(slot);
    expect(delta.rowId(entry)).toBe(rowIds[row]);
    expect(delta.nextEntry(entry)).toBe(-1);
  }
  expect([delta.keyCount, delta.entryCount]).toEqual([3, 3]);
});

/**
 * A decimal key's priced width is its encoded width (#124 review P2-2; keys/key-encoding.ts
 * `KeyWriter.decimal`): every representation, sign, scale, trailing zeros and specials.
 */
for (const seed of seedsFor("next-decimal-key-bytes", [0x7c41]))
  it(`prices a decimal key at its encoded width (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            digits: fc.bigInt({ min: 0n, max: 10n ** 38n }),
            zeros: fc.integer({ min: 0, max: 20 }),
            negative: fc.boolean(),
            special: fc.constantFrom(0, 0, 0, 1, 2, 3),
            scale: fc.integer({ min: 0, max: 40 }),
          }),
          { minLength: 1, maxLength: 16 },
        ),
        fc.constantFrom("safe" as const, "int64" as const, "int128" as const, "wide" as const),
        (draws, repr) => {
          const limit =
            repr === "safe"
              ? 2n ** 53n - 1n
              : repr === "int64"
                ? 2n ** 63n - 1n
                : repr === "int128"
                  ? 2n ** 127n - 1n
                  : 10n ** 60n;
          const values = draws.map((d) => {
            let value = d.digits * 10n ** BigInt(d.zeros);
            while (value > limit) value /= 10n;
            return d.negative ? -value : value;
          });
          const coefficients =
            repr === "safe"
              ? { repr, values: Float64Array.from(values, Number) }
              : repr === "int64"
                ? { repr, values: BigInt64Array.from(values) }
                : repr === "wide"
                  ? { repr, values }
                  : (() => {
                      const limbs = new Uint32Array(4 * values.length);
                      values.forEach((value, k) => {
                        setInt128(limbs, k, value);
                      });
                      return { repr, limbs };
                    })();
          const vector: FlatVector = {
            form: "flat",
            type: TYPES.numeric,
            length: values.length,
            validity: null,
            data: {
              layout: "decimal",
              scale: null,
              scales: Uint16Array.from(draws, (d) => d.scale),
              coefficients,
              specials: draws.some((d) => d.special !== 0)
                ? Uint8Array.from(draws, (d) =>
                    d.special === 1
                      ? DecimalSpecial.nan
                      : d.special === 2
                        ? DecimalSpecial.positiveInfinity
                        : d.special === 3
                          ? DecimalSpecial.negativeInfinity
                          : DecimalSpecial.finite,
                  )
                : null,
            },
          };
          if (vector.data.layout !== "decimal") throw new Error("a decimal vector");
          for (let k = 0; k < values.length; k++)
            expect(1 + decimalKeyBytes(vector.data, k), `row ${String(k)}`).toBe(
              encodedKey([vector], k).length,
            );
        },
      ),
      { seed, numRuns: 200 },
    );
  });

/**
 * The lookup batch allocates only what was admitted for it (#124 review P2-1): a key longer than
 * the batch was sized for (past the catalog limit, which a valid index never holds) is refused
 * and counts as new; nothing is charged past `LookupBytes.size`, and every byte comes back.
 */
it("refuses a key longer than its lookup batch within the bytes admitted for it", () => {
  const width = 4096;
  const workspace = new LookupBytes();
  workspace.size = lookupBatchBytes(width);
  let peak = 0;
  const charge = {
    allocate: (bytes: number) => {
      const ok = workspace.allocate(bytes);
      peak = Math.max(peak, workspace.used);
      return ok;
    },
    free: (bytes: number) => {
      workspace.free(bytes);
    },
  };
  const lookup = new KeyLookup(charge, width);
  // Built charged: its key writer and the two hit arrays (`KeyLookup.hit`) a put reuses.
  expect(workspace.used).toBeGreaterThanOrEqual(width + 2 * 4 * LOOKUP_HITS);
  const long = texts(["x".repeat(2 * width)]);
  const key = encodedKey([long], 0);
  const delta = new KeyDelta();
  delta.add(key, 0, key.length, 0, 1, false);
  // Fill its arena so a new key of this length would resize it.
  for (let k = 1; delta.appendKeyBytes(key.length) === 0; k++) {
    const other = encodedKey([texts([String(k).padEnd(2 * width, "y")])], 0);
    delta.add(other, 0, other.length, k, 1, false);
  }
  const t = {
    replay: true,
    lookup: () => lookup,
    key: (vectors: readonly Vector[], columnId: number) => need(vectors[columnId]),
  } as unknown as StepTable;
  const priced = deltaKeys(t, [long], { rows: null, from: 0, count: 1 }, [0], delta);
  expect(priced.keys, "too long to look up: counted new").toBe(1);
  expect(peak, "never past what was admitted").toBeLessThanOrEqual(workspace.size);
  // A key that fits is found, at a full arena too.
  const fits = texts(["m".repeat(width - 100)]);
  const fitsKey = encodedKey([fits], 0);
  delta.add(fitsKey, 0, fitsKey.length, 99, 1, false);
  for (let k = 100; delta.appendKeyBytes(fitsKey.length) === 0; k++) {
    const other = encodedKey([texts([String(k).padEnd(width - 100, "z")])], 0);
    delta.add(other, 0, other.length, k, 1, false);
  }
  expect(deltaKeys(t, [fits], { rows: null, from: 0, count: 1 }, [0], delta).keys).toBe(0);
  lookup.close();
  expect(workspace.used).toBe(0);
});

/**
 * A step's put reuses what its pricing found (#124 r2 ruling, P2-3): rows whose keys pricing found
 * held are added to those keys without being encoded, hashed or compared again, and the delta ends
 * exactly as when every key is encoded (the same keys, entries and row ids by key). A put of other
 * key vectors than were priced takes nothing and finds its own keys.
 */
it("adds the held keys its pricing found without finding them again", () => {
  const free = { allocate: () => true, free: () => undefined };
  const stored = Array.from({ length: 16 }, (_, k) => `held ${String(k)}`);
  const fill = () => {
    const delta = new KeyDelta();
    stored.forEach((value, k) => {
      const key = encodedKey([texts([value])], 0);
      delta.add(key, 0, key.length, k, 1, false);
    });
    return delta;
  };
  // Held keys, a NULL, a new key between held rows and a held key again; 16 keys fill the delta's
  // first arrays. The new key is looked up last, so every held key's find changes the charge
  // (before it, the lookup would stop: one new key alone grows the arrays).
  const values = ["held 3", "held 9", null, "held 15", "new", "held 3"];
  const input = texts(values);
  const t = (lookup: KeyLookup) =>
    ({
      replay: true,
      lookup: () => lookup,
      key: (vectors: readonly Vector[], columnId: number) => need(vectors[columnId]),
    }) as unknown as StepTable;
  const put = (delta: KeyDelta, lookup: KeyLookup | undefined, vector = input) => {
    const keys = new KeyBatch(free);
    try {
      return putKeys(
        delta,
        [{ vector, direction: "asc", nulls: "first" }],
        0,
        values.length,
        keys,
        [50, 51, 52, 53, 54, 55],
        0,
        2,
        lookup,
      );
    } finally {
      keys.close();
    }
  };
  const chains = (delta: KeyDelta) =>
    [...stored, "new"].map((value) => {
      const slot = delta.find(encodedKey([texts([value])], 0));
      const ids: number[] = [];
      for (let e = slot < 0 ? -1 : delta.head(slot); e >= 0; e = delta.nextEntry(e))
        ids.push(delta.rowId(e));
      return ids;
    });
  const plain = fill();
  expect(put(plain, undefined)).toBe(5);
  const reused = fill(),
    lookup = new KeyLookup(free, 4096);
  expect(reused.appendBytes(4, 5, 40), "new keys would grow the delta").toBeGreaterThan(
    reused.appendBytes(0, 5, 0),
  );
  expect(deltaKeys(t(lookup), [input], { rows: null, from: 0, count: 6 }, [0], reused).keys).toBe(
    1,
  );
  const find = vi.spyOn(reused, "find");
  expect(put(reused, lookup)).toBe(5);
  // One find, the new key's (`add`); the held rows, the repeated "held 3" too, took their
  // slots from pricing.
  expect(find).toHaveBeenCalledTimes(1);
  expect([reused.keyCount, reused.entryCount]).toEqual([plain.keyCount, plain.entryCount]);
  expect(chains(reused)).toEqual(chains(plain));
  // Priced over one vector, put from another of the same shape: nothing reused.
  const other = fill(),
    again = new KeyLookup(free, 4096);
  deltaKeys(t(again), [input], { rows: null, from: 0, count: 6 }, [0], other);
  const swapped = texts(["held 4", "held 8", null, "held 14", "new", "held 4"]);
  expect(put(other, again, swapped)).toBe(5);
  const expected = fill();
  put(expected, undefined, swapped);
  expect(chains(other)).toEqual(chains(expected));
  lookup.close();
  again.close();
});

/**
 * Pricing stops looking keys up once no find can change the step's charge (#124 r2 gate P2-1: an
 * ordinary narrow-key log looked up 53,248 keys on reopen and found none). `appendBytes` is
 * monotone in keys and key bytes, so when the charge with every key not yet looked up found equals
 * the charge with none found, the rest stay counted new and the charge is still exact.
 */
it("stops looking keys up once no find can change the charge", () => {
  const free = { allocate: () => true, free: () => undefined };
  const delta = new KeyDelta();
  for (let k = 0; k < 16; k++) {
    const key = encodedKey([texts([`held ${String(k)}`])], 0);
    delta.add(key, 0, key.length, k, 1, false);
  }
  // 64 new keys and, last, a held one: the new keys alone grow the delta, past its full arrays.
  const values = [...Array.from({ length: 64 }, (_, k) => `new ${String(k)}`), "held 7"];
  const input = texts(values);
  const lookup = new KeyLookup(free, 4096);
  const t = {
    replay: true,
    lookup: () => lookup,
    key: (vectors: readonly Vector[], columnId: number) => need(vectors[columnId]),
  } as unknown as StepTable;
  const find = vi.spyOn(delta, "find");
  const priced = deltaKeys(t, [input], { rows: null, from: 0, count: values.length }, [0], delta);
  const finds = find.mock.calls.length;
  find.mockRestore();
  // Every key looked up: 64 new, one held, and their encoded bytes.
  let held = 0,
    heldBytes = 0,
    all = 0;
  values.forEach((value) => {
    const key = encodedKey([texts([value])], 0);
    all += key.length;
    if (delta.find(key) >= 0) {
      held++;
      heldBytes += key.length;
    }
  });
  expect(held).toBe(1);
  // It stops at the first miss after which the charge with every key left found is the charge
  // with none found, before the held key, which is never looked up.
  const sizes = values.map((value) => encodedKey([texts([value])], 0).length);
  const none = delta.appendBytes(values.length, values.length, all);
  let stop = 0,
    seen = 0;
  while (delta.appendBytes(stop, values.length, seen) !== none) seen += sizes[stop++] ?? 0;
  expect(stop).toBeGreaterThan(1);
  expect(stop).toBeLessThan(values.length - 1);
  expect(finds).toBe(stop);
  expect(priced.entries).toBe(values.length);
  expect(
    delta.appendBytes(priced.keys, priced.entries, priced.keyBytes),
    "the same charge as finding every held key",
  ).toBe(delta.appendBytes(values.length - held, values.length, all - heldBytes));
  lookup.close();
});

/**
 * The record a step's put reuses is bounded and charged (#124 r2 gate P2-1): `KeyLookup` builds
 * its two arrays of `LOOKUP_HITS` rows from its charge, before any hit, and allocates nothing
 * more. Held rows past them are not recorded; the put encodes and finds those as before, and the
 * delta ends the same.
 */
it("records at most LOOKUP_HITS held rows and encodes the rest", () => {
  let used = 0;
  const charge = {
    allocate: (bytes: number) => {
      used += bytes;
      return true;
    },
    free: (bytes: number) => {
      used -= bytes;
    },
  };
  const free = { allocate: () => true, free: () => undefined };
  const fill = () => {
    const delta = new KeyDelta();
    for (let k = 0; k < 16; k++) {
      const key = encodedKey([texts([`held ${String(k)}`])], 0);
      delta.add(key, 0, key.length, k, 1, false);
    }
    return delta;
  };
  // 100 held rows past the record: 16 held keys, each repeated.
  const rows = LOOKUP_HITS + 100;
  const input = texts(Array.from({ length: rows }, (_, k) => `held ${String(k % 16)}`));
  const put = (delta: KeyDelta, lookup: KeyLookup | undefined) => {
    const keys = new KeyBatch(free);
    try {
      return putKeys(
        delta,
        [{ vector: input, direction: "asc", nulls: "first" }],
        0,
        rows,
        keys,
        null,
        100,
        2,
        lookup,
      );
    } finally {
      keys.close();
    }
  };
  const lookup = new KeyLookup(charge, 4096);
  const built = used;
  expect(built, "its arrays charged when built").toBeGreaterThanOrEqual(4096 + 8 * LOOKUP_HITS);
  const t = {
    replay: true,
    lookup: () => lookup,
    key: (vectors: readonly Vector[], columnId: number) => need(vectors[columnId]),
  } as unknown as StepTable;
  const reused = fill();
  expect(deltaKeys(t, [input], { rows: null, from: 0, count: rows }, [0], reused).keys).toBe(0);
  const find = vi.spyOn(reused, "find");
  expect(put(reused, lookup)).toBe(rows);
  expect(find.mock.calls.length, "only the rows past the record found again").toBe(100);
  find.mockRestore();
  expect(used, "nothing allocated past what it was built with").toBe(built);
  const plain = fill();
  put(plain, undefined);
  const chains = (delta: KeyDelta) =>
    Array.from({ length: 16 }, (_, k) => {
      const ids: number[] = [];
      const slot = delta.find(encodedKey([texts([`held ${String(k)}`])], 0));
      for (let e = delta.head(slot); e >= 0; e = delta.nextEntry(e)) ids.push(delta.rowId(e));
      return ids;
    });
  expect([reused.keyCount, reused.entryCount]).toEqual([plain.keyCount, plain.entryCount]);
  expect(chains(reused)).toEqual(chains(plain));
  lookup.close();
  expect(used, "every byte given back").toBe(0);
});
