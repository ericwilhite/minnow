/**
 * A live insert step's key batch (LIVE_KEY_BATCH_UNADMITTED_GROWTH): write/engine.ts
 * `WritePathImpl.keys`, the one key batch every statement encodes into, grew from 4 KiB as a step's
 * keys were encoded and was in no step's charge. Now a live step is charged its growth
 * (write/step-charge.ts `liveKeyBatchBytes`), sized from the live key bound (`keyBytes`), and the
 * writer goes back to its first 4 KiB once a step's keys are used (write/transaction.ts `#encode`).
 *
 * Law: memtable rule 2, what a step uses is within its charge; and GOVERNOR-WAIT-POLICY point 5
 * with write/step-hold.test.ts G1, an admitted step that completes alone completes beside other
 * waiting work (its deterministic case is there: "completes a live insert whose keys grow the key
 * batch beside a reader admitted after it").
 *
 * - The live key bound is never below what a key encodes to (keys/key-encoding.ts
 *   `encodeKeyBatch`), for every key type a stored row may hold. So is replay's, exact or bound.
 * - Generated live inserts through the engine: each step allocates, in the row account from its
 *   admission to its end (`stepStored`), within the need its hold keeps (`holdRowsWhileWaiting`).
 */
import type { Undo } from "./transaction.js";
import { deleteOrderWork } from "./referential-order.js";
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import type { ColumnDef } from "../access/catalog.js";
import { ConflictKind } from "../access/modify.js";
import { encodeKeyBatch, KeyBatch, KeyWriter } from "../keys/key-encoding.js";
import {
  createReach,
  LIVE_KEY_BATCH_REACH,
  LIVE_KEY_WRITER_STEPS_REACH,
  LIVE_UPDATE_KEPT_KEYS_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import type { EnumType, PhysicalType } from "../types.js";
import { setInt128 } from "../vector/int128.js";
import {
  BATCH_TARGET_BYTES,
  DecimalSpecial,
  type FlatVector,
  type Vector,
} from "../vector/vector.js";
import { need } from "./bytes.js";
import { WriteCredits } from "./credits.js";
import { WritePathImpl } from "./engine.js";
import type { Grant } from "../memory/governor.js";
import { ViewIndex } from "./view.js";
import { KeyDelta } from "./key-hash.js";
import { MarkTable } from "./mark-table.js";
import { MEMTABLE_BYTES, Memtable } from "./memtable.js";
import { deleteGrowth, keyBytes, type StepTable } from "./step-charge.js";

/**
 * A delete step's charge, term by term, as the engine computes it (write/transaction.ts calls
 * these through the module): `deleteMetadata`'s key copies, what it adds for the table's indexes
 * (the same step with none), and `deleteGrowth`'s marks, what it adds for the marks it is quoted
 * (the same step with none). `changeHistory` holds each against what its step does.
 */
const deleteCharges = vi.hoisted(() => ({
  copies: null as ((bytes: number) => void) | null,
  marks: null as ((bytes: number) => void) | null,
}));
vi.mock("./step-charge.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./step-charge.js")>();
  return {
    ...actual,
    deleteMetadata(t: StepTable, d: Parameters<typeof actual.deleteMetadata>[1]) {
      const bytes = actual.deleteMetadata(t, d);
      const bare = Object.create(t, { def: { value: { ...t.def, indexes: [] } } }) as StepTable;
      deleteCharges.copies?.(bytes - actual.deleteMetadata(bare, d));
      return bytes;
    },
    deleteGrowth(t: StepTable, d: Parameters<typeof actual.deleteGrowth>[1], marks: number) {
      const bytes = actual.deleteGrowth(t, d, marks);
      deleteCharges.marks?.(bytes - actual.deleteGrowth(t, d, 0));
      return bytes;
    },
  };
});
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locatedRowsOf,
  locators,
  rowsOf,
  rules,
  tableDef,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

/**
 * The reads a statement makes of stored rows and index pages, marked where they are entered: the
 * target rows' read (write/rows.ts `readRows`), an index's holders scanned (write/index-scan.ts
 * `scanIndexHolders`), and the view's index readers (`ViewIndex`: arbiter resolution, foreign-key
 * and unique checks). They grow the row account on demand, outside any step; their funding is R*
 * PR 4's (LIVE_WRITE_TARGET_READS_UNADMITTED). `watchSteps` counts what grows while one runs as
 * its own tally, and any other growth outside a step as a failure.
 */
const reads = vi.hoisted(() => {
  /** `enter`: called as the outermost marked read begins. */
  const state = { depth: 0, enter: null as (() => void) | null };
  const scope = <A extends unknown[], R>(read: (...args: A) => R) =>
    function (this: unknown, ...args: A): R {
      if (state.depth++ === 0) state.enter?.();
      let result: R;
      try {
        result = read.apply(this, args);
      } catch (error) {
        state.depth--;
        throw error;
      }
      if (!(result instanceof Promise)) {
        state.depth--;
        return result;
      }
      return result.finally(() => {
        state.depth--;
      }) as R;
    };
  return { state, scope };
});
vi.mock("./rows.js", async (importOriginal) => {
  const real = await importOriginal<typeof import("./rows.js")>();
  // An UPDATE reads whole rows, a DELETE its keys' columns: the same read of the target rows.
  return {
    ...real,
    readRows: reads.scope(real.readRows),
    readRowColumns: reads.scope(real.readRowColumns),
  };
});
vi.mock("./index-scan.js", async (importOriginal) => {
  const real = await importOriginal<typeof import("./index-scan.js")>();
  return { ...real, scanIndexHolders: reads.scope(real.scanIndexHolders) };
});
{
  const readers = ViewIndex.prototype as unknown as Record<string, (...args: unknown[]) => unknown>;
  for (const name of ["resolve", "resolveRange", "countRange", "probe", "holders"])
    readers[name] = reads.scope(need(readers[name]));
}
/** What the marked reads grew the row account by outside any step: the most in one statement. */
const readTally = { statements: 0, largest: 0, kind: "" };

type KeyKind =
  | "bool"
  | "int16"
  | "int32"
  | "date"
  | "int64"
  | "time"
  | "timestamp"
  | "float32"
  | "float64"
  | "numeric"
  | "interval"
  | "uuid"
  | "text"
  | "bytes"
  | "enum";
const MOOD: EnumType = { kind: "enum", name: "mood", labels: ["sad", "ok", "happy"] };
const KEY_TYPES: Record<KeyKind, PhysicalType> = {
  bool: { kind: "bool" },
  int16: { kind: "int32", bits: 16 },
  int32: { kind: "int32", bits: 32 },
  date: { kind: "date" },
  int64: { kind: "int64" },
  time: { kind: "time" },
  timestamp: { kind: "timestamp", zoned: false },
  float32: { kind: "float32" },
  float64: { kind: "float64" },
  numeric: { kind: "decimal", precision: null, scale: null },
  interval: { kind: "interval" },
  uuid: { kind: "uuid" },
  text: TEXT,
  bytes: { kind: "bytes" },
  enum: MOOD,
};
const KINDS = Object.keys(KEY_TYPES) as KeyKind[];
const INT128_MAX = 2n ** 127n - 1n;

/** A varlen value: its length and where its 0x00 bytes fall (escaped as two bytes). */
interface Bytes {
  readonly length: number;
  readonly zeros: "none" | "all" | "every third";
}
type Raw = boolean | number | bigint | Bytes | Numeric | Interval | Uint8Array;
interface Numeric {
  readonly coefficient: bigint;
  readonly scale: number;
  readonly special: 0 | 1 | 2 | 3;
}
interface Interval {
  readonly months: number;
  readonly days: number;
  readonly micros: bigint;
}

/** A NUMERIC column's coefficient tier, at most 128 bits: what a stored row may hold. */
type Tier = "safe" | "int64" | "int128";
const tierMaximum: Record<Tier, bigint> = {
  safe: 2n ** 53n - 1n,
  int64: 2n ** 63n - 1n,
  int128: INT128_MAX,
};

function valueOf(kind: KeyKind): fc.Arbitrary<Raw> {
  switch (kind) {
    case "bool":
      return fc.boolean();
    case "int16":
      return fc.integer({ min: -32_768, max: 32_767 });
    case "int32":
    case "date":
      return fc.integer();
    case "int64":
    case "time":
    case "timestamp":
      return fc.oneof(
        fc.bigInt({ min: -(2n ** 53n) + 1n, max: 2n ** 53n - 1n }),
        fc.bigInt({ min: -(2n ** 63n), max: 2n ** 63n - 1n }),
      );
    case "float32":
    case "float64":
      return fc.double();
    case "numeric":
      return fc.record({
        // Up to 39 digits, trailing zeros or none: 2^127 − 1 is the stored ceiling.
        coefficient: fc.oneof(
          fc.bigInt({ min: -INT128_MAX, max: INT128_MAX }),
          fc.bigInt({ min: -(10n ** 18n), max: 10n ** 18n }),
          fc.integer({ min: 1, max: 38 }).map((digits) => 10n ** BigInt(digits)),
        ),
        scale: fc.integer({ min: 0, max: 1000 }),
        special: fc.constantFrom(
          0 as const,
          0 as const,
          0 as const,
          1 as const,
          2 as const,
          3 as const,
        ),
      });
    case "interval":
      return fc.record({
        months: fc.integer(),
        days: fc.integer(),
        micros: fc.bigInt({ min: -(2n ** 63n), max: 2n ** 63n - 1n }),
      });
    case "uuid":
      return fc.uint8Array({ minLength: 16, maxLength: 16 });
    case "text":
    case "bytes":
    case "enum":
      return fc.record({
        // Short, up to 4 KiB, or at a single-column text index's limit (16,384 characters).
        length: fc.oneof(
          fc.integer({ min: 0, max: 64 }),
          fc.integer({ min: 0, max: 4096 }),
          fc.integer({ min: 16_000, max: 16_384 }),
        ),
        zeros: fc.constantFrom("none" as const, "all" as const, "every third" as const),
      });
  }
}

function bytesOf(b: Bytes, seed: number): Uint8Array {
  const out = new Uint8Array(b.length);
  for (let k = 0; k < b.length; k++)
    out[k] =
      b.zeros === "all" || (b.zeros === "every third" && k % 3 === 0) ? 0 : 97 + ((k + seed) % 26);
  return out;
}

/** A flat vector of `kind` holding `values` (null for NULL); a NUMERIC column in `tier`. */
function keyVector(kind: KeyKind, values: ReadonlyArray<Raw | null>, tier: Tier): FlatVector {
  const type = KEY_TYPES[kind],
    n = values.length;
  let validity: Uint32Array | null = null;
  if (values.some((v) => v === null)) {
    const bits = new Uint32Array(Math.ceil(n / 32));
    values.forEach((v, k) => {
      if (v !== null) bits[k >>> 5] = (bits[k >>> 5] ?? 0) | (1 << (k & 31));
    });
    validity = bits;
  }
  const at = <T>(k: number, fallback: T) => (values[k] ?? fallback) as T;
  const vector = (data: FlatVector["data"]): FlatVector => ({
    form: "flat",
    type,
    length: n,
    validity,
    data,
  });
  switch (kind) {
    case "bool":
      return vector({
        layout: "bool",
        values: Uint8Array.from(values, (v) => (v === true ? 1 : 0)),
      });
    case "int16":
    case "int32":
    case "date":
      return vector({ layout: "i32", values: Int32Array.from(values, (_, k) => at(k, 0)) });
    case "int64":
    case "time":
    case "timestamp": {
      const big = values.map((_, k) => at(k, 0n));
      const safe = big.every((v) => v >= -(2n ** 53n) + 1n && v <= 2n ** 53n - 1n);
      return vector({
        layout: "int64",
        values: safe
          ? { repr: "safe", values: Float64Array.from(big, Number) }
          : { repr: "int64", values: BigInt64Array.from(big) },
      });
    }
    case "float32":
      return vector({ layout: "f32", values: Float32Array.from(values, (_, k) => at(k, 0)) });
    case "float64":
      return vector({ layout: "f64", values: Float64Array.from(values, (_, k) => at(k, 0)) });
    case "numeric": {
      const raws = values.map((_, k) => at<Numeric>(k, { coefficient: 0n, scale: 0, special: 0 }));
      const limit = tierMaximum[tier];
      const coefficients = raws.map(({ coefficient }) => {
        let c = coefficient < 0n ? -coefficient : coefficient;
        while (c > limit) c /= 10n;
        return coefficient < 0n ? -c : c;
      });
      const limbs = new Uint32Array(4 * n);
      if (tier === "int128") coefficients.forEach((c, k) => setInt128(limbs, k, c));
      return vector({
        layout: "decimal",
        scale: null,
        scales: Uint16Array.from(raws, (r) => r.scale),
        coefficients:
          tier === "safe"
            ? { repr: "safe", values: Float64Array.from(coefficients, Number) }
            : tier === "int64"
              ? { repr: "int64", values: BigInt64Array.from(coefficients) }
              : { repr: "int128", limbs },
        specials: Uint8Array.from(raws, (r) =>
          r.special === 1
            ? DecimalSpecial.nan
            : r.special === 2
              ? DecimalSpecial.positiveInfinity
              : r.special === 3
                ? DecimalSpecial.negativeInfinity
                : DecimalSpecial.finite,
        ),
      });
    }
    case "interval": {
      const raws = values.map((_, k) => at<Interval>(k, { months: 0, days: 0, micros: 0n }));
      const safe = raws.every((r) => r.micros >= -(2n ** 53n) + 1n && r.micros <= 2n ** 53n - 1n);
      return vector({
        layout: "interval",
        months: Int32Array.from(raws, (r) => r.months),
        days: Int32Array.from(raws, (r) => r.days),
        micros: safe
          ? { repr: "safe", values: Float64Array.from(raws, (r) => Number(r.micros)) }
          : { repr: "int64", values: BigInt64Array.from(raws, (r) => r.micros) },
      });
    }
    case "uuid": {
      const bytes = new Uint8Array(16 * n);
      values.forEach((_, k) => {
        bytes.set(at(k, new Uint8Array(16)), 16 * k);
      });
      return vector({ layout: "fixed16", bytes });
    }
    case "text":
    case "bytes":
    case "enum": {
      const parts = values.map((_, k) => bytesOf(at<Bytes>(k, { length: 0, zeros: "none" }), k));
      const offsets = new Int32Array(n + 1);
      parts.forEach((p, k) => (offsets[k + 1] = (offsets[k] ?? 0) + p.length));
      const bytes = new Uint8Array(offsets[n] ?? 0);
      parts.forEach((p, k) => bytes.set(p, offsets[k] ?? 0));
      return vector({ layout: "varlen", bytes, offsets });
    }
  }
}

/** Row `row`'s equality key over `columns`, as the write path encodes it. */
function encodedKey(columns: readonly Vector[], row: number): number {
  const keys = new KeyBatch({ allocate: () => true, free: () => undefined });
  try {
    const result = encodeKeyBatch(
      "equality",
      columns.map((vector) => ({ vector, direction: "asc" as const, nulls: "first" as const })),
      { length: row + 1, selection: null },
      keys,
      row,
    );
    expect(result.encoded).toBe(1);
    return keys.key(0).length;
  } finally {
    keys.close();
  }
}

const keyTable = (extra: Partial<StepTable>) =>
  ({ key: (vectors: readonly Vector[], id: number) => need(vectors[id]), ...extra }) as StepTable;

for (const seed of seedsFor("next-live-key-bound", [0x7b01, 0x7b02]))
  it(`bounds every stored key type's encoded length (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc
          .array(
            fc.record({
              kind: fc.constantFrom(...KINDS),
              tier: fc.constantFrom("safe" as const, "int64" as const, "int128" as const),
            }),
            { minLength: 1, maxLength: 3 },
          )
          .chain((columns) =>
            fc.record({
              columns: fc.constant(columns),
              rows: fc.array(
                fc.tuple(
                  ...columns.map(({ kind }) =>
                    fc.oneof(
                      { weight: 1, arbitrary: fc.constant(null) },
                      { weight: 4, arbitrary: valueOf(kind) },
                    ),
                  ),
                ),
                { minLength: 1, maxLength: 4 },
              ),
            }),
          ),
        ({ columns, rows }) => {
          const vectors = columns.map(({ kind, tier }, c) =>
            keyVector(
              kind,
              rows.map((row) => row[c] ?? null),
              tier,
            ),
          );
          const ids = columns.map((_, c) => c);
          for (let r = 0; r < rows.length; r++) {
            const plan = { rows: null, from: r, count: 1 };
            const encoded = encodedKey(vectors, r);
            expect(encoded, "the live bound").toBeLessThanOrEqual(
              keyBytes(keyTable({}), vectors, plan, ids),
            );
            expect(encoded, "replay's bound").toBeLessThanOrEqual(
              keyBytes(keyTable({ replay: true, bound: true }), vectors, plan, ids),
            );
            expect(encoded, "replay's exact count").toBeLessThanOrEqual(
              keyBytes(keyTable({ replay: true }), vectors, plan, ids),
            );
          }
        },
      ),
      { seed, numRuns: 200 },
    );
  }, 300_000);

const reach = createReach("live key batch", LIVE_KEY_BATCH_REACH);

/** One admitted live step: the row account's allocation at its last hold (`holdRowsWhileWaiting`:
 * relief before it may free or flush, and the step allocates only once its full need is held), the
 * most it reached after, and the most that hold let it reach (its floor). */
interface LiveStep {
  start: number;
  peak: number;
  floor: number;
  loaned: number;
  keys: number;
  offsets: boolean;
  memtables: number;
  opened: boolean;
  /** A delete step's charge for its key copies (`deleteMetadata`), and the key bytes its undo
   * entries copied; -1: not a delete step. */
  copiesCharged: number;
  copied: number;
  /** A delete step's charge for its marks (`deleteGrowth`), and what its mark tables grew. */
  marksCharged: number;
  marksGrew: number;
}

/** Watches each admitted live step of `path`'s write owner until `stop`. */
function watchSteps(memtables: () => number) {
  const steps: LiveStep[] = [];
  let current: LiveStep | null = null;
  let instrumented: object | null = null;
  let allocated = 0;
  const credits = WriteCredits.prototype as unknown as {
    holdRowsWhileWaiting: (this: WriteCredits, bytes: number) => () => void;
  };
  const engine = WritePathImpl.prototype as unknown as {
    admit: (...args: unknown[]) => unknown;
    admitAtOnce: (bytes: number, step: object) => boolean;
    stepStored: (step?: object) => void;
  };
  const writer = KeyWriter.prototype as unknown as { reset: (this: KeyWriter) => void };
  const offsets = KeyBatch.prototype as unknown as {
    reserveOffsets: (this: KeyBatch, entries: number) => boolean;
  };
  const marks = MarkTable.prototype as unknown as {
    set: (this: MarkTable, position: number, seq: number) => MarkTable;
  };
  // The undo log of the statement running (`undoOf`), and where the step began in it.
  let undo: (() => readonly Undo[]) | null = null;
  let undoStart = 0;
  // A delete step's copies are charged as its admission's argument, before `admit` runs.
  let copiesPending = -1;
  deleteCharges.copies = (bytes) => {
    copiesPending = Math.max(0, copiesPending) + bytes;
  };
  deleteCharges.marks = (bytes) => {
    if (current !== null) current.marksCharged = bytes;
  };
  const saved = {
    set: marks.set,
    hold: credits.holdRowsWhileWaiting,
    admit: engine.admit,
    admitAtOnce: engine.admitAtOnce,
    stepStored: engine.stepStored,
    reset: writer.reset,
    reserve: offsets.reserveOffsets,
  };
  // Row-account growth outside any step while `armed` (a statement runs), and where it was made;
  // inside a marked read (`reads`), its peak above the account as that read began is tallied apart.
  const outside = { bytes: 0, armed: false, where: "", base: 0, read: 0 };
  reads.state.enter = () => {
    outside.base = allocated;
  };
  credits.holdRowsWhileWaiting = function (bytes) {
    const rows = this.rows as unknown as { allocated: number };
    if (instrumented !== rows) {
      instrumented = rows;
      allocated = rows.allocated;
      Object.defineProperty(rows, "allocated", {
        configurable: true,
        enumerable: true,
        get: () => allocated,
        set: (value: number) => {
          if (current === null && outside.armed && value > allocated) {
            if (reads.state.depth > 0) outside.read = Math.max(outside.read, value - outside.base);
            else {
              outside.bytes += value - allocated;
              outside.where ||= String(new Error().stack).split("\n").slice(2, 7).join(" <- ");
            }
          }
          allocated = value;
          if (current !== null) current.peak = Math.max(current.peak, value + current.loaned);
        },
      });
    }
    if (current !== null) {
      const loaned = (this.rows as unknown as { loaned: number }).loaned;
      current.start = current.peak = allocated + loaned;
      current.floor = allocated + loaned + bytes;
      current.loaned = loaned;
    }
    return saved.hold.call(this, bytes);
  };
  const begin = () => {
    current = {
      start: -1,
      peak: 0,
      floor: 0,
      loaned: 0,
      keys: 0,
      offsets: false,
      memtables: memtables(),
      opened: false,
      copiesCharged: copiesPending,
      copied: 0,
      marksCharged: -1,
      marksGrew: 0,
    };
    copiesPending = -1;
    undoStart = undo?.().length ?? 0;
    steps.push(current);
  };
  engine.admit = function (this: unknown, ...args: unknown[]) {
    begin();
    return saved.admit.apply(this, args);
  };
  // A step that never waits (`#takeScratch`): held, and kept to its hold, as any other.
  engine.admitAtOnce = function (this: unknown, bytes, step) {
    begin();
    if (saved.admitAtOnce.call(this, bytes, step)) return true;
    current = null;
    steps.pop();
    return false;
  };
  engine.stepStored = function (this: unknown, step?: object) {
    if (current !== null) {
      current.opened = memtables() > current.memtables;
      for (const entry of undo?.().slice(undoStart) ?? [])
        if (entry.kind === "deletes") for (const keys of entry.keys) current.copied += keys.bytes;
    }
    current = null;
    saved.stepStored.call(this, step);
  };
  writer.reset = function () {
    if (current !== null) current.keys = Math.max(current.keys, this.bytes.length);
    saved.reset.call(this);
  };
  marks.set = function (position, seq) {
    const before = this.bytes;
    const result = saved.set.call(this, position, seq);
    if (current !== null) current.marksGrew += this.bytes - before;
    return result;
  };
  offsets.reserveOffsets = function (entries) {
    if (current !== null && entries > this.offsets.length) current.offsets = true;
    return saved.reserve.call(this, entries);
  };
  return {
    steps,
    outside,
    /** The undo log whose key copies the steps of the statement running are held to. */
    undoOf(log: typeof undo) {
      undo = log;
    },
    /** Arms the outside-a-step watch for one statement. */
    arm() {
      outside.bytes = outside.read = 0;
      outside.where = "";
      outside.armed = true;
    },
    stop() {
      reads.state.enter = null;
      deleteCharges.copies = deleteCharges.marks = null;
      undo = null;
      marks.set = saved.set;
      credits.holdRowsWhileWaiting = saved.hold;
      engine.admit = saved.admit;
      engine.admitAtOnce = saved.admitAtOnce;
      engine.stepStored = saved.stepStored;
      writer.reset = saved.reset;
      offsets.reserveOffsets = saved.reserve;
    },
  };
}

type Kind = "text" | "int" | "bytes";
const statement = fc.record({
  rows: fc.oneof(
    fc.constant(1),
    fc.integer({ min: 1, max: 64 }),
    fc.integer({ min: 65, max: 300 }),
    fc.integer({ min: 1024, max: 2048 }),
  ),
  widths: fc.array(
    fc.oneof(
      fc.integer({ min: 0, max: 64 }),
      fc.integer({ min: 0, max: 4096 }),
      fc.integer({ min: 4000, max: 8192 }),
    ),
    { minLength: 4, maxLength: 4 },
  ),
  nulls: fc.array(fc.constantFrom(0, 0, 2, 5), { minLength: 5, maxLength: 5 }),
  /** One text column's values toward its index's key limit (16,384 characters), 64 rows at most. */
  wide: fc.option(fc.integer({ min: 12_000, max: 16_000 })),
  /** A foreign-key value past its support index's key limit: the index is invalidated, the
   * statement fails its check (23503), and its child keys were the step's widest. */
  overLimit: fc.boolean(),
});
const stores = fc.record({
  kinds: fc.array(fc.constantFrom<Kind>("text", "text", "int", "bytes"), {
    minLength: 1,
    maxLength: 4,
  }),
  indexes: fc.array(fc.record({ first: fc.nat(), second: fc.option(fc.nat(), { freq: 3 }) }), {
    maxLength: 3,
  }),
  memtableRows: fc.constantFrom(undefined, 512),
  fk: fc.option(fc.integer({ min: 1, max: 3000 }), { freq: 2 }),
  statements: fc.array(statement, { minLength: 1, maxLength: 4 }),
});

/** Each index's encoded key bytes over `columns`' first `count` rows (`encodedKey`, row by row). */
function indexKeyBytes(columns: readonly Vector[], ids: readonly number[], count: number): number {
  const vectors = ids.map((c) => need(columns[c]));
  let bytes = 0;
  for (let r = 0; r < count; r++) {
    let isNull = false;
    for (const v of vectors)
      if (
        v.form === "flat" &&
        v.validity !== null &&
        ((v.validity[r >>> 5] ?? 0) & (1 << (r & 31))) === 0
      )
        isNull = true;
    if (!isNull) bytes += encodedKey(vectors, r);
  }
  return bytes;
}

for (const seed of seedsFor("next-live-key-batch", [0x7b11, 0x7b12, 0x7b13]))
  it(`charges each live step its key batch (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(stores, async (s) => {
        reach.beginHistory();
        const h = new Harness("strict", "sim", s.memtableRows, undefined, {
          merges: { mode: "off" },
        });
        let table = 0;
        const path = await h.open();
        const watch = watchSteps(() => path.state().tables.get(table)?.memtables.length ?? 0);
        const failures: string[] = [];
        try {
          const kinds = s.kinds;
          let parent = 0;
          if (s.fk !== null)
            await autocommit(path, async (st) => {
              parent =
                (
                  await st.changeCatalog({
                    kind: "createTable",
                    table: tableInput("parent", [column("k", TEXT, false)]),
                  })
                ).id ?? 0;
            });
          const parentKey = (r: number) => String(r % 64).padEnd(s.fk ?? 0, "p");
          if (s.fk !== null)
            await autocommit(path, (st) =>
              st
                .table(parent)
                .insert(batch(texts(Array.from({ length: 64 }, (_, r) => parentKey(r)))), null),
            );
          const fkColumn = kinds.length;
          await autocommit(path, async (st) => {
            table =
              (
                await st.changeCatalog({
                  kind: "createTable",
                  table: tableInput(
                    "child",
                    [
                      ...kinds.map((kind, c) =>
                        column(
                          `c${String(c)}`,
                          kind === "int" ? INT : kind === "bytes" ? KEY_TYPES.bytes : TEXT,
                        ),
                      ),
                      ...(s.fk === null ? [] : [column("p", TEXT)]),
                    ],
                    {
                      primaryKey: null,
                      ...(s.fk === null
                        ? {}
                        : {
                            foreignKeys: [
                              {
                                name: "child_parent",
                                columns: [fkColumn],
                                parentTableId: parent,
                                parentIndexId: path.catalog.table(parent)?.primaryKey ?? 0,
                                onDelete: "noAction",
                                enforced: true,
                              },
                            ],
                          }),
                    } as never,
                  ),
                })
              ).id ?? 0;
          });
          const columnIds = need(path.catalog.table(table)).columns.map((c) => c.id);
          const indexColumns: number[][] = [];
          for (const [i, index] of s.indexes.entries()) {
            const first = index.first % kinds.length;
            const second = index.second === null ? null : index.second % kinds.length;
            const positions = second === null || second === first ? [first] : [first, second];
            indexColumns.push(positions);
            await autocommit(path, async (st) => {
              await st.changeCatalog({
                kind: "createIndex",
                index: {
                  name: `ix${String(i)}`,
                  tableId: table,
                  columnIds: positions.map((p) => need(columnIds[p])),
                  unique: false,
                  role: "secondary",
                },
              });
            });
          }
          let total = 0;
          for (const [n, st] of s.statements.entries()) {
            const wide = st.wide !== null && kinds.includes("text");
            let rows = wide ? Math.min(st.rows, 64) : st.rows;
            const widths = kinds.map((_, c) => st.widths[c] ?? 0);
            const wideColumn = wide ? kinds.indexOf("text") : -1;
            if (wide) widths[wideColumn] = st.wide ?? 0;
            const rowBytes = widths.reduce((sum, w) => sum + w, 0) + (s.fk ?? 0);
            rows = Math.max(1, Math.min(rows, Math.floor((8 << 20) / Math.max(1, rowBytes))));
            const vectors = kinds.map((kind, c) => {
              if (kind === "int")
                return ints(Array.from({ length: rows }, (_, r) => (total + r) * 7));
              const values = Array.from({ length: rows }, (_, r) =>
                (st.nulls[c] ?? 0) > 0 && (r + c) % (st.nulls[c] ?? 1) === 0
                  ? null
                  : String(total + r).padEnd((widths[c] ?? 0) + ((r * 31) % 17), "x"),
              );
              const vector = texts(values);
              return kind === "bytes" ? { ...vector, type: KEY_TYPES.bytes } : vector;
            });
            const overLimit = s.fk !== null && st.overLimit;
            if (s.fk !== null)
              vectors.push(
                texts(
                  Array.from({ length: rows }, (_, r) =>
                    overLimit && r === 0
                      ? "o".repeat(17_000)
                      : (st.nulls[4] ?? 0) > 0 && r % (st.nulls[4] ?? 1) === 0
                        ? null
                        : parentKey(total + r),
                  ),
                ),
              );
            const first = watch.steps.length;
            const insert = () =>
              autocommit(path, (tx) => tx.table(table).insert(batch(...vectors), null));
            if (overLimit)
              expect(
                await insert().then(
                  () => null,
                  (error: unknown) => (error as { sqlState?: string }).sqlState,
                ),
                "the over-limit key has no parent",
              ).toBe("23503");
            else await insert();
            total += rows;
            const keyBytes = indexColumns.map((ids) => indexKeyBytes(vectors, ids, rows));
            const widest = keyBytes.indexOf(Math.max(...keyBytes));
            if (widest > 0 && (keyBytes[widest] ?? 0) > 4096)
              reach.reach("the widest index is not the first");
            if (overLimit) {
              const fkBytes = indexKeyBytes(vectors, [fkColumn], rows);
              const valid = indexColumns.filter(
                (ids, i) => !ids.includes(fkColumn) && (keyBytes[i] ?? 0) >= 0,
              );
              if (valid.every((ids) => indexKeyBytes(vectors, ids, rows) < fkBytes))
                reach.reach("a foreign key's child keys are the widest");
            }
            for (const [k, step] of watch.steps.slice(first).entries()) {
              if (step.start < 0) continue;
              if (step.keys > 4096) reach.reach("the batch grows past 4 KiB");
              if (step.keys >= BATCH_TARGET_BYTES)
                reach.reach("the batch reaches the batch target");
              if (step.offsets) reach.reach("the offsets grow");
              if (step.opened) reach.reach("a step opens a new memtable");
              if (step.peak > step.floor)
                failures.push(
                  `statement ${String(n)} step ${String(k)}: ${String(rows)} rows, used ${String(step.peak - step.start)} past its hold by ${String(step.peak - step.floor)} (batch ${String(step.keys)})`,
                );
            }
          }
        } finally {
          watch.stop();
          await h.close();
        }
        expect(failures, "each step allocates within its hold").toEqual([]);
      }),
      { seed, numRuns: 32 },
    );
  }, 1_800_000);

const writerSteps = createReach("live key writer steps", LIVE_KEY_WRITER_STEPS_REACH);

type Change = "delete" | "updateKey" | "updateOther" | "upsert" | "cascade";
const change = fc.record({
  kind: fc.constantFrom<Change>("delete", "updateKey", "updateOther", "upsert", "cascade"),
  count: fc.oneof(
    fc.constant(1),
    fc.integer({ min: 2, max: 64 }),
    fc.integer({ min: 65, max: 300 }),
    fc.constant(2048),
  ),
  width: fc.oneof(fc.integer({ min: 0, max: 64 }), fc.integer({ min: 1000, max: 6000 })),
});
const changeStores = fc.record({
  /** The primary key's text width: arbiter and referenced keys are its. */
  keyWidth: fc.oneof(fc.integer({ min: 1, max: 16 }), fc.integer({ min: 100, max: 3000 })),
  /** Indexed text columns, one index each. */
  widths: fc.array(
    fc.oneof(fc.integer({ min: 0, max: 64 }), fc.integer({ min: 1000, max: 6000 })),
    { minLength: 1, maxLength: 2 },
  ),
  rows: fc.oneof(fc.integer({ min: 1, max: 300 }), fc.integer({ min: 1024, max: 2400 })),
  memtableRows: fc.constantFrom(undefined, 512),
  /** Another table's foreign key references the primary key (it holds no rows). */
  referenced: fc.boolean(),
  /** Each row references one of 16 parent rows, ON DELETE CASCADE. */
  cascade: fc.boolean(),
  /** With `cascade`: a second key of each row to the parent rows, NO ACTION and NULL. What the
   * cascade deletes no longer refuses, so the actions run in PostgreSQL's order (`#inOrder`). */
  ordered: fc.boolean(),
  /** An index made after the rows: tombstones then open a memtable of the new schema. */
  lateIndex: fc.boolean(),
  /** The rows flushed to durable groups before the changes. */
  flushed: fc.boolean(),
  /** A change feed is open: updates and deletes capture their primary keys' re-keys. */
  rekeys: fc.boolean(),
  changes: fc.array(change, { minLength: 1, maxLength: 4 }),
});

type ChangeStore = typeof changeStores extends fc.Arbitrary<infer T> ? T : never;

/** One history of `s`'s statements, checked as the property below states; its failures. */
async function changeHistory(s: ChangeStore): Promise<string[]> {
  const h = new Harness("strict", "sim", s.memtableRows, undefined, {
    merges: { mode: "off" },
  });
  let table = 0;
  const path = await h.open();
  const watch = watchSteps(() => path.state().tables.get(table)?.memtables.length ?? 0);
  const failures: string[] = [];
  try {
    if (s.rekeys) void path.changes;
    let parent = 0;
    if (s.cascade) {
      await autocommit(path, async (st) => {
        parent =
          (
            await st.changeCatalog({
              kind: "createTable",
              table: tableInput("parent", [column("k", TEXT, false)]),
            })
          ).id ?? 0;
      });
      await autocommit(path, (st) =>
        st
          .table(parent)
          .insert(batch(texts(Array.from({ length: 16 }, (_, r) => `p${String(r)}`))), null),
      );
    }
    const width = s.widths.length;
    await autocommit(path, async (st) => {
      table =
        (
          await st.changeCatalog({
            kind: "createTable",
            table: tableInput(
              "t",
              [
                column("id", TEXT, false),
                ...s.widths.map((_, c) => column(`v${String(c)}`, TEXT)),
                column("n", INT),
                ...(s.cascade ? [column("p", TEXT)] : []),
                ...(s.cascade && s.ordered ? [column("q", TEXT)] : []),
              ],
              s.cascade
                ? {
                    foreignKeys: [
                      {
                        name: "t_parent",
                        columns: [width + 2],
                        parentTableId: parent,
                        parentIndexId: path.catalog.table(parent)?.primaryKey ?? 0,
                        onDelete: "cascade",
                        onUpdate: "follow",
                        enforced: true,
                      },
                      ...(s.ordered
                        ? [
                            {
                              name: "t_kept",
                              columns: [width + 3],
                              parentTableId: parent,
                              parentIndexId: path.catalog.table(parent)?.primaryKey ?? 0,
                              onDelete: "noAction" as const,
                              onUpdate: "follow" as const,
                              enforced: true,
                            },
                          ]
                        : []),
                    ],
                  }
                : {},
            ),
          })
        ).id ?? 0;
    });
    if (s.referenced)
      await autocommit(path, async (st) => {
        await st.changeCatalog({
          kind: "createTable",
          table: tableInput("ref", [column("r", TEXT)], {
            primaryKey: null,
            foreignKeys: [
              {
                name: "ref_t",
                columns: [0],
                parentTableId: table,
                parentIndexId: path.catalog.table(table)?.primaryKey ?? 0,
                onDelete: "noAction",
                enforced: true,
              },
            ],
          } as never),
        });
      });
    const columnIds = need(path.catalog.table(table)).columns.map((c) => c.id);
    const createIndexes = async () => {
      for (let c = 0; c < width; c++)
        await autocommit(path, async (st) => {
          await st.changeCatalog({
            kind: "createIndex",
            index: {
              name: `v${String(c)}`,
              tableId: table,
              columnIds: [need(columnIds[c + 1])],
              unique: false,
              role: "secondary",
            },
          });
        });
    };
    if (!s.lateIndex) await createIndexes();
    const rowBytes = s.keyWidth + s.widths.reduce((sum, w) => sum + w, 0);
    const rows = Math.max(1, Math.min(s.rows, Math.floor((6 << 20) / Math.max(1, rowBytes))));
    const id = (r: number) => `${String(r)}:`.padEnd(s.keyWidth, "k");
    const original = (value: string) => Number(value.slice(0, value.indexOf(":")));
    const values = (ids: readonly number[], c: number, w: number, tag: string) =>
      texts(ids.map((r) => (r % 5 === c ? null : `${tag}${String(r)}`.padEnd(w, "v"))));
    for (let from = 0; from < rows; from += 2048) {
      const ids = Array.from({ length: Math.min(2048, rows - from) }, (_, k) => from + k);
      await autocommit(path, (st) =>
        st
          .table(table)
          .insert(
            batch(
              texts(ids.map(id)),
              ...s.widths.map((w, c) => values(ids, c, w, "a")),
              ints(ids),
              ...(s.cascade ? [texts(ids.map((r) => `p${String(r % 16)}`))] : []),
              ...(s.cascade && s.ordered ? [texts(ids.map(() => null))] : []),
            ),
            null,
          ),
      );
    }
    if (s.lateIndex) await createIndexes();
    if (s.flushed) await path.quiesce();
    const alive = new Set(Array.from({ length: rows }, (_, r) => r));
    const deletedParents = new Set<number>();
    for (const [n, c] of s.changes.entries()) {
      const tx = await path.begin();
      const st = tx.statement({ rules });
      const first = watch.steps.length;
      const live = await locatedRowsOf(st.view, table, 1);
      const target = live.slice(0, Math.min(c.count, 2048));
      const located = target.map((row) => row.locator);
      const ids = target.map((row) => original(String(row.values[0])));
      const segments = (
        st as unknown as {
          current(): { internalTable(t: number): { segments: Array<{ kind: string }> } };
        }
      )
        .current()
        .internalTable(table).segments;
      let parentsNow: number[] = [];
      const chunks = deleteOrderWork.batchedWrites;
      watch.undoOf(() => (tx as unknown as { undo: Undo[] }).undo);
      watch.arm();
      try {
        if (c.kind === "delete") {
          if (located.length > 0)
            await st.table(table).delete(batch(locators(located, table)), null);
        } else if (c.kind === "updateKey" || c.kind === "updateOther") {
          if (located.length > 0)
            await st
              .table(table, {
                assigned: [need(columnIds[c.kind === "updateKey" ? 1 : width + 1])],
              })
              .update(
                batch(
                  locators(located, table),
                  c.kind === "updateKey"
                    ? values(ids, -1, c.width, `u${String(n)}`)
                    : ints(ids.map((r) => r + n)),
                ),
                null,
              );
        } else if (c.kind === "upsert") {
          const proposed = Array.from({ length: Math.max(1, ids.length) }, (_, k) =>
            k % 2 === 0 && k < ids.length ? id(need(ids[k])) : id(rows + 1000 * (n + 1) + k),
          );
          const out = {
            kinds: new Uint8Array(proposed.length),
            locators: new Float64Array(proposed.length),
            earlier: new Int32Array(proposed.length),
            indexIds: new Int32Array(proposed.length),
          };
          const vectors = [
            texts(proposed),
            ...s.widths.map(() => texts(proposed.map(() => null))),
            ints(proposed.map(() => 0)),
            ...(s.cascade ? [texts(proposed.map(() => null))] : []),
            ...(s.cascade && s.ordered ? [texts(proposed.map(() => null))] : []),
          ];
          await st
            .table(table)
            .conflicts(batch(...vectors), [path.catalog.table(table)?.primaryKey ?? 0], out);
          proposed.forEach((_, k) => {
            const taken = k % 2 === 0 && k < ids.length;
            if (out.kinds[k] !== (taken ? ConflictKind.existing : ConflictKind.none))
              failures.push(
                `statement ${String(n)}: arbiter row ${String(k)} decided ${String(out.kinds[k])}`,
              );
          });
        } else if (s.cascade) {
          const per = Math.max(1, Math.round((16 * c.count) / Math.max(1, rows)));
          parentsNow = Array.from({ length: 16 }, (_, k) => k)
            .filter((k) => !deletedParents.has(k))
            .slice(0, per);
          const parents = (await locatedRowsOf(st.view, parent)).filter((row) =>
            parentsNow.includes(Number(String(row.values[0]).slice(1))),
          );
          if (parents.length > 0)
            await st.table(parent).delete(
              batch(
                locators(
                  parents.map((row) => row.locator),
                  parent,
                ),
              ),
              null,
            );
        }
        await st.end();
      } catch (error) {
        watch.outside.armed = false;
        st.rollback();
        tx.rollback();
        throw error;
      }
      watch.outside.armed = false;
      if (watch.outside.bytes > 0)
        failures.push(
          `statement ${String(n)} (${c.kind}): ${String(watch.outside.bytes)} B outside a step at ${watch.outside.where}`,
        );
      if (watch.outside.read > 0) {
        readTally.statements++;
        if (watch.outside.read > readTally.largest) {
          readTally.largest = watch.outside.read;
          readTally.kind = `${c.kind}, ${String(located.length)} rows`;
        }
      }
      const undo = (tx as unknown as { undo: Undo[] }).undo;
      if (
        undo.some(
          (entry) =>
            entry.kind === "deletes" &&
            Array.isArray(entry.liveRekeys) &&
            entry.liveRekeys.some((effect) => effect !== null && effect !== "reset"),
        )
      )
        writerSteps.reach("a re-key capture taken");
      await (
        await tx.commit(null)
      ).durable;
      const deleting = c.kind === "delete" || (c.kind === "cascade" && s.cascade);
      if (c.kind === "delete") for (const r of ids) alive.delete(r);
      if (c.kind === "cascade" && s.cascade) {
        for (const k of parentsNow) deletedParents.add(k);
        for (const r of [...alive]) if (deletedParents.has(r % 16)) alive.delete(r);
      }
      if (c.kind === "delete" && located.length === 2048)
        writerSteps.reach("a delete chunk of 2,048 rows");
      if (deleting && located.some((at) => segments[Math.floor(at / 65_536)]?.kind === "group"))
        writerSteps.reach("a delete marks rows of a durable group");
      if (c.kind === "delete" && s.referenced && located.length > 0)
        writerSteps.reach("a delete encodes referenced keys");
      if (c.kind === "cascade" && parentsNow.length > 0 && located.length > 0)
        writerSteps.reach("a cascade delete");
      if (deleteOrderWork.batchedWrites > chunks)
        writerSteps.reach("a cascade in PostgreSQL's order, a chunk at a time");
      const mine = watch.steps.slice(first);
      if (c.kind.startsWith("update") && mine.length > 0 && located.length > 0)
        writerSteps.reach("an update's halves share a step");
      if (c.kind === "updateKey" && located.length > 0)
        writerSteps.reach("an update changes an indexed key");
      // Its tombstones and new versions share each kept key (LIVE_KEY_WRITER_UNSTEPPED (a)).
      if (
        c.kind === "updateOther" &&
        located.length > 0 &&
        (s.keyWidth >= 100 || s.widths.some((w) => w >= 1000))
      )
        writerSteps.reach("an update keeps wide index keys");
      for (const [k, step] of mine.entries()) {
        if (step.start < 0) continue;
        if (deleting && step.keys > 4096)
          writerSteps.reach("a delete's key batch grows past 4 KiB");
        if (deleting && step.opened) writerSteps.reach("tombstones open a memtable");
        if (c.kind === "upsert" && step.keys > 4096) writerSteps.reach("arbiter keys past 4 KiB");
        // Term by term (memtable rule 2): the hold's slack must not hide a term charged too little.
        if (step.copied > 0) writerSteps.reach("a delete step copies keys into its undo entries");
        if (step.marksGrew > 0) writerSteps.reach("a delete step's mark tables grow");
        if (step.copied > Math.max(0, step.copiesCharged))
          failures.push(
            `statement ${String(n)} (${c.kind}, ${String(located.length)} rows) step ${String(k)}: its undo entries copied ${String(step.copied)} B of keys, charged ${String(step.copiesCharged)}`,
          );
        if (step.marksGrew > Math.max(0, step.marksCharged))
          failures.push(
            `statement ${String(n)} (${c.kind}, ${String(located.length)} rows) step ${String(k)}: its mark tables grew ${String(step.marksGrew)} B, charged ${String(step.marksCharged)}`,
          );
        if (step.peak > step.floor)
          failures.push(
            `statement ${String(n)} (${c.kind}, ${String(located.length)} rows) step ${String(k)}: used ${String(step.peak - step.start)} past its hold by ${String(step.peak - step.floor)} (batch ${String(step.keys)})`,
          );
      }
      const view = path.pin();
      try {
        const now = (await locatedRowsOf(view, table, 1)).map((row) =>
          original(String(row.values[0])),
        );
        expect(
          now.sort((a, b) => a - b),
          `rows after statement ${String(n)}`,
        ).toEqual([...alive].sort((a, b) => a - b));
      } finally {
        view.release();
      }
    }
  } finally {
    watch.stop();
    await h.close();
  }
  return failures;
}

/**
 * LIVE_KEY_WRITER_UNSTEPPED: a live DELETE (its tombstones, marks, key batch and key copies), an
 * UPDATE (its delete half and parent-key checks, in its insert half's step), an ON DELETE CASCADE
 * and an ON CONFLICT arbiter check are each admitted a step before they allocate. Each such step
 * allocates within the need its hold keeps, as an insert's does, and nothing grows the row account
 * outside a step while a statement runs (it did: each of these charged it on demand). Every
 * statement's rows are checked against a model of which rows live.
 */
for (const seed of seedsFor("next-live-key-writer-steps", [0x7c11, 0x7c12, 0x7c13]))
  it(`charges each live delete, update and arbiter step what it allocates (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(changeStores, async (s) => {
        writerSteps.beginHistory();
        expect(
          await changeHistory(s),
          "each step allocates within its hold, and none outside a step and its reads",
        ).toEqual([]);
      }),
      { seed, numRuns: 24 },
    );
  }, 1_800_000);

/**
 * Seed 0x7c11's counterexample, pinned: a one-row DELETE with a change feed open. Its re-key
 * capture took 13,366 B from the row account on demand inside the delete's step, 2,362 B past the
 * step's hold; the capture's capped need is now reserved beside the step (`#reserveRekeys`).
 */
it("keeps a one-row DELETE's live re-key capture within its step's hold", async () => {
  writerSteps.beginHistory();
  expect(
    await changeHistory({
      keyWidth: 1,
      widths: [1000],
      rows: 1,
      memtableRows: undefined,
      referenced: false,
      cascade: false,
      ordered: false,
      lateIndex: false,
      flushed: false,
      rekeys: true,
      changes: [{ kind: "delete", count: 1, width: 0 }],
    }),
  ).toEqual([]);
}, 60_000);

/**
 * A DELETE of more parents than are put in row order in place, whose two keys each refuse nothing:
 * the lists that merge the two keys' checks are the statement's own working memory, and held too.
 */
it("holds what puts a large DELETE's checks of two referenced keys in row order", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, { merges: { mode: "off" } });
  const path = await h.open();
  const watch = watchSteps(() => 0);
  try {
    let parent = 0;
    await autocommit(path, async (st) => {
      parent =
        (
          await st.changeCatalog({
            kind: "createTable",
            table: tableInput("p", [column("id", INT, false), column("u", INT)], {
              unique: [{ name: "p_u", columns: [1] }],
            }),
          })
        ).id ?? 0;
    });
    const indexes = need(path.catalog.table(parent)).indexes;
    await autocommit(path, async (st) => {
      await st.changeCatalog({
        kind: "createTable",
        table: tableInput("c", [column("a", INT), column("b", INT)], {
          primaryKey: null,
          foreignKeys: indexes.map((index, k) => ({
            name: `c_${String(k)}`,
            columns: [k],
            parentTableId: parent,
            parentIndexId: index.id,
            onDelete: "noAction" as const,
            onUpdate: "follow" as const,
            enforced: true,
          })),
        }),
      });
    });
    const ids = Array.from({ length: 5_000 }, (_, k) => k);
    await autocommit(path, (st) => st.table(parent).insert(batch(ints(ids), ints(ids)), null));
    const tx = await path.begin();
    const st = tx.statement({ rules });
    const located = (await locatedRowsOf(st.view, parent)).map((row) => row.locator);
    const admitted = vi.spyOn(WritePathImpl.prototype, "admitAtOnce");
    watch.arm();
    for (let from = 0; from < located.length; from += 2048)
      await st
        .table(parent)
        .delete(batch(locators(located.slice(from, from + 2048), parent)), null);
    await st.end();
    watch.outside.armed = false;
    expect(
      admitted.mock.calls.map(([bytes]) => bytes),
      "one reference of each check",
    ).toEqual([2 * 5_000 * 8]);
    admitted.mockRestore();
    expect(watch.outside.bytes, watch.outside.where).toBe(0);
    for (const step of watch.steps.filter(({ start }) => start >= 0))
      expect(step.peak).toBeLessThanOrEqual(step.floor);
    await (
      await tx.commit(null)
    ).durable;
    const view = path.pin();
    try {
      expect(await rowsOf(view, parent)).toEqual([]);
    } finally {
      view.release();
    }
  } finally {
    watch.stop();
    await h.close();
  }
}, 60_000);

const reservations = fc.record({
  kind: fc.constantFrom<"delete" | "update">("delete", "update"),
  rows: fc.integer({ min: 1, max: 40 }),
  keyWidth: fc.integer({ min: 1, max: 64 }),
  /** Once the change's step is admitted, the row account keeps only that step's hold, the
   * writer's idle accounts are spent, and another holder takes every free byte. */
  squeeze: fc.boolean(),
});

/**
 * A live re-key capture is optional and never delays or fails a write: its capped need is reserved
 * beside its step when the memory is there at once (`EngineHooks.reserveBeside`, which never waits),
 * and the capture taken; otherwise the step runs alone and every row resets, as a refused capture
 * always has. The write is the same either way, and nothing waits for the capture.
 */
for (const seed of seedsFor("next-live-rekey-reservation", [0x7c21, 0x7c22]))
  it(`takes a live re-key capture beside its step, or resets its rows when the memory is not there (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(reservations, async (s) => {
        writerSteps.beginHistory();
        const h = new Harness("strict", "sim", undefined, undefined, { merges: { mode: "off" } });
        const path = await h.open();
        const governor = h.governor;
        const engine = WritePathImpl.prototype as unknown as {
          admit: (...args: unknown[]) => unknown;
          stepStored: (step?: object) => void;
          reserveBeside: (bytes: number) => boolean;
        };
        const credits = WriteCredits.prototype as unknown as {
          holdRowsWhileWaiting: (this: WriteCredits, bytes: number) => () => void;
        };
        const saved = {
          admit: engine.admit,
          stepStored: engine.stepStored,
          reserveBeside: engine.reserveBeside,
          hold: credits.holdRowsWhileWaiting,
        };
        // The newest step hold's floor on the row account (`WriteCredits.rowWaitFloor`).
        let floor = 0;
        let tookAll = false;
        let other: Grant | null = null;
        const undo: Array<() => void> = [];
        const reserved: boolean[] = [];
        const ease = () => {
          other?.close();
          other = null;
          for (const step of undo.splice(0)) step();
        };
        try {
          void path.changes;
          let t = 0;
          await autocommit(path, async (st) => {
            t =
              (
                await st.changeCatalog({
                  kind: "createTable",
                  table: tableInput("t", [column("id", TEXT, false), column("n", INT)]),
                })
              ).id ?? 0;
          });
          const ids = Array.from({ length: s.rows }, (_, r) => r);
          await autocommit(path, (st) =>
            st
              .table(t)
              .insert(
                batch(texts(ids.map((r) => `${String(r)}:`.padEnd(s.keyWidth, "k"))), ints(ids)),
                null,
              ),
          );
          const n = need(path.catalog.table(t)?.columns[1]).id;
          const tx = await path.begin();
          const st = tx.statement({ rules });
          const located = (await locatedRowsOf(st.view, t, 1)).map((row) => row.locator);
          let squeezed = false;
          credits.holdRowsWhileWaiting = function (bytes) {
            floor = this.rows.allocated + this.rows.loaned + bytes;
            return saved.hold.call(this, bytes);
          };
          engine.admit = function (this: unknown, ...args: unknown[]) {
            const admitted = saved.admit.apply(this, args);
            const squeeze = () => {
              if (!s.squeeze || squeezed) return;
              squeezed = true;
              const [rows, , commits, merge] = path.writerHoldings().grants;
              const beyond = need(rows).held - floor;
              if (beyond > 0) need(rows).release(beyond);
              for (const grant of [commits, merge]) {
                if (grant === undefined) continue;
                const idle = grant.held - grant.allocated - grant.loaned;
                if (idle > 0 && grant.allocate(idle)) undo.push(() => grant.free(idle));
              }
              other = governor.tryAdmit({
                label: "another holder",
                minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
                spillable: false,
              });
              tookAll = other !== null;
            };
            if (admitted instanceof Promise) return admitted.then(squeeze);
            squeeze();
            return admitted;
          };
          engine.stepStored = function (this: unknown, step?: object) {
            saved.stepStored.call(this, step);
            ease();
          };
          engine.reserveBeside = function (this: unknown, bytes: number) {
            const result = saved.reserveBeside.call(this, bytes);
            reserved.push(result);
            return result;
          };
          const waitsBefore = path.maintenance.rowWaits;
          try {
            if (s.kind === "delete") await st.table(t).delete(batch(locators(located, t)), null);
            else
              await st
                .table(t, { assigned: [n] })
                .update(batch(locators(located, t), ints(ids.map((r) => r + 1))), null);
            await st.end();
          } catch (error) {
            st.rollback();
            tx.rollback();
            throw error;
          }
          // Every row's capture; a record whose rows were reset together says so once.
          const captures = (tx as unknown as { undo: Undo[] }).undo.flatMap((entry): unknown[] => {
            if (entry.kind !== "deletes") return [];
            const { liveRekeys } = entry;
            return entry.rowIds.map((_, k) =>
              typeof liveRekeys === "string" ? liveRekeys : liveRekeys?.[k],
            );
          });
          await (
            await tx.commit(null)
          ).durable;
          expect(path.maintenance.rowWaits - waitsBefore, "nothing waited").toBe(0);
          expect(captures).toHaveLength(s.rows);
          if (s.squeeze) {
            expect(tookAll, "another holder took every free byte").toBe(true);
            expect(reserved, "the reservation was refused at once").toEqual([false]);
            expect(captures.every((capture) => capture === "reset")).toBe(true);
            writerSteps.reach("a re-key reservation refused, the rows reset");
          } else {
            expect(reserved, "the reservation was taken").toEqual([true]);
            expect(captures[0], "the first row's capture").not.toBe("reset");
            writerSteps.reach("a re-key capture taken");
          }
          const view = path.pin();
          try {
            const now = (await rowsOf(view, t)).map((row) => Number(row[1])).sort((a, b) => a - b);
            expect(now).toEqual(s.kind === "delete" ? [] : ids.map((r) => r + 1));
          } finally {
            view.release();
          }
          expect(path.failure).toBeNull();
        } finally {
          engine.admit = saved.admit;
          engine.stepStored = saved.stepStored;
          engine.reserveBeside = saved.reserveBeside;
          credits.holdRowsWhileWaiting = saved.hold;
          ease();
          await h.close();
        }
      }),
      { seed, numRuns: 12 },
    );
  }, 600_000);

/**
 * The writer goes back to its first 4 KiB once a step's keys are used (write/transaction.ts
 * `#encode`): a writer left grown held credit no hold kept between statements, and the next step's
 * charge sizes its growth from 4 KiB. 100 keys of 4,003 B grow it to 512 KiB; once the statement
 * ends the batch keeps only what it keeps between batches (`KeyBatch.residentBytes`).
 */
it("keeps no grown key writer between statements", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, { merges: { mode: "off" } });
  try {
    const path = await h.open();
    let table = 0;
    await autocommit(path, async (st) => {
      table =
        (
          await st.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("k", TEXT)], { primaryKey: null }),
          })
        ).id ?? 0;
    });
    const k = need(need(path.catalog.table(table)).columns[0]).id;
    await autocommit(path, async (st) => {
      await st.changeCatalog({
        kind: "createIndex",
        index: { name: "k", tableId: table, columnIds: [k], unique: false, role: "secondary" },
      });
    });
    // The writer's size as its keys reach the index (`KeyDelta.add` and `addOrderedBatch` read
    // them from its buffer).
    let grown = 0;
    const delta = KeyDelta.prototype as unknown as {
      add: (this: KeyDelta, bytes: Uint8Array, ...rest: unknown[]) => unknown;
      addOrderedBatch: (this: KeyDelta, bytes: Uint8Array, ...rest: unknown[]) => unknown;
    };
    const { add, addOrderedBatch } = delta;
    delta.add = function (bytes, ...rest) {
      grown = Math.max(grown, bytes.length);
      return add.call(this, bytes, ...rest);
    };
    delta.addOrderedBatch = function (bytes, ...rest) {
      grown = Math.max(grown, bytes.length);
      return addOrderedBatch.call(this, bytes, ...rest);
    };
    try {
      await autocommit(path, (st) =>
        st
          .table(table)
          .insert(
            batch(texts(Array.from({ length: 100 }, (_, r) => String(r).padEnd(4000, "k")))),
            null,
          ),
      );
    } finally {
      delta.add = add;
      delta.addOrderedBatch = addOrderedBatch;
    }
    expect(grown, "the statement's keys grew the writer").toBeGreaterThanOrEqual(512 * 1024);
    expect(path.keys.retainedBytes, "what the batch keeps between statements").toBe(
      path.keys.residentBytes,
    );
  } finally {
    await h.close();
  }
}, 60_000);

/**
 * A key past the batch target through the engine (LIVE_KEY_PAST_TARGET): `#ensure` grows the
 * writer to exactly what each of the key's later columns needs, beside the buffer it replaces, so
 * the batch holds up to twice the key. One row of a bytea of zero bytes (escaped to twice its
 * length) and an INT, where no other term of the step's charge has room for the difference:
 * - a tuple with a NULL into an index over both, whose key delta and arena already have room (81
 *   rows of 13,000 zero bytes first). No index limit counts the tuple, so its 1.8 MB key is
 *   encoded, then skipped. Charged its bound plus half a power of two, the step used 791,239 B past
 *   its hold, and completed;
 * - an enforced foreign key's child key of 2 MiB (its support index invalidated over the key
 *   limit), after a row whose arena has room for it. It used 1,047,384 B past its hold, then failed
 *   its check (23503).
 */
const BYTES = KEY_TYPES.bytes;
function zeroBytes(lengths: ReadonlyArray<number | null>, fill = 0): FlatVector {
  const offsets = new Int32Array(lengths.length + 1);
  lengths.forEach((n, k) => (offsets[k + 1] = (offsets[k] ?? 0) + (n ?? 0)));
  const validity = lengths.includes(null) ? new Uint32Array(Math.ceil(lengths.length / 32)) : null;
  lengths.forEach((n, k) => {
    if (validity !== null && n !== null)
      validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
  });
  return {
    form: "flat",
    type: BYTES,
    length: lengths.length,
    validity,
    data: {
      layout: "varlen",
      bytes: new Uint8Array(offsets[lengths.length] ?? 0).fill(fill),
      offsets,
    },
  };
}
for (const route of ["a tuple with a NULL", "a foreign key's child key"] as const)
  it(`charges a key past the batch target its regrowth (${route})`, async () => {
    const h = new Harness("strict", "sim", undefined, undefined, { merges: { mode: "off" } });
    let table = 0;
    const path = await h.open();
    const watch = watchSteps(() => path.state().tables.get(table)?.memtables.length ?? 0);
    try {
      const columns = [column("a", BYTES), column("b", INT)];
      if (route === "a tuple with a NULL") {
        await autocommit(path, async (s) => {
          table =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("t", columns, { primaryKey: null }),
              })
            ).id ?? 0;
        });
        const ids = need(path.catalog.table(table)).columns.map((c) => c.id);
        await autocommit(path, async (s) => {
          await s.changeCatalog({
            kind: "createIndex",
            index: { name: "ab", tableId: table, columnIds: ids, unique: false, role: "secondary" },
          });
        });
        const rows = Array.from({ length: 81 }, (_, r) => r);
        await autocommit(path, (s) =>
          s.table(table).insert(batch(zeroBytes(rows.map(() => 13_000)), ints(rows)), null),
        );
      } else {
        let parent = 0;
        await autocommit(path, async (s) => {
          parent =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("parent", [column("a", BYTES, false), column("b", INT, false)], {
                  primaryKey: [0, 1],
                }),
              })
            ).id ?? 0;
        });
        await autocommit(path, async (s) => {
          table =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("child", columns, {
                  primaryKey: null,
                  foreignKeys: [
                    {
                      name: "child_parent",
                      columns: [0, 1],
                      parentTableId: parent,
                      parentIndexId: path.catalog.table(parent)?.primaryKey ?? 0,
                      onDelete: "noAction",
                      enforced: true,
                    },
                  ],
                } as never),
              })
            ).id ?? 0;
        });
        await autocommit(path, (s) =>
          s.table(table).insert(batch(zeroBytes([3 << 20], 120), ints([null])), null),
        );
      }
      const first = watch.steps.length;
      const insert = () =>
        autocommit(path, (s) =>
          route === "a tuple with a NULL"
            ? s.table(table).insert(batch(zeroBytes([900 << 10]), ints([null])), null)
            : s.table(table).insert(batch(zeroBytes([(1 << 20) - 32]), ints([7])), null),
        );
      if (route === "a tuple with a NULL") await insert();
      else
        expect(
          await insert().then(
            () => null,
            (error: unknown) => (error as { sqlState?: string }).sqlState,
          ),
          "the child key has no parent",
        ).toBe("23503");
      const steps = watch.steps.slice(first).filter((step) => step.start >= 0);
      expect(steps.length).toBe(1);
      for (const step of steps) {
        expect(step.keys, "the key passed the batch target").toBeGreaterThan(BATCH_TARGET_BYTES);
        expect(step.peak - step.floor, "the step allocates within its hold").toBeLessThanOrEqual(0);
      }
    } finally {
      watch.stop();
      await h.close();
    }
  }, 60_000);

/**
 * One 8 MiB text value past the batch target with no later column, through the engine at a 104 MiB
 * cap: the last column of a tuple whose first is NULL, as an index's key (no index limit counts the
 * tuple, so the row stores) or an enforced foreign key's child key (MATCH SIMPLE, so it is not
 * checked). The writer holds the key once, 8,388,612 B. Priced at the live bound, twice its bytes,
 * and then twice that for a later column's regrowth, the key was charged 33,550,400 B and the step
 * 100,679,288 B: refused below 116 MiB. At its encoded length the step is charged 83,902,072 B and
 * completes from 97 MiB (main, which charged the key nothing, from 79 MiB).
 */
for (const route of ["an index's key", "a foreign key's child key"] as const)
  it(`completes one 8 MiB key past the batch target at a 104 MiB cap (${route})`, async () => {
    const h = new Harness("strict", "sim", undefined, undefined, { merges: { mode: "off" } });
    Object.defineProperty(h, "governor", { value: new Governor(104 << 20) });
    let table = 0;
    const path = await h.open();
    const watch = watchSteps(() => path.state().tables.get(table)?.memtables.length ?? 0);
    try {
      const columns = [column("b", INT), column("a", TEXT)];
      if (route === "an index's key") {
        await autocommit(path, async (s) => {
          table =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("t", columns, { primaryKey: null }),
              })
            ).id ?? 0;
        });
        const ids = need(path.catalog.table(table)).columns.map((c) => c.id);
        await autocommit(path, async (s) => {
          await s.changeCatalog({
            kind: "createIndex",
            index: { name: "ba", tableId: table, columnIds: ids, unique: false, role: "secondary" },
          });
        });
      } else {
        let parent = 0;
        await autocommit(path, async (s) => {
          parent =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("parent", [column("b", INT, false), column("a", TEXT, false)], {
                  primaryKey: [0, 1],
                }),
              })
            ).id ?? 0;
        });
        await autocommit(path, async (s) => {
          table =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("child", columns, {
                  primaryKey: null,
                  foreignKeys: [
                    {
                      name: "child_parent",
                      columns: [0, 1],
                      parentTableId: parent,
                      parentIndexId: path.catalog.table(parent)?.primaryKey ?? 0,
                      onDelete: "noAction",
                      enforced: true,
                    },
                  ],
                } as never),
              })
            ).id ?? 0;
        });
      }
      const first = watch.steps.length;
      await autocommit(path, (s) =>
        s.table(table).insert(batch(ints([null]), texts(["x".repeat(8 << 20)])), null),
      );
      const steps = watch.steps.slice(first).filter((step) => step.start >= 0);
      expect(steps.length).toBe(1);
      for (const step of steps) {
        expect(step.keys, "the key passed the batch target").toBeGreaterThan(BATCH_TARGET_BYTES);
        expect(step.peak - step.floor, "the step allocates within its hold").toBeLessThanOrEqual(0);
      }
    } finally {
      watch.stop();
      await h.close();
    }
  }, 120_000);

/**
 * A re-key (write/live-rekeys.ts `captureRekey`, while a change feed is open) encodes a deleted or
 * updated row's primary key into the same live key batch, without `#encode`: it too leaves the
 * writer at its first 4 KiB. A DELETE of a row whose text primary key is 12,000 characters grew it
 * to 16 KiB, which stayed allocated between statements (16,644 B for its resident 4,356).
 */
it("keeps no grown key writer after a re-key", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, { merges: { mode: "off" } });
  try {
    const path = await h.open();
    void path.changes;
    let table = 0;
    await autocommit(path, async (st) => {
      table =
        (
          await st.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("k", TEXT, false), column("v", INT)]),
          })
        ).id ?? 0;
    });
    const key = "k".repeat(12_000);
    await autocommit(path, (st) => st.table(table).insert(batch(texts([key]), ints([1])), null));
    const view = path.pin();
    const out = { probes: new Int32Array(1), locators: new Float64Array(1), count: 0 };
    const keys = new KeyBatch({ allocate: () => true, free: () => undefined });
    try {
      encodeKeyBatch(
        "equality",
        [{ vector: texts([key]), direction: "asc", nulls: "first" }],
        { length: 1, selection: null },
        keys,
      );
      await view.index(table, path.catalog.table(table)?.primaryKey ?? 0).probe(keys, out);
    } finally {
      keys.close();
      view.release();
    }
    expect(out.count, "the row is found").toBe(1);
    await autocommit(path, (st) =>
      st.table(table).delete(batch(locators([out.locators[0] ?? 0], table)), null),
    );
    expect(path.keys.retainedBytes, "what the batch keeps between statements").toBe(
      path.keys.residentBytes,
    );
  } finally {
    await h.close();
  }
}, 60_000);

it("reaches the live key batch states it checks", () => {
  reach.assertReached();
});

it("reaches the live delete, update and arbiter step states it checks", () => {
  writerSteps.assertReached();
  // The marked reads' growth outside any step is measured, not judged (R* PR 4 funds it,
  // LIVE_WRITE_TARGET_READS_UNADMITTED): still seen, so its measure has not gone dark.
  process.stderr.write(
    `live write target reads: ${String(readTally.statements)} statements grew the row account outside a step, at most ${String(readTally.largest)} B (${readTally.kind})\n`,
  );
  expect(readTally.largest, "the target reads' growth is still measured").toBeGreaterThan(0);
});

/** Every key `vector`'s first `count` rows encode to, as `#deleteRows` and the insert half encode
 * them (`encodeKeyBatch` "equality", one column), past the batch target too. */
function encodedKeys(vector: Vector, count: number): Uint8Array[] {
  const keys: Uint8Array[] = [];
  const out = new KeyBatch({ allocate: () => true, free: () => undefined });
  try {
    for (let from = 0; from < count;) {
      const result = encodeKeyBatch(
        "equality",
        [{ vector, direction: "asc", nulls: "first" }],
        { length: count, selection: null },
        out,
        from,
      );
      for (let k = 0; k < out.count; k++)
        keys.push(out.writer.bytes.slice(out.offsets[k] ?? 0, out.offsets[k + 1] ?? 0));
      if (result.encoded === 0) throw new Error("no key encoded");
      from += result.encoded;
    }
  } finally {
    out.close();
  }
  return keys;
}

const keptReach = createReach("live update kept keys", LIVE_UPDATE_KEPT_KEYS_REACH);

const keptShapes = fc.record({
  count: fc.oneof(
    fc.integer({ min: 1, max: 64 }),
    fc.integer({ min: 65, max: 600 }),
    fc.constant(2048),
  ),
  /** One TEXT index each: its old keys' width, and whether the UPDATE keeps them (none of its
   * columns assigned) or assigns new ones of `next` bytes. */
  indexes: fc.array(
    fc.record({
      kept: fc.boolean(),
      width: fc.oneof(fc.integer({ min: 1, max: 40 }), fc.integer({ min: 200, max: 1200 })),
      next: fc.integer({ min: 1, max: 60 }),
    }),
    { minLength: 1, maxLength: 3 },
  ),
  /** Keys earlier steps left in each delta. */
  existing: fc.oneof(fc.constant(0), fc.integer({ min: 1, max: 3000 })),
  /** Old rows share their keys four ways (a non-unique index). */
  shared: fc.boolean(),
});

/**
 * LIVE_KEY_WRITER_UNSTEPPED (a): an UPDATE's delete half and its insert half put their keys into the
 * same delta, and its step prices that delta for both (`deleteGrowth`). An index whose columns the
 * UPDATE does not assign keeps each key: its tombstone and its new version's entry go under one key
 * (`KeyDelta.add` finds the key before it inserts one; `#addEntry` always adds the entry), so it is
 * priced one key and two entries, a changed index two keys and two entries. Law: the charge covers
 * what the delta grows (memory/README.md, a step's complete minimum admitted before it allocates),
 * measured here on a real memtable's deltas, kept and changed indexes side by side. Priced at zero,
 * a kept index's growth went uncharged.
 */
for (const seed of seedsFor("next-live-update-kept-keys", [0x7c31, 0x7c32]))
  it(`charges an UPDATE's step what its deltas grow, a kept index's keys once (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(keptShapes, (s) => {
        keptReach.beginHistory();
        const columns = [
          { ...column("id", INT, false), id: 0 },
          ...s.indexes.map((_, i) => ({ ...column(`v${String(i)}`, TEXT), id: i + 1 })),
        ] as unknown as readonly ColumnDef[];
        const indexes = s.indexes.map((_, i) => ({ id: 10 + i, columnIds: [i + 1] }));
        const def = tableDef(columns, indexes);
        let held = 0,
          peak = 0;
        const memtable = new Memtable(
          1,
          0,
          1,
          columns,
          indexes.map((index) => index.id),
          {
            allocate(bytes: number): boolean {
              held += bytes;
              peak = Math.max(peak, held);
              return true;
            },
            free(bytes: number): void {
              held -= bytes;
            },
          },
        );
        for (const index of indexes) {
          const delta = need(memtable.deltas.get(index.id));
          for (let k = 0; k < s.existing; k++) {
            const key = new TextEncoder().encode(`e${String(k)}`.padEnd(6 + (k % 19), "e"));
            delta.add(key, 0, key.length, 100_000 + k, 1, false);
          }
        }
        const rows = Array.from({ length: s.count }, (_, r) => r);
        const old = [
          ints(rows),
          ...s.indexes.map((index) =>
            texts(rows.map((r) => `${String(s.shared ? r % 4 : r)}:`.padEnd(index.width, "o"))),
          ),
        ];
        const next = [
          old[0] as Vector,
          ...s.indexes.map((index, i) =>
            index.kept
              ? need(old[i + 1])
              : texts(rows.map((r) => `${String(r)}:`.padEnd(index.next, "n"))),
          ),
        ];
        const t: StepTable = {
          def,
          invalid: () => false,
          live: () => memtable,
          memtableRows: undefined,
          key: (vectors, columnId) => need(vectors[columnId]),
        };
        const charged = deleteGrowth(
          t,
          {
            old,
            next,
            combined: true,
            plan: { rows: null, from: 0, count: s.count },
            referenced: new Set(),
            kept: new Set(indexes.filter((_, i) => s.indexes[i]?.kept).map((index) => index.id)),
          },
          0,
        );
        // What the step puts in the deltas: every old version's tombstone first (the delete
        // half), then every new version's entry (the insert half), each index's in its own delta.
        const start = held;
        peak = held;
        const keys = indexes.map((index, i) => ({
          delta: need(memtable.deltas.get(index.id)),
          old: encodedKeys(need(old[i + 1]), s.count),
          next: encodedKeys(need(next[i + 1]), s.count),
        }));
        const keyCounts = keys.map(({ delta }) => delta.keyCount);
        for (const { delta, old: tombstones } of keys)
          for (const [r, key] of tombstones.entries()) delta.add(key, 0, key.length, r, 2, true);
        for (const { delta, next: versions } of keys)
          for (const [r, key] of versions.entries())
            delta.add(key, 0, key.length, s.count + r, 2, false);
        const grew = peak - start;
        const label = JSON.stringify({ seed, ...s });
        expect(charged, `${label}: charged at least what its deltas grew`).toBeGreaterThanOrEqual(
          grew,
        );
        for (const [i, index] of s.indexes.entries()) {
          const added = need(keys[i]).delta.keyCount - (keyCounts[i] ?? 0);
          if (!index.kept) continue;
          keptReach.reach("an index whose keys the update keeps");
          // Kept: its new versions' keys are its tombstones', so the delta gains each key once.
          expect(added, `${label}: index ${String(i)} gained each kept key once`).toBe(
            new Set(need(keys[i]).old.map((key) => key.join())).size,
          );
          if (s.indexes.some((other) => !other.kept))
            keptReach.reach("a kept index beside a changed one");
          if (s.existing > 0) keptReach.reach("a kept index's delta already holds keys");
          if (s.shared) keptReach.reach("old keys shared by several rows");
        }
        if (grew > 0 && s.indexes.every((index) => index.kept))
          keptReach.reach("only kept indexes, and their deltas grow");
        if (s.count === 2048) keptReach.reach("a chunk of 2,048 rows");
      }),
      { seed, numRuns: 48 },
    );
  }, 300_000);

it("reaches the kept-key states it checks", () => {
  keptReach.assertReached();
});

it("funds the new UPDATE memtable when the tombstone fills the old one", async () => {
  const h = new Harness("strict", "memory", 2, undefined, { merges: { mode: "off" } });
  const path = await h.open();
  const payloadSizes = [4 << 20, 2 << 20, 1 << 20];
  const numbers = Array.from({ length: 121 }, (_, i) => column(`n${String(i)}`, INT));
  const key = "k".repeat(16_384);
  try {
    let t = 0;
    await autocommit(path, async (s) => {
      t = need(
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [
              column("k", TEXT, false),
              ...payloadSizes.map((_, i) => column(`p${String(i)}`, TEXT)),
              ...numbers,
            ]),
          })
        ).id,
      );
    });
    await autocommit(path, (s) =>
      s
        .table(t)
        .insert(
          batch(
            texts([key, "other"]),
            ...payloadSizes.map(() => texts(["", ""])),
            ...numbers.map(() => ints([1, 2])),
          ),
          null,
        ),
    );
    await autocommit(path, (s) =>
      s
        .table(t)
        .insert(
          batch(
            texts(["payload"]),
            ...payloadSizes.map((size) => texts(["z".repeat(size / 2 + 1)])),
            ...numbers.map(() => ints([3])),
          ),
          null,
        ),
    );
    await path.quiesce();
    const live = () => need(path.state().tables.get(t)?.memtables.at(-1));
    const before = live();
    expect(before.bytes).toBeLessThan(MEMTABLE_BYTES);
    const last = need(path.catalog.table(t)?.columns.at(-1)).id;
    const observed = watchSteps(() => path.state().tables.get(t)?.memtables.length ?? 0);
    try {
      await autocommit(path, async (s) => {
        const target = need((await locatedRowsOf(s.view, t, 1)).find((r) => r.values[0] === key));
        await s
          .table(t, { assigned: [last] })
          .update(batch(locators([target.locator], t), ints([99])), null);
        expect(before.bytes, "the tombstone filled the old memtable").toBeGreaterThanOrEqual(
          MEMTABLE_BYTES,
        );
        expect(live()).not.toBe(before);
      });
      expect(observed.steps).toHaveLength(1);
      const step = need(observed.steps[0]);
      expect(step.peak, "the new memtable fits the combined step's hold").toBeLessThanOrEqual(
        step.floor,
      );
    } finally {
      observed.stop();
    }
    const view = path.pin();
    try {
      expect((await rowsOf(view, t)).find((r) => r[0] === key)?.at(-1)).toBe(99);
    } finally {
      view.release();
    }
  } finally {
    await h.close();
  }
});

it("does not charge a split UPDATE's tombstones for a future oversized secondary key", async () => {
  const h = new Harness("strict", "memory", undefined, undefined, { merges: { mode: "off" } });
  Object.defineProperty(h, "governor", { value: new Governor(32 << 20) });
  const path = await h.open();
  const wide = "x".repeat(4 << 20);
  try {
    let t = 0;
    await autocommit(path, async (s) => {
      t = need(
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
          })
        ).id,
      );
    });
    const v = need(path.catalog.table(t)?.columns[1]).id;
    let index = 0;
    await autocommit(path, async (s) => {
      index = need(
        (
          await s.changeCatalog({
            kind: "createIndex",
            index: { name: "iv", tableId: t, columnIds: [v], unique: false, role: "secondary" },
          })
        ).id,
      );
    });
    await autocommit(path, (s) => s.table(t).insert(batch(ints([0, 1]), texts(["a", "b"])), null));
    await autocommit(path, async (s) => {
      const old = (await locatedRowsOf(s.view, t, 1)).sort(
        (a, b) => Number(a.values[0]) - Number(b.values[0]),
      );
      await s.table(t, { assigned: [v] }).update(
        batch(
          locators(
            old.map((r) => r.locator),
            t,
          ),
          texts([wide, "s"]),
        ),
        null,
      );
    });
    expect(path.catalog.index(index)?.invalid).toBe(true);
    const view = path.pin();
    try {
      expect((await rowsOf(view, t)).sort((a, b) => Number(a[0]) - Number(b[0]))).toEqual([
        [0, wide],
        [1, "s"],
      ]);
    } finally {
      view.release();
    }
  } finally {
    await h.close();
  }
});

/**
 * The smallest cap (within 8 KiB) at which the UPDATE below completes. The writer's room for its
 * sequence log (`SEQUENCE_LOG_BYTES`) is part of it, with the 1/16 of a cap that is the reserve.
 */
const ONLY_THE_WRITE_FITS = 21_948_032 + 18 * 1024;
it("completes a wide UPDATE with a change feed open at a cap that only fits the write", async () => {
  const h = new Harness("strict", "memory", undefined, undefined, { merges: { mode: "off" } });
  Object.defineProperty(h, "governor", { value: new Governor(ONLY_THE_WRITE_FITS) });
  const path = await h.open();
  try {
    void path.changes;
    let t = 0;
    await autocommit(path, async (s) => {
      t = need(
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [
              column("k", INT, false),
              column("v", TEXT),
              column("payload", TEXT),
            ]),
          })
        ).id,
      );
    });
    const [, v, payload] = need(path.catalog.table(t)).columns;
    await autocommit(path, (s) =>
      s.changeCatalog({
        kind: "createIndex",
        index: {
          name: "vi",
          tableId: t,
          columnIds: [need(v).id],
          unique: false,
          role: "secondary",
        },
      }),
    );
    for (let i = 0; i < 80; i += 10) {
      const ids = Array.from({ length: 10 }, (_, k) => i + k);
      await autocommit(path, (s) =>
        s
          .table(t)
          .insert(
            batch(
              ints(ids),
              texts(ids.map((k) => `a${String(k)}`.padEnd(12_000, "a"))),
              texts(ids.map(() => "")),
            ),
            null,
          ),
      );
    }
    await path.recycleLog();
    await path.quiesce();
    const wide = "z".repeat(4 << 20);
    await autocommit(path, async (s) => {
      const old = (await locatedRowsOf(s.view, t, 1)).sort(
        (a, b) => Number(a.values[0]) - Number(b.values[0]),
      );
      await s.table(t, { assigned: [need(payload).id] }).update(
        batch(
          locators(
            old.map((r) => r.locator),
            t,
          ),
          texts(old.map((_, i) => (i === 0 ? wide : ""))),
        ),
        null,
      );
    });
    const view = path.pin();
    try {
      expect(
        (await rowsOf(view, t))
          .sort((a, b) => Number(a[0]) - Number(b[0]))
          .map((r) => [r[0], String(r[2]).length]),
      ).toEqual(Array.from({ length: 80 }, (_, i) => [i, i === 0 ? wide.length : 0]));
    } finally {
      view.release();
    }
  } finally {
    await h.close();
  }
});
