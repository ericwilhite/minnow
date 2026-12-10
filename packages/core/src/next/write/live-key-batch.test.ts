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
import fc from "fast-check";
import { expect, it } from "vitest";
import { encodeKeyBatch, KeyBatch, KeyWriter } from "../keys/key-encoding.js";
import { createReach, LIVE_KEY_BATCH_REACH } from "../../testing/reach.js";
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
import { KeyDelta } from "./key-hash.js";
import { keyBytes, type StepTable } from "./step-charge.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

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
    stepStored: (step?: object) => void;
  };
  const writer = KeyWriter.prototype as unknown as { reset: (this: KeyWriter) => void };
  const offsets = KeyBatch.prototype as unknown as {
    reserveOffsets: (this: KeyBatch, entries: number) => boolean;
  };
  const saved = {
    hold: credits.holdRowsWhileWaiting,
    admit: engine.admit,
    stepStored: engine.stepStored,
    reset: writer.reset,
    reserve: offsets.reserveOffsets,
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
  engine.admit = function (this: unknown, ...args: unknown[]) {
    current = {
      start: -1,
      peak: 0,
      floor: 0,
      loaned: 0,
      keys: 0,
      offsets: false,
      memtables: memtables(),
      opened: false,
    };
    steps.push(current);
    return saved.admit.apply(this, args);
  };
  engine.stepStored = function (this: unknown, step?: object) {
    if (current !== null) current.opened = memtables() > current.memtables;
    current = null;
    saved.stepStored.call(this, step);
  };
  writer.reset = function () {
    if (current !== null) current.keys = Math.max(current.keys, this.bytes.length);
    saved.reset.call(this);
  };
  offsets.reserveOffsets = function (entries) {
    if (current !== null && entries > this.offsets.length) current.offsets = true;
    return saved.reserve.call(this, entries);
  };
  return {
    steps,
    stop() {
      credits.holdRowsWhileWaiting = saved.hold;
      engine.admit = saved.admit;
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
      if (
        !encodeKeyBatch(
          "equality",
          [{ vector: texts([key]), direction: "asc", nulls: "first" }],
          { length: 1, selection: null },
          keys,
        ).done
      )
        throw new Error("A key batch was not encoded whole");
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
