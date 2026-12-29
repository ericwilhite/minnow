/**
 * The smallest pass of a hash aggregate whose keys and states have a fixed width, in a plan that
 * cannot hand its groups over to another phase.
 *
 * Law (memory/README.md: an operator's admitted minimum lets it end without any growth; the
 * memory guide: a statement that cannot fit is refused with 53200): `chargeFixedPass` covers the
 * first row of any batch, whatever its keys are and whatever form they come in. A pass with one
 * group sets every other row aside for a later pass, so the aggregate ends with the right groups
 * when nothing else can be had. With less than that it is refused, typed. Seen as `Variable hash
 * state requires a phase handoff`, an error without SQLSTATE: two INT keys' first row asked for
 * 689,924 bytes, and 582,404 were guaranteed.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, HYBRID_FIXED_MINIMUM_REACH } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import type { PhysicalType } from "../../types.js";
import type { Rel } from "../../ir/ir.js";
import { Governor } from "../../memory/governor.js";
import { MemorySpillService } from "../../spill/memory-spill.js";
import type { Batch, FlatVector, Vector } from "../../vector/vector.js";
import { ArraySource } from "../join-fixtures.js";
import { ReservedGrant } from "../admission.js";
import {
  bigints,
  col,
  numbers,
  UNCHARGED,
  F32,
  F64,
  I16,
  I32,
  I64,
  BOOL,
  DATE,
  TS,
} from "../kernels/test-support.js";
import { OutputArena } from "../kernels/vectors.js";
import { drive, type Operator, type PushResult } from "../pipeline.js";
import {
  chargeFixedPass,
  HYBRID_IO_BYTES,
  HybridAggregateOperator,
  LEAST_HYBRID_IO_BYTES,
} from "./hybrid.js";

// Nobody else gives memory back here: a wait for it is a failure.
Governor.stallAfterMs = 2_000;
const reach = createReach("hybrid fixed minimum", HYBRID_FIXED_MINIMUM_REACH);
afterAll(() => {
  Governor.stallAfterMs = null;
  reach.assertReached();
});
const UUID: PhysicalType = { kind: "uuid" };
const TIME: PhysicalType = { kind: "time" };
const KEYS: ReadonlyArray<readonly [PhysicalType, (typeof HYBRID_FIXED_MINIMUM_REACH)[number]]> = [
  [BOOL, "a bool key"],
  [I16, "an int32 key"],
  [I32, "an int32 key"],
  [I64, "an int64 key"],
  [F32, "a float32 key"],
  [F64, "a float64 key"],
  [DATE, "a date key"],
  [TIME, "a time key"],
  [TS, "a timestamp key"],
  [UUID, "a uuid key"],
];

type Aggregate = Extract<Rel, { op: "aggregate" }>["aggregates"][number];
const CALLS = ["count_star", "count", "sum", "avg"] as const;

interface Key {
  readonly type: PhysicalType;
  readonly name: (typeof HYBRID_FIXED_MINIMUM_REACH)[number];
  readonly distinct: number;
  readonly form: "flat" | "constant" | "dictionary";
  /** Entries of a dictionary no row names. */
  readonly unused: number;
  readonly int64: "safe" | "int64";
  /** Which fifth of its domain is NULL; none unless given. */
  readonly nulls: number | null;
}

/** The `n`-th value of a key's domain, as a number: every type below shows it as one. */
const slotOf = (type: PhysicalType, n: number) =>
  type.kind === "bool" ? n % 2 : type.kind === "int32" && type.bits === 16 ? n % 30_000 : n;

function flatOf(type: PhysicalType, slots: ReadonlyArray<number | null>, int64: Key["int64"]) {
  if (wide(type) && int64 === "int64")
    return bigints(
      type,
      slots.map((n) => (n === null ? null : BigInt(n))),
    );
  if (type.kind !== "uuid") return numbers(type, slots);
  const bytes = new Uint8Array(16 * slots.length),
    view = new DataView(bytes.buffer),
    validity = new Uint32Array((slots.length + 31) >>> 5).fill(0xffff_ffff);
  slots.forEach((n, i) => {
    if (n === null) validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
    else view.setUint32(16 * i + 12, n);
  });
  return {
    form: "flat",
    type,
    length: slots.length,
    validity: slots.includes(null) ? validity : null,
    data: { layout: "fixed16", bytes },
  } satisfies FlatVector;
}
const wide = (type: PhysicalType) => ["int64", "time", "timestamp"].includes(type.kind);

let dictionaries = 0;
/** A key column over `slots`, in the key's form. */
function columnOf(key: Key, slots: ReadonlyArray<number | null>): Vector {
  const { type, form, int64 } = key;
  if (form === "flat") return flatOf(type, slots, int64);
  if (form === "constant")
    return {
      form,
      type,
      length: slots.length,
      value: flatOf(type, slots.slice(0, 1), int64),
    };
  const entries = [...new Set(slots.filter((n) => n !== null))],
    at = new Map(entries.map((n, i) => [n, i + key.unused])),
    limit = type.kind === "bool" ? 2 : 30_000,
    spare = Array.from({ length: key.unused }, (_, i) => (29_999 - i) % limit);
  const validity = new Uint32Array((slots.length + 31) >>> 5);
  const codes = new Int32Array(slots.length);
  slots.forEach((n, i) => {
    if (n === null) return;
    codes[i] = at.get(n) ?? 0;
    validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
  });
  return {
    form,
    type,
    length: slots.length,
    validity,
    codes,
    dictionaryId: ++dictionaries,
    dictionary: flatOf(type, [...spare, ...entries, ...(entries.length === 0 ? [0] : [])], int64),
  };
}

/** A key or a result as its number; null for NULL. */
function read(vector: Vector, row: number): number | null {
  const set = (bits: Uint32Array | null, i: number) =>
    bits === null || ((bits[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0;
  let flat: FlatVector, slot: number;
  if (vector.form === "constant") [flat, slot] = [vector.value, 0];
  else if (vector.form === "dictionary") {
    if (!set(vector.validity, row)) return null;
    [flat, slot] = [vector.dictionary, vector.codes[row] ?? 0];
  } else [flat, slot] = [vector, row];
  if (!set(flat.validity, slot)) return null;
  const { data } = flat;
  if (data.layout === "fixed16") {
    const { buffer, byteOffset } = data.bytes;
    return new DataView(buffer, byteOffset + 16 * slot, 16).getUint32(12);
  }
  if (data.layout === "int64") return Number(data.values.values[slot]);
  if (data.layout === "varlen" || data.layout === "decimal" || data.layout === "interval")
    throw new TypeError(`No fixed width: ${data.layout}`);
  return data.values[slot] ?? 0;
}

class Rows implements Operator {
  readonly rows: Array<Array<number | null>> = [];
  push(batch: Batch): PushResult {
    const count = batch.selection?.count ?? batch.length;
    for (let i = 0; i < count; i++) {
      const row = batch.selection?.rows[i] ?? i;
      this.rows.push(batch.columns.map((column) => read(column, row)));
    }
    return "ready";
  }
  ready(): Promise<void> {
    return Promise.resolve();
  }
  readonly finish = () => undefined;
  readonly abort = () => undefined;
}

const key: fc.Arbitrary<Key> = fc
  .record({
    kind: fc.constantFrom(...KEYS),
    distinct: fc.constantFrom(1, 2, 7, 60),
    form: fc.constantFrom("flat", "flat", "constant", "dictionary"),
    unused: fc.constantFrom(0, 1, 500, 4_096),
    int64: fc.constantFrom("safe", "int64"),
    nulls: fc.constantFrom(null, 0, 4),
  })
  .map(({ kind: [type, name], ...rest }) => ({ type, name, ...rest }));

for (const seed of seedsFor("hybrid-fixed-minimum", [0xf1ed, 0xf1ee]))
  it(`ends every pass within its minimum, whatever the keys are (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(key, { minLength: 1, maxLength: 8 }),
        // A few, or so many that their first group's states count.
        fc
          .tuple(
            fc.array(fc.constantFrom(...CALLS), { maxLength: 24 }),
            fc.constantFrom(1, 1, 1, 40),
          )
          .map(([list, times]) => Array.from({ length: times }, () => list).flat()),
        fc.integer({ min: 1, max: 400 }),
        fc.constantFrom(1, 3, 64, 400),
        /** The part of the first row's need that is missing. */
        fc.constantFrom(0, 0, 0, 0.5, 1),
        fc.constantFrom(HYBRID_IO_BYTES, LEAST_HYBRID_IO_BYTES),
        async (keys, calls, rows, batchRows, short, ioMinimum) => {
          reach.beginHistory();
          const input = [...keys.map(({ type }) => type), F64],
            value = keys.length;
          const aggregates = calls.map((fn): Aggregate => ({
            fn,
            args: fn === "count_star" ? [] : [col(value, F64)],
            type: fn === "sum" || fn === "avg" ? F64 : I64,
            filter: null,
            distinct: false,
            orderBy: [],
          }));
          const rel: Extract<Rel, { op: "aggregate" }> = {
            op: "aggregate",
            id: 2,
            input: { op: "values", id: 1, output: [], rows: [] },
            output: [],
            groupBy: keys.map((_, i) => i),
            groupingSets: null,
            aggregates,
          };
          // Row i: one slot for each key, and i as the value.
          const slots = Array.from({ length: rows }, (_, i) =>
            keys.map(({ type, distinct, nulls, form }, k) => {
              // A constant holds one value for its whole batch.
              const n = (form === "constant" ? Math.floor(i / batchRows) : i * (k + 1)) % distinct;
              return n % 5 === nulls ? null : slotOf(type, n);
            }),
          );
          const batches: Batch[] = [];
          for (let from = 0; from < rows; from += batchRows) {
            const part = slots.slice(from, from + batchRows);
            batches.push({
              length: part.length,
              selection: null,
              columns: [
                ...keys.map((each, k) =>
                  columnOf(
                    each,
                    part.map((row) => row[k] ?? null),
                  ),
                ),
                flatOf(
                  F64,
                  part.map((_, i) => from + i),
                  "safe",
                ),
              ],
            });
          }
          const expected = new Map<string, { n: number; sum: number }>();
          slots.forEach((row, i) => {
            const id = JSON.stringify(row),
              group = expected.get(id) ?? { n: 0, sum: 0 };
            group.n++;
            group.sum += i;
            expected.set(id, group);
          });

          // What the first pass is guaranteed: exactly what `chargeFixedPass` charges.
          let charged = 0;
          const count = {
            allocate: (bytes: number) => {
              charged += bytes;
              return true;
            },
            free: (bytes: number) => {
              charged -= bytes;
            },
          };
          const measured = new OutputArena(count, 2048);
          const pass = chargeFixedPass(
            rel,
            { arena: measured, input, params: { slots: [] } },
            count,
            new Rows(),
            {},
          );
          const minimum = charged,
            hashMinimum = minimum - Math.floor(pass.firstRowBytes() * short);
          pass.abort(undefined);
          measured.close();

          const governor = new Governor(32 << 20);
          const grant = await governor.admit({
            label: "hybrid",
            minimumBytes: hashMinimum + ioMinimum,
            spillable: true,
          });
          const parts = await governor.admitGroup({
            label: "hybrid extras",
            grants: ["hash", "hash growth", "io", "io growth"].map((label) => ({
              label,
              minimumBytes: 0,
              spillable: false,
            })),
          });
          const [hash, hashGrowth, io, ioGrowth] = parts;
          if (!hash || !hashGrowth || !io || !ioGrowth) throw new Error("Missing extras");
          const extras = [
            new ReservedGrant(hash, hashGrowth, 0),
            new ReservedGrant(io, ioGrowth, 0),
          ];
          const filler = await governor.admit({
            label: "everything else",
            minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
            spillable: false,
          });
          const spill = new MemorySpillService(),
            sink = new Rows();
          let arena: OutputArena | null = null,
            operator: HybridAggregateOperator | null = null,
            refused: unknown = null;
          try {
            arena = new OutputArena(UNCHARGED, 2048);
            operator = new HybridAggregateOperator(
              rel,
              { arena, input, params: { slots: [] } },
              {
                grant,
                extras,
                hashMinimum,
                ioMinimum,
                spill,
                queryId: 100,
                fixed: true,
              },
              sink,
            );
            await drive(new ArraySource(batches), operator);
            if (operator.profile.spilledRows > 0)
              reach.reach(
                ioMinimum === HYBRID_IO_BYTES
                  ? "groups set aside"
                  : "groups set aside through the least buffers",
              );
          } catch (error) {
            refused = error;
          } finally {
            operator?.abort(new Error("cleanup"));
            await operator?.closed;
            arena?.close();
            expect(grant.allocated).toBe(0);
            grant.close();
            for (const extra of extras) extra.close();
            filler.close();
          }
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
          if (short > 0 && refused !== null) {
            expect(refused).toMatchObject({ sqlState: "53200" });
            reach.reach("refused below its minimum");
            return;
          }
          expect(refused).toBeNull();
          const actual = new Map(
            sink.rows.map((row) => [JSON.stringify(row.slice(0, keys.length)), row]),
          );
          expect(sink.rows).toHaveLength(expected.size);
          for (const [id, { n, sum }] of expected)
            expect(actual.get(id)?.slice(keys.length), id).toEqual(
              calls.map((fn) => (fn === "sum" ? sum : fn === "avg" ? sum / n : n)),
            );
          for (const { name, form, unused } of keys) {
            reach.reach(name);
            if (form === "dictionary" && unused >= 500) reach.reach("a large dictionary");
          }
        },
      ),
      { seed, numRuns: 150 },
    );
  }, 300_000);
