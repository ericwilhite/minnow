/**
 * Regression tests for Workstream S4 shared OLAP executor optimizations:
 * - `NumberKeys` standalone direct f64 assignment (clustered & unclustered), widening, and
 *   IEEE-754 edge cases (`-0`, `NaN`, `±Inf`, `2^31` overflow, fractional keys, NULLs, tight grant)
 * - `FloatSumAccumulator` `sumDense` clustered/unclustered/selected parity, `-0` identity,
 *   overflow 22003 / NaN / ±Inf mid-run handling, growth, and `validityFrom`
 * - `TupleKeys` width-3 `#primary` non-primary column verification & collision fallback,
 *   and `Int64Keys` safe/wide hashing
 * - `page/decode.ts` `forSafe8/16/32`, `scaledDiv8/16/32`, `scaledGatherAdd16`/`scaledGatherDiv16`
 *   multi-chunk bit-exactness across int32-base boundaries and patches
 * - `HashJoin` + `JoinTable` fused single-pass direct float64 probes: mark (bits & heads),
 *   0-gather inner/semi/anti, 1-column inner/left gather (`f64`, safe `int64`, `i32`),
 *   filtered `!identity` match counting, and `BuildDictCapture` / `hasBuildFastCol` slim allocation
 */
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { GroupTable } from "../exec/agg/groups.js";
import { accumulatorFor } from "../exec/agg/states.js";
import { HashJoin, hashJoinMinimumBytes, type HashJoinSpec } from "../exec/join.js";
import { SortDictionary } from "../exec/sort-dictionary.js";
import { mergeSortUint32x1, mergeSortUint32x2 } from "../exec/sort-keys.js";
import { Slice } from "../exec/slices.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { encodeFloatPage, PageScratch } from "../page/encode.js";
import { decodeRange, gatherRows, parsePage } from "../page/decode.js";
import { ValueTag } from "../page/format.js";
import { DistinctSketch } from "../page/sketch.js";
import { F64, I32, I64, TEXT, texts, valueAt } from "../exec/kernels/test-support.js";
import { NumericOutOfRangeError } from "../exec/errors.js";
import { BATCH_ROWS, type Batch, type FlatVector, type Selection } from "../vector/vector.js";
import type { Operator, PushResult } from "../exec/pipeline.js";

function memoryCharge(limit = Infinity) {
  let held = 0;
  let peak = 0;
  return {
    get held() {
      return held;
    },
    get peak() {
      return peak;
    },
    allocate(bytes: number) {
      if (held + bytes > limit) return false;
      held += bytes;
      if (held > peak) peak = held;
      return true;
    },
    free(bytes: number) {
      held -= bytes;
    },
  };
}

function f64Vec(values: readonly number[], validity: Uint32Array | null = null): FlatVector {
  return {
    form: "flat",
    type: F64,
    length: values.length,
    validity,
    data: { layout: "f64", values: Float64Array.from(values) },
  };
}

function i32Vec(values: readonly number[], validity: Uint32Array | null = null): FlatVector {
  return {
    form: "flat",
    type: I32,
    length: values.length,
    validity,
    data: { layout: "i32", values: Int32Array.from(values) },
  };
}

function safeI64Vec(values: readonly number[], validity: Uint32Array | null = null): FlatVector {
  return {
    form: "flat",
    type: I64,
    length: values.length,
    validity,
    data: { layout: "int64", values: { repr: "safe", values: Float64Array.from(values) } },
  };
}

function bitmask(valid: readonly boolean[]): Uint32Array {
  const out = new Uint32Array((valid.length + 31) >>> 5);
  for (let i = 0; i < valid.length; i++) {
    if (valid[i]) out[i >>> 5] = (out[i >>> 5] ?? 0) | (1 << (i & 31));
  }
  return out;
}

const IDENTITY = Uint16Array.from({ length: BATCH_ROWS }, (_, i) => i);

async function runJoin(
  spec: HashJoinSpec,
  buildBatches: Batch[],
  probeBatches: Batch[],
  memoryBytes = 16 * 1024 * 1024,
): Promise<unknown[][]> {
  const governor = new Governor(memoryBytes);
  const spill = new MemorySpillService();
  const minBytes = hashJoinMinimumBytes(spec);
  const grant = await governor.admit({
    label: "s4-join",
    minimumBytes: minBytes,
    spillable: true,
  });
  const outRows: unknown[][] = [];
  const sink: Operator = {
    push(batch: Batch): PushResult {
      const sel = batch.selection;
      const count = sel === null ? batch.length : sel.count;
      for (let k = 0; k < count; k++) {
        const r = sel === null ? k : (sel.rows[k] ?? 0);
        outRows.push(batch.columns.map((c) => valueAt(c, r)));
      }
      return "ready";
    },
    ready: () => Promise.resolve(),
    finish: () => undefined,
    abort: () => undefined,
  };
  const join = new HashJoin(spec, {
    grant,
    spill,
    queryId: 1,
    direct: true,
  });
  try {
    for (const b of buildBatches) {
      if (join.build.push(b) === "blocked") await join.build.ready();
    }
    await join.build.finish();
    const probe = join.probe(sink);
    for (const p of probeBatches) {
      if (probe.push(p) === "blocked") await probe.ready();
    }
    await probe.finish();
  } finally {
    await join.closed;
    grant.close();
  }
  return outRows;
}

describe("S4 OLAP executor optimizations", () => {
  describe("NumberKeys direct assignment & IEEE-754 edge cases", () => {
    it("handles clustered widening past 4096 keys and unclustered selection accurately", () => {
      const charge = memoryCharge();
      const table = new GroupTable([F64], charge, BATCH_ROWS);
      const gids = new Int32Array(BATCH_ROWS);
      try {
        // 15,000 rows: 5,000 distinct order_ids repeated 3x consecutively (clustered path + widening).
        let seen = 0;
        const totalRows = 15_000;
        for (let start = 0; start < totalRows; start += BATCH_ROWS) {
          const len = Math.min(BATCH_ROWS, totalRows - start);
          const vals = new Float64Array(len);
          for (let i = 0; i < len; i++) vals[i] = Math.floor((start + i) / 3) + 1;
          table.assign([f64Vec(Array.from(vals))], len, null, gids);
          for (let i = 0; i < len; i++) {
            const expectedKey = Math.floor((start + i) / 3) + 1;
            expect(gids[i]).toBe(expectedKey - 1);
            seen++;
          }
        }
        expect(seen).toBe(totalRows);
        expect(table.groupCount).toBe(5000);
        const emitted = table.emitKey(0, 0, 100);
        for (let k = 0; k < 100; k++) expect(valueAt(emitted, k)).toBe(k + 1);
      } finally {
        table.close();
      }
      expect(charge.held).toBe(0);
    });

    it("groups -0 with +0, merges NaNs, and migrates cleanly on ±Inf, 2^31, fractional, and NULL", () => {
      const charge = memoryCharge();
      const table = new GroupTable([F64], charge, BATCH_ROWS);
      const gids = new Int32Array(BATCH_ROWS);
      try {
        // First batch enters clustered direct mode with -0 and +0.
        const b1 = [-0, -0, 0, 1, 1, 2];
        table.assign([f64Vec(b1)], b1.length, null, gids);
        expect(gids[0]).toBe(0);
        expect(gids[1]).toBe(0);
        expect(gids[2]).toBe(0); // +0 groups with -0
        expect(gids[3]).toBe(1);
        expect(gids[4]).toBe(1);
        expect(gids[5]).toBe(2);

        // Second batch starts with clustered ints then hits non-int32 edge values mid-batch.
        const b2 = [
          2,
          2,
          1.5,
          Number.NaN,
          Number.NaN,
          Number.POSITIVE_INFINITY,
          Number.NEGATIVE_INFINITY,
          2 ** 31,
          -(2 ** 31) - 1,
          -0,
          1.5,
        ];
        table.assign([f64Vec(b2)], b2.length, null, gids);
        expect(gids[0]).toBe(2);
        expect(gids[1]).toBe(2);
        const id15 = gids[2];
        const idNan = gids[3];
        expect(gids[4]).toBe(idNan);
        const idPosInf = gids[5];
        const idNegInf = gids[6];
        const id2p31 = gids[7];
        const idNeg2p31 = gids[8];
        expect(gids[9]).toBe(0); // -0 still maps to group 0 after hash migration
        expect(gids[10]).toBe(id15);
        expect(new Set([0, 1, 2, id15, idNan, idPosInf, idNegInf, id2p31, idNeg2p31]).size).toBe(9);

        // Third batch adds NULLs via validity bitmap.
        const b3 = f64Vec([0, 99, 1, 88], bitmask([true, false, true, false]));
        table.assign([b3], 4, null, gids);
        expect(gids[0]).toBe(0);
        expect(gids[2]).toBe(1);
        expect(gids[1]).toBe(gids[3]);
        expect(table.groupCount).toBe(10);
      } finally {
        table.close();
      }
      expect(charge.held).toBe(0);
    });

    it("refuses direct growth cleanly under tight memory budget without leaking bytes", () => {
      // Allow initial allocation + small direct table, then refuse large widening.
      const charge = memoryCharge(32 * 1024);
      const table = new GroupTable([F64], charge, BATCH_ROWS);
      const gids = new Int32Array(BATCH_ROWS);
      try {
        table.assign([f64Vec([1, 1, 2, 2, 3, 3])], 6, null, gids);
        expect(() => {
          const big = Array.from({ length: 1024 }, (_, i) => i * 20);
          table.assign([f64Vec(big)], big.length, null, gids);
        }).toThrow(RangeError);
      } finally {
        table.close();
      }
      expect(charge.held).toBe(0);
    });
  });

  describe("FloatSumAccumulator sumDense, growth & validityFrom", () => {
    it("matches sequential float64 sums bit-for-bit across clustered, unclustered, and selected batches", () => {
      const charge = memoryCharge();
      const acc = accumulatorFor("sum", F64, F64, charge);
      try {
        const groups = 5000; // Crosses 0 -> 1024 -> 2048 -> 4096 -> 16384 growth steps.
        acc.grow(groups);
        const expected = new Float64Array(groups).fill(-0);

        // Clustered batch (3 rows per group)
        const cLen = 1500;
        const cGids = new Int32Array(cLen);
        const cVals = new Float64Array(cLen);
        for (let i = 0; i < cLen; i++) {
          const g = Math.floor(i / 3);
          const v = 0.1 + (i % 17) * 0.37;
          cGids[i] = g;
          cVals[i] = v;
          expected[g] = (expected[g] ?? -0) + v;
        }
        acc.update(f64Vec(Array.from(cVals)), cGids, IDENTITY, cLen, false);

        // Unclustered batch covering remaining groups up to 4999
        for (let start = 500; start < groups; start += 1000) {
          const len = Math.min(1000, groups - start);
          const uGids = new Int32Array(len);
          const uVals = new Float64Array(len);
          for (let i = 0; i < len; i++) {
            const g = start + i;
            const v = i === 0 ? -0 : 1.25 * (i % 29) + 0.03;
            uGids[i] = g;
            uVals[i] = v;
            expected[g] = (expected[g] ?? -0) + v;
          }
          acc.update(f64Vec(Array.from(uVals)), uGids, IDENTITY, len, false);
        }

        // Selected batch (rows !== IDENTITY) updating every 2nd row
        const sLen = 200;
        const sGids = new Int32Array(sLen);
        const sVals = new Float64Array(sLen);
        const selRows = new Uint16Array(100);
        for (let i = 0; i < sLen; i++) {
          sGids[i] = i % 50;
          sVals[i] = 0.07 * (i + 1);
        }
        for (let k = 0; k < 100; k++) {
          const r = k * 2;
          const g = sGids[r] ?? 0;
          selRows[k] = r;
          expected[g] = (expected[g] ?? -0) + (sVals[r] ?? 0);
        }
        acc.update(f64Vec(Array.from(sVals)), sGids, selRows, 100, false);

        const out = acc.emit(0, groups);
        expect(out.validity).toBeNull();
        const actual = (out.data as { values: Float64Array }).values;
        for (let g = 0; g < groups; g++) {
          expect(Object.is(actual[g], expected[g])).toBe(true);
        }
      } finally {
        acc.close();
      }
      expect(charge.held).toBe(0);
    });

    it("preserves -0 identity, NaN, ±Inf, and 22003 overflow mid-run in clustered sumDense", () => {
      // Case 1: NaN & ±Inf mid-run on both same-group and group-switch boundaries
      const charge1 = memoryCharge();
      const acc1 = accumulatorFor("sum", F64, F64, charge1);
      try {
        acc1.grow(5);
        const gids = Int32Array.from([0, 0, 0, 1, 1, 2, 2, 3]);
        const vals = f64Vec([-0, -0, -0, 10, Number.NaN, 5, Number.POSITIVE_INFINITY, 7]);
        acc1.update(vals, gids, IDENTITY, gids.length, false);
        const out = acc1.emit(0, 5);
        expect(out.validity).not.toBeNull(); // group 4 never seen -> NULL
        expect(Object.is(valueAt(out, 0), -0)).toBe(true);
        expect(Number.isNaN(valueAt(out, 1) as number)).toBe(true);
        expect(valueAt(out, 2)).toBe(Number.POSITIVE_INFINITY);
        expect(valueAt(out, 3)).toBe(7);
        expect(valueAt(out, 4)).toBeNull();
      } finally {
        acc1.close();
      }
      expect(charge1.held).toBe(0);

      // Case 2: Finite + finite overflow throws NumericOutOfRangeError (22003) on same-group run
      const charge2 = memoryCharge();
      const acc2 = accumulatorFor("sum", F64, F64, charge2);
      try {
        acc2.grow(2);
        const gids = Int32Array.from([0, 0, 0, 1]);
        const vals = f64Vec([1e308, 1e308, 1e308, 1]);
        expect(() => acc2.update(vals, gids, IDENTITY, 4, false)).toThrow(NumericOutOfRangeError);
      } finally {
        acc2.close();
      }
      expect(charge2.held).toBe(0);
    });
  });

  describe("TupleKeys width-3 primary index & Int64Keys", () => {
    it("verifies non-primary columns on width-3 primary hits and falls back cleanly on collision", () => {
      const charge = memoryCharge();
      // Force total bits > DIRECT_BITS (16) so TupleKeys activates #primary on the highest-NDV col.
      // 3 columns: col0 (200 values -> 8 bits), col1 (8 values -> 3 bits), col2 (200 values -> 8 bits)
      // Total = 19 bits > 16; col2 has 200 distinct values -> #primary with pCol = 2.
      const table = new GroupTable([F64, F64, F64], charge, BATCH_ROWS);
      const gids = new Int32Array(BATCH_ROWS);
      try {
        const len = 600;
        const c0 = Array.from({ length: len }, (_, i) => i % 200);
        const c1 = Array.from({ length: len }, (_, i) => i % 8);
        const c2 = Array.from({ length: len }, (_, i) => i % 200);
        // Selected batch (filtered rows, exercising rows !== IDENTITY pre-sizing & primary path)
        const sel: Selection = {
          rows: Uint16Array.from({ length: 400 }, (_, k) => k),
          count: 400,
        };
        table.assign([f64Vec(c0), f64Vec(c1), f64Vec(c2)], len, sel, gids);
        expect(table.groupCount).toBe(200);
        for (let k = 0; k < 200; k++) {
          expect(gids[k]).toBe(k);
          expect(gids[k + 200]).toBe(k);
        }

        // Now introduce a collision on pCol (same c2 = 5, different c1 = 7 instead of 5):
        // must detect mismatch and migrate seamlessly to hash table!
        table.assign([f64Vec([5, 5]), f64Vec([5, 7]), f64Vec([5, 5])], 2, null, gids);
        expect(gids[0]).toBe(5);
        expect(gids[1]).toBe(200);
        expect(table.groupCount).toBe(201);
      } finally {
        table.close();
      }
      expect(charge.held).toBe(0);
    });

    it("hashes safe int64 keys including negative, zero, large timestamps, and wide fallback", () => {
      const charge = memoryCharge();
      const table = new GroupTable([I64], charge, BATCH_ROWS);
      const gids = new Int32Array(BATCH_ROWS);
      try {
        const ts = [
          Date.UTC(2024, 0, 1) * 1000,
          Date.UTC(2024, 1, 1) * 1000,
          0,
          -86_400_000_000,
          2 ** 52,
          -(2 ** 52),
          Date.UTC(2024, 0, 1) * 1000,
          -86_400_000_000,
        ];
        table.assign([safeI64Vec(ts)], ts.length, null, gids);
        expect(gids[0]).toBe(0);
        expect(gids[6]).toBe(0);
        expect(gids[3]).toBe(3);
        expect(gids[7]).toBe(3);
        expect(table.groupCount).toBe(6);

        // Wide BigInt64Array batch promotes Int64Keys cleanly from safe mode to words mode.
        const wide: FlatVector = {
          form: "flat",
          type: I64,
          length: 2,
          validity: null,
          data: {
            layout: "int64",
            values: {
              repr: "int64",
              values: BigInt64Array.from([0n, 9_007_199_254_740_995n]),
            },
          },
        };
        table.assign([wide], 2, null, gids);
        expect(gids[0]).toBe(2); // matches safe 0
        expect(gids[1]).toBe(6); // new wide key
        expect(table.groupCount).toBe(7);
      } finally {
        table.close();
      }
      expect(charge.held).toBe(0);
    });

    it("avoids quadratic collisions on safe int64 keys where low and high 32-bit words match (id * (2^32 + 1))", () => {
      const charge = memoryCharge();
      const table = new GroupTable([I64], charge, BATCH_ROWS);
      const gids = new Int32Array(BATCH_ROWS);
      try {
        const total = 16_384;
        const start = performance.now();
        for (let base = 0; base < total; base += BATCH_ROWS) {
          const vals = new Array<number>(BATCH_ROWS);
          for (let i = 0; i < BATCH_ROWS; i++) {
            // lo === hi === id for every key: XOR-without-multiply collides every key to slot 0!
            vals[i] = (base + i + 1) * 4_294_967_297;
          }
          table.assign([safeI64Vec(vals)], BATCH_ROWS, null, gids);
          expect(gids[0]).toBe(base);
          expect(gids[BATCH_ROWS - 1]).toBe(base + BATCH_ROWS - 1);
        }
        const elapsedMs = performance.now() - start;
        expect(table.groupCount).toBe(total);
        // With mixed high word, 16k keys insert in a few milliseconds; quadratic collision takes > 300ms.
        expect(elapsedMs).toBeLessThan(200);

        // Verify re-lookup hits the exact existing group ids.
        const probe = [1 * 4_294_967_297, 8_192 * 4_294_967_297, 16_384 * 4_294_967_297];
        table.assign([safeI64Vec(probe)], probe.length, null, gids);
        expect([gids[0], gids[1], gids[2]]).toEqual([0, 8_191, 16_383]);
        expect(table.groupCount).toBe(total);
      } finally {
        table.close();
      }
      expect(charge.held).toBe(0);
    });
  });

  describe("SortDictionary dynamic sizing & small-sort specialized merge kernels", () => {
    it("starts small (< 8 KiB) for small dictionaries and grows seamlessly across doublings", () => {
      const charge = memoryCharge();
      const dict = new SortDictionary(TEXT, charge);
      const slice = new Slice(1000);
      expect(dict.init()).toBe(true);
      // Small initial footprint instead of ~400 KiB eager allocation.
      expect(charge.held).toBeLessThan(8 * 1024);
      try {
        const small = texts(["north", "south", "east", "west", "north", "west"]);
        const genSmall = dict.translate(small, slice);
        let step = genSmall.next();
        while (!step.done) step = genSmall.next();
        expect(step.value).not.toBeNull();
        expect(dict.vector().length).toBe(4);
        expect(charge.held).toBeLessThan(8 * 1024);

        // Grow past 128 -> 256 -> 512 entries seamlessly.
        const many = texts(Array.from({ length: 600 }, (_, i) => `region-${String(i % 400)}`));
        const genMany = dict.translate(many, slice);
        let stepMany = genMany.next();
        while (!stepMany.done) stepMany = genMany.next();
        const codes = stepMany.value;
        expect(codes).not.toBeNull();
        expect(dict.vector().length).toBe(404);
        expect(codes?.[0]).toBe(codes?.[400]);
        expect(codes?.[399]).not.toBe(codes?.[0]);
      } finally {
        dict.close();
      }
      expect(charge.held).toBe(0);
    });

    it("stably sorts 1-word and 2-word uint32 keys for both tiny (<= 16) and multi-pass (n = 500) runs", () => {
      const slice = new Slice(1000);
      for (const n of [4, 16, 500]) {
        const ids1 = Int32Array.from({ length: n }, (_, i) => i);
        const temp1 = new Int32Array(n);
        const w0 = Uint32Array.from({ length: n }, (_, i) => (n - i) % 13);
        const g1 = mergeSortUint32x1(ids1, temp1, w0, slice);
        while (!g1.next().done) {
          /* drain */
        }
        for (let i = 1; i < n; i++) {
          const a = ids1[i - 1] ?? 0;
          const b = ids1[i] ?? 0;
          const ka = w0[a] ?? 0;
          const kb = w0[b] ?? 0;
          expect(ka).toBeLessThanOrEqual(kb);
          if (ka === kb) expect(a).toBeLessThan(b); // stability
        }

        const ids2 = Int32Array.from({ length: n }, (_, i) => i);
        const temp2 = new Int32Array(n);
        const w1 = Uint32Array.from({ length: n }, (_, i) => (i * 7) % 5);
        const g2 = mergeSortUint32x2(ids2, temp2, w0, w1, slice);
        while (!g2.next().done) {
          /* drain */
        }
        for (let i = 1; i < n; i++) {
          const a = ids2[i - 1] ?? 0;
          const b = ids2[i] ?? 0;
          const a0 = w0[a] ?? 0;
          const b0 = w0[b] ?? 0;
          const a1 = w1[a] ?? 0;
          const b1 = w1[b] ?? 0;
          expect(a0 < b0 || (a0 === b0 && a1 <= b1)).toBe(true);
          if (a0 === b0 && a1 === b1) expect(a).toBeLessThan(b); // stability
        }
      }
    });
  });

  describe("page/decode.ts unrolled & int32-base scaledFloat decode loops", () => {
    it("decodes multi-chunk ranges and filtered gathers bit-identically across int32 boundaries and patches", () => {
      const cases: Array<{ name: string; values: number[] }> = [
        {
          name: "dense uint16 IDs (forSafe16 int32 fast path)",
          values: Array.from({ length: 5000 }, (_, i) => i + 1),
        },
        {
          name: "base at int32 upper boundary (0x7ffe_ffff + 1 -> float fallback)",
          values: Array.from({ length: 500 }, (_, i) => 0x7fff_0000 + i),
        },
        {
          name: "base at exact int32 safe max (0x7ffe_ffff -> int32 fast path)",
          values: Array.from({ length: 500 }, (_, i) => 0x7ffe_ffff + i),
        },
        {
          name: "negative int32 base (-2147483648)",
          values: Array.from({ length: 500 }, (_, i) => -0x8000_0000 + i),
        },
        {
          name: "decimal scaledFloat (scaledDiv16) with non-binary-exact decimals",
          values: Array.from({ length: 5000 }, (_, i) => (50 + (i % 4500)) / 100),
        },
        {
          name: "scaledFloat with NaN, ±Inf, and -0 patches",
          values: [
            -0,
            0.29,
            19.99,
            Number.NaN,
            Number.POSITIVE_INFINITY,
            Number.NEGATIVE_INFINITY,
            ...Array.from({ length: 300 }, (_, i) => (100 + i * 7) / 100),
          ],
        },
      ];

      const scratch = new PageScratch();
      for (const tc of cases) {
        const vals = Float64Array.from(tc.values);
        const encoded = encodeFloatPage(vals, null, vals.length, new DistinctSketch(), scratch);
        const entry = {
          extentId: 0n,
          offset: 0,
          length: encoded.bytes.byteLength,
          uncompressedBytes: encoded.bytes.byteLength,
          checksum: 0,
          firstRow: 0,
          rowCount: encoded.rowCount,
          nullCount: encoded.nullCount,
          encoding: encoded.encoding,
          min: encoded.min,
          max: encoded.max,
        };
        const view = parsePage(encoded.bytes.slice(), entry, ValueTag.f64);

        // Multi-chunk decodeRange (from = 0, 2048, 4096) with at = 0 and at > 0
        for (let from = 0; from < tc.values.length; from += BATCH_ROWS) {
          const to = Math.min(tc.values.length, from + BATCH_ROWS);
          const count = to - from;
          const dst = f64Vec(new Array<number>(count).fill(0));
          decodeRange(view, from, to, dst, 0);
          const outVals = (dst.data as { values: Float64Array }).values;
          for (let k = 0; k < count; k++) {
            const expected = tc.values[from + k] ?? 0;
            const actual = outVals[k] ?? 0;
            if (Number.isNaN(expected)) expect(Number.isNaN(actual)).toBe(true);
            else expect(Object.is(actual, expected)).toBe(true);
          }

          // Also verify at > 0 offset path
          if (count >= 16) {
            const dstOff = f64Vec(new Array<number>(count + 5).fill(-999));
            decodeRange(view, from, to, dstOff, 5);
            const offVals = (dstOff.data as { values: Float64Array }).values;
            for (let k = 0; k < count; k++) {
              const expected = tc.values[from + k] ?? 0;
              const actual = offVals[k + 5] ?? 0;
              if (Number.isNaN(expected)) expect(Number.isNaN(actual)).toBe(true);
              else expect(Object.is(actual, expected)).toBe(true);
            }
          }
        }

        // Filtered gatherRows (exercises scaledGatherAdd16 / scaledGatherDiv16 for base = 0 and base > 0)
        const selRows = Uint32Array.from(
          Array.from({ length: Math.floor(tc.values.length / 3) }, (_, k) => k * 3),
        );
        if (selRows.length > 0) {
          const gathered = f64Vec(new Array<number>(selRows.length).fill(0));
          gatherRows(view, selRows, 0, selRows.length, 0, gathered, 0);
          const gVals = (gathered.data as { values: Float64Array }).values;
          for (let k = 0; k < selRows.length; k++) {
            const expected = tc.values[selRows[k] ?? 0] ?? 0;
            const actual = gVals[k] ?? 0;
            if (Number.isNaN(expected)) expect(Number.isNaN(actual)).toBe(true);
            else expect(Object.is(actual, expected)).toBe(true);
          }

          const shiftedRows = Uint32Array.from(Array.from(selRows, (r) => r + 100));
          const gatheredShifted = f64Vec(new Array<number>(selRows.length).fill(0));
          gatherRows(view, shiftedRows, 0, shiftedRows.length, 100, gatheredShifted, 0);
          const sVals = (gatheredShifted.data as { values: Float64Array }).values;
          for (let k = 0; k < selRows.length; k++) {
            const expected = tc.values[selRows[k] ?? 0] ?? 0;
            const actual = sVals[k] ?? 0;
            if (Number.isNaN(expected)) expect(Number.isNaN(actual)).toBe(true);
            else expect(Object.is(actual, expected)).toBe(true);
          }
        }
      }
    });
  });

  describe("Fused single-pass direct float64 HashJoin paths", () => {
    it("handles fused 1-column inner gather (f64, safe int64, i32) with edge-case probe keys", async () => {
      // Build: keys [0, 1, 2, 3, 4], payloads [100, 101, 102, 103, 104]
      const buildF64: Batch = {
        length: 5,
        selection: null,
        columns: [f64Vec([0, 1, 2, 3, 4]), f64Vec([100, 101, 102, 103, 104])],
      };
      // Probe: includes -0 (MUST match 0!), NaN, ±Inf, 2^31, -2^31-1, 1.5, -1, 5, and valid hits
      const probeKeys = [
        -0,
        Number.NaN,
        Number.POSITIVE_INFINITY,
        Number.NEGATIVE_INFINITY,
        2 ** 31,
        -(2 ** 31) - 1,
        1.5,
        -1,
        5,
        2,
        4,
      ];
      const probe: Batch = {
        length: probeKeys.length,
        selection: null,
        columns: [f64Vec(probeKeys), i32Vec(probeKeys.map((_, i) => i))],
      };
      // Filtered probe selection (rows !== null)
      const filteredProbe: Batch = {
        length: probeKeys.length,
        selection: { rows: Uint16Array.from([0, 1, 6, 9, 10]), count: 5 },
        columns: [f64Vec(probeKeys), i32Vec(probeKeys.map((_, i) => i))],
      };

      const specF64: HashJoinSpec = {
        kind: "inner",
        probeTypes: [F64, I32],
        buildTypes: [F64, F64],
        probeKeys: [0],
        buildKeys: [0],
        nullSafe: [false],
        residual: null,
        publishes: [],
        unusedBuild: [0],
      };

      const denseOut = await runJoin(specF64, [buildF64], [probe]);
      expect(denseOut).toEqual([
        [-0, 0, null, 100],
        [2, 9, null, 102],
        [4, 10, null, 104],
      ]);

      const selOut = await runJoin(specF64, [buildF64], [filteredProbe]);
      expect(selOut).toEqual([
        [-0, 0, null, 100],
        [2, 9, null, 102],
        [4, 10, null, 104],
      ]);

      // Zero-match batch must return empty cleanly
      const missProbe: Batch = {
        length: 3,
        selection: null,
        columns: [f64Vec([99, Number.NaN, 1.5]), i32Vec([0, 1, 2])],
      };
      expect(await runJoin(specF64, [buildF64], [missProbe])).toEqual([]);

      // Safe int64 payload (e.g., q8 cohort_month)
      const buildI64: Batch = {
        length: 3,
        selection: null,
        columns: [f64Vec([1, 2, 3]), safeI64Vec([1000, 2000, 3000])],
      };
      const specI64: HashJoinSpec = {
        ...specF64,
        buildTypes: [F64, I64],
      };
      const outI64 = await runJoin(specI64, [buildI64], [filteredProbe]);
      expect(outI64).toEqual([[2, 9, null, 2000n]]);

      // i32 payload
      const buildI32: Batch = {
        length: 3,
        selection: null,
        columns: [f64Vec([0, 2, 4]), i32Vec([10, 20, 30])],
      };
      const specI32: HashJoinSpec = {
        ...specF64,
        buildTypes: [F64, I32],
      };
      const outI32 = await runJoin(specI32, [buildI32], [filteredProbe]);
      expect(outI32).toEqual([
        [-0, 0, null, 10],
        [2, 9, null, 20],
        [4, 10, null, 30],
      ]);
    });

    it("handles fused 1-column left gather (all-match, partial-miss, all-miss, and edge keys)", async () => {
      const build: Batch = {
        length: 3,
        selection: null,
        columns: [f64Vec([0, 2, 4]), f64Vec([10.5, 20.5, 30.5])],
      };
      const spec: HashJoinSpec = {
        kind: "left",
        probeTypes: [F64],
        buildTypes: [F64, F64],
        probeKeys: [0],
        buildKeys: [0],
        nullSafe: [false],
        residual: null,
        publishes: [],
        unusedBuild: [0],
      };

      // Partial miss with -0 match + NaN/Inf/2^31/fractional misses
      const partial: Batch = {
        length: 7,
        selection: null,
        columns: [f64Vec([-0, 1, 2, Number.NaN, 2 ** 31, 1.5, 4])],
      };
      const partialOut = await runJoin(spec, [build], [partial]);
      expect(partialOut).toEqual([
        [-0, null, 10.5],
        [1, null, null],
        [2, null, 20.5],
        [Number.NaN, null, null],
        [2 ** 31, null, null],
        [1.5, null, null],
        [4, null, 30.5],
      ]);

      // All-match batch (validity must be null)
      const allMatch: Batch = {
        length: 3,
        selection: null,
        columns: [f64Vec([0, 2, 4])],
      };
      expect(await runJoin(spec, [build], [allMatch])).toEqual([
        [0, null, 10.5],
        [2, null, 20.5],
        [4, null, 30.5],
      ]);

      // All-miss batch
      const allMiss: Batch = {
        length: 2,
        selection: null,
        columns: [f64Vec([99, Number.POSITIVE_INFINITY])],
      };
      expect(await runJoin(spec, [build], [allMiss])).toEqual([
        [99, null, null],
        [Number.POSITIVE_INFINITY, null, null],
      ]);
    });

    it("handles fused 0-gather inner/semi/anti and fused direct mark joins across edge keys", async () => {
      const build: Batch = {
        length: 3,
        selection: null,
        columns: [f64Vec([0, 2, 5])],
      };
      const probeVals = [-0, 1, 2, Number.NaN, 2 ** 31, 1.5, 5];
      const probe: Batch = {
        length: probeVals.length,
        selection: null,
        columns: [f64Vec(probeVals)],
      };

      // Semi join (direct bits)
      const semiOut = await runJoin(
        {
          kind: "semi",
          probeTypes: [F64],
          buildTypes: [F64],
          probeKeys: [0],
          buildKeys: [0],
          nullSafe: [false],
          residual: null,
          publishes: [],
        },
        [build],
        [probe],
      );
      expect(semiOut).toEqual([[-0], [2], [5]]);

      // Anti join (direct bits)
      const antiOut = await runJoin(
        {
          kind: "anti",
          probeTypes: [F64],
          buildTypes: [F64],
          probeKeys: [0],
          buildKeys: [0],
          nullSafe: [false],
          residual: null,
          publishes: [],
        },
        [build],
        [probe],
      );
      expect(antiOut.map((r) => r[0])).toEqual([1, Number.NaN, 2 ** 31, 1.5]);

      // Mark join (direct heads for floating keys)
      const markOut = await runJoin(
        {
          kind: "mark",
          probeTypes: [F64],
          buildTypes: [F64],
          probeKeys: [0],
          buildKeys: [0],
          nullSafe: [false],
          residual: null,
          publishes: [],
          correlated: 0,
        },
        [build],
        [probe],
      );
      expect(markOut.map((r) => r[1])).toEqual([true, false, true, false, false, false, true]);

      // Filtered probe mark join
      const filteredProbe: Batch = {
        length: probeVals.length,
        selection: { rows: Uint16Array.from([0, 1, 3, 6]), count: 4 },
        columns: [f64Vec(probeVals)],
      };
      const markSelOut = await runJoin(
        {
          kind: "mark",
          probeTypes: [F64],
          buildTypes: [F64],
          probeKeys: [0],
          buildKeys: [0],
          nullSafe: [false],
          residual: null,
          publishes: [],
          correlated: 0,
        },
        [build],
        [filteredProbe],
      );
      expect(markSelOut.map((r) => r[1])).toEqual([true, false, false, true]);
    });

    it("handles mixed buildFast + buildDict join on filtered probe (q9 customers shape)", async () => {
      const build: Batch = {
        length: 4,
        selection: null,
        columns: [
          f64Vec([1, 2, 3, 4]),
          f64Vec([10, 20, 10, 30]),
          texts(["starter", "growth", "enterprise", "starter"]),
        ],
      };
      const probe: Batch = {
        length: 6,
        selection: { rows: Uint16Array.from([0, 2, 4, 5]), count: 4 },
        columns: [f64Vec([1, 99, 3, 88, 2, 4]), f64Vec([5.5, 1.0, 6.5, 2.0, 7.5, 8.5])],
      };
      const out = await runJoin(
        {
          kind: "inner",
          probeTypes: [F64, F64],
          buildTypes: [F64, F64, TEXT],
          probeKeys: [0],
          buildKeys: [0],
          nullSafe: [false],
          residual: null,
          publishes: [],
          unusedBuild: [0],
        },
        [build],
        [probe],
      );
      expect(out).toEqual([
        [1, 5.5, null, 10, "starter"],
        [3, 6.5, null, 10, "enterprise"],
        [2, 7.5, null, 20, "growth"],
        [4, 8.5, null, 30, "starter"],
      ]);
    });
  });

  describe("End-to-end SQL parity on stored segments (q15 / q6 / q9 shapes)", () => {
    it("executes q15-style multi-LEFT-JOIN grouped CTEs and q6-style NOT IN over stored segments", async () => {
      const backend = new MemoryBackend();
      let db = await MinnowDatabase.open({ backend, durability: "relaxed" });
      await db.execute(
        "CREATE TABLE orders (order_id DOUBLE PRECISION PRIMARY KEY, customer_id DOUBLE PRECISION, status TEXT)",
      );
      await db.execute(
        "CREATE TABLE discounts (discount_id DOUBLE PRECISION PRIMARY KEY, order_id DOUBLE PRECISION, amount DOUBLE PRECISION)",
      );
      await db.execute(
        "CREATE TABLE taxes (tax_id DOUBLE PRECISION PRIMARY KEY, order_id DOUBLE PRECISION, tax_amount DOUBLE PRECISION)",
      );
      await db.execute(
        "CREATE TABLE returns (return_id DOUBLE PRECISION PRIMARY KEY, order_id DOUBLE PRECISION)",
      );

      const nOrders = 2500;
      await db.insert("orders", {
        columns: {
          order_id: Array.from({ length: nOrders }, (_, i) => i + 1),
          customer_id: Array.from({ length: nOrders }, (_, i) => (i % 500) + 1),
          status: Array.from(
            { length: nOrders },
            (_, i) => ["created", "paid", "shipped", "returned"][i % 4] ?? "created",
          ),
        },
      });
      await db.insert("discounts", {
        columns: {
          discount_id: Array.from({ length: 625 }, (_, i) => i + 1),
          order_id: Array.from({ length: 625 }, (_, i) => i * 4 + 1),
          amount: Array.from({ length: 625 }, (_, i) => 2 + (i % 10) * 0.5),
        },
      });
      await db.insert("taxes", {
        columns: {
          tax_id: Array.from({ length: nOrders * 3 }, (_, i) => i + 1),
          order_id: Array.from({ length: nOrders * 3 }, (_, i) => Math.floor(i / 3) + 1),
          tax_amount: Array.from({ length: nOrders * 3 }, (_, i) => 0.5 + (i % 10) * 0.1),
        },
      });
      await db.insert("returns", {
        columns: {
          return_id: Array.from({ length: 250 }, (_, i) => i + 1),
          order_id: Array.from({ length: 250 }, (_, i) => i * 10 + 1),
        },
      });
      await db.close();

      // Reopen to ensure encoded stored segments (forSafe16 / scaledDiv16) are read.
      db = await MinnowDatabase.open({ backend, durability: "relaxed" });
      try {
        const q15 = await db.query(`
          WITH d AS (SELECT order_id, SUM(amount) AS amount FROM discounts GROUP BY order_id),
               t AS (SELECT order_id, SUM(tax_amount) AS amount FROM taxes GROUP BY order_id)
          SELECT o.status,
                 ROUND(SUM(COALESCE(d.amount, 0))::NUMERIC, 2) AS discounts,
                 ROUND(SUM(COALESCE(t.amount, 0))::NUMERIC, 2) AS taxes
          FROM orders o
          LEFT JOIN d ON d.order_id = o.order_id
          LEFT JOIN t ON t.order_id = o.order_id
          GROUP BY o.status
          ORDER BY o.status
        `);
        const rows15 = q15.rows();
        expect(rows15).toHaveLength(4);
        // Only status = 'created' (i % 4 === 0, order_id = 1,5,9,...) has discounts!
        const created = rows15.find((r) => r.status === "created");
        const paid = rows15.find((r) => r.status === "paid");
        expect(Number(created?.discounts)).toBeGreaterThan(0);
        expect(Number(paid?.discounts)).toBe(0);
        expect(Number(created?.taxes)).toBeGreaterThan(0);
        expect(Number(paid?.taxes)).toBeGreaterThan(0);

        const q6 = await db.query(`
          SELECT o.customer_id, COUNT(*) AS cnt
          FROM orders o
          WHERE o.order_id NOT IN (SELECT order_id FROM returns)
          GROUP BY o.customer_id
          HAVING COUNT(*) >= 4
        `);
        // 500 customers each have 5 orders; returns are order_id = i*10+1, removing all 5 orders
        // from the 50 customers with customer_id % 10 === 1 -> 450 customers keep >= 4 orders.
        expect(q6.rowCount).toBe(450);
      } finally {
        await db.close();
      }
    });
  });
});
