/**
 * Regression tests for join speedups:
 * - BuildTextDict / ProbeTextDict (dictionary identity stability, growth identity bump,
 *   cardinality & byte caps, ByteCharge refusal unwinding, NULL validity, overflow safety)
 * - JoinTable.lookupVector direct-from-vector words probing (int32 & safe int64, negatives, NULLs)
 * - Outer aligned zero-copy key reuse (NULLs, misses, all-hit, all-miss, nullSafe)
 * - Fused multiplicity inner join (0/1/multi/carryover > BATCH_ROWS, nullable validity bitmap)
 */
import { describe, expect, it } from "vitest";
import { ColumnStore } from "./column-store.js";
import {
  BuildTextDict,
  MAX_JOIN_DICT_BYTES,
  MAX_JOIN_DICT_ENTRIES,
  ProbeTextDict,
} from "./join-text-dict.js";
import { KeyLayout, KeyScratch, extractKeys } from "./join-keys.js";
import { JoinTable } from "./join-table.js";
import { Slice, runToEnd } from "./slices.js";
import {
  BIG,
  INT,
  DBL,
  TEXT,
  batchesOf,
  canonical,
  oracleJoin,
  runJoin,
  vectorOf,
  type Row,
} from "./join-fixtures.js";
import type { HashJoinKind, HashJoinSpec } from "./join.js";
import type { PhysicalType } from "../types.js";
import { valueAt } from "./kernels/test-support.js";
import { BATCH_ROWS, type Vector } from "../vector/vector.js";
import type { ByteCharge } from "../vector/varlen.js";
import { StarBuckets } from "./join-star-buckets.js";

function spec(
  kind: HashJoinKind,
  probeTypes: readonly PhysicalType[],
  buildTypes: readonly PhysicalType[],
  keys = 1,
  extra: Partial<HashJoinSpec> = {},
): HashJoinSpec {
  const idx = Array.from({ length: keys }, (_, i) => i);
  return {
    kind,
    probeTypes,
    buildTypes,
    probeKeys: idx,
    buildKeys: idx,
    nullSafe: idx.map(() => false),
    residual: null,
    publishes: [],
    ...extra,
  };
}

function oracleOf(s: HashJoinSpec) {
  return {
    kind: s.kind,
    probeKeys: s.probeKeys,
    buildKeys: s.buildKeys,
    nullSafe: s.nullSafe,
    probeWidth: s.probeTypes.length,
    buildWidth: s.buildTypes.length,
  };
}

function makeCharge(limit = Infinity): {
  charge: ByteCharge;
  held: () => number;
  attempts: () => number;
  denyAt: (n: number) => void;
} {
  let held = 0;
  let attempts = 0;
  let deny = -1;
  return {
    charge: {
      allocate(bytes: number) {
        attempts++;
        if (attempts === deny || held + bytes > limit) return false;
        held += bytes;
        return true;
      },
      free(bytes: number) {
        held -= bytes;
      },
    },
    held: () => held,
    attempts: () => attempts,
    denyAt: (n: number) => {
      deny = n;
    },
  };
}

describe("BuildTextDict", () => {
  it("builds immutable dictionary over multi-chunk store with NULLs, UTF-8, and empty strings", () => {
    const tracker = makeCharge();
    const store = new ColumnStore([TEXT], tracker.charge);
    const values: Array<string | null> = [];
    const palette = ["paid", "", "汉😀", null, "pending", "paid", "refunded"];
    for (let i = 0; i < 2500; i++) values.push(palette[i % palette.length] ?? null);
    for (const batch of batchesOf(
      [TEXT],
      values.map((v): Row => [v]),
    )) {
      expect(store.append(batch.columns, null, 0, batch.length)).toBe(batch.length);
    }
    const dict = runToEnd(
      BuildTextDict.buildJob(store, 0, TEXT, tracker.charge, new Slice(Infinity)),
    );
    expect(dict).not.toBeNull();
    if (dict === null) return;
    try {
      expect(dict.hasNulls).toBe(true);
      expect(dict.vector.length).toBe(5);
      // Pair gather
      const pairBuild = Int32Array.from([0, 1, 2, 3, 4, 2499]);
      const pairVec = dict.gatherPairs(pairBuild, pairBuild.length);
      expect(pairVec.form).toBe("dictionary");
      expect(pairVec.dictionaryId).toBe(dict.id);
      for (let i = 0; i < pairBuild.length; i++) {
        expect(valueAt(pairVec, i)).toBe(values[pairBuild[i] ?? 0]);
      }
      // Aligned gather (outer = true with misses + hits + nulls)
      const heads = Int32Array.from([1, 0, 3, 4, 0, 2500]);
      const alignedVec = dict.gatherAligned(heads, null, heads.length, heads.length, true);
      expect(alignedVec.dictionaryId).toBe(dict.id);
      expect(valueAt(alignedVec, 0)).toBe(values[0]);
      expect(valueAt(alignedVec, 1)).toBeNull();
      expect(valueAt(alignedVec, 2)).toBe(values[2]);
      expect(valueAt(alignedVec, 3)).toBeNull();
      expect(valueAt(alignedVec, 4)).toBeNull();
      expect(valueAt(alignedVec, 5)).toBe(values[2499]);
    } finally {
      dict.close();
      store.close();
      expect(tracker.held()).toBe(0);
    }
  });

  it("returns null with zero retained bytes when cardinality or byte cap is exceeded or charge refuses", () => {
    // 1. Cardinality cap (> MAX_JOIN_DICT_ENTRIES)
    {
      const tracker = makeCharge();
      const store = new ColumnStore([TEXT], tracker.charge);
      const rows: Row[] = Array.from({ length: MAX_JOIN_DICT_ENTRIES + 1 }, (_, i) => [
        `k_${String(i)}`,
      ]);
      for (const b of batchesOf([TEXT], rows)) store.append(b.columns, null, 0, b.length);
      const before = tracker.held();
      const dict = runToEnd(
        BuildTextDict.buildJob(store, 0, TEXT, tracker.charge, new Slice(Infinity)),
      );
      expect(dict).toBeNull();
      expect(tracker.held()).toBe(before);
      store.close();
      expect(tracker.held()).toBe(0);
    }
    // 2. Byte cap (> MAX_JOIN_DICT_BYTES)
    {
      const tracker = makeCharge();
      const store = new ColumnStore([TEXT], tracker.charge);
      const big = "a".repeat(2000);
      const rows: Row[] = Array.from(
        { length: Math.ceil(MAX_JOIN_DICT_BYTES / 2000) + 1 },
        (_, i) => [`${String(i)}_${big}`],
      );
      for (const b of batchesOf([TEXT], rows)) store.append(b.columns, null, 0, b.length);
      const before = tracker.held();
      const dict = runToEnd(
        BuildTextDict.buildJob(store, 0, TEXT, tracker.charge, new Slice(Infinity)),
      );
      expect(dict).toBeNull();
      expect(tracker.held()).toBe(before);
      store.close();
      expect(tracker.held()).toBe(0);
    }
    // 3. Charge refusal at every allocation point
    for (let deny = 1; deny <= 6; deny++) {
      const storeTracker = makeCharge();
      const store = new ColumnStore([TEXT], storeTracker.charge);
      const rows: Row[] = Array.from({ length: 100 }, (_, i) => [
        `val_${String(i)}_${"x".repeat(60)}`,
      ]);
      for (const b of batchesOf([TEXT], rows)) store.append(b.columns, null, 0, b.length);
      const dictTracker = makeCharge();
      dictTracker.denyAt(deny);
      const dict = runToEnd(
        BuildTextDict.buildJob(store, 0, TEXT, dictTracker.charge, new Slice(Infinity)),
      );
      if (dict !== null) dict.close();
      expect(dictTracker.held()).toBe(0);
      store.close();
      expect(storeTracker.held()).toBe(0);
    }
  });
});

describe("ProbeTextDict", () => {
  it("mints a fresh dictionaryId when entries grow and reuses it on steady-state batches", () => {
    const tracker = makeCharge();
    const dict = new ProbeTextDict(TEXT, tracker.charge);
    try {
      const v1 = vectorOf(TEXT, ["alpha", "beta", null]);
      const pairs1 = Uint16Array.from([0, 0, 1, 2, 2]);
      const out1 = dict.gatherPairs(v1, pairs1, pairs1.length);
      expect(out1).not.toBeNull();
      if (out1 === null) return;
      const id1 = out1.dictionaryId;
      const snap1 = out1.dictionary;
      expect(snap1.length).toBe(2);
      expect([0, 1, 2, 3, 4].map((i) => valueAt(out1, i))).toEqual([
        "alpha",
        "alpha",
        "beta",
        null,
        null,
      ]);

      // Batch 2: only existing entries -> MUST reuse id1!
      const v2 = vectorOf(TEXT, ["beta", "alpha"]);
      const pairs2 = Uint16Array.from([0, 1, 1]);
      const out2 = dict.gatherPairs(v2, pairs2, pairs2.length);
      expect(out2).not.toBeNull();
      expect(out2?.dictionaryId).toBe(id1);
      expect([0, 1, 2].map((i) => valueAt(out2 as Vector, i))).toEqual(["beta", "alpha", "alpha"]);

      // Batch 3: new entry "gamma" -> MUST mint a NEW dictionaryId while keeping snap1 intact!
      const v3 = vectorOf(TEXT, ["gamma", "alpha"]);
      const pairs3 = Uint16Array.from([0, 0, 1]);
      const out3 = dict.gatherPairs(v3, pairs3, pairs3.length);
      expect(out3).not.toBeNull();
      expect(out3?.dictionaryId).not.toBe(id1);
      expect(out3?.dictionary.length).toBe(3);
      expect(snap1.length).toBe(2);
      expect([0, 1, 2].map((i) => valueAt(out3 as Vector, i))).toEqual(["gamma", "gamma", "alpha"]);

      // Pass-through for an input DictionaryVector preserves its original dictionaryId.
      const dv = vectorOf(TEXT, ["x", null, "y", "x"], { dictionary: true });
      if (dv.form !== "dictionary") throw new Error("expected dictionary");
      const outDict = dict.gatherPairs(dv, Uint16Array.from([0, 1, 2, 3]), 4);
      expect(outDict).not.toBeNull();
      expect(outDict?.dictionaryId).toBe(dv.dictionaryId);
      expect([0, 1, 2, 3].map((i) => valueAt(outDict as Vector, i))).toEqual(["x", null, "y", "x"]);
    } finally {
      dict.close();
      expect(tracker.held()).toBe(0);
    }
  });

  it("overflows cleanly to null without corrupting prior snapshots and frees all bytes on close", () => {
    const tracker = makeCharge();
    const dict = new ProbeTextDict(TEXT, tracker.charge);
    try {
      const first = vectorOf(TEXT, ["keep_me", "also_keep"]);
      const out1 = dict.gatherPairs(first, Uint16Array.from([0, 1]), 2);
      expect(out1).not.toBeNull();
      const snap1 = out1?.dictionary;

      const many = vectorOf(
        TEXT,
        Array.from({ length: MAX_JOIN_DICT_ENTRIES + 5 }, (_, i) => `u_${String(i)}`),
      );
      const ids = Uint16Array.from({ length: MAX_JOIN_DICT_ENTRIES + 5 }, (_, i) => i);
      const overflowed = dict.gatherPairs(many, ids, ids.length);
      expect(overflowed).toBeNull();

      // Prior emitted snapshot entries remain intact.
      expect(snap1?.length).toBe(2);
      if (snap1 === undefined) throw new Error("expected dictionary snapshot");
      expect(valueAt(snap1, 0)).toBe("keep_me");
      expect(valueAt(snap1, 1)).toBe("also_keep");
    } finally {
      dict.close();
      expect(tracker.held()).toBe(0);
    }
  });
});

describe("JoinTable.lookupVector words fast path & direct sparsity threshold", () => {
  it("matches extractKeys + lookup for sparse int32 and safe int64 including negatives, NULLs, and selections", () => {
    const tracker = makeCharge();
    // 1. int32 words table (direct: false)
    {
      const buildVals: Array<number | null> = [
        -2_147_483_648,
        -1,
        0,
        42,
        100_000,
        null,
        2_147_483_647,
      ];
      const probeVals: Array<number | null> = [
        -1,
        null,
        42,
        99,
        -2_147_483_648,
        2_147_483_647,
        0,
        100_000,
        -2,
      ];
      const store = new ColumnStore([INT], tracker.charge);
      const bVec = vectorOf(INT, buildVals);
      store.append([bVec], null, 0, buildVals.length);
      const layout = new KeyLayout([INT], [false]);
      const scratch = new KeyScratch(layout, BATCH_ROWS, tracker.charge);
      const table = JoinTable.build(store, [0], layout, 0, tracker.charge, scratch, {
        direct: false,
      });
      expect(table?.kind).toBe("words");
      if (table === null) throw new Error("expected words table");

      const pVec = vectorOf(INT, probeVals);
      const headsFast = new Int32Array(probeVals.length);
      const headsRef = new Int32Array(probeVals.length);
      const mFast = table.lookupVector(pVec, null, probeVals.length, headsFast, true);
      extractKeys([pVec], null, 0, probeVals.length, scratch, true);
      const mRef = table.lookup(scratch, probeVals.length, headsRef);
      expect(mFast).toBe(mRef);
      expect([...headsFast]).toEqual([...headsRef]);

      // With selection
      const sel = Uint16Array.from([0, 1, 4, 5, 8]);
      const headsSelFast = new Int32Array(sel.length);
      const headsSelRef = new Int32Array(sel.length);
      const msFast = table.lookupVector(pVec, sel, sel.length, headsSelFast, true);
      extractKeys([pVec], sel, 0, sel.length, scratch, true);
      const msRef = table.lookup(scratch, sel.length, headsSelRef);
      expect(msFast).toBe(msRef);
      expect([...headsSelFast]).toEqual([...headsSelRef]);

      table.close();
      store.close();
      tracker.charge.free(KeyScratch.bytes(layout, BATCH_ROWS));
      expect(tracker.held()).toBe(0);
    }

    // 2. safe int64 words table (including negative 64-bit safe integers & boundary values)
    {
      const buildVals: Array<number | null> = [
        -Number.MAX_SAFE_INTEGER,
        -4_294_967_297,
        -1,
        0,
        1,
        4_294_967_296,
        Number.MAX_SAFE_INTEGER,
        null,
      ];
      const probeVals: Array<number | null> = [
        -4_294_967_297,
        -4_294_967_296,
        -1,
        null,
        Number.MAX_SAFE_INTEGER,
        -Number.MAX_SAFE_INTEGER,
        4_294_967_296,
        7,
      ];
      const store = new ColumnStore([BIG], tracker.charge);
      const bVec = vectorOf(BIG, buildVals);
      store.append([bVec], null, 0, buildVals.length);
      const layout = new KeyLayout([BIG], [false]);
      const scratch = new KeyScratch(layout, BATCH_ROWS, tracker.charge);
      const table = JoinTable.build(store, [0], layout, 0, tracker.charge, scratch, {
        direct: false,
      });
      expect(table?.kind).toBe("words");
      if (table === null) throw new Error("expected words table");

      const pVec = vectorOf(BIG, probeVals);
      const headsFast = new Int32Array(probeVals.length);
      const headsRef = new Int32Array(probeVals.length);
      const mFast = table.lookupVector(pVec, null, probeVals.length, headsFast, true);
      extractKeys([pVec], null, 0, probeVals.length, scratch, true);
      const mRef = table.lookup(scratch, probeVals.length, headsRef);
      expect(mFast).toBe(mRef);
      expect([...headsFast]).toEqual([...headsRef]);

      table.close();
      store.close();
      tracker.charge.free(KeyScratch.bytes(layout, BATCH_ROWS));
      expect(tracker.held()).toBe(0);
    }
  });

  it("uses direct addressing for 30x sparse integer builds (returns-like shape) and words past 36x", async () => {
    const build30 = Array.from({ length: 1000 }, (_, i): Row => [i * 30, i]);
    const probe30 = Array.from({ length: 3000 }, (_, i): Row => [i * 10, i]);
    const s30 = spec("inner", [INT, INT], [INT, INT], 1);
    const res30 = await runJoin(s30, build30, probe30);
    expect(res30.join.profile.table).toBe("direct");
    expect(canonical(res30.rows)).toEqual(canonical(oracleJoin(oracleOf(s30), build30, probe30)));
    expect(res30.governor.usedBytes).toBe(0);

    const build100 = Array.from({ length: 1000 }, (_, i): Row => [i * 100, i]);
    const probe100 = Array.from({ length: 2000 }, (_, i): Row => [i * 50, i]);
    const s100 = spec("inner", [INT, INT], [INT, INT], 1);
    const res100 = await runJoin(s100, build100, probe100);
    expect(res100.join.profile.table).toBe("words");
    expect(canonical(res100.rows)).toEqual(
      canonical(oracleJoin(oracleOf(s100), build100, probe100)),
    );
    expect(res100.governor.usedBytes).toBe(0);
  });
});

describe("HashJoin fast paths exact semantics", () => {
  it("outer aligned zero-copy key reuse handles NULL probe keys, misses, all-hits, and nullSafe", async () => {
    const build: Row[] = [
      [1, "a"],
      [3, "b"],
      [5, null],
      [null, "n"],
    ];
    const probe: Row[] = [
      [1, 10],
      [2, 20],
      [null, 30],
      [3, 40],
      [5, 50],
      [9, 60],
    ];
    for (const kind of ["left", "full"] as const) {
      for (const nullSafe of [false, true]) {
        const s = spec(kind, [INT, INT], [INT, TEXT], 1, { nullSafe: [nullSafe] });
        const res = await runJoin(s, build, probe, { batchRows: 64, probeBatchRows: 64 });
        expect(canonical(res.rows)).toEqual(canonical(oracleJoin(oracleOf(s), build, probe)));
        expect(res.governor.usedBytes).toBe(0);
      }
    }
    // Single-column build (key-only LEFT JOIN like join_anti_not_exists / S_anti / S_q10)
    const keyBuild: Row[] = [[10], [30], [50]];
    const keyProbe: Row[] = Array.from({ length: 100 }, (_, i): Row => [i % 7 === 0 ? null : i, i]);
    const sKeyOnly = spec("left", [INT, INT], [INT], 1);
    const rKeyOnly = await runJoin(sKeyOnly, keyBuild, keyProbe);
    expect(canonical(rKeyOnly.rows)).toEqual(
      canonical(oracleJoin(oracleOf(sKeyOnly), keyBuild, keyProbe)),
    );
    expect(rKeyOnly.governor.usedBytes).toBe(0);
  });

  it("fused multiplicity path handles 0/1/multi/carryover > BATCH_ROWS and nullable probe columns", async () => {
    // 2500 duplicate rows on key 2 forces carryover across BATCH_ROWS = 2048!
    const build: Row[] = [[1], [2], ...Array.from({ length: 2499 }, (): Row => [2]), [4], [4]];
    const probe: Row[] = [
      [0, 1.5],
      [1, 2.5],
      [2, 3.5],
      [3, 4.5],
      [4, 5.5],
      [2, 6.5],
    ];
    const s = spec("inner", [INT, DBL], [INT], 1, { unusedBuild: [0], unusedProbe: [0] });
    const res = await runJoin(s, build, probe);
    expect(res.join.profile.table).toBe("direct");
    expect(res.rows.length).toBe(1 + 2500 + 2 + 2500);
    let sum = 0;
    for (const row of res.rows) sum += Number(row[1]);
    expect(sum).toBeCloseTo(2.5 + 2500 * 3.5 + 2 * 5.5 + 2500 * 6.5, 6);
    expect(res.governor.usedBytes).toBe(0);

    // Probe column containing actual NULL falls back cleanly and preserves NULLs.
    const probeNull: Row[] = [
      [1, null],
      [4, 9.25],
      [4, null],
    ];
    const resNull = await runJoin(s, build, probeNull);
    expect(resNull.rows.map((r) => r[1])).toEqual([null, 9.25, 9.25, null, null]);
    expect(resNull.governor.usedBytes).toBe(0);
  });

  it("StarBuckets.stageValid tracks hasNullValues accurately", () => {
    const tracker = makeCharge();
    const b = new StarBuckets(4, 2, 2, tracker.charge);
    try {
      expect(b.hasNullValues).toBe(false);
      expect(b.stageValid(0, 1.25)).toBe(0);
      expect(b.hasNullValues).toBe(false);
      expect(b.isNull(0)).toBe(false);
      expect(b.stage(1, null)).toBe(1);
      expect(b.hasNullValues).toBe(true);
      expect(b.isNull(1)).toBe(true);
    } finally {
      b.close();
      expect(tracker.held()).toBe(0);
    }
  });
});
