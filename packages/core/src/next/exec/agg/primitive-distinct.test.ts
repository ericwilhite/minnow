/**
 * Property-based correctness, growth-bound, and checkpoint-roundtrip tests for `PrimitiveDistinct`.
 *
 * Law:
 * - SQL DISTINCT equality: NULLs ignored, -0 equals +0, all NaNs equal, exact 64-bit integer
 *   identity beyond IEEE-754 safe integer range.
 * - Hybrid hash workspace contract (hash-workspace.ts): `growthBytes(vector, rows, groupCount)`
 *   must bound every allocation made by `filter()` so `HashWorkspace` never throws `HashHeadroomError`.
 * - Checkpoint roundtrip: `members()` + `memberValue()` reconstruct the exact membership set with
 *   zero leaked bytes after `close()`.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import { Governor } from "../../memory/governor.js";
import type { Rel } from "../../ir/ir.js";
import { MemorySpillService } from "../../spill/memory-spill.js";
import type { PhysicalType } from "../../types.js";
import {
  newDictionaryId,
  type FlatVector,
  type Selection,
  type Vector,
} from "../../vector/vector.js";
import { OutputArena } from "../kernels/vectors.js";
import { PageWriter, SpillFiles } from "../spill-pages.js";
import { Charge, Pool, SpillIo } from "../spill-pool.js";
import { AggregateOperator } from "./aggregate.js";
import { GroupCheckpoint } from "./checkpoint.js";
import { TapeDirectory } from "./hash-tape.js";
import { HashWorkspace } from "./hash-workspace.js";
import { PrimitiveDistinct, supportsPrimitiveDistinct } from "./primitive-distinct.js";
import { CollectSink } from "../join-fixtures.js";
import { col } from "../kernels/test-support.js";

const F64: PhysicalType = { kind: "float64" };
const I32: PhysicalType = { kind: "int32", bits: 32 };
const I64: PhysicalType = { kind: "int64" };
const BOOL: PhysicalType = { kind: "bool" };

function canonicalKey(v: number | bigint | boolean): string {
  if (typeof v === "boolean") return v ? "t" : "f";
  if (typeof v === "bigint") return `b:${v.toString()}`;
  if (Number.isNaN(v)) return "NaN";
  if (Object.is(v, -0) || v === 0) return "0";
  return `n:${String(v)}`;
}

function makeFlatVector(
  type: PhysicalType,
  values: ReadonlyArray<number | bigint | boolean | null>,
  forceBigInt = false,
): FlatVector {
  const n = values.length;
  let validity: Uint32Array | null = null;
  for (let i = 0; i < n; i++) {
    if (values[i] === null) {
      validity ??= new Uint32Array((n + 31) >>> 5).fill(0xffff_ffff);
      validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
    }
  }
  if (type.kind === "bool") {
    const arr = new Uint8Array(n);
    for (let i = 0; i < n; i++) arr[i] = values[i] === true ? 1 : 0;
    return { form: "flat", type, length: n, validity, data: { layout: "bool", values: arr } };
  }
  if (type.kind === "int32") {
    const arr = new Int32Array(n);
    for (let i = 0; i < n; i++) arr[i] = Number(values[i] ?? 0) | 0;
    return { form: "flat", type, length: n, validity, data: { layout: "i32", values: arr } };
  }
  if (type.kind === "float64") {
    const arr = new Float64Array(n);
    for (let i = 0; i < n; i++) arr[i] = Number(values[i] ?? 0);
    return { form: "flat", type, length: n, validity, data: { layout: "f64", values: arr } };
  }
  const needsBig =
    forceBigInt ||
    values.some(
      (v) =>
        typeof v === "bigint" &&
        (v > BigInt(Number.MAX_SAFE_INTEGER) || v < BigInt(Number.MIN_SAFE_INTEGER)),
    );
  if (needsBig) {
    const arr = new BigInt64Array(n);
    for (let i = 0; i < n; i++) {
      const v = values[i];
      arr[i] = v === null ? 0n : typeof v === "bigint" ? v : BigInt(Math.trunc(Number(v)));
    }
    return {
      form: "flat",
      type,
      length: n,
      validity,
      data: { layout: "int64", values: { repr: "int64", values: arr } },
    };
  }
  const arr = new Float64Array(n);
  for (let i = 0; i < n; i++) arr[i] = values[i] === null ? 0 : Number(values[i]);
  return {
    form: "flat",
    type,
    length: n,
    validity,
    data: { layout: "int64", values: { repr: "safe", values: arr } },
  };
}

function readSingleValue(vec: FlatVector): number | bigint | boolean {
  const data = vec.data;
  if (data.layout === "bool") return (data.values[0] ?? 0) !== 0;
  if (data.layout === "i32") return data.values[0] ?? 0;
  if (data.layout === "f64" || data.layout === "f32") return data.values[0] ?? 0;
  if (data.layout === "int64") {
    return data.values.repr === "safe"
      ? BigInt(Math.trunc(data.values.values[0] ?? 0))
      : (data.values.values[0] ?? 0n);
  }
  throw new Error(`Unexpected layout ${data.layout}`);
}

it.each(seedsFor("primitive-distinct-property", [0xc101, 0xc102]))(
  "matches reference set, honors growthBytes strictly, and roundtrips members (seed %i)",
  async (seed) => {
    const reach = createReach("PrimitiveDistinct property", [
      "i32-tier",
      "f64-upgrade",
      "f64-specials",
      "i64-upgrade",
      "overflow-groups",
      "scalar-mode",
      "dictionary-vector",
      "checkpoint-roundtrip",
      "zero-leak",
    ]);

    expect(supportsPrimitiveDistinct(F64)).toBe(true);
    expect(supportsPrimitiveDistinct(I32)).toBe(true);
    expect(supportsPrimitiveDistinct(I64)).toBe(true);
    expect(supportsPrimitiveDistinct(BOOL)).toBe(true);
    expect(supportsPrimitiveDistinct({ kind: "text" })).toBe(false);

    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom<"f64" | "i32" | "i64" | "bool">("f64", "i32", "i64", "bool"),
        fc.constantFrom<"small" | "overflow" | "scalar">("small", "overflow", "scalar"),
        fc.integer({ min: 1, max: 300 }),
        async (kind, groupMode, batchCountSeed) => {
          reach.beginHistory();
          const type: PhysicalType =
            kind === "f64" ? F64 : kind === "i32" ? I32 : kind === "i64" ? I64 : BOOL;
          const scalar = groupMode === "scalar";
          const maxGroup = groupMode === "scalar" ? 0 : groupMode === "small" ? 15 : 310;
          if (groupMode === "overflow") reach.reach("overflow-groups");
          if (scalar) reach.reach("scalar-mode");

          const gov = new Governor(32 << 20);
          const grant = await gov.admit({
            label: "primitive-distinct-test",
            minimumBytes: 4096,
            spillable: true,
          });
          const workspace = new HashWorkspace(grant, 4096, () => 16 << 20);
          let batchPeakUsed = 0;
          const tracked = {
            allocate(bytes: number): boolean {
              const ok = workspace.allocate(bytes);
              if (workspace.used > batchPeakUsed) batchPeakUsed = workspace.used;
              return ok;
            },
            free(bytes: number): void {
              workspace.free(bytes);
            },
          };
          const set = new PrimitiveDistinct(type, tracked);
          const expected = new Map<number, Set<string>>();
          const out: Selection = { rows: new Uint16Array(512), count: 0 };

          try {
            // 4 batches: first integer-only, second introduces wide/specials, third dictionary/nulls, fourth repeats.
            const batches: Array<{
              gids: Int32Array;
              vec: Vector;
              raw: ReadonlyArray<number | bigint | boolean | null>;
            }> = [];

            const rng = (i: number, salt: number) =>
              Math.abs(Math.imul(i * 1103515245 + salt + batchCountSeed, 2654435761)) >>> 0;

            for (let b = 0; b < 4; b++) {
              const n = b === 0 && scalar ? 512 : 128;
              const gids = new Int32Array(n);
              const raw = new Array<number | bigint | boolean | null>(n);
              for (let i = 0; i < n; i++) {
                const r = rng(i, b * 977);
                gids[i] = scalar
                  ? 0
                  : b === 0 && groupMode === "overflow"
                    ? r % 20
                    : r % (maxGroup + 1);
                if (r % 13 === 0) {
                  raw[i] = null;
                } else if (kind === "bool") {
                  raw[i] = (r & 1) === 1;
                } else if (kind === "i32") {
                  raw[i] = r % 5 === 0 ? 0 : (r % 61) - 30;
                  reach.reach("i32-tier");
                } else if (kind === "f64") {
                  if (b === 0) {
                    raw[i] = scalar ? i + 1 : r % 7 === 0 ? 0 : (r % 41) - 20;
                    reach.reach("i32-tier");
                  } else if (i < 6) {
                    const specials = [0, -0, NaN, NaN, Infinity, -Infinity];
                    raw[i] = specials[i] ?? 0;
                    reach.reach("f64-specials");
                    reach.reach("f64-upgrade");
                  } else {
                    raw[i] = (r % 41) * 0.25 + (b === 1 ? 1e12 : 0);
                    reach.reach("f64-upgrade");
                  }
                } else {
                  if (b === 0) {
                    raw[i] = BigInt(scalar ? i + 1 : (r % 41) - 20);
                  } else {
                    raw[i] =
                      i % 3 === 0
                        ? 9007199254740993n + BigInt(r % 11)
                        : i % 3 === 1
                          ? -9007199254740995n - BigInt(r % 11)
                          : BigInt((r % 25) - 12);
                    reach.reach("i64-upgrade");
                  }
                }
              }
              let vec: Vector;
              if (b === 2 && kind !== "bool") {
                // Build a dictionary vector to exercise dictionary decoding path.
                const dictValues = raw.slice(0, 16).map((v) => v ?? (kind === "i64" ? 0n : 0));
                const dict = makeFlatVector(type, dictValues, kind === "i64");
                const codes = new Int32Array(n);
                let validity: Uint32Array | null = null;
                for (let i = 0; i < n; i++) {
                  if (raw[i] === null) {
                    validity ??= new Uint32Array((n + 31) >>> 5).fill(0xffff_ffff);
                    validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
                  } else {
                    const code = i % dictValues.length;
                    codes[i] = code;
                    raw[i] = dictValues[code] ?? null;
                  }
                }
                vec = {
                  form: "dictionary",
                  type,
                  length: n,
                  validity,
                  dictionary: dict,
                  dictionaryId: newDictionaryId(),
                  codes,
                };
                reach.reach("dictionary-vector");
              } else {
                vec = makeFlatVector(type, raw, kind === "i64" && b > 0);
              }
              batches.push({ gids, vec, raw });
              if (b === 0 && (kind === "f64" || kind === "i64")) {
                // Single-row wide upgrade while existing buckets still have slack >= 1:
                // catches any under-reporting of wide-upgrade bytes in growthBytes().
                const g1 = new Int32Array([0]);
                const raw1: Array<number | bigint | boolean | null> = [
                  kind === "f64" ? 0.5 : 9007199254740993n,
                ];
                batches.push({
                  gids: g1,
                  vec: makeFlatVector(type, raw1, kind === "i64"),
                  raw: raw1,
                });
              }
            }

            let maxSeenGroup = 0;
            for (const { gids, vec, raw } of batches) {
              for (const gid of gids) {
                if (gid > maxSeenGroup) maxSeenGroup = gid;
              }
              const groupCount = scalar ? 1 : maxSeenGroup + 1;
              const before = workspace.used;
              const estimate = set.growthBytes(vec, vec.length, groupCount);
              const peak = before + estimate;
              const prepared = await workspace.prepare(peak);
              expect(prepared).toBe(true);
              batchPeakUsed = before;
              const res = set.filter(vec, gids, vec.length, null, scalar, out);
              expect(batchPeakUsed).toBeLessThanOrEqual(peak);

              const expectedRows: number[] = [];
              for (let i = 0; i < raw.length; i++) {
                const v = raw[i];
                if (v === null || v === undefined) continue;
                const g = scalar ? 0 : (gids[i] ?? 0);
                let s = expected.get(g);
                if (s === undefined) {
                  s = new Set();
                  expected.set(g, s);
                }
                const key = canonicalKey(v);
                if (!s.has(key)) {
                  s.add(key);
                  expectedRows.push(i);
                }
              }
              expect(Array.from(res.rows.subarray(0, res.count))).toEqual(expectedRows);
            }

            // Verify checkpoint member roundtrip matches the exact reference set.
            const reconstructed = new Map<number, Set<string>>();
            for (const member of set.members()) {
              if (member === undefined) continue;
              const val = readSingleValue(set.memberValue(member.id, type));
              let s = reconstructed.get(member.group);
              if (s === undefined) {
                s = new Set();
                reconstructed.set(member.group, s);
              }
              const key = canonicalKey(val);
              expect(s.has(key)).toBe(false);
              s.add(key);
            }
            expect(reconstructed).toEqual(expected);
            reach.reach("checkpoint-roundtrip");
          } finally {
            set.close();
            workspace.close();
            grant.close();
          }
          expect(gov.usedBytes).toBe(0);
          reach.reach("zero-leak");
        },
      ),
      { seed, numRuns: 36 },
    );

    reach.assertReached();
  },
  60_000,
);

it("checkpoints high-cardinality DISTINCT members in batched spill pages without 1-row page amplification", async () => {
  const rows = 20_000;
  const groups = 8;
  const input: readonly PhysicalType[] = [I32, F64];
  const rel: Extract<Rel, { op: "aggregate" }> = {
    id: 2,
    op: "aggregate",
    input: { id: 1, op: "values", rows: [], output: [] },
    output: [],
    groupBy: [0],
    groupingSets: null,
    aggregates: [
      {
        fn: "count",
        args: [col(1, F64)],
        type: I64,
        distinct: true,
        filter: null,
        orderBy: [],
      },
    ],
  };

  const gov = new Governor(32 << 20);
  const hashGrant = await gov.admit({ label: "hash", minimumBytes: 8 << 20, spillable: true });
  const ioGrant = await gov.admit({ label: "io", minimumBytes: 4 << 20, spillable: false });
  const spill = new MemorySpillService();
  const files = new SpillFiles(spill, 1, {
    allocate: () => false,
    free: () => {
      throw new Error("unbuffered");
    },
  });
  const pool = new Pool(new Charge(ioGrant), 4 << 20);
  const pages = new PageWriter(pool);
  const io = new SpillIo(pool, files, pages, { grant: ioGrant, queryId: 1 }, () => undefined);
  const directory = new TapeDirectory(io, pool);
  const checkpoint = new GroupCheckpoint(directory, 1);
  const arena = new OutputArena(hashGrant, 2048);
  const hash = new AggregateOperator(
    rel,
    { arena, input, params: { slots: [] } },
    hashGrant,
    new CollectSink(),
    { typedLayout: false, packedAverages: false, packedIntegers: false },
  );

  try {
    for (let start = 0; start < rows; start += 2048) {
      const n = Math.min(2048, rows - start);
      const gArr = new Int32Array(n);
      const vArr = new Float64Array(n);
      for (let i = 0; i < n; i++) {
        gArr[i] = (start + i) % groups;
        vArr[i] = start + i + 1;
      }
      hash.push({
        length: n,
        selection: null,
        columns: [
          {
            form: "flat",
            type: I32,
            length: n,
            validity: null,
            data: { layout: "i32", values: gArr },
          },
          {
            form: "flat",
            type: F64,
            length: n,
            validity: null,
            data: { layout: "f64", values: vArr },
          },
        ],
      });
    }
    await checkpoint.save(hash, groups, pool);
    // Unbatched 1-row-per-page checkpointing wrote ~680 B/member (~13.6 MB for 20k members).
    // Batched checkpointing stays well under 1 MiB (~20 B/member including framing).
    expect(files.written).toBeLessThan(1 << 20);
    expect(files.written).toBeGreaterThan(0);

    // Verify every saved member record roundtrips cleanly.
    let memberRows = 0;
    for await (const rec of checkpoint.records()) {
      if (rec.kind === "member") memberRows += rec.length ?? 1;
    }
    expect(memberRows).toBe(rows);
  } finally {
    hash.abort(undefined);
    arena.close();
    await checkpoint.close();
    await files.closeAll();
    directory.detach();
    pages.close();
    pool.close();
    hashGrant.close();
    ioGrant.close();
  }
  expect(gov.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
});

it("promotes dense positive IDs to bitset tier, honors growthBytes strictly across growth/demotion/wide-upgrade, and roundtrips members", async () => {
  for (const kind of ["f64", "i32", "i64"] as const) {
    const type: PhysicalType = kind === "f64" ? F64 : kind === "i32" ? I32 : I64;
    for (const scalar of [true, false]) {
      const gov = new Governor(32 << 20);
      const grant = await gov.admit({
        label: `bitset-${kind}-${String(scalar)}`,
        minimumBytes: 4096,
        spillable: true,
      });
      const workspace = new HashWorkspace(grant, 4096, () => 16 << 20);
      let batchPeakUsed = 0;
      const tracked = {
        allocate(bytes: number): boolean {
          const ok = workspace.allocate(bytes);
          if (workspace.used > batchPeakUsed) batchPeakUsed = workspace.used;
          return ok;
        },
        free(bytes: number): void {
          workspace.free(bytes);
        },
      };
      const set = new PrimitiveDistinct(type, tracked);
      const expected = new Map<number, Set<string>>();
      const out: Selection = { rows: new Uint16Array(2048), count: 0 };

      const pushBatch = async (
        gids: Int32Array,
        raw: ReadonlyArray<number | bigint | null>,
        forceBig = false,
      ): Promise<number> => {
        const vec = makeFlatVector(type, raw, forceBig);
        let maxG = 0;
        for (const g of gids) if (g > maxG) maxG = g;
        const before = workspace.used;
        const estimate = set.growthBytes(vec, vec.length, scalar ? 1 : maxG + 1);
        const peak = before + estimate;
        expect(await workspace.prepare(peak)).toBe(true);
        batchPeakUsed = before;
        const res = set.filter(vec, gids, vec.length, null, scalar, out);
        expect(batchPeakUsed).toBeLessThanOrEqual(peak);

        const expectedRows: number[] = [];
        for (let i = 0; i < raw.length; i++) {
          const v = raw[i];
          if (v === null || v === undefined) continue;
          const g = scalar ? 0 : (gids[i] ?? 0);
          let s = expected.get(g);
          if (s === undefined) {
            s = new Set();
            expected.set(g, s);
          }
          const key = canonicalKey(v);
          if (!s.has(key)) {
            s.add(key);
            expectedRows.push(i);
          }
        }
        expect(Array.from(res.rows.subarray(0, res.count))).toEqual(expectedRows);
        return estimate;
      };

      try {
        // Phase 1: 4,096 dense positive IDs per group (promotes from i32 hash to direct bitset!).
        const groups = scalar ? 1 : 2;
        for (let b = 0; b < 4; b++) {
          const n = 2048;
          const gids = new Int32Array(n);
          const raw = new Array<number | bigint>(n);
          for (let i = 0; i < n; i++) {
            const idx = b * n + i;
            gids[i] = scalar ? 0 : idx % groups;
            const id = Math.floor(idx / groups) + 1;
            raw[i] = kind === "i64" ? BigInt(id) : id;
          }
          await pushBatch(gids, raw);
        }

        // Phase 2: Repeat within current bitRange -> growthBytes should be minimal (base 4096)
        // and filter should emit 0 rows.
        {
          const n = 512;
          const gids = new Int32Array(n);
          const raw = new Array<number | bigint>(n);
          for (let i = 0; i < n; i++) {
            gids[i] = scalar ? 0 : i % groups;
            const id = (i % 100) + 1;
            raw[i] = kind === "i64" ? BigInt(id) : id;
          }
          const est = await pushBatch(gids, raw);
          expect(est).toBe(4096);
        }

        // Phase 3: Expand dense bitRange (values up to 12,000, still well within bitset density).
        {
          const n = 512;
          const gids = new Int32Array(n);
          const raw = new Array<number | bigint>(n);
          for (let i = 0; i < n; i++) {
            gids[i] = scalar ? 0 : i % groups;
            const id = 8000 + i;
            raw[i] = kind === "i64" ? BigInt(id) : id;
          }
          await pushBatch(gids, raw);
        }

        // Phase 4: Verify checkpoint roundtrip while buckets are actively in bitset mode!
        {
          const reconstructed = new Map<number, Set<string>>();
          for (const member of set.members()) {
            if (member === undefined) continue;
            const val = readSingleValue(set.memberValue(member.id, type));
            let s = reconstructed.get(member.group);
            if (s === undefined) {
              s = new Set();
              reconstructed.set(member.group, s);
            }
            const key = canonicalKey(val);
            expect(s.has(key)).toBe(false);
            s.add(key);
          }
          expect(reconstructed).toEqual(expected);
        }

        // Phase 5: Trigger demotion on group 0 (negative + 0 + sparse value) and wide upgrade on group 1 (or 0 in scalar).
        if (kind === "i32") {
          const gids = new Int32Array([0, 0, 0, scalar ? 0 : 1]);
          await pushBatch(gids, [-7, 0, 100_000_000, -42]);
        } else if (kind === "f64") {
          const gids = new Int32Array([0, 0, 0, scalar ? 0 : 1, scalar ? 0 : 1, scalar ? 0 : 1]);
          await pushBatch(gids, [-7, 0, -0, 0.5, NaN, Infinity]);
        } else {
          const gids = new Int32Array([0, 0, scalar ? 0 : 1, scalar ? 0 : 1]);
          await pushBatch(gids, [-7n, 0n, 9007199254740993n, -9007199254740995n], true);
        }

        // Final checkpoint roundtrip after demotion / wide upgrade.
        const reconstructed = new Map<number, Set<string>>();
        for (const member of set.members()) {
          if (member === undefined) continue;
          const val = readSingleValue(set.memberValue(member.id, type));
          let s = reconstructed.get(member.group);
          if (s === undefined) {
            s = new Set();
            reconstructed.set(member.group, s);
          }
          const key = canonicalKey(val);
          expect(s.has(key)).toBe(false);
          s.add(key);
        }
        expect(reconstructed).toEqual(expected);
      } finally {
        set.close();
        workspace.close();
        grant.close();
      }
      expect(gov.usedBytes).toBe(0);
    }
  }
});
