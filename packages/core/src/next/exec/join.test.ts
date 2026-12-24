/**
 * The hash join against a nested-loop oracle with SQL semantics (join-fixtures.ts
 * `oracleJoin`), over generated tables with duplicates, NULLs and every join kind, resident and
 * spilled (tight grants force grace partitioning, recursion and chunked heavy hitters), with and
 * without downstream backpressure. join.pglite.test.ts holds the same oracle to PostgreSQL.
 */
import { afterAll, describe, expect, it } from "vitest";
import { JOIN_WIDE_PRESSURE_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { PhysicalType } from "../types.js";
import {
  ANYNUM,
  ArraySource,
  BIG,
  CollectSink,
  DBL,
  INT,
  TEXT,
  batchesOf,
  canonical,
  oracleJoin,
  residualOf,
  runJoin,
  type Row,
  type RunOptions,
  type Value,
  defined,
} from "./join-fixtures.js";
import { Governor, ValueTooLargeError } from "../memory/governor.js";
import { SpillCorruptionError, type SpillService } from "../spill/contract.js";
import { MemorySpillFile, MemorySpillService } from "../spill/memory-spill.js";
import type { Batch } from "../vector/vector.js";
import { HASH_SEED, KeyLayout, KeyScratch, fmix32, levelHash } from "./join-keys.js";
import { ColumnStore } from "./column-store.js";
import { JoinTable } from "./join-table.js";
import { HashJoin, hashJoinMinimumBytes } from "./join.js";
import { Charge, Pool } from "./spill-pool.js";
import { beginTask, drive, taskClock, type Operator } from "./pipeline.js";
import type { HashJoinKind, HashJoinSpec } from "./join.js";

const KINDS: readonly HashJoinKind[] = ["inner", "left", "right", "full", "semi", "anti", "mark"];
const SEEDS = seedsFor("next-hash-join", [0xb7, 0x10_1a, 0x5eed]);

function spec(
  kind: HashJoinKind,
  probeTypes: readonly PhysicalType[],
  buildTypes: readonly PhysicalType[],
  keys: number,
  extra: Partial<HashJoinSpec> = {},
): HashJoinSpec {
  return {
    kind,
    probeTypes,
    buildTypes,
    probeKeys: Array.from({ length: keys }, (_, i) => i),
    buildKeys: Array.from({ length: keys }, (_, i) => i),
    nullSafe: new Array<boolean>(keys).fill(false),
    residual: null,
    publishes: [],
    ...extra,
  };
}

async function check(
  s: HashJoinSpec,
  build: readonly Row[],
  probe: readonly Row[],
  options: RunOptions = {},
  residual?: (p: Row, b: Row) => boolean | null,
) {
  const full: HashJoinSpec =
    residual === undefined ? s : { ...s, residual: residualOf(s.probeTypes.length, residual) };
  const result = await runJoin(full, build, probe, options);
  const expected = oracleJoin(
    {
      kind: s.kind,
      probeKeys: s.probeKeys,
      buildKeys: s.buildKeys,
      nullSafe: s.nullSafe,
      ...(s.correlated === undefined ? {} : { correlated: s.correlated }),
      ...(residual === undefined ? {} : { residual }),
      probeWidth: s.probeTypes.length,
      buildWidth: s.buildTypes.length,
    },
    build,
    probe,
  );
  expect(canonical(result.rows)).toEqual(canonical(expected));
  expect(result.governor.usedBytes).toBe(0);
  expect(result.spill.bytesInUse).toBe(0);
  return result;
}

describe("hash join: examples", () => {
  const build: Row[] = [
    [1, "a"],
    [2, "b"],
    [2, "b2"],
    [null, "n"],
    [4, "d"],
  ];
  const probe: Row[] = [
    [1, 10],
    [2, 20],
    [3, 30],
    [null, 40],
  ];
  for (const kind of KINDS)
    it(kind, async () => {
      await check(spec(kind, [INT, INT], [INT, TEXT], 1), build, probe);
    });

  it("NOT IN with a NULL in the subquery is never TRUE", async () => {
    const s = spec("mark", [INT], [INT], 1, { correlated: 0 });
    const result = await check(s, [[1], [null]], [[1], [2], [null]]);
    expect(canonical(result.rows)).toEqual(
      canonical([
        [1, true],
        [2, null],
        [null, null],
      ]),
    );
  });

  it("composite IN is exact per column: (1, 2) IN (SELECT 3, NULL) is FALSE", async () => {
    const s = spec("mark", [INT, INT], [INT, INT], 2, { correlated: 0 });
    const probe: Row[] = [
      [1, 2],
      [3, 5],
      [3, null],
    ];
    const result = await check(s, [[3, null]], probe);
    expect(canonical(result.rows)).toEqual(
      canonical([
        [1, 2, false],
        [3, 5, null],
        [3, null, null],
      ]),
    );
  });

  it("a mark's NULL residual makes the match UNKNOWN (ruling R20.1)", async () => {
    const s = spec("mark", [INT, INT], [INT, INT], 1, { correlated: 0 });
    // Residual: probe payload < build payload, NULL when the build payload is NULL.
    const residual = (p: Row, b: Row) =>
      b[1] === null || p[1] === null ? null : (p[1] as number) < (b[1] as number);
    const result = await check(
      s,
      [
        [1, null],
        [2, 10],
        [2, 0],
      ],
      [
        [1, 5],
        [2, 5],
        [3, 5],
      ],
      {},
      residual,
    );
    expect(canonical(result.rows)).toEqual(
      canonical([
        [1, 5, null],
        [2, 5, true],
        [3, 5, false],
      ]),
    );
  });

  it("a mark's filter is the subquery's WHERE: rows where it is NULL take no part (R20.5)", async () => {
    // p(x = 1, w = 0), b(y = 1, z = NULL): x NOT IN (SELECT y FROM b WHERE b.z > p.w) is TRUE
    // in PostgreSQL, so the mark (x IN …) is FALSE. As a residual it would be NULL.
    const s = spec("mark", [INT, INT], [INT, INT], 1, { correlated: 0 });
    const where = (p: Row, b: Row) =>
      b[1] === null || p[1] === null ? null : (b[1] as number) > (p[1] as number);
    const asFilter = await runJoin({ ...s, filter: residualOf(2, where) }, [[1, null]], [[1, 0]]);
    expect(canonical(asFilter.rows)).toEqual(canonical([[1, 0, false]]));
    const asResidual = await runJoin(
      { ...s, residual: residualOf(2, where) },
      [[1, null]],
      [[1, 0]],
    );
    expect(canonical(asResidual.rows)).toEqual(canonical([[1, 0, null]]));
    expect(
      () =>
        new HashJoin(
          { ...spec("semi", [INT], [INT], 1), filter: residualOf(1, where) },
          {} as never,
        ),
    ).toThrow("Only a mark join has a filter");
  });

  it("1 NOT IN (SELECT 1 WHERE NULL::int > 0) is TRUE: the WHERE excludes the row (review #5)", async () => {
    const s = spec("mark", [INT], [INT, INT], 1, { correlated: 0 });
    const where = (_p: Row, b: Row) => (b[1] === null ? null : (b[1] as number) > 0);
    const result = await runJoin({ ...s, filter: residualOf(1, where) }, [[1, null]], [[1]]);
    expect(canonical(result.rows)).toEqual(canonical([[1, false]]));
  });

  it("IN over an empty set is FALSE even for a NULL", async () => {
    const s = spec("mark", [INT], [INT], 1, { correlated: 0 });
    const result = await check(s, [], [[1], [null]]);
    expect(canonical(result.rows)).toEqual(
      canonical([
        [1, false],
        [null, false],
      ]),
    );
  });

  it("float keys: -0 equals 0 and NaN equals NaN across sides", async () => {
    const build: Row[] = [
      [0, "pos"],
      [-0, "neg"],
      [Number.NaN, "nan"],
      [1.5, "x"],
    ];
    const probe: Row[] = [
      [-0, 1],
      [0, 2],
      [Number.NaN, 3],
      [2.5, 4],
    ];
    for (const kind of KINDS) await check(spec(kind, [DBL, INT], [DBL, TEXT], 1), build, probe);
  });

  it("text keys whose hashes collide are still different keys", async () => {
    // xxHash32 with the join's seed maps both strings to 1871889161 (found by search).
    const build: Row[] = [
      ["k52703", 1],
      ["k122690", 2],
      ["k52703", 3],
    ];
    const probe: Row[] = [
      ["k122690", 10],
      ["k52703", 20],
      ["k0", 30],
    ];
    for (const kind of KINDS) await check(spec(kind, [TEXT, INT], [TEXT, INT], 1), build, probe);
  });

  it("dense integer keys use direct addressing", async () => {
    const build = Array.from({ length: 5000 }, (_, i): Row => [i, i * 2]);
    const probe = Array.from({ length: 6000 }, (_, i): Row => [(i * 7) % 5500, i]);
    const result = await check(spec("inner", [INT, INT], [INT, INT], 1), build, probe);
    expect(result.join.profile.table).toBe("direct");
  });

  it("sparse keys hash", async () => {
    const build = Array.from({ length: 3000 }, (_, i): Row => [i * 1009, i]);
    const probe = Array.from({ length: 4000 }, (_, i): Row => [(i % 3500) * 1009, i]);
    const result = await check(spec("left", [INT, INT], [INT, INT], 1), build, probe);
    expect(result.join.profile.table).toBe("words");
  });

  it("10x sparse integer keys use direct addressing and existence joins use 1-bit direct bitsets", async () => {
    // 10x sparse regular inner/left join: 1,000 rows over range 10,000 -> direct Int32Array.
    const build10 = Array.from({ length: 1000 }, (_, i): Row => [i * 10, i]);
    const probe10 = Array.from({ length: 5000 }, (_, i): Row => [i * 2, i]);
    const innerRes = await check(spec("inner", [INT, INT], [INT, INT], 1), build10, probe10);
    expect(innerRes.join.profile.table).toBe("direct");

    // 50x sparse existence join: 1,000 rows over range 50,000 -> 1-bit direct bitset (6,252 B vs 200 KB).
    const build50 = Array.from({ length: 1000 }, (_, i): Row => [i * 50, i]);
    const probe50 = Array.from({ length: 3000 }, (_, i): Row => [i * 25, i]);
    for (const kind of ["semi", "anti", "mark"] as const) {
      const res = await check(spec(kind, [INT, INT], [INT, INT], 1), build50, probe50);
      expect(res.join.profile.table, kind).toBe("direct");
    }

    // Direct JoinTable unit check for existenceOnly bitset footprint and null-rows identity lookup.
    let held = 0;
    const charge = {
      allocate(n: number) {
        held += n;
        return true;
      },
      free(n: number) {
        held -= n;
      },
    };
    const store = new ColumnStore([INT], charge);
    for (const b of batchesOf(
      [INT],
      build50.map((r): Row => [r[0] ?? 0]),
    ))
      expect(store.append(b.columns, null, 0, b.length)).toBe(b.length);
    const layout = new KeyLayout([INT], [false]);
    const scratch = new KeyScratch(layout, 2048, charge);
    const table = JoinTable.build(store, [0], layout, 0, charge, scratch, {
      direct: true,
      existenceOnly: true,
    });
    if (table === null) throw new Error("bitset table not built");
    expect(table.kind).toBe("direct");
    expect(table.unique).toBe(true);
    expect(table.next).toBeNull();
    const expectedBitsBytes = Math.ceil((49_950 + 1) / 32) * 4;
    expect(table.retainedBytes).toBe(expectedBitsBytes);
    const [pBatch] = batchesOf([INT], [[-1], [0], [50], [51], [null], [49_950], [50_000]]);
    if (pBatch === undefined) throw new Error("no batch");
    const heads = new Int32Array(7);
    const col0 = pBatch.columns[0];
    if (col0 === undefined) throw new Error("no col");
    expect(table.lookupVector(col0, null, 7, heads)).toBe(3);
    expect([...heads]).toEqual([0, 1, 1, 0, 0, 1, 0]);
    table.close();
    store.close();
    charge.free(KeyScratch.bytes(layout, 2048));
    expect(held).toBe(0);
  });

  it("countOnly direct table stores key multiplicities without next chains and expands across batch boundaries", async () => {
    let held = 0;
    const charge = {
      allocate: (n: number) => {
        held += n;
        return true;
      },
      free: (n: number) => {
        held -= n;
      },
    };
    const buildRows: Row[] = [[10], [10], [10], [12], [null], [15], [15]];
    const store = new ColumnStore([INT], charge);
    for (const b of batchesOf([INT], buildRows))
      expect(store.append(b.columns, null, 0, b.length)).toBe(b.length);
    const layout = new KeyLayout([INT], [false]);
    const scratch = new KeyScratch(layout, 2048, charge);
    const table = JoinTable.build(store, [0], layout, 0, charge, scratch, {
      direct: true,
      countOnly: true,
    });
    if (table === null) throw new Error("multiplicity table not built");
    expect(table.kind).toBe("direct");
    expect(table.multiplicity).toBe(true);
    expect(table.unique).toBe(false);
    expect(table.next).toBeNull();
    // 6 slots (10..15) * 4 B = 24 B, zero duplicate-chain bytes.
    expect(table.retainedBytes).toBe(6 * 4);
    const [pBatch] = batchesOf([INT], [[9], [10], [11], [12], [null], [15], [16]]);
    if (pBatch === undefined) throw new Error("no batch");
    const col0 = pBatch.columns[0];
    if (col0 === undefined) throw new Error("no col");
    const heads = new Int32Array(7);
    table.lookupVector(col0, null, 7, heads, false);
    expect([...heads]).toEqual([0, 3, 0, 1, 0, 2, 0]);
    table.close();
    store.close();
    charge.free(KeyScratch.bytes(layout, 2048));
    expect(held).toBe(0);

    // End-to-end HashJoin with >2048 output rows split across multiple BATCH_ROWS chunks:
    // 1500 copies of key 1, 1000 copies of key 2, unusedBuild=[1] -> gatherColumns=[] -> countOnly.
    const bigBuild: Row[] = [
      ...Array.from({ length: 1500 }, (_, i): Row => [1, i]),
      ...Array.from({ length: 1000 }, (_, i): Row => [2, i]),
    ];
    const bigProbe: Row[] = [
      [1, 10],
      [2, 20],
      [3, 30],
      [1, 40],
      [null, 50],
    ];
    const res = await runJoin(
      spec("inner", [INT, INT], [INT, INT], 1, { unusedBuild: [1], unusedProbe: [0] }),
      bigBuild,
      bigProbe,
    );
    // 1500 (probe 10) + 1000 (probe 20) + 1500 (probe 40) = 4000 rows across 2 output batches.
    expect(res.rows.length).toBe(4000);
    let sumProbe = 0;
    let sumKey = 0;
    for (const r of res.rows) {
      expect(r[3]).toBeNull();
      sumProbe += Number(r[1]);
      sumKey += Number(r[2]);
    }
    expect(sumProbe).toBe(1500 * 10 + 1000 * 20 + 1500 * 40);
    expect(sumKey).toBe(1500 * 1 + 1000 * 2 + 1500 * 1);
    expect(res.governor.usedBytes).toBe(0);

    // When both build cols and probe col 0 are unused, probe col 0 is also pruned to NULL.
    const resBothPruned = await runJoin(
      spec("inner", [INT, INT], [INT, INT], 1, { unusedBuild: [0, 1], unusedProbe: [0] }),
      bigBuild,
      bigProbe,
    );
    expect(resBothPruned.rows.length).toBe(4000);
    let sumProbe2 = 0;
    for (const r of resBothPruned.rows) {
      expect(r[0]).toBeNull();
      expect(r[2]).toBeNull();
      expect(r[3]).toBeNull();
      sumProbe2 += Number(r[1]);
    }
    expect(sumProbe2).toBe(1500 * 10 + 1000 * 20 + 1500 * 40);
    expect(resBothPruned.governor.usedBytes).toBe(0);
  });

  it("sparse direct tables fall back to words without spilling when memory is tight", async () => {
    const innerRes = await check(
      spec("inner", [INT], [INT], 1),
      [[0], [16_383]],
      [[0], [16_383], [7]],
      { cap: "tight", slack: 32_768 },
    );
    expect(innerRes.join.profile.spilledBytes).toBe(0);
    expect(innerRes.join.profile.table).toBe("words");

    const semiRes = await check(
      spec("semi", [INT], [INT], 1),
      [[0], [65_535]],
      [[0], [65_535], [7]],
      { cap: "tight", slack: 9_000 },
    );
    expect(semiRes.join.profile.spilledBytes).toBe(0);
    expect(semiRes.join.profile.table).toBe("words");
  });

  it("conditioned mark join filter reading tested build key returns NULL on Phase-4 probe NULL", async () => {
    // Filter reads b.y (col 2) > p.v (col 1): p(NULL, 0) against b(5) (singleton & multi-row).
    const markSpec: HashJoinSpec = {
      kind: "mark",
      probeTypes: [INT, INT],
      buildTypes: [INT],
      probeKeys: [0],
      buildKeys: [0],
      nullSafe: [false],
      residual: null,
      filter: residualOf(2, (p, b) => {
        const bv = b[0] ?? null;
        const pv = p[1] ?? null;
        return bv === null || pv === null ? null : bv > pv;
      }),
      publishes: [],
    };
    for (const buildRows of [[[5]], [[5], [6]]] as Row[][]) {
      const res = await runJoin(markSpec, buildRows, [
        [null, 0],
        [null, 10],
        [5, 0],
        [5, 10],
      ]);
      expect(canonical(res.rows)).toEqual(
        canonical([
          [null, 0, null],
          [null, 10, false],
          [5, 0, true],
          [5, 10, false],
        ]),
      );
      expect(res.governor.usedBytes).toBe(0);
    }
  });

  it("unusedProbe prunes unread probe columns while preserving columns reused by build keys", async () => {
    // Non-unique build forces #emitPairs / #pairBatch.
    const build: Row[] = [
      [1, 100],
      [1, 101],
      [2, 200],
    ];
    const probe: Row[] = [
      [1, 10],
      [2, 20],
      [3, 30],
    ];
    // Case 1: probe col 0 AND build col 0 both unused -> col 0 emitted as NULL, col 1 & build col 1 exact.
    const bothUnused = await runJoin(
      spec("inner", [INT, INT], [INT, INT], 1, { unusedProbe: [0], unusedBuild: [0] }),
      build,
      probe,
    );
    expect(canonical(bothUnused.rows)).toEqual(
      canonical([
        [null, 10, null, 100],
        [null, 10, null, 101],
        [null, 20, null, 200],
      ]),
    );
    // Case 2: probe col 0 marked unused, but build col 0 IS used (reuses probe col 0) -> build col 0 stays exact!
    const reusedByBuild = await runJoin(
      spec("inner", [INT, INT], [INT, INT], 1, { unusedProbe: [0] }),
      build,
      probe,
    );
    expect(canonical(reusedByBuild.rows)).toEqual(
      canonical([
        [1, 10, 1, 100],
        [1, 10, 1, 101],
        [2, 20, 2, 200],
      ]),
    );
  });
});

/** Random tables: small key domains (duplicates), nulls, the given key types. */
function generate(
  random: () => number,
  keyTypes: readonly PhysicalType[],
  rows: number,
  domain: number,
  nullRate: number,
): Row[] {
  const out: Row[] = [];
  for (let i = 0; i < rows; i++) {
    const row: Value[] = keyTypes.map((type) => {
      if (random() < nullRate) return null;
      const v = Math.floor(random() * domain);
      switch (type.kind) {
        case "int64":
          return BigInt(v) * 1_000_000_007n - 5n;
        case "float64":
          return v === 0 ? -0 : v === 1 ? Number.NaN : v / 4;
        case "text":
          return `k${String(v)}`;
        default:
          return v;
      }
    });
    row.push(i);
    out.push(row);
  }
  return out;
}

const KEY_SETS: ReadonlyArray<readonly PhysicalType[]> = [[INT], [BIG], [DBL], [TEXT], [INT, TEXT]];

describe("hash join: generated against the oracle", () => {
  for (const seed of SEEDS)
    for (const keyTypes of KEY_SETS)
      it(`seed ${String(seed)} keys ${keyTypes.map((t) => t.kind).join("+")}`, async () => {
        const random = mulberry32(seed ^ keyTypes.length);
        for (const kind of KINDS) {
          const n = keyTypes.length;
          const types = [...keyTypes, INT];
          const build = generate(random, keyTypes, 1 + Math.floor(random() * 300), 40, 0.1);
          const probe = generate(random, keyTypes, 1 + Math.floor(random() * 300), 50, 0.1);
          const nullSafe = keyTypes.map(() => kind !== "mark" && random() < 0.3);
          const s = spec(kind, types, types, n, {
            nullSafe,
            ...(kind === "mark" ? { correlated: Math.floor(random() * n) } : {}),
          });
          const options: RunOptions = {
            batchRows: 1 + Math.floor(random() * 300),
            blockEvery: random() < 0.5 ? 1 + Math.floor(random() * 3) : 0,
            skip: random() < 0.3 ? 3 : undefined,
            int64: random() < 0.5 ? "int64" : "safe",
            dictionary: random() < 0.3,
          } as RunOptions;
          await check(s, build, probe, options);
          // With a residual: probe payload < build payload + 150 (NULL never: payloads are set).
          await check(s, build, probe, options, (p, b) => {
            const x = p[n] as number;
            const y = b[n] as number;
            return x % 7 === 3 ? null : x < y + 150;
          });
        }
      });
});

describe("hash join: spill", () => {
  for (const seed of SEEDS)
    for (const kind of KINDS)
      it(`seed ${String(seed)} ${kind} under a tight grant`, async () => {
        const random = mulberry32(seed + 17);
        const types = [INT, TEXT, INT];
        const rows = (count: number, domain: number): Row[] =>
          Array.from({ length: count }, (_, i): Row => {
            const k = random() < 0.02 ? null : Math.floor(random() * domain);
            return [k, `payload-${String(i)}-${"x".repeat(i % 40)}`, i];
          });
        const build = rows(12_000, 9000);
        const probe = rows(9000, 12_000);
        const s = spec(kind, types, types, 1, kind === "mark" ? { correlated: 0 } : {});
        const result = await check(s, build, probe, {
          cap: "tight",
          slack: 256 * 1024,
          blockEvery: 2,
        });
        expect(result.join.profile.spilledBytes).toBeGreaterThan(0);
      });

  it("a heavy hitter key is processed in chunks", async () => {
    const types = [INT, TEXT];
    // One key, several chunks of build rows (more than the pool and grant hold at once); two
    // probe rows hit it, so semi/anti/outer state must carry across the chunks.
    const build: Row[] = Array.from({ length: 30_000 }, (_, i): Row => [
      7,
      `b${String(i)}-${"y".repeat(100)}`,
    ]);
    const probe: Row[] = Array.from({ length: 40 }, (_, i): Row => [
      i === 0 || i === 21 ? 7 : i + 100,
      `p${String(i)}`,
    ]);
    for (const kind of ["inner", "left", "full", "semi", "anti"] as const) {
      const result = await check(spec(kind, types, types, 1), build, probe, {
        cap: "tight",
        slack: 128 * 1024,
      });
      expect(result.join.profile.chunkPasses).toBeGreaterThan(1);
    }
  });

  for (const pad of [450, 700, 850])
    it(`${String(pad)} KiB values progress in row-sized spill steps (review #1)`, async () => {
      // Keep the original 450 KiB case; eager spilling now avoids its staging loans.
      // 850 KiB values force loans even when a one-row probe is borrowed instead of copied.
      const types = [INT, TEXT];
      const big = (k: number, i: number): Row => [k, `${String(i)}-${"v".repeat(pad * 1024)}`];
      const build: Row[] = Array.from({ length: 10 }, (_, i) => big(i % 3, i));
      const probe: Row[] = [big(0, 100), big(1, 101), [9, "miss"]];
      for (const kind of ["inner", "left", "full", "anti"] as const) {
        const result = await check(spec(kind, types, types, 1), build, probe, {
          cap: "tight",
          slack: 0,
        });
        expect(result.join.profile.spilledBytes).toBeGreaterThan(0);
        if (pad === 850) expect(result.join.profile.loans).toBeGreaterThan(0);
        expect(result.join.profile.largestLoan).toBeLessThan(result.governor.reserveBytes);
        // Single-key partitions go straight to chunk mode without a wasted re-partition pass.
        expect(result.join.profile.chunkPasses).toBeGreaterThan(0);
      }
      // Multi-key wide rows colliding in one level-0 partition still recurse and forward pages whole
      // when another partition also has rows (so level 0 genuinely split the build).
      const hotWide: number[] = [];
      let coldKey = 0;
      for (let k = 0; hotWide.length < 4 || coldKey === 0; k++) {
        const part = levelHash(fmix32((k ^ HASH_SEED) >>> 0), 0) >>> 28;
        if (part === 0 && hotWide.length < 4) hotWide.push(k);
        else if (part !== 0 && coldKey === 0) coldKey = k;
      }
      const hot0 = hotWide[0] ?? 0;
      const hot1 = hotWide[1] ?? hot0;
      const multiBuild: Row[] = [
        [coldKey, "other"],
        [hot0, "seed"],
        ...Array.from({ length: 8 }, (_, i) => big(hotWide[i % hotWide.length] ?? hot0, i)),
      ];
      const multiProbe: Row[] = [
        [hot0, "p0"],
        [hot1, "p1"],
      ];
      // Multi-key wide rows colliding in one level-0 partition recurse and forward wide pages whole
      // when building cannot swap (semi join).
      const multiRes = await check(spec("semi", types, types, 1), multiBuild, multiProbe, {
        cap: "tight",
        slack: 0,
      });
      expect(multiRes.join.profile.forwardedPages).toBeGreaterThan(0);
    }, 120_000);

  it("takes the keys of a batch in parts when they do not fit at once", async () => {
    // An array key is encoded beside its page. At the join's minimum the keys of a page of these
    // are more than the room left: 420 short rows, or 5 of 6,000 numbers.
    const types: PhysicalType[] = [{ kind: "array", element: INT }, INT];
    for (const [numbers, rows] of [
      [30, 20_000],
      [6000, 300],
    ] as const) {
      const tail = ",7".repeat(numbers);
      const row = (i: number): Row => [`[${String(i)}${tail}]`, i];
      const build = Array.from({ length: rows }, (_, i) => row(i));
      const probe = Array.from({ length: 150 }, (_, i) => row(i * 2 + rows - 200));
      for (const kind of ["inner", "full"] as const)
        await check(spec(kind, types, types, 1), build, probe, { cap: "tight", slack: 0 });
    }
  });

  it("does not load a wide row that no probe row can match", async () => {
    // Every key falls into one partition of the first level and parts from the others in the next,
    // so no wide build row meets a probe row. Loading one beside its page needs more than there is.
    const part = (k: number, level: number) =>
      levelHash(fmix32((k ^ HASH_SEED) >>> 0), level) >>> 28;
    const keys: number[] = [];
    for (let k = 0; keys.length < 5; k++)
      if (part(k, 0) === 0 && !keys.some((other) => part(other, 1) === part(k, 1))) keys.push(k);
    const [wide = 0, ...others] = keys;
    const texts = Array.from({ length: 8 }, () => TEXT);
    const types = [INT, ...texts];
    const row = (k: number, bytes: number): Row => [
      k,
      ...texts.map((_, c) => String(c).repeat(bytes)),
    ];
    for (const kib of [120, 130])
      for (const kind of ["inner", "left", "semi", "anti"] as const)
        await check(
          spec(kind, types, types, 1),
          [row(wide, kib * 1024)],
          others.map((k) => row(k, 8)),
          { cap: "tight", slack: 0 },
        );
  });

  // `HashJoinSpec.oldestFirst`: each probe row meets its build rows in the order they came in.
  // UPDATE … FROM keeps the first, so a spill that changed the order would change what it writes.
  for (const seed of SEEDS)
    it(`seed ${String(seed)}: oldest first holds through a spill`, async () => {
      const random = mulberry32(seed + 31);
      const types = [INT, TEXT, INT];
      const shapes = [
        { rows: 12_000, domain: 3000, width: () => 40 },
        // Several chunks of rows are in memory when the spill starts.
        { rows: 60_000, domain: 9000, width: () => 40, slack: 2048 * 1024 },
        // One heavy key: chunks.
        { rows: 12_000, domain: 1, width: () => 100 },
        // Wide values among narrow ones: a page of one wide row goes down a level whole.
        { rows: 60, domain: 3, width: () => (random() < 0.4 ? 450 * 1024 : 40) },
      ];
      let forwarded = 0;
      for (const { rows, domain, width, slack = 64 * 1024 } of shapes) {
        const build = Array.from({ length: rows }, (_, i): Row => {
          return [Math.floor(random() * domain), "w".repeat(width()), i];
        });
        const probe = Array.from({ length: 5 }, (_, i): Row => [i, "p", i]);
        const result = await check(
          spec("inner", types, types, 1, { oldestFirst: true }),
          build,
          probe,
          { cap: "tight", slack },
        );
        expect(result.join.profile.spilledBytes).toBeGreaterThan(0);
        forwarded += result.join.profile.forwardedPages;
        const last = new Map<unknown, number>();
        for (const row of result.rows) {
          const id = row[5] as number;
          expect(id).toBeGreaterThan(last.get(row[2]) ?? -1);
          last.set(row[2], id);
        }
      }
      expect(forwarded).toBeGreaterThan(0);
    }, 120_000);

  it("recursion splits a partition that is still too large", async () => {
    // 90 % of the build lands in level-0 partition 0 (chosen by hash), so that partition cannot
    // fit and must split again one level down with independent hash bits.
    const types = [INT, TEXT];
    const hot: number[] = [];
    const cold: number[] = [];
    for (let k = 0; hot.length < 18_000 || cold.length < 2000; k++) {
      const partition = levelHash(fmix32((k ^ HASH_SEED) >>> 0), 0) >>> 28;
      if (partition === 0 && hot.length < 18_000) hot.push(k);
      else if (partition !== 0 && cold.length < 2000) cold.push(k);
    }
    const keys = [...hot, ...cold];
    const build: Row[] = keys.map((k, i): Row => [k, `v${String(i)}-${"z".repeat(80)}`]);
    const probe: Row[] = keys.map((k, i): Row => [k, `p${String(i)}-${"p".repeat(80)}`]);
    const result = await check(spec("inner", types, types, 1), build, probe, {
      cap: "tight",
      slack: 64 * 1024,
      direct: false,
    });
    expect(result.join.profile.spillPasses).toBeGreaterThan(16);
    expect(result.join.profile.maxLevel).toBeGreaterThanOrEqual(2);
    expect(result.join.profile.chunkPasses).toBe(0);
    // When probe is much smaller than build, swapping builds on probe in one level without recursing.
    const smallProbe: Row[] = keys
      .filter((_, i) => i % 2 === 0)
      .map((k, i): Row => [k, `p${String(i)}`]);
    const swapped = await check(spec("inner", types, types, 1), build, smallProbe, {
      cap: "tight",
      slack: 64 * 1024,
      direct: false,
    });
    expect(swapped.join.profile.swappedPartitions).toBeGreaterThan(0);
    expect(swapped.join.profile.chunkPasses).toBe(0);
  });
});

describe("hash join: R23.1 two joins interleaved on one worker", () => {
  it("spilled joins with different key types keep their own scratch", async () => {
    // Both spill, block on their sinks and resume interleaved: shared module scratch (key
    // extraction, the mark join's compatibility test) would mix their rows.
    const random = mulberry32(0x23_1);
    const ints = (count: number, domain: number): Row[] =>
      Array.from({ length: count }, (_, i): Row => [
        random() < 0.05 ? null : Math.floor(random() * domain),
        random() < 0.05 ? null : Math.floor(random() * 4),
        `i${String(i)}-${"x".repeat(i % 30)}`,
      ]);
    const texts = (count: number, domain: number): Row[] =>
      Array.from({ length: count }, (_, i): Row => [
        random() < 0.05 ? null : `k${String(Math.floor(random() * domain))}`,
        random() < 0.05 ? null : `c${String(Math.floor(random() * 4))}`,
        i,
      ]);
    const options = { cap: "tight", slack: 128 * 1024, blockEvery: 1 } as const;
    const a = spec("mark", [INT, INT, TEXT], [INT, INT, TEXT], 2, { correlated: 1 });
    const b = spec("mark", [TEXT, TEXT, INT], [TEXT, TEXT, INT], 2, { correlated: 1 });
    const c = spec("full", [INT, INT, TEXT], [INT, INT, TEXT], 2);
    const results = await Promise.all([
      check(a, ints(6000, 3000), ints(5000, 3000), options),
      check(b, texts(6000, 3000), texts(5000, 3000), options),
      check(c, ints(6000, 3000), ints(5000, 3000), options),
    ]);
    for (const result of results) expect(result.join.profile.spilledBytes).toBeGreaterThan(0);
  }, 120_000);
});

describe("hash join: lifecycle", () => {
  const types = [INT, TEXT];
  const rows = (n: number): Row[] =>
    Array.from({ length: n }, (_, i): Row => [i % 5000, `r${String(i)}-${"w".repeat(40)}`]);

  async function setup(s: HashJoinSpec, cap: number | "tight", spill = new MemorySpillService()) {
    const minimum = hashJoinMinimumBytes(s);
    const bytes =
      cap === "tight"
        ? Math.max(minimum + (1 << 20) + 65_536, Math.ceil(((minimum + 65_536) * 8) / 7))
        : cap;
    const governor = new Governor(bytes);
    const grant = await governor.admit({ label: "j", minimumBytes: minimum, spillable: true });
    return { governor, spill, join: new HashJoin(s, { grant, spill, queryId: 7 }) };
  }

  it("runs synchronously end to end when nothing spills", async () => {
    const { governor, join } = await setup(spec("inner", types, types, 1), 64 << 20);
    // No task yields (the task clock is frozen, and a task begins first: R23.5): the join itself
    // never awaits.
    const options = { yieldIntervalMs: Infinity };
    const real = taskClock.now;
    taskClock.now = () => 0;
    const sink = new CollectSink();
    try {
      beginTask();
      expect(
        drive(new ArraySource(batchesOf(types, rows(3000))), join.build, undefined, options),
      ).toBeUndefined();
      expect(
        drive(new ArraySource(batchesOf(types, rows(3000))), join.probe(sink), undefined, options),
      ).toBeUndefined();
    } finally {
      taskClock.now = real;
      beginTask();
    }
    expect(sink.finished).toBe(true);
    expect(governor.usedBytes).toBe(0);
  });

  it("refuses a probe before the build finished", async () => {
    const { join } = await setup(spec("inner", types, types, 1), 64 << 20);
    const probe = join.probe(new CollectSink());
    const [batch] = batchesOf(types, rows(10));
    expect(() => probe.push(defined(batch))).toThrow(TypeError);
    join.abort(new Error("stop"));
  });

  it("an abort during a spilled probe releases memory and spill space", async () => {
    const { governor, spill, join } = await setup(spec("left", types, types, 1), "tight");
    await drive(new ArraySource(batchesOf(types, rows(20_000))), join.build);
    expect(join.profile.spilledBytes).toBeGreaterThan(0);
    const controller = new AbortController();
    const sink = new CollectSink(1);
    let pushes = 0;
    const counting: Operator = {
      push: (batch: Batch) => {
        if (++pushes === 3) controller.abort(new Error("cancelled"));
        return sink.push(batch);
      },
      ready: () => sink.ready(),
      finish: () => {
        sink.finish();
      },
      abort: (reason: unknown) => {
        sink.abort(reason);
      },
    };
    await expect(
      drive(
        new ArraySource(batchesOf(types, rows(20_000))),
        join.probe(counting),
        controller.signal,
      ),
    ).rejects.toThrow("cancelled");
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(governor.usedBytes).toBe(0);
    expect(spill.bytesInUse).toBe(0);
  });

  it("a cancel while a spill file is being created leaks no spill space (review B7-p2a #3)", async () => {
    const service = new MemorySpillService();
    let resume: (() => void) | null = null;
    let entered: (() => void) | null = null;
    const gate = new Promise<void>((resolve) => (resume = resolve));
    const started = new Promise<void>((resolve) => (entered = resolve));
    const slow: SpillService = {
      get bytesInUse() {
        return service.bytesInUse;
      },
      sweep: () => service.sweep(),
      create: async (queryId) => {
        entered?.();
        await gate;
        return service.create(queryId);
      },
    };
    const { governor, join } = await setup(
      spec("inner", types, types, 1),
      "tight",
      slow as MemorySpillService,
    );
    const running = Promise.resolve(
      drive(new ArraySource(batchesOf(types, rows(12_000))), join.build),
    ).then(
      () => "finished",
      (error: unknown) => String(error),
    );
    await started;
    join.abort(new Error("cancel"));
    (resume as (() => void) | null)?.();
    expect(await running).toMatch(/cancel|closed/);
    await join.closed;
    expect(governor.usedBytes).toBe(0);
    expect(service.bytesInUse).toBe(0);
  });

  it("a spill file that fails to close fails the query, and the failure is kept", async () => {
    const service = new MemorySpillService();
    const failing: SpillService = {
      get bytesInUse() {
        return service.bytesInUse;
      },
      sweep: () => service.sweep(),
      create: async (queryId) => {
        const file = await service.create(queryId);
        const close = file.close.bind(file);
        file.close = async () => {
          await close();
          throw new Error("close failed");
        };
        return file;
      },
    };
    const { join } = await setup(
      spec("inner", types, types, 1),
      "tight",
      failing as MemorySpillService,
    );
    const run = async () => {
      await drive(new ArraySource(batchesOf(types, rows(20_000))), join.build);
      await drive(new ArraySource(batchesOf(types, rows(2000))), join.probe(new CollectSink()));
    };
    await expect(run()).rejects.toThrow("close failed");
    await expect(join.closed).rejects.toThrow("close failed");
    expect(String(join.cleanupError)).toMatch("close failed");
  });

  it("a close failure after an abort is kept, not dropped", async () => {
    const service = new MemorySpillService();
    const failing: SpillService = {
      get bytesInUse() {
        return service.bytesInUse;
      },
      sweep: () => service.sweep(),
      create: async (queryId) => {
        const file = await service.create(queryId);
        const close = file.close.bind(file);
        file.close = async () => {
          await close();
          throw new Error("close failed");
        };
        return file;
      },
    };
    const { join } = await setup(
      spec("inner", types, types, 1),
      "tight",
      failing as MemorySpillService,
    );
    await drive(new ArraySource(batchesOf(types, rows(20_000))), join.build);
    expect(join.profile.spilledBytes).toBeGreaterThan(0);
    join.abort(new Error("cancel"));
    await expect(join.closed).rejects.toThrow("close failed");
    await Promise.resolve();
    expect(String(join.cleanupError)).toMatch("close failed");
  });

  it("a corrupt spill page fails the query and releases everything", async () => {
    const service = new MemorySpillService();
    const files: MemorySpillFile[] = [];
    const corrupting: SpillService = {
      get bytesInUse() {
        return service.bytesInUse;
      },
      sweep: () => service.sweep(),
      create: async (queryId, budget) => {
        void budget;
        const file = (await service.create(queryId)) as MemorySpillFile;
        files.push(file);
        const append = file.append.bind(file);
        file.append = async (page) => {
          const ref = await append(page);
          if (files.length === 2) file.corrupt(ref, 40);
          return ref;
        };
        return file;
      },
    };
    const { governor, join } = await setup(
      spec("inner", types, types, 1),
      "tight",
      corrupting as MemorySpillService,
    );
    const run = async () => {
      await drive(new ArraySource(batchesOf(types, rows(20_000))), join.build);
      await drive(new ArraySource(batchesOf(types, rows(20_000))), join.probe(new CollectSink()));
    };
    await expect(run()).rejects.toBeInstanceOf(SpillCorruptionError);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(governor.usedBytes).toBe(0);
    expect(service.bytesInUse).toBe(0);
  });
});

describe("hash join: the spill pool's progress loans", () => {
  async function pool(minimum: number) {
    // cap − reserve = the minimum: the grant cannot grow, so past the pool's size is a loan.
    const governor = new Governor(minimum + (1 << 20));
    const grant = await governor.admit({ label: "pool", minimumBytes: minimum, spillable: true });
    const charge = new Charge(grant);
    return { governor, grant, pool: new Pool(charge, minimum) };
  }

  it("lends exactly a step's shortfall, holds it for the step, repays when its usage leaves", async () => {
    const { governor, grant, pool: p } = await pool(256 * 1024);
    expect(p.allocate(200 * 1024)).toBe(true);
    await p.need(100 * 1024, grant);
    expect(p.loans).toBe(1);
    expect(p.largestLoan).toBe(44 * 1024);
    // Before the step allocates, a reset (free + settle) must not give the room back.
    p.free(10 * 1024);
    p.settle();
    expect(grant.loaned).toBe(44 * 1024);
    expect(p.allocate(100 * 1024)).toBe(true);
    // Within the step the room may grow once more from the grant only: a second loan is refused.
    await expect(p.need(200 * 1024, grant)).rejects.toThrow("second progress loan");
    p.free(100 * 1024);
    expect(grant.loaned).toBe(0);
    p.free(190 * 1024);
    p.close();
    grant.close();
    expect(governor.usedBytes).toBe(0);
  });

  it("refuses a step larger than the reserve: the governor's one size error", async () => {
    const { grant, pool: p } = await pool(64 * 1024);
    await expect(p.need(4 << 20, grant)).rejects.toBeInstanceOf(ValueTooLargeError);
    p.close();
    grant.close();
  });

  it("spills in one level without chunking when grant growth is blocked", async () => {
    const types = [TEXT, INT];
    const joinSpec = spec("inner", types, types, 1);
    const minBytes = hashJoinMinimumBytes(joinSpec);
    const governor = new Governor(64 << 20);
    const spill = new MemorySpillService();
    const grant = await governor.admit({
      label: "zero-growth-join",
      minimumBytes: minBytes,
      spillable: true,
    });
    const origGrow = (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean }).grow;
    (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean }).grow = () => false;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
    const origPoolClose = Pool.prototype.close;
    let poolUsedBeforeClose = -1;
    Pool.prototype.close = function (this: Pool) {
      poolUsedBeforeClose = this.used;
      return origPoolClose.call(this);
    };
    const pad = "x".repeat(220);
    const rows: Row[] = Array.from({ length: 4_000 }, (_, i) => [`k-${String(i)}-${pad}`, i]);
    const sink = new CollectSink();
    const join = new HashJoin(joinSpec, { grant, spill, queryId: 1 });
    try {
      await drive(new ArraySource(batchesOf(types, rows, { batchRows: 256 })), join.build);
      await drive(new ArraySource(batchesOf(types, rows, { batchRows: 256 })), join.probe(sink));
      expect(sink.rows).toHaveLength(rows.length);
      expect(join.profile.spilledBytes).toBeGreaterThan(0);
      expect(join.profile.maxLevel).toBe(1);
      expect(join.profile.chunkPasses).toBe(0);
      expect(join.profile.spillPasses).toBeLessThanOrEqual(16);
    } finally {
      (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean }).grow = origGrow;
      await join.closed;
      Pool.prototype.close = origPoolClose;
      grant.close();
      expect(poolUsedBeforeClose).toBe(0);
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    }
  });

  it("keeps SubCharge replay headroom so spilled sub-joins replay with zero loans", async () => {
    // Partition 0 holds ~650 KiB of build rows (fits pool lastingRoom if keep were ignored,
    // leaving no replay headroom; with keep enforced it partitions/chunks cleanly with 0 loans).
    const types = [INT, TEXT];
    const joinSpec = spec("inner", types, types, 1);
    const minBytes = hashJoinMinimumBytes(joinSpec);
    const governor = new Governor(64 << 20);
    const spill = new MemorySpillService();
    const grant = await governor.admit({
      label: "subcharge-keep-join",
      minimumBytes: minBytes,
      spillable: true,
    });
    const origGrow = (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean }).grow;
    (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean }).grow = () => false;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
    const origPoolClose = Pool.prototype.close;
    let poolUsedBeforeClose = -1;
    Pool.prototype.close = function (this: Pool) {
      poolUsedBeforeClose = this.used;
      return origPoolClose.call(this);
    };
    // Partition 0 holds 1500 rows (~600 KiB of text across two chunks + table): exceeds
    // `poolSize - keep` (~966 KiB during chunk growth) so with `keep` enforced it spills cleanly
    // with 0 loans, whereas with `keep = 0` it stays at level 1 and forces `#replay` to borrow
    // progress loans (`loans > 0`).
    const part0Keys: number[] = [];
    const otherKeys: number[] = [];
    for (let k = 1; part0Keys.length < 1500 || otherKeys.length < 300; k++) {
      const p = levelHash(fmix32((k ^ HASH_SEED) >>> 0), 0) >>> 28;
      if (p === 0 && part0Keys.length < 1500) part0Keys.push(k);
      else if (p !== 0 && otherKeys.length < 300) otherKeys.push(k);
    }
    const build: Row[] = [
      ...part0Keys.map((k, i): Row => [k, `b${String(i)}-${"a".repeat(380)}`]),
      ...otherKeys.map((k, i): Row => [k, `o${String(i)}-${"c".repeat(380)}`]),
    ];
    const probe: Row[] = part0Keys.map((k, i): Row => [k, `p${String(i)}-${"b".repeat(420)}`]);
    const sink = new CollectSink();
    const join = new HashJoin(joinSpec, { grant, spill, queryId: 2, direct: false });
    try {
      await drive(new ArraySource(batchesOf(types, build, { batchRows: 256 })), join.build);
      await drive(new ArraySource(batchesOf(types, probe, { batchRows: 256 })), join.probe(sink));
      expect(sink.rows).toHaveLength(part0Keys.length);
      expect(join.profile.spilledBytes).toBeGreaterThan(0);
      expect(join.profile.loans).toBe(0);
    } finally {
      (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean }).grow = origGrow;
      await join.closed;
      Pool.prototype.close = origPoolClose;
      grant.close();
      expect(poolUsedBeforeClose).toBe(0);
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    }
  });

  it("keeps replay headroom beside a swapped build, so its replay takes no loans", async () => {
    // Eight text columns: a joined row grows many output buffers. The swapped side would fill the
    // pool, and each step of the replay would borrow from the lane that all queries share.
    const texts = Array.from({ length: 8 }, () => TEXT);
    const types = [INT, ...texts];
    const row = (k: number, side: string, bytes: number): Row => [
      k,
      ...texts.map((_, c) => `${side}${String(c)}-${side.repeat(bytes)}`),
    ];
    const part0: number[] = [];
    const others: number[] = [];
    for (let k = 1; part0.length < 800 || others.length < 300; k++)
      (levelHash(fmix32((k ^ HASH_SEED) >>> 0), 0) >>> 28 === 0 ? part0 : others).push(k);
    const prototype = Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean };
    const { grow } = prototype;
    prototype.grow = () => false;
    try {
      for (const rows of [650, 700, 750, 800]) {
        const keys = part0.slice(0, rows);
        const { join } = await check(
          spec("inner", types, types, 1),
          [
            ...keys.map((k) => row(k, "b", 125)),
            ...others.slice(0, 300).map((k) => row(k, "o", 1)),
          ],
          keys.map((k) => row(k, "p", 47)),
          { cap: "tight", slack: 0, batchRows: 256, direct: false },
        );
        expect(join.profile.swappedPartitions, "swapped").toBeGreaterThan(0);
        expect(join.profile.loans, `${String(rows)} rows`).toBe(0);
      }
    } finally {
      prototype.grow = grow;
    }
  });

  it("does not swap a spilled partition that has an oversized page", async () => {
    const types = [INT, TEXT];
    const joinSpec = spec("inner", types, types, 1);
    const part0Keys: number[] = [];
    const otherKeys: number[] = [];
    for (let k = 1; part0Keys.length < 1800 || otherKeys.length < 300; k++) {
      const p = levelHash(fmix32((k ^ HASH_SEED) >>> 0), 0) >>> 28;
      if (p === 0 && part0Keys.length < 1800) part0Keys.push(k);
      else if (p !== 0 && otherKeys.length < 300) otherKeys.push(k);
    }
    // One 120 KiB build row forces an oversized spill page (> maxNormalPage) in partition 0
    // even though probe.bytes << build.bytes * 0.75.
    const build: Row[] = [
      [part0Keys[0] ?? 1, "w".repeat(120 * 1024)],
      ...part0Keys.slice(1).map((k, i): Row => [k, `b${String(i)}-${"x".repeat(320)}`]),
      ...otherKeys.map((k, i): Row => [k, `o${String(i)}-${"y".repeat(320)}`]),
    ];
    const probe: Row[] = part0Keys.slice(0, 20).map((k, i): Row => [k, `p${String(i)}`]);
    const res = await runJoin(joinSpec, build, probe, { cap: "tight", slack: 0, direct: false });
    expect(canonical(res.rows)).toEqual(
      canonical(
        oracleJoin(
          {
            kind: joinSpec.kind,
            probeKeys: joinSpec.probeKeys,
            buildKeys: joinSpec.buildKeys,
            nullSafe: joinSpec.nullSafe,
            probeWidth: 2,
            buildWidth: 2,
          },
          build,
          probe,
        ),
      ),
    );
    expect(res.join.profile.spilledBytes).toBeGreaterThan(0);
    expect(res.join.profile.swappedPartitions ?? 0).toBe(0);
    expect(res.governor.usedBytes).toBe(0);
    expect(res.spill.bytesInUse).toBe(0);
  });

  it("releases spilled nullBuild before joining remaining partitions", async () => {
    const types = [INT, TEXT];
    const joinSpec = spec("right", types, types, 1);
    const minBytes = hashJoinMinimumBytes(joinSpec);
    const cap = Math.max(minBytes + (1 << 20), Math.ceil((minBytes * 8) / 7) + 1);
    const governor = new Governor(cap);
    const spill = new MemorySpillService();
    const grant = await governor.admit({
      label: "nullbuild-release",
      minimumBytes: minBytes,
      spillable: true,
    });
    const part0Keys: number[] = [];
    for (let k = 1; part0Keys.length < 2200; k++) {
      if (levelHash(fmix32((k ^ HASH_SEED) >>> 0), 0) >>> 28 === 0) part0Keys.push(k);
    }
    const build: Row[] = [
      ...Array.from({ length: 1200 }, (_, i): Row => [null, `nb${String(i)}-${"n".repeat(350)}`]),
      ...part0Keys.map((k, i): Row => [k, `b${String(i)}-${"a".repeat(350)}`]),
    ];
    const probe: Row[] = part0Keys.slice(0, 100).map((k, i): Row => [k, `p${String(i)}`]);
    const join = new HashJoin(joinSpec, { grant, spill, queryId: 3, direct: false });
    await drive(new ArraySource(batchesOf(types, build, { batchRows: 256 })), join.build);
    const spillAfterBuild = spill.bytesInUse;
    expect(spillAfterBuild).toBeGreaterThan(300 * 1024);
    const sink = new CollectSink();
    const origPush = sink.push.bind(sink);
    let sawNullEmit = false;
    let spillWhenNonNullStarts = -1;
    sink.push = (batch) => {
      const keyCol = batch.columns[2];
      const probeKeyCol = batch.columns[0];
      const hasNullBuild =
        keyCol?.form === "flat" &&
        keyCol.validity !== null &&
        ((keyCol.validity[0] ?? 0) & 1) === 0;
      const hasMatchedProbe = probeKeyCol?.form === "flat" && batch.length > 0;
      if (hasNullBuild) sawNullEmit = true;
      if (sawNullEmit && hasMatchedProbe && spillWhenNonNullStarts < 0) {
        spillWhenNonNullStarts = spill.bytesInUse;
      }
      return origPush(batch);
    };
    try {
      await drive(new ArraySource(batchesOf(types, probe, { batchRows: 256 })), join.probe(sink));
      expect(sawNullEmit).toBe(true);
      expect(spillWhenNonNullStarts).toBeGreaterThanOrEqual(0);
      // nullBuild (~420 KiB) must already be released before the non-null partition finishes emitting.
      expect(spillWhenNonNullStarts).toBeLessThan(spillAfterBuild - 200 * 1024);
      expect(sink.rows).toHaveLength(build.length);
    } finally {
      await join.closed;
      grant.close();
      expect(governor.usedBytes).toBe(0);
      expect(spill.bytesInUse).toBe(0);
    }
  });
});

describe("generated wide multi-column joins under refused growth (F3, C1, C2)", () => {
  const wideReach = createReach("join wide pressure", JOIN_WIDE_PRESSURE_REACH);
  const WIDE_SEEDS = seedsFor(
    "next-join-wide-pressure",
    [
      0x1011, 0x2022, 0x3033, 0x4044, 0x5055, 0x6066, 0x7077, 0x8088, 0x9099, 0xa0aa, 0xb0bb,
      0xc0cc,
    ],
  );
  const OUTER_KINDS: readonly HashJoinKind[] = ["inner", "left", "right", "full"];

  afterAll(() => {
    wideReach.assertReached();
  });

  for (let idx = 0; idx < WIDE_SEEDS.length; idx++) {
    const seed = WIDE_SEEDS[idx] ?? 1;
    it(`matches oracle across 2-16 columns a side, 128-bit NUMERIC and refused growth with bounded steps (seed ${String(seed)})`, async () => {
      wideReach.beginHistory();
      const rng = mulberry32(seed);
      const pick = <T>(items: readonly T[]): T => defined(items[Math.floor(rng() * items.length)]);
      // Rotate join kinds across the campaign so every kind is exercised with wide schemas.
      const kind = defined(OUTER_KINDS[idx % OUTER_KINDS.length]);
      // Cycle shapes: swapped (small probe, large build), chunked fallback (hot key + wide),
      // and standard pair-batch (2-16 columns a side with 128-bit NUMERIC).
      const shape = idx % 3;
      const useNum128 = shape !== 0 || idx % 2 === 1;
      const payloadType: PhysicalType = useNum128 ? ANYNUM : pick([BIG, DBL, INT]);
      const extraBuild =
        shape === 0 ? pick([8, 14]) : shape === 1 ? pick([4, 12]) : pick([0, 2, 10, 14]);
      const extraProbe =
        shape === 0 ? pick([8, 14]) : shape === 1 ? pick([4, 12]) : pick([0, 2, 10, 14]);
      const buildTypes: PhysicalType[] = [
        INT,
        TEXT,
        ...Array.from({ length: extraBuild }, () => payloadType),
      ];
      const probeTypes: PhysicalType[] = [
        INT,
        TEXT,
        ...Array.from({ length: extraProbe }, () => payloadType),
      ];
      const textWidth = shape === 1 ? 1800 : shape === 0 ? 1200 : 1400;
      const buildCount = shape === 0 ? 1600 : shape === 1 ? 900 : 1200;
      // A probe side much smaller than the build side would swap with it.
      const probeCount = shape === 0 ? 90 : shape === 1 ? 40 : 1200;
      const keyDomain = shape === 1 ? 1 : shape === 0 ? 72 : 240;

      const makeRow = (i: number, side: number, types: readonly PhysicalType[]): Row => {
        const key =
          shape === 1 ? 7 : i % 19 === 0 ? null : 1 + ((i * (side === 0 ? 17 : 31)) % keyDomain);
        const pad = `${String(side)}-${String(i)}-${"x".repeat(Math.max(16, (i * 197 + 31) % textWidth))}`;
        const extras: Value[] = [];
        for (let c = 2; c < types.length; c++) {
          const t = types[c];
          if (t === ANYNUM) extras.push(10_000_000_000_000_000_000n + BigInt(i * 13 + c));
          else if (t === BIG) extras.push(BigInt(i * 7 + c));
          else if (t === DBL) extras.push((i + c) * 0.25);
          else extras.push((i + c) % 1000);
        }
        return [key, pad, ...extras];
      };
      const build: Row[] = Array.from({ length: buildCount }, (_, i) => makeRow(i, 0, buildTypes));
      const probe: Row[] = Array.from({ length: probeCount }, (_, i) => makeRow(i, 1, probeTypes));
      const joinSpec = spec(kind, probeTypes, buildTypes, 1);
      const minBytes = hashJoinMinimumBytes(joinSpec);
      const governor = new Governor(64 << 20);
      const spill = new MemorySpillService();
      const grant = await governor.admit({
        label: `wide-pressure-${String(seed)}`,
        minimumBytes: minBytes,
        spillable: true,
      });

      const origGrow = (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean })
        .grow;
      // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
      const origNeed = Pool.prototype.need;
      // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally
      const origPoolClose = Pool.prototype.close;
      let poolUsedBeforeClose = -1;
      let needCalls = 0;
      let batchCalls = 0;
      const expected = oracleJoin(
        {
          kind,
          probeKeys: joinSpec.probeKeys,
          buildKeys: joinSpec.buildKeys,
          nullSafe: joinSpec.nullSafe,
          probeWidth: probeTypes.length,
          buildWidth: buildTypes.length,
        },
        build,
        probe,
      );
      const maxNeedSteps = Math.max(4000, expected.length * 4 + 2000);
      const maxBatches = Math.max(1000, expected.length + 500);

      (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean }).grow = () => false;
      Pool.prototype.need = function (this: Pool, ...args: Parameters<Pool["need"]>) {
        needCalls++;
        if (needCalls > maxNeedSteps) {
          throw new Error(
            `Join exceeded bounded pool.need step limit (${String(maxNeedSteps)}) on seed ${String(seed)}`,
          );
        }
        return origNeed.apply(this, args);
      };
      Pool.prototype.close = function (this: Pool) {
        poolUsedBeforeClose = this.used;
        return origPoolClose.call(this);
      };

      const sink = new CollectSink();
      const origPush = sink.push.bind(sink);
      sink.push = (batch) => {
        batchCalls++;
        if (batchCalls > maxBatches) {
          throw new Error(
            `Join exceeded bounded batch limit (${String(maxBatches)}) on seed ${String(seed)}`,
          );
        }
        return origPush(batch);
      };

      const join = new HashJoin(joinSpec, { grant, spill, queryId: 100 + idx, direct: false });
      try {
        await drive(new ArraySource(batchesOf(buildTypes, build, { batchRows: 128 })), join.build);
        await drive(
          new ArraySource(batchesOf(probeTypes, probe, { batchRows: 128 })),
          join.probe(sink),
        );
        expect(canonical(sink.rows)).toEqual(canonical(expected));
        expect(join.profile.spilledBytes).toBeGreaterThan(0);

        if ((join.profile.swappedPartitions ?? 0) > 0) wideReach.reach("swapped partition");
        if (join.profile.chunkPasses > 0) wideReach.reach("chunked fallback");
        // Every build key repeats, so a matched row of a join that neither swapped its sides nor
        // ran in chunks was gathered with the others of its key.
        const matched = sink.rows.some((row) => row[0] !== null && row[probeTypes.length] !== null);
        if (matched && join.profile.chunkPasses + (join.profile.swappedPartitions ?? 0) === 0)
          wideReach.reach("pair-batch path");
        if (useNum128) wideReach.reach("decimal 128-bit upgraded");
        if (buildTypes.length + probeTypes.length >= 16) wideReach.reach("16+ columns spilled");
        if (kind === "inner") wideReach.reach("INNER JOIN");
        if (kind === "left") wideReach.reach("LEFT JOIN");
        if (kind === "right") wideReach.reach("RIGHT JOIN");
        if (kind === "full") wideReach.reach("FULL JOIN");
      } finally {
        (Governor.prototype as unknown as { grow: (...a: unknown[]) => boolean }).grow = origGrow;
        Pool.prototype.need = origNeed;
        await join.closed;
        Pool.prototype.close = origPoolClose;
        grant.close();
        expect(poolUsedBeforeClose).toBe(0);
        expect(governor.usedBytes).toBe(0);
        expect(governor.loanedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }
    }, 60_000);
  }
});
