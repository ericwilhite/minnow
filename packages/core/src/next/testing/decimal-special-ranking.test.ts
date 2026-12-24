/**
 * PostgreSQL NUMERIC total order for special values (`-Infinity < finite < +Infinity < NaN`, with
 * `NaN = NaN` and `-0 = 0 = 0.00`) across `compareDecimals`, `exec/sort-keys.ts` (`compareRows`,
 * `keysEqual`, `markChanges`), `WindowOperator` (resident, streamed, sortPath="sort", grouped,
 * checkpointable/spilled), `SortOperator` compare mode, and SQL surface clauses vs PGlite.
 *
 * Law: PostgreSQL `REL_18_STABLE` `src/backend/utils/adt/numeric.c` (`cmp_numerics`):
 * `-Infinity < finite < +Infinity < NaN`, `NaN = NaN` for sorting, grouping, DISTINCT, and window
 * peer ties.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, DECIMAL_COMPARE_SCALE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ArraySource, BIG, CollectSink, INT, type Row } from "../exec/join-fixtures.js";
import { drive } from "../exec/pipeline.js";
import { compareDecimals } from "../exec/semantic.js";
import { SemanticStep } from "../exec/semantic-step.js";
import { compareRows, keysEqual, markChanges, type SortColumn } from "../exec/sort-keys.js";
import { SortOperator, sortMinimumBytes } from "../exec/sort.js";
import { Charge, Pool } from "../exec/spill-pool.js";
import type { WindowCheckpoint } from "../exec/window-checkpoint.js";
import type { Frame } from "../exec/window-frames.js";
import {
  WindowOperator,
  windowMinimumBytes,
  windowRetainingMinimumBytes,
  type WindowSpec,
} from "../exec/window.js";
import { KeyWriter, type DecimalKey } from "../keys/key-encoding.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import { setInt128 } from "../vector/int128.js";
import { DecimalSpecial, type Batch, type FlatVector, type VectorData } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const ANY_DEC: PhysicalType = { kind: "decimal", precision: null, scale: null };
const JSONB_TYPE: PhysicalType = { kind: "json", binary: true };
const SEEDS = seedsFor("decimal-special-ranking", [47301, 47302]);

const PROPERTY_REACH_STATES = [
  "NaN and +Infinity present",
  "-Infinity and 0 present",
  "multiple NaN peers",
  "NULL present",
  "wide > 2^53 decimal",
  "mixed scale tie",
  "DESC",
  "ASC",
  "NULLS FIRST",
  "NULLS LAST",
  "partitioned",
  "unpartitioned",
  "ORDER BY",
  "GROUP BY",
] as const;

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);

afterAll(async () => {
  await pg.close();
});

type DecimalCell =
  | null
  | { readonly special: "NaN" | "Infinity" | "-Infinity"; readonly dummyCoeff?: bigint }
  | { readonly coefficient: bigint; readonly scale: number };

type DecimalRepr = "safe" | "int64" | "int128" | "wide";

/** Builds a flat NUMERIC vector in the requested coefficient tier, including `specials`. */
function decimalVector(cells: readonly DecimalCell[], repr: DecimalRepr): FlatVector {
  const n = cells.length;
  const validity = new Uint32Array((n + 31) >>> 5).fill(0xffff_ffff);
  let hasNull = false;
  let hasSpecial = false;
  const specials = new Uint8Array(n);
  const scales = new Uint16Array(n);
  for (let i = 0; i < n; i++) {
    const cell = cells[i];
    if (cell === null || cell === undefined) {
      hasNull = true;
      validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
    } else if ("special" in cell) {
      hasSpecial = true;
      specials[i] =
        cell.special === "NaN"
          ? DecimalSpecial.nan
          : cell.special === "Infinity"
            ? DecimalSpecial.positiveInfinity
            : DecimalSpecial.negativeInfinity;
    } else {
      scales[i] = cell.scale;
    }
  }
  const coeffOf = (cell: DecimalCell | undefined): bigint => {
    if (cell === null || cell === undefined) return 0n;
    if ("special" in cell) return cell.dummyCoeff ?? 0n;
    return cell.coefficient;
  };
  let coefficients: Extract<VectorData, { layout: "decimal" }>["coefficients"];
  if (repr === "safe") {
    coefficients = { repr: "safe", values: Float64Array.from(cells, (c) => Number(coeffOf(c))) };
  } else if (repr === "int64") {
    coefficients = { repr: "int64", values: BigInt64Array.from(cells, (c) => coeffOf(c)) };
  } else if (repr === "int128") {
    const limbs = new Uint32Array(n * 4);
    for (let i = 0; i < n; i++) setInt128(limbs, i, coeffOf(cells[i]));
    coefficients = { repr: "int128", limbs };
  } else {
    coefficients = { repr: "wide", values: cells.map((c) => coeffOf(c)) };
  }
  return {
    form: "flat",
    type: ANY_DEC,
    length: n,
    validity: hasNull ? validity : null,
    data: {
      layout: "decimal",
      scale: null,
      scales,
      coefficients,
      specials: hasSpecial ? specials : null,
    },
  };
}

function intVector(values: readonly number[]): FlatVector {
  return {
    form: "flat",
    type: INT,
    length: values.length,
    validity: null,
    data: { layout: "i32", values: Int32Array.from(values) },
  };
}

function jsonVector(values: readonly string[]): FlatVector {
  const encoder = new TextEncoder();
  const parts = values.map((v) => encoder.encode(v));
  const offsets = new Int32Array(values.length + 1);
  let total = 0;
  for (let i = 0; i < parts.length; i++) {
    total += parts[i]?.length ?? 0;
    offsets[i + 1] = total;
  }
  const bytes = new Uint8Array(total);
  for (let i = 0; i < parts.length; i++) {
    const p = parts[i];
    if (p !== undefined) bytes.set(p, offsets[i] ?? 0);
  }
  return {
    form: "flat",
    type: JSONB_TYPE,
    length: values.length,
    validity: null,
    data: { layout: "varlen", bytes, offsets },
  };
}

function sqlNumericLiteral(value: string | null): string {
  return value === null ? "NULL::numeric" : `'${value}'::numeric`;
}

/** Canonicalizes finite numeric text for display-scale-independent group/distinct comparison. */
function canonicalNumeric(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value !== "string" && typeof value !== "number" && typeof value !== "bigint") {
    throw new TypeError(`Unexpected numeric value kind: ${typeof value}`);
  }
  const s = String(value);
  if (s === "NaN" || s === "Infinity" || s === "-Infinity") return s;
  const neg = s.startsWith("-");
  const body = neg ? s.slice(1) : s;
  const [intPart = "0", fracPart = ""] = body.split(".");
  const cleanInt = intPart.replace(/^0+/u, "") || "0";
  const cleanFrac = fracPart.replace(/0+$/u, "");
  if (cleanInt === "0" && cleanFrac === "") return "0";
  const out = cleanFrac === "" ? cleanInt : `${cleanInt}.${cleanFrac}`;
  return neg ? `-${out}` : out;
}

async function runCoreSelect(
  core: StorageCore,
  sql: string,
): Promise<Array<Record<string, unknown>>> {
  const result = await core.execute(sql);
  if (!("batches" in result)) throw new Error(`Expected SELECT rows for: ${sql}`);
  return oracleRows(result);
}

describe("compareDecimals and sort-keys special-value total order", () => {
  it("enforces PostgreSQL total order (-Infinity < finite < +Infinity < NaN, NaN = NaN)", () => {
    const groups: ReadonlyArray<readonly DecimalKey[]> = [
      [
        { coefficient: 0n, scale: 0, special: "-Infinity" },
        { coefficient: 99n, scale: 5, special: "-Infinity" },
      ],
      [{ coefficient: -123456789012345678901234567890n, scale: 2 }],
      [{ coefficient: -9007199254740993n, scale: 0 }],
      [
        { coefficient: -15n, scale: 1 },
        { coefficient: -1500n, scale: 3 },
      ],
      [
        { coefficient: 0n, scale: 0 },
        { coefficient: 0n, scale: 2 },
        { coefficient: -0n, scale: 5 },
      ],
      [
        { coefficient: 15n, scale: 1 },
        { coefficient: 150n, scale: 2 },
      ],
      [{ coefficient: 9007199254740993n, scale: 0 }],
      [{ coefficient: 123456789012345678901234567890n, scale: 2 }],
      [
        { coefficient: 0n, scale: 0, special: "Infinity" },
        { coefficient: -7n, scale: 3, special: "Infinity" },
      ],
      [
        { coefficient: 0n, scale: 0, special: "NaN" },
        { coefficient: 42n, scale: 1, special: "NaN" },
      ],
    ];
    for (let gi = 0; gi < groups.length; gi++) {
      for (const a of groups[gi] ?? []) {
        for (let gj = 0; gj < groups.length; gj++) {
          const expected = gi === gj ? 0 : gi < gj ? -1 : 1;
          for (const b of groups[gj] ?? []) {
            expect(compareDecimals(a, b), `group ${String(gi)} vs ${String(gj)}`).toBe(expected);
          }
        }
      }
    }
  });

  it.each(seedsFor("decimal-compare-far-scales", [47311, 47312]))(
    "matches exact scaled BigInt oracle and KeyWriter order across near (diff=64) and far (thousands apart) scales (seed %i)",
    (seed) => {
      const reach = createReach("compareDecimals scale regimes", DECIMAL_COMPARE_SCALE_REACH);
      const rng = mulberry32(seed);
      const int = (bound: number) => Math.floor(rng() * bound);
      const pick = <T>(items: readonly T[]): T => {
        const item = items[int(items.length)];
        if (item === undefined) throw new Error("empty pick");
        return item;
      };

      const oracle = (a: DecimalKey, b: DecimalKey): number => {
        const rank = (d: DecimalKey) =>
          d.special === undefined ? 0 : d.special === "NaN" ? 2 : d.special === "Infinity" ? 1 : -1;
        const ra = rank(a);
        const rb = rank(b);
        if (ra !== 0 || rb !== 0) return Math.sign(ra - rb);
        const maxScale = Math.max(a.scale, b.scale);
        const pa = a.coefficient * 10n ** BigInt(maxScale - a.scale);
        const pb = b.coefficient * 10n ** BigInt(maxScale - b.scale);
        return pa < pb ? -1 : pa > pb ? 1 : 0;
      };

      const encodeKey = (d: DecimalKey): Uint8Array => {
        const w = new KeyWriter();
        if (d.special !== undefined) w.decimalSpecial(d.special);
        else w.decimal(d.coefficient, d.scale);
        return w.bytes.slice(0, w.length);
      };

      const compareBytes = (x: Uint8Array, y: Uint8Array): number => {
        const m = Math.min(x.length, y.length);
        for (let i = 0; i < m; i++) {
          const d = (x[i] ?? 0) - (y[i] ?? 0);
          if (d !== 0) return d < 0 ? -1 : 1;
        }
        return x.length === y.length ? 0 : x.length < y.length ? -1 : 1;
      };

      const assertPair = (a: DecimalKey, b: DecimalKey, checkKey = true) => {
        const expected = oracle(a, b);
        expect(compareDecimals(a, b)).toBe(expected);
        expect(compareDecimals(b, a)).toBe(expected === 0 ? 0 : -expected);
        if (checkKey) {
          expect(compareBytes(encodeKey(a), encodeKey(b))).toBe(expected);
        }
      };

      // Deterministic boundary vectors covering all 4 scale regimes:
      // 1) Exact near-scale boundary diff === 64 (kills POW10[min(absDiff, 63)]).
      reach.beginHistory();
      assertPair({ coefficient: 1n, scale: 0 }, { coefficient: 10n ** 64n, scale: 64 });
      assertPair({ coefficient: 1n, scale: 0 }, { coefficient: 10n ** 64n + 1n, scale: 64 });
      assertPair({ coefficient: -1n, scale: 0 }, { coefficient: -(10n ** 64n) - 1n, scale: 64 });
      reach.reach("near scale boundary (diff 64)");

      // 2) Far-scale (>64, up to thousands apart) negative sign, prefix digits, power-of-10
      //    bit-length exponent boundaries (e.g. 10^k vs 10^k - 1), and trailing zeros.
      for (const gap of [65, 66, 200, 1_000, 4_000]) {
        const p = 10n ** BigInt(gap);
        // Same adjusted exponent, strict prefix digits (kills missing endA !== endB tie-break).
        assertPair({ coefficient: 12n, scale: 1 }, { coefficient: 123n * p, scale: 2 + gap });
        assertPair({ coefficient: -12n, scale: 1 }, { coefficient: -123n * p, scale: 2 + gap });
        // Trailing zeros equal across huge scale difference.
        assertPair({ coefficient: 1200n, scale: 3 }, { coefficient: 12n * p, scale: 1 + gap });
        // Power-of-10 bit-length boundary (1000 has bits=10, floor(9*log10(2))=2 < floor(10*log10(2))=3).
        for (const exp of [3, 6, 9, 10, 19, 38, 64]) {
          const tenK = 10n ** BigInt(exp);
          assertPair({ coefficient: tenK, scale: 0 }, { coefficient: (tenK - 1n) * p, scale: gap });
          assertPair(
            { coefficient: -tenK, scale: 0 },
            { coefficient: -(tenK - 1n) * p, scale: gap },
          );
        }
        // Distinct magnitudes at far negative scales.
        assertPair({ coefficient: -1n, scale: 0 }, { coefficient: -2n, scale: gap });
        assertPair({ coefficient: -5n * p, scale: gap }, { coefficient: -3n, scale: 0 });
      }
      reach.reach("far scale exponent bound");
      reach.reach("far scale negative sign");
      reach.reach("far scale prefix digits");
      reach.reach("far scale trailing zeros equal");

      // 3) Huge zero scale (0e-1073741823) must not multiply or allocate huge powers of 10.
      expect(
        compareDecimals({ coefficient: 0n, scale: 1_073_741_823 }, { coefficient: 0n, scale: 0 }),
      ).toBe(0);
      expect(
        compareDecimals({ coefficient: 0n, scale: 1_073_741_823 }, { coefficient: 5n, scale: 0 }),
      ).toBe(-1);
      expect(
        compareDecimals({ coefficient: 0n, scale: 1_073_741_823 }, { coefficient: -5n, scale: 0 }),
      ).toBe(1);
      expect(
        compareDecimals({ coefficient: 7n, scale: 1_073_741_823 }, { coefficient: 5n, scale: 0 }),
      ).toBe(-1);
      expect(
        compareDecimals({ coefficient: -7n, scale: 1_073_741_823 }, { coefficient: -5n, scale: 0 }),
      ).toBe(1);
      reach.reach("huge scale zero");

      // 4) Randomized fast-check-style sweep over scales 0..4,000, bit/ten/hex boundaries,
      //    equal/near/far gaps, prefix digits, and transitivity.
      const randomDecimal = (): DecimalKey => {
        const mode = int(7);
        let c: bigint;
        if (mode === 0) c = 0n;
        else if (mode === 1) c = 10n ** BigInt(int(80)) + BigInt(int(3) - 1);
        else if (mode === 2) c = 2n ** BigInt(int(260)) + BigInt(int(3) - 1);
        else if (mode === 3) c = 16n ** BigInt(int(65)) + BigInt(int(3) - 1);
        else {
          const digits = pick([1, 2, 5, 16, 19, 39, 65, 120]);
          let s = String(1 + int(9));
          while (s.length < digits) s += String(int(1_000_000_000)).padStart(9, "0");
          c = BigInt(s.slice(0, digits));
        }
        return {
          coefficient: int(2) === 0 ? c : -c,
          scale: pick([0, 1, 2, 16, 63, 64, 65, 100, 500, 1_500, 3_000]),
        };
      };

      const mutateNear = (a: DecimalKey): DecimalKey => {
        const k = pick([0, 1, 2, 63, 64, 65, 66, 120, 600, 1_500]);
        const mode = int(6);
        if (mode === 0)
          return { coefficient: a.coefficient * 10n ** BigInt(k), scale: a.scale + k };
        if (mode === 1)
          return {
            coefficient: a.coefficient * 10n ** BigInt(k) + BigInt(int(5) - 2),
            scale: a.scale + k,
          };
        if (mode === 2) return { coefficient: a.coefficient + BigInt(int(5) - 2), scale: a.scale };
        if (mode === 3) return { coefficient: -a.coefficient, scale: a.scale + k };
        if (mode === 4) {
          const mag = a.coefficient < 0n ? -a.coefficient : a.coefficient;
          const shifted = mag * 10n ** BigInt(k + 1) + BigInt(1 + int(9));
          return { coefficient: a.coefficient < 0n ? -shifted : shifted, scale: a.scale + k + 1 };
        }
        return randomDecimal();
      };

      for (let i = 0; i < 400; i++) {
        reach.beginHistory();
        const a = randomDecimal();
        const b = int(3) === 0 ? randomDecimal() : mutateNear(a);
        if (a.scale === b.scale) reach.reach("equal scale");
        assertPair(a, b, i % 10 === 0);
        // Check transitivity on a third nearby value.
        if (i % 4 === 0) {
          const c = mutateNear(b);
          const ab = compareDecimals(a, b);
          const bc = compareDecimals(b, c);
          const ac = compareDecimals(a, c);
          if (ab <= 0 && bc <= 0) expect(ac).toBeLessThanOrEqual(0);
          if (ab >= 0 && bc >= 0) expect(ac).toBeGreaterThanOrEqual(0);
        }
      }
      reach.assertReached();
    },
  );

  it.each(["safe", "int64", "int128", "wide"] as const)(
    "compareRows, keysEqual, and markChanges honor decimal specials in %s tier",
    (repr) => {
      const cells: DecimalCell[] = [
        null,
        { special: "NaN" },
        { special: "NaN", dummyCoeff: 5n },
        { special: "Infinity" },
        { coefficient: 15n, scale: 1 },
        { coefficient: 150n, scale: 2 },
        { coefficient: 0n, scale: 0 },
        { coefficient: 0n, scale: 2 },
        { special: "-Infinity" },
      ];
      const vec = decimalVector(cells, repr);
      const types: PhysicalType[] = [ANY_DEC];
      const descFirst: SortColumn[] = [
        { column: 0, direction: "desc", nulls: "first", collation: null },
      ];
      const ascLast: SortColumn[] = [
        { column: 0, direction: "asc", nulls: "last", collation: null },
      ];

      // Expected peer group index in `cells` (already sorted DESC NULLS FIRST).
      const groupOf = [0, 1, 1, 2, 3, 3, 4, 4, 5];
      for (let i = 0; i < cells.length; i++) {
        for (let j = 0; j < cells.length; j++) {
          const gi = groupOf[i] ?? -1;
          const gj = groupOf[j] ?? -1;
          expect(keysEqual(types, descFirst, [vec], i, [vec], j)).toBe(gi === gj);
          expect(compareRows(types, descFirst, [vec], i, [vec], j)).toBe(
            gi === gj ? 0 : gi < gj ? -1 : 1,
          );
          // In ASC NULLS LAST, NULL (group 0) moves to the end, and non-nulls reverse.
          const ascRank = (g: number) => (g === 0 ? 6 : 6 - g);
          const ai = ascRank(gi);
          const aj = ascRank(gj);
          expect(compareRows(types, ascLast, [vec], i, [vec], j)).toBe(
            ai === aj ? 0 : ai < aj ? -1 : 1,
          );
        }
      }

      const changed = new Uint8Array(cells.length);
      markChanges(types, descFirst, [vec], cells.length, changed);
      expect([...changed]).toEqual([0, 1, 0, 1, 1, 0, 1, 0, 1]);
    },
  );

  it("handles cross-tier decimal comparisons and huge-exponent zero vs specials", () => {
    const cells: DecimalCell[] = [
      { special: "-Infinity" },
      { coefficient: 0n, scale: 0 },
      { coefficient: 0n, scale: 2 },
      { coefficient: 15n, scale: 1 },
      { special: "Infinity" },
      { special: "NaN" },
    ];
    const safeVec = decimalVector(cells, "safe");
    const i128Vec = decimalVector(cells, "int128");
    const bigVec = decimalVector(cells, "wide");
    const types: PhysicalType[] = [ANY_DEC];
    const asc: SortColumn[] = [{ column: 0, direction: "asc", nulls: "last", collation: null }];
    const groupOf = [0, 1, 1, 2, 3, 4];
    for (const [left, right] of [
      [safeVec, i128Vec],
      [i128Vec, bigVec],
      [safeVec, bigVec],
    ] as const) {
      for (let i = 0; i < cells.length; i++) {
        for (let j = 0; j < cells.length; j++) {
          const gi = groupOf[i] ?? -1;
          const gj = groupOf[j] ?? -1;
          expect(keysEqual(types, asc, [left], i, [right], j)).toBe(gi === gj);
          expect(compareRows(types, asc, [left], i, [right], j)).toBe(
            gi === gj ? 0 : gi < gj ? -1 : 1,
          );
        }
      }
    }
    // Huge-exponent zero still compares strictly between -Infinity and +Infinity/NaN without OOM.
    const hugeZero: DecimalKey = { coefficient: 0n, scale: -1_073_741_823 };
    expect(compareDecimals({ coefficient: 0n, scale: 0, special: "-Infinity" }, hugeZero)).toBe(-1);
    expect(compareDecimals(hugeZero, { coefficient: 0n, scale: 0, special: "Infinity" })).toBe(-1);
    expect(compareDecimals(hugeZero, { coefficient: 0n, scale: 0, special: "NaN" })).toBe(-1);
    expect(compareDecimals(hugeZero, { coefficient: 0n, scale: 0 })).toBe(0);
  });
});

describe("NUMERIC special-value ranking and sorting vs PostgreSQL (PGlite)", () => {
  it("matches PostgreSQL on the exact adversarial review repro (DESC & ASC)", async () => {
    const core = await new StorageCore().open();
    const ddl = "CREATE TABLE t_repro (id integer primary key, d numeric)";
    const insert = `INSERT INTO t_repro VALUES
      (1, 'NaN'::numeric),
      (2, 'Infinity'::numeric),
      (3, '-Infinity'::numeric),
      (4, 0::numeric),
      (5, 1.5::numeric),
      (6, 'NaN'::numeric),
      (7, NULL::numeric)`;
    try {
      await core.execute(ddl);
      await pg.exec(ddl);
      await core.execute(insert);
      await pg.exec(insert);

      for (const sql of [
        "SELECT id, dense_rank() OVER (ORDER BY d DESC) AS r FROM t_repro ORDER BY id",
        "SELECT id, rank() OVER (ORDER BY d) AS r FROM t_repro ORDER BY id",
        "SELECT id, dense_rank() OVER (ORDER BY d) AS r FROM t_repro ORDER BY id",
        "SELECT id, rank() OVER (ORDER BY d DESC) AS r FROM t_repro ORDER BY id",
      ]) {
        const expected = (await pg.query(sql)).rows;
        const actual = await runCoreSelect(core, sql);
        expect(actual, sql).toEqual(expected);
      }
    } finally {
      await pg.exec("DROP TABLE IF EXISTS t_repro");
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
    expect(core.spill.bytesInUse).toBe(0);
  });

  it("matches PostgreSQL across all ranking functions, RANGE/GROUPS frames, orderings, and partitions", async () => {
    const core = await new StorageCore().open();
    const ddl = "CREATE TABLE t_win (id integer primary key, grp integer, d numeric, w integer)";
    const rows: Array<[number, number, string | null, number]> = [
      [1, 1, "NaN", 10],
      [2, 1, "Infinity", 20],
      [3, 1, "-Infinity", 30],
      [4, 1, "0", 40],
      [5, 1, "0.00", 50],
      [6, 1, "-0", 60],
      [7, 1, "1.5", 70],
      [8, 1, "1.50", 80],
      [9, 1, "9007199254740993.00", 90],
      [10, 1, "-9007199254740993", 100],
      [11, 1, "NaN", 110],
      [12, 1, "Infinity", 120],
      [13, 1, "-Infinity", 130],
      [14, 1, null, 140],
      [15, 1, null, 150],
      [16, 2, "NaN", 160],
      [17, 2, "Infinity", 170],
      [18, 2, "-Infinity", 180],
      [19, 2, "0.000", 190],
      [20, 2, "123456789012345678901234567890.123", 200],
      [21, 2, "-123456789012345678901234567890.123", 210],
      [22, 2, null, 220],
    ];
    const insert = `INSERT INTO t_win VALUES ${rows
      .map(
        ([id, grp, d, w]) => `(${String(id)},${String(grp)},${sqlNumericLiteral(d)},${String(w)})`,
      )
      .join(",")}`;
    try {
      await core.execute(ddl);
      await pg.exec(ddl);
      await core.execute(insert);
      await pg.exec(insert);

      for (const part of ["", "PARTITION BY grp "] as const) {
        for (const dir of ["ASC", "DESC"] as const) {
          for (const nulls of ["NULLS FIRST", "NULLS LAST"] as const) {
            const spec = `${part}ORDER BY d ${dir} ${nulls}`;
            const detSpec = `${part}ORDER BY d ${dir} ${nulls}, id ASC`;
            const sql = `SELECT id,
              rank() OVER (${spec}) AS rnk,
              dense_rank() OVER (${spec}) AS drnk,
              percent_rank() OVER (${spec}) AS prnk,
              cume_dist() OVER (${spec}) AS cdist,
              row_number() OVER (${detSpec}) AS rn,
              ntile(4) OVER (${detSpec}) AS tile,
              count(*) OVER (${spec} RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS range_cnt,
              sum(w) OVER (${spec} RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS range_sum,
              count(*) OVER (${spec} GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) AS grp_cnt
            FROM t_win ORDER BY id`;
            const expected = (await pg.query(sql)).rows;
            const actual = await runCoreSelect(core, sql);
            expect(actual, sql).toEqual(expected);
          }
        }
      }

      // Partitioning directly by `d` itself: NaN, Infinity, -Infinity, 0/0.00/-0, NULL must each
      // form their own exact partition!
      const partByDSql = `SELECT id,
        count(*) OVER (PARTITION BY d) AS part_cnt,
        sum(w) OVER (PARTITION BY d) AS part_sum,
        row_number() OVER (PARTITION BY d ORDER BY id) AS part_rn
      FROM t_win ORDER BY id`;
      expect(await runCoreSelect(core, partByDSql)).toEqual((await pg.query(partByDSql)).rows);

      // Untied ROW_NUMBER / NTILE over specials: multiset of (canonical d, rn, tile) must match PG.
      for (const dir of ["ASC", "DESC"] as const) {
        const untiedSql = `SELECT d,
          row_number() OVER (ORDER BY d ${dir}) AS rn,
          ntile(5) OVER (ORDER BY d ${dir}) AS tile
        FROM t_win`;
        const sortMultiset = (list: Array<Record<string, unknown>>) =>
          list
            .map((r) => `${String(canonicalNumeric(r.d))}|${String(r.rn)}|${String(r.tile)}`)
            .sort();
        expect(sortMultiset(await runCoreSelect(core, untiedSql)), untiedSql).toEqual(
          sortMultiset((await pg.query<Record<string, unknown>>(untiedSql)).rows),
        );
      }
    } finally {
      await pg.exec("DROP TABLE IF EXISTS t_win");
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
    expect(core.spill.bytesInUse).toBe(0);
  });

  it("forces WindowOperator general sortPath='sort', grouped, streamed, and checkpointable spill paths", async () => {
    const rawCells: Array<[number, string | null, DecimalCell]> = [
      [1, "NaN", { special: "NaN" }],
      [2, "Infinity", { special: "Infinity" }],
      [3, "-Infinity", { special: "-Infinity" }],
      [4, "0", { coefficient: 0n, scale: 0 }],
      [5, "0.00", { coefficient: 0n, scale: 2 }],
      [6, "1.5", { coefficient: 15n, scale: 1 }],
      [7, "9007199254740993", { coefficient: 9007199254740993n, scale: 0 }],
      [8, "NaN", { special: "NaN" }],
      [9, "-Infinity", { special: "-Infinity" }],
      [10, null, null],
    ];
    const valuesSql = rawCells
      .map(([id, d]) => `(${String(id)}, ${sqlNumericLiteral(d)})`)
      .join(",");

    const rangeFrame: Frame = {
      unit: "range",
      start: { kind: "unbounded-preceding", offset: null },
      end: { kind: "current-row", offset: null },
      exclude: "no-others",
    };

    for (const direction of ["asc", "desc"] as const) {
      for (const nulls of ["first", "last"] as const) {
        const expected = (
          await pg.query<{ id: number; rnk: number; drnk: number; cnt: number }>(
            `SELECT id,
              rank() OVER (ORDER BY d ${direction} NULLS ${nulls}) AS rnk,
              dense_rank() OVER (ORDER BY d ${direction} NULLS ${nulls}) AS drnk,
              count(*) OVER (ORDER BY d ${direction} NULLS ${nulls} RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cnt
            FROM (VALUES ${valuesSql}) t(id, d)
            ORDER BY id`,
          )
        ).rows;

        const batch: Batch = {
          length: rawCells.length,
          selection: null,
          columns: [
            intVector(rawCells.map(([id]) => id)),
            decimalVector(
              rawCells.map(([, , cell]) => cell),
              "int128",
            ),
          ],
        };

        const configs: Array<{
          label: string;
          sortPath: "sort" | "grouped";
          streamRows: number;
          checkpointable: boolean;
        }> = [
          { label: "sort-resident", sortPath: "sort", streamRows: 10000, checkpointable: false },
          { label: "sort-streamed", sortPath: "sort", streamRows: 1, checkpointable: false },
          {
            label: "grouped-resident",
            sortPath: "grouped",
            streamRows: 10000,
            checkpointable: false,
          },
          { label: "grouped-streamed", sortPath: "grouped", streamRows: 1, checkpointable: false },
          { label: "sort-checkpointable", sortPath: "sort", streamRows: 1, checkpointable: true },
        ];

        for (const cfg of configs) {
          const types: PhysicalType[] = [INT, ANY_DEC];
          const spec: WindowSpec = {
            types,
            partitionBy: [],
            orderBy: [{ column: 1, direction, nulls, collation: null }],
            sortPath: cfg.sortPath,
            streamRows: cfg.streamRows,
            checkpointable: cfg.checkpointable,
            functions: [
              { fn: "rank", arg: null, type: BIG, frame: null },
              { fn: "dense_rank", arg: null, type: BIG, frame: null },
              { fn: "count_star", arg: null, type: BIG, frame: rangeFrame },
            ],
          };
          const governor = new Governor(32 << 20);
          const spill = new MemorySpillService();
          const minimumBytes = cfg.checkpointable
            ? windowRetainingMinimumBytes(spec.types, spec.functions.length)
            : windowMinimumBytes(spec.types, spec.functions.length);
          const grant = await governor.admit({
            label: `decimal-window-${cfg.label}`,
            minimumBytes,
            spillable: true,
          });
          const sink = new CollectSink();
          const op = new WindowOperator(
            spec,
            { grant, spill, queryId: 1, signal: new AbortController().signal },
            sink,
          );
          try {
            await drive(new ArraySource([batch]), op);
          } catch (error) {
            op.abort(error);
            throw error;
          } finally {
            await op.closed;
            grant.close();
          }
          expect(governor.usedBytes, cfg.label).toBe(0);
          expect(spill.bytesInUse, cfg.label).toBe(0);
          if (cfg.streamRows === 1) expect(op.profile.streamedPartitions, cfg.label).toBe(1);
          const actual = sink.rows
            .map((r: Row) => ({
              id: Number(r[0]),
              rnk: Number(r[2]),
              drnk: Number(r[3]),
              cnt: Number(r[4]),
            }))
            .sort((a, b) => a.id - b.id);
          expect(actual, `${cfg.label} ${direction} ${nulls}`).toEqual(expected);
        }
      }
    }
  });

  it("preserves NUMERIC special-value peer ties across checkpoint + restore under tight memory", async () => {
    const rawCells: Array<[number, string | null, DecimalCell]> = [
      [1, "NaN", { special: "NaN" }],
      [2, "Infinity", { special: "Infinity" }],
      [3, "-Infinity", { special: "-Infinity" }],
      [4, "0", { coefficient: 0n, scale: 0 }],
      [5, "0.00", { coefficient: 0n, scale: 2 }],
      [6, "1.5", { coefficient: 15n, scale: 1 }],
      [7, "NaN", { special: "NaN" }],
      [8, null, null],
    ];
    const valuesSql = rawCells
      .map(([id, d]) => `(${String(id)}, ${sqlNumericLiteral(d)})`)
      .join(",");
    const expected = (
      await pg.query<{ id: number; rnk: number; drnk: number }>(
        `SELECT id,
          rank() OVER (ORDER BY d DESC NULLS FIRST) AS rnk,
          dense_rank() OVER (ORDER BY d DESC NULLS FIRST) AS drnk
        FROM (VALUES ${valuesSql}) t(id, d)
        ORDER BY id`,
      )
    ).rows;

    const types: PhysicalType[] = [INT, ANY_DEC];
    const spec: WindowSpec = {
      types,
      partitionBy: [],
      orderBy: [{ column: 1, direction: "desc", nulls: "first", collation: null }],
      sortPath: "sort",
      streamRows: 1,
      checkpointable: true,
      functions: [
        { fn: "rank", arg: null, type: BIG, frame: null },
        { fn: "dense_rank", arg: null, type: BIG, frame: null },
      ],
    };
    const governor = new Governor(24 << 20);
    const spill = new MemorySpillService();
    const sink = new CollectSink();
    const busy = await governor.admit({ label: "pressure", minimumBytes: 0, spillable: true });
    let saved: WindowCheckpoint | undefined;
    const makeOp = async (extra = 0) => {
      const grant = await governor.admit({
        label: "window-ckpt",
        minimumBytes: windowRetainingMinimumBytes(types, spec.functions.length) + extra,
        spillable: true,
      });
      return new WindowOperator(
        spec,
        { grant, spill, queryId: 9, signal: new AbortController().signal },
        sink,
      );
    };
    const batchOf = (slice: typeof rawCells): Batch => ({
      length: slice.length,
      selection: null,
      columns: [
        intVector(slice.map(([id]) => id)),
        decimalVector(
          slice.map(([, , cell]) => cell),
          "int128",
        ),
      ],
    });
    let op = await makeOp();
    const headroom = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    expect(busy.allocate(headroom)).toBe(true);
    try {
      if (op.push(batchOf(rawCells.slice(0, 4))) === "blocked") await op.ready();
      saved = await op.checkpoint();
      op.abort(new Error("retire"));
      await op.closed;
      const free = Math.min(busy.allocated, saved.minimumBytes);
      busy.free(free);
      busy.release(free);
      op = await makeOp(saved.minimumBytes);
      await op.restore(saved);
      saved = undefined;
      if (op.push(batchOf(rawCells.slice(4))) === "blocked") await op.ready();
      await op.finish();
      await op.closed;
      expect(op.profile.streamedPartitions).toBe(1);
      const actual = sink.rows
        .map((r: Row) => ({ id: Number(r[0]), rnk: Number(r[2]), drnk: Number(r[3]) }))
        .sort((a, b) => a.id - b.id);
      expect(actual).toEqual(expected);
    } finally {
      op.abort(new Error("cleanup"));
      await op.closed;
      await saved?.close();
      busy.close();
    }
    expect(governor.usedBytes).toBe(0);
    expect(spill.bytesInUse).toBe(0);
  });

  it("forces SortOperator compare mode (JSONB + NUMERIC) including external spill", async () => {
    const rawCells: Array<[number, string, string | null, DecimalCell]> = [
      [1, '{"k":1}', "NaN", { special: "NaN" }],
      [2, '{"k":1}', "Infinity", { special: "Infinity" }],
      [3, '{"k":1}', "-Infinity", { special: "-Infinity" }],
      [4, '{"k":1}', "0", { coefficient: 0n, scale: 0 }],
      [5, '{"k":1}', "1.5", { coefficient: 15n, scale: 1 }],
      [6, '{"k":1}', "-2.25", { coefficient: -225n, scale: 2 }],
      [7, '{"k":1}', null, null],
      [8, '{"k":1}', "NaN", { special: "NaN" }],
    ];
    const valuesSql = rawCells
      .map(([id, j, d]) => `(${String(id)}, '${j}'::jsonb, ${sqlNumericLiteral(d)})`)
      .join(",");

    for (const direction of ["asc", "desc"] as const) {
      for (const nulls of ["first", "last"] as const) {
        const expected = (
          await pg.query<{ id: number }>(
            `SELECT id FROM (VALUES ${valuesSql}) t(id, j, d)
             ORDER BY j ASC, d ${direction} NULLS ${nulls}, id ASC`,
          )
        ).rows.map((r) => r.id);

        const types: PhysicalType[] = [INT, JSONB_TYPE, ANY_DEC];
        const keys: SortColumn[] = [
          { column: 1, direction: "asc", nulls: "last", collation: null },
          { column: 2, direction, nulls, collation: null },
          { column: 0, direction: "asc", nulls: "last", collation: null },
        ];
        const governor = new Governor(16 << 20);
        const spill = new MemorySpillService();
        const signal = new AbortController();
        const grant = await governor.admit({
          label: "compare-mode-sort",
          minimumBytes: sortMinimumBytes(types),
          spillable: true,
        });
        const host = await governor.admit({
          label: "compare-mode-host",
          minimumBytes: 1 << 20,
          spillable: true,
        });
        const pool = new Pool(new Charge(host), 1 << 20);
        const step = new SemanticStep(pool, host, signal.signal);
        const sink = new CollectSink();
        const sort = new SortOperator(
          { types, keys, offset: 0, limit: null, withTies: false },
          { grant, spill, queryId: 2, signal: signal.signal, semanticStep: step },
          sink,
        );
        try {
          // Push each row in its own batch and reclaim to exercise external spill + merge compare.
          for (const [id, j, , cell] of rawCells) {
            const batch: Batch = {
              length: 1,
              selection: null,
              columns: [intVector([id]), jsonVector([j]), decimalVector([cell], "int128")],
            };
            if (sort.push(batch) === "blocked") await sort.ready();
            await sort.reclaim();
          }
          await sort.finish();
          await sort.closed;
          expect(sort.profile.spilledBytes).toBeGreaterThan(0);
          expect(sink.rows.map((r) => Number(r[0]))).toEqual(expected);
        } finally {
          sort.abort(new Error("cleanup"));
          await sort.closed;
          await step.close();
          pool.close();
          host.close();
          grant.close();
        }
        expect(governor.usedBytes).toBe(0);
        expect(spill.bytesInUse).toBe(0);
      }
    }
  });

  it("matches PostgreSQL on ORDER BY, DISTINCT, GROUP BY, UNION/INTERSECT/EXCEPT, and IN/= ANY", async () => {
    const core = await new StorageCore().open();
    const ddl = `CREATE TABLE t_sql (id integer primary key, j jsonb, d numeric, w integer);
      CREATE TABLE t_sql2 (id integer primary key, d numeric)`;
    const ins1 = `INSERT INTO t_sql VALUES
      (1, '{"a":1}'::jsonb, 'NaN'::numeric, 1),
      (2, '{"a":1}'::jsonb, 'Infinity'::numeric, 2),
      (3, '{"a":1}'::jsonb, '-Infinity'::numeric, 3),
      (4, '{"a":1}'::jsonb, 0::numeric, 4),
      (5, '{"a":1}'::jsonb, 0.00::numeric, 5),
      (6, '{"a":1}'::jsonb, -0::numeric, 6),
      (7, '{"a":1}'::jsonb, 1.5::numeric, 7),
      (8, '{"a":1}'::jsonb, 'NaN'::numeric, 8),
      (9, '{"a":1}'::jsonb, 'Infinity'::numeric, 9),
      (10, '{"a":1}'::jsonb, '-Infinity'::numeric, 10),
      (11, '{"a":1}'::jsonb, NULL::numeric, 11)`;
    const ins2 = `INSERT INTO t_sql2 VALUES
      (1, 'NaN'::numeric),
      (2, 'Infinity'::numeric),
      (3, 0.000::numeric),
      (4, 99::numeric),
      (5, NULL::numeric)`;
    try {
      for (const stmt of ddl.split(";")) {
        await core.execute(stmt);
        await pg.exec(stmt);
      }
      await core.execute(ins1);
      await pg.exec(ins1);
      await core.execute(ins2);
      await pg.exec(ins2);

      // ORDER BY d (key mode) and ORDER BY j, d (compare mode via JSONB prefix)
      for (const dir of ["ASC", "DESC"] as const) {
        for (const nulls of ["NULLS FIRST", "NULLS LAST"] as const) {
          for (const sql of [
            `SELECT id, d FROM t_sql ORDER BY d ${dir} ${nulls}, id ASC`,
            `SELECT id, d FROM t_sql ORDER BY j ASC, d ${dir} ${nulls}, id ASC`,
          ]) {
            expect(await runCoreSelect(core, sql), sql).toEqual((await pg.query(sql)).rows);
          }
        }
      }

      // SELECT DISTINCT d (canonicalize display scale of zeros for scale-independent equivalence)
      const distinctSql = "SELECT DISTINCT d FROM t_sql ORDER BY d ASC NULLS LAST";
      expect((await runCoreSelect(core, distinctSql)).map((r) => canonicalNumeric(r.d))).toEqual(
        (await pg.query<{ d: string | null }>(distinctSql)).rows.map((r) => canonicalNumeric(r.d)),
      );

      // GROUP BY d
      const groupSql =
        "SELECT d, count(*) AS cnt, sum(w) AS sw FROM t_sql GROUP BY d ORDER BY d ASC NULLS LAST";
      const mapGroup = (rows: Array<Record<string, unknown>>) =>
        rows.map((r) => ({ d: canonicalNumeric(r.d), cnt: r.cnt, sw: r.sw }));
      expect(mapGroup(await runCoreSelect(core, groupSql))).toEqual(
        mapGroup((await pg.query<Record<string, unknown>>(groupSql)).rows),
      );

      // UNION, INTERSECT, EXCEPT
      for (const setOp of ["UNION", "INTERSECT", "EXCEPT"] as const) {
        const sql = `SELECT d FROM t_sql ${setOp} SELECT d FROM t_sql2 ORDER BY d ASC NULLS LAST`;
        expect(
          (await runCoreSelect(core, sql)).map((r) => canonicalNumeric(r.d)),
          sql,
        ).toEqual(
          (await pg.query<{ d: string | null }>(sql)).rows.map((r) => canonicalNumeric(r.d)),
        );
      }

      // IN and = ANY over NUMERIC special values
      for (const sql of [
        "SELECT id FROM t_sql WHERE d IN ('NaN'::numeric, '-Infinity'::numeric) ORDER BY id",
        "SELECT id FROM t_sql WHERE d IN ('Infinity'::numeric, 0.00::numeric) ORDER BY id",
        "SELECT id FROM t_sql WHERE d IN ('NaN'::numeric, NULL::numeric) ORDER BY id",
        "SELECT id FROM t_sql WHERE d = ANY (ARRAY['NaN'::numeric, '-Infinity'::numeric]) ORDER BY id",
        "SELECT id FROM t_sql WHERE d = ANY (ARRAY['Infinity'::numeric, 0::numeric]) ORDER BY id",
      ]) {
        expect(await runCoreSelect(core, sql), sql).toEqual((await pg.query(sql)).rows);
      }
    } finally {
      await pg.exec("DROP TABLE IF EXISTS t_sql2; DROP TABLE IF EXISTS t_sql");
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
    expect(core.spill.bytesInUse).toBe(0);
  });

  const decimalPool = fc.constantFrom<string | null>(
    "NaN",
    "Infinity",
    "-Infinity",
    "0",
    "0.00",
    "-0",
    "1.5",
    "1.50",
    "-1.5",
    "9007199254740993",
    "9007199254740993.00",
    "-9007199254740993.25",
    "123456789012345678901234.5",
    null,
  );

  const rowArb = fc.record({
    grp: fc.integer({ min: 1, max: 2 }),
    d: decimalPool,
    w: fc.integer({ min: -50, max: 50 }),
  });

  const caseArb = fc.record({
    rows: fc.array(rowArb, { minLength: 5, maxLength: 14 }),
    dir: fc.constantFrom("ASC" as const, "DESC" as const),
    nulls: fc.constantFrom("NULLS FIRST" as const, "NULLS LAST" as const),
    partitioned: fc.boolean(),
  });

  it.each(SEEDS)(
    "fast-check property: random NUMERIC specials match PGlite on RANK/DENSE_RANK/ORDER BY/GROUP BY (seed %i)",
    async (seed) => {
      const reach = createReach(`decimal-special-ranking (${String(seed)})`, PROPERTY_REACH_STATES);
      const core = await new StorageCore().open();
      const ddl = "CREATE TABLE t_fc (id integer primary key, grp integer, d numeric, w integer)";
      try {
        await core.execute(ddl);
        await pg.exec(ddl);

        await fc.assert(
          fc.asyncProperty(caseArb, async ({ rows, dir, nulls, partitioned }) => {
            reach.beginHistory();
            const vals = rows.map((r) => r.d);
            const nanCount = vals.filter((v) => v === "NaN").length;
            if (nanCount > 0 && vals.includes("Infinity")) reach.reach("NaN and +Infinity present");
            if (
              vals.includes("-Infinity") &&
              (vals.includes("0") || vals.includes("0.00") || vals.includes("-0"))
            )
              reach.reach("-Infinity and 0 present");
            if (nanCount >= 2) reach.reach("multiple NaN peers");
            if (vals.includes(null)) reach.reach("NULL present");
            if (
              vals.some(
                (v) =>
                  v === "9007199254740993" ||
                  v === "9007199254740993.00" ||
                  v === "-9007199254740993.25" ||
                  v === "123456789012345678901234.5",
              )
            )
              reach.reach("wide > 2^53 decimal");
            if (
              (vals.includes("0") && vals.includes("0.00")) ||
              (vals.includes("1.5") && vals.includes("1.50")) ||
              (vals.includes("9007199254740993") && vals.includes("9007199254740993.00"))
            )
              reach.reach("mixed scale tie");
            reach.reach(dir);
            reach.reach(nulls);
            reach.reach(partitioned ? "partitioned" : "unpartitioned");

            await core.execute("DELETE FROM t_fc");
            await pg.exec("DELETE FROM t_fc");
            const insert = `INSERT INTO t_fc VALUES ${rows
              .map(
                (r, idx) =>
                  `(${String(idx + 1)},${String(r.grp)},${sqlNumericLiteral(r.d)},${String(r.w)})`,
              )
              .join(",")}`;
            await core.execute(insert);
            await pg.exec(insert);

            const part = partitioned ? "PARTITION BY grp " : "";
            const spec = `${part}ORDER BY d ${dir} ${nulls}`;
            const winSql = `SELECT id,
              rank() OVER (${spec}) AS rnk,
              dense_rank() OVER (${spec}) AS drnk,
              percent_rank() OVER (${spec}) AS prnk,
              cume_dist() OVER (${spec}) AS cdist,
              count(*) OVER (${spec} RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS range_cnt
            FROM t_fc ORDER BY id`;
            expect(await runCoreSelect(core, winSql), winSql).toEqual(
              (await pg.query(winSql)).rows,
            );

            const orderSql = `SELECT id, d FROM t_fc ORDER BY d ${dir} ${nulls}, id ASC`;
            expect(await runCoreSelect(core, orderSql), orderSql).toEqual(
              (await pg.query(orderSql)).rows,
            );
            reach.reach("ORDER BY");

            const groupSql =
              "SELECT d, count(*) AS cnt, sum(w) AS sw FROM t_fc GROUP BY d ORDER BY d ASC NULLS LAST";
            const normalize = (list: Array<Record<string, unknown>>) =>
              list.map((r) => ({ d: canonicalNumeric(r.d), cnt: r.cnt, sw: r.sw }));
            expect(normalize(await runCoreSelect(core, groupSql)), groupSql).toEqual(
              normalize((await pg.query<Record<string, unknown>>(groupSql)).rows),
            );
            reach.reach("GROUP BY");
          }),
          { seed, numRuns: 35 },
        );

        reach.assertReached();
      } finally {
        await pg.exec("DROP TABLE IF EXISTS t_fc");
        await core.close();
      }
      expect(core.harness.governor.usedBytes).toBe(0);
      expect(core.spill.bytesInUse).toBe(0);
    },
    120_000,
  );
});
