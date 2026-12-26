/**
 * Temporal truncation, fused calendar month extraction, and primitive distinct fast paths:
 * 1. `DATE_TRUNC('month')` combining safe-int64 widening (`widenSafeInt64`), adaptive
 *    ordered-vs-scattered probing, and the 1-array `MONTH_START_MICROS` lookup table across
 *    dense, scattered, selected, nullable, `BigInt64Array` (safe + unsafe overflow), 1900–2100,
 *    century boundaries, BC, and far-future timestamps.
 * 2. Safe-int64 `TemporalExtract` AND general-purpose fused `CalendarMonthIndex`
 *    (`EXTRACT(year FROM x) * 12 + EXTRACT(month FROM x)` / `DATE_PART`) across `DATE`,
 *    `TIMESTAMP`, `TIMESTAMPTZ`, both `+` / `*` operand orders, constant `12` representations,
 *    non-zero scale non-fusion, NULLs, `±Infinity`, leap years, century boundaries (1900, 2000,
 *    2100), BC/far-future dates, and exact NUMERIC display-scale parity vs unfused evaluation.
 * 3. `boundedResizeBytes` exact upper-bound parity, nullable `f64`/`i32` `PrimitiveDistinct`
 *    word-level `clz32` loops, bitset promotion/demotion/wide-upgrade, selected all-bitset path,
 *    and strict memory governor `growthBytes` bounds.
 */
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { Governor } from "../memory/governor.js";
import { HashWorkspace } from "../exec/agg/hash-workspace.js";
import { PrimitiveDistinct, boundedResizeBytes } from "../exec/agg/primitive-distinct.js";
import { compileExpr } from "../exec/kernels/compile.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import {
  DATE,
  F64,
  I32,
  I64,
  TS,
  UNCHARGED,
  batchOf,
  bigints,
  call,
  col,
  constant,
  decimal,
  decimals,
  dictionary,
  evaluate,
  lit,
  numbers,
  texts,
  valueAt,
} from "../exec/kernels/test-support.js";
import type { ScalarExpr } from "../ir/ir.js";
import {
  DATE_NEG_INFINITY,
  DATE_POS_INFINITY,
  MICROS_PER_DAY_BIG,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  civilFromDays,
  daysFromCivil,
} from "../temporal.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector, Selection, Vector } from "../vector/vector.js";

const TSTZ: PhysicalType = { kind: "timestamp", zoned: true };
const DEC = decimal(null, null);

/** Deterministic PRNG (mulberry32) for reproducible tests. */
function prng(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function selectionOf(rows: readonly number[]): Selection {
  return { rows: Uint16Array.from(rows), count: rows.length };
}

function floorDivBig(a: bigint, b: bigint): bigint {
  const q = a / b;
  return a % b !== 0n && a < 0n !== b < 0n ? q - 1n : q;
}

/** Independent calendar reference for proleptic Gregorian UTC month truncation (including BC). */
function refTruncMonth(micros: bigint): bigint {
  if (micros === TIMESTAMP_POS_INFINITY || micros === TIMESTAMP_NEG_INFINITY) return micros;
  const days = Number(floorDivBig(micros, MICROS_PER_DAY_BIG));
  const [astroYear, month] = civilFromDays(days);
  return BigInt(daysFromCivil(astroYear, month, 1)) * MICROS_PER_DAY_BIG;
}

/** Independent reference for PostgreSQL `EXTRACT(year FROM d) * 12 + EXTRACT(month FROM d)`. */
function refMonthIndexFromDays(days: number): number | null {
  if (days === DATE_POS_INFINITY || days === DATE_NEG_INFINITY) return null;
  const [astroYear, month] = civilFromDays(days);
  const pgYear = astroYear <= 0 ? astroYear - 1 : astroYear;
  return pgYear * 12 + month;
}

function refMonthIndexFromMicros(micros: bigint): number | null {
  if (micros === TIMESTAMP_POS_INFINITY || micros === TIMESTAMP_NEG_INFINITY) return null;
  const days = Number(floorDivBig(micros, MICROS_PER_DAY_BIG));
  return refMonthIndexFromDays(days);
}

function microsOfCivil(astroYear: number, month: number, day: number, withinDay = 0n): bigint {
  return BigInt(daysFromCivil(astroYear, month, day)) * MICROS_PER_DAY_BIG + withinDay;
}

describe("DATE_TRUNC('month') safe-int64 + MONTH_START_MICROS + adaptive scattered path", () => {
  const truncExpr = (tsType: PhysicalType = TS): ScalarExpr =>
    call("date_trunc", tsType, lit(texts(["month"])), col(0, tsType));

  const N = 2048;
  const selections: ReadonlyArray<Selection | null> = [
    null,
    selectionOf(Array.from({ length: N / 2 }, (_, k) => 2 * k)),
    selectionOf(
      Array.from({ length: N }, (_, k) => k).filter((k) => k % 3 === 1 || (k >= 60 && k < 140)),
    ),
  ];

  const checkAllSelections = (
    label: string,
    vector: Vector,
    expected: ReadonlyArray<bigint | null>,
    tsType: PhysicalType = TS,
  ): void => {
    for (const sel of selections) {
      const rows =
        sel === null
          ? Array.from({ length: expected.length }, (_, i) => i)
          : Array.from(sel.rows.subarray(0, sel.count)).filter((r) => r < expected.length);
      const actual = evaluate(truncExpr(tsType), batchOf([vector], sel));
      expect(actual, `${label} sel=${String(sel?.count ?? "dense")}`).toEqual(
        rows.map((r) => {
          const v = expected[r];
          return v === null || v === undefined ? null : refTruncMonth(v);
        }),
      );
    }
  };

  it("matches exact month truncation across dense, scattered, clustered, century, BC, and far-future timestamps", () => {
    const rand = prng(0x2f20_0001);
    const randomMicros = (fromYear: number, toYear: number): bigint => {
      const lo = microsOfCivil(fromYear, 1, 1);
      const hi = microsOfCivil(toYear + 1, 1, 1);
      return lo + BigInt(Math.floor(rand() * Number(hi - lo)));
    };

    const patterns: ReadonlyArray<{ name: string; micros: bigint[] }> = [
      {
        name: "clustered (cache-hit ordered)",
        micros: Array.from(
          { length: N },
          (_, i) => microsOfCivil(2023, 1, 1) + BigInt(i) * 3_600_000_000n * 5n + BigInt(i % 997),
        ),
      },
      {
        name: "scattered 1904..2099 (triggers scattered MONTH_START_MICROS loop)",
        micros: Array.from({ length: N }, () => randomMicros(1904, 2099)),
      },
      {
        name: "scattered with century/leap boundaries (1900, 1904, 2000, 2099, 2100)",
        micros: Array.from({ length: N }, (_, i) => {
          const years = [1899, 1900, 1903, 1904, 1999, 2000, 2024, 2099, 2100, 2101];
          const y = years[i % years.length] ?? 2000;
          const m = 1 + ((i * 7) % 12);
          const first = microsOfCivil(y, m, 1);
          const mode = i % 4;
          if (mode === 0) return first;
          if (mode === 1) return first - 1n;
          if (mode === 2) return microsOfCivil(y, 2, 28, MICROS_PER_DAY_BIG * 2n - 1n);
          return first + MICROS_PER_DAY_BIG * 15n + 123_456n;
        }),
      },
      {
        name: "scattered with mid-batch out-of-table safe years (1750..2250)",
        micros: Array.from({ length: N }, (_, i) =>
          i > 64 && i % 73 === 0
            ? randomMicros(i % 2 === 0 ? 1750 : 2101, i % 2 === 0 ? 1903 : 2250)
            : randomMicros(1904, 2099),
        ),
      },
    ];

    for (const { name, micros } of patterns) {
      checkAllSelections(`safe ${name}`, numbers(TS, micros.map(Number)), micros);
      checkAllSelections(`int64 ${name}`, bigints(TS, micros), micros);
      const nullable = micros.map((v, i) => (i % 9 === 4 ? null : v));
      checkAllSelections(
        `safe nullable ${name}`,
        numbers(
          TS,
          nullable.map((v) => (v === null ? null : Number(v))),
        ),
        nullable,
      );
      checkAllSelections(`int64 nullable ${name}`, bigints(TS, nullable), nullable);
    }
  });

  it("handles BigInt64Array safe overflow boundaries, BC dates, far-future dates, and ±Infinity", () => {
    const edge = 2n ** 53n;
    const base = Array.from({ length: 128 }, (_, i) =>
      microsOfCivil(2020 + (i % 10), 1 + (i % 12), 15, BigInt(i * 1_000_000)),
    );
    const extremes: ReadonlyArray<readonly [string, bigint]> = [
      ["1 BC March", microsOfCivil(0, 3, 15, 42n)],
      ["44 BC Ides", microsOfCivil(-43, 3, 15, 0n)],
      ["4713 BC Dec", microsOfCivil(-4712, 12, 31, MICROS_PER_DAY_BIG - 1n)],
      ["year 1500", microsOfCivil(1500, 6, 15, 12_345n)],
      ["year 2300", microsOfCivil(2300, 2, 28, MICROS_PER_DAY_BIG - 1n)],
      ["year 9999", microsOfCivil(9999, 12, 31, MICROS_PER_DAY_BIG - 1n)],
      ["+Infinity", TIMESTAMP_POS_INFINITY],
      ["-Infinity", TIMESTAMP_NEG_INFINITY],
      ["2^53", edge],
      ["2^53 - 1", edge - 1n],
      ["-2^53", -edge],
      ["-2^53 + 1", -edge + 1n],
      ["-2^53 - 1", -edge - 1n],
    ];
    for (const [name, extreme] of extremes) {
      for (const pos of [0, 65, 127]) {
        const arr = base.slice();
        arr[pos] = extreme;
        // Dense non-null BigInt64Array
        expect(
          evaluate(truncExpr(TS), batchOf([bigints(TS, arr)])),
          `dense ${name} at ${String(pos)}`,
        ).toEqual(arr.map(refTruncMonth));
        // Nullable BigInt64Array where the extreme sits in a NULL slot vs valid slot
        const withNullAtExtreme: Array<bigint | null> = arr.slice();
        withNullAtExtreme[pos] = null;
        const vecNull = bigints(TS, arr);
        const valBits = new Uint32Array((arr.length + 31) >>> 5).fill(0xffff_ffff);
        valBits[pos >>> 5] = (valBits[pos >>> 5] ?? 0) & ~(1 << (pos & 31));
        vecNull.validity = valBits;
        expect(
          evaluate(truncExpr(TS), batchOf([vecNull])),
          `null-masked ${name} at ${String(pos)}`,
        ).toEqual(withNullAtExtreme.map((v) => (v === null ? null : refTruncMonth(v))));
      }
    }
  });
});

describe("TemporalExtract safe-int64 + fused CalendarMonthIndex", () => {
  const litText = (s: string): ScalarExpr => lit(texts([s]));
  const extractExpr = (fn: "extract" | "date_part", unit: string, input: ScalarExpr): ScalarExpr =>
    call(fn, fn === "extract" ? DEC : F64, litText(unit), input);

  const castExpr = (input: ScalarExpr, type: PhysicalType): ScalarExpr => ({
    op: "cast",
    input,
    type,
    implicit: true,
  });

  const compileAndEvalRaw = (
    expr: ScalarExpr,
    types: readonly PhysicalType[],
    vectors: readonly Vector[],
    selection: Selection | null = null,
  ): { readonly compiledName: string; readonly vector: Vector } => {
    const arena = new OutputArena(UNCHARGED, 2048);
    const compiled = compileExpr(expr, {
      arena,
      params: { slots: [] },
      input: types,
    });
    const out = compiled.evaluate(batchOf(vectors, selection), selection);
    return { compiledName: compiled.constructor.name, vector: out };
  };

  it("fuses EXTRACT(year FROM x) * 12 + EXTRACT(month FROM x) across operand orders, 12 representations, and DATE/TIMESTAMP/TIMESTAMPTZ", () => {
    const twelveVariants: ReadonlyArray<{ readonly name: string; readonly expr: ScalarExpr }> = [
      { name: "cast(i32 12 -> decimal)", expr: castExpr(lit(numbers(I32, [12])), DEC) },
      { name: "cast(i64 12 -> decimal)", expr: castExpr(lit(bigints(I64, [12n])), DEC) },
      { name: "cast(f64 12 -> decimal)", expr: castExpr(lit(numbers(F64, [12])), DEC) },
      {
        name: "decimal(12, scale=0)",
        expr: lit(decimals(DEC, [[12n, 0]], "safe", 0)),
      },
      {
        name: "cast(i32 12 -> numeric(10,0))",
        expr: castExpr(lit(numbers(I32, [12])), decimal(10, 0)),
      },
    ];

    const sampleDays = [
      daysFromCivil(1899, 12, 31),
      daysFromCivil(1900, 1, 1),
      daysFromCivil(1900, 2, 28),
      daysFromCivil(1900, 3, 1),
      daysFromCivil(1999, 12, 31),
      daysFromCivil(2000, 1, 1),
      daysFromCivil(2000, 2, 29),
      daysFromCivil(2024, 2, 29),
      daysFromCivil(2024, 3, 1),
      daysFromCivil(2100, 2, 28),
      daysFromCivil(2100, 3, 1),
      daysFromCivil(2100, 12, 31),
      daysFromCivil(2101, 1, 1),
      daysFromCivil(0, 3, 15), // 1 BC
      daysFromCivil(-43, 3, 15), // 44 BC
      daysFromCivil(2400, 2, 29),
      daysFromCivil(9999, 12, 31),
    ];

    // Check every combination of (+ order, * order, 12 variant) compiles to CalendarMonthIndex and matches reference.
    for (const variant of twelveVariants) {
      for (const mulOrder of ["year*12", "12*year"] as const) {
        for (const addOrder of ["mul+month", "month+mul"] as const) {
          const x = col(0, DATE);
          const yExt = extractExpr("extract", "year", x);
          const mExt = extractExpr("extract", "month", x);
          const mulNode =
            mulOrder === "year*12"
              ? call("mul", DEC, yExt, variant.expr)
              : call("mul", DEC, variant.expr, yExt);
          const addNode =
            addOrder === "mul+month"
              ? call("add", DEC, mulNode, mExt)
              : call("add", DEC, mExt, mulNode);

          const vec = numbers(DATE, sampleDays);
          const { compiledName, vector } = compileAndEvalRaw(addNode, [DATE], [vec]);
          expect(compiledName, `${variant.name} ${mulOrder} ${addOrder}`).toBe(
            "CalendarMonthIndex",
          );
          const expected = sampleDays.map((d) => {
            const r = refMonthIndexFromDays(d);
            return r === null ? null : [BigInt(r), 0];
          });
          const actual = sampleDays.map((_, i) => valueAt(vector, i));
          expect(actual).toEqual(expected);
        }
      }
    }

    // Check DATE_PART (float64 output) over TIMESTAMP (safe + BigInt64Array) and TIMESTAMPTZ.
    const tsMicros = sampleDays.map(
      (d, i) => BigInt(d) * MICROS_PER_DAY_BIG + BigInt(i * 1_000_000),
    );
    for (const tsType of [TS, TSTZ]) {
      const x = col(0, tsType);
      const expr = call(
        "add",
        F64,
        call("date_part", F64, litText("month"), x),
        call("mul", F64, lit(numbers(F64, [12])), call("date_part", F64, litText("year"), x)),
      );
      const { compiledName, vector } = compileAndEvalRaw(
        expr,
        [tsType],
        [bigints(tsType, tsMicros)],
      );
      expect(compiledName).toBe("CalendarMonthIndex");
      expect(tsMicros.map((_, i) => valueAt(vector, i))).toEqual(
        tsMicros.map((m) => refMonthIndexFromMicros(m)),
      );
    }
  });

  it("handles NULLs, ±Infinity (-> NULL), selections, constants, dictionaries, and BigInt64Array overflow seamlessly", () => {
    const dateInput: Array<number | null> = [
      daysFromCivil(2024, 2, 29),
      null,
      DATE_POS_INFINITY,
      DATE_NEG_INFINITY,
      daysFromCivil(0, 1, 1), // 1 BC -> -1 * 12 + 1 = -11
      daysFromCivil(1900, 1, 1),
      daysFromCivil(2100, 12, 31),
    ];
    const xDate = col(0, DATE);
    const exprDate = call(
      "add",
      DEC,
      call(
        "mul",
        DEC,
        extractExpr("extract", "year", xDate),
        castExpr(lit(numbers(I32, [12])), DEC),
      ),
      extractExpr("extract", "month", xDate),
    );
    const flatOut = evaluate(exprDate, batchOf([numbers(DATE, dateInput)]));
    expect(flatOut).toEqual(
      dateInput.map((d) => {
        if (d === null) return null;
        const r = refMonthIndexFromDays(d);
        return r === null ? null : [BigInt(r), 0];
      }),
    );

    // Selected evaluation
    const sel = selectionOf([0, 2, 4, 6]);
    expect(evaluate(exprDate, batchOf([numbers(DATE, dateInput)], sel))).toEqual(
      [0, 2, 4, 6].map((idx) => {
        const d = dateInput[idx] ?? null;
        if (d === null) return null;
        const r = refMonthIndexFromDays(d);
        return r === null ? null : [BigInt(r), 0];
      }),
    );

    // Constant & dictionary inputs
    const constVec = constant(numbers(DATE, [daysFromCivil(2025, 7, 15)]), 4);
    expect(evaluate(exprDate, batchOf([constVec]))).toEqual([
      [24307n, 0],
      [24307n, 0],
      [24307n, 0],
      [24307n, 0],
    ]);
    const dictVec = dictionary(
      numbers(DATE, [daysFromCivil(2020, 1, 1), DATE_POS_INFINITY, daysFromCivil(1999, 12, 31)]),
      [0, null, 1, 2],
    );
    expect(evaluate(exprDate, batchOf([dictVec]))).toEqual([[24241n, 0], null, null, [24000n, 0]]);

    // Timestamp BigInt64Array with safe, unsafe (> 2^53), BC, NULL, and ±Infinity
    const tsInput: Array<bigint | null> = [
      microsOfCivil(2024, 5, 20, 86_399_999_999n),
      null,
      TIMESTAMP_POS_INFINITY,
      TIMESTAMP_NEG_INFINITY,
      microsOfCivil(0, 12, 31, 0n), // 1 BC Dec -> -12 + 12 = 0
      microsOfCivil(9000, 6, 15, 500n),
      microsOfCivil(1900, 1, 1, 0n),
      microsOfCivil(1899, 12, 31, MICROS_PER_DAY_BIG - 1n),
      microsOfCivil(2100, 12, 31, MICROS_PER_DAY_BIG - 1n),
      microsOfCivil(2101, 1, 1, 0n),
    ];
    const xTs = col(0, TS);
    const exprTs = call(
      "add",
      DEC,
      call("mul", DEC, extractExpr("extract", "year", xTs), castExpr(lit(numbers(I32, [12])), DEC)),
      extractExpr("extract", "month", xTs),
    );
    expect(evaluate(exprTs, batchOf([bigints(TS, tsInput)]))).toEqual(
      tsInput.map((m) => {
        if (m === null) return null;
        const r = refMonthIndexFromMicros(m);
        return r === null ? null : [BigInt(r), 0];
      }),
    );
  });

  it("does NOT fuse non-zero scale constants, mismatched inputs, or volatile inputs — preserving exact NUMERIC scale parity", async () => {
    // 1. Scale-1 literal `12.0` must NOT fuse and must preserve scale 1!
    const x = col(0, DATE);
    const twelvePointZero = lit(decimals(DEC, [[120n, 1]], "safe", 1));
    const scaledExpr = call(
      "add",
      DEC,
      call("mul", DEC, extractExpr("extract", "year", x), twelvePointZero),
      extractExpr("extract", "month", x),
    );
    const { compiledName: scaledName, vector: scaledVec } = compileAndEvalRaw(
      scaledExpr,
      [DATE],
      [numbers(DATE, [daysFromCivil(2024, 3, 15)])],
    );
    expect(scaledName).not.toBe("CalendarMonthIndex");
    expect(valueAt(scaledVec, 0)).toEqual([242910n, 1]);

    // 2. Different subexpressions (col 0 vs col 1) must NOT fuse!
    const mismatchExpr = call(
      "add",
      DEC,
      call(
        "mul",
        DEC,
        extractExpr("extract", "year", col(0, DATE)),
        castExpr(lit(numbers(I32, [12])), DEC),
      ),
      extractExpr("extract", "month", col(1, DATE)),
    );
    const { compiledName: mismatchName, vector: mismatchVec } = compileAndEvalRaw(
      mismatchExpr,
      [DATE, DATE],
      [numbers(DATE, [daysFromCivil(2024, 1, 1)]), numbers(DATE, [daysFromCivil(2020, 11, 1)])],
    );
    expect(mismatchName).not.toBe("CalendarMonthIndex");
    expect(valueAt(mismatchVec, 0)).toEqual([24299n, 0]);

    // 2b. Volatile subexpression (`to_timestamp(random())`) must NOT fuse!
    const volatileX = call("to_timestamp", TSTZ, call("random", F64));
    const volatileExpr = call(
      "add",
      DEC,
      call(
        "mul",
        DEC,
        extractExpr("extract", "year", volatileX),
        castExpr(lit(numbers(I32, [12])), DEC),
      ),
      extractExpr("extract", "month", volatileX),
    );
    const { compiledName: volatileName } = compileAndEvalRaw(
      volatileExpr,
      [I32],
      [numbers(I32, [1])],
    );
    expect(volatileName).not.toBe("CalendarMonthIndex");

    // 3. End-to-end SQL parity (including NUMERIC display scale, BC dates, century boundaries, NULLs)
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, d DATE, ts TIMESTAMP)");
      await db.execute(`
        INSERT INTO t VALUES
          (1, DATE '1900-01-01', TIMESTAMP '1900-02-28 23:59:59.999999'),
          (2, DATE '2000-02-29', TIMESTAMP '2000-02-29 12:00:00'),
          (3, DATE '2024-02-29', TIMESTAMP '2024-12-31 23:59:59.999999'),
          (4, DATE '2100-12-31', TIMESTAMP '2100-03-01 00:00:00'),
          (5, DATE '0001-03-15 BC', TIMESTAMP '0001-03-15 06:00:00 BC'),
          (6, NULL, NULL)
      `);
      const res = (
        await db.query(`
          SELECT id,
                 (EXTRACT(year FROM d) * 12 + EXTRACT(month FROM d))::TEXT AS d_fused,
                 (EXTRACT(month FROM d) + 12 * EXTRACT(year FROM d))::TEXT AS d_commuted,
                 (EXTRACT(year FROM d) * 12.0 + EXTRACT(month FROM d))::TEXT AS d_scale1,
                 (EXTRACT(year FROM ts) * 12 + EXTRACT(month FROM ts))::TEXT AS ts_fused,
                 (EXTRACT(year FROM ts) * 13 - EXTRACT(year FROM ts) + EXTRACT(month FROM ts))::TEXT AS ts_unfused
          FROM t
          ORDER BY id
        `)
      ).rows();
      expect(res).toEqual([
        {
          id: 1,
          d_fused: "22801",
          d_commuted: "22801",
          d_scale1: "22801.0",
          ts_fused: "22802",
          ts_unfused: "22802",
        },
        {
          id: 2,
          d_fused: "24002",
          d_commuted: "24002",
          d_scale1: "24002.0",
          ts_fused: "24002",
          ts_unfused: "24002",
        },
        {
          id: 3,
          d_fused: "24290",
          d_commuted: "24290",
          d_scale1: "24290.0",
          ts_fused: "24300",
          ts_unfused: "24300",
        },
        {
          id: 4,
          d_fused: "25212",
          d_commuted: "25212",
          d_scale1: "25212.0",
          ts_fused: "25203",
          ts_unfused: "25203",
        },
        {
          id: 5,
          d_fused: "-9",
          d_commuted: "-9",
          d_scale1: "-9.0",
          ts_fused: "-9",
          ts_unfused: "-9",
        },
        {
          id: 6,
          d_fused: null,
          d_commuted: null,
          d_scale1: null,
          ts_fused: null,
          ts_unfused: null,
        },
      ]);
    } finally {
      await db.close();
    }
  });

  it("widens safe BigInt64Array timestamps in TemporalExtract and falls back on unsafe values", () => {
    const rand = prng(0x2f20_0002);
    const micros = Array.from({ length: 256 }, () => {
      const days = Math.floor(rand() * 73_414) - 36_524; // 1900..2100
      return BigInt(days) * MICROS_PER_DAY_BIG + BigInt(Math.floor(rand() * 86_400_000_000));
    });
    for (const unit of ["year", "month", "day", "quarter", "dow", "isodow"] as const) {
      const expr = extractExpr("extract", unit, col(0, TS));
      const safeRes = evaluate(expr, batchOf([numbers(TS, micros.map(Number))]));
      const i64Res = evaluate(expr, batchOf([bigints(TS, micros)]));
      expect(i64Res, `dense BigInt64 EXTRACT(${unit})`).toEqual(safeRes);

      const withNulls = micros.map((v, i) => (i % 7 === 0 ? null : v));
      const safeNullRes = evaluate(
        expr,
        batchOf([
          numbers(
            TS,
            withNulls.map((v) => (v === null ? null : Number(v))),
          ),
        ]),
      );
      const i64NullRes = evaluate(expr, batchOf([bigints(TS, withNulls)]));
      expect(i64NullRes, `nullable BigInt64 EXTRACT(${unit})`).toEqual(safeNullRes);
    }

    // Unsafe (> 8e15 / ±Infinity) BigInt64Array falls back cleanly
    const withExtreme = micros.slice();
    withExtreme[100] = microsOfCivil(9000, 7, 4, 123n);
    withExtreme[101] = TIMESTAMP_POS_INFINITY;
    const yearOut = evaluate(
      extractExpr("extract", "year", col(0, TS)),
      batchOf([bigints(TS, withExtreme)]),
    );
    expect(yearOut[100]).toEqual([9000n, 0]);
    expect(yearOut[101]).toBe("Infinity");
    const monthOut = evaluate(
      extractExpr("extract", "month", col(0, TS)),
      batchOf([bigints(TS, withExtreme)]),
    );
    expect(monthOut[100]).toEqual([7n, 0]);
    expect(monthOut[101]).toBeNull();
  });
});

describe("PrimitiveDistinct boundedResizeBytes + nullable f64/i32 bitset & governor bounds", () => {
  it("boundedResizeBytes equals the exact record-sort upper bound across randomized inputs", () => {
    const reference = (
      slacks: readonly number[],
      deltas: readonly number[],
      rows: number,
    ): number => {
      const records = slacks.map((slack, i) => ({ slack, delta: deltas[i] ?? 0 }));
      records.sort((a, b) => a.slack - b.slack);
      let remaining = rows;
      let resizes = 0;
      for (const r of records) {
        if (remaining < r.slack) break;
        remaining -= r.slack;
        resizes++;
      }
      records.sort((a, b) => b.delta - a.delta);
      let bytes = 0;
      for (let i = 0; i < resizes; i++) bytes += records[i]?.delta ?? 0;
      return bytes;
    };

    const rand = prng(0x2f20_0003);
    for (let round = 0; round < 1000; round++) {
      const candidates = round < 8 ? round : Math.floor(rand() * 257);
      const slackRange = 1 + Math.floor(rand() * (round % 3 === 0 ? 5 : 400));
      const slacks = Array.from({ length: candidates }, () => 1 + Math.floor(rand() * slackRange));
      const deltas = Array.from(
        { length: candidates },
        () => (16 << Math.floor(rand() * 10)) * (rand() < 0.5 ? 4 : 8) + 128,
      );
      const rows = Math.floor(rand() * (round % 4 === 0 ? 20 : 3000));
      const slackCol = new Float64Array(256).fill(-1);
      const deltaCol = new Float64Array(256).fill(1e15);
      slackCol.set(slacks);
      deltaCol.set(deltas);
      expect(
        boundedResizeBytes(slackCol, deltaCol, candidates, rows),
        `round ${String(round)}`,
      ).toBe(reference(slacks, deltas, rows));
    }
  });

  it("handles nullable f64 and i32 word-boundary bitsets, promotion, demotion, wide-upgrade, and strict growthBytes bounds", async () => {
    for (const kind of ["f64", "i32"] as const) {
      const type = kind === "f64" ? F64 : I32;
      for (const scalar of [true, false]) {
        const gov = new Governor(32 << 20);
        const grant = await gov.admit({
          label: `primitive-distinct-${kind}-${String(scalar)}`,
          minimumBytes: 4096,
          spillable: true,
        });
        const workspace = new HashWorkspace(grant, 4096, () => 16 << 20);
        let peakUsed = 0;
        const charge = {
          allocate(bytes: number): boolean {
            const ok = workspace.allocate(bytes);
            if (workspace.used > peakUsed) peakUsed = workspace.used;
            return ok;
          },
          free(bytes: number): void {
            workspace.free(bytes);
          },
        };
        const set = new PrimitiveDistinct(type, charge);
        const expected = new Map<number, Set<string>>();
        const out: Selection = { rows: new Uint16Array(2048), count: 0 };

        const makeVec = (vals: ReadonlyArray<number | null>): FlatVector =>
          numbers(type, vals, -999);
        const canonical = (v: number): string =>
          Number.isNaN(v) ? "NaN" : String(Object.is(v, -0) ? 0 : v);

        const push = async (
          gids: Int32Array,
          vals: ReadonlyArray<number | null>,
          sel: Selection | null = null,
          groupCountOverride?: number,
        ): Promise<number> => {
          const vec = makeVec(vals);
          let maxG = 0;
          for (const g of gids) if (g > maxG) maxG = g;
          const groupCount = groupCountOverride ?? (scalar ? 1 : maxG + 1);
          const before = workspace.used;
          const activeCount = sel === null ? vals.length : sel.count;
          const est = set.growthBytes(vec, activeCount, groupCount);
          const ceiling = before + est;
          expect(await workspace.prepare(ceiling)).toBe(true);
          peakUsed = before;
          const res = set.filter(vec, gids, vals.length, sel, scalar, out);
          expect(
            peakUsed,
            `${kind} scalar=${String(scalar)} exceeded growthBytes`,
          ).toBeLessThanOrEqual(ceiling);

          const expectedRows: number[] = [];
          const active =
            sel === null
              ? Array.from({ length: vals.length }, (_, i) => i)
              : Array.from(sel.rows.subarray(0, sel.count));
          for (const i of active) {
            const v = vals[i];
            if (v === null || v === undefined) continue;
            const g = scalar ? 0 : (gids[i] ?? 0);
            let s = expected.get(g);
            if (s === undefined) {
              s = new Set();
              expected.set(g, s);
            }
            const key = canonical(v);
            if (!s.has(key)) {
              s.add(key);
              expectedRows.push(i);
            }
          }
          expect(Array.from(res.rows.subarray(0, res.count))).toEqual(expectedRows);
          return est;
        };

        try {
          const groups = scalar ? 1 : 4;
          // Phase 1: Promote all active groups to bitset mode via nullable batches with word-boundary NULLs.
          for (let b = 0; b < 6; b++) {
            const n = 2048;
            const gids = new Int32Array(n);
            const vals = new Array<number | null>(n);
            for (let i = 0; i < n; i++) {
              gids[i] = scalar ? 0 : i % groups;
              // Leave word boundaries (31, 32, 63, 64) and whole 32-row zero-words as NULL.
              if ((i >= 96 && i < 160) || i % 5 === 0) {
                vals[i] = null;
              } else {
                vals[i] = b * 400 + Math.floor(i / groups) + 1;
              }
            }
            await push(gids, vals);
          }

          // Phase 2: All active groups are bitsets covering 1..4095; repeat nullable batches across
          // partial tail lengths (31, 32, 33, 63, 64, 65) — O(1) growthBytes must be exact 4096!
          for (const tailLen of [31, 32, 33, 63, 64, 65]) {
            const gids = new Int32Array(tailLen);
            const vals = new Array<number | null>(tailLen);
            for (let i = 0; i < tailLen; i++) {
              gids[i] = scalar ? 0 : i % groups;
              vals[i] = i % 3 === 1 ? null : (i % 50) + 1;
            }
            const est = await push(gids, vals, null, groups);
            expect(est, `${kind} scalar=${String(scalar)} tailLen=${String(tailLen)}`).toBe(4096);
          }

          // Phase 3: Selected non-null batch hitting the selected all-bitset fast path.
          {
            const n = 128;
            const gids = new Int32Array(n);
            const vals = new Array<number>(n);
            for (let i = 0; i < n; i++) {
              gids[i] = scalar ? 0 : i % groups;
              vals[i] = 1000 + i;
            }
            const sel = selectionOf(Array.from({ length: 64 }, (_, k) => k * 2 + 1));
            const est = await push(gids, vals, sel, groups);
            expect(est).toBe(4096);
          }

          // Phase 4: Nullable batch with 0, negative (triggers bitset demotion), and fractional/NaN (f64 wide upgrade).
          {
            const vals: Array<number | null> =
              kind === "f64"
                ? [null, 0, -0, -5, null, 1.5, NaN, NaN, 2.25, 0, null, 100_000_000]
                : [null, 0, -5, null, -5, 100_000_000, 0, null, -12, 7];
            const gids = new Int32Array(vals.length);
            for (let i = 0; i < vals.length; i++) gids[i] = scalar ? 0 : i % groups;
            await push(gids, vals, null, groups);
          }

          // Phase 5: Reconstruct all distinct members and verify exact set equality.
          const reconstructed = new Map<number, Set<string>>();
          for (const member of set.members()) {
            if (member === undefined) continue;
            const mv = valueAt(set.memberValue(member.id, type), 0);
            expect(typeof mv).toBe("number");
            let s = reconstructed.get(member.group);
            if (s === undefined) {
              s = new Set();
              reconstructed.set(member.group, s);
            }
            const key = canonical(mv as number);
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
});
