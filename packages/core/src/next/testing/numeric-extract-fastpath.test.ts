/**
 * Regression and property tests for P0-1 / P1-1 / P2 kernel fast paths:
 * - Integer EXTRACT emitting `repr: "safe"` (uniform scale 0) for finite safe dates/timestamps
 * - `#tiered` decimal arithmetic emitting `repr: "safe"` when results fit ±(2^53 − 1)
 * - Word-level int64 decimal comparison parity across safe/int64/int128 tiers
 * - `DATE_TRUNC` bucket memoization across all units, clustered/chaotic timestamps, selections,
 *   NULLs, pre-1970/pre-1904/post-2100 dates, leap days, and wide fallback
 * - Monomorphic flat/constant/dictionary bool loops in join residual filters (3-valued logic)
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import {
  DATE_NEG_INFINITY,
  DATE_POS_INFINITY,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  civilFromDays,
  daysFromCivil,
  formatTimestamp,
} from "../temporal.js";
import type { DecimalData, FlatVector, Selection, Vector } from "../vector/vector.js";
import { accumulatorFor } from "../exec/agg/states.js";
import { DivisionByZeroError } from "../exec/errors.js";
import { IDENTITY } from "../exec/kernels/vectors.js";
import {
  BOOL,
  DATE,
  I32,
  TS,
  UNCHARGED,
  batchOf,
  bigints,
  call,
  cmp,
  col,
  compileFor,
  constant,
  decimal,
  decimals,
  dictionary,
  evaluate,
  lit,
  numbers,
  texts,
  valueAt,
  type DecimalValue,
} from "../exec/kernels/test-support.js";

const SEEDS = seedsFor("next-kernels-numeric-extract-fastpath", [0x5a7e, 0x31c9]);
const MAX_SAFE_BIG = 9_007_199_254_740_991n; // 2^53 - 1
const INT64_MAX = (1n << 63n) - 1n;
const INT64_MIN = -(1n << 63n);
const DEC = decimal(null, null);
const ARITH_OPS = ["add", "sub", "mul"] as const;
const CMP_OPS = ["=", "<>", "<", "<=", ">", ">="] as const;
const MICROS_PER_DAY = 86_400_000_000n;

function fitsSafeBig(v: bigint): boolean {
  return v >= -MAX_SAFE_BIG && v <= MAX_SAFE_BIG;
}

function fitsInt64Big(v: bigint): boolean {
  return v >= INT64_MIN && v <= INT64_MAX;
}

function refDecimalArith(
  op: (typeof ARITH_OPS)[number],
  a: DecimalValue,
  b: DecimalValue,
): DecimalValue {
  if (a === null || b === null) return null;
  if (!Array.isArray(a) || !Array.isArray(b)) {
    throw new Error("expected finite values in finite reference");
  }
  const [x, sx] = a as readonly [bigint, number];
  const [y, sy] = b as readonly [bigint, number];
  if (op === "mul") return [x * y, sx + sy];
  const s = Math.max(sx, sy);
  const ax = sx === s ? x : x * 10n ** BigInt(s - sx);
  const ay = sy === s ? y : y * 10n ** BigInt(s - sy);
  return [op === "sub" ? ax - ay : ax + ay, s];
}

function refSpecialRank(v: DecimalValue): number {
  if (v === "-Infinity") return -1;
  if (v === "Infinity") return 1;
  if (v === "NaN") return 2;
  return 0;
}

function refDecimalOrder(a: Exclude<DecimalValue, null>, b: Exclude<DecimalValue, null>): number {
  const ra = refSpecialRank(a);
  const rb = refSpecialRank(b);
  if (ra !== 0 || rb !== 0) return ra < rb ? -1 : ra > rb ? 1 : 0;
  const [x, sx] = a as readonly [bigint, number];
  const [y, sy] = b as readonly [bigint, number];
  const s = Math.max(sx, sy);
  const ax = sx === s ? x : x * 10n ** BigInt(s - sx);
  const ay = sy === s ? y : y * 10n ** BigInt(s - sy);
  return ax < ay ? -1 : ax > ay ? 1 : 0;
}

function refCompare(
  op: (typeof CMP_OPS)[number],
  a: DecimalValue,
  b: DecimalValue,
): boolean | null {
  if (a === null || b === null) return null;
  const ord = refDecimalOrder(a, b);
  switch (op) {
    case "=":
      return ord === 0;
    case "<>":
      return ord !== 0;
    case "<":
      return ord < 0;
    case "<=":
      return ord <= 0;
    case ">":
      return ord > 0;
    case ">=":
      return ord >= 0;
  }
}

function tierChoices(values: readonly DecimalValue[]): Array<"safe" | "int64" | "int128"> {
  const coeffs = values
    .filter((v): v is readonly [bigint, number] => Array.isArray(v))
    .map((v) => v[0]);
  const out: Array<"safe" | "int64" | "int128"> = ["int128"];
  if (coeffs.every(fitsInt64Big)) out.unshift("int64");
  if (coeffs.every(fitsSafeBig)) out.unshift("safe");
  return out;
}

function uniformScaleOf(values: readonly DecimalValue[]): number | null {
  let scale: number | null = null;
  for (const v of values) {
    if (!Array.isArray(v)) continue;
    const s = v[1] as number;
    if (scale === null) scale = s;
    else if (scale !== s) return null;
  }
  return scale;
}

describe("NUMERIC safe/int64/int128 tier parity (generated)", () => {
  const edgeCoeff = fc.oneof(
    fc.constantFrom(
      0n,
      1n,
      -1n,
      42n,
      -42n,
      (1n << 32n) - 1n,
      1n << 32n,
      -(1n << 32n),
      MAX_SAFE_BIG,
      -MAX_SAFE_BIG,
      MAX_SAFE_BIG + 1n,
      -(MAX_SAFE_BIG + 1n),
      MAX_SAFE_BIG - 1n,
      -(MAX_SAFE_BIG - 1n),
      INT64_MAX,
      INT64_MIN,
      INT64_MAX - 1n,
      INT64_MIN + 1n,
    ),
    fc.bigInt({ min: -MAX_SAFE_BIG, max: MAX_SAFE_BIG }),
    fc.bigInt({ min: INT64_MIN, max: INT64_MAX }),
  );

  const finiteDec: fc.Arbitrary<DecimalValue> = fc.oneof(
    { weight: 1, arbitrary: fc.constant<DecimalValue>(null) },
    {
      weight: 5,
      arbitrary: fc.tuple(edgeCoeff, fc.integer({ min: 0, max: 18 })),
    },
  );

  const anyDec: fc.Arbitrary<DecimalValue> = fc.oneof(
    { weight: 1, arbitrary: fc.constant<DecimalValue>(null) },
    { weight: 1, arbitrary: fc.constantFrom<DecimalValue>("NaN", "Infinity", "-Infinity") },
    {
      weight: 6,
      arbitrary: fc.tuple(edgeCoeff, fc.integer({ min: 0, max: 18 })),
    },
  );

  it.each(SEEDS)(
    "safe, int64, and int128 produce identical arithmetic results (seed %i)",
    (seed) => {
      fc.assert(
        fc.property(
          fc.constantFrom(...ARITH_OPS),
          fc.array(fc.tuple(finiteDec, finiteDec), { minLength: 1, maxLength: 16 }),
          fc.boolean(),
          (op, pairs, forceUniform) => {
            const leftVals = pairs.map(([a]) => a);
            const rightVals = pairs.map(([, b]) => b);
            const expected = pairs.map(([a, b]) => refDecimalArith(op, a, b));
            const lScale = forceUniform ? uniformScaleOf(leftVals) : null;
            const rScale = forceUniform ? uniformScaleOf(rightVals) : null;

            for (const lt of tierChoices(leftVals)) {
              for (const rt of tierChoices(rightVals)) {
                const lVec = decimals(DEC, leftVals, lt, lScale);
                const rVec = decimals(DEC, rightVals, rt, rScale);
                const actual = evaluate(
                  call(op, DEC, col(0, DEC), col(1, DEC)),
                  batchOf([lVec, rVec]),
                );
                expect(actual, `${op} (${lt}, ${rt})`).toEqual(expected);
              }
            }
          },
        ),
        { seed, numRuns: 300 },
      );
    },
  );

  it.each(SEEDS)(
    "safe, int64, and int128 produce identical comparison results across all operators (seed %i)",
    (seed) => {
      fc.assert(
        fc.property(
          fc.constantFrom(...CMP_OPS),
          fc.array(fc.tuple(anyDec, anyDec), { minLength: 1, maxLength: 16 }),
          fc.boolean(),
          (op, pairs, forceUniform) => {
            const leftVals = pairs.map(([a]) => a);
            const rightVals = pairs.map(([, b]) => b);
            const expected = pairs.map(([a, b]) => refCompare(op, a, b));
            const lScale = forceUniform ? uniformScaleOf(leftVals) : null;
            const rScale = forceUniform ? uniformScaleOf(rightVals) : null;

            for (const lt of tierChoices(leftVals)) {
              for (const rt of tierChoices(rightVals)) {
                const lVec = decimals(DEC, leftVals, lt, lScale);
                const rVec = decimals(DEC, rightVals, rt, rScale);
                const actual = evaluate(cmp(op, col(0, DEC), col(1, DEC)), batchOf([lVec, rVec]));
                expect(actual, `compare ${op} (${lt}, ${rt})`).toEqual(expected);
              }
            }
          },
        ),
        { seed, numRuns: 300 },
      );
    },
  );
});

describe("P0-1 fast-path representation contracts", () => {
  function compileAndRunRaw(
    expr: Parameters<typeof compileFor>[0],
    columns: Parameters<typeof batchOf>[0],
    selection: Selection | null = null,
  ): FlatVector {
    const compiled = compileFor(
      expr,
      columns.map((c) => c.type),
      { slots: [] },
      64,
    );
    const out = compiled.evaluate(batchOf(columns, selection), selection);
    expect(out.form).toBe("flat");
    return out as FlatVector;
  }

  it("emits repr: 'safe' with uniform scale 0 for integer EXTRACT over finite dates and timestamps", () => {
    const tsRows = [
      daysFromCivil(2024, 2, 29) * Number(MICROS_PER_DAY) + 45_000_000,
      daysFromCivil(1999, 12, 31) * Number(MICROS_PER_DAY) + 86_399_999_999,
      daysFromCivil(2000, 1, 1) * Number(MICROS_PER_DAY),
      null,
      daysFromCivil(1969, 7, 20) * Number(MICROS_PER_DAY),
    ];
    const tsCol = numbers(TS, tsRows);
    const dateCol = numbers(DATE, [
      daysFromCivil(2024, 2, 29),
      daysFromCivil(1999, 12, 31),
      daysFromCivil(2000, 1, 1),
      null,
      daysFromCivil(1969, 7, 20),
    ]);

    for (const field of [
      "year",
      "month",
      "day",
      "quarter",
      "dow",
      "isodow",
      "doy",
      "week",
      "decade",
    ] as const) {
      for (const inputCol of [tsCol, dateCol]) {
        const out = compileAndRunRaw(
          call("extract", DEC, lit(texts([field])), col(0, inputCol.type)),
          [inputCol],
        );
        const data = out.data as DecimalData;
        expect(data.coefficients.repr, `${field} on ${inputCol.type.kind}`).toBe("safe");
        expect(data.scale, `${field} scale`).toBe(0);
        expect(data.specials, `${field} specials`).toBeNull();
      }
    }

    // Infinite date/timestamp must still fall back cleanly to special +Infinity.
    const infDate = numbers(DATE, [daysFromCivil(2025, 1, 1), DATE_POS_INFINITY]);
    const infOut = compileAndRunRaw(call("extract", DEC, lit(texts(["year"])), col(0, DATE)), [
      infDate,
    ]);
    expect(valueAt(infOut, 0)).toEqual([2025n, 0]);
    expect(valueAt(infOut, 1)).toBe("Infinity");

    const infTs = bigints(TS, [0n, TIMESTAMP_POS_INFINITY]);
    const infTsOut = compileAndRunRaw(call("extract", DEC, lit(texts(["year"])), col(0, TS)), [
      infTs,
    ]);
    expect(valueAt(infTsOut, 0)).toEqual([2000n, 0]);
    expect(valueAt(infTsOut, 1)).toBe("Infinity");
  });

  it("emits repr: 'safe' from #tiered when all produced values fit ±MAX_SAFE, and promotes cleanly at ±2^53 and ±2^63", () => {
    // int64 inputs whose results fit safe with uniform scale -> repr: "safe", uniform scale.
    const a = decimals(DEC, [[100n, 2], [-100n, 2], [0n, 2], null, [MAX_SAFE_BIG, 2]], "int64", 2);
    const b = decimals(
      DEC,
      [
        [100n, 2],
        [100n, 2],
        [0n, 2],
        [5n, 2],
        [0n, 2],
      ],
      "int64",
      2,
    );
    const outUniform = compileAndRunRaw(call("add", DEC, col(0, DEC), col(1, DEC)), [a, b]);
    const dUniform = outUniform.data as DecimalData;
    expect(dUniform.coefficients.repr).toBe("safe");
    expect(dUniform.scale).toBe(2);
    expect(dUniform.specials).toBeNull();
    // Ensure (-100) + 100 produces +0, never -0, and NULL slot has clean 0 coefficient.
    if (dUniform.coefficients.repr === "safe") {
      expect(Object.is(dUniform.coefficients.values[1], 0)).toBe(true);
      expect(Object.is(dUniform.coefficients.values[3], 0)).toBe(true);
    }
    expect([0, 1, 2, 3, 4].map((i) => valueAt(outUniform, i))).toEqual([
      [200n, 2],
      [0n, 2],
      [0n, 2],
      null,
      [MAX_SAFE_BIG, 2],
    ]);

    // Boundary: +2^53 and -2^53 MUST NOT stay in safe (must promote to int64).
    const posOverflow = compileAndRunRaw(call("add", DEC, col(0, DEC), col(1, DEC)), [
      decimals(DEC, [[MAX_SAFE_BIG, 0]], "int64", 0),
      decimals(DEC, [[1n, 0]], "int64", 0),
    ]);
    expect((posOverflow.data as DecimalData).coefficients.repr).toBe("int64");
    expect(valueAt(posOverflow, 0)).toEqual([MAX_SAFE_BIG + 1n, 0]);

    const negOverflow = compileAndRunRaw(call("sub", DEC, col(0, DEC), col(1, DEC)), [
      decimals(DEC, [[-MAX_SAFE_BIG, 0]], "int64", 0),
      decimals(DEC, [[1n, 0]], "int64", 0),
    ]);
    expect((negOverflow.data as DecimalData).coefficients.repr).toBe("int64");
    expect(valueAt(negOverflow, 0)).toEqual([-(MAX_SAFE_BIG + 1n), 0]);

    // Exact -MAX_SAFE (-2^53 + 1) DOES fit in safe.
    const negExact = compileAndRunRaw(call("sub", DEC, col(0, DEC), col(1, DEC)), [
      decimals(DEC, [[0n, 0]], "int64", 0),
      decimals(DEC, [[MAX_SAFE_BIG, 0]], "int64", 0),
    ]);
    expect((negExact.data as DecimalData).coefficients.repr).toBe("safe");
    expect(valueAt(negExact, 0)).toEqual([-MAX_SAFE_BIG, 0]);

    // Overflow past int64 -> int128.
    const int128Out = compileAndRunRaw(call("add", DEC, col(0, DEC), col(1, DEC)), [
      decimals(DEC, [[INT64_MAX, 0]], "int64", 0),
      decimals(DEC, [[1n, 0]], "int64", 0),
    ]);
    expect((int128Out.data as DecimalData).coefficients.repr).toBe("int128");
    expect(valueAt(int128Out, 0)).toEqual([INT64_MAX + 1n, 0]);

    // Mixed scales fitting safe stay on repr: "safe" with per-slot scales.
    const mixedOut = compileAndRunRaw(call("add", DEC, col(0, DEC), col(1, DEC)), [
      decimals(
        DEC,
        [
          [15n, 1],
          [250n, 2],
        ],
        "int64",
        null,
      ),
      decimals(
        DEC,
        [
          [5n, 1],
          [50n, 3],
        ],
        "int64",
        null,
      ),
    ]);
    const dMixed = mixedOut.data as DecimalData;
    expect(dMixed.coefficients.repr).toBe("safe");
    expect(dMixed.scale).toBeNull();
    expect([valueAt(mixedOut, 0), valueAt(mixedOut, 1)]).toEqual([
      [20n, 1],
      [2550n, 3],
    ]);
  });
});

describe("SQL integration: EXTRACT cohort math, DATE_TRUNC memoization, and join residual filters", () => {
  it("computes EXTRACT arithmetic + BETWEEN cohort math accurately across edge dates and NULLs", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE cust (cid INT PRIMARY KEY, signed_up TIMESTAMP)");
      await db.execute("CREATE TABLE ord (oid INT PRIMARY KEY, cid INT, placed TIMESTAMP)");
      await db.execute(`
        INSERT INTO cust VALUES
          (1, TIMESTAMP '2023-11-15 08:00:00'),
          (2, TIMESTAMP '2024-02-29 12:30:00'),
          (3, TIMESTAMP '1999-12-31 23:59:59'),
          (4, NULL)
      `);
      await db.execute(`
        INSERT INTO ord VALUES
          (10, 1, TIMESTAMP '2023-11-20 10:00:00'),
          (11, 1, TIMESTAMP '2024-01-05 10:00:00'),
          (12, 1, TIMESTAMP '2024-02-29 23:59:59'),
          (13, 1, TIMESTAMP '2024-03-01 00:00:00'),
          (14, 1, TIMESTAMP '2024-11-15 00:00:00'),
          (15, 1, TIMESTAMP '2025-01-01 00:00:00'),
          (16, 2, TIMESTAMP '2024-03-01 00:00:00'),
          (17, 2, TIMESTAMP '2024-06-30 23:59:59'),
          (18, 2, NULL),
          (19, 3, TIMESTAMP '2000-01-01 00:00:00'),
          (20, 3, TIMESTAMP '1999-11-01 00:00:00'),
          (21, 4, TIMESTAMP '2024-05-01 00:00:00')
      `);

      const rows = (
        await db.query(`
          WITH cohort AS (
            SELECT cid, DATE_TRUNC('month', signed_up) AS joined FROM cust
          ),
          activity AS (
            SELECT o.oid,
                   o.cid,
                   c.joined,
                   EXTRACT(year FROM o.placed) * 12 + EXTRACT(month FROM o.placed)
                     - (EXTRACT(year FROM c.joined) * 12 + EXTRACT(month FROM c.joined)) AS months_since
            FROM ord o JOIN cohort c ON c.cid = o.cid
          )
          SELECT oid,
                 CAST(months_since AS TEXT) AS ms,
                 months_since BETWEEN 1 AND 3 AS q1,
                 months_since BETWEEN 4 AND 12 AS y1
          FROM activity
          ORDER BY oid
        `)
      ).rows();

      expect(rows).toEqual([
        { oid: 10, ms: "0", q1: false, y1: false },
        { oid: 11, ms: "2", q1: true, y1: false },
        { oid: 12, ms: "3", q1: true, y1: false },
        { oid: 13, ms: "4", q1: false, y1: true },
        { oid: 14, ms: "12", q1: false, y1: true },
        { oid: 15, ms: "14", q1: false, y1: false },
        { oid: 16, ms: "1", q1: true, y1: false },
        { oid: 17, ms: "4", q1: false, y1: true },
        { oid: 18, ms: null, q1: null, y1: null },
        { oid: 19, ms: "1", q1: true, y1: false },
        { oid: 20, ms: "-1", q1: false, y1: false },
        { oid: 21, ms: null, q1: null, y1: null },
      ]);
    } finally {
      await db.close();
    }
  });

  it("matches exact calendar truncation in DATE_TRUNC across clustered, chaotic, filtered, nullable, and boundary timestamps", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE ts_cases (id INT PRIMARY KEY, keep INT, t TIMESTAMP)");
      const cases: Array<readonly [number, number, string | null]> = [
        // Pre-1904 (outside 4-year month fast table), non-leap century 1900, pre-1970
        [1, 1, "1899-12-31 23:59:59.999999"],
        [2, 1, "1900-02-28 23:59:59.999999"],
        [3, 0, "1900-03-01 00:00:00.000000"],
        [4, 1, "1904-02-29 12:00:00.000000"],
        [5, 1, "1969-12-31 23:59:59.999999"],
        [6, 1, "1970-01-01 00:00:00.000000"],
        // Clustered 1999-12 / 2000-01 / 2000-02 leap-century boundary
        [7, 1, "1999-12-31 00:00:00.000000"],
        [8, 1, "1999-12-31 12:34:56.789012"],
        [9, 1, "1999-12-31 23:59:59.999999"],
        [10, 1, "2000-01-01 00:00:00.000000"],
        [11, 1, "2000-01-01 00:00:00.000001"],
        [12, 1, "2000-02-29 23:59:59.999999"],
        [13, 1, "2000-03-01 00:00:00.000000"],
        [14, 1, "2000-12-31 23:59:59.999999"],
        [15, 1, "2001-01-01 00:00:00.000000"],
        // Clustered + chaotic 2024 leap year
        [16, 1, "2024-02-01 00:00:00.000000"],
        [17, 1, "2024-02-15 10:20:30.400500"],
        [18, 1, "2024-02-29 23:59:59.999999"],
        [19, 1, "2024-03-01 00:00:00.000000"],
        [20, 0, "2024-02-28 00:00:00.000000"],
        // Post-2100 (outside 4-year month fast table, non-leap century 2100)
        [21, 1, "2099-12-31 23:59:59.999999"],
        [22, 1, "2100-02-28 23:59:59.999999"],
        [23, 1, "2100-03-01 00:00:00.000000"],
        [24, 1, "2104-02-29 18:00:00.000000"],
        // NULL interspersed
        [25, 1, null],
        [26, 1, "2024-02-10 05:06:07.000000"],
      ];

      for (const [id, keep, ts] of cases) {
        await db.execute(
          ts === null
            ? `INSERT INTO ts_cases VALUES (${String(id)}, ${String(keep)}, NULL)`
            : `INSERT INTO ts_cases VALUES (${String(id)}, ${String(keep)}, TIMESTAMP '${ts}')`,
        );
      }

      const sqlUnits = [
        "second",
        "minute",
        "hour",
        "day",
        "week",
        "month",
        "quarter",
        "year",
      ] as const;

      for (const unit of sqlUnits) {
        // Dense (with NULLs) vs filtered selection (WHERE keep = 1) vs non-null subset (WHERE t IS NOT NULL)
        const allRows = (
          await db.query(`SELECT id, DATE_TRUNC('${unit}', t) AS r FROM ts_cases ORDER BY id`)
        ).rows();
        const filteredRows = (
          await db.query(
            `SELECT id, DATE_TRUNC('${unit}', t) AS r FROM ts_cases WHERE keep = 1 ORDER BY id`,
          )
        ).rows();
        const nonNullFiltered = (
          await db.query(
            `SELECT id, DATE_TRUNC('${unit}', t) AS r FROM ts_cases WHERE keep = 1 AND t IS NOT NULL ORDER BY id`,
          )
        ).rows();

        // Compare against wide-path (via non-constant unit expression that bypasses safe fast path)
        const refAll = (
          await db.query(
            `SELECT id, DATE_TRUNC(CASE WHEN id > 0 THEN '${unit}' ELSE '${unit}' END, t) AS r FROM ts_cases ORDER BY id`,
          )
        ).rows();
        expect(allRows, `unit=${unit} dense`).toEqual(refAll);

        const expectedFiltered = refAll.filter((row) => {
          const entry = cases.find((c) => c[0] === row.id);
          return entry?.[1] === 1;
        });
        expect(filteredRows, `unit=${unit} filtered`).toEqual(expectedFiltered);
        expect(nonNullFiltered, `unit=${unit} non-null filtered`).toEqual(
          expectedFiltered.filter((r) => r.r !== null),
        );
      }

      // Also verify direct kernel safe path matches wide BigInt path on chaotic + clustered sequences,
      // including exact [bucketEnd - 1, bucketEnd] transitions on selected non-null batches.
      const boundaryPairs: bigint[] = [
        BigInt(daysFromCivil(1999, 12, 31)) * MICROS_PER_DAY + (MICROS_PER_DAY - 1n),
        BigInt(daysFromCivil(2000, 1, 1)) * MICROS_PER_DAY,
        BigInt(daysFromCivil(2000, 2, 29)) * MICROS_PER_DAY + (MICROS_PER_DAY - 1n),
        BigInt(daysFromCivil(2000, 3, 1)) * MICROS_PER_DAY,
        BigInt(daysFromCivil(2024, 2, 29)) * MICROS_PER_DAY + (MICROS_PER_DAY - 1n),
        BigInt(daysFromCivil(2024, 3, 1)) * MICROS_PER_DAY,
        BigInt(daysFromCivil(2024, 3, 31)) * MICROS_PER_DAY + (MICROS_PER_DAY - 1n),
        BigInt(daysFromCivil(2024, 4, 1)) * MICROS_PER_DAY,
      ];
      const microsList: bigint[] = [...boundaryPairs];
      const base = BigInt(daysFromCivil(2024, 1, 1)) * MICROS_PER_DAY;
      for (let i = 0; i < 64; i++) {
        // Alternate clustered runs of 8 and chaotic jumps across leap/month/year boundaries.
        const offsetDays = i % 16 < 8 ? Math.floor(i / 8) * 31 : ((i * 97) % 1500) - 750;
        microsList.push(
          base + BigInt(offsetDays) * MICROS_PER_DAY + BigInt((i * 123_456_789) % 86_400_000_000),
        );
      }
      const safeVec = numbers(TS, microsList.map(Number));
      const wideVec = bigints(TS, microsList);
      const sel: Selection = {
        rows: Uint16Array.from([
          0,
          1,
          2,
          3,
          4,
          5,
          6,
          7,
          ...Array.from({ length: 32 }, (_, k) => 8 + k * 2),
        ]),
        count: 40,
      };
      const kernelUnits = [
        "microseconds",
        "milliseconds",
        ...sqlUnits,
        "decade",
        "century",
        "millennium",
      ] as const;
      for (const unit of kernelUnits) {
        const safeRes = evaluate(
          call("date_trunc", TS, lit(texts([unit])), col(0, TS)),
          batchOf([safeVec]),
        );
        const wideRes = evaluate(
          call("date_trunc", TS, lit(texts([unit])), col(0, TS)),
          batchOf([wideVec]),
        );
        expect(
          safeRes.map((v) => (v === null ? null : formatTimestamp(v as bigint, false))),
          `kernel dense ${unit}`,
        ).toEqual(wideRes.map((v) => (v === null ? null : formatTimestamp(v as bigint, false))));

        const safeSel = evaluate(
          call("date_trunc", TS, lit(texts([unit])), col(0, TS)),
          batchOf([safeVec], sel),
        );
        const wideSel = evaluate(
          call("date_trunc", TS, lit(texts([unit])), col(0, TS)),
          batchOf([wideVec], sel),
        );
        expect(safeSel, `kernel selected ${unit}`).toEqual(wideSel);
      }
    } finally {
      await db.close();
    }
  });

  it("handles join residual filters across flat, constant, dictionary, and NULL/unknown 3-valued predicates", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE items (id INT PRIMARY KEY, oid INT, pid INT, active BOOLEAN)");
      await db.execute(`
        INSERT INTO items VALUES
          (1, 10, 1, true),
          (2, 10, 2, false),
          (3, 10, 3, NULL),
          (4, 10, 4, true),
          (5, 20, 1, true),
          (6, 20, NULL, true),
          (7, 30, 5, false)
      `);

      // 1. Flat bool residual (self-join basket-pairs shape: ib.pid > ia.pid) with NULLs in pid.
      const pairs = (
        await db.query(`
          SELECT a.id AS aid, b.id AS bid
          FROM items a
          JOIN items b ON b.oid = a.oid AND b.pid > a.pid
          ORDER BY aid, bid
        `)
      ).rows();
      expect(pairs).toEqual([
        { aid: 1, bid: 2 },
        { aid: 1, bid: 3 },
        { aid: 1, bid: 4 },
        { aid: 2, bid: 3 },
        { aid: 2, bid: 4 },
        { aid: 3, bid: 4 },
      ]);

      // 2. Flat bool residual with NULL boolean column (true kept; false & NULL dropped).
      const activePairs = (
        await db.query(`
          SELECT a.id AS aid, b.id AS bid
          FROM items a
          JOIN items b ON b.oid = a.oid AND b.active AND a.active
          ORDER BY aid, bid
        `)
      ).rows();
      expect(activePairs).toEqual([
        { aid: 1, bid: 1 },
        { aid: 1, bid: 4 },
        { aid: 4, bid: 1 },
        { aid: 4, bid: 4 },
        { aid: 5, bid: 5 },
        { aid: 5, bid: 6 },
        { aid: 6, bid: 5 },
        { aid: 6, bid: 6 },
      ]);

      // 3. Constant bool residuals (TRUE, FALSE, NULL).
      const constTrue = (
        await db.query(`
          SELECT COUNT(*) AS n
          FROM items a
          JOIN items b ON b.oid = a.oid AND TRUE
        `)
      ).rows();
      expect(constTrue).toEqual([{ n: 21 }]); // 4*4 + 2*2 + 1*1

      const constFalse = (
        await db.query(`
          SELECT COUNT(*) AS n
          FROM items a
          JOIN items b ON b.oid = a.oid AND FALSE
        `)
      ).rows();
      expect(constFalse).toEqual([{ n: 0 }]);

      const constNull = (
        await db.query(`
          SELECT COUNT(*) AS n
          FROM items a
          JOIN items b ON b.oid = a.oid AND CAST(NULL AS BOOLEAN)
        `)
      ).rows();
      expect(constNull).toEqual([{ n: 0 }]);

      // 4. LEFT JOIN with residual NULLs (unmatched left rows preserved with NULL right side).
      const leftJoin = (
        await db.query(`
          SELECT a.id AS aid, b.id AS bid
          FROM items a
          LEFT JOIN items b ON b.oid = a.oid AND b.pid > a.pid AND b.active
          ORDER BY aid, bid
        `)
      ).rows();
      expect(leftJoin).toEqual([
        { aid: 1, bid: 4 },
        { aid: 2, bid: 4 },
        { aid: 3, bid: 4 },
        { aid: 4, bid: null },
        { aid: 5, bid: null },
        { aid: 6, bid: null },
        { aid: 7, bid: null },
      ]);

      // 5. Anti-join / NOT IN with NULLs (exercises the `unknown` residual predicate path).
      await db.execute("CREATE TABLE lhs (id INT PRIMARY KEY, k INT, v INT)");
      await db.execute("CREATE TABLE rhs (id INT PRIMARY KEY, k INT, v INT)");
      await db.execute("INSERT INTO lhs VALUES (1, 1, 10), (2, 1, 20), (3, 2, 10), (4, 3, 10)");
      await db.execute("INSERT INTO rhs VALUES (1, 1, 10), (2, 2, NULL), (3, 3, 99)");
      const notIn = (
        await db.query(`
          SELECT l.id
          FROM lhs l
          WHERE NOT EXISTS (
            SELECT 1 FROM rhs r WHERE r.k = l.k AND (r.v = l.v OR r.v IS NULL)
          )
          ORDER BY l.id
        `)
      ).rows();
      expect(notIn).toEqual([{ id: 2 }, { id: 4 }]);

      const notInSub = (
        await db.query(`
          SELECT l.id
          FROM lhs l
          WHERE l.v NOT IN (SELECT r.v FROM rhs r WHERE r.k = l.k)
          ORDER BY l.id
        `)
      ).rows();
      // k=1: 10 in {10} -> false; 20 not in {10} -> true (id=2).
      // k=2: 10 not in {NULL} -> UNKNOWN -> excluded!
      // k=3: 10 not in {99} -> true (id=4).
      expect(notInSub).toEqual([{ id: 2 }, { id: 4 }]);

      // 6. Verify dictionary bool vector evaluation in compiled expression path as well.
      const dictBool = dictionary(numbers(BOOL, [0, 1]), [1, 0, null, 1, null, 0]);
      expect(evaluate(col(0, BOOL), batchOf([dictBool]))).toEqual([
        true,
        false,
        null,
        true,
        null,
        false,
      ]);
    } finally {
      await db.close();
    }
  });
});

describe("Constant (stride-0) decimal uniform-scale fast path & agg parity", () => {
  const ALL_ARITH = ["add", "sub", "mul", "div", "mod"] as const;

  function makeConstLiteral(
    v: DecimalValue,
    tier: "safe" | "int64" | "int128",
    useScaleForm: boolean,
  ): FlatVector {
    const s = Array.isArray(v) ? (v[1] as number) : 0;
    return decimals(DEC, [v], tier, useScaleForm ? s : null);
  }

  function evalOrError(
    expr: Parameters<typeof evaluate>[0],
    batch: Parameters<typeof evaluate>[1],
  ): { ok: true; values: unknown[] } | { ok: false; kind: string } {
    try {
      return { ok: true, values: evaluate(expr, batch) };
    } catch (e) {
      return { ok: false, kind: e instanceof DivisionByZeroError ? "22012" : String(e) };
    }
  }

  const edgeCoeff = fc.oneof(
    fc.constantFrom(
      0n,
      1n,
      -1n,
      12n,
      -12n,
      100n,
      MAX_SAFE_BIG,
      -MAX_SAFE_BIG,
      MAX_SAFE_BIG + 1n,
      -(MAX_SAFE_BIG + 1n),
      MAX_SAFE_BIG / 10n,
      MAX_SAFE_BIG / 10n + 1n,
      -(MAX_SAFE_BIG / 10n + 1n),
      INT64_MAX,
      INT64_MIN,
    ),
    fc.bigInt({ min: -1_000_000n, max: 1_000_000n }),
    fc.bigInt({ min: -MAX_SAFE_BIG, max: MAX_SAFE_BIG }),
  );

  const anyDecVal: fc.Arbitrary<DecimalValue> = fc.oneof(
    { weight: 1, arbitrary: fc.constant<DecimalValue>(null) },
    { weight: 1, arbitrary: fc.constantFrom<DecimalValue>("NaN", "Infinity", "-Infinity") },
    { weight: 6, arbitrary: fc.tuple(edgeCoeff, fc.integer({ min: 0, max: 18 })) },
  );

  it.each(SEEDS)(
    "scales-form and scale-form decimal constants produce identical results & scales across +, -, *, /, %, and all 6 comparisons (seed %i)",
    (seed) => {
      fc.assert(
        fc.property(
          fc.array(anyDecVal, { minLength: 1, maxLength: 12 }),
          anyDecVal,
          fc.boolean(),
          fc.boolean(),
          fc.boolean(),
          (colVals, litVal, forceUniformCol, constOnLeft, useSelection) => {
            const colScale = forceUniformCol ? uniformScaleOf(colVals) : null;
            const colTiers = tierChoices(colVals);
            const litTiers = tierChoices([litVal]);
            const colTier = colTiers[0] ?? "int128";
            const litTier = litTiers[0] ?? "int128";

            const colVec = decimals(DEC, colVals, colTier, colScale);
            const litScaleForm = makeConstLiteral(litVal, litTier, true);
            const litScalesForm = makeConstLiteral(litVal, litTier, false);

            // Confirm test actually exercises both forms when finite.
            if (Array.isArray(litVal)) {
              expect((litScaleForm.data as DecimalData).scale).toBe(litVal[1]);
              expect((litScalesForm.data as DecimalData).scale).toBeNull();
              expect((litScalesForm.data as DecimalData).scales?.[0]).toBe(litVal[1]);
            }

            const sel: Selection | null =
              useSelection && colVals.length >= 2
                ? {
                    rows: Uint16Array.from(
                      Array.from({ length: colVals.length }, (_, i) => i).filter(
                        (i) => i % 2 === 0,
                      ),
                    ),
                    count: Math.ceil(colVals.length / 2),
                  }
                : null;
            const batch = batchOf([colVec], sel);

            for (const op of ALL_ARITH) {
              const exprScale = constOnLeft
                ? call(op, DEC, lit(litScaleForm), col(0, DEC))
                : call(op, DEC, col(0, DEC), lit(litScaleForm));
              const exprScales = constOnLeft
                ? call(op, DEC, lit(litScalesForm), col(0, DEC))
                : call(op, DEC, col(0, DEC), lit(litScalesForm));
              expect(
                evalOrError(exprScales, batch),
                `${op} constOnLeft=${String(constOnLeft)}`,
              ).toEqual(evalOrError(exprScale, batch));
            }

            for (const op of CMP_OPS) {
              const exprScale = constOnLeft
                ? cmp(op, lit(litScaleForm), col(0, DEC))
                : cmp(op, col(0, DEC), lit(litScaleForm));
              const exprScales = constOnLeft
                ? cmp(op, lit(litScalesForm), col(0, DEC))
                : cmp(op, col(0, DEC), lit(litScalesForm));
              const activeIndices =
                sel === null
                  ? Array.from({ length: colVals.length }, (_, i) => i)
                  : Array.from(sel.rows.subarray(0, sel.count));
              const expectedCmp = activeIndices.map((idx) =>
                constOnLeft
                  ? refCompare(op, litVal, colVals[idx] ?? null)
                  : refCompare(op, colVals[idx] ?? null, litVal),
              );
              const resScales = evaluate(exprScales, batch);
              const resScale = evaluate(exprScale, batch);
              expect(resScales, `cmp ${op} constOnLeft=${String(constOnLeft)} vs scale`).toEqual(
                resScale,
              );
              expect(resScales, `cmp ${op} constOnLeft=${String(constOnLeft)} vs ref`).toEqual(
                expectedCmp,
              );
            }
          },
        ),
        { seed, numRuns: 200 },
      );
    },
  );

  it("emits uniform safe scale for uniform-column op scales-form constant and preserves -0, scale rules, and MUL > 16383", () => {
    const colVec = decimals(
      DEC,
      [
        [-5n, 1],
        [10n, 1],
        [0n, 1],
      ],
      "safe",
      1,
    );
    const constTwoScale = decimals(DEC, [[200n, 2]], "safe", null); // 2.00 in scales form
    const constZero = decimals(DEC, [[0n, 0]], "safe", null); // 0 in scales form

    // 1.0 + 2.00 -> uniform scale 2, safe tier.
    const compiledAdd = compileFor(call("add", DEC, col(0, DEC), lit(constTwoScale)), [DEC]);
    const addOut = compiledAdd.evaluate(batchOf([colVec]), null) as FlatVector;
    const addData = addOut.data as DecimalData;
    expect(addData.scale).toBe(2);
    expect(addData.scales).toBeNull();
    expect(addData.coefficients.repr).toBe("safe");
    expect([0, 1, 2].map((i) => valueAt(addOut, i))).toEqual([
      [150n, 2],
      [300n, 2],
      [200n, 2],
    ]);

    // 1.50 * 2.0 (scale 2 * scales-form scale 1 -> uniform scale 3).
    const col150 = decimals(DEC, [[150n, 2]], "safe", 2);
    const const20 = decimals(DEC, [[20n, 1]], "safe", null);
    const compiledMul = compileFor(call("mul", DEC, col(0, DEC), lit(const20)), [DEC]);
    const mulOut = compiledMul.evaluate(batchOf([col150]), null) as FlatVector;
    const mulData = mulOut.data as DecimalData;
    expect(mulData.scale).toBe(3);
    expect(mulData.scales).toBeNull();
    expect(mulData.coefficients.repr).toBe("safe");
    expect(valueAt(mulOut, 0)).toEqual([3000n, 3]);

    // (-5) * 0 -> +0 (never -0).
    const compiledZero = compileFor(call("mul", DEC, col(0, DEC), lit(constZero)), [DEC]);
    const zeroOut = compiledZero.evaluate(batchOf([colVec]), null) as FlatVector;
    const zeroData = zeroOut.data as DecimalData;
    expect(zeroData.scale).toBe(1);
    expect(zeroData.coefficients.repr).toBe("safe");
    if (zeroData.coefficients.repr === "safe") {
      expect(Object.is(zeroData.coefficients.values[0], 0)).toBe(true);
    }

    // MUL with scale sum > 16,383 falls back identically for scales-form vs scale-form.
    const hiCol = decimals(DEC, [[12345n, 10_000]], "safe", 10_000);
    const hiLitScales = decimals(DEC, [[6789n, 7_000]], "safe", null);
    const hiLitScale = decimals(DEC, [[6789n, 7_000]], "safe", 7_000);
    expect(evaluate(call("mul", DEC, col(0, DEC), lit(hiLitScales)), batchOf([hiCol]))).toEqual(
      evaluate(call("mul", DEC, col(0, DEC), lit(hiLitScale)), batchOf([hiCol])),
    );

    // Mixed-scale compare where column scaling overflows MAX_SAFE on some rows and succeeds on others.
    const bigColVals: DecimalValue[] = [
      [MAX_SAFE_BIG, 0],
      [-MAX_SAFE_BIG, 0],
      [100n, 0],
      [150n, 0],
      null,
    ];
    const bigCol = decimals(DEC, bigColVals, "safe", 0);
    const litScale2Val: DecimalValue = [15000n, 2]; // 150.00
    const litScale2 = decimals(DEC, [litScale2Val], "safe", null);
    const litScale2Ref = decimals(DEC, [litScale2Val], "safe", 2);
    for (const op of CMP_OPS) {
      const colLeftRef = bigColVals.map((v) => refCompare(op, v, litScale2Val));
      const litLeftRef = bigColVals.map((v) => refCompare(op, litScale2Val, v));
      expect(evaluate(cmp(op, col(0, DEC), lit(litScale2)), batchOf([bigCol]))).toEqual(colLeftRef);
      expect(evaluate(cmp(op, col(0, DEC), lit(litScale2Ref)), batchOf([bigCol]))).toEqual(
        colLeftRef,
      );
      expect(evaluate(cmp(op, lit(litScale2), col(0, DEC)), batchOf([bigCol]))).toEqual(litLeftRef);
      expect(evaluate(cmp(op, lit(litScale2Ref), col(0, DEC)), batchOf([bigCol]))).toEqual(
        litLeftRef,
      );
    }
  });

  it("matches DecimalSumAccumulator and MinMaxAccumulator across scale-form, scales-form, and constant decimals", () => {
    const gids = Int32Array.of(0, 1, 0, 1, 0);
    const flatVals: DecimalValue[] = [[1050n, 2], [2025n, 2], null, [3075n, 2], [-50n, 2]];
    const vecScale = decimals(DEC, flatVals, "safe", 2);
    const vecScales = decimals(DEC, flatVals, "safe", null);
    const constScale = constant(decimals(DEC, [[125n, 2]], "safe", 2), 5);
    const constScales = constant(decimals(DEC, [[125n, 2]], "safe", null), 5);

    for (const fn of ["sum", "avg", "min", "max"] as const) {
      for (const scalar of [true, false]) {
        const run = (vecs: readonly Vector[]): unknown[] => {
          const acc = accumulatorFor(fn, DEC, DEC, UNCHARGED);
          acc.grow(scalar ? 1 : 2);
          for (const v of vecs) acc.update(v, gids, IDENTITY, 5, scalar);
          const out = acc.emit(0, scalar ? 1 : 2);
          const res = Array.from({ length: out.length }, (_, i) => valueAt(out, i));
          acc.close();
          return res;
        };
        expect(run([vecScales, constScales]), `${fn} scalar=${String(scalar)}`).toEqual(
          run([vecScale, constScale]),
        );
      }
    }
  });
});

describe("EXTRACT day-table boundaries, exhaustive 1900-2100 verification, and PGlite parity", () => {
  it("matches civilFromDays for every single day from 1900-01-01 through 2100-12-31 (73,414 days) and never emits -0", () => {
    const startDay = daysFromCivil(1900, 1, 1);
    const endDay = daysFromCivil(2100, 12, 31);
    expect(startDay).toBe(-36_524);
    expect(endDay).toBe(36_889);
    expect(endDay - startDay + 1).toBe(73_414);

    const fields = ["year", "month", "day", "quarter", "dow", "isodow"] as const;
    const compiledByField = fields.map((f) =>
      compileFor(call("extract", DEC, lit(texts([f])), col(0, DATE)), [DATE], { slots: [] }, 2048),
    );

    const chunk = 2048;
    const dayBuf = new Int32Array(chunk);
    for (let d = startDay; d <= endDay; d += chunk) {
      const len = Math.min(chunk, endDay - d + 1);
      for (let i = 0; i < len; i++) dayBuf[i] = d + i;
      const dateVec: FlatVector = {
        form: "flat",
        type: DATE,
        length: len,
        validity: null,
        data: { layout: "i32", values: dayBuf },
      };
      const batch = batchOf([dateVec]);
      const outs = compiledByField.map((c) => c.evaluate(batch, null) as FlatVector);
      const arrs = outs.map(
        (o) => ((o.data as DecimalData).coefficients as { values: Float64Array }).values,
      );
      for (let i = 0; i < len; i++) {
        const day = d + i;
        const [y, m, dom] = civilFromDays(day);
        const q = Math.floor((m - 1) / 3) + 1;
        const dow = (((day + 6) % 7) + 7) % 7;
        const isodow = dow === 0 ? 7 : dow;
        if (
          arrs[0]?.[i] !== y ||
          arrs[1]?.[i] !== m ||
          arrs[2]?.[i] !== dom ||
          arrs[3]?.[i] !== q ||
          !Object.is(arrs[4]?.[i], dow) ||
          arrs[5]?.[i] !== isodow
        ) {
          throw new Error(
            `Mismatch at day ${String(day)}: got [${String(arrs[0]?.[i])}, ${String(arrs[1]?.[i])}, ${String(arrs[2]?.[i])}, q=${String(arrs[3]?.[i])}, dow=${String(arrs[4]?.[i])}, isodow=${String(arrs[5]?.[i])}], expected [${String(y)}, ${String(m)}, ${String(dom)}, q=${String(q)}, dow=${String(dow)}, isodow=${String(isodow)}]`,
          );
        }
      }
    }
  });

  it("floors negative timestamps to whole days at microsecond boundaries around 1900, 1970, 2000, and 2100", () => {
    const tsCases: Array<readonly [number, number, number, number, number]> = [
      // [micros, year, month, day, quarter]
      [-36_524 * 86_400_000_000 - 1, 1899, 12, 31, 4],
      [-36_524 * 86_400_000_000, 1900, 1, 1, 1],
      [-10_957 * 86_400_000_000 - 1, 1969, 12, 31, 4],
      [-10_957 * 86_400_000_000, 1970, 1, 1, 1],
      [-86_400_000_001, 1999, 12, 30, 4],
      [-86_400_000_000, 1999, 12, 31, 4],
      [-1, 1999, 12, 31, 4],
      [0, 2000, 1, 1, 1],
      [36_890 * 86_400_000_000 - 1, 2100, 12, 31, 4],
      [36_890 * 86_400_000_000, 2101, 1, 1, 1],
    ];
    const tsVec = numbers(
      TS,
      tsCases.map((c) => c[0]),
    );
    const batch = batchOf([tsVec]);
    expect(evaluate(call("extract", DEC, lit(texts(["year"])), col(0, TS)), batch)).toEqual(
      tsCases.map((c) => [BigInt(c[1]), 0]),
    );
    expect(evaluate(call("extract", DEC, lit(texts(["month"])), col(0, TS)), batch)).toEqual(
      tsCases.map((c) => [BigInt(c[2]), 0]),
    );
    expect(evaluate(call("extract", DEC, lit(texts(["day"])), col(0, TS)), batch)).toEqual(
      tsCases.map((c) => [BigInt(c[3]), 0]),
    );
    expect(evaluate(call("extract", DEC, lit(texts(["quarter"])), col(0, TS)), batch)).toEqual(
      tsCases.map((c) => [BigInt(c[4]), 0]),
    );

    // Direct infinity sentinel check for DATE and TIMESTAMP (-Infinity as well as +Infinity).
    const infDates = numbers(DATE, [
      DATE_NEG_INFINITY,
      DATE_POS_INFINITY,
      daysFromCivil(1900, 1, 1),
    ]);
    expect(
      evaluate(call("extract", DEC, lit(texts(["year"])), col(0, DATE)), batchOf([infDates])),
    ).toEqual(["-Infinity", "Infinity", [1900n, 0]]);
    expect(
      evaluate(call("extract", DEC, lit(texts(["month"])), col(0, DATE)), batchOf([infDates])),
    ).toEqual([null, null, [1n, 0]]);

    const infTs = bigints(TS, [TIMESTAMP_NEG_INFINITY, TIMESTAMP_POS_INFINITY, -1n]);
    expect(
      evaluate(call("extract", DEC, lit(texts(["year"])), col(0, TS)), batchOf([infTs])),
    ).toEqual(["-Infinity", "Infinity", [1999n, 0]]);
  });

  describe("PGlite differential on EXTRACT boundary dates and timestamps", () => {
    let pg: PGlite;
    let db: MinnowDatabase;

    beforeAll(async () => {
      pg = new PGlite();
      await pg.exec("SET TIME ZONE 'UTC'");
      db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
      const ddl = `
        CREATE TABLE boundary_dates (
          id INT PRIMARY KEY,
          d DATE,
          ts TIMESTAMP,
          tm TIME
        )
      `;
      await pg.exec(ddl);
      await db.execute(ddl);
      const inserts = `
        INSERT INTO boundary_dates VALUES
          (1,  DATE '1899-12-31', TIMESTAMP '1899-12-31 23:59:59.999999', TIME '00:00:00'),
          (2,  DATE '1900-01-01', TIMESTAMP '1900-01-01 00:00:00.000000', TIME '12:34:56'),
          (3,  DATE '1900-02-28', TIMESTAMP '1900-02-28 23:59:59.999999', TIME '23:59:59.999999'),
          (4,  DATE '1900-03-01', TIMESTAMP '1900-03-01 00:00:00.000000', NULL),
          (5,  DATE '1969-12-31', TIMESTAMP '1969-12-31 23:59:59.999999', TIME '01:02:03'),
          (6,  DATE '1970-01-01', TIMESTAMP '1970-01-01 00:00:00.000000', TIME '04:05:06'),
          (7,  DATE '1999-12-31', TIMESTAMP '1999-12-31 23:59:59.999999', TIME '07:08:09'),
          (8,  DATE '2000-02-29', TIMESTAMP '2000-02-29 12:00:00.000000', TIME '10:11:12'),
          (9,  DATE '2099-12-31', TIMESTAMP '2099-12-31 23:59:59.999999', TIME '13:14:15'),
          (10, DATE '2100-01-01', TIMESTAMP '2100-01-01 00:00:00.000000', TIME '16:17:18'),
          (11, DATE '2100-02-28', TIMESTAMP '2100-02-28 23:59:59.999999', TIME '19:20:21'),
          (12, DATE '2100-03-01', TIMESTAMP '2100-03-01 00:00:00.000000', TIME '22:23:24'),
          (13, DATE '2100-12-31', TIMESTAMP '2100-12-31 23:59:59.999999', TIME '00:00:01'),
          (14, DATE '2101-01-01', TIMESTAMP '2101-01-01 00:00:00.000000', TIME '00:00:02'),
          (15, CAST('0001-12-31 BC' AS DATE), CAST('0001-12-31 23:59:59 BC' AS TIMESTAMP), TIME '00:00:03'),
          (16, CAST('0044-03-15 BC' AS DATE), CAST('0044-03-15 12:00:00 BC' AS TIMESTAMP), TIME '00:00:04'),
          (17, DATE '0001-01-01', TIMESTAMP '0001-01-01 00:00:00', TIME '00:00:05'),
          (18, CAST('infinity' AS DATE), CAST('infinity' AS TIMESTAMP), TIME '00:00:06'),
          (19, CAST('-infinity' AS DATE), CAST('-infinity' AS TIMESTAMP), TIME '00:00:07'),
          (20, NULL, NULL, NULL)
      `;
      await pg.exec(inserts);
      await db.execute(inserts);
    });

    afterAll(async () => {
      await db.close();
      await pg.close();
    });

    it("matches PGlite on year, month, day, quarter, dow, isodow over DATE, TIMESTAMP, and NULLs/infinities/BC", async () => {
      const units = ["year", "month", "day", "quarter", "dow", "isodow"] as const;
      for (const unit of units) {
        const sql = `
          SELECT id,
                 CAST(EXTRACT(${unit} FROM d) AS TEXT) AS ed,
                 CAST(EXTRACT(${unit} FROM ts) AS TEXT) AS ets,
                 CAST(DATE_PART('${unit}', d) AS TEXT) AS pd,
                 CAST(DATE_PART('${unit}', ts) AS TEXT) AS pts
          FROM boundary_dates
          ORDER BY id
        `;
        const pgRows = (await pg.query(sql)).rows;
        const minnowRows = (await db.query(sql)).rows();
        expect(minnowRows, `EXTRACT/DATE_PART ${unit}`).toEqual(pgRows);
      }

      // TIME must continue to work on time-only fields without hitting date/timestamp path.
      const timeSql = `
        SELECT id,
               CAST(EXTRACT(hour FROM tm) AS TEXT) AS h,
               CAST(EXTRACT(minute FROM tm) AS TEXT) AS m
        FROM boundary_dates
        ORDER BY id
      `;
      expect((await db.query(timeSql)).rows()).toEqual((await pg.query(timeSql)).rows);
    });
  });
});

describe("AND/OR flat-bool fast path (3-valued logic, non-0/1 guard, short-circuiting)", () => {
  type Tri = boolean | null;

  function refAnd(vals: readonly Tri[]): Tri {
    let sawNull = false;
    for (const v of vals) {
      if (v === false) return false;
      if (v === null) sawNull = true;
    }
    return sawNull ? null : true;
  }

  function refOr(vals: readonly Tri[]): Tri {
    let sawNull = false;
    for (const v of vals) {
      if (v === true) return true;
      if (v === null) sawNull = true;
    }
    return sawNull ? null : false;
  }

  function rawBoolVector(rawBytes: readonly number[], nulls: readonly boolean[]): FlatVector {
    const anyNull = nulls.some(Boolean);
    const validity = anyNull ? new Uint32Array((rawBytes.length + 31) >>> 5) : null;
    if (validity !== null) {
      for (let i = 0; i < rawBytes.length; i++) {
        if (!nulls[i]) validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
      }
    }
    return {
      form: "flat",
      type: BOOL,
      length: rawBytes.length,
      validity,
      data: { layout: "bool", values: Uint8Array.from(rawBytes) },
    };
  }

  it.each(SEEDS)(
    "matches 3-valued SQL AND/OR across flat (with non-0/1 bytes), nullable, constant, dictionary, and selected inputs (seed %i)",
    (seed) => {
      const byteArb = fc.constantFrom(0, 1, 2, 255);
      const colFormArb = fc.constantFrom("flat", "const", "dict");
      fc.assert(
        fc.property(
          fc.boolean(),
          fc.integer({ min: 1, max: 16 }),
          fc.array(colFormArb, { minLength: 2, maxLength: 4 }),
          fc.boolean(),
          fc.array(fc.tuple(byteArb, fc.boolean()), { minLength: 64, maxLength: 64 }),
          (isAnd, len, forms, useSelection, pool) => {
            const cols: Vector[] = [];
            const logicalCols: Tri[][] = [];
            let cursor = 0;
            for (const form of forms) {
              if (form === "const") {
                const [b, isNull] = pool[cursor++ % pool.length] ?? [0, false];
                const single = rawBoolVector([b], [isNull]);
                cols.push(constant(single, len));
                const tri: Tri = isNull ? null : b === 1;
                logicalCols.push(Array.from({ length: len }, () => tri));
              } else if (form === "dict") {
                const entries = rawBoolVector([0, 1, 2], [false, false, false]);
                const codes: Array<number | null> = [];
                const logical: Tri[] = [];
                for (let r = 0; r < len; r++) {
                  const [b, isNull] = pool[cursor++ % pool.length] ?? [0, false];
                  if (isNull) {
                    codes.push(null);
                    logical.push(null);
                  } else {
                    const code = b === 1 ? 1 : b === 2 ? 2 : 0;
                    codes.push(code);
                    logical.push(code === 1);
                  }
                }
                cols.push(dictionary(entries, codes));
                logicalCols.push(logical);
              } else {
                const rawBytes: number[] = [];
                const nulls: boolean[] = [];
                const logical: Tri[] = [];
                for (let r = 0; r < len; r++) {
                  const [b, isNull] = pool[cursor++ % pool.length] ?? [0, false];
                  rawBytes.push(b);
                  nulls.push(isNull);
                  logical.push(isNull ? null : b === 1);
                }
                cols.push(rawBoolVector(rawBytes, nulls));
                logicalCols.push(logical);
              }
            }

            const sel: Selection | null =
              useSelection && len >= 2
                ? {
                    rows: Uint16Array.from(
                      Array.from({ length: len }, (_, i) => i).filter((i) => i % 2 === 1),
                    ),
                    count: Math.floor(len / 2),
                  }
                : null;
            const activeRows =
              sel === null
                ? Array.from({ length: len }, (_, i) => i)
                : Array.from(sel.rows.subarray(0, sel.count));

            const expr = {
              op: isAnd ? ("and" as const) : ("or" as const),
              args: cols.map((_, idx) => col(idx, BOOL)),
              type: BOOL,
            };
            const actual = evaluate(expr, batchOf(cols, sel));
            const expected = activeRows.map((r) => {
              const rowVals = logicalCols.map((c) => c[r] ?? null);
              return isAnd ? refAnd(rowVals) : refOr(rowVals);
            });
            expect(actual).toEqual(expected);
          },
        ),
        { seed, numRuns: 300 },
      );
    },
  );

  it("treats non-0/1 flat bool bytes as false (=== 1 guard) and short-circuits division by zero in AND/OR", async () => {
    // Non-0/1 guard on dense flat bool without validity and with validity.
    const rawA = rawBoolVector([0, 1, 2, 255], [false, false, false, false]);
    const rawB = rawBoolVector([1, 1, 1, 1], [false, false, false, false]);
    expect(
      evaluate(
        { op: "and", args: [col(0, BOOL), col(1, BOOL)], type: BOOL },
        batchOf([rawA, rawB]),
      ),
    ).toEqual([false, true, false, false]);
    expect(
      evaluate({ op: "or", args: [col(0, BOOL), col(1, BOOL)], type: BOOL }, batchOf([rawA, rawA])),
    ).toEqual([false, true, false, false]);

    // Kernel-level short-circuiting: x <> 0 AND 10 / x > 1 (and x = 0 OR 10 / x > 1).
    const xCol = numbers(I32, [0, 2, null, 5, 0, 20]);
    const zero = lit(numbers(I32, [0]));
    const ten = lit(numbers(I32, [10]));
    const one = lit(numbers(I32, [1]));
    const divExpr = call("div", I32, ten, col(0, I32));

    const andExpr = {
      op: "and" as const,
      args: [cmp("<>", col(0, I32), zero), cmp(">", divExpr, one)],
      type: BOOL,
    };
    expect(evaluate(andExpr, batchOf([xCol]))).toEqual([false, true, null, true, false, false]);

    const orExpr = {
      op: "or" as const,
      args: [cmp("=", col(0, I32), zero), cmp(">", divExpr, one)],
      type: BOOL,
    };
    expect(evaluate(orExpr, batchOf([xCol]))).toEqual([true, true, null, true, true, false]);

    // End-to-end SQL short-circuiting.
    const db = await MinnowDatabase.open({ backend: new MemoryBackend(), durability: "relaxed" });
    try {
      await db.execute("CREATE TABLE sc (id INT PRIMARY KEY, x INT)");
      await db.execute("INSERT INTO sc VALUES (1, 0), (2, 2), (3, NULL), (4, 5), (5, 20)");
      const andRows = (
        await db.query("SELECT id, (x <> 0 AND 10 / x > 1) AS ok FROM sc ORDER BY id")
      ).rows();
      expect(andRows).toEqual([
        { id: 1, ok: false },
        { id: 2, ok: true },
        { id: 3, ok: null },
        { id: 4, ok: true },
        { id: 5, ok: false },
      ]);
      const orRows = (
        await db.query("SELECT id, (x = 0 OR 10 / x > 1) AS ok FROM sc ORDER BY id")
      ).rows();
      expect(orRows).toEqual([
        { id: 1, ok: true },
        { id: 2, ok: true },
        { id: 3, ok: null },
        { id: 4, ok: true },
        { id: 5, ok: false },
      ]);
    } finally {
      await db.close();
    }
  });
});
