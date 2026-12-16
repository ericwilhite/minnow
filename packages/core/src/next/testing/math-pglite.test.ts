/**
 * Differential tests for 1.0 mathematical scalar kernels against PGlite (PostgreSQL):
 * abs, sign, floor, ceil/ceiling, trunc, round, sqrt, exp, ln, log (1-arg & 2-arg), log10,
 * power/^, mod, pi, cbrt, div, width_bucket, degrees, radians, trig, gcd, lcm, and STDDEV.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

function sqlStateOf(error: unknown): string | null {
  if (typeof error === "object" && error !== null) {
    if ("sqlState" in error && typeof error.sqlState === "string") return error.sqlState;
    if ("code" in error && typeof error.code === "string") return error.code;
  }
  return null;
}

function asText(value: unknown): string {
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "bigint" || typeof value === "boolean")
    return String(value);
  return JSON.stringify(value);
}

describe("1.0 math kernels vs PGlite", () => {
  let pg: PGlite;
  let db: MinnowDatabase;

  beforeAll(async () => {
    pg = new PGlite();
    await pg.exec("SET TIME ZONE 'UTC'");
    db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 64 * 1024 * 1024,
    });
    const ddl = `
      CREATE TABLE nums (
        id INTEGER PRIMARY KEY,
        i2 SMALLINT,
        i4 INTEGER,
        i8 BIGINT,
        f4 REAL,
        f8 DOUBLE PRECISION,
        dec NUMERIC
      )
    `;
    await pg.exec(ddl);
    await db.execute(ddl);
    const ins = `
      INSERT INTO nums (id, i2, i4, i8, f4, f8, dec) VALUES
        (1, -5, -10, -100000000000, -2.5, -2.5, -2.5),
        (2, 0, 0, 0, 0.0, 0.0, 0.00),
        (3, 7, 16, 9007199254740993, 3.5, 3.5, 3.5),
        (4, 12, 27, 42, 10.25, 10.25, 10.25),
        (5, 2, 2, 2, 2.5, 2.5, 2.5),
        (6, -3, -3, -3, -3.5, -3.5, -3.5),
        (7, NULL, NULL, NULL, NULL, NULL, NULL)
    `;
    await pg.exec(ins);
    await db.execute(ins);
  });

  afterAll(async () => {
    await db.close();
    await pg.close();
  });

  async function expectSameText(sql: string): Promise<void> {
    const [pgRes, mRes] = await Promise.all([pg.query(sql), db.query(sql)]);
    const mRows = mRes.rows();
    expect(mRows.length).toBe(pgRes.rows.length);
    for (let i = 0; i < mRows.length; i++) {
      const mRow = mRows[i] as Record<string, unknown>;
      const pRow = pgRes.rows[i] as Record<string, unknown>;
      for (const key of Object.keys(pRow)) {
        const mv = mRow[key];
        const pv = pRow[key];
        if (pv === null) {
          expect(mv, `${sql} row ${String(i)} col ${key}`).toBeNull();
        } else {
          expect(asText(mv), `${sql} row ${String(i)} col ${key}`).toBe(asText(pv));
        }
      }
    }
  }

  async function expectSameFloat(sql: string, tol = 1e-12): Promise<void> {
    const [pgRes, mRes] = await Promise.all([pg.query(sql), db.query(sql)]);
    const mRows = mRes.rows();
    expect(mRows.length).toBe(pgRes.rows.length);
    for (let i = 0; i < mRows.length; i++) {
      const mRow = mRows[i] as Record<string, unknown>;
      const pRow = pgRes.rows[i] as Record<string, unknown>;
      for (const key of Object.keys(pRow)) {
        const mv = mRow[key];
        const pv = pRow[key];
        if (pv === null) {
          expect(mv).toBeNull();
        } else {
          const mn = Number(mv);
          const pn = Number(pv);
          if (Number.isNaN(pn)) expect(Number.isNaN(mn)).toBe(true);
          else if (!Number.isFinite(pn)) expect(mn).toBe(pn);
          else
            expect(Math.abs(mn - pn), `${sql} row ${String(i)} col ${key}`).toBeLessThanOrEqual(
              tol * Math.max(1, Math.abs(pn)),
            );
        }
      }
    }
  }

  async function expectSameSqlState(sql: string, expectedState: string): Promise<void> {
    let pgCode: string | null = null;
    try {
      await pg.query(sql);
    } catch (e) {
      pgCode = sqlStateOf(e);
    }
    let mCode: string | null = null;
    try {
      await db.query(sql);
    } catch (e) {
      mCode = sqlStateOf(e);
    }
    expect(pgCode, `PGlite SQLSTATE for: ${sql}`).toBe(expectedState);
    expect(mCode, `Minnow SQLSTATE for: ${sql}`).toBe(expectedState);
  }

  it("matches PostgreSQL on abs, sign, floor, ceil, trunc, round across types", async () => {
    await expectSameText(`
      SELECT
        id,
        CAST(ABS(i2) AS TEXT) AS ai2,
        CAST(ABS(i4) AS TEXT) AS ai4,
        CAST(ABS(i8) AS TEXT) AS ai8,
        CAST(ABS(f4) AS TEXT) AS af4,
        CAST(ABS(f8) AS TEXT) AS af8,
        CAST(ABS(dec) AS TEXT) AS adec,
        CAST(SIGN(f8) AS TEXT) AS sf8,
        CAST(SIGN(dec) AS TEXT) AS sdec,
        CAST(FLOOR(f8) AS TEXT) AS flf8,
        CAST(FLOOR(dec) AS TEXT) AS fldec,
        CAST(CEIL(f8) AS TEXT) AS clf8,
        CAST(CEILING(dec) AS TEXT) AS cldec,
        CAST(ROUND(f8) AS TEXT) AS rf8,
        CAST(ROUND(dec) AS TEXT) AS rdec,
        CAST(ROUND(dec, 1) AS TEXT) AS rdec1,
        CAST(TRUNC(f8) AS TEXT) AS tf8,
        CAST(TRUNC(dec) AS TEXT) AS tdec,
        CAST(TRUNC(dec, 1) AS TEXT) AS tdec1
      FROM nums ORDER BY id
    `);
  });

  it("matches PostgreSQL on sqrt, exp, ln, log, log10, power, mod, div, cbrt, width_bucket, trig, gcd, lcm", async () => {
    await expectSameFloat(`
      SELECT
        id,
        SQRT(ABS(f8)) AS sqf8,
        EXP(1) AS e1,
        LN(ABS(f8) + 1) AS ln1,
        LOG(ABS(f8) + 1) AS lg1,
        LOG10(1000) AS lg10,
        POWER(2, 3) AS p23,
        2 ^ 10 AS kib,
        2 ^ 3 ^ 2 AS left_assoc,
        PI() AS pi_val,
        CBRT(27) AS cb,
        DEGREES(PI()) AS deg,
        RADIANS(180) AS rad,
        SIN(RADIANS(90)) AS s90,
        COS(0) AS c0,
        TAN(0) AS t0,
        ASIN(0.5) AS as05,
        ACOS(0.5) AS ac05,
        ATAN(1) AS at1,
        ATAN2(1, 1) AS at2
      FROM nums ORDER BY id
    `);

    await expectSameText(`
      SELECT
        id,
        CAST(SQRT(ABS(dec)) AS TEXT) AS sqd,
        CAST(EXP(CAST(1 AS NUMERIC)) AS TEXT) AS ed,
        CAST(LN(ABS(dec) + 1) AS TEXT) AS lnd,
        CAST(LOG(CAST(100 AS NUMERIC)) AS TEXT) AS lgd,
        CAST(LOG(2, 8) AS TEXT) AS lg28,
        CAST(POWER(CAST(2 AS NUMERIC), CAST(3 AS NUMERIC)) AS TEXT) AS pd,
        CAST(DIV(CAST(10 AS NUMERIC), 3) AS TEXT) AS divpos,
        CAST(DIV(CAST(-10 AS NUMERIC), 3) AS TEXT) AS divneg,
        CAST(MOD(i4, 4) AS TEXT) AS mi4,
        CAST(MOD(dec, CAST(2 AS NUMERIC)) AS TEXT) AS mdec,
        CAST(WIDTH_BUCKET(f8, -5, 15, 4) AS TEXT) AS wbf,
        CAST(WIDTH_BUCKET(dec, CAST(-5 AS NUMERIC), CAST(15 AS NUMERIC), 4) AS TEXT) AS wbd,
        CAST(GCD(48, 18) AS TEXT) AS g,
        CAST(LCM(12, 18) AS TEXT) AS l
      FROM nums ORDER BY id
    `);
  });

  it("matches PostgreSQL on STDDEV_POP, STDDEV_SAMP, and STDDEV", async () => {
    await expectSameFloat(`
      SELECT
        STDDEV_POP(f8) AS spop,
        STDDEV_SAMP(f8) AS ssamp,
        STDDEV(f8) AS sdef
      FROM nums
    `);
  });

  it("matches PostgreSQL error SQLSTATEs for domain and range violations", async () => {
    await expectSameSqlState("SELECT ABS(CAST(-32768 AS SMALLINT))", "22003");
    await expectSameSqlState("SELECT ABS(CAST(-2147483648 AS INTEGER))", "22003");
    await expectSameSqlState("SELECT ABS(CAST(-9223372036854775808 AS BIGINT))", "22003");
    await expectSameSqlState("SELECT SQRT(CAST(-1 AS DOUBLE PRECISION))", "2201F");
    await expectSameSqlState("SELECT SQRT(CAST(-1 AS NUMERIC))", "2201F");
    await expectSameSqlState("SELECT LN(CAST(0 AS DOUBLE PRECISION))", "2201E");
    await expectSameSqlState("SELECT LN(CAST(-1 AS NUMERIC))", "2201E");
    await expectSameSqlState("SELECT LOG(CAST(0 AS DOUBLE PRECISION))", "2201E");
    await expectSameSqlState("SELECT LOG(CAST(1 AS NUMERIC), CAST(10 AS NUMERIC))", "22012");
    await expectSameSqlState(
      "SELECT POWER(CAST(0 AS DOUBLE PRECISION), CAST(-1 AS DOUBLE PRECISION))",
      "2201F",
    );
    await expectSameSqlState(
      "SELECT POWER(CAST(-2 AS DOUBLE PRECISION), CAST(0.5 AS DOUBLE PRECISION))",
      "2201F",
    );
    await expectSameSqlState("SELECT EXP(CAST(1000 AS DOUBLE PRECISION))", "22003");
    await expectSameSqlState("SELECT EXP(CAST(-1000 AS DOUBLE PRECISION))", "22003");
    await expectSameSqlState("SELECT ASIN(CAST(2 AS DOUBLE PRECISION))", "22003");
    await expectSameSqlState("SELECT DIV(CAST(10 AS NUMERIC), CAST(0 AS NUMERIC))", "22012");
    await expectSameSqlState("SELECT WIDTH_BUCKET(5.0, 0.0, 10.0, 0)", "2201G");
    await expectSameSqlState("SELECT WIDTH_BUCKET(5.0, 10.0, 10.0, 5)", "2201G");
    await expectSameSqlState("SELECT DEGREES(CAST(1e308 AS DOUBLE PRECISION))", "22003");
    await expectSameSqlState("SELECT RADIANS(CAST(1e-322 AS DOUBLE PRECISION))", "22003");
    await expectSameSqlState(
      "SELECT POWER(CAST('-infinity' AS DOUBLE PRECISION), CAST(0.5 AS DOUBLE PRECISION))",
      "2201F",
    );
    await expectSameSqlState("SELECT EXP(CAST(6000.0 AS NUMERIC))", "22003");
    await expectSameSqlState(
      "SELECT POWER(CAST(10.0 AS NUMERIC), CAST(2700.5 AS NUMERIC))",
      "22003",
    );
    await expectSameSqlState(
      "SELECT POWER(CAST(1.5 AS NUMERIC), CAST(34000.5 AS NUMERIC))",
      "22003",
    );
    await expectSameSqlState(
      "SELECT POWER(CAST(10.0 AS NUMERIC), CAST(131072 AS NUMERIC))",
      "22003",
    );
    await expectSameSqlState(
      "SELECT POWER(CAST('-Infinity' AS NUMERIC), CAST(0.5 AS NUMERIC))",
      "2201F",
    );
  });

  it("matches PostgreSQL on large-magnitude numeric transcendentals, log scales, infinite power, and float radians/degrees", async () => {
    await expectSameText(`
      SELECT
        CAST(POWER(CAST(1.5 AS NUMERIC), CAST(100 AS NUMERIC)) AS TEXT) AS p1,
        CAST(POWER(CAST(1.5 AS NUMERIC), CAST(300 AS NUMERIC)) AS TEXT) AS p1_300,
        CAST(POWER(CAST(9.99 AS NUMERIC), CAST(99 AS NUMERIC)) AS TEXT) AS p_999,
        CAST(POWER(CAST(0.79104 AS NUMERIC), CAST(-233 AS NUMERIC)) AS TEXT) AS p_neg_dec,
        CAST(POWER(CAST(0.5 AS NUMERIC), CAST(-100 AS NUMERIC)) AS TEXT) AS p_half_m100,
        CAST(POWER(CAST(0.25 AS NUMERIC), CAST(-60 AS NUMERIC)) AS TEXT) AS p_qtr_m60,
        CAST(POWER(CAST(0.9 AS NUMERIC), CAST(-2000 AS NUMERIC)) AS TEXT) AS p_09_m2000,
        CAST(POWER(CAST(-0.5 AS NUMERIC), CAST(-101 AS NUMERIC)) AS TEXT) AS p_mhalf_m101,
        CAST(POWER(CAST(0.5 AS NUMERIC), CAST(-1000 AS NUMERIC)) AS TEXT) AS p_half_m1000,
        CAST(POWER(CAST(1.01 AS NUMERIC), CAST(5000 AS NUMERIC)) AS TEXT) AS p2,
        CAST(POWER(CAST(1.0000000001 AS NUMERIC), CAST(3000000000 AS NUMERIC)) AS TEXT) AS p_bigexp,
        CAST(POWER(CAST(3 AS NUMERIC), CAST(40.5 AS NUMERIC)) AS TEXT) AS p3,
        CAST(POWER(CAST(0.5 AS NUMERIC), CAST(100 AS NUMERIC)) AS TEXT) AS p4,
        CAST(POWER(CAST(0 AS NUMERIC), CAST(2 AS NUMERIC)) AS TEXT) AS p5,
        CAST(POWER(CAST(1 AS NUMERIC), CAST('Infinity' AS NUMERIC)) AS TEXT) AS p1inf,
        CAST(POWER(CAST('Infinity' AS NUMERIC), CAST(0 AS NUMERIC)) AS TEXT) AS pinf0,
        CAST(POWER(CAST(-1 AS NUMERIC), CAST('Infinity' AS NUMERIC)) AS TEXT) AS pm1inf,
        CAST(POWER(CAST(-2 AS NUMERIC), CAST('Infinity' AS NUMERIC)) AS TEXT) AS pm2inf,
        CAST(POWER(CAST(-2 AS NUMERIC), CAST('-Infinity' AS NUMERIC)) AS TEXT) AS pm2ninf,
        CAST(POWER(CAST(-0.5 AS NUMERIC), CAST('Infinity' AS NUMERIC)) AS TEXT) AS pmhinf,
        CAST(POWER(CAST(-0.5 AS NUMERIC), CAST('-Infinity' AS NUMERIC)) AS TEXT) AS pmhninf,
        CAST(POWER(CAST('-Infinity' AS NUMERIC), CAST(2 AS NUMERIC)) AS TEXT) AS pninf2,
        CAST(POWER(CAST('-Infinity' AS NUMERIC), CAST(3 AS NUMERIC)) AS TEXT) AS pninf3,
        CAST(POWER(CAST('-Infinity' AS NUMERIC), CAST(-2 AS NUMERIC)) AS TEXT) AS pninfm2,
        CAST(LN(CAST(0.941 AS NUMERIC)) AS TEXT) AS l0941,
        CAST(LN(CAST(0.999 AS NUMERIC)) AS TEXT) AS l0999,
        CAST(LN(CAST(1.001 AS NUMERIC)) AS TEXT) AS l1001,
        CAST(LN(CAST(22026.47 AS NUMERIC)) AS TEXT) AS l_bound,
        CAST(LN(CAST(1e100 AS NUMERIC)) AS TEXT) AS l1,
        CAST(LN(CAST(1.0001 AS NUMERIC)) AS TEXT) AS l2,
        CAST(LOG10(CAST(465262.3 AS NUMERIC)) AS TEXT) AS lg10a,
        CAST(LOG10(CAST(0.941 AS NUMERIC)) AS TEXT) AS lg10b,
        CAST(LOG10(CAST(22026.47 AS NUMERIC)) AS TEXT) AS lg10_bound,
        CAST(LOG(CAST(1e100 AS NUMERIC)) AS TEXT) AS g1,
        CAST(LOG(CAST(2 AS NUMERIC), CAST(1e100 AS NUMERIC)) AS TEXT) AS g2,
        CAST(LOG(CAST(0.7937 AS NUMERIC), CAST(75.1623 AS NUMERIC)) AS TEXT) AS g3,
        CAST(LOG(CAST(2.5 AS NUMERIC), CAST(22026.47 AS NUMERIC)) AS TEXT) AS g_bound1,
        CAST(LOG(CAST(22026.47 AS NUMERIC), CAST(7 AS NUMERIC)) AS TEXT) AS g_bound2,
        CAST(LOG(CAST(1 AS NUMERIC), CAST('Infinity' AS NUMERIC)) AS TEXT) AS g_1_inf,
        CAST(LOG(CAST(0.5 AS NUMERIC), CAST('Infinity' AS NUMERIC)) AS TEXT) AS g_half_inf,
        CAST(POWER(CAST(10.0 AS NUMERIC), CAST(-1000.301031 AS NUMERIC)) AS TEXT) AS p_cliff_pos,
        CAST(POWER(CAST(10.0 AS NUMERIC), CAST(-1000.301032 AS NUMERIC)) AS TEXT) AS p_cliff_zero,
        CAST(POWER(1.0 - 1e-303, 2304e303) AS TEXT) AS p_tiny_zero,
        CAST(POWER(1.0 - 1e-303, 2302e303) AS TEXT) AS p_tiny_pos,
        CAST(EXP(CAST('12.00000000000000000000' AS NUMERIC)) AS TEXT) AS e1,
        CAST(EXP(CAST(-5000 AS NUMERIC)) AS TEXT) AS e2,
        CAST(POWER(CAST(-1 AS DOUBLE PRECISION), CAST('infinity' AS DOUBLE PRECISION)) AS TEXT) AS pinf,
        CAST(POWER(CAST(-1 AS DOUBLE PRECISION), CAST('-infinity' AS DOUBLE PRECISION)) AS TEXT) AS pninf,
        CAST(RADIANS(CAST(1e308 AS DOUBLE PRECISION)) AS TEXT) AS rad_big,
        CAST(DEGREES(CAST(1e306 AS DOUBLE PRECISION)) AS TEXT) AS deg_big,
        CAST(RADIANS(CAST(3 AS DOUBLE PRECISION)) AS TEXT) AS rad_3
    `);

    // Large integer exponents run fast and accurately via exponentiation by squaring.
    // Measure Minnow's own execution time separately from PGlite Wasm's reference query.
    const bigPowerSql =
      "WITH p AS (SELECT CAST(POWER(CAST(1.5 AS NUMERIC), CAST(200000 AS NUMERIC)) AS TEXT) AS s) SELECT LENGTH(s) AS len, LEFT(s, 20) AS head, RIGHT(s, 20) AS tail FROM p";
    const start = performance.now();
    const res = await db.query(
      "SELECT LENGTH(CAST(POWER(CAST(10.0 AS NUMERIC), CAST(50000 AS NUMERIC)) AS TEXT)) AS len",
    );
    expect(res.rows()).toEqual([{ len: 50003 }]);
    const bigPower = await db.query(bigPowerSql);
    expect(performance.now() - start).toBeLessThan(2000);
    const pgBigPower = await pg.query<Record<string, unknown>>(bigPowerSql);
    expect(bigPower.rows().map((row) => Object.values(row).map(asText))).toEqual(
      pgBigPower.rows.map((row) => Object.values(row).map(asText)),
    );
  });

  it.each(seedsFor("math-pglite-power-int", [314159]))(
    "matches PGlite on randomized numeric power(decimal, integer in [-400, 400]) (seed %i)",
    async (seed) => {
      await fc.assert(
        fc.asyncProperty(
          fc.boolean(),
          fc.integer({ min: 1, max: 99999 }),
          fc.integer({ min: 0, max: 5 }),
          fc.integer({ min: -400, max: 400 }),
          async (neg, mantissa, scale, exp) => {
            const raw = String(mantissa).padStart(scale + 1, "0");
            const dec =
              scale === 0
                ? raw
                : `${raw.slice(0, raw.length - scale)}.${raw.slice(raw.length - scale)}`;
            const base = neg ? `-${dec}` : dec;
            const sql = `SELECT CAST(POWER(CAST(${base} AS NUMERIC), CAST(${String(exp)} AS NUMERIC)) AS TEXT) AS v`;
            await expectSameText(sql);
          },
        ),
        { seed, numRuns: 60 },
      );
    },
  );

  it.each(seedsFor("math-pglite", [19421]))(
    "matches PGlite over randomized numeric and float inputs (seed %i)",
    async (seed) => {
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: -5000, max: 5000 }),
          fc.integer({ min: -3, max: 3 }),
          async (n, d) => {
            const xs = String(n / 100);
            const xPos = String(Math.abs(n / 100) + 0.01);
            const ds = String(d);
            const sql = `
              SELECT
                CAST(ABS(CAST(${xs} AS DOUBLE PRECISION)) AS TEXT) AS af,
                CAST(FLOOR(CAST(${xs} AS DOUBLE PRECISION)) AS TEXT) AS flf,
                CAST(CEIL(CAST(${xs} AS DOUBLE PRECISION)) AS TEXT) AS clf,
                CAST(ROUND(CAST(${xs} AS DOUBLE PRECISION)) AS TEXT) AS rf,
                CAST(TRUNC(CAST(${xs} AS DOUBLE PRECISION)) AS TEXT) AS tf,
                CAST(SIGN(CAST(${xs} AS DOUBLE PRECISION)) AS TEXT) AS sf,
                CAST(ABS(CAST(${xs} AS NUMERIC)) AS TEXT) AS an,
                CAST(FLOOR(CAST(${xs} AS NUMERIC)) AS TEXT) AS fln,
                CAST(CEIL(CAST(${xs} AS NUMERIC)) AS TEXT) AS cln,
                CAST(ROUND(CAST(${xs} AS NUMERIC)) AS TEXT) AS rn,
                CAST(TRUNC(CAST(${xs} AS NUMERIC), ${ds}) AS TEXT) AS tn,
                CAST(SQRT(CAST(${xPos} AS NUMERIC)) AS TEXT) AS sqn,
                CAST(LN(CAST(${xPos} AS NUMERIC)) AS TEXT) AS lnn,
                CAST(LOG10(CAST(${xPos} AS NUMERIC)) AS TEXT) AS lg10n
            `;
            await expectSameText(sql);
          },
        ),
        { seed, numRuns: 25 },
      );
    },
  );
});
