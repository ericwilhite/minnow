/**
 * Differential tests for 1.0 text input casts and timestamp[tz] -> time casts against PGlite:
 * text -> bool|int2|int4|int8|float4|float8|numeric|date|time|timestamp|timestamptz|interval|uuid
 * and timestamp/timestamptz -> time (UTC session).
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

describe("1.0 text input casts & timestamp->time vs PGlite", () => {
  let pg: PGlite;
  let db: MinnowDatabase;

  beforeAll(async () => {
    pg = new PGlite();
    await pg.exec("SET TIME ZONE 'UTC'");
    db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 64 * 1024 * 1024,
    });
    const ddl = "CREATE TABLE raw_text (id INTEGER PRIMARY KEY, val TEXT)";
    await pg.exec(ddl);
    await db.execute(ddl);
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
        if (pv === null) expect(mv, `${sql} col ${key}`).toBeNull();
        else expect(asText(mv), `${sql} col ${key}`).toBe(asText(pv));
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

  it("matches PostgreSQL on valid text -> scalar casts across all supported types", async () => {
    await expectSameText(`
      SELECT
        CAST(CAST('true' AS TEXT) AS BOOLEAN) AS b1,
        CAST(CAST('  YES ' AS TEXT) AS BOOLEAN) AS b2,
        CAST(CAST('of' AS TEXT) AS BOOLEAN) AS b3,
        CAST(CAST('0' AS TEXT) AS BOOLEAN) AS b4,
        CAST(CAST(' -32768 ' AS TEXT) AS SMALLINT) AS i2,
        CAST(CAST('2147483647' AS TEXT) AS INTEGER) AS i4,
        CAST(CAST('9223372036854775807' AS TEXT) AS BIGINT) AS i8max,
        CAST(CAST('-9223372036854775808' AS TEXT) AS BIGINT) AS i8min,
        CAST(CAST('1.5' AS TEXT) AS REAL) AS f4,
        CAST(CAST('3.141592653589793' AS TEXT) AS DOUBLE PRECISION) AS f8,
        CAST(CAST('12345.6789' AS TEXT) AS NUMERIC) AS dec1,
        CAST(CAST('123.456' AS TEXT) AS NUMERIC(6, 2)) AS dec2,
        CAST(CAST('NaN' AS TEXT) AS NUMERIC) AS dec_nan,
        CAST(CAST(CAST('2026-08-26' AS TEXT) AS DATE) AS TEXT) AS d1,
        CAST(CAST(CAST('2026-01-02 12:30:00' AS TEXT) AS DATE) AS TEXT) AS d2,
        CAST(CAST(CAST('0044-03-15 BC' AS TEXT) AS DATE) AS TEXT) AS d3,
        CAST(CAST(CAST('infinity' AS TEXT) AS DATE) AS TEXT) AS d4,
        CAST(CAST(CAST('12:34:56.789' AS TEXT) AS TIME) AS TEXT) AS t1,
        CAST(CAST(CAST('24:00:00' AS TEXT) AS TIME) AS TEXT) AS t2,
        CAST(CAST(CAST('2026-01-02 03:04:05.5' AS TEXT) AS TIMESTAMP) AS TEXT) AS ts1,
        CAST(CAST(CAST('2026-01-02 03:04:05+02:00' AS TEXT) AS TIMESTAMPTZ) AS TEXT) AS tstz1,
        CAST(CAST(CAST('1 year 2 mons 3 days 04:05:06' AS TEXT) AS INTERVAL) AS TEXT) AS iv1,
        CAST(CAST(CAST('550e8400-e29b-41d4-a716-446655440000' AS TEXT) AS UUID) AS TEXT) AS u1,
        CAST(CAST(CAST('{550E8400E29B41D4A716446655440000}' AS TEXT) AS UUID) AS TEXT) AS u2
    `);

    // Flexible date/timestamp/tz/interval text forms, 'epoch', IANA zones, ties-to-even, >2^53 µs intervals
    await expectSameText(`
      SELECT
        CAST(CAST(CAST('epoch' AS TEXT) AS DATE) AS TEXT) AS d_epoch,
        CAST(CAST(CAST('epoch' AS TEXT) AS TIMESTAMP) AS TEXT) AS ts_epoch,
        CAST(CAST(CAST('epoch' AS TEXT) AS TIMESTAMPTZ) AS TEXT) AS tstz_epoch,
        CAST(CAST(CAST('20240105' AS TEXT) AS DATE) AS TEXT) AS d_compact,
        CAST(CAST(CAST('Jan 5 2024' AS TEXT) AS DATE) AS TEXT) AS d_mon1,
        CAST(CAST(CAST('January 5, 2024' AS TEXT) AS DATE) AS TEXT) AS d_mon2,
        CAST(CAST(CAST('5 Jan 2024' AS TEXT) AS DATE) AS TEXT) AS d_mon3,
        CAST(CAST(CAST('2024-Jan-05' AS TEXT) AS DATE) AS TEXT) AS d_mon4,
        CAST(CAST(CAST('2024-01-15 12:00:00 America/New_York' AS TEXT) AS TIMESTAMPTZ) AS TEXT) AS tz_est,
        CAST(CAST(CAST('2024-07-15 12:00:00 America/New_York' AS TEXT) AS TIMESTAMPTZ) AS TEXT) AS tz_edt,
        CAST(CAST(CAST('2024-03-10 02:30:00 America/New_York' AS TEXT) AS TIMESTAMPTZ) AS TEXT) AS tz_dst_gap,
        CAST(CAST(CAST('2024-11-03 01:30:00 America/New_York' AS TEXT) AS TIMESTAMPTZ) AS TEXT) AS tz_dst_overlap,
        CAST(CAST(CAST('00:00:00.0000005' AS TEXT) AS TIME) AS TEXT) AS t_tie0,
        CAST(CAST(CAST('00:00:00.0000015' AS TEXT) AS TIME) AS TEXT) AS t_tie1,
        CAST(CAST(CAST('00:00:00.0000025' AS TEXT) AS TIME) AS TEXT) AS t_tie2,
        CAST(CAST(CAST('2024-01-01 00:00:00.0000005' AS TEXT) AS TIMESTAMP) AS TEXT) AS ts_tie0,
        CAST(CAST(CAST('2024-01-01 00:00:00.0000015' AS TEXT) AS TIMESTAMP) AS TEXT) AS ts_tie1,
        CAST(CAST(CAST('1' AS TEXT) AS INTERVAL) AS TEXT) AS iv_bare,
        CAST(CAST(CAST('-2.5' AS TEXT) AS INTERVAL) AS TEXT) AS iv_bare_neg,
        CAST(CAST(CAST('3000000 hours' AS TEXT) AS INTERVAL) AS TEXT) AS iv_big
    `);
  });

  it("matches PostgreSQL on timestamp/timestamptz -> time including pre-2000 and infinity", async () => {
    await expectSameText(`
      SELECT
        CAST(CAST(TIMESTAMP '2026-01-02 13:45:12.345678' AS TIME) AS TEXT) AS t1,
        CAST(CAST(CAST('2026-01-02 13:45:12.345678+00' AS TIMESTAMPTZ) AS TIME) AS TEXT) AS t2,
        CAST(CAST(TIMESTAMP '1999-12-31 23:59:59.5' AS TIME) AS TEXT) AS t3,
        CAST(CAST(CAST('infinity' AS TIMESTAMP) AS TIME) AS TEXT) AS tinf,
        CAST(CAST(CAST('-infinity' AS TIMESTAMPTZ) AS TIME) AS TEXT) AS tninf,
        LOCALTIME IS NOT NULL AS ticking
    `);
  });

  it("matches PostgreSQL error SQLSTATEs for malformed and out-of-range text casts", async () => {
    await expectSameSqlState("SELECT CAST(CAST('maybe' AS TEXT) AS BOOLEAN)", "22P02");
    await expectSameSqlState("SELECT CAST(CAST('abc' AS TEXT) AS INTEGER)", "22P02");
    await expectSameSqlState("SELECT CAST(CAST('40000' AS TEXT) AS SMALLINT)", "22003");
    await expectSameSqlState("SELECT CAST(CAST('3000000000' AS TEXT) AS INTEGER)", "22003");
    await expectSameSqlState(
      "SELECT CAST(CAST('99999999999999999999' AS TEXT) AS BIGINT)",
      "22003",
    );
    await expectSameSqlState(
      "SELECT CAST(CAST('not-a-float' AS TEXT) AS DOUBLE PRECISION)",
      "22P02",
    );
    await expectSameSqlState("SELECT CAST(CAST('1e500' AS TEXT) AS DOUBLE PRECISION)", "22003");
    await expectSameSqlState("SELECT CAST(CAST('1e50' AS TEXT) AS REAL)", "22003");
    await expectSameSqlState("SELECT CAST(CAST('bad' AS TEXT) AS NUMERIC)", "22P02");
    await expectSameSqlState("SELECT CAST(CAST('1000.00' AS TEXT) AS NUMERIC(4, 2))", "22003");
    await expectSameSqlState("SELECT CAST(CAST('bad-date' AS TEXT) AS DATE)", "22007");
    await expectSameSqlState("SELECT CAST(CAST('2026-02-29' AS TEXT) AS DATE)", "22008");
    await expectSameSqlState("SELECT CAST(CAST('notatime' AS TEXT) AS TIME)", "22007");
    await expectSameSqlState("SELECT CAST(CAST('25:00:00' AS TEXT) AS TIME)", "22008");
    await expectSameSqlState("SELECT CAST(CAST('bad-ts' AS TEXT) AS TIMESTAMP)", "22007");
    await expectSameSqlState("SELECT CAST(CAST('bad-iv' AS TEXT) AS INTERVAL)", "22007");
    await expectSameSqlState("SELECT CAST(CAST('not-a-uuid' AS TEXT) AS UUID)", "22P02");
  });

  it.each(seedsFor("text-casts-pglite", [52913]))(
    "matches PGlite over randomized numeric and temporal text casts (seed %i)",
    async (seed) => {
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: -30000, max: 30000 }),
          fc.integer({ min: 1970, max: 2050 }),
          fc.integer({ min: 1, max: 12 }),
          fc.integer({ min: 1, max: 28 }),
          fc.integer({ min: 0, max: 23 }),
          fc.integer({ min: 0, max: 59 }),
          fc.integer({ min: 0, max: 59 }),
          async (n, y, mo, d, h, mi, s) => {
            const ds = `${String(y).padStart(4, "0")}-${String(mo).padStart(2, "0")}-${String(d).padStart(2, "0")}`;
            const ts = `${String(h).padStart(2, "0")}:${String(mi).padStart(2, "0")}:${String(s).padStart(2, "0")}`;
            const ns = String(n);
            const n1000 = String(n * 1000);
            const sql = `
              SELECT
                CAST(CAST('${ns}' AS TEXT) AS SMALLINT) AS i2,
                CAST(CAST('${n1000}' AS TEXT) AS INTEGER) AS i4,
                CAST(CAST('${ns}.25' AS TEXT) AS NUMERIC) AS dec,
                CAST(CAST(CAST('${ds}' AS TEXT) AS DATE) AS TEXT) AS d,
                CAST(CAST(CAST('${ts}' AS TEXT) AS TIME) AS TEXT) AS t,
                CAST(CAST(CAST('${ds} ${ts}' AS TEXT) AS TIMESTAMP) AS TEXT) AS stamp,
                CAST(CAST(CAST('${ds} ${ts}+00' AS TEXT) AS TIMESTAMPTZ) AS TIME)::TEXT AS tztime
            `;
            await expectSameText(sql);
          },
        ),
        { seed, numRuns: 20 },
      );
    },
  );
});
