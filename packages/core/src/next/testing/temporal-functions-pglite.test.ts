/**
 * Differential tests for 1.0 temporal/calendar kernels against PGlite (UTC session):
 * EXTRACT/DATE_PART (date, time, timestamp, timestamptz, interval), date ± int4,
 * MAKE_DATE, MAKE_TIMESTAMP, AGE, DATE_TRUNC(text, interval), DATE_ADD, DATE_SUBTRACT, TO_CHAR,
 * TO_DATE, TO_TIMESTAMP.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { asText, sqlStateOf } from "./sql-assert.test-support.js";

describe("1.0 temporal & calendar kernels vs PGlite", () => {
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
      CREATE TABLE events (
        id INTEGER PRIMARY KEY,
        d DATE,
        t TIME,
        ts TIMESTAMP,
        tstz TIMESTAMPTZ,
        iv INTERVAL
      )
    `;
    await pg.exec(ddl);
    await db.execute(ddl);
    const ins = `
      INSERT INTO events (id, d, t, ts, tstz, iv) VALUES
        (1, DATE '2026-01-02', TIME '13:45:12.345678', TIMESTAMP '2026-01-02 13:45:12.345678', CAST('2026-01-02 13:45:12.345678+00' AS TIMESTAMPTZ), INTERVAL '1 year 5 months 3 days 4 hours 50 minutes'),
        (2, DATE '2024-02-29', TIME '00:00:00', TIMESTAMP '2024-02-29 00:00:00', CAST('2024-02-29 00:00:00+00' AS TIMESTAMPTZ), INTERVAL '-2 days -3 hours -40 minutes'),
        (3, DATE '2000-01-01', TIME '23:59:59.5', TIMESTAMP '1999-12-31 23:59:59.5', CAST('1999-12-31 23:59:59.5+00' AS TIMESTAMPTZ), INTERVAL '0 seconds'),
        (4, NULL, NULL, NULL, NULL, NULL)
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
        if (pv === null) expect(mv, `${sql} row ${String(i)} col ${key}`).toBeNull();
        else expect(asText(mv), `${sql} row ${String(i)} col ${key}`).toBe(asText(pv));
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

  it("matches PostgreSQL on EXTRACT and DATE_PART over date, time, timestamp, timestamptz", async () => {
    await expectSameText(`
      SELECT
        id,
        CAST(EXTRACT(YEAR FROM d) AS TEXT) AS dy,
        CAST(EXTRACT(MONTH FROM d) AS TEXT) AS dmo,
        CAST(EXTRACT(DAY FROM d) AS TEXT) AS dd,
        CAST(EXTRACT(DOW FROM d) AS TEXT) AS ddow,
        CAST(EXTRACT(ISODOW FROM d) AS TEXT) AS disodow,
        CAST(EXTRACT(DOY FROM d) AS TEXT) AS ddoy,
        CAST(EXTRACT(WEEK FROM d) AS TEXT) AS dwk,
        CAST(EXTRACT(ISOYEAR FROM d) AS TEXT) AS disoy,
        CAST(EXTRACT(QUARTER FROM d) AS TEXT) AS dq,
        CAST(EXTRACT(DECADE FROM d) AS TEXT) AS ddec,
        CAST(EXTRACT(CENTURY FROM d) AS TEXT) AS dcen,
        CAST(EXTRACT(MILLENNIUM FROM d) AS TEXT) AS dmil,
        CAST(EXTRACT(EPOCH FROM d) AS TEXT) AS dep,
        CAST(EXTRACT(JULIAN FROM d) AS TEXT) AS djul,
        CAST(EXTRACT(HOUR FROM t) AS TEXT) AS th,
        CAST(EXTRACT(MINUTE FROM t) AS TEXT) AS tmi,
        CAST(EXTRACT(SECOND FROM t) AS TEXT) AS ts_sec,
        CAST(EXTRACT(MILLISECONDS FROM t) AS TEXT) AS tms,
        CAST(EXTRACT(MICROSECONDS FROM t) AS TEXT) AS tus,
        CAST(EXTRACT(EPOCH FROM t) AS TEXT) AS tep,
        CAST(EXTRACT(YEAR FROM ts) AS TEXT) AS tsy,
        CAST(EXTRACT(EPOCH FROM ts) AS TEXT) AS tsep,
        CAST(EXTRACT(TIMEZONE FROM tstz) AS TEXT) AS tz,
        CAST(DATE_PART('year', tstz) AS TEXT) AS dpy,
        CAST(DATE_PART('doy', tstz) AS TEXT) AS dpdoy,
        CAST(DATE_PART('hour', t) AS TEXT) AS dph
      FROM events ORDER BY id
    `);

    // BC and infinity EXTRACT parity (including decade, century, millennium, timezone, julian)
    await expectSameText(`
      SELECT
        CAST(EXTRACT(YEAR FROM CAST('0001-01-01 BC' AS DATE)) AS TEXT) AS bc_y,
        CAST(EXTRACT(DECADE FROM CAST('0001-01-01 BC' AS DATE)) AS TEXT) AS bc_dec1,
        CAST(EXTRACT(DECADE FROM CAST('0002-01-01 BC' AS DATE)) AS TEXT) AS bc_dec2,
        CAST(EXTRACT(DECADE FROM CAST('0100-01-01 BC' AS DATE)) AS TEXT) AS bc_dec100,
        CAST(EXTRACT(DECADE FROM CAST('0002-01-01 00:00:00 BC' AS TIMESTAMP)) AS TEXT) AS bc_ts_dec2,
        CAST(EXTRACT(CENTURY FROM CAST('0001-01-01 BC' AS DATE)) AS TEXT) AS bc_c1,
        CAST(EXTRACT(CENTURY FROM CAST('0100-01-01 BC' AS DATE)) AS TEXT) AS bc_c100,
        CAST(EXTRACT(CENTURY FROM CAST('0101-01-01 BC' AS DATE)) AS TEXT) AS bc_c101,
        CAST(EXTRACT(MILLENNIUM FROM CAST('0001-01-01 BC' AS DATE)) AS TEXT) AS bc_m1,
        CAST(EXTRACT(MILLENNIUM FROM CAST('1000-01-01 BC' AS DATE)) AS TEXT) AS bc_m1000,
        CAST(EXTRACT(MILLENNIUM FROM CAST('1001-01-01 BC' AS DATE)) AS TEXT) AS bc_m1001,
        CAST(EXTRACT(CENTURY FROM DATE '2000-01-01') AS TEXT) AS c2000,
        CAST(EXTRACT(CENTURY FROM DATE '2001-01-01') AS TEXT) AS c2001,
        CAST(EXTRACT(YEAR FROM CAST('infinity' AS TIMESTAMP)) AS TEXT) AS inf_y,
        CAST(EXTRACT(MONTH FROM CAST('infinity' AS TIMESTAMP)) AS TEXT) AS inf_m,
        CAST(EXTRACT(TIMEZONE FROM CAST('infinity' AS TIMESTAMPTZ)) AS TEXT) AS inf_tz,
        CAST(EXTRACT(EPOCH FROM CAST('-infinity' AS TIMESTAMPTZ)) AS TEXT) AS ninf_ep,
        CAST(DATE_PART('julian', TIMESTAMP '2024-03-05 12:00:00') AS TEXT) AS jul_f64
    `);
  });

  it("matches PostgreSQL on date ± int4, date - date, MAKE_DATE, MAKE_TIMESTAMP, AGE, DATE_TRUNC(interval)", async () => {
    await expectSameText(`
      SELECT
        id,
        CAST(d + 30 AS TEXT) AS d_plus,
        CAST(10 + d AS TEXT) AS i_plus_d,
        CAST(d - 1 AS TEXT) AS d_minus,
        CAST(d - DATE '2024-01-01' AS TEXT) AS d_diff,
        CAST(AGE(TIMESTAMP '2026-03-15 12:00:00', ts) AS TEXT) AS age_ts,
        CAST(AGE(CAST('2026-03-15 12:00:00+00' AS TIMESTAMPTZ), tstz) AS TEXT) AS age_tstz,
        CAST(DATE_TRUNC('hour', iv) AS TEXT) AS dt_hr,
        CAST(DATE_TRUNC('day', iv) AS TEXT) AS dt_day,
        CAST(DATE_TRUNC('month', iv) AS TEXT) AS dt_mon,
        CAST(DATE_TRUNC('quarter', iv) AS TEXT) AS dt_qtr,
        CAST(DATE_TRUNC('year', iv) AS TEXT) AS dt_yr
      FROM events ORDER BY id
    `);

    await expectSameText(`
      SELECT
        CAST(MAKE_DATE(2026, 1, 2) AS TEXT) AS md1,
        CAST(MAKE_DATE(2024, 2, 29) AS TEXT) AS md_leap,
        CAST(MAKE_DATE(-44, 3, 15) AS TEXT) AS md_bc,
        CAST(MAKE_TIMESTAMP(2026, 1, 2, 3, 4, 5.5) AS TEXT) AS mts,
        CAST(AGE(TIMESTAMP '2026-03-01 00:00:00', TIMESTAMP '2026-01-31 00:00:00') AS TEXT) AS age_borrow1,
        CAST(AGE(TIMESTAMP '2024-03-01 00:00:00', TIMESTAMP '2024-02-28 00:00:00') AS TEXT) AS age_borrow_leap,
        CAST(AGE(TIMESTAMP '2026-01-02 00:00:00', TIMESTAMP '2026-03-15 12:00:00') AS TEXT) AS age_neg,
        CAST(AGE(CAST('infinity' AS TIMESTAMP), TIMESTAMP '2020-01-01 00:00:00') AS TEXT) AS age_pos_inf,
        CAST(AGE(TIMESTAMP '2020-01-01 00:00:00', CAST('infinity' AS TIMESTAMP)) AS TEXT) AS age_neg_inf,
        AGE(TIMESTAMP '2026-01-01 00:00:00') IS NOT NULL AS age_one_arg
    `);
  });

  it("matches PostgreSQL on TO_CHAR (datetime & numeric), TO_DATE, and TO_TIMESTAMP", async () => {
    await expectSameText(`
      SELECT
        TO_CHAR(CAST('2026-01-02 00:00:00+00' AS TIMESTAMPTZ), 'YYYY-MM-DD HH24:MI:SS') AS iso,
        TO_CHAR(CAST('2026-01-02 00:00:00+00' AS TIMESTAMPTZ), 'FMDay, DD FMMonth YYYY') AS spoken,
        TO_CHAR(CAST('2026-01-02 00:00:00+00' AS TIMESTAMPTZ), 'HH12:MI AM') AS clock,
        TO_CHAR(CAST('2026-01-02 00:00:00+00' AS TIMESTAMPTZ), 'IW DDD Q') AS cal,
        TO_CHAR(CAST('2026-01-02 00:00:00+00' AS TIMESTAMPTZ), 'YYYY-MM-DD TZ') AS with_tz,
        TO_CHAR(TIMESTAMP '2026-01-02 00:00:00', 'YYYY-MM-DD TZ') AS no_tz,
        TO_CHAR(TIMESTAMP '2024-03-05 14:05:09.123456', 'yyyy-mm-dd hh24:mi:ss WW W CC SSSS SSSSS RM rm bc b.c. am a.m.') AS lower_ext,
        TO_CHAR(TIMESTAMP '2024-03-05 14:07:09.5', 'FF1 FF2 FF3 FF4 FF5 FF6 TZH:TZM OF') AS ff_ext,
        TO_CHAR(TIMESTAMP '2024-03-05 14:07:09.123456', 'ff1|ff2|ff3|ff4|ff5|ff6') AS ff_lower,
        TO_CHAR(TIMESTAMP '2024-03-05 14:05:09', 'Y,YYY YYY Y IYY IY I IDDD DDth DDTH FXYYYY') AS year_ext,
        TO_CHAR(CAST('2024-03-05 14:05:09+00' AS TIMESTAMPTZ), 'TZ tz TZH TZM OF') AS tz_ext,
        TO_CHAR(TIMESTAMP '0044-03-15 00:00:00 BC', 'YYYY CC BC AD B.C. A.D. bc ad') AS bc_ext,
        TO_CHAR(CAST('infinity' AS TIMESTAMP), 'YYYY-MM-DD') AS inf_to_char,
        TO_CHAR(10::DOUBLE PRECISION, '999.99') AS padded,
        TO_CHAR(10::DOUBLE PRECISION, 'FM999.00') AS trimmed,
        TO_CHAR(-10::DOUBLE PRECISION, '9999.9') AS neg,
        TO_CHAR(10::DOUBLE PRECISION, '00009') AS zeros,
        TO_CHAR(10000::DOUBLE PRECISION, '9,999,999.99') AS grouped,
        TO_CHAR(10::DOUBLE PRECISION, 'S999.99') AS signed,
        TO_CHAR(0, 'FM9.99') AS fm_zero,
        TO_CHAR(0, '9.99') AS pad_zero,
        TO_CHAR(0.5, 'FM9.99') AS fm_half,
        TO_CHAR(1.50, 'FM9.99') AS fm_one_half,
        TO_CHAR(1.00, 'FM9.99') AS fm_one,
        TO_CHAR(-0.001::NUMERIC, 'FM9.99') AS neg_round_zero_fm,
        TO_CHAR(-0.001::NUMERIC, '9.99') AS neg_round_zero,
        TO_CHAR(-1234.5::NUMERIC, 'MI9999.99') AS prefix_mi_neg,
        TO_CHAR(1234.5::NUMERIC, 'MI9999.99') AS prefix_mi_pos,
        TO_CHAR(1234.5::NUMERIC, ' 9999.9') AS lead_space_pos,
        TO_CHAR(-1234.5::NUMERIC, ' 9999.9') AS lead_space_neg,
        TO_CHAR(1234, '999') AS ovf1,
        TO_CHAR(1234.5, '999.9') AS ovf2,
        TO_CHAR(12345.5, '9,999.9') AS ovf3,
        TO_CHAR(1234, 'FM999') AS ovf4,
        TO_CHAR(1234, '999S') AS ovf5,
        TO_CHAR(-1234, '999S') AS ovf6,
        TO_CHAR(1234, 'S999') AS ovf7,
        TO_CHAR(-9.995::NUMERIC, '9.99') AS ovf_neg,
        TO_CHAR(-9.995::NUMERIC, 'FM9.99') AS ovf_neg_fm,
        TO_CHAR('Infinity'::NUMERIC, '999.99') AS ovf_inf,
        TO_CHAR('-Infinity'::NUMERIC, '999.99') AS ovf_ninf,
        TO_CHAR('NaN'::NUMERIC, '999.99') AS fmt_nan,
        TO_CHAR(42, '999S') AS trail_s_pos,
        TO_CHAR(-42, '999S') AS trail_s_neg,
        TO_CHAR(42, 'FM999S') AS trail_s_fm,
        TO_CHAR(1.234567890123456789::DOUBLE PRECISION, '9.999999999999999999') AS f8_cap,
        TO_CHAR(0.0001234::DOUBLE PRECISION, '9.999999999999999999') AS f8_lt1,
        TO_CHAR(0.1::REAL, '9.9999999999') AS f4_lt1,
        TO_CHAR(0.0::REAL, '9.9999999999') AS f4_zero,
        TO_CHAR(1.23456789::REAL, '9.99999999') AS f4_cap1,
        TO_CHAR(1234567.89::REAL, '9999999.99') AS f4_cap2,
        TO_CHAR(1234.56789::REAL, '9999.99999') AS f4_cap3,
        CAST(TO_DATE('02/01/2026', 'DD/MM/YYYY') AS TEXT) AS td,
        CAST(TO_DATE('2024-03-05', 'yyyy-mm-dd') AS TEXT) AS td_lower,
        CAST(TO_DATE('05-mar-24', 'dd-mon-yy') AS TEXT) AS td_mon,
        CAST(TO_DATE('69-01-01', 'yy-mm-dd') AS TEXT) AS td_69,
        CAST(TO_DATE('70-01-01', 'yy-mm-dd') AS TEXT) AS td_70,
        CAST(TO_DATE('99-01-01', 'yy-mm-dd') AS TEXT) AS td_99,
        CAST(TO_TIMESTAMP('2026-01-02 03:04 PM', 'YYYY-MM-DD HH12:MI AM') AS TEXT) AS tts,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_tz_empty,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 ', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_tz_space,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 EST', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_tz,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 CLT', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_clt_mar,
        CAST(TO_TIMESTAMP('2024-07-05 14:07:09 CLT', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_clt_jul,
        CAST(TO_TIMESTAMP('2024-07-05 14:07:09 PYT', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_pyt_jul,
        CAST(TO_TIMESTAMP('2024-07-05 14:07:09 EAST', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_east_jul,
        CAST(TO_TIMESTAMP('2024-07-05 14:07:09 EASST', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_easst_jul,
        CAST(TO_TIMESTAMP('2024-07-05 14:07:09 LHDT', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_lhdt_jul,
        CAST(TO_TIMESTAMP('1990-07-15 12:00:00 MSK', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_msk_1990,
        CAST(TO_TIMESTAMP('2012-06-01 12:00:00 MSK', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_msk_2012,
        CAST(TO_TIMESTAMP('2024-07-05 12:00:00 MSK', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_msk_2024,
        CAST(TO_TIMESTAMP('2012-06-01 12:00:00 VET', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_vet_2012,
        CAST(TO_TIMESTAMP('2012-06-01 12:00:00 YEKT', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_yekt_2012,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 est', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_tz_lower,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 EST5EDT', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_tz_posix,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 ESTX', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_tz_prefix,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 +05', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_tz_plus,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 -05:30', 'YYYY-MM-DD HH24:MI:SS TZ') AS TEXT) AS tts_tz_hm,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 -05:30', 'YYYY-MM-DD HH24:MI:SS TZH:TZM') AS TEXT) AS tts_tzhm,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 +05', 'YYYY-MM-DD HH24:MI:SS TZH') AS TEXT) AS tts_tzh,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09 -05:30', 'YYYY-MM-DD HH24:MI:SS OF') AS TEXT) AS tts_of,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09.12', 'YYYY-MM-DD HH24:MI:SS.MS') AS TEXT) AS tts_ms,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09.123456', 'YYYY-MM-DD HH24:MI:SS.FF6') AS TEXT) AS tts_ff6,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09.5', 'YYYY-MM-DD HH24:MI:SS.FF3') AS TEXT) AS tts_ff3,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09.15', 'YYYY-MM-DD HH24:MI:SS.FF1') AS TEXT) AS tts_ff1_round,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09.99', 'YYYY-MM-DD HH24:MI:SS.FF1') AS TEXT) AS tts_ff1_carry,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09.12345', 'YYYY-MM-DD HH24:MI:SS.FF4') AS TEXT) AS tts_ff4_round,
        CAST(TO_TIMESTAMP('2024-03-05 14:07:09.123456', 'YYYY-MM-DD HH24:MI:SS.FF5') AS TEXT) AS tts_ff5_round,
        CAST(TO_TIMESTAMP(1767322800) AS TEXT) AS tep
    `);
  });

  it("matches PostgreSQL error SQLSTATEs for invalid temporal arguments", async () => {
    await expectSameSqlState("SELECT EXTRACT(HOUR FROM DATE '2026-01-01')", "0A000");
    await expectSameSqlState("SELECT EXTRACT(YEAR FROM TIME '12:00:00')", "0A000");
    await expectSameSqlState(
      "SELECT EXTRACT(TIMEZONE FROM TIMESTAMP '2026-01-01 00:00:00')",
      "0A000",
    );
    await expectSameSqlState("SELECT DATE_PART('nonsense', DATE '2026-01-01')", "22023");
    await expectSameSqlState("SELECT DATE_TRUNC('week', INTERVAL '10 days')", "0A000");
    await expectSameSqlState(
      "SELECT DATE_TRUNC(CAST('bogus' AS TEXT), INTERVAL '10 days')",
      "22023",
    );
    await expectSameSqlState("SELECT MAKE_DATE(2026, 2, 29)", "22008");
    await expectSameSqlState("SELECT MAKE_DATE(0, 1, 1)", "22008");
    await expectSameSqlState("SELECT MAKE_TIMESTAMP(2026, 1, 1, 25, 0, 0)", "22008");
    await expectSameSqlState(
      "SELECT AGE(CAST('infinity' AS TIMESTAMP), CAST('infinity' AS TIMESTAMP))",
      "22008",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 14:07:09 XYZ', 'YYYY-MM-DD HH24:MI:SS TZ')",
      "22007",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 14:07:09 America/New_York', 'YYYY-MM-DD HH24:MI:SS TZ')",
      "22007",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 14:07:09 Europe/Berlin', 'YYYY-MM-DD HH24:MI:SS TZ')",
      "22007",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 14:07:09 +0530', 'YYYY-MM-DD HH24:MI:SS TZ')",
      "22009",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 14:07:09 +16:00', 'YYYY-MM-DD HH24:MI:SS TZ')",
      "22009",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 13:00:00', 'YYYY-MM-DD HH12:MI:SS')",
      "22007",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 00:00:00', 'YYYY-MM-DD HH:MI:SS')",
      "22007",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 14:07:09.1234', 'YYYY-MM-DD HH24:MI:SS.MS')",
      "22008",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 14:07:09.1234567', 'YYYY-MM-DD HH24:MI:SS.US')",
      "22008",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 14:07:09.1234567', 'YYYY-MM-DD HH24:MI:SS.FF6')",
      "22008",
    );
    await expectSameSqlState(
      "SELECT TO_TIMESTAMP('2024-03-05 14:07:09.1234567', 'YYYY-MM-DD HH24:MI:SS.FF1')",
      "22008",
    );
    // Of a timestamp without time zone there is no zone to name: PostgreSQL gives an empty text.
    await expectSameText("SELECT TO_CHAR(TIMESTAMP '2024-03-05 00:00:00', 'TZD')");
    // A template that Minnow does not support is refused, not echoed.
    await expect(
      db
        .query("SELECT TO_CHAR(TIMESTAMP '2024-03-05 00:00:00', 'TMMonth')")
        .catch((error: unknown) => {
          throw new Error(sqlStateOf(error) ?? "none");
        }),
    ).rejects.toThrow("0A000");
  });

  it("matches PostgreSQL on DATE_ADD and DATE_SUBTRACT", async () => {
    await expectSameText(`
      SELECT
        id,
        CAST(date_add(tstz, iv) AS TEXT) AS a,
        CAST(date_subtract(tstz, iv) AS TEXT) AS s,
        CAST(date_add(ts, iv) AS TEXT) AS from_ts,
        CAST(date_subtract(d, iv) AS TEXT) AS from_d,
        CAST(date_add(d, '1 month') + INTERVAL '1 day' - INTERVAL '1 hour' AS TEXT) AS steps,
        CAST(date_add(date_subtract(tstz, '1 month'), INTERVAL '1 month') AS TEXT) AS back
      FROM events WHERE date_add(tstz, '1 day') > '2000-01-01' OR id = 4
      ORDER BY date_subtract(tstz, iv), id
    `);
    await expectSameText("SELECT CAST(date_add('2024-01-31', '1 month') AS TEXT) AS a");
    await expectSameText("SELECT date_subtract(NULL, INTERVAL '1 day') AS a");
    for (const fn of ["date_add", "date_subtract"]) {
      await expectSameSqlState(`SELECT ${fn}(1, INTERVAL '1 day')`, "42883");
      await expectSameSqlState(`SELECT ${fn}('2024-01-31'::text, INTERVAL '1 day')`, "42883");
      await expectSameSqlState(`SELECT ${fn}(now(), 5)`, "42883");
      await expectSameSqlState(`SELECT ${fn}(now())`, "42883");
      await expectSameSqlState(`SELECT ${fn}('no date', INTERVAL '1 day')`, "22007");
      await expect(db.query(`SELECT ${fn}(now())`)).rejects.toThrow(
        `${fn.toUpperCase()} takes 2 to 3 arguments`,
      );
      // PostgreSQL adds in the zone of the third argument.
      await expect(db.query(`SELECT ${fn}(now(), '1 day', 'Europe/Warsaw')`)).rejects.toMatchObject(
        {
          sqlState: "0A000",
          message: `${fn} with a time zone is not supported: every datetime is an instant in UTC`,
        },
      );
    }
    await expectSameSqlState(
      "SELECT date_add(TIMESTAMPTZ '294276-12-31 00:00:00+00', INTERVAL '1 year')",
      "22008",
    );
  });

  it.each(seedsFor("temporal-date-add-pglite", [0xda7e]))(
    "adds and subtracts intervals as PostgreSQL does (seed %i)",
    async (seed) => {
      const reach = createReach("date_add and date_subtract", [
        ...["date_add", "date_subtract"],
        ...["DATE", "TIMESTAMP", "TIMESTAMPTZ", "an untyped value"],
        ...["a typed interval", "an untyped interval", "a month with fewer days"],
      ]);
      const part = (unit: string, most: number): fc.Arbitrary<string> =>
        fc.integer({ min: -most, max: most }).map((count) => `${String(count)} ${unit}`);
      const two = (value: number): string => String(value).padStart(2, "0");
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom("date_add", "date_subtract"),
          fc.constantFrom("DATE", "TIMESTAMP", "TIMESTAMPTZ", ""),
          fc.integer({ min: 1900, max: 2150 }),
          fc.integer({ min: 1, max: 12 }),
          fc.constantFrom(1, 15, 28, 29, 30, 31),
          fc.integer({ min: 0, max: 86_399 }),
          fc.tuple(part("months", 30), part("days", 40), part("seconds", 200_000)),
          fc.boolean(),
          async (fn, type, year, month, day, second, interval, typed) => {
            reach.beginHistory();
            const last = new Date(Date.UTC(year, month, 0)).getUTCDate();
            const hms = [second / 3600, (second / 60) % 60, second % 60].map(Math.floor).map(two);
            const text = `${String(year)}-${two(month)}-${two(Math.min(day, last))}`;
            const value = `${type} '${text}${type === "DATE" ? "" : ` ${hms.join(":")}`}'`;
            const given = `${typed ? "INTERVAL " : ""}'${interval.join(" ")}'`;
            await expectSameText(
              `SELECT CAST(${fn}(${value}, ${given}) AS TEXT) AS f, CAST(x.v AS TEXT) AS v
               FROM (SELECT ${fn}(${value}, ${given}) AS v) AS x
               WHERE x.v = CAST(${value} AS TIMESTAMPTZ) ${fn === "date_add" ? "+" : "-"} CAST(${given} AS INTERVAL)`,
            );
            for (const state of [fn, type === "" ? "an untyped value" : type]) reach.reach(state);
            reach.reach(typed ? "a typed interval" : "an untyped interval");
            if (day > 28 && !interval[0].startsWith("0 ")) reach.reach("a month with fewer days");
          },
        ),
        { seed, numRuns: 60 },
      );
      reach.assertReached();
    },
  );

  it.each(seedsFor("temporal-functions-pglite", [74129]))(
    "matches PGlite over randomized calendar operations (seed %i)",
    async (seed) => {
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 1900, max: 2150 }),
          fc.integer({ min: 1, max: 12 }),
          fc.integer({ min: 1, max: 28 }),
          fc.integer({ min: -500, max: 500 }),
          async (y, mo, d, delta) => {
            const ys = String(y);
            const mos = String(mo);
            const ds = String(d);
            const deltas = String(delta);
            const md = `MAKE_DATE(${ys}, ${mos}, ${ds})`;
            const sql = `
              SELECT
                CAST(${md} + ${deltas} AS TEXT) AS shifted,
                CAST(EXTRACT(YEAR FROM ${md}) AS TEXT) AS ey,
                CAST(EXTRACT(DOY FROM ${md}) AS TEXT) AS edoy,
                CAST(EXTRACT(ISODOW FROM ${md}) AS TEXT) AS edow,
                CAST(EXTRACT(WEEK FROM ${md}) AS TEXT) AS ewk,
                CAST(EXTRACT(ISOYEAR FROM ${md}) AS TEXT) AS eiy,
                CAST(EXTRACT(EPOCH FROM ${md}) AS TEXT) AS eep,
                CAST(AGE(TIMESTAMP '2026-06-15 12:30:00', CAST(${md} AS TIMESTAMP)) AS TEXT) AS ag
            `;
            await expectSameText(sql);
          },
        ),
        { seed, numRuns: 20 },
      );
    },
  );
});
