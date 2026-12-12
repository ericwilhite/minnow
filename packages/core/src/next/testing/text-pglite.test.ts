/**
 * Differential tests for 1.0 string/text scalar kernels and GREATEST/LEAST against PGlite,
 * including multibyte UTF-8 code points, PostgreSQL error SQLSTATEs, and governor/54000 bounds.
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

describe("1.0 text & extremum kernels vs PGlite", () => {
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
      CREATE TABLE words (
        id INTEGER PRIMARY KEY,
        s TEXT,
        n INTEGER,
        b BOOLEAN
      )
    `;
    await pg.exec(ddl);
    await db.execute(ddl);
    const ins = `
      INSERT INTO words (id, s, n, b) VALUES
        (1, 'West Coast', 10, TRUE),
        (2, '  xxhixx  ', -2, FALSE),
        (3, 'café 🚀 world', 3, TRUE),
        (4, '', 0, FALSE),
        (5, NULL, NULL, NULL)
    `;
    await pg.exec(ins);
    await db.execute(ins);
  });

  afterAll(async () => {
    await db.close();
    await pg.close();
  });

  async function expectSame(sql: string): Promise<void> {
    const [pgRes, mRes] = await Promise.all([pg.query(sql), db.query(sql)]);
    const mRows = mRes.rows();
    expect(mRows.length).toBe(pgRes.rows.length);
    for (let i = 0; i < mRows.length; i++) {
      const mRow = mRows[i] as Record<string, unknown>;
      const pRow = pgRes.rows[i] as Record<string, unknown>;
      for (const key of Object.keys(pRow)) {
        expect(mRow[key], `${sql} row ${String(i)} col ${key}`).toEqual(pRow[key]);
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

  it("matches PostgreSQL on core and extended string functions including multibyte UTF-8", async () => {
    await expectSame(`
      SELECT
        id,
        LOWER(s) AS lo,
        UPPER(s) AS up,
        LENGTH(s) AS len,
        CHAR_LENGTH(s) AS clen,
        CHARACTER_LENGTH(s) AS chlen,
        OCTET_LENGTH(s) AS olen,
        SUBSTR(s, 2) AS s2,
        SUBSTR(s, 2, 4) AS s24,
        SUBSTR(s, 0, 3) AS s03,
        SUBSTR(s, -1, 4) AS sm14,
        SUBSTRING(s FROM 1 FOR 3) AS sub13,
        BTRIM(s) AS bt1,
        BTRIM(s, ' x') AS bt2,
        LTRIM(s, ' xW') AS lt,
        RTRIM(s, ' xt') AS rt,
        TRIM(LEADING ' ' FROM s) AS tl,
        TRIM(TRAILING ' ' FROM s) AS tr,
        TRIM(BOTH ' x' FROM s) AS tb,
        REPLACE(s, 'x', 'YZ') AS rep,
        REPLACE(s, '', 'Z') AS rep_empty,
        STRPOS(s, 'st') AS sp,
        STRPOS(s, '🚀') AS sp_emoji,
        POSITION('hi' IN s) AS pos,
        LEFT(s, 4) AS l4,
        LEFT(s, -2) AS lm2,
        RIGHT(s, 4) AS r4,
        RIGHT(s, -2) AS rm2,
        STARTS_WITH(s, 'West') AS sw
      FROM words ORDER BY id
    `);
  });

  it("matches PostgreSQL on concat, concat_ws, lpad, rpad, overlay, md5, format, and extras", async () => {
    await expectSame(`
      SELECT
        id,
        CONCAT(s, '-', n, '-', b) AS cat,
        CONCAT_WS('/', s, NULL, n, 'end') AS catws,
        LPAD(s, 12, '+-') AS lp1,
        LPAD(s, 3, '+-') AS lp2,
        LPAD(s, -1, '+-') AS lp3,
        LPAD(s, 10, '') AS lp4,
        RPAD(s, 12, '+-') AS rp1,
        RPAD(s, 3, '+-') AS rp2,
        OVERLAY(s PLACING '!' FROM 2 FOR 3) AS ov1,
        OVERLAY(s PLACING '!' FROM 2) AS ov2,
        OVERLAY(s PLACING '!' FROM 2 FOR 0) AS ov3,
        OVERLAY(s PLACING '!' FROM 2 FOR -1) AS ov4,
        MD5(s) AS digest,
        FORMAT('%s:%s (%I, %L)', s, n, COALESCE(s, 'x'), s) AS fmt,
        REVERSE(s) AS rev,
        REPEAT(COALESCE(s, ''), 2) AS rpt,
        INITCAP(s) AS cap,
        SPLIT_PART('a-b-c', '-', 2) AS sp2,
        SPLIT_PART('a-b-c', '-', -1) AS spm1,
        TRANSLATE(s, 'aeix', 'AEI') AS tr,
        ASCII(s) AS asc_val,
        CHR(65) AS chr_val,
        TO_HEX(COALESCE(n, 0)) AS hex_val,
        QUOTE_LITERAL(s) AS ql,
        QUOTE_IDENT(COALESCE(s, 'id')) AS qi,
        NUM_NONNULLS(s, n, b) AS nn,
        NUM_NULLS(s, n, b) AS nul
      FROM words ORDER BY id
    `);
  });

  it("matches PostgreSQL on GREATEST and LEAST across types including NULLs and NaN", async () => {
    await expectSame(`
      SELECT
        GREATEST(1, NULL, 5, 3) AS gi,
        LEAST(1, NULL, 5, 3) AS li,
        GREATEST(NULL::INTEGER, NULL::INTEGER) AS gn,
        LEAST('beta', 'alpha', NULL, 'gamma') AS ls,
        GREATEST('beta', 'alpha', NULL, 'gamma') AS gs,
        CAST(GREATEST(1.5::DOUBLE PRECISION, 'NaN'::DOUBLE PRECISION) AS TEXT) AS gnan,
        CAST(LEAST(1.5::DOUBLE PRECISION, 'NaN'::DOUBLE PRECISION) AS TEXT) AS lnan,
        CAST(GREATEST(DATE '2026-01-01', DATE '2025-12-31') AS TEXT) AS gdate,
        CAST(LEAST(INTERVAL '2 days', INTERVAL '10 hours') AS TEXT) AS lint
    `);
  });

  it("matches PostgreSQL error SQLSTATEs and enforces 54000 output bounds", async () => {
    await expectSameSqlState("SELECT SUBSTR('abc', 2, -1)", "22011");
    await expectSameSqlState("SELECT SUBSTRING('abc' FROM 2 FOR -1)", "22011");
    await expectSameSqlState("SELECT OVERLAY('abc' PLACING 'x' FROM 0 FOR 1)", "22011");
    await expectSameSqlState("SELECT SPLIT_PART('a-b', '-', 0)", "22023");
    await expectSameSqlState("SELECT CHR(0)", "54000");
    await expectSameSqlState("SELECT CHR(-1)", "22023");
    await expectSameSqlState("SELECT CHR(1114112)", "54000");
    await expectSameSqlState("SELECT CHR(55296)", "54000");
    await expectSameSqlState("SELECT FORMAT('%I', NULL)", "22004");
    await expectSameSqlState("SELECT FORMAT('%s %s', 'only_one')", "22023");

    // Positional width in FORMAT, PG 1-to-1 Unicode case mapping, and large ASCII LPAD/RPAD/REPLACE
    await expectSame(`
      SELECT
        FORMAT('%*1$s', 5, 'hi') AS fmt_pos_w,
        FORMAT('%-*1$s|', 5, 'hi') AS fmt_pos_lw,
        UPPER('straße') AS upper_ss,
        LOWER('ΑΣ') AS lower_sigma,
        UPPER('ﬁ') AS upper_lig,
        INITCAP('ßa') AS initcap_ss,
        UPPER('ŉ') AS upper_n,
        LOWER('İSTANBUL') AS lower_istanbul,
        LENGTH(LPAD('x', 5000000, 'y')) AS lpad_5m,
        LENGTH(REPLACE(REPEAT('a', 2000000), 'a', '1234567890')) AS replace_20m
    `);

    // Max output size guard (54000) prevents unbounded heap allocation before allocating:
    for (const sql of [
      "SELECT REPEAT('abcdefgh', 10000000)",
      "SELECT LPAD('x', 100000000, 'y')",
      "SELECT RPAD('x', 100000000, 'y')",
      "SELECT FORMAT('%100000000s', 'a')",
    ]) {
      let state: string | null = null;
      try {
        await db.query(sql);
      } catch (e) {
        state = sqlStateOf(e);
      }
      expect(state, `Expected 54000 for ${sql}`).toBe("54000");
    }
  });

  it.each(seedsFor("text-pglite", [31847]))(
    "matches PGlite over randomized UTF-8 text operations (seed %i)",
    async (seed) => {
      const alphabet = ["a", "b", " ", "x", "é", "🚀", "A", "B", "-"];
      const strArb = fc
        .array(fc.constantFrom(...alphabet), { minLength: 0, maxLength: 8 })
        .map((xs) => xs.join(""));
      await fc.assert(
        fc.asyncProperty(
          strArb,
          strArb,
          fc.integer({ min: -4, max: 10 }),
          fc.integer({ min: 0, max: 6 }),
          async (s, t, start, len) => {
            const esc = (v: string) => `'${v.replace(/'/g, "''")}'`;
            const ss = String(start);
            const ls = String(len);
            const sql = `
              SELECT
                LENGTH(${esc(s)}) AS l,
                OCTET_LENGTH(${esc(s)}) AS ol,
                SUBSTR(${esc(s)}, ${ss}, ${ls}) AS sub,
                LEFT(${esc(s)}, ${ss}) AS lf,
                RIGHT(${esc(s)}, ${ss}) AS rt,
                BTRIM(${esc(s)}, ${esc(t)}) AS bt,
                LTRIM(${esc(s)}, ${esc(t)}) AS lt,
                RTRIM(${esc(s)}, ${esc(t)}) AS rtr,
                STRPOS(${esc(s)}, ${esc(t)}) AS sp,
                STARTS_WITH(${esc(s)}, ${esc(t)}) AS sw,
                LPAD(${esc(s)}, ${ls}, ${esc(t)}) AS lp,
                RPAD(${esc(s)}, ${ls}, ${esc(t)}) AS rp,
                REVERSE(${esc(s)}) AS rev,
                MD5(${esc(s)}) AS m
            `;
            await expectSame(sql);
          },
        ),
        { seed, numRuns: 25 },
      );
    },
  );
});
