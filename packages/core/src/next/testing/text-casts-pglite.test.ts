/**
 * Differential tests for 1.0 text input casts and timestamp[tz] -> time casts against PGlite:
 * text -> bool|int2|int4|int8|float4|float8|numeric|date|time|timestamp|timestamptz|interval|uuid
 * and timestamp/timestamptz -> time (UTC session).
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, NUMBER_TEXT_REACH } from "../../testing/reach.js";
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

  /** Number text as people write it, at the limits of each type, and what no type takes. */
  const digits = fc.oneof(
    fc.integer({ min: 0, max: 99999 }).map(String),
    fc.bigInt(0n, 10n ** 15n).map(String),
    fc.constantFrom("0", "00", "007", "32767", "32768", "2147483647", "2147483648"),
    fc.constantFrom("999999999999999", "9007199254740993", "9223372036854775807"),
  );
  const whole = fc.tuple(fc.constantFrom("", "", "", "-", "+"), digits).map((x) => x.join(""));
  const fraction = fc
    .tuple(whole, fc.stringMatching(/^\d{1,12}$/u))
    .map(([integer, rest]) => `${integer}.${rest}`);
  const spelled = fc.oneof(
    fc.tuple(fc.constantFrom(" ", ""), whole, fc.constantFrom(" ", "\t")).map((x) => x.join("")),
    fc.constantFrom("5.", ".5", "-.5", "1e3", "12E-2", "0x1F", "1_000", "NaN", "Infinity"),
  );
  const refused = fc.constantFrom(
    "7.",
    "",
    "-",
    ".",
    "1.2.3",
    "--1",
    "1-",
    "1 2",
    "12a",
    "é1",
    "1:2",
  );
  const TYPES = ["SMALLINT", "INTEGER", "BIGINT", "REAL", "DOUBLE PRECISION", "NUMERIC"] as const;
  const DECIMALS = ["NUMERIC(9,2)", "NUMERIC(38,20)", "NUMERIC(5)", "NUMERIC(4,-2)"] as const;

  it.each(seedsFor("number-text-pglite", [0xca57, 0xca58]))(
    "reads a column of number text as PostgreSQL does (seed %i)",
    async (seed) => {
      const reach = createReach<string>("number text", NUMBER_TEXT_REACH);
      const outcome = async (run: () => Promise<unknown>): Promise<unknown> => {
        try {
          return await run();
        } catch (error) {
          return sqlStateOf(error) ?? String(error);
        }
      };
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom(...TYPES, ...DECIMALS),
          fc.array(
            fc.oneof(
              { weight: 12, arbitrary: whole },
              { weight: 8, arbitrary: fraction },
              { weight: 2, arbitrary: spelled },
              { weight: 1, arbitrary: fc.constant(null) },
            ),
            { minLength: 1, maxLength: 40 },
          ),
          fc.option(refused, { freq: 8, nil: undefined }),
          async (type, drawn, bad) => {
            reach.beginHistory();
            const integral = type.includes("INT");
            // Mostly text the type takes: one refusal hides every other row.
            const texts = drawn.map((text) =>
              integral && text !== null && bad === undefined ? text.replace(/\..*$/u, "") : text,
            );
            if (bad !== undefined) texts.push(bad);
            const rows = texts.map(
              (text, id) => `(${String(id)},${text === null ? "NULL" : `'${text}'`})`,
            );
            for (const store of [pg, db]) {
              const run = (sql: string): Promise<unknown> =>
                store === pg ? pg.query(sql) : db.execute(sql);
              await run("DELETE FROM raw_text");
              await run(`INSERT INTO raw_text VALUES ${rows.join(",")}`);
            }
            // The double shows a zero's sign, which the types without one must not keep.
            const cast = `CAST(val AS ${type})`;
            const sql = `SELECT CAST(${cast} AS TEXT) v,CAST(CAST(${cast} AS DOUBLE PRECISION) AS TEXT) f FROM raw_text ORDER BY id`;
            const expected = await outcome(async () => (await pg.query(sql)).rows);
            const actual = await outcome(async () => (await db.query(sql)).rows());
            expect(actual, `${sql} over ${JSON.stringify(texts)}`).toEqual(expected);
            if (typeof expected === "string") {
              reach.reach(`refused ${expected}`);
              return;
            }
            reach.reach(
              integral ? "integers" : type.startsWith("NUMERIC") ? "numeric" : "floating point",
            );
            const written = texts.filter((text) => text !== null);
            if (written.some((text) => /^-?\d{1,15}$/u.test(text))) reach.reach("plain digits");
            if (written.some((text) => /^\d{16,}$/u.test(text))) reach.reach("past 15 digits");
            if (written.some((text) => /^-0+(?:\.0+)?$/u.test(text))) reach.reach("negative zero");
            if (written.some((text) => /[^\d.-]/u.test(text))) reach.reach("another spelling");
            if (DECIMALS.some((other) => other === type)) reach.reach("a declared scale");
          },
        ),
        {
          seed,
          numRuns: 250,
          examples: [
            ["DOUBLE PRECISION", ["-0", "-0.00", "0.1", "123456.789"], undefined],
            ["BIGINT", ["-0", "3"], undefined],
            ["NUMERIC", ["-0", "-0.00"], undefined],
            ["INTEGER", ["1", "2"], "7."],
            ["BIGINT", ["1", "2"], "1.5"],
            ["NUMERIC(5)", ["99999", "-99999"], undefined],
            ["NUMERIC(5)", ["99999", "100000"], undefined],
            // Rounded to a double first, each of these lands on a REAL's midpoint.
            ["REAL", ["2.28268563747406", "3.12205708026886", "2.5"], undefined],
            ["BIGINT", ["1", "9007199254740993", "-2", null], undefined],
            ["NUMERIC", ["1", "-2.5", null, "9007199254740993", "3", "4"], undefined],
            ["NUMERIC(9,2)", ["1", "9999999.99", "0.005", "-0.0"], undefined],
          ],
        },
      );
      reach.assertReached();
    },
    120000,
  );

  it.each(seedsFor("real-text-ties-pglite", [0xf321]))(
    "matches PostgreSQL on REAL casts near float32 ties and scale boundaries (seed %i)",
    async (seed) => {
      const fixed: ReadonlyArray<string | null> = [
        // Tie-adjacent values around float32 midpoints (both fast path s <= 12 and fallback s >= 13)
        "2.00000525",
        "2.00000548",
        "-2.00000525",
        "-2.00000548",
        "2.000005364418",
        "2.000005364419",
        "2.0000053644180298",
        "2.0000053644180297",
        "2.0000053644180299",
        // Actual double-rounding traps at scale 14 (15 digits) that must stay on strtof fallback
        "1.00004643201828",
        "1.00001460313797",
        "-1.00004643201828",
        "-1.00001460313797",
        // Exact integer ties to even in float32 (2^24 + k, 2^25 + 2k)
        "16777216",
        "16777217",
        "16777218",
        "16777219",
        "16777220",
        "16777221",
        "-16777217",
        "-16777219",
        "33554434",
        "33554436",
        "33554438",
        // Exact float32 midpoints & scale boundaries (s = 0, 12, 13, 14)
        "1.000000059604644775390625",
        "1.000000178813934326171875",
        "0.000000000001",
        "0.0000000000001",
        "0.00000000000001",
        "999999999999999",
        "-999999999999999",
        "0",
        "-0",
        "-0.0",
        "0.000000000000",
        null,
      ];
      const rows = fixed.map((t, id) => `(${String(id)},${t === null ? "NULL" : `'${t}'`})`);
      for (const store of [pg, db]) {
        const run = (sql: string): Promise<unknown> =>
          store === pg ? pg.query(sql) : db.execute(sql);
        await run("DELETE FROM raw_text");
        await run(`INSERT INTO raw_text VALUES ${rows.join(",")}`);
      }
      // Project both REAL::text and (REAL::double precision)::text so every float32 bit is checked.
      await expectSameText(
        "SELECT id, CAST(CAST(val AS REAL) AS TEXT) r, CAST(CAST(CAST(val AS REAL) AS DOUBLE PRECISION) AS TEXT) f FROM raw_text ORDER BY id",
      );

      // Randomized values near binary32 midpoints across scales 0..14.
      await fc.assert(
        fc.asyncProperty(
          fc.array(
            fc
              .tuple(
                fc.integer({ min: 0, max: (1 << 23) - 1 }),
                fc.integer({ min: -10, max: 14 }),
                fc.integer({ min: 0, max: 14 }),
                fc.integer({ min: -2, max: 2 }),
                fc.boolean(),
              )
              .map(([offset, exp, scale, nudge, neg]) => {
                const m = (1 << 23) + offset;
                const mid = (2 * m + 1) * 2 ** (exp - 24);
                const scaled = Math.round(mid * 10 ** scale) + nudge;
                if (!Number.isFinite(scaled) || scaled <= 0 || scaled >= 1e15) return "1.5";
                const raw = String(scaled).padStart(scale + 1, "0");
                const dec =
                  scale === 0
                    ? raw
                    : `${raw.slice(0, raw.length - scale)}.${raw.slice(raw.length - scale)}`;
                return neg ? `-${dec}` : dec;
              }),
            { minLength: 10, maxLength: 50 },
          ),
          async (texts) => {
            const batch = texts.map((t, id) => `(${String(id)},'${t}')`).join(",");
            for (const store of [pg, db]) {
              const run = (sql: string): Promise<unknown> =>
                store === pg ? pg.query(sql) : db.execute(sql);
              await run("DELETE FROM raw_text");
              await run(`INSERT INTO raw_text VALUES ${batch}`);
            }
            await expectSameText(
              "SELECT id, CAST(CAST(val AS REAL) AS TEXT) r, CAST(CAST(CAST(val AS REAL) AS DOUBLE PRECISION) AS TEXT) f FROM raw_text ORDER BY id",
            );
          },
        ),
        { seed, numRuns: 40 },
      );
    },
    120000,
  );
});
