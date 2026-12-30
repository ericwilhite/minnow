/**
 * TO_CHAR against PostgreSQL over generated templates: datetime fields with their cases, FM and TH,
 * and number patterns with every place for a sign, a comma, a zero and the point. A template is
 * parsed once and writes a batch in one pass, so its steps, not a row, are what can go wrong.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, it, vi } from "vitest";
import { createReach, TO_CHAR_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ExpressionOracle, pick, quote, run } from "./expression-oracle.test.fixture.js";

const oracle = new ExpressionOracle();
beforeAll(async () => {
  await oracle.open();
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => oracle.close());

const FIELDS =
  "YYYY YYY YY Y Y,YYY IYYY IYY IY I CC MM Month MONTH month Mon MON mon RM rm DD DDD IDDD D ID Q IW WW W J HH24 HH12 HH MI SS SSSS SSSSS MS US FF1 FF3 FF6 TZ tz TZH TZM OF AM pm A.M. p.m. BC ad B.C. a.d. Day DAY day Dy DY dy".split(
    " ",
  );
const piece = fc.oneof(
  {
    weight: 6,
    arbitrary: fc
      .tuple(
        fc.constantFrom("", "", "", "FM"),
        fc.constantFrom(...FIELDS),
        fc.constantFrom("", "", "", "th", "TH", "SP"),
      )
      .map((parts) => parts.join("")),
  },
  { weight: 4, arbitrary: fc.constantFrom("-", "/", " ", ":", ", ", ".", "FM", "th") },
  // A suffix after a prefix, or after what writes nothing, belongs to no field: it is text.
  { weight: 1, arbitrary: fc.constantFrom("FMth", "FMTH", "FX", "FXth", "FXSP", "SP", "sp") },
  {
    weight: 1,
    arbitrary: fc.constantFrom('"at "', '"é 汉"', '"th"', '"MM"', '"a\\"b"', '\\"', "\\"),
  },
);
const datetimes = fc.array(piece, { minLength: 1, maxLength: 7 }).map((parts) => parts.join(""));
/** Digits with commas and spaces around one point, a sign in any place `S` or `MI` may take. */
const digit = fc.constantFrom("9", "9", "9", "0", ",");
const numbers = fc
  .record({
    fill: fc.constantFrom("", "", "FM"),
    before: fc.constantFrom("", "", "S", "MI", " "),
    whole: fc.array(digit, { maxLength: 9 }),
    middle: fc.constantFrom("", "", "", "S", " "),
    fraction: fc.option(fc.array(fc.constantFrom("9", "9", "0"), { maxLength: 6 }), { nil: null }),
    after: fc.constantFrom("", "", "S", "MI"),
  })
  .map(
    ({ fill, before, whole, middle, fraction, after }) =>
      fill +
      before +
      whole.join("") +
      middle +
      (fraction === null ? "" : `.${fraction.join("")}`) +
      after,
  );

const VALUES = ["i", "b", "n", "m", "f", "r"];
/** An instant as Minnow and PostgreSQL read it: ISO 8601 writes 1 BC as year 0000, and 2 BC as -000001. */
function instantText(milliseconds: number): string {
  const date = new Date(milliseconds),
    year = date.getUTCFullYear(),
    text = date.toISOString();
  return year > 0
    ? text.slice(0, 23)
    : `${String(1 - year).padStart(4, "0")}${text.slice(text.indexOf("-", 1), -1)} BC`;
}
function row(id: number, random: () => number): string {
  const integer =
    Math.floor(random() * 10 ** Math.floor(1 + random() * 7)) * (random() < 0.4 ? -1 : 1);
  const or = (items: readonly string[]): string => (random() < 0.12 ? "NULL" : pick(random, items));
  const instant = [
    `'${instantText((integer % 700_000) * 86_400_003)}'`,
    `'${instantText((integer % 9_000_000) * 7_919_017)}'`,
    "'2024-12-30 00:00:00'",
    "'1999-12-31 23:59:59.999999'",
    "'2021-01-03 12:00:00.000001'",
    "'0044-03-15 01:02:03 BC'",
    "'0001-01-01 00:00:00'",
    "'20015-07-11 13:14:15'",
    "'infinity'",
  ];
  return `(${[
    String(id),
    or(instant),
    or(instant),
    or(instant.slice(2).map((text) => text.replace(/ \d\d:.*?(?= BC|')/u, ""))),
    or([String(integer), "0", "-2147483648"]),
    or([String(integer), "9007199254740993", "-9223372036854775808"]),
    or([
      `${String(integer)}.995`,
      "0.05",
      "-0.004",
      "0",
      "'NaN'",
      "'-Infinity'",
      "12345678901234567890.5",
      "0.1234567890123456789",
      "9.5",
      "-99.95",
    ]),
    or([`${String(integer)}.25`, "-0.50", "999.995"]),
    or([
      String(integer / 8),
      "0.5",
      "1.5",
      "-2.5",
      "'-0'",
      "0.045",
      "1e14",
      "123456789012345678",
      "1e25",
      "9.9999",
      "'NaN'",
      "'Infinity'",
    ]),
    or([String(integer / 4), "0.5", "1234567", "'-0'", "0.1", "'-Infinity'"]),
    quote(pick(random, ["YYYY-MM", "FMDay", "HH12:MI am"])),
    quote(pick(random, ["999", "FM0.00", "S9,999.9"])),
  ].join(",")})`;
}
interface Built {
  readonly sql: string;
  readonly states: readonly string[];
}
const datetime: fc.Arbitrary<Built> = fc
  .tuple(fc.constantFrom("t", "z", "d"), datetimes)
  .map(([column, template]) => ({
    sql: `to_char(${column},${quote(template)})`,
    states: [
      ...(template.includes("FM") ? ["field without padding"] : []),
      ...(/th/iu.test(template.replace(/month|"[^"]*"/giu, "")) ? ["ordinal suffix"] : []),
      ...(/F[MX]th/iu.test(template) ? ["suffix after a prefix"] : []),
      ...(template.includes("SP") ? ["SP"] : []),
      ...(template.includes('\\"') ? ["quote after a backslash"] : []),
      ...(template.includes('"') ? ["quoted text"] : []),
      ...(/I[YWD]|WW|DDD/u.test(template) ? ["week or day of the year"] : []),
    ],
  }));
const numeric: fc.Arbitrary<Built> = fc
  .tuple(fc.constantFrom(...VALUES), numbers)
  .map(([column, template]) => ({
    sql: `to_char(${column},${quote(template)})`,
    states: [
      "number",
      ...(template.startsWith("FM") ? ["number without padding"] : []),
      ...(template.includes("S") ? ["anchored sign"] : []),
      ...(template.includes("MI") ? ["MI"] : []),
      ...(template.includes(",") ? ["comma"] : []),
      ...(/^[^.]*0/u.test(template) ? ["zero before the point"] : []),
      ...(column === "f" || column === "r" ? ["float"] : []),
    ],
  }));
it.each(seedsFor("next-to-char", [0x70c1, 0x70c2]))(
  "writes a template as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<string>("TO_CHAR templates", TO_CHAR_REACH);
    const random = mulberry32(seed),
      name = `c${String(seed)}`;
    await oracle.both(
      `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,t TIMESTAMP,z TIMESTAMPTZ,d DATE,i INTEGER,b BIGINT,n NUMERIC,m NUMERIC(14,2),f DOUBLE PRECISION,r REAL,x TEXT,y TEXT)`,
    );
    for (const from of [0, 90]) {
      const rows = Array.from({ length: 90 }, (_, k) => row(from + k, random));
      await oracle.both(`INSERT INTO ${name} VALUES ${rows.join(",")}`);
      // The first half is read from a segment, the second from recent rows.
      if (from === 0) await oracle.flush();
    }
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.oneof(datetime, numeric), { minLength: 1, maxLength: 4 }),
        fc.integer({ min: 0, max: 5 }),
        run,
        async (built, extra, how) => {
          reach.beginHistory();
          const columns = extra === 0 ? ["to_char(z,x)", "to_char(n,y)"] : [];
          const list = [...built.map(({ sql }) => sql), ...columns];
          const [first] = list;
          const result = await oracle.compare(
            extra === 1
              ? `SELECT ${first ?? ""} k,count(*)::int c FROM ${name} GROUP BY 1 ORDER BY min(id)`
              : `SELECT id,${list.map((sql, k) => `${sql} c${String(k)}`).join(",")} FROM ${name}${extra === 2 ? " WHERE id%3<>1" : ""} ORDER BY id`,
            how,
          );
          if ("state" in result) {
            reach.reach("template refused");
            return;
          }
          for (const { states } of extra === 1 ? built.slice(0, 1) : built)
            for (const state of states) reach.reach(state);
          if (extra === 0) reach.reach("template from a column");
          if (extra === 1) reach.reach("grouping key");
          if (how.spool) reach.reach("spooled plan");
        },
      ),
      { seed, numRuns: 300 },
    );
    reach.assertReached();
  },
  120000,
);
