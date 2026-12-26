/**
 * The constants that lowering accepts by their text alone (lower/plain-input.ts), against the cast
 * that reads them where a row takes them.
 *
 * Law: PostgreSQL reads a quoted constant while it analyses the statement, so a malformed one fails
 * without a row. A constant that is accepted unread must therefore be one its cast reads: the cast
 * is the authority here, and operator-sqlstate-pglite.test.ts compares the cast with PostgreSQL.
 *
 * Generated: texts of each type with their fields in and past their ranges, one character changed,
 * dropped or added, and empty texts.
 *
 * Limits: a plain text that is not accepted is no defect, only slower; `accepted` keeps the common
 * spellings. No cast to CHAR(n) is supported.
 */
import { afterAll, expect, it } from "vitest";
import { createReach, PLAIN_INPUT_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { ScalarExpr } from "../ir/ir.js";
import { textLiteral, decimalLiteral } from "../lower/literals.js";
import { plainInput, plainNumeric } from "../lower/plain-input.js";
import { evalConstScalar } from "../owner/const-eval.js";
import type { PhysicalType } from "../types.js";

const reach = createReach("plain constants", PLAIN_INPUT_REACH);
afterAll(() => {
  reach.assertReached();
});

const TYPES = {
  date: { kind: "date" },
  time: { kind: "time" },
  timestamp: { kind: "timestamp", zoned: false },
  timestamptz: { kind: "timestamp", zoned: true },
  float8: { kind: "float64" },
  real: { kind: "float32" },
  varchar: { kind: "text", maxLength: 12 },
} as const satisfies Record<string, PhysicalType>;
type Name = keyof typeof TYPES;

const read = (input: ScalarExpr, type: PhysicalType): boolean =>
  evalConstScalar({ op: "cast", input, type, assignment: true }, true).ok;

it.each<[Name, string[]]>([
  ["date", ["2024-02-28", "0001-01-01", "9999-12-31"]],
  ["time", ["00:00", "23:59:59", "12:30:00.123456"]],
  ["timestamp", ["2024-01-31 10:20", "2024-06-30T23:59:59.5", "2024-06-30"]],
  ["timestamptz", ["2024-01-31 10:20:30Z", "2024-01-31 10:20:30.25+05:30", "2024-01-31 10:20-08"]],
  ["float8", ["1", "-12.5", "0.001"]],
  ["varchar", ["", "twelve chars", "é"]],
])("accepts the common spellings of %s", (name, texts) => {
  for (const text of texts) expect(plainInput(text, TYPES[name]), text).toBe(true);
});

it.each(seedsFor("next-plain-input", [0xfc01, 0xfc02]))(
  "accepts only what the cast reads (seed %i)",
  (seed) => {
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    const one = <T>(values: readonly T[]): T => values[pick(values.length)] as T;
    const pad = (n: number, width = 2): string => String(n).padStart(width, "0");
    // A field of its range, at its ends, or just past them.
    const field = (low: number, high: number): string =>
      pad(random() < 0.15 ? one([low - 1, low, high, high + 1]) : low + pick(high - low + 1));
    const date = (): string =>
      `${pad(one([0, 1, 1900, 2023, 2024, 9999, 1 + pick(9999)]), 4)}-${field(1, 12)}-${field(1, 31)}`;
    const time = (): string =>
      `${field(0, 23)}:${field(0, 59)}${one(["", `:${field(0, 59)}`, `:${field(0, 59)}.${"123456789".slice(0, pick(9))}`])}`;
    const zone = (): string =>
      one(["", "Z", `${one(["+", "-"])}${field(0, 15)}`, `+${field(0, 15)}:${field(0, 59)}`]);
    const number = (): string =>
      `${one(["", "-", "+"])}${String(pick(10 ** one([1, 5, 9])))}${one(["", ".", `.${String(pick(1000))}`])}`;
    const words = (): string => one(["aé 😀b", "abcdef"]).repeat(3).slice(0, pick(15));
    const texts: Readonly<Record<Name, () => string>> = {
      date,
      time,
      timestamp: () => `${date()}${one([" ", "T", "  "])}${time()}${one(["", "", zone()])}`,
      timestamptz: () => `${date()}${one([" ", "T"])}${time()}${zone()}`,
      float8: number,
      real: number,
      varchar: words,
    };
    const spoiled = (text: string): string => {
      const at = pick(text.length + 1);
      return (
        text.slice(0, at) + one(["", ".", ":", "-", " ", "0", "x", "Z"]) + text.slice(at + pick(2))
      );
    };
    for (let n = 0; n < 40_000; n++) {
      reach.beginHistory();
      const name = one(Object.keys(TYPES) as Name[]);
      const made = texts[name]();
      const text = n % 200 === 0 ? "" : random() < 0.4 ? spoiled(made) : made;
      const type = TYPES[name];
      if (plainInput(text, type)) {
        reach.reach(`${name}: accepted`);
        // (The cast is a hundred times slower than the check: one of ten.)
        if (n % 10 === 0) expect(read(textLiteral(text), type), `${name} '${text}'`).toBe(true);
      } else if (n % 10 === 0 && !read(textLiteral(text), type)) reach.reach("malformed");
    }
    for (let n = 0; n < 6_000; n++) {
      const precision = 1 + pick(17);
      const type = { kind: "decimal", precision, scale: pick(precision + 1) } as const;
      const digits = 1 + pick(18);
      const coefficient =
        BigInt(one(["9".repeat(digits), `1${"0".repeat(digits - 1)}`, String(pick(1e9))])) *
        one([1n, -1n]);
      const scale = pick(8);
      const fits = plainNumeric(coefficient, scale, type);
      if (fits) reach.reach("numeric: accepted");
      const text = `${String(coefficient)} / 10^${String(scale)} as NUMERIC(${String(precision)}, ${String(type.scale)})`;
      if (fits) expect(read(decimalLiteral(coefficient, scale), type), text).toBe(true);
      else if (!read(decimalLiteral(coefficient, scale), type)) reach.reach("numeric: too large");
    }
  },
);
