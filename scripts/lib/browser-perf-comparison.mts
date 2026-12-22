/** Untimed comparison contract for analytics. The wire digest is evidence, not a verdict. */
import { canonicalValue, WrongResult } from "../browser-perf/page/canonical.ts";
import type { QueryAnswer } from "../browser-perf/protocol.ts";

export type ResultCheck = "match" | "tolerance" | "ties" | "mismatch" | "mismatch-unverifiable";
type Row = ReadonlyArray<number | string>;

export function isMismatch(check: ResultCheck | undefined): boolean {
  return check === "mismatch" || check === "mismatch-unverifiable";
}

/** Frozen #100 verdict for published 0.x, including its approximate dump fallback. */
export function compareLegacyResults(
  reference: QueryAnswer,
  candidate: QueryAnswer,
  ordered: boolean,
): ResultCheck {
  if (reference.hash !== undefined && reference.hash === candidate.hash) return "match";
  if (reference.dump === undefined || candidate.dump === undefined) return "mismatch-unverifiable";
  const a = reference.dump;
  const b = candidate.dump;
  if (a.length !== b.length) return "mismatch";
  const agree = (x: Row, y: Row): boolean =>
    x.length === y.length &&
    x.every((v, i) => {
      const w = y[i];
      return (
        v === w ||
        (typeof v === "number" &&
          typeof w === "number" &&
          Math.abs(v - w) <= Math.max(1e-6, 1e-9 * Math.max(Math.abs(v), Math.abs(w))))
      );
    });
  if (ordered && a.every((row, i) => agree(row, b[i] ?? []))) return "tolerance";
  const sortKey = (row: Row): string =>
    row.map((v) => (typeof v === "number" ? v.toPrecision(8) : v)).join("\u001f");
  const sortedA = [...a].sort((x, y) => (sortKey(x) < sortKey(y) ? -1 : 1));
  const sortedB = [...b].sort((x, y) => (sortKey(x) < sortKey(y) ? -1 : 1));
  if (sortedA.every((row, i) => agree(row, sortedB[i] ?? [])))
    return ordered ? "ties" : "tolerance";
  return "mismatch";
}

const binary64 = new DataView(new ArrayBuffer(8));
const abs = (n: bigint) => (n < 0n ? -n : n);

function withinOneUlp(actual: number, expected: number): boolean {
  if (!Number.isFinite(actual) || !Number.isFinite(expected)) return false;
  const rank = (v: number) => {
    binary64.setFloat64(0, Math.abs(v));
    const bits = binary64.getBigUint64(0);
    return v < 0 ? -bits : bits;
  };
  return abs(rank(actual) - rank(expected)) <= 1n;
}

type ReferenceValueCheck = (actual: unknown, reference: string, floatLimit?: number) => boolean;

const integerValue = (value: unknown): bigint | undefined => {
  if (typeof value === "bigint") return value;
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  if (typeof value === "string" && /^[+-]?\d+$/.test(value)) return BigInt(value);
  return undefined;
};

const integerMatches: ReferenceValueCheck = (actual, reference) => {
  const value = integerValue(actual);
  return value !== undefined && value === integerValue(reference);
};

const decimalPattern = /^[+-]?\d+(?:\.\d+)?$/;
const decimalMatches: ReferenceValueCheck = (actual, reference) => {
  const value = typeof actual === "bigint" ? String(actual) : actual;
  return (
    typeof value === "string" &&
    decimalPattern.test(value) &&
    decimalPattern.test(reference) &&
    canonicalValue(value, "decimal") === canonicalValue(reference, "decimal")
  );
};

const dateMatches: ReferenceValueCheck = (actual, reference) => {
  // The reference session is UTC. Canonical timestamps preserve fractional seconds, so
  // 00:00:00.000001 or a non-midnight UTC offset must not match a DATE.
  const value = actual instanceof Date ? actual.getTime() : actual;
  return (
    ((typeof value === "string" && /^\d{4}-\d{2}-\d{2}$/.test(value)) ||
      (typeof value === "number" && Number.isSafeInteger(value) && value % 86_400_000 === 0)) &&
    canonicalValue(value, "date") === canonicalValue(reference, "timestamp")
  );
};

const floatMatches: ReferenceValueCheck = (actual, reference, limit) => {
  const expected = Number(reference);
  return (
    typeof actual === "number" &&
    Number.isFinite(actual) &&
    Number.isFinite(expected) &&
    limit !== undefined &&
    Number.isFinite(limit) &&
    limit >= 0 &&
    Math.abs(actual - expected) <= limit
  );
};

const textMatches: ReferenceValueCheck = (actual, reference) => actual === reference;
const booleanMatches: ReferenceValueCheck = (actual, reference) =>
  (actual === true && reference === "t") || (actual === false && reference === "f");
const wallTime = /^(\d{4}-\d{2}-\d{2})[ T](\d{2}:\d{2}:\d{2})(?:\.(\d+))?$/;
const timestampMatches: ReferenceValueCheck = (actual, reference) => {
  const pg = wallTime.exec(reference);
  if (pg === null) return false;
  // Arrow stores zone-less calendar values in a UTC-shaped epoch number. Text has
  // no offset to apply and no calendar normalization: compare the fields directly.
  if (typeof actual === "number")
    return canonicalValue(actual, "timestamp") === canonicalValue(reference, "timestamp");
  const measured = typeof actual === "string" ? wallTime.exec(actual) : null;
  return (
    measured !== null &&
    measured[1] === pg[1] &&
    measured[2] === pg[2] &&
    (measured[3] ?? "").replace(/0+$/, "") === (pg[3] ?? "").replace(/0+$/, "")
  );
};
const timestamptzMatches: ReferenceValueCheck = (actual, reference) =>
  canonicalValue(actual, "timestamptz") === canonicalValue(reference, "timestamptz");

// Only spelling/width families are flattened here. Minnow's complete PG type (including
// typmod) is checked before selecting a value comparator.
function referenceType(type: string): string {
  if (/^(smallint|integer|bigint)$/.test(type)) return "integer";
  if (/^numeric(?:\(\d+,-?\d+\))?$/.test(type)) return "numeric";
  return type;
}

const minnowValueChecks = new Map<string, ReferenceValueCheck>([
  ["integer", integerMatches],
  ["numeric", (actual, reference) => typeof actual === "string" && actual === reference],
  ["double precision", floatMatches],
  ["date", dateMatches],
  ["timestamp without time zone", timestampMatches],
  ["timestamp with time zone", timestamptzMatches],
  ["text", textMatches],
  ["boolean", booleanMatches],
]);

// One directional table: [DuckDB SQL type, PostgreSQL reference type, comparison law].
// In particular neither the Arrow physical representation nor a query id grants a pairing.
const duckdbTypePairs: ReadonlyArray<readonly [string | RegExp, string, ReferenceValueCheck]> = [
  ["hugeint", "integer", integerMatches],
  ["bigint", "integer", integerMatches],
  ["integer", "integer", integerMatches],
  [/^decimal\(\d+,\d+\)$/, "numeric", decimalMatches],
  ["date", "date", dateMatches],
  ["date", "timestamp without time zone", dateMatches],
  ["date", "timestamp with time zone", dateMatches],
  [
    "double",
    "numeric",
    (actual, reference) =>
      typeof actual === "number" &&
      decimalPattern.test(reference) &&
      withinOneUlp(actual, Number(reference)),
  ],
  ["double", "double precision", floatMatches],
  ["timestamp", "timestamp without time zone", timestampMatches],
  ["timestamp with time zone", "timestamp with time zone", timestamptzMatches],
  ["varchar", "text", textMatches],
  ["boolean", "boolean", booleanMatches],
];

// SQLite has no result types, so a column is judged by the value law of PostgreSQL's type.
// Values reach these after `sqliteMeasuredValue`.
const sqliteNumericMatches: ReferenceValueCheck = (actual, reference) => {
  if (!decimalPattern.test(reference)) return false;
  // An integral value is SQLite's int64 (a number, or text past 2^53): compare it exactly.
  if (
    typeof actual === "bigint" ||
    (typeof actual === "string" && /^[+-]?\d+$/.test(actual)) ||
    (typeof actual === "number" &&
      Number.isSafeInteger(actual) &&
      /^[+-]?\d+(?:\.0+)?$/.test(reference))
  )
    return decimalMatches(String(actual), reference);
  if (typeof actual !== "number" || !Number.isFinite(actual)) return false;
  // Zero is judged against PG's exact decimal, not its binary64 conversion, which can underflow.
  if (/^[+-]?0+(?:\.0+)?$/.test(reference)) return actual === 0;
  const expected = Number(reference);
  if (!Number.isFinite(expected) || expected === 0) return false;
  // Below the smallest normal double the reference rounds to a subnormal with too few bits for a
  // relative bound: refuse rather than accept a value 65% away.
  if (Math.abs(expected) < 2.2250738585072014e-308) return false;
  // SQLite computes NUMERIC in binary64; allow summation-order error relative to the value.
  return Math.abs(actual - expected) <= 1e-9 * Math.abs(expected);
};

const leadingDay = /^(\d{4})-(\d{2})-(\d{2})(?![\d])/;
/** A real proleptic Gregorian day; `setUTCFullYear` keeps years below 100 as written. */
const validDay = (y: string, m: string, d: string): boolean => {
  const day = new Date(0);
  day.setUTCFullYear(Number(y), Number(m) - 1, Number(d));
  return (
    day.getUTCFullYear() === Number(y) &&
    day.getUTCMonth() === Number(m) - 1 &&
    day.getUTCDate() === Number(d)
  );
};
/** Refuses a measured calendar text naming a day that does not exist, before any parser can
 * normalize it (February 30 into March 2). */
const validCalendar =
  (check: ReferenceValueCheck): ReferenceValueCheck =>
  (actual, reference, limit) => {
    if (typeof actual === "string") {
      const day = leadingDay.exec(actual);
      if (day !== null && !validDay(day[1] ?? "", day[2] ?? "", day[3] ?? "")) return false;
    }
    return check(actual, reference, limit);
  };

const sqliteValueChecks = new Map<string, ReferenceValueCheck>([
  ["integer", integerMatches],
  ["numeric", sqliteNumericMatches],
  ["double precision", floatMatches],
  ["date", validCalendar(dateMatches)],
  ["timestamp without time zone", validCalendar(timestampMatches)],
  ["timestamp with time zone", validCalendar(timestamptzMatches)],
  ["text", textMatches],
  ["boolean", booleanMatches],
]);

const isoUtc = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}:\d{2}:\d{2}(?:\.\d+)?)Z$/;
/** SQLite stores what the lane loaded: ISO-8601 UTC text for instants and 0/1 for booleans.
 * Instants keep their calendar fields and fraction; anything malformed passes through
 * unchanged, so the column's value law refuses it. */
export function sqliteMeasuredValue(value: unknown, pgType: string): unknown {
  const type = referenceType(pgType);
  if (type === "boolean" && (value === 0 || value === 1)) return value === 1;
  if (typeof value !== "string") return value;
  const iso = isoUtc.exec(value);
  if (iso === null) return value;
  const [, y = "", m = "", d = "", time = ""] = iso;
  if (!validDay(y, m, d)) return value;
  if (type === "date") return /^00:00:00(?:\.0+)?$/.test(time) ? `${y}-${m}-${d}` : value;
  if (type === "timestamp without time zone") return `${y}-${m}-${d}T${time}`;
  return value;
}

/** Bind a measured column to PG's type once, then check each raw value without lossy coercion.
 * A float8 limit can only come from the PG reference's metadata, never the measured value. */
export function referenceValueCheck(
  engine: "minnow" | "duckdb" | "pglite" | "sqlite",
  actualType: string,
  pgType: string,
): ((actual: unknown, reference: string | null, floatLimit?: number) => boolean) | undefined {
  const type = referenceType(pgType);
  const check =
    engine === "sqlite"
      ? sqliteValueChecks.get(type)
      : // PGlite is PostgreSQL: like Minnow, it must return the reference's exact type.
        engine === "minnow" || engine === "pglite"
        ? actualType === pgType
          ? minnowValueChecks.get(type)
          : undefined
        : duckdbTypePairs.find(
            ([duck, pg]) =>
              pg === type &&
              (typeof duck === "string" ? duck === actualType : duck.test(actualType)),
          )?.[2];
  if (check === undefined) return undefined;
  return (actual, reference, limit) => {
    if (reference === null || actual === null) return reference === actual;
    try {
      return check(actual, reference, limit);
    } catch (error) {
      if (error instanceof WrongResult) return false;
      throw error;
    }
  };
}

/** Values of a listed known Minnow type defect (such as #87), judged in the type Minnow returned.
 * Used only to keep checking the rest of such a cell; the type mismatch itself still fails it. */
export function knownMismatchValueCheck(actualType: string, pgType: string) {
  const spelled =
    actualType === "double precision" ? "double" : actualType.replace(/^numeric/, "decimal");
  return referenceValueCheck("duckdb", spelled, pgType);
}
