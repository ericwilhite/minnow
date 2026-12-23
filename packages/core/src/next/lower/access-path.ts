/**
 * How one table is read: `keyLookup` when a unique key is fixed by constants (a point read,
 * ruling R6), `indexRange` when an ordered index bounds the rows selectively, else `scan` with
 * the conjuncts as its filter.
 *
 * Works on typed conjuncts over the table read's own positions (plan.ts `TableRead`), so it sees
 * exactly what the executor will evaluate: a comparison PostgreSQL resolves by widening the
 * column (`int4_col = 5000000000` compares `int8`) is never a key, and a key or bound is the
 * constant itself at the column's base type (review B6-p2a finding 1). Only lossless access is
 * chosen; every conjunct an access path does not answer stays a filter.
 *
 * ## Ranges (ir.ts `indexRange`)
 * - Only `ordered` indexes (never an enum's `equality` index), and only comparisons under the
 *   default byte-order collation (C8): text bounds with an explicit COLLATE stay filters.
 * - The bounds are an equality prefix of the index's columns, then at most one range on the
 *   next column (`<`, `<=`, `>`, `>=`; BETWEEN is two of them).
 * - Chosen when the estimated fraction of rows is at most `INDEX_RANGE_MAX_FRACTION`
 *   (statistics bounds and distinct counts when known; otherwise PostgreSQL's defaults:
 *   DEFAULT_EQ_SEL 0.005 for index range and non-scan estimates, SCAN_DEFAULT_EQ_SEL 0.25 for
 *   unanalyzed table-scan equalities, DEFAULT_INEQ_SEL 1/3 one-sided, DEFAULT_RANGE_INEQ_SEL
 *   0.005 two-sided).
 */
import type { ColumnDef, IndexDef, TableDef } from "../access/catalog.js";
import type { Rel, ScalarExpr } from "../ir/ir.js";
import { jsonExpression } from "../ir/json-expression.js";
import { samePhysicalType, type PhysicalType, type StatValue } from "../types.js";
import {
  civilFromDays,
  DATE_MAX,
  DATE_MIN,
  daysFromCivil,
  MICROS_PER_DAY_BIG,
  TIMESTAMP_END,
  TIMESTAMP_MIN,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
} from "../temporal.js";
import { arrayValueCount } from "../vector/array-value.js";
import type { Typed } from "./coerce.js";
import {
  dateLiteral,
  integerLiteralValue,
  isNullLiteral,
  textLiteral,
  timestampLiteral,
} from "./literals.js";
import {
  andOf,
  columnsIn,
  DEFAULT_TABLE_ROWS,
  required,
  type PlanBuilder,
  type TableRead,
} from "./plan.js";
import { conjunctsOf, identity } from "./tree.js";

/** Index ranges are chosen only when they keep at most this fraction of the table's rows. */
export const INDEX_RANGE_MAX_FRACTION = 0.05;
/**
 * Non-unique `= ANY(array)` lookups fetch rows randomly per matched locator, so they only beat
 * a vectorized columnar scan when one key matches a tiny fraction of the table.
 */
export const ARRAY_LOOKUP_MAX_KEY_FRACTION = 0.01;
/**
 * Static probe-count ceiling relative to table rows for literal `= ANY(array)` plans
 * (~75 µs/probe vs ~0.04–0.09 µs/row lazy-column scan; parameterized arrays use the same runtime gate).
 */
const ARRAY_LOOKUP_PROBE_ROWS_RATIO = 1800;
/** A list of this many keys or fewer is always looked up. */
const SMALL_KEY_LIST = 16;

const DEFAULT_EQ_SEL = 0.005;
/**
 * Equality selectivity for unanalyzed scan/filter cardinality estimates when neither a unique
 * constraint nor column distinctness statistics are available. Prevents low-cardinality filters
 * (e.g. status/category/segment) from collapsing fact-table row estimates below dimension tables
 * and inverting hash-join build sides.
 */
const SCAN_DEFAULT_EQ_SEL = 0.25;
const DEFAULT_INEQ_SEL = 1 / 3;
const DEFAULT_RANGE_INEQ_SEL = 0.005;

export interface AccessPath {
  readonly rel: Rel;
  readonly pointRead: boolean;
  /** Estimated output rows. */
  readonly rows: number;
}

/** Parameter keys may include explicit pure casts. */
function parameterKey(expr: ScalarExpr): boolean {
  return (
    expr.op === "param" ||
    (expr.op === "cast" && expr.assignment !== true && parameterKey(expr.input))
  );
}
/** A key input is a non-null literal, a parameter, or a supported pure cast. */
function isKey(expr: ScalarExpr): boolean {
  if (expr.op === "literal") return expr.value.validity === null;
  if (parameterKey(expr)) return true;
  return (
    expr.op === "cast" &&
    expr.assignment !== true &&
    expr.input.op === "literal" &&
    expr.input.type.kind === "text" &&
    expr.type.kind !== "text"
  );
}

const isNullKey = (expr: ScalarExpr): boolean =>
  isNullLiteral(expr) || (expr.op === "cast" && isNullKey(expr.input));

const sameBaseKind = (a: ScalarExpr, b: ScalarExpr) => a.type.kind === b.type.kind;

function indexBaseType(type: PhysicalType): PhysicalType {
  if (type.kind === "decimal") return { kind: "decimal", precision: null, scale: null };
  if (type.kind === "text") return { kind: "text" };
  return type;
}

/** Whether two types share an exact persisted equality-key encoding (no widening mismatch). */
export function sameIndexKeyType(a: PhysicalType, b: PhysicalType): boolean {
  if (a.kind === "json" || a.kind === "array" || a.kind === "locator") return false;
  return samePhysicalType(indexBaseType(a), indexBaseType(b));
}

function isEqLiteral(expr: ScalarExpr): boolean {
  if (
    expr.op !== "literal" ||
    expr.value.validity !== null ||
    expr.type.kind !== "text" ||
    expr.value.data.layout !== "varlen"
  )
    return false;
  const start = expr.value.data.offsets[0] ?? 0;
  const end = expr.value.data.offsets[1] ?? 0;
  return end - start === 1 && expr.value.data.bytes[start] === 0x3d;
}

/** Known element count for a literal encoded array expression, or null for parameters/casts. */
function literalArrayCount(expr: ScalarExpr): number | null {
  if (
    expr.op !== "literal" ||
    expr.type.kind !== "array" ||
    expr.value.validity !== null ||
    expr.value.data.layout !== "varlen"
  )
    return null;
  const start = expr.value.data.offsets[0] ?? 0;
  const end = expr.value.data.offsets[1] ?? 0;
  try {
    return arrayValueCount(expr.type.element, expr.value.data.bytes.subarray(start, end));
  } catch {
    return null;
  }
}

/** Upper bound on column distinctness from statistics (`distinct`, or integer/date `max - min + 1`). */
export function estimatedDistinct(
  table: TableRead["table"],
  columnId: number,
  builder: PlanBuilder,
): number | null {
  const colStats = builder.statistics.table(table.id)?.column(columnId) ?? null;
  if (colStats === null) return null;
  if (colStats.distinct !== null && colStats.distinct > 0) return colStats.distinct;
  const def = table.columns.find((candidate) => candidate.id === columnId);
  if (def?.type.kind === "int32" || def?.type.kind === "int64" || def?.type.kind === "date") {
    const min = numberOf(colStats.min);
    const max = numberOf(colStats.max);
    if (min !== null && max !== null && max >= min) return Math.max(1, max - min + 1);
  }
  return null;
}

/** Whether a literal array lookup is selective enough to beat a columnar scan at plan time. */
function arrayLookupCostOk(
  literalCount: number | null,
  singleKeyFraction: number | null,
  tableRows: number | null,
  uniqueFull: boolean,
): boolean {
  if (
    !uniqueFull &&
    singleKeyFraction !== null &&
    singleKeyFraction > ARRAY_LOOKUP_MAX_KEY_FRACTION
  )
    return false;
  if (literalCount === null || literalCount === 0) return true;
  // Without real table statistics, leave the probe-count decision to the runtime adaptive gate
  // (which observes the exact `liveRowCount`) instead of throttling against `DEFAULT_TABLE_ROWS`.
  if (tableRows === null) return true;
  const maxProbes = Math.max(8, Math.floor(tableRows / ARRAY_LOOKUP_PROBE_ROWS_RATIO));
  if (literalCount > maxProbes) return false;
  if (
    !uniqueFull &&
    singleKeyFraction !== null &&
    literalCount * singleKeyFraction > ARRAY_LOOKUP_MAX_KEY_FRACTION
  )
    return false;
  return true;
}

/** A dynamic array key input: a non-null array literal, a parameter, or a pure non-assignment cast. */
function isArrayKey(expr: ScalarExpr): boolean {
  if (expr.type.kind !== "array") return false;
  if (expr.op === "literal") return expr.value.validity === null;
  if (parameterKey(expr)) return true;
  return (
    expr.op === "cast" &&
    expr.assignment !== true &&
    ((expr.input.op === "literal" &&
      expr.input.value.validity === null &&
      expr.input.type.kind === "text") ||
      isArrayKey(expr.input))
  );
}

export interface KeyBound {
  readonly key: ScalarExpr;
  readonly inclusive: boolean;
  /** Index of the consumed conjunct, or null for a derived conservative bound (keep residual). */
  readonly conjunct: number | null;
}

/** What the conjuncts say about each read position. */
export interface Facts {
  readonly nonNull: Set<number>;
  readonly equal: Map<number, { readonly key: ScalarExpr; readonly conjunct: number }>;
  readonly lists: Map<number, { readonly keys: readonly ScalarExpr[]; readonly conjunct: number }>;
  readonly arrays: Map<number, { readonly array: ScalarExpr; readonly conjunct: number }>;
  readonly lower: Map<number, KeyBound>;
  readonly upper: Map<number, KeyBound>;
}

/**
 * Whether a comparison under `collation` is byte comparison, the only order and equality the
 * index keys encode (C8). This is exactly the executor's accepted set (exec/kernels/compare.ts
 * `checkComparable`, exec/kernels/compile.ts IN): a predicate under any other collation stays
 * in place, so the index never consumes it and the executor reports its typed refusal.
 */
export function byteCollation(collation: string | null): boolean {
  return collation === null || collation === "C" || collation === "default";
}

const textDecoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

/**
 * Tightest valid UTF-8 string strictly greater than every string starting with `prefix`
 * (in both UTF-8 byte order and Unicode code-point order), or null when every code point
 * in `prefix` is U+10FFFF.
 */
function prefixUpperBound(prefix: string): string | null {
  let end = prefix.length;
  while (end > 0) {
    let start = end - 1;
    const low = prefix.charCodeAt(start);
    if (low >= 0xdc00 && low <= 0xdfff && start > 0) {
      const high = prefix.charCodeAt(start - 1);
      if (high >= 0xd800 && high <= 0xdbff) start -= 1;
    }
    const cp = prefix.codePointAt(start);
    if (cp !== undefined && cp < 0x10ffff) {
      const next = cp === 0xd7ff ? 0xe000 : cp + 1;
      return prefix.slice(0, start) + String.fromCodePoint(next);
    }
    end = start;
  }
  return null;
}

/**
 * Extracts conservative byte-order range bounds from a constant-prefix `col LIKE 'prefix...'`
 * predicate over a non-fixed `TEXT`/`VARCHAR` column under a byte collation.
 * Returns null for `ILIKE`, `NOT LIKE`, `SIMILAR TO`, non-literal patterns, invalid or trailing
 * escapes (which may raise 22025 at execution time), or empty prefixes.
 */
function likePrefixBounds(expr: Extract<ScalarExpr, { op: "like" }>): {
  readonly lower: ScalarExpr;
  readonly upper: ScalarExpr | null;
  readonly exact: boolean;
} | null {
  if (expr.mode !== "like" || expr.negated) return null;
  if (!byteCollation(expr.collation ?? null)) return null;
  if (expr.arg.op !== "column" || expr.arg.type.kind !== "text" || expr.arg.type.fixed === true)
    return null;
  if (
    expr.pattern.op !== "literal" ||
    expr.pattern.type.kind !== "text" ||
    expr.pattern.value.validity !== null ||
    expr.pattern.value.data.layout !== "varlen"
  )
    return null;
  const esc = expr.escape ?? "\\";
  const escCp = esc.length === 0 ? -1 : (esc.codePointAt(0) ?? -1);
  if (esc.length !== 0 && esc.length !== (escCp > 65535 ? 2 : 1)) return null;
  const data = expr.pattern.value.data;
  const bytes = data.bytes.subarray(data.offsets[0] ?? 0, data.offsets[1] ?? 0);
  let pattern: string;
  try {
    pattern = textDecoder.decode(bytes);
  } catch {
    return null;
  }
  let prefix = "";
  let inPrefix = true;
  let exact = true;
  let i = 0;
  while (i < pattern.length) {
    const cp = pattern.codePointAt(i);
    if (cp === undefined) return null;
    const step = cp > 0xffff ? 2 : 1;
    if (cp === escCp) {
      i += step;
      // Leave trailing-escape patterns on the scan/filter so execution raises 22025 if reached.
      if (i >= pattern.length) return null;
      const escaped = pattern.codePointAt(i);
      if (escaped === undefined) return null;
      const escapedStep = escaped > 0xffff ? 2 : 1;
      if (inPrefix) prefix += pattern.slice(i, i + escapedStep);
      i += escapedStep;
      continue;
    }
    if (cp === 37 || cp === 95) {
      inPrefix = false;
      exact = false;
      i += step;
      continue;
    }
    if (inPrefix) prefix += pattern.slice(i, i + step);
    i += step;
  }
  if (prefix.length === 0) return null;
  if (exact) {
    const lit = textLiteral(prefix);
    return { lower: lit, upper: lit, exact: true };
  }
  const upperText = prefixUpperBound(prefix);
  return {
    lower: textLiteral(prefix),
    upper: upperText === null ? null : textLiteral(upperText),
    exact: false,
  };
}

const CALENDAR_DATE_TRUNC_UNITS: ReadonlySet<string> = new Set([
  "year",
  "quarter",
  "month",
  "week",
  "day",
  "hour",
  "minute",
  "second",
]);

function textLiteralValue(expr: ScalarExpr): string | null {
  if (
    expr.op !== "literal" ||
    expr.type.kind !== "text" ||
    expr.value.validity !== null ||
    expr.value.data.layout !== "varlen"
  ) {
    return null;
  }
  const data = expr.value.data;
  try {
    return textDecoder.decode(data.bytes.subarray(data.offsets[0] ?? 0, data.offsets[1] ?? 0));
  } catch {
    return null;
  }
}

function exactIntegerLiteral(expr: ScalarExpr): number | null {
  let cur = expr;
  while (cur.op === "cast" && cur.assignment !== true) cur = cur.input;
  if (cur.op !== "literal" || cur.value.validity !== null) return null;
  const intVal = integerLiteralValue(cur);
  if (intVal !== null) {
    const n = Number(intVal);
    return Number.isSafeInteger(n) ? n : null;
  }
  const data = cur.value.data;
  if (data.layout === "f64" || data.layout === "f32") {
    const v = data.values[0];
    return v !== undefined && Number.isInteger(v) && Number.isSafeInteger(v) ? v : null;
  }
  if (data.layout === "decimal") {
    if (data.specials !== null && (data.specials[0] ?? 0) !== 0) return null;
    const scale = data.scale ?? data.scales?.[0] ?? 0;
    if (data.coefficients.repr === "int128") return null;
    const coeff =
      data.coefficients.repr === "wide"
        ? (data.coefficients.values[0] ?? 0n)
        : data.coefficients.repr === "safe"
          ? BigInt(data.coefficients.values[0] ?? 0)
          : (data.coefficients.values[0] ?? 0n);
    if (scale === 0) {
      const n = Number(coeff);
      return Number.isSafeInteger(n) ? n : null;
    }
    const factor = 10n ** BigInt(scale);
    if (coeff % factor !== 0n) return null;
    const whole = coeff / factor;
    const n = Number(whole);
    return Number.isSafeInteger(n) ? n : null;
  }
  return null;
}

function finiteTimestampLiteralMicros(expr: ScalarExpr): { micros: bigint; zoned: boolean } | null {
  if (expr.op !== "literal" || expr.type.kind !== "timestamp" || expr.value.validity !== null) {
    return null;
  }
  if (expr.value.data.layout !== "int64") return null;
  const micros =
    expr.value.data.values.repr === "safe"
      ? BigInt(expr.value.data.values.values[0] ?? 0)
      : (expr.value.data.values.values[0] ?? 0n);
  if (
    micros === TIMESTAMP_NEG_INFINITY ||
    micros === TIMESTAMP_POS_INFINITY ||
    micros < TIMESTAMP_MIN ||
    micros >= TIMESTAMP_END
  ) {
    return null;
  }
  return { micros, zoned: expr.type.zoned };
}

function floorDivBig(a: bigint, b: bigint): bigint {
  let q = a / b;
  if (a % b !== 0n && a < 0n !== b < 0n) q -= 1n;
  return q;
}

function calendarTruncBoundsMicros(
  unit: string,
  micros: bigint,
): { start: bigint; end: bigint } | null {
  const days = Number(floorDivBig(micros, MICROS_PER_DAY_BIG));
  const timeOfDay = micros - BigInt(days) * MICROS_PER_DAY_BIG;
  const [year, month] = civilFromDays(days);
  if (unit === "year") {
    const start = BigInt(daysFromCivil(year, 1, 1)) * MICROS_PER_DAY_BIG;
    if (start !== micros) return null;
    const end = BigInt(daysFromCivil(year + 1, 1, 1)) * MICROS_PER_DAY_BIG;
    return { start, end };
  }
  if (unit === "quarter") {
    const qMonth = Math.floor((month - 1) / 3) * 3 + 1;
    const start = BigInt(daysFromCivil(year, qMonth, 1)) * MICROS_PER_DAY_BIG;
    if (start !== micros) return null;
    const nextMonth = qMonth + 3;
    const end =
      BigInt(daysFromCivil(nextMonth > 12 ? year + 1 : year, nextMonth > 12 ? 1 : nextMonth, 1)) *
      MICROS_PER_DAY_BIG;
    return { start, end };
  }
  if (unit === "month") {
    const start = BigInt(daysFromCivil(year, month, 1)) * MICROS_PER_DAY_BIG;
    if (start !== micros) return null;
    const end =
      BigInt(daysFromCivil(month === 12 ? year + 1 : year, month === 12 ? 1 : month + 1, 1)) *
      MICROS_PER_DAY_BIG;
    return { start, end };
  }
  if (unit === "week") {
    // PostgreSQL epoch 2000-01-01 was Saturday (ISO weekday 6 -> offset 5 from Monday).
    const isoOffset = (((days + 5) % 7) + 7) % 7;
    const mondayDays = days - isoOffset;
    const start = BigInt(mondayDays) * MICROS_PER_DAY_BIG;
    if (start !== micros) return null;
    return { start, end: start + 7n * MICROS_PER_DAY_BIG };
  }
  if (unit === "day") {
    if (timeOfDay !== 0n) return null;
    return { start: micros, end: micros + MICROS_PER_DAY_BIG };
  }
  const step =
    unit === "hour"
      ? 3_600_000_000n
      : unit === "minute"
        ? 60_000_000n
        : unit === "second"
          ? 1_000_000n
          : null;
  if (step === null || timeOfDay % step !== 0n) return null;
  return { start: micros, end: micros + step };
}

/**
 * Typed calendar range bounds for `EXTRACT(YEAR FROM col) = N` and `DATE_TRUNC(unit, col) = lit`.
 * Only fires when the column's physical type is `date`, `timestamp`, or `timestamptz` (never
 * `interval`), uses proleptic Gregorian arithmetic (`temporal.ts`, no JS `Date.UTC` 2-digit year
 * bug), and returns conservative bounds (`conjunct: null`) so the original predicate stays as a
 * residual filter.
 *
 * NOTE: `timestamptz` (`zoned: true`) bounds assume Minnow's fixed UTC session timezone so
 * calendar year / `DATE_TRUNC` boundaries align with UTC midnight. If non-UTC session timezones
 * are ever introduced, `zoned` columns must either convert bounds via the session timezone or
 * skip this rewrite.
 */
function calendarEqualityBounds(
  expr: Extract<ScalarExpr, { op: "compare" }>,
): { readonly position: number; readonly lower: ScalarExpr; readonly upper: ScalarExpr } | null {
  if (expr.cmp !== "=") return null;
  let call: Extract<ScalarExpr, { op: "call" }> | null = null;
  let other: ScalarExpr | null = null;
  if (expr.left.op === "call") {
    call = expr.left;
    other = expr.right;
  } else if (expr.right.op === "call") {
    call = expr.right;
    other = expr.left;
  }
  if (call === null || other === null || call.args.length !== 2) return null;
  const [unitExpr, targetExpr] = call.args;
  if (unitExpr === undefined || targetExpr === undefined) return null;
  const unitText = textLiteralValue(unitExpr)?.toLowerCase();
  if (unitText === undefined) return null;
  if ((call.fn === "extract" || call.fn === "date_part") && unitText === "year") {
    if (targetExpr.op !== "column") return null;
    const year = exactIntegerLiteral(other);
    if (year === null || year < 1 || year > 9999) return null;
    const startDays = daysFromCivil(year, 1, 1);
    const endDays = daysFromCivil(year + 1, 1, 1);
    if (targetExpr.type.kind === "date") {
      if (startDays < DATE_MIN || endDays > DATE_MAX) return null;
      return {
        position: targetExpr.index,
        lower: dateLiteral(startDays),
        upper: dateLiteral(endDays),
      };
    }
    if (targetExpr.type.kind === "timestamp") {
      const startUs = BigInt(startDays) * MICROS_PER_DAY_BIG;
      const endUs = BigInt(endDays) * MICROS_PER_DAY_BIG;
      if (startUs < TIMESTAMP_MIN || endUs >= TIMESTAMP_END) return null;
      return {
        position: targetExpr.index,
        lower: timestampLiteral(startUs, targetExpr.type.zoned),
        upper: timestampLiteral(endUs, targetExpr.type.zoned),
      };
    }
    return null;
  }
  if (call.fn === "date_trunc" && CALENDAR_DATE_TRUNC_UNITS.has(unitText)) {
    const lit = finiteTimestampLiteralMicros(other);
    if (lit === null) return null;
    const bounds = calendarTruncBoundsMicros(unitText, lit.micros);
    if (bounds === null || bounds.start < TIMESTAMP_MIN || bounds.end >= TIMESTAMP_END) return null;
    if (targetExpr.op === "column" && targetExpr.type.kind === "timestamp") {
      if (targetExpr.type.zoned !== lit.zoned) return null;
      return {
        position: targetExpr.index,
        lower: timestampLiteral(bounds.start, targetExpr.type.zoned),
        upper: timestampLiteral(bounds.end, targetExpr.type.zoned),
      };
    }
    if (
      targetExpr.op === "cast" &&
      targetExpr.type.kind === "timestamp" &&
      targetExpr.type.zoned === lit.zoned &&
      targetExpr.input.op === "column" &&
      targetExpr.input.type.kind === "date" &&
      bounds.start % MICROS_PER_DAY_BIG === 0n &&
      bounds.end % MICROS_PER_DAY_BIG === 0n
    ) {
      const startDays = Number(bounds.start / MICROS_PER_DAY_BIG);
      const endDays = Number(bounds.end / MICROS_PER_DAY_BIG);
      if (startDays < DATE_MIN || endDays > DATE_MAX) return null;
      return {
        position: targetExpr.input.index,
        lower: dateLiteral(startDays),
        upper: dateLiteral(endDays),
      };
    }
  }
  return null;
}

type Comparison = Extract<ScalarExpr, { op: "compare" }>["cmp"];
const FLIPPED = { "<": ">", "<=": ">=", ">": "<", ">=": "<=", "=": "=", "<>": "<>" } as const;

/** `expr` as `column cmp key`, when an index of the column orders by that comparison. */
function keyComparison(
  expr: ScalarExpr,
): { readonly position: number; readonly cmp: Comparison; readonly key: ScalarExpr } | null {
  if (expr.op !== "compare") return null;
  const [column, key, cmp] =
    expr.left.op === "column" && isKey(expr.right)
      ? [expr.left, expr.right, expr.cmp]
      : expr.right.op === "column" && isKey(expr.left)
        ? [expr.right, expr.left, FLIPPED[expr.cmp]]
        : [null, null, null];
  // Byte equality and order are index equality and order only under a byte collation (C8).
  if (column === null || !sameBaseKind(column, key) || !byteCollation(expr.collation)) return null;
  return { position: column.index, cmp, key };
}

/**
 * The bound every branch of an OR puts on one column: `at < x OR (at = x AND id < y)` implies
 * `at <= x`. That is how `(at, id) < (x, y)` lowers, the condition of keyset paging.
 */
function impliedBound(or: readonly ScalarExpr[]): {
  readonly position: number;
  readonly side: "lower" | "upper";
  readonly key: ScalarExpr;
  readonly inclusive: boolean;
} | null {
  const branches = or.map((branch) =>
    conjunctsOf(branch).flatMap((expr) => keyComparison(expr) ?? []),
  );
  const [first, ...others] = branches;
  if (first === undefined || others.length === 0) return null;
  for (const { position, key } of first) {
    const same = identity(key);
    const compared = branches.map((branch) =>
      branch.filter((one) => one.position === position && identity(one.key) === same),
    );
    for (const [side, strict] of [
      ["upper", "<"],
      ["lower", ">"],
    ] as const) {
      const cmps = compared.map(
        (branch) =>
          branch.find(({ cmp }) => cmp === strict || cmp === "=" || cmp === `${strict}=`)?.cmp,
      );
      if (cmps.every((cmp) => cmp !== undefined))
        return { position, side, key, inclusive: cmps.some((cmp) => cmp !== strict) };
    }
  }
  return null;
}

/** `x IS TRUE` keeps the rows `x` does. */
function conditionOf(expr: ScalarExpr): ScalarExpr {
  if (expr.op !== "distinctFrom" || !expr.negated) return expr;
  const { right } = expr;
  return right.op === "literal" &&
    right.type.kind === "bool" &&
    right.value.validity === null &&
    right.value.data.layout === "bool" &&
    (right.value.data.values[0] ?? 0) % 2 === 1
    ? expr.left
    : expr;
}

export function factsOf(conjuncts: readonly Typed[]): Facts {
  const facts: Facts = {
    nonNull: new Set(),
    equal: new Map(),
    lists: new Map(),
    arrays: new Map(),
    lower: new Map(),
    upper: new Map(),
  };
  for (const [index, conjunct] of conjuncts.entries()) {
    const expr = conditionOf(conjunct.expr);
    if (expr.op === "or") {
      const bound = impliedBound(expr.args);
      if (bound === null) continue;
      const { position, side, key, inclusive } = bound;
      facts.nonNull.add(position);
      if (!facts[side].has(position)) facts[side].set(position, { key, inclusive, conjunct: null });
      continue;
    }
    if (expr.op === "isNull" && expr.negated && expr.arg.op === "column")
      facts.nonNull.add(expr.arg.index);
    if (expr.op === "call" && expr.fn === "array_any" && expr.args.length === 3) {
      const [left, right, cmp] = expr.args;
      if (left?.op === "column") {
        // `NULL cmp ANY(array)` is FALSE (empty array) or NULL, never TRUE.
        facts.nonNull.add(left.index);
        // Non-byte collations lower as 4-arg `array_any(left, right, cmp, collation)` and stay
        // on the scan/filter so the kernel raises its typed UnsupportedPlanError.
        if (
          right !== undefined &&
          cmp !== undefined &&
          isEqLiteral(cmp) &&
          right.type.kind === "array" &&
          sameIndexKeyType(left.type, right.type.element) &&
          isArrayKey(right) &&
          !facts.arrays.has(left.index)
        )
          facts.arrays.set(left.index, { array: right, conjunct: index });
      }
      continue;
    }
    if (expr.op === "inList" && !expr.negated && expr.arg.op === "column") {
      const position = expr.arg.index;
      if (expr.list.length > 0) facts.nonNull.add(position);
      // A NULL in the list selects no row.
      const keys = expr.list.filter((item) => !isNullKey(item));
      if (
        keys.length > 0 &&
        byteCollation(expr.collation) &&
        keys.every((item) => isKey(item) && sameBaseKind(item, expr.arg))
      )
        if (!facts.lists.has(position)) facts.lists.set(position, { keys, conjunct: index });
      continue;
    }
    if (expr.op === "like") {
      const bounds = likePrefixBounds(expr);
      if (bounds !== null && expr.arg.op === "column") {
        const position = expr.arg.index;
        facts.nonNull.add(position);
        if (!facts.lower.has(position)) {
          facts.lower.set(position, { key: bounds.lower, inclusive: true, conjunct: null });
        }
        if (bounds.upper !== null && !facts.upper.has(position)) {
          facts.upper.set(position, {
            key: bounds.upper,
            inclusive: bounds.exact,
            conjunct: null,
          });
        }
      }
      continue;
    }
    if (expr.op !== "compare") continue;
    const calendar = calendarEqualityBounds(expr);
    if (calendar !== null) {
      facts.nonNull.add(calendar.position);
      if (!facts.lower.has(calendar.position)) {
        facts.lower.set(calendar.position, {
          key: calendar.lower,
          inclusive: true,
          conjunct: null,
        });
      }
      if (!facts.upper.has(calendar.position)) {
        facts.upper.set(calendar.position, {
          key: calendar.upper,
          inclusive: false,
          conjunct: null,
        });
      }
      continue;
    }
    if (expr.left.op === "column") facts.nonNull.add(expr.left.index);
    if (expr.right.op === "column") facts.nonNull.add(expr.right.index);
    const comparison = keyComparison(expr);
    if (comparison === null) continue;
    const { position, cmp, key: keySide } = comparison;
    if (cmp === "=") {
      if (!facts.equal.has(position)) facts.equal.set(position, { key: keySide, conjunct: index });
      continue;
    }
    if (cmp === ">" || cmp === ">=") {
      if (!facts.lower.has(position))
        facts.lower.set(position, { key: keySide, inclusive: cmp === ">=", conjunct: index });
    } else if (cmp === "<" || cmp === "<=") {
      if (!facts.upper.has(position))
        facts.upper.set(position, { key: keySide, inclusive: cmp === "<=", conjunct: index });
    }
  }
  return facts;
}

/** A stable identity of a key constant, to read each distinct key tuple once. */
function keyIdentity(expr: ScalarExpr): string | null {
  if (expr.op === "param") return `p${String(expr.slot)}`;
  const integer = integerLiteralValue(expr);
  if (integer !== null) return `i${String(integer)}`;
  if (expr.op === "literal" && expr.value.data.layout === "varlen") {
    const data = expr.value.data;
    return `t${new TextDecoder("utf-8", { ignoreBOM: true }).decode(data.bytes.subarray(data.offsets[0] ?? 0, data.offsets[1] ?? 0))}`;
  }
  return null;
}

function dedupe(tuples: ReadonlyArray<readonly ScalarExpr[]>): Array<readonly ScalarExpr[]> {
  const seen = new Set<string>();
  const out: Array<readonly ScalarExpr[]> = [];
  for (const tuple of tuples) {
    const parts = tuple.map(keyIdentity);
    const identity = parts.every((part) => part !== null) ? parts.join("\u0000") : null;
    if (identity !== null) {
      if (seen.has(identity)) continue;
      seen.add(identity);
    }
    out.push(tuple);
  }
  return out;
}

function numberOf(value: StatValue | null): number | null {
  if (typeof value === "number") return value;
  if (typeof value === "bigint") return Number(value);
  return null;
}

/** Estimated fraction of rows a range on one column keeps (statistics bounds, else defaults). */
function rangeFraction(
  def: ColumnDef,
  lower: KeyBound | undefined,
  upper: KeyBound | undefined,
  builder: PlanBuilder,
  tableId: number,
): number {
  const stats = builder.statistics.table(tableId)?.column(def.id) ?? null;
  const min = numberOf(stats?.min ?? null);
  const max = numberOf(stats?.max ?? null);
  const at = (bound: KeyBound | undefined): number | null => {
    if (bound === undefined) return null;
    const value = integerLiteralValue(bound.key);
    return value === null ? null : Number(value);
  };
  const low = at(lower);
  const high = at(upper);
  if (
    min !== null &&
    max !== null &&
    max > min &&
    (lower === undefined || low !== null) &&
    (upper === undefined || high !== null)
  ) {
    const from = Math.max(min, low ?? min);
    const to = Math.min(max, high ?? max);
    return Math.max(0, Math.min(1, (to - from) / (max - min)));
  }
  if (lower !== undefined && upper !== undefined) return DEFAULT_RANGE_INEQ_SEL;
  return DEFAULT_INEQ_SEL;
}

/**
 * The access path of `read` under `conjuncts` (typed over the read's positions). `locator`: the
 * output also carries the row locator, last.
 */
export function accessPath(
  read: TableRead,
  conjuncts: readonly Typed[],
  builder: PlanBuilder,
  locator: boolean,
  indexLimit?: number,
): AccessPath {
  const table = read.table;
  const facts = factsOf(indexLimit === undefined ? conjuncts : conjuncts.slice(0, indexLimit));
  const positionOf = (columnId: number): number | undefined => {
    const position = read.columns.indexOf(columnId);
    return position === -1 ? undefined : position;
  };
  const tableStats = builder.statistics.table(table.id);
  const knownTableRows = tableStats?.rowCount ?? null;
  const tableRows = knownTableRows ?? DEFAULT_TABLE_ROWS;
  const output = read.output(locator);
  const residual = (used: ReadonlySet<number>): ScalarExpr | null =>
    andOf(conjuncts.filter((_, index) => !used.has(index)));
  const withFilter = (rel: Rel, used: ReadonlySet<number>): Rel => {
    const predicate = residual(used);
    return predicate === null
      ? rel
      : { op: "filter", id: builder.id(), input: rel, predicate, output };
  };

  // 1. A unique index fully fixed by equalities (or one column by an IN list): keyLookup.
  const unique = table.indexes
    .filter((index) => index.unique && index.invalid !== true)
    .sort((a, b) => Number(b.role === "primary") - Number(a.role === "primary"));
  for (const index of unique) {
    const positions = index.columnIds.map(positionOf);
    if (positions.some((position) => position === undefined)) continue;
    const fixed = positions as number[];
    let tuples: Array<readonly ScalarExpr[]> | null = null;
    let used = new Set<number>();
    if (fixed.every((position) => facts.equal.has(position))) {
      tuples = [
        fixed.map((position) => required(facts.equal.get(position)?.key, "an equality key")),
      ];
      used = new Set(fixed.map((position) => facts.equal.get(position)?.conjunct ?? -1));
    } else if (fixed.length >= 1) {
      const last = fixed[fixed.length - 1];
      const prefixPositions = fixed.slice(0, -1);
      const list = last === undefined ? undefined : facts.lists.get(last);
      if (list !== undefined && prefixPositions.every((position) => facts.equal.has(position))) {
        const prefix = prefixPositions.map((position) =>
          required(facts.equal.get(position)?.key, "an equality key"),
        );
        tuples = list.keys.map((key) => [...prefix, key]);
        used = new Set([
          ...prefixPositions.map((position) => facts.equal.get(position)?.conjunct ?? -1),
          list.conjunct,
        ]);
      }
    }
    if (tuples === null) continue;
    const keys = dedupe(tuples);
    if (keys.length > SMALL_KEY_LIST) {
      builder.dependsOnStatistics();
      // One scan reads this many rows sooner than the index finds them one by one.
      if (!arrayLookupCostOk(keys.length, null, knownTableRows, true)) continue;
    }
    const lookup: Rel = {
      op: "keyLookup",
      id: builder.id(),
      tableId: table.id,
      indexId: index.id,
      keys,
      columns: [...read.columns],
      ...(locator ? { emitLocator: true } : {}),
      output,
    };
    return { rel: withFilter(lookup, used), pointRead: true, rows: keys.length };
  }

  // 1b. A unique index fully fixed by leading equalities + `= ANY(array)` on the last column.
  if (facts.arrays.size > 0) {
    for (const index of unique) {
      const positions = index.columnIds.map(positionOf);
      if (positions.some((position) => position === undefined)) continue;
      const fixed = positions as number[];
      const last = fixed[fixed.length - 1];
      if (last === undefined) continue;
      const arrayFact = facts.arrays.get(last);
      if (arrayFact === undefined) continue;
      const prefixPositions = fixed.slice(0, -1);
      if (!prefixPositions.every((position) => facts.equal.has(position))) continue;
      const literalCount = literalArrayCount(arrayFact.array);
      if (literalCount !== null) builder.dependsOnStatistics();
      if (
        !arrayLookupCostOk(
          literalCount,
          knownTableRows === null ? null : 1 / Math.max(1, knownTableRows),
          knownTableRows,
          true,
        )
      )
        continue;
      const prefix = prefixPositions.map((position) =>
        required(facts.equal.get(position)?.key, "an equality key"),
      );
      const used = new Set<number>([
        ...prefixPositions.map((position) => facts.equal.get(position)?.conjunct ?? -1),
        arrayFact.conjunct,
      ]);
      const lookup: Rel = {
        op: "keyLookup",
        id: builder.id(),
        tableId: table.id,
        indexId: index.id,
        keys: prefix.length === 0 ? [] : [prefix],
        arrayKeys: arrayFact.array,
        columns: [...read.columns],
        ...(locator ? { emitLocator: true } : {}),
        output,
      };
      const estimatedRows =
        literalCount !== null
          ? Math.max(1, Math.min(tableRows, literalCount))
          : Math.max(1, Math.min(tableRows, 10));
      return {
        rel: withFilter(lookup, used),
        pointRead: false,
        rows: estimatedRows,
      };
    }
  }

  // 2. An ordered index bounding few rows: indexRange.
  let best: {
    index: IndexDef;
    fraction: number;
    matchedCols: number;
    rel: Rel;
    used: Set<number>;
  } | null = null;
  for (const index of table.indexes) {
    if (index.kind !== "ordered" || index.invalid === true) continue;
    // Native indexes omit a tuple with ANY null component. A prefix/range may
    // therefore cover the predicate only when every indexed column is either
    // declared NOT NULL or constrained by a strict comparison, IN, or IS NOT NULL.
    // A residual conjunct supplies the same proof even outside the chosen bounds.
    if (
      index.columnIds.some((id) => {
        const column = table.columns.find((candidate) => candidate.id === id);
        const position = positionOf(id);
        return (
          column?.nullable !== false && (position === undefined || !facts.nonNull.has(position))
        );
      })
    )
      continue;
    const prefix: ScalarExpr[] = [];
    const used = new Set<number>();
    let fraction = 1;
    let next: ColumnDef | undefined;
    for (const columnId of index.columnIds) {
      const position = positionOf(columnId);
      const def = table.columns.find((candidate) => candidate.id === columnId);
      const equal = position === undefined ? undefined : facts.equal.get(position);
      if (equal === undefined || def === undefined) {
        next = def;
        break;
      }
      prefix.push(equal.key);
      used.add(equal.conjunct);
      const distinct = builder.statistics.table(table.id)?.column(columnId)?.distinct ?? null;
      fraction *= distinct !== null && distinct > 0 ? 1 / distinct : DEFAULT_EQ_SEL;
    }
    const position = next === undefined ? undefined : positionOf(next.id);
    const lower = position === undefined ? undefined : facts.lower.get(position);
    const upper = position === undefined ? undefined : facts.upper.get(position);
    if (prefix.length === 0 && lower === undefined && upper === undefined) continue;
    // A range is costed against the scan: the choice depends on the statistics.
    builder.dependsOnStatistics();
    if (next !== undefined && (lower !== undefined || upper !== undefined)) {
      fraction *= rangeFraction(next, lower, upper, builder, table.id);
      if (lower !== undefined && lower.conjunct !== null) used.add(lower.conjunct);
      if (upper !== undefined && upper.conjunct !== null) used.add(upper.conjunct);
    }
    if (fraction > INDEX_RANGE_MAX_FRACTION || (best !== null && fraction >= best.fraction))
      continue;
    const bound = (range: KeyBound | undefined) =>
      prefix.length === 0 && range === undefined
        ? null
        : {
            keys: range === undefined ? prefix : [...prefix, range.key],
            inclusive: range?.inclusive ?? true,
          };
    const rel: Rel = {
      op: "indexRange",
      id: builder.id(),
      tableId: table.id,
      indexId: index.id,
      lower: bound(lower),
      upper: bound(upper),
      equal: prefix.length,
      descending: false,
      columns: [...read.columns],
      emitLocator: locator,
      output,
    };
    best = {
      index,
      fraction,
      matchedCols: prefix.length + (lower !== undefined || upper !== undefined ? 1 : 0),
      rel,
      used,
    };
  }

  // 2b. Non-unique, equality-only, or composite-prefix index matching `= ANY(array)`.
  let bestArray: {
    index: IndexDef;
    full: boolean;
    matchedCols: number;
    fraction: number;
    estimatedRows: number;
    rel: Rel;
    used: Set<number>;
  } | null = null;
  if (facts.arrays.size > 0) {
    for (const index of table.indexes) {
      if (index.invalid === true) continue;
      const prefix: ScalarExpr[] = [];
      const used = new Set<number>();
      let arrayFact: { readonly array: ScalarExpr; readonly conjunct: number } | undefined;
      let matchedCols = 0;
      let singleKeyFraction = 1;
      let hasKnownDistinct = false;
      for (const columnId of index.columnIds) {
        const position = positionOf(columnId);
        if (position === undefined) break;
        const equal = facts.equal.get(position);
        if (equal !== undefined) {
          prefix.push(equal.key);
          used.add(equal.conjunct);
          const distinct = estimatedDistinct(table, columnId, builder);
          if (distinct !== null && distinct > 0) {
            singleKeyFraction *= 1 / distinct;
            hasKnownDistinct = true;
          } else {
            singleKeyFraction *= DEFAULT_EQ_SEL;
          }
          matchedCols++;
          continue;
        }
        const candidate = facts.arrays.get(position);
        if (candidate !== undefined) {
          arrayFact = candidate;
          used.add(candidate.conjunct);
          const distinct = estimatedDistinct(table, columnId, builder);
          if (distinct !== null && distinct > 0) {
            singleKeyFraction *= 1 / distinct;
            hasKnownDistinct = true;
          } else {
            singleKeyFraction *= DEFAULT_EQ_SEL;
          }
          matchedCols++;
        }
        break;
      }
      if (arrayFact === undefined) continue;
      // Native indexes omit any tuple with a NULL component: every trailing column after
      // the probed prefix must be declared NOT NULL or proven non-null by another conjunct.
      let safe = true;
      for (let k = matchedCols; k < index.columnIds.length; k++) {
        const id = index.columnIds[k];
        const column = table.columns.find((candidate) => candidate.id === id);
        const position = id === undefined ? undefined : positionOf(id);
        if (
          column?.nullable !== false &&
          (position === undefined || !facts.nonNull.has(position))
        ) {
          safe = false;
          break;
        }
      }
      if (!safe) continue;
      // Non-unique array lookups depend on table/column statistics to avoid regressing low-cardinality scans.
      builder.dependsOnStatistics();
      const full = matchedCols === index.columnIds.length;
      const uniqueFull = full && index.unique;
      const literalCount = literalArrayCount(arrayFact.array);
      if (
        !arrayLookupCostOk(
          literalCount,
          hasKnownDistinct ? singleKeyFraction : null,
          knownTableRows,
          uniqueFull,
        )
      )
        continue;
      const estimatedKeys = literalCount ?? 10;
      const fraction = Math.min(1, singleKeyFraction * estimatedKeys);
      const better =
        bestArray === null ||
        fraction < bestArray.fraction ||
        (fraction === bestArray.fraction && Number(full) > Number(bestArray.full)) ||
        (fraction === bestArray.fraction &&
          full === bestArray.full &&
          matchedCols > bestArray.matchedCols) ||
        (fraction === bestArray.fraction &&
          full === bestArray.full &&
          matchedCols === bestArray.matchedCols &&
          Number(index.unique) > Number(bestArray.index.unique));
      if (!better) continue;
      const rel: Rel = {
        op: "keyLookup",
        id: builder.id(),
        tableId: table.id,
        indexId: index.id,
        keys: prefix.length === 0 ? [] : [prefix],
        arrayKeys: arrayFact.array,
        columns: [...read.columns],
        ...(locator ? { emitLocator: true } : {}),
        output,
      };
      bestArray = {
        index,
        full,
        matchedCols,
        fraction,
        estimatedRows: Math.max(1, Math.min(tableRows, tableRows * fraction)),
        rel,
        used,
      };
    }
  }
  // 2c. Non-unique / composite-prefix `IN (...)` lists and non-unique `equality`-kind indexes
  // (e.g. ENUM indexes) via `keyLookup`, cost-gated against a vectorized table scan.
  interface LookupCandidate {
    readonly index: IndexDef;
    readonly full: boolean;
    readonly matchedCols: number;
    readonly fraction: number;
    readonly estimatedRows: number;
    readonly rel: Rel;
    readonly used: Set<number>;
  }
  let bestLookup: LookupCandidate | null = null;
  const trailingColumnsSafe = (index: IndexDef, matchedCols: number): boolean => {
    for (let k = matchedCols; k < index.columnIds.length; k += 1) {
      const id = index.columnIds[k];
      const column = table.columns.find((candidate) => candidate.id === id);
      const position = id === undefined ? undefined : positionOf(id);
      if (column?.nullable !== false && (position === undefined || !facts.nonNull.has(position))) {
        return false;
      }
    }
    return true;
  };
  const pickBetterLookup = (
    current: LookupCandidate | null,
    candidate: LookupCandidate,
  ): LookupCandidate => {
    if (
      current === null ||
      candidate.fraction < current.fraction ||
      (candidate.fraction === current.fraction && Number(candidate.full) > Number(current.full)) ||
      (candidate.fraction === current.fraction &&
        candidate.full === current.full &&
        candidate.matchedCols > current.matchedCols) ||
      (candidate.fraction === current.fraction &&
        candidate.full === current.full &&
        candidate.matchedCols === current.matchedCols &&
        Number(candidate.index.unique) > Number(current.index.unique))
    ) {
      return candidate;
    }
    return current;
  };
  if (facts.lists.size > 0) {
    for (const index of table.indexes) {
      if (index.invalid === true) continue;
      const prefix: ScalarExpr[] = [];
      const used = new Set<number>();
      let listFact: { readonly keys: readonly ScalarExpr[]; readonly conjunct: number } | undefined;
      let matchedCols = 0;
      let singleKeyFraction = 1;
      let hasKnownDistinct = false;
      for (const columnId of index.columnIds) {
        const position = positionOf(columnId);
        if (position === undefined) break;
        const equal = facts.equal.get(position);
        if (equal !== undefined) {
          prefix.push(equal.key);
          used.add(equal.conjunct);
          const distinct = estimatedDistinct(table, columnId, builder);
          if (distinct !== null && distinct > 0) {
            singleKeyFraction *= 1 / distinct;
            hasKnownDistinct = true;
          } else {
            singleKeyFraction *= DEFAULT_EQ_SEL;
          }
          matchedCols += 1;
          continue;
        }
        const candidate = facts.lists.get(position);
        if (candidate !== undefined) {
          listFact = candidate;
          used.add(candidate.conjunct);
          const distinct = estimatedDistinct(table, columnId, builder);
          if (distinct !== null && distinct > 0) {
            singleKeyFraction *= 1 / distinct;
            hasKnownDistinct = true;
          } else {
            singleKeyFraction *= DEFAULT_EQ_SEL;
          }
          matchedCols += 1;
        }
        break;
      }
      if (listFact === undefined) continue;
      if (!trailingColumnsSafe(index, matchedCols)) continue;
      const keys = dedupe(listFact.keys.map((key) => [...prefix, key]));
      if (keys.length === 0) continue;
      builder.dependsOnStatistics();
      const full = matchedCols === index.columnIds.length;
      const uniqueFull = full && index.unique;
      const fraction = Math.min(1, singleKeyFraction * keys.length);
      if (
        // Unknown: execution looks the first keys up, and scans when they name too many rows.
        (hasKnownDistinct && fraction > INDEX_RANGE_MAX_FRACTION) ||
        !arrayLookupCostOk(
          keys.length,
          hasKnownDistinct ? singleKeyFraction : null,
          knownTableRows,
          uniqueFull,
        )
      ) {
        continue;
      }
      const rel: Rel = {
        op: "keyLookup",
        id: builder.id(),
        tableId: table.id,
        indexId: index.id,
        keys,
        columns: [...read.columns],
        ...(locator ? { emitLocator: true } : {}),
        output,
      };
      bestLookup = pickBetterLookup(bestLookup, {
        index,
        full,
        matchedCols,
        fraction,
        estimatedRows: Math.max(1, Math.min(tableRows, tableRows * fraction)),
        rel,
        used,
      });
    }
  }
  if (facts.equal.size > 0) {
    for (const index of table.indexes) {
      if (index.kind !== "equality" || index.invalid === true) continue;
      const prefix: ScalarExpr[] = [];
      const used = new Set<number>();
      let matchedCols = 0;
      let fraction = 1;
      for (const columnId of index.columnIds) {
        const position = positionOf(columnId);
        if (position === undefined) break;
        const equal = facts.equal.get(position);
        if (equal === undefined) break;
        prefix.push(equal.key);
        used.add(equal.conjunct);
        const distinct = estimatedDistinct(table, columnId, builder);
        fraction *= distinct !== null && distinct > 0 ? 1 / distinct : DEFAULT_EQ_SEL;
        matchedCols += 1;
      }
      if (matchedCols === 0) continue;
      if (!trailingColumnsSafe(index, matchedCols)) continue;
      builder.dependsOnStatistics();
      if (fraction > INDEX_RANGE_MAX_FRACTION) continue;
      const full = matchedCols === index.columnIds.length;
      const rel: Rel = {
        op: "keyLookup",
        id: builder.id(),
        tableId: table.id,
        indexId: index.id,
        keys: [prefix],
        columns: [...read.columns],
        ...(locator ? { emitLocator: true } : {}),
        output,
      };
      bestLookup = pickBetterLookup(bestLookup, {
        index,
        full,
        matchedCols,
        fraction,
        estimatedRows: Math.max(1, Math.min(tableRows, tableRows * fraction)),
        rel,
        used,
      });
    }
  }

  let bestNonUnique: {
    readonly rel: Rel;
    readonly used: ReadonlySet<number>;
    readonly matchedCols: number;
    readonly fraction: number;
    readonly rows: number;
    readonly pointRead: boolean;
  } | null =
    best === null
      ? null
      : {
          rel: best.rel,
          used: best.used,
          matchedCols: best.matchedCols,
          fraction: best.fraction,
          rows: Math.max(1, tableRows * best.fraction),
          pointRead: residual(best.used) === null,
        };
  if (
    bestArray !== null &&
    (bestNonUnique === null ||
      bestArray.matchedCols > bestNonUnique.matchedCols ||
      (bestArray.matchedCols === bestNonUnique.matchedCols &&
        bestArray.fraction < bestNonUnique.fraction))
  ) {
    bestNonUnique = {
      rel: bestArray.rel,
      used: bestArray.used,
      matchedCols: bestArray.matchedCols,
      fraction: bestArray.fraction,
      rows: bestArray.estimatedRows,
      pointRead: false,
    };
  }
  if (
    bestLookup !== null &&
    (bestNonUnique === null ||
      bestLookup.matchedCols > bestNonUnique.matchedCols ||
      (bestLookup.matchedCols === bestNonUnique.matchedCols &&
        bestLookup.fraction < bestNonUnique.fraction))
  ) {
    bestNonUnique = {
      rel: bestLookup.rel,
      used: bestLookup.used,
      matchedCols: bestLookup.matchedCols,
      fraction: bestLookup.fraction,
      rows: bestLookup.estimatedRows,
      pointRead: false,
    };
  }
  if (bestNonUnique !== null) {
    return {
      rel: withFilter(bestNonUnique.rel, bestNonUnique.used),
      pointRead: bestNonUnique.pointRead,
      rows: bestNonUnique.rows,
    };
  }

  // 3. Synchronous scan predicates cannot own resumable JSON workspaces. Keep the full
  // conjunction in one filter frame, preserving its short-circuit order and IR profiles.
  const predicate = andOf(conjuncts);
  const deferred = predicate !== null && jsonExpression(predicate);
  const scan: Rel = {
    op: "scan",
    id: builder.id(),
    tableId: table.id,
    columns: [...read.columns],
    filter: deferred ? null : predicate,
    runtimeFilters: [],
    emitLocator: locator,
    output,
  };
  return {
    rel: deferred ? { op: "filter", id: builder.id(), input: scan, predicate, output } : scan,
    pointRead: false,
    rows: Math.max(
      1,
      tableRows *
        selectivityOf(conjuncts, {
          table,
          columns: read.columns,
          tableRows,
          stats: tableStats,
        }),
    ),
  };
}

export interface ScanSelectivityContext {
  readonly table: TableDef;
  readonly columns: readonly number[];
  readonly tableRows: number;
  readonly stats: ReturnType<PlanBuilder["statistics"]["table"]>;
}

/** A rough fraction of rows a set of conjuncts keeps (planning only). */
export function selectivityOf(conjuncts: readonly Typed[], scan?: ScanSelectivityContext): number {
  let fraction = 1;
  for (const conjunct of conjuncts) {
    const expr = conjunct.expr;
    // Zero-source predicates (e.g. `ABS(1)=1`, `'a' LIKE 'a'`, `(SELECT TRUE)`) filter either
    // every row or no row; shrinking one side's row estimate for them distorts join build order.
    if (columnsIn(expr).size === 0) continue;
    if (expr.op === "compare") {
      if (expr.cmp === "=") {
        let eqSel: number | null = null;
        if (scan !== undefined) {
          const colIdx =
            expr.left.op === "column" && columnsIn(expr.right).size === 0
              ? expr.left.index
              : expr.right.op === "column" && columnsIn(expr.left).size === 0
                ? expr.right.index
                : -1;
          const colId = colIdx >= 0 ? scan.columns[colIdx] : undefined;
          if (colId !== undefined) {
            const isUnique = scan.table.indexes.some(
              (idx) =>
                idx.unique &&
                idx.invalid !== true &&
                idx.columnIds.length === 1 &&
                idx.columnIds[0] === colId,
            );
            if (isUnique) {
              eqSel = 1 / Math.max(1, scan.tableRows);
            } else {
              const distinct = scan.stats?.column(colId)?.distinct ?? null;
              if (distinct !== null && distinct > 0) {
                eqSel = Math.min(1, 1 / distinct);
              } else {
                const colDef = scan.table.columns.find((c) => c.id === colId);
                if (colDef?.type.kind === "bool") eqSel = 0.5;
              }
            }
          }
        }
        const defaultEqSel = scan !== undefined ? SCAN_DEFAULT_EQ_SEL : DEFAULT_EQ_SEL;
        if (eqSel !== null) {
          fraction *= eqSel;
        } else {
          const bareCol = expr.left.op === "column" || expr.right.op === "column";
          fraction *= bareCol ? defaultEqSel : Math.min(1, defaultEqSel * 2);
        }
      } else {
        fraction *= DEFAULT_INEQ_SEL;
      }
    } else if (expr.op === "inList") {
      const defaultEqSel = scan !== undefined ? SCAN_DEFAULT_EQ_SEL : DEFAULT_EQ_SEL;
      fraction *= Math.min(1, defaultEqSel * expr.list.length);
    } else if (
      expr.op === "call" &&
      expr.fn === "array_any" &&
      expr.args.length === 3 &&
      expr.args[2] !== undefined &&
      isEqLiteral(expr.args[2])
    ) {
      const defaultEqSel = scan !== undefined ? SCAN_DEFAULT_EQ_SEL : DEFAULT_EQ_SEL;
      fraction *= Math.min(1, defaultEqSel * 2);
    } else if (expr.op === "isNull") fraction *= expr.negated ? 0.95 : 0.05;
    else fraction *= DEFAULT_INEQ_SEL;
  }
  return fraction;
}
