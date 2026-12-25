/**
 * PostgreSQL text input cast kernels (`text -> bool|int2|int4|int8|float4|float8|numeric|date|
 * time|timestamp|timestamptz|interval|uuid`) and `timestamp[tz] -> time`.
 *
 * Reuses the existing validated parsers in `types.ts` (`integerInput`, `numericInput`),
 * `parameters.ts` (`floatParameter`), and `temporal.ts` (`parseDate`, `parseTimestamp`) so SQL
 * casts and `$1` parameter binding share one parsing contract and PostgreSQL SQLSTATEs.
 */
import type { PhysicalType } from "../../types.js";
import { applyDecimalTypmod, integerInput, numericInput } from "../../types.js";
import {
  DATE_MAX,
  DATE_MIN,
  DatetimeSyntaxError,
  MICROS_PER_DAY_BIG,
  TIMESTAMP_END,
  TIMESTAMP_MIN,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  civilFromDays,
  daysFromCivil,
  parseDate,
  parseIntervalFields,
  parseTimestamp,
} from "../../temporal.js";
import { MAX_SAFE } from "../../vector/int64.js";
import type {
  Batch,
  FlatVector,
  Int64Values,
  Selection,
  Vector,
  VectorData,
} from "../../vector/vector.js";
import { NumericInputError, NumericRangeError, floatParameter } from "../parameters.js";
import { DatetimeOverflowError, ExecutionError, NumericOutOfRangeError } from "../errors.js";
import { PlainNumber, TENS } from "./plain-number.js";
import { readText } from "./text.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  nullConstant,
  rowsIn,
  slotIndex,
  validAt,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const SAFE_BIG = BigInt(MAX_SAFE);

function syntaxError(typeName: string, text: string, state: "22P02" | "22007"): never {
  throw new ExecutionError(
    `invalid input syntax for type ${typeName}: "${text}"`,
    state === "22007" ? "MINNOW_DATETIME_SYNTAX" : "MINNOW_INVALID_TEXT",
    state,
  );
}

function outOfRange(text: string): never {
  throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
}

// --- Parsers (PostgreSQL input functions) ------------------------------------------------

const BOOL_TRUE = new Set("t tr tru true y ye yes on 1".split(" "));
const BOOL_FALSE = new Set("f fa fal fals false n no of off 0".split(" "));

export function parseBoolText(text: string): number {
  const w = text.trim().toLowerCase();
  if (BOOL_TRUE.has(w)) return 1;
  if (BOOL_FALSE.has(w)) return 0;
  syntaxError("boolean", text, "22P02");
}

const MONTH_NAMES: ReadonlyMap<string, number> = new Map(
  "jan,january feb,february mar,march apr,april may jun,june jul,july aug,august sep,sept,september oct,october nov,november dec,december"
    .split(" ")
    .flatMap((group, idx) => group.split(",").map((name) => [name, idx + 1] as const)),
);

const TZ_ABBREV_SECONDS: ReadonlyMap<string, number> = new Map(
  "Z:0 UTC:0 GMT:0 WET:0 EST:-10 EDT:-8 CST:-12 CDT:-10 MST:-14 MDT:-12 PST:-16 PDT:-14 AKST:-18 AKDT:-16 HST:-20 CET:2 CEST:4 EET:4 EEST:6 WEST:2 BST:2 IST:11 JST:18 KST:18 AEST:20 AEDT:22 NZST:24 NZDT:26"
    .split(" ")
    .map((entry) => {
      const [k, v] = entry.split(":");
      return [k ?? "", Number(v) * 1800] as const;
    }),
);

const ianaFormatters = new Map<string, Intl.DateTimeFormat>();

export function ianaOffsetSeconds(zone: string, localWallMicros: bigint): number | null {
  const upper = zone.toUpperCase();
  const abbrev = TZ_ABBREV_SECONDS.get(upper);
  if (abbrev !== undefined) return abbrev;
  if (!/^[A-Za-z][A-Za-z0-9_+-]*(?:\/[A-Za-z0-9_+-]+)+$/u.test(zone)) return null;
  let fmt = ianaFormatters.get(zone);
  if (fmt === undefined) {
    try {
      fmt = new Intl.DateTimeFormat("en-US", {
        timeZone: zone,
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        hourCycle: "h23",
      });
    } catch {
      return null;
    }
    if (ianaFormatters.size < 64) ianaFormatters.set(zone, fmt);
  }
  const PG_EPOCH_UNIX_MS = 946_684_800_000n;
  const wallMs = Number(localWallMicros / 1000n + PG_EPOCH_UNIX_MS);
  if (!Number.isFinite(wallMs)) return null;
  const offsetAt = (utcMs: number): number => {
    const parts = fmt.formatToParts(new Date(utcMs));
    let y = 0;
    let mo = 0;
    let d = 0;
    let h = 0;
    let mi = 0;
    let s = 0;
    for (const p of parts) {
      if (p.type === "year") y = Number(p.value);
      else if (p.type === "month") mo = Number(p.value);
      else if (p.type === "day") d = Number(p.value);
      else if (p.type === "hour") h = Number(p.value) % 24;
      else if (p.type === "minute") mi = Number(p.value);
      else if (p.type === "second") s = Number(p.value);
    }
    const localUtcMs = Date.UTC(y, mo - 1, d, h, mi, s);
    return Math.round((localUtcMs - Math.floor(utcMs / 1000) * 1000) / 1000);
  };
  // Resolve DST boundaries matching PostgreSQL: standard time on gaps and overlaps.
  const offBefore = offsetAt(wallMs - 12 * 3_600_000);
  const offAfter = offsetAt(wallMs + 12 * 3_600_000);
  if (offBefore === offAfter) return offBefore;
  const wallSec = Math.floor(wallMs / 1000) * 1000;
  const matches = (off: number): boolean => offsetAt(wallSec - off * 1000) === off;
  const mBefore = matches(offBefore);
  const mAfter = matches(offAfter);
  if (mBefore && !mAfter) return offBefore;
  if (mAfter && !mBefore) return offAfter;
  return Math.min(offBefore, offAfter);
}

/** Rounds fractional-second digits to microseconds using IEEE ties-to-even (matching PG). */
function roundFracMicros(fracRaw: string): number {
  if (fracRaw.length === 0) return 0;
  let frac = Number(fracRaw.slice(0, 6).padEnd(6, "0"));
  if (fracRaw.length > 6) {
    const d6 = Number(fracRaw[6]);
    const tailNonZero = /[1-9]/.test(fracRaw.slice(7));
    if (d6 > 5 || (d6 === 5 && (tailNonZero || (frac & 1) === 1))) frac++;
  }
  return frac;
}

/** Parses named/compact calendar date prefix (returns `[year, month, day, rest]` or null). */
function parseFlexibleDatePrefix(source: string): {
  readonly year: number;
  readonly month: number;
  readonly day: number;
  readonly rest: string;
} | null {
  const m0 = /^(\d{4})(\d{2})(\d{2})(?:$|[T ](.*))$/iu.exec(source);
  if (m0 !== null)
    return {
      year: Number(m0[1]),
      month: Number(m0[2]),
      day: Number(m0[3]),
      rest: (m0[4] ?? "").trim(),
    };
  const named: ReadonlyArray<readonly [RegExp, number, number, number]> = [
    [/^([A-Za-z]+)\s+(\d{1,2}),?\s+(\d{1,6})(?:$|\s+(.*))$/iu, 3, 1, 2],
    [/^(\d{1,2})[\s-]+([A-Za-z]+)[\s-]+(\d{1,6})(?:$|\s+(.*))$/iu, 3, 2, 1],
    [/^(\d{1,6})[\s-]+([A-Za-z]+)[\s-]+(\d{1,2})(?:$|[T ](.*))$/iu, 1, 2, 3],
  ];
  for (const [re, yi, mi, di] of named) {
    const m = re.exec(source);
    const month = m === null ? undefined : MONTH_NAMES.get((m[mi] ?? "").toLowerCase());
    if (m !== null && month !== undefined)
      return {
        year: Number(m[yi]),
        month,
        day: Number(m[di]),
        rest: (m[4] ?? "").trim(),
      };
  }
  return null;
}

const PG_EPOCH_UNIX_DAYS = 10_957;

function checkedDateDays(
  rawYear: number,
  month: number,
  day: number,
  bc: boolean,
  text: string,
): number {
  const year = bc ? 1 - rawYear : rawYear;
  const days = daysFromCivil(year, month, day);
  const civil = civilFromDays(days);
  if (
    rawYear === 0 ||
    month < 1 ||
    month > 12 ||
    day < 1 ||
    civil[0] !== year ||
    civil[1] !== month ||
    civil[2] !== day ||
    days < DATE_MIN ||
    days > DATE_MAX
  )
    outOfRange(text);
  return days;
}

export function parseDateText(text: string): number {
  const trimmed = text.trim();
  if (/^epoch$/iu.test(trimmed)) return -PG_EPOCH_UNIX_DAYS;
  try {
    return parseDate(text);
  } catch (error) {
    if (error instanceof DatetimeSyntaxError) {
      const flex = parseFlexibleDatePrefix(trimmed);
      if (flex !== null) {
        let rest = flex.rest;
        let bc = false;
        const bcMatch = /\s*\bBC$/iu.exec(rest);
        if (bcMatch !== null) {
          bc = true;
          rest = rest.slice(0, bcMatch.index).trim();
        }
        if (rest.length > 0) {
          parseTimestampText(
            `${String(flex.year).padStart(4, "0")}-${String(flex.month).padStart(2, "0")}-${String(flex.day).padStart(2, "0")} ${rest}${bc ? " BC" : ""}`,
            false,
          );
        }
        return checkedDateDays(flex.year, flex.month, flex.day, bc, text);
      }
      // PostgreSQL date_in also accepts ISO timestamp strings by taking the date part.
      const tsMatch =
        /^(\d{1,6})-(\d{1,2})-(\d{1,2})(?:[T ](\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?)?(?:\s*(?:Z|UTC|[+-]\d{2}(?::?\d{2})?(?::?\d{2})?|[A-Za-z][A-Za-z0-9_+-]*(?:\/[A-Za-z0-9_+-]+)*))?(?:\s+(BC))?$/iu.exec(
          trimmed,
        );
      if (tsMatch !== null) {
        const hour = tsMatch[4] === undefined ? 0 : Number(tsMatch[4]);
        const minute = tsMatch[5] === undefined ? 0 : Number(tsMatch[5]);
        const second = tsMatch[6] === undefined ? 0 : Number(tsMatch[6]);
        if (hour > 24 || minute > 59 || second > 60 || (hour === 24 && (minute > 0 || second > 0)))
          outOfRange(text);
        return checkedDateDays(
          Number(tsMatch[1]),
          Number(tsMatch[2]),
          Number(tsMatch[3]),
          tsMatch[8] !== undefined,
          text,
        );
      }
      syntaxError("date", text, "22007");
    }
    outOfRange(text);
  }
}

/** (A 60th second is the first of the next minute, as in PostgreSQL.) */
export function parseTimeText(text: string): bigint {
  const source = text.trim();
  const m = /^(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?(?:\s*(AM|PM))?$/iu.exec(source);
  if (m === null) syntaxError("time", text, "22007");
  let hours = Number(m[1]);
  const minutes = Number(m[2]);
  const seconds = m[3] === undefined ? 0 : Number(m[3]);
  const fracRaw = m[4] ?? "";
  const frac = roundFracMicros(fracRaw);
  const meridiem = m[5]?.toUpperCase();
  if (meridiem !== undefined) {
    if (hours < 1 || hours > 12)
      throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
    hours = meridiem === "PM" ? (hours % 12) + 12 : hours % 12;
  }
  if (hours === 24 && minutes === 0 && seconds === 0 && frac === 0) return MICROS_PER_DAY_BIG;
  if (hours > 23 || minutes > 59 || seconds > 60)
    throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
  const total = BigInt(hours * 3600 + minutes * 60 + seconds) * 1_000_000n + BigInt(frac);
  if (total > MICROS_PER_DAY_BIG)
    throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
  return total;
}

export function parseTimestampText(text: string, zoned: boolean): bigint {
  const typeName = zoned ? "timestamp with time zone" : "timestamp";
  const source = text.trim();
  if (/^\+?infinity$/iu.test(source)) return TIMESTAMP_POS_INFINITY;
  if (/^-infinity$/iu.test(source)) return TIMESTAMP_NEG_INFINITY;
  if (/^epoch$/iu.test(source)) return BigInt(-PG_EPOCH_UNIX_DAYS) * MICROS_PER_DAY_BIG;
  // Bypass parseTimestamp when fractional seconds exceed 6 digits so ties-to-even rounding applies.
  const hasSubMicros = /\.\d{7,}/.test(source);
  let micros = hasSubMicros ? null : parseTimestamp(source);
  if (micros === null) {
    let rawYear: number;
    let month: number;
    let day: number;
    let hour = 0;
    let minute = 0;
    let second = 0;
    let fracRaw = "";
    let zone: string | undefined;
    let bc = false;

    const iso =
      /^([+-]?\d{1,6})-(\d{1,2})-(\d{1,2})(?:[T ](\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?)?(?:\s*([+-]\d{2}(?::?\d{2})?(?::?\d{2})?|[A-Za-z][A-Za-z0-9_+-]*(?:\/[A-Za-z0-9_+-]+)*))?(?:\s+(BC))?$/iu.exec(
        source,
      );
    if (iso !== null) {
      rawYear = Number(iso[1]);
      month = Number(iso[2]);
      day = Number(iso[3]);
      hour = iso[4] === undefined ? 0 : Number(iso[4]);
      minute = iso[5] === undefined ? 0 : Number(iso[5]);
      second = iso[6] === undefined ? 0 : Number(iso[6]);
      fracRaw = iso[7] ?? "";
      zone = iso[8];
      bc = iso[9] !== undefined;
      if (zone?.toUpperCase() === "BC" && !bc) {
        bc = true;
        zone = undefined;
      }
    } else {
      const flex = parseFlexibleDatePrefix(source);
      if (flex === null) syntaxError(typeName, text, "22007");
      rawYear = flex.year;
      month = flex.month;
      day = flex.day;
      let rest = flex.rest;
      const bcEnd = /(?:^|\s)BC$/iu.exec(rest);
      if (bcEnd !== null) {
        bc = true;
        rest = rest.slice(0, bcEnd.index).trim();
      }
      if (rest.length > 0) {
        const tm =
          /^(?:(\d{1,2}):(\d{2})(?::(\d{2})(?:\.(\d+))?)?)?(?:\s*([+-]\d{2}(?::?\d{2})?(?::?\d{2})?|[A-Za-z][A-Za-z0-9_+-]*(?:\/[A-Za-z0-9_+-]+)*))?$/iu.exec(
            rest,
          );
        if (tm === null) syntaxError(typeName, text, "22007");
        if (tm[1] !== undefined) {
          hour = Number(tm[1]);
          minute = Number(tm[2]);
          second = tm[3] === undefined ? 0 : Number(tm[3]);
          fracRaw = tm[4] ?? "";
        }
        zone = tm[5];
      }
    }
    if (bc && rawYear <= 0)
      throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
    const year = bc ? 1 - rawYear : rawYear;
    if (
      month < 1 ||
      month > 12 ||
      day < 1 ||
      hour > 24 ||
      minute > 59 ||
      second > 60 ||
      (hour === 24 && (minute > 0 || second > 0 || /[1-9]/.test(fracRaw)))
    )
      throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
    const days = daysFromCivil(year, month, day);
    const civil = civilFromDays(days);
    if (civil[0] !== year || civil[1] !== month || civil[2] !== day)
      throw new DatetimeOverflowError(`date/time field value out of range: "${text}"`);
    const frac = roundFracMicros(fracRaw);
    micros =
      BigInt(days) * MICROS_PER_DAY_BIG +
      BigInt(hour * 3600 + minute * 60 + second) * 1_000_000n +
      BigInt(frac);
    if (zone !== undefined) {
      if (zone.startsWith("+") || zone.startsWith("-")) {
        const sign = zone.startsWith("-") ? -1 : 1;
        const digits = zone.slice(1).replace(/:/g, "");
        const zh = Number(digits.slice(0, 2));
        const zm = Number(digits.slice(2, 4) || 0);
        const zs = Number(digits.slice(4, 6) || 0);
        if (zh > 15 || zm > 59 || zs > 59)
          throw new DatetimeOverflowError(`time zone displacement out of range: "${text}"`);
        if (zoned) micros -= BigInt(sign * (zh * 3600 + zm * 60 + zs)) * 1_000_000n;
      } else {
        const offsetSec = ianaOffsetSeconds(zone, micros);
        if (offsetSec === null) syntaxError(typeName, text, "22007");
        if (zoned) micros -= BigInt(offsetSec) * 1_000_000n;
      }
    }
  }
  if (
    micros !== TIMESTAMP_NEG_INFINITY &&
    micros !== TIMESTAMP_POS_INFINITY &&
    (micros < TIMESTAMP_MIN || micros >= TIMESTAMP_END)
  )
    throw new DatetimeOverflowError(`timestamp out of range: "${text}"`);
  return micros;
}

export function parseIntervalText(text: string): {
  readonly months: number;
  readonly days: number;
  readonly micros: bigint;
} {
  try {
    const parsed = parseIntervalFields(text);
    if (parsed === "overflow") throw new DatetimeOverflowError(`interval out of range: "${text}"`);
    return parsed;
  } catch (error) {
    if (error instanceof DatetimeSyntaxError) syntaxError("interval", text, "22007");
    throw error;
  }
}

const UUID_PATTERN = /^(?:\{[0-9a-f]{4}(?:-?[0-9a-f]{4}){7}\}|[0-9a-f]{4}(?:-?[0-9a-f]{4}){7})$/iu;

export function parseUuidInto(text: string, target: Uint8Array, offset: number): void {
  const trimmed = text.trim();
  if (!UUID_PATTERN.test(trimmed)) syntaxError("uuid", text, "22P02");
  let out = offset;
  let high = -1;
  for (let i = 0; i < trimmed.length; i++) {
    const c = trimmed.charCodeAt(i);
    if (c === 45 || c === 123 || c === 125) continue;
    const nibble = c >= 48 && c <= 57 ? c - 48 : c >= 65 && c <= 70 ? c - 55 : c - 87;
    if (high < 0) high = nibble;
    else {
      target[out++] = (high << 4) | nibble;
      high = -1;
    }
  }
}

// --- Compiled Cast Nodes -----------------------------------------------------------------

class TextInputCast implements Compiled {
  readonly #out: FlatVector;
  readonly #wide: FlatVector | null = null;
  readonly #scales: Uint16Array | null = null;
  readonly #decSafe: Float64Array | null = null;
  readonly #decWide: bigint[] | null = null;
  readonly #decSpecials: Uint8Array | null = null;
  readonly #decLimit: bigint | null = null;
  readonly #plain = new PlainNumber();
  #decWideDirty = false;
  #null: Vector | null = null;

  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    const cap = arena.capacity;
    if (type.kind === "decimal") {
      arena.take(2 * cap + 8 * cap + cap + 32 * cap);
      this.#scales = new Uint16Array(cap);
      this.#decSafe = new Float64Array(cap);
      this.#decWide = new Array<bigint>(cap).fill(0n);
      this.#decSpecials = new Uint8Array(cap);
      this.#decLimit = type.precision === null ? null : 10n ** BigInt(type.precision);
      this.#out = {
        form: "flat",
        type,
        length: 0,
        validity: null,
        data: {
          layout: "decimal",
          scale: type.scale === null ? null : Math.max(0, type.scale),
          scales: type.scale === null ? this.#scales : null,
          coefficients: { repr: "safe", values: this.#decSafe },
          specials: null,
        },
      };
    } else if (type.kind === "timestamp" || type.kind === "time") {
      arena.take(8 * cap);
      this.#out = {
        form: "flat",
        type,
        length: 0,
        validity: null,
        data: {
          layout: "int64",
          values: { repr: "int64", values: new BigInt64Array(cap) },
        },
      };
    } else if (type.kind === "interval") {
      arena.take(4 * cap + 4 * cap + 8 * cap);
      this.#out = {
        form: "flat",
        type,
        length: 0,
        validity: null,
        data: {
          layout: "interval",
          months: new Int32Array(cap),
          days: new Int32Array(cap),
          micros: { repr: "int64", values: new BigInt64Array(cap) },
        },
      };
    } else {
      this.#out = arena.flat(type).vector;
      if (type.kind === "int64") {
        arena.take(8 * cap);
        this.#wide = {
          form: "flat",
          type,
          length: 0,
          validity: null,
          data: {
            layout: "int64",
            values: { repr: "int64", values: new BigInt64Array(cap) },
          },
        };
      }
    }
  }

  evaluate(batch: Batch, rows: Selection | null): Vector {
    const value = this.input.evaluate(batch, rows);
    if (value.form === "constant" && !validAt(value.value.validity, 0)) {
      const empty = (this.#null ??= nullConstant(this.type));
      (empty as { length: number }).length = batch.length;
      return empty;
    }
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const length = batch.length;
    const outValidity = value.form === "constant" ? null : value.validity;
    const type = this.type;

    const { data } = flatOf(value);
    if (data.layout !== "varlen") throw new TypeError("Expected TEXT to cast");
    const plain = this.#plain;
    /** Whether the row's value is number text `plain` reads. */
    const isPlain = (i: number): boolean => {
      const slot = slotIndex(value, i);
      return plain.read(data.bytes, data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
    };
    /** Fills `wide` from `safe` for the rows before `k`: a batch keeps both once one is wide. */
    const widen = (safe: Float64Array, wide: bigint[] | BigInt64Array, k: number): void => {
      while (--k >= 0) {
        const i = active[k] ?? 0;
        wide[i] = BigInt(safe[i] ?? 0);
      }
    };
    const forValid = (fn: (i: number, text: string) => void): void => {
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        if (isValidSlot(value, i)) fn(i, readText(value, i));
      }
    };
    let result: FlatVector = this.#out;
    switch (type.kind) {
      case "bool": {
        const out = (this.#out.data as { values: Uint8Array }).values;
        forValid((i, text) => {
          out[i] = parseBoolText(text);
        });
        break;
      }
      case "int32": {
        const out = (this.#out.data as { values: Int32Array }).values;
        const name = type.bits === 16 ? "smallint" : "integer";
        const limit = 2 ** (type.bits - 1);
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          if (
            isPlain(i) &&
            plain.scale === 0 &&
            plain.coefficient >= -limit &&
            plain.coefficient < limit
          ) {
            out[i] = plain.coefficient;
            continue;
          }
          const text = readText(value, i);
          const parsed = integerInput(text, type.bits);
          if (parsed === "22P02") syntaxError(name, text, "22P02");
          if (parsed === "22003")
            throw new NumericOutOfRangeError(`value "${text}" is out of range for type ${name}`);
          out[i] = Number(parsed);
        }
        break;
      }
      case "int64": {
        const wideVec = this.#wide;
        if (!wideVec) throw new TypeError("Missing int64 wide buffer");
        const safe = (
          (this.#out.data as { values: Int64Values }).values as { values: Float64Array }
        ).values;
        const wide = ((wideVec.data as { values: Int64Values }).values as { values: BigInt64Array })
          .values;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          if (isPlain(i) && plain.scale === 0) {
            safe[i] = plain.coefficient;
            if (result === wideVec) wide[i] = BigInt(plain.coefficient);
            continue;
          }
          const text = readText(value, i);
          const parsed = integerInput(text, 64);
          if (parsed === "22P02") syntaxError("bigint", text, "22P02");
          if (parsed === "22003")
            throw new NumericOutOfRangeError(`value "${text}" is out of range for type bigint`);
          if (parsed >= -SAFE_BIG && parsed <= SAFE_BIG) safe[i] = Number(parsed);
          else if (result !== wideVec) {
            widen(safe, wide, k);
            result = wideVec;
          }
          if (result === wideVec) wide[i] = parsed;
        }
        break;
      }
      case "float32":
      case "float64": {
        const out = (this.#out.data as { values: Float32Array | Float64Array }).values;
        // Two exact doubles divide to RN_64(c / 10^s) (exact for float64, since |c| < 10^15 < 2^53
        // and 10^s <= 10^14 < 2^53). For float32 (REAL), storing into Float32Array then rounds
        // once more to RN_32; for any PlainNumber with scale s <= 12 this equals strtof (no double
        // rounding):
        //   1. Nonzero x = |c| / 10^s lies in [10^-12, 10^15), strictly inside normal binary32
        //      range [2^-126, (2 - 2^-23)*2^127], so it never overflows or underflows; c = 0 gives
        //      +0 (PlainNumber rejects -0), and IEEE round-to-nearest-even is sign-symmetric.
        //   2. Double rounding occurs only if x != M yet RN_64(x) = M for some binary32 midpoint
        //      M = (2m + 1) * 2^(e - 24) in (2^e, 2^(e + 1)) (2^23 <= m < 2^24), which requires
        //      |x - M| <= 0.5 * ulp_64(M) = 2^(e - 53) (and x > 2^e, since M - 2^e >= 2^(e - 24)).
        //      (If x = M, M has 25 significand bits <= 53, so RN_64(x) = M = x and RN_32 matches.)
        //   3. If e + s >= 24: 10^s * (x - M) = c - (2m + 1) * 5^s * 2^(e + s - 24) is a nonzero
        //      integer, so |x - M| >= 10^-s > (c / 2^53) * 10^-s = x * 2^-53 > 2^(e - 53).
        //   4. If e + s < 24: with p = 24 - e - s >= 1, 5^s * 2^(24 - e) * (x - M) =
        //      c * 2^p - (2m + 1) * 5^s is a nonzero integer, so |x - M| >= 5^-s * 2^(e - 24).
        //      For s <= 12, 5^s <= 5^12 = 244,140,625 < 536,870,912 = 2^29, so
        //      |x - M| > 2^-29 * 2^(e - 24) = 2^(e - 53).
        // Thus RN_64(x) never hits a midpoint M != x for s <= 12, so RN_32(RN_64(x)) = RN_32(x).
        // At s = 14 double rounding occurs (e.g. 1.00004643201828, 1.00001460313797).
        const maxScale = type.kind === "float32" ? 12 : 15;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (!isValidSlot(value, i)) continue;
          if (isPlain(i) && plain.scale <= maxScale) {
            out[i] = plain.coefficient / (TENS[plain.scale] ?? 1);
            continue;
          }
          try {
            out[i] = floatParameter(type, readText(value, i));
          } catch (error) {
            if (error instanceof NumericInputError)
              throw new ExecutionError(error.message, "MINNOW_INVALID_TEXT", "22P02");
            if (error instanceof NumericRangeError) throw new NumericOutOfRangeError(error.message);
            throw error;
          }
        }
        break;
      }
      case "decimal": {
        const scales = this.#scales;
        const safe = this.#decSafe;
        const wide = this.#decWide;
        const specials = this.#decSpecials;
        if (!scales || !safe || !wide || !specials)
          throw new TypeError("Missing decimal cast buffers");
        if (this.#decWideDirty) {
          wide.fill(0n);
          this.#decWideDirty = false;
        }
        let anyWide = false;
        let anySpecial = false;
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          specials[i] = 0;
          if (!isValidSlot(value, i)) continue;
          if (isPlain(i)) {
            // Digits the type's own scale and precision take without rounding or a wide product.
            const target = type.scale ?? plain.scale;
            const power = TENS[target - plain.scale];
            const coefficient = power === undefined ? NaN : plain.coefficient * power;
            if (
              Math.abs(coefficient) <= MAX_SAFE &&
              (type.precision === null || Math.abs(coefficient) < 10 ** type.precision)
            ) {
              scales[i] = target;
              safe[i] = coefficient;
              if (anyWide) wide[i] = BigInt(coefficient);
              continue;
            }
          }
          const text = readText(value, i);
          const parsed = numericInput(text);
          if (parsed === "22P02") syntaxError("numeric", text, "22P02");
          if (parsed === "22003")
            throw new NumericOutOfRangeError("value overflows numeric format");
          if (typeof parsed === "string") {
            const sp = parsed === "NaN" ? 1 : parsed === "Infinity" ? 2 : 3;
            if (sp !== 1 && type.precision !== null)
              throw new NumericOutOfRangeError("numeric field overflow");
            specials[i] = sp;
            anySpecial = true;
            scales[i] = 0;
            safe[i] = 0;
            if (anyWide) wide[i] = 0n;
            continue;
          }
          let coeff = parsed.coefficient;
          let scale = parsed.scale;
          if (type.precision !== null || type.scale !== null) {
            const adjusted = applyDecimalTypmod(coeff, scale, type.scale, this.#decLimit);
            if (adjusted === null) throw new NumericOutOfRangeError("numeric field overflow");
            coeff = adjusted;
            scale = type.scale === null ? scale : Math.max(0, type.scale);
          }
          scales[i] = scale;
          if (coeff >= -SAFE_BIG && coeff <= SAFE_BIG) safe[i] = Number(coeff);
          else if (!anyWide) {
            widen(safe, wide, k);
            anyWide = true;
            this.#decWideDirty = true;
          }
          if (anyWide) wide[i] = coeff;
        }
        const uniform = type.scale === null ? null : Math.max(0, type.scale);
        return {
          form: "flat",
          type,
          length,
          validity: outValidity,
          data: {
            layout: "decimal",
            scale: uniform,
            scales: uniform === null ? scales : null,
            coefficients: anyWide ? { repr: "wide", values: wide } : { repr: "safe", values: safe },
            specials: anySpecial ? specials : null,
          },
        };
      }
      case "date": {
        const out = (this.#out.data as { values: Int32Array }).values;
        forValid((i, text) => {
          out[i] = parseDateText(text);
        });
        break;
      }
      case "time":
      case "timestamp": {
        const out = (
          (this.#out.data as { values: Int64Values }).values as { values: BigInt64Array }
        ).values;
        forValid((i, text) => {
          out[i] =
            type.kind === "time" ? parseTimeText(text) : parseTimestampText(text, type.zoned);
        });
        break;
      }
      case "interval": {
        const d = this.#out.data as Extract<VectorData, { layout: "interval" }>;
        const micros = (d.micros as { values: BigInt64Array }).values;
        forValid((i, text) => {
          const parsed = parseIntervalText(text);
          d.months[i] = parsed.months;
          d.days[i] = parsed.days;
          micros[i] = parsed.micros;
        });
        break;
      }
      case "uuid": {
        const bytes = (this.#out.data as { bytes: Uint8Array }).bytes;
        forValid((i, text) => {
          parseUuidInto(text, bytes, i * 16);
        });
        break;
      }
      default:
        throw new TypeError(`Unsupported text input cast target ${type.kind}`);
    }
    result.length = length;
    result.validity = outValidity;
    return result;
  }
}

/** `timestamp -> time` and `timestamptz -> time` (UTC wall-clock time; ±infinity -> NULL as in PG). */
class TimestampToTime implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    this.#validity = arena.validity();
    arena.take(8 * arena.capacity);
    this.#out = {
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: {
        layout: "int64",
        values: { repr: "int64", values: new BigInt64Array(arena.capacity) },
      },
    };
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const value = this.input.evaluate(batch, rows);
    const data = flatOf(value).data;
    if (data.layout !== "int64") throw new TypeError("Expected timestamp int64 layout");
    const out = ((this.#out.data as { values: Int64Values }).values as { values: BigInt64Array })
      .values;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    for (let k = 0; k < count; k++) {
      const i = active[k] ?? 0;
      if (!isValidSlot(value, i)) continue;
      const slot = slotIndex(value, i);
      const micros =
        data.values.repr === "safe"
          ? BigInt(data.values.values[slot] ?? 0)
          : (data.values.values[slot] ?? 0n);
      // PostgreSQL returns NULL for ±infinity cast to time.
      if (micros === TIMESTAMP_POS_INFINITY || micros === TIMESTAMP_NEG_INFINITY) continue;
      let rem = micros % MICROS_PER_DAY_BIG;
      if (rem < 0n) rem += MICROS_PER_DAY_BIG;
      out[i] = rem;
      this.#validity[i >>> 5] = (this.#validity[i >>> 5] ?? 0) | (1 << (i & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

export function compileTextInputCast(
  type: PhysicalType,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  return new TextInputCast(type, input, arena);
}

export function compileTimestampToTime(
  type: PhysicalType,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  return new TimestampToTime(type, input, arena);
}
