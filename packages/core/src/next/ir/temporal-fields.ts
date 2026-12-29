/**
 * Shared EXTRACT / DATE_PART field vocabulary and type support for date, time, timestamp, and
 * timestamptz (used by both the execution kernel and `lower/can-raise.ts`).
 */
import type { PhysicalType } from "../types.js";

export type TemporalField =
  | "epoch"
  | "year"
  | "month"
  | "day"
  | "hour"
  | "minute"
  | "second"
  | "milliseconds"
  | "microseconds"
  | "dow"
  | "isodow"
  | "doy"
  | "week"
  | "isoyear"
  | "quarter"
  | "decade"
  | "century"
  | "millennium"
  | "julian"
  | "timezone"
  | "timezone_hour"
  | "timezone_minute";

export const EXTRACT_TOKENS: ReadonlyMap<string, TemporalField> = new Map(
  "epoch:epoch year:year,years,y,yr,yrs month:month,months,mon,mons day:day,days,d hour:hour,hours,h,hr,hrs minute:minute,minutes,m,min,mins second:second,seconds,s,sec,secs milliseconds:millisecon,ms,msec,msecond,mseconds,msecs microseconds:microsecon,us,usec,useconds,usecs dow:dow isodow:isodow doy:doy week:week,weeks,w isoyear:isoyear quarter:quarter,qtr decade:decade,decades,dec,decs century:century,centuries,cent,c millennium:millennium,millennia,mil,mils julian:julian timezone:timezone timezone_hour:timezone_h timezone_minute:timezone_m"
    .split(" ")
    .flatMap((entry) => {
      const [field, names] = entry.split(":");
      return (names ?? "").split(",").map((name) => [name, field as TemporalField] as const);
    }),
);

const TIME_ONLY_FIELDS: ReadonlySet<TemporalField> = new Set(
  "hour minute second milliseconds microseconds epoch".split(" ") as TemporalField[],
);
const TZ_FIELDS: ReadonlySet<TemporalField> = new Set(
  "timezone timezone_hour timezone_minute".split(" ") as TemporalField[],
);

export type TemporalFieldMatch =
  | { readonly ok: true; readonly field: TemporalField }
  | { readonly ok: false; readonly reason: "unknown" | "unsupported"; readonly token: string };

/** Parses an EXTRACT / DATE_PART unit slice and checks support for `inputType`. */
export function resolveTemporalExtractField(
  bytes: Uint8Array,
  start: number,
  end: number,
  inputType: PhysicalType,
): TemporalFieldMatch {
  const stop = Math.min(end, start + 10);
  let token = "";
  for (let at = start; at < stop; at++) {
    const b = bytes[at] ?? 0;
    if (b === 0) break;
    token += String.fromCharCode(b >= 65 && b <= 90 ? b + 32 : b);
  }
  const field = EXTRACT_TOKENS.get(token);
  if (field === undefined) return { ok: false, reason: "unknown", token };
  const supported =
    inputType.kind === "date"
      ? !TZ_FIELDS.has(field) &&
        field !== "hour" &&
        field !== "minute" &&
        field !== "second" &&
        field !== "milliseconds" &&
        field !== "microseconds"
      : inputType.kind === "time"
        ? TIME_ONLY_FIELDS.has(field)
        : inputType.kind === "timestamp"
          ? inputType.zoned || !TZ_FIELDS.has(field)
          : false;
  if (!supported) return { ok: false, reason: "unsupported", token };
  return { ok: true, field };
}
