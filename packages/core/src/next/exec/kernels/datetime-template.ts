/**
 * Datetime templates of TO_CHAR, TO_DATE and TO_TIMESTAMP, and the calendar fields they share with
 * EXTRACT. A template is parsed once, not once a row: `DatetimeTemplate` keeps one step per field,
 * which writes the field's digits or word straight into the output bytes.
 */
import {
  MICROS_PER_DAY_BIG,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
  civilFromDays,
  daysFromCivil,
} from "../../temporal.js";
import type { Int64Values } from "../../vector/vector.js";
import { UnsupportedPlanError } from "../errors.js";
import { DAY_MICROS, dayOf, writeSmall, writeTwo } from "./digits.js";

export const PG_EPOCH_JULIAN_DAY = 2_451_545; // Julian day of 2000-01-01

/** 2000-01-01 was Saturday (dow=6, isodow=6). */
export function dowFromDays(days: number): number {
  return (((days + 6) % 7) + 7) % 7; // 0 = Sunday .. 6 = Saturday
}

export function isoDowFromDays(days: number): number {
  const dow = dowFromDays(days);
  return dow === 0 ? 7 : dow; // 1 = Monday .. 7 = Sunday
}

export function doyFromDays(days: number, astroYear: number): number {
  return days - daysFromCivil(astroYear, 1, 1) + 1;
}

/** Returns [isoAstroYear, isoWeek (1..53)]. */
export function isoWeekAndYear(days: number): readonly [number, number] {
  const isoDow = isoDowFromDays(days);
  const thursdayDays = days + (4 - isoDow);
  const [isoAstroYear] = civilFromDays(thursdayDays);
  const jan1 = daysFromCivil(isoAstroYear, 1, 1);
  const week = Math.floor((thursdayDays - jan1) / 7) + 1;
  return [isoAstroYear, week];
}

/** Astronomical year (0 = 1 BC, -1 = 2 BC) -> PostgreSQL EXTRACT year (-1 = 1 BC, -2 = 2 BC). */
export function pgYearFromAstro(astroYear: number): number {
  return astroYear <= 0 ? astroYear - 1 : astroYear;
}

export function pgCentury(pgYear: number): number {
  return pgYear > 0 ? Math.floor((pgYear - 1) / 100) + 1 : Math.trunc((pgYear + 1) / 100) - 1;
}

export const MONTHS =
  "January February March April May June July August September October November December".split(
    " ",
  );
export const DAYS = "Sunday Monday Tuesday Wednesday Thursday Friday Saturday".split(" ");
const ROMAN_MONTHS = "I II III IV V VI VII VIII IX X XI XII".split(" ");
const DATE_TOKENS =
  "MONTH Y,YYY SSSSS HH24 HH12 YYYY IYYY IDDD SSSS A.M. P.M. B.C. A.D. DDD DAY MON YYY IYY TZH TZM FF1 FF2 FF3 FF4 FF5 FF6 DY IW ID IY WW CC RM OF MS US TZ HH MI SS YY MM DD AM PM BC AD Q W D I Y J".split(
    " ",
  );
/**
 * PostgreSQL's keywords are spelled in one case, or as a calendar word: `MonTH` is `Mon` with the
 * suffix `TH`. Longest first.
 */
const SPELLINGS: ReadonlyArray<readonly [spelling: string, token: string]> = DATE_TOKENS.flatMap(
  (token) =>
    [
      token,
      token.toLowerCase(),
      ...(["MONTH", "MON", "DAY", "DY"].includes(token)
        ? [token.charAt(0) + token.slice(1).toLowerCase()]
        : []),
    ].map((spelling) => [spelling, token] as const),
);
/** What may follow a field, right after it: an ordinal's ending, or `SP`, which changes nothing. */
const FIELD_SUFFIXES = ["TH", "th", "SP"] as const;

export interface TemplateItem {
  readonly token?: string;
  readonly rawToken?: string;
  readonly suffix?: (typeof FIELD_SUFFIXES)[number];
  readonly literal?: string;
  readonly fill: boolean;
}

/**
 * The template's fields and text, as PostgreSQL's `parse_format` reads it: at each place one prefix
 * (`FM`), then a field with at most one suffix; what is no field is text, a suffix after a prefix
 * too (`YYYYFMth` is the year and "th").
 */
function parseDateTemplate(template: string): TemplateItem[] {
  const items: TemplateItem[] = [];
  const next = <T extends string>(spellings: readonly T[]): T | undefined =>
    spellings.find((spelling) => template.startsWith(spelling, index));
  const suffixOf = (): (typeof FIELD_SUFFIXES)[number] | undefined => {
    const suffix = next(FIELD_SUFFIXES);
    index += suffix?.length ?? 0;
    return suffix;
  };
  let index = 0;
  while (index < template.length) {
    const fill = next(["FM", "fm"]) !== undefined;
    if (fill) index += 2;
    else {
      const localized = next(["TM", "tm"]);
      if (localized !== undefined)
        throw new UnsupportedPlanError(
          `TO_CHAR/TO_DATE does not support datetime template token "${localized}"`,
        );
    }
    if (index >= template.length) break;
    if (next(["FX", "fx"]) !== undefined) {
      // A field that writes nothing.
      index += 2;
      suffixOf();
      continue;
    }
    const known = SPELLINGS.find(([spelling]) => template.startsWith(spelling, index));
    if (known !== undefined) {
      const [rawToken, token] = known;
      index += rawToken.length;
      const suffix = suffixOf();
      items.push({ token, rawToken, fill, ...(suffix === undefined ? {} : { suffix }) });
      continue;
    }
    if (template[index] !== '"') {
      // Outside quotes a backslash only keeps a quote from opening a text.
      if (template.startsWith('\\"', index)) index++;
      items.push({ literal: template[index++] ?? "", fill: false });
      continue;
    }
    let text = "";
    for (index++; index < template.length && template[index] !== '"'; index++) {
      if (template[index] === "\\" && index + 1 < template.length) index++;
      text += template[index] ?? "";
    }
    index++;
    items.push({ literal: text, fill: false });
  }
  return items;
}

let lastTemplate = "",
  lastItems: readonly TemplateItem[] = [];
/** `parseDateTemplate`, which a constant template of ordinary length goes through once. */
export function templateItems(template: string): readonly TemplateItem[] {
  if (template === lastTemplate) return lastItems;
  const items = parseDateTemplate(template);
  if (template.length <= 256) {
    lastTemplate = template;
    lastItems = items;
  }
  return items;
}

const encoder = new TextEncoder();

/** A word in the case its field is written in: `MONTH`, `month`, else as the calendar has it. */
function caseWord(word: string, token: string): string {
  if (token === token.toUpperCase()) return word.toUpperCase();
  if (token === token.toLowerCase()) return word.toLowerCase();
  return word;
}

/** The fields of one instant. `set` splits it; the ISO week is worked out only when read. */
class Moment {
  day = 0;
  /** Astronomical year, month, day of month. */
  year = 0;
  month = 0;
  date = 0;
  seconds = 0;
  fraction = 0;
  #isoDay = NaN;
  #iso: readonly [number, number] = [0, 0];

  /** False for an infinity, which has no fields. */
  set(values: Int64Values, slot: number): boolean {
    let rest: number;
    if (values.repr === "safe") {
      const micros = values.values[slot] ?? 0;
      this.#setDay(dayOf(micros));
      rest = micros - this.day * DAY_MICROS;
    } else {
      const micros = values.values[slot] ?? 0n;
      if (micros === TIMESTAMP_POS_INFINITY || micros === TIMESTAMP_NEG_INFINITY) return false;
      let day = micros / MICROS_PER_DAY_BIG,
        left = micros % MICROS_PER_DAY_BIG;
      if (left < 0n) {
        left += MICROS_PER_DAY_BIG;
        day -= 1n;
      }
      this.#setDay(Number(day));
      rest = Number(left);
    }
    this.seconds = Math.floor(rest / 1_000_000);
    this.fraction = rest - this.seconds * 1_000_000;
    return true;
  }
  #setDay(day: number): void {
    // Rows near each other often share a day.
    if (day === this.day && this.month !== 0) return;
    this.day = day;
    [this.year, this.month, this.date] = civilFromDays(day);
  }
  get hours(): number {
    return (this.seconds / 3600) | 0;
  }
  /** The year PostgreSQL shows, beside BC or AD. */
  get shownYear(): number {
    return this.year <= 0 ? 1 - this.year : this.year;
  }
  get dayOfYear(): number {
    return doyFromDays(this.day, this.year);
  }
  /** The astronomical ISO year and the ISO week. */
  get iso(): readonly [number, number] {
    if (this.#isoDay !== this.day) {
      this.#iso = isoWeekAndYear(this.day);
      this.#isoDay = this.day;
    }
    return this.#iso;
  }
  get shownIsoYear(): number {
    const [year] = this.iso;
    return year <= 0 ? 1 - year : year;
  }
}

/** Writes one field at `out[at]` and returns the position after it. */
type Step = (moment: Moment, out: Uint8Array, at: number) => number;
/** The most bytes a field takes: a month's name, a Julian day, a year with a comma and a `TH`. */
const NUMBER_BYTES = 12;

const put = (bytes: Uint8Array, out: Uint8Array, at: number): number => {
  for (const byte of bytes) out[at++] = byte;
  return at;
};
/** One of `list`'s words, encoded once, padded with spaces to `width`. */
function words(
  list: readonly string[],
  rawToken: string,
  width: number,
  index: (moment: Moment) => number,
): Step {
  const bytes = list.map((word) => encoder.encode(caseWord(word, rawToken).padEnd(width, " ")));
  const none = new Uint8Array(0);
  return (moment, out, at) => put(bytes[index(moment)] ?? none, out, at);
}
const number =
  (width: number, value: (moment: Moment) => number): Step =>
  (moment, out, at) =>
    writeSmall(value(moment), width, out, at);
const two =
  (fill: boolean, value: (moment: Moment) => number): Step =>
  (moment, out, at) => {
    const field = value(moment);
    return fill && field < 10 ? writeSmall(field, 1, out, at) : writeTwo(field, out, at);
  };

const SUFFIXES = ["th", "st", "nd", "rd"].map((suffix) => [
  encoder.encode(suffix),
  encoder.encode(suffix.toUpperCase()),
]);
/** Fields that are words, which take no `TH`. */
const WORDS = new Set(
  "RM TZ TZH TZM OF AM PM A.M. P.M. BC AD B.C. A.D. MONTH MON DAY DY".split(" "),
);
/** `number`, then `st`, `nd`, `rd` or `th` for its last two digits. */
const ordinal =
  (number: Step, upper: boolean): Step =>
  (moment, out, at) => {
    const end = number(moment, out, at),
      last = (out[end - 1] ?? 0) - 48,
      teen = end - at > 1 && out[end - 2] === 49;
    const suffix = SUFFIXES[last <= 3 && !teen ? last : 0]?.[upper ? 1 : 0];
    return suffix === undefined ? end : put(suffix, out, end);
  };

function stepOf(token: string, rawToken: string, fill: boolean, zoned: boolean): Step {
  const width = (digits: number): number => (fill ? 1 : digits);
  switch (token) {
    case "YYYY":
      return number(width(4), (m) => m.shownYear);
    case "Y,YYY":
      return (m, out, at) => {
        at = writeSmall((m.shownYear / 1000) | 0, 1, out, at);
        out[at++] = 44;
        return writeSmall(m.shownYear % 1000, 3, out, at);
      };
    case "YYY":
      return number(width(3), (m) => m.shownYear % 1000);
    case "YY":
      return two(fill, (m) => m.shownYear % 100);
    case "Y":
      return number(1, (m) => m.shownYear % 10);
    case "IYYY":
      return number(width(4), (m) => m.shownIsoYear);
    case "IYY":
      return number(width(3), (m) => m.shownIsoYear % 1000);
    case "IY":
      return two(fill, (m) => m.shownIsoYear % 100);
    case "I":
      return number(1, (m) => m.shownIsoYear % 10);
    case "CC":
      return (m, out, at) => {
        const century = pgCentury(pgYearFromAstro(m.year));
        if (century < 0) out[at++] = 45;
        return writeSmall(Math.abs(century), width(2), out, at);
      };
    case "MM":
      return two(fill, (m) => m.month);
    case "RM":
      return words(ROMAN_MONTHS, rawToken, fill ? 0 : 4, (m) => m.month - 1);
    case "DD":
      return two(fill, (m) => m.date);
    case "DDD":
      return number(width(3), (m) => m.dayOfYear);
    case "IDDD":
      return number(width(3), (m) => {
        const january4 = daysFromCivil(m.iso[0], 1, 4);
        return m.day - (january4 - (isoDowFromDays(january4) - 1)) + 1;
      });
    case "D":
      return number(1, (m) => dowFromDays(m.day) + 1);
    case "ID":
      return number(1, (m) => isoDowFromDays(m.day));
    case "Q":
      return number(1, (m) => (((m.month - 1) / 3) | 0) + 1);
    case "IW":
      return two(fill, (m) => m.iso[1]);
    case "WW":
      return two(fill, (m) => (((m.dayOfYear - 1) / 7) | 0) + 1);
    case "W":
      return number(1, (m) => (((m.date - 1) / 7) | 0) + 1);
    case "J":
      return number(1, (m) => m.day + PG_EPOCH_JULIAN_DAY);
    case "HH24":
      return two(fill, (m) => m.hours);
    case "HH12":
    case "HH":
      return two(fill, (m) => m.hours % 12 || 12);
    case "MI":
      return two(fill, (m) => ((m.seconds / 60) | 0) % 60);
    case "SS":
      return two(fill, (m) => m.seconds % 60);
    case "SSSSS":
    case "SSSS":
      return number(1, (m) => m.seconds);
    case "MS":
      return number(3, (m) => (m.fraction / 1000) | 0);
    case "US":
      return number(6, (m) => m.fraction);
    case "FF1":
    case "FF2":
    case "FF3":
    case "FF4":
    case "FF5":
    case "FF6": {
      const digits = Number(token[2]),
        unit = 10 ** (6 - digits);
      return number(digits, (m) => (m.fraction / unit) | 0);
    }
    case "TZ":
      // A timestamp without a zone has none to write.
      return words([zoned ? "UTC" : ""], rawToken, 0, () => 0);
    case "TZH":
      return words(["+00"], rawToken, 0, () => 0);
    case "OF":
      return words([fill ? "+0" : "+00"], rawToken, 0, () => 0);
    case "TZM":
      return words(["00"], rawToken, 0, () => 0);
    case "AM":
    case "PM":
      return words(["AM", "PM"], rawToken, 0, (m) => (m.hours < 12 ? 0 : 1));
    case "A.M.":
    case "P.M.":
      return words(["A.M.", "P.M."], rawToken, 0, (m) => (m.hours < 12 ? 0 : 1));
    case "BC":
    case "AD":
      return words(["BC", "AD"], rawToken, 0, (m) => (m.year <= 0 ? 0 : 1));
    case "B.C.":
    case "A.D.":
      return words(["B.C.", "A.D."], rawToken, 0, (m) => (m.year <= 0 ? 0 : 1));
    case "MONTH":
      return words(MONTHS, rawToken, fill ? 0 : 9, (m) => m.month - 1);
    case "MON":
      return words(
        MONTHS.map((month) => month.slice(0, 3)),
        rawToken,
        0,
        (m) => m.month - 1,
      );
    case "DAY":
      return words(DAYS, rawToken, fill ? 0 : 9, (m) => dowFromDays(m.day));
    case "DY":
      return words(
        DAYS.map((day) => day.slice(0, 3)),
        rawToken,
        0,
        (m) => dowFromDays(m.day),
      );
    default:
      return words([rawToken], "Mixed", 0, () => 0);
  }
}

/** A TO_CHAR template over datetimes, parsed. */
export class DatetimeTemplate {
  /** The most bytes one row takes. */
  readonly bound: number;
  readonly #steps: Step[] = [];
  readonly #moment = new Moment();

  constructor(template: string, zoned: boolean) {
    let bound = 0,
      literal = "";
    const flush = (): void => {
      if (literal === "") return;
      const bytes = encoder.encode(literal);
      bound += bytes.length;
      this.#steps.push((_, out, at) => put(bytes, out, at));
      literal = "";
    };
    for (const { token, rawToken = token, suffix, literal: text, fill } of templateItems(
      template,
    )) {
      if (token === undefined || rawToken === undefined) {
        literal += text ?? "";
        continue;
      }
      flush();
      const step = stepOf(token, rawToken, fill, zoned);
      this.#steps.push(
        suffix === undefined || suffix === "SP" || WORDS.has(token)
          ? step
          : ordinal(step, suffix === "TH"),
      );
      bound += NUMBER_BYTES;
    }
    flush();
    this.bound = bound;
  }
  /** Slot `slot`'s text at `out[at]`, which has `bound` bytes, or −1 for an infinity: NULL. */
  write(values: Int64Values, slot: number, out: Uint8Array, at: number): number {
    if (!this.#moment.set(values, slot)) return -1;
    for (const step of this.#steps) at = step(this.#moment, out, at);
    return at;
  }
}
