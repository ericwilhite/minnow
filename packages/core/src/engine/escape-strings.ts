/**
 * PostgreSQL 18's escape-string decoding, for next/ (the tokenizer calls it only under
 * `declaredTypesActive`; 0.x keeps its own decoding). One decoder for both forms that spell text
 * with escapes (PostgreSQL docs, sql-syntax-lexical, 4.1.2.2 and 4.1.2.3; scan.l and parser.c):
 *
 * - `E'…'`: `\b \f \n \r \t \v`; `\o`, `\oo`, `\ooo` (octal) and `\xh`, `\xhh` (hex) make one
 *   BYTE each (octal keeps the low 8 bits); `\uXXXX` and `\UXXXXXXXX` make a code point, a UTF-16
 *   surrogate pair making one; any other `\c` is `c`. The bytes of the finished literal must be
 *   UTF-8 with no zero byte, else 22021.
 * - `U&'…'` [UESCAPE 'c']: `cXXXX` and `c+XXXXXX` make a code point (pairs as above), `cc` is `c`.
 *
 * Errors carry PostgreSQL's SQLSTATE: 42601 for a code point of 0, past U+10FFFF, or a surrogate
 * not in a pair, and for a malformed U& escape; 22025 for an E'…' `\u`/`\U` with too few digits;
 * 22021 for invalid UTF-8 or a zero byte. Scanning errors come in text order, and the UTF-8 check
 * runs when the literal is complete, as PostgreSQL's scanner does.
 */
import { SqlCompileError } from "./errors.js";

/** A malformed escape string: PostgreSQL's message, its SQLSTATE, and where it is. */
export class EscapeStringError extends SqlCompileError {
  constructor(
    message: string,
    readonly sqlState: "22021" | "22025" | "42601",
    offset: number,
    length: number,
  ) {
    super(message, offset, length);
  }
}

const SIMPLE: Readonly<Record<string, string>> = {
  b: "\b",
  f: "\f",
  n: "\n",
  r: "\r",
  t: "\t",
  v: "\v",
};
const encoder = new TextEncoder();

function isHex(code: number): boolean {
  return (code >= 48 && code <= 57) || (code >= 65 && code <= 70) || (code >= 97 && code <= 102);
}

/** The number of hex digits (at most `most`) at `index`. */
function hexRun(sql: string, index: number, most: number): number {
  let count = 0;
  while (count < most && isHex(sql.charCodeAt(index + count))) count += 1;
  return count;
}

const isHigh = (code: number) => code >= 0xd800 && code <= 0xdbff;
const isLow = (code: number) => code >= 0xdc00 && code <= 0xdfff;
const pair = (high: number, low: number) => 0x10000 + ((high - 0xd800) << 10) + (low - 0xdc00);

/** 42601 unless `code` is a code point text can hold (1 to U+10FFFF). */
function checkCodePoint(code: number, offset: number, length: number): void {
  if (code === 0 || code > 0x10ffff)
    throw new EscapeStringError("invalid Unicode escape value", "42601", offset, length);
}

/**
 * The UTF-8 sequence at `at`: its code point, or -1 when PostgreSQL's pg_utf8_islegal refuses it
 * (a zero byte too), and its length by its lead byte, as PostgreSQL reports it.
 */
function sequence(bytes: readonly number[], at: number): readonly [number, number] {
  const lead = bytes[at] ?? 0;
  if (lead < 0x80) return [lead === 0 ? -1 : lead, 1];
  const length =
    (lead & 0xe0) === 0xc0 ? 2 : (lead & 0xf0) === 0xe0 ? 3 : (lead & 0xf8) === 0xf0 ? 4 : 1;
  if (length === 1 || lead < 0xc2 || lead > 0xf4 || at + length > bytes.length) return [-1, length];
  const second = bytes[at + 1] ?? 0;
  const [low, high] =
    lead === 0xe0
      ? [0xa0, 0xbf]
      : lead === 0xed
        ? [0x80, 0x9f]
        : lead === 0xf0
          ? [0x90, 0xbf]
          : lead === 0xf4
            ? [0x80, 0x8f]
            : [0x80, 0xbf];
  if (second < low || second > high) return [-1, length];
  let code = lead & (0xff >> (length + 1));
  for (let k = 1; k < length; k++) {
    const next = bytes[at + k] ?? 0;
    if (next < 0x80 || next > 0xbf) return [-1, length];
    code = (code << 6) | (next & 0x3f);
  }
  return [code, length];
}

/** `bytes` as text, or the index of its first sequence that is not legal UTF-8. */
function decodeUtf8(bytes: readonly number[]): string | number {
  let text = "";
  for (let at = 0; at < bytes.length;) {
    const [code, length] = sequence(bytes, at);
    if (code < 0) return at;
    text += String.fromCodePoint(code);
    at += length;
  }
  return text;
}

/**
 * The `E'…'` literal whose quote is at `quote` (its `E` at `start`): its value and the index after
 * its closing quote. `unterminated` is the tokenizer's own error for a missing closing quote.
 */
export function scanEscapeString(
  sql: string,
  start: number,
  quote: number,
  unterminated: () => Error,
): { readonly value: string; readonly end: number } {
  // Everything but byte escapes is whole code points, so the literal's bytes are UTF-8 exactly
  // when each run of adjacent byte escapes is; a run is decoded when it ends.
  let text = "";
  let run: number[] = [];
  // Once a run is not UTF-8: that run, then the literal's bytes after it, for PostgreSQL's message.
  let invalid = null as number[] | null;
  const flush = () => {
    if (run.length === 0) return;
    const decoded = decodeUtf8(run);
    if (typeof decoded === "string") text += decoded;
    else invalid = run;
    run = [];
  };
  const append = (part: string) => {
    if (invalid === null) flush();
    if (invalid === null) text += part;
    else for (const byte of encoder.encode(part)) invalid.push(byte);
  };
  const appendByte = (byte: number) => {
    if (invalid !== null) invalid.push(byte);
    else if (run.length === 0 && byte !== 0 && byte < 0x80) text += String.fromCharCode(byte);
    else run.push(byte);
  };
  let index = quote + 1;
  for (;;) {
    const special = nextSpecial(sql, index);
    if (special > index) append(sql.slice(index, special));
    index = special;
    if (index >= sql.length) throw unterminated();
    if (sql.charCodeAt(index) === 39) {
      if (sql.charCodeAt(index + 1) !== 39) {
        // A continued constant keeps this one's state: its escapes, and its bytes so far.
        const continued = quoteContinuation(sql, index + 1);
        if (continued < 0) break;
        index = continued + 1;
        continue;
      }
      append("'");
      index += 2;
      continue;
    }
    // A backslash.
    const next = sql[index + 1];
    if (next === undefined) {
      append("\\");
      index += 1;
    } else if (next === "u" || next === "U") {
      const code = unicodeEscape(sql, index);
      const width = next === "u" ? 6 : 10;
      if (isLow(code))
        throw new EscapeStringError("invalid Unicode surrogate pair", "42601", index, width);
      if (isHigh(code)) {
        // PostgreSQL's xeu state: only a low-surrogate escape may follow.
        const after = index + width;
        const follow = sql[after + 1];
        if (sql[after] !== "\\" || (follow !== "u" && follow !== "U"))
          throw new EscapeStringError("invalid Unicode surrogate pair", "42601", after, 1);
        const low = unicodeEscape(sql, after);
        const lowWidth = follow === "u" ? 6 : 10;
        if (!isLow(low))
          throw new EscapeStringError("invalid Unicode surrogate pair", "42601", after, lowWidth);
        append(String.fromCodePoint(pair(code, low)));
        index = after + lowWidth;
      } else {
        checkCodePoint(code, index, width);
        append(String.fromCodePoint(code));
        index += width;
      }
    } else if (next >= "0" && next <= "7") {
      let value = 0;
      let digits = 0;
      for (let code = sql.charCodeAt(index + 1); digits < 3 && code >= 48 && code <= 55;) {
        value = value * 8 + code - 48;
        digits += 1;
        code = sql.charCodeAt(index + 1 + digits);
      }
      appendByte(value & 0xff);
      index += 1 + digits;
    } else if (next === "x" && isHex(sql.charCodeAt(index + 2))) {
      const digits = hexRun(sql, index + 2, 2);
      appendByte(Number.parseInt(sql.slice(index + 2, index + 2 + digits), 16));
      index += 2 + digits;
    } else {
      const character = String.fromCodePoint(sql.codePointAt(index + 1) ?? 0);
      append(SIMPLE[character] ?? character);
      index += 1 + character.length;
    }
  }
  const end = index + 1;
  if (invalid === null) flush();
  if (invalid === null) return { value: text, end };
  const at = decodeUtf8(invalid) as number;
  const shown = invalid
    .slice(at, at + sequence(invalid, at)[1])
    .map((byte) => `0x${byte.toString(16).padStart(2, "0")}`);
  throw new EscapeStringError(
    `invalid byte sequence for encoding "UTF8": ${shown.join(" ")}`,
    "22021",
    start,
    end - start,
  );
}

/**
 * Where the quote that continues a string constant ending just before `index` is, or -1. Two
 * constants separated only by whitespace with at least one newline are one (scan.l
 * `quotecontinue`: `{whitespace_with_newline}{quote}`): spaces, tabs, vertical tabs, form feeds,
 * newlines and `--` comments, a comment ended by a newline.
 */
export function quoteContinuation(sql: string, index: number): number {
  let newline = false;
  for (;;) {
    const code = sql.charCodeAt(index);
    if (code === 10 || code === 13) {
      newline = true;
      index += 1;
    } else if (code === 32 || code === 9 || code === 11 || code === 12) index += 1;
    else if (code === 45 && sql.charCodeAt(index + 1) === 45) {
      // A comment runs to the end of its line, and only a newline may end it here.
      index += 2;
      while (index < sql.length && sql.charCodeAt(index) !== 10 && sql.charCodeAt(index) !== 13)
        index += 1;
      if (index >= sql.length) return -1;
    } else return newline && code === 39 ? index : -1;
  }
}

/** The next quote or backslash at or after `index`, or the text's length. */
function nextSpecial(sql: string, index: number): number {
  const quote = sql.indexOf("'", index);
  const backslash = sql.indexOf("\\", index);
  const found = quote < 0 ? backslash : backslash < 0 ? quote : Math.min(quote, backslash);
  return found < 0 ? sql.length : found;
}

/** The value of the `\u` or `\U` escape at `index`; 22025 when it has too few hex digits. */
function unicodeEscape(sql: string, index: number): number {
  const want = sql[index + 1] === "u" ? 4 : 8;
  const digits = hexRun(sql, index + 2, want);
  if (digits < want)
    throw new EscapeStringError("invalid Unicode escape", "22025", index, 2 + digits);
  return Number.parseInt(sql.slice(index + 2, index + 2 + want), 16);
}

/** Whether `escape` may be a U& string's escape character (PostgreSQL's check_uescapechar). */
export function isUnicodeEscapeCharacter(escape: string): boolean {
  return encoder.encode(escape).length === 1 && !/^[0-9A-Fa-f+'"\s]$/u.test(escape);
}

/**
 * The value of a `U&'…'` body `raw` (its doubled quotes already undone) with escape character
 * `escape`; `offset` is where the token starts, for error positions (PostgreSQL's str_udeescape).
 */
export function decodeUnicodeString(raw: string, escape: string, offset: number): string {
  let out = "";
  let high = 0;
  const at = (index: number) => offset + 3 + index;
  const invalidPair = (index: number) =>
    new EscapeStringError("invalid Unicode surrogate pair", "42601", at(index), 1);
  let index = 0;
  while (index < raw.length) {
    const next = raw.indexOf(escape, index);
    const plainEnd = next < 0 ? raw.length : next;
    if (plainEnd > index) {
      if (high !== 0) throw invalidPair(index);
      out += raw.slice(index, plainEnd);
      index = plainEnd;
      continue;
    }
    if (raw[index + 1] === escape) {
      if (high !== 0) throw invalidPair(index);
      out += escape;
      index += 2;
      continue;
    }
    const plus = raw[index + 1] === "+";
    const want = plus ? 6 : 4;
    const from = index + (plus ? 2 : 1);
    if (hexRun(raw, from, want) < want)
      throw new EscapeStringError("invalid Unicode escape", "42601", at(index), 1);
    const code = Number.parseInt(raw.slice(from, from + want), 16);
    checkCodePoint(code, at(index), from + want - index);
    if (high !== 0) {
      if (!isLow(code)) throw invalidPair(index);
      out += String.fromCodePoint(pair(high, code));
      high = 0;
    } else if (isLow(code)) throw invalidPair(index);
    else if (isHigh(code)) high = code;
    else out += String.fromCodePoint(code);
    index = from + want;
  }
  if (high !== 0) throw invalidPair(index);
  return out;
}
