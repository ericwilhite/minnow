/**
 * Canonical JSONB text of one small document in a single synchronous pass: no generator, no
 * object tree, nothing allocated per document. `jsonb-canonical.ts` is the general form: it is
 * resumable, takes any size and depth, and raises PostgreSQL's errors. This one declines whatever
 * it does not write itself (malformed input, a deep or large document, a huge exponent), so a
 * caller runs the general form for the result or the error.
 */
import { JsonKeyCursor } from "./json-key.js";

/** The output has too little room left; a caller retries the same value with more. */
export const NO_ROOM = -1;
/** Not a value this path writes: the resumable path gives the result or the error. */
export const DECLINED = -2;

/** The largest document taken: some tenths of a millisecond, so callers check slices per document. */
export const FAST_JSONB_BYTES = 65536;
const MAX_DEPTH = 64;
/** The most members of the objects open at one time. */
const MAX_MEMBERS = 2048;
/** Key start, key end, member end (output positions) and the key's decoded length. */
const MEMBER = 4;
/** Room one document needs before it starts: a separator's space can follow every other byte. */
const roomFor = (bytes: number): number => 2 * bytes + 16;
/** Exponents past this are left to the resumable path, which bounds and slices the digits. */
const MAX_EXPONENT = 400;
const HEX = "0123456789abcdef";
const EMPTY = new Uint8Array(0);

const digit = (c: number): boolean => c >= 48 && c <= 57;
const wordByte = (c: number): boolean =>
  digit(c) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c === 95 || c >= 128;
const hex = (c: number): number =>
  digit(c) ? c - 48 : c >= 65 && c <= 70 ? c - 55 : c >= 97 && c <= 102 ? c - 87 : -1;

/** Four hex digits at `at`, or −1. */
function hex4(bytes: Uint8Array, at: number, end: number): number {
  if (at + 4 > end) return -1;
  let code = 0;
  for (let k = 0; k < 4; k++) {
    const h = hex(bytes[at + k] ?? -1);
    if (h < 0) return -1;
    code = (code << 4) | h;
  }
  return code;
}

/** The length of the well-formed UTF-8 sequence at `at` (a byte past 127), or 0. */
function sequenceLength(bytes: Uint8Array, at: number, end: number): number {
  const c = bytes[at] ?? 0;
  const n = c >= 194 && c <= 223 ? 2 : c >= 224 && c <= 239 ? 3 : c >= 240 && c <= 244 ? 4 : 0;
  if (n === 0 || at + n > end) return 0;
  for (let k = 1; k < n; k++) if (((bytes[at + k] ?? 0) & 192) !== 128) return 0;
  const second = bytes[at + 1] ?? 0;
  // Overlong forms, surrogates and code points past U+10FFFF.
  if (
    (c === 224 && second < 160) ||
    (c === 237 && second > 159) ||
    (c === 240 && second < 144) ||
    (c === 244 && second > 143)
  )
    return 0;
  return n;
}

class CanonicalWriter {
  #bytes: Uint8Array = EMPTY;
  #end = 0;
  #out: Uint8Array = EMPTY;
  /** The output position. */
  #at = 0;
  /** The last string's length in decoded bytes. */
  #decoded = 0;
  #members = 0;
  readonly #member = new Int32Array(MEMBER * MAX_MEMBERS);

  write(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    if (end - start > FAST_JSONB_BYTES) return DECLINED;
    if (out.length - at < roomFor(end - start)) return NO_ROOM;
    this.#bytes = bytes;
    this.#end = end;
    this.#out = out;
    this.#at = at;
    this.#members = 0;
    const next = this.#value(this.#space(start), 0);
    const result = next < 0 ? next : this.#space(next) === end ? this.#at : DECLINED;
    this.#bytes = this.#out = EMPTY;
    return result;
  }

  #space(at: number): number {
    const bytes = this.#bytes;
    while (at < this.#end) {
      const c = bytes[at] ?? 0;
      if (c !== 32 && c !== 10 && c !== 13 && c !== 9) break;
      at++;
    }
    return at;
  }

  /** Writes the value at `at`; returns the position after it, or a refusal. */
  #value(at: number, depth: number): number {
    if (at >= this.#end) return DECLINED;
    const c = this.#bytes[at] ?? 0;
    if (c === 34) return this.#string(at);
    if (c === 123) return depth < MAX_DEPTH ? this.#object(at + 1, depth + 1) : DECLINED;
    if (c === 91) return depth < MAX_DEPTH ? this.#array(at + 1, depth + 1) : DECLINED;
    if (c === 45 || digit(c)) return this.#number(at);
    return this.#word(at, c);
  }

  #word(at: number, first: number): number {
    const word = first === 116 ? "true" : first === 102 ? "false" : first === 110 ? "null" : null;
    if (word === null || at + word.length > this.#end) return DECLINED;
    for (let k = 0; k < word.length; k++) {
      const c = word.charCodeAt(k);
      if (this.#bytes[at + k] !== c) return DECLINED;
      this.#out[this.#at++] = c;
    }
    at += word.length;
    return at < this.#end && wordByte(this.#bytes[at] ?? 0) ? DECLINED : at;
  }

  #array(at: number, depth: number): number {
    const bytes = this.#bytes,
      out = this.#out;
    out[this.#at++] = 91;
    at = this.#space(at);
    if (bytes[at] !== 93 || at >= this.#end)
      for (;;) {
        at = this.#value(at, depth);
        if (at < 0) return at;
        at = this.#space(at);
        const c = at < this.#end ? (bytes[at] ?? 0) : 0;
        if (c === 93) break;
        if (c !== 44) return DECLINED;
        out[this.#at++] = 44;
        out[this.#at++] = 32;
        at = this.#space(at + 1);
      }
    out[this.#at++] = 93;
    return at + 1;
  }

  #object(at: number, depth: number): number {
    const bytes = this.#bytes,
      out = this.#out,
      member = this.#member,
      first = this.#members;
    out[this.#at++] = 123;
    at = this.#space(at);
    let ordered = true;
    if (bytes[at] !== 125 || at >= this.#end)
      for (;;) {
        if (at >= this.#end || bytes[at] !== 34) return DECLINED;
        if (this.#members === MAX_MEMBERS) return DECLINED;
        const entry = MEMBER * this.#members++;
        member[entry] = this.#at;
        at = this.#string(at);
        if (at < 0) return at;
        member[entry + 1] = this.#at;
        member[entry + 3] = this.#decoded;
        if (ordered && entry > MEMBER * first && this.#compare(entry - MEMBER, entry) >= 0)
          ordered = false;
        at = this.#space(at);
        if (at >= this.#end || bytes[at] !== 58) return DECLINED;
        out[this.#at++] = 58;
        out[this.#at++] = 32;
        at = this.#value(this.#space(at + 1), depth);
        if (at < 0) return at;
        member[entry + 2] = this.#at;
        at = this.#space(at);
        const c = at < this.#end ? (bytes[at] ?? 0) : 0;
        if (c === 125) break;
        if (c !== 44) return DECLINED;
        out[this.#at++] = 44;
        out[this.#at++] = 32;
        at = this.#space(at + 1);
      }
    if (!ordered && !this.#order(first)) return NO_ROOM;
    this.#members = first;
    this.#out[this.#at++] = 125;
    return at + 1;
  }

  /** PostgreSQL's key order: shorter decoded UTF-8 first, then bytes. */
  #compare(a: number, b: number): number {
    const member = this.#member,
      out = this.#out,
      length = member[a + 3] ?? 0;
    const shorter = length - (member[b + 3] ?? 0);
    if (shorter !== 0) return shorter;
    const left = member[a] ?? 0,
      right = member[b] ?? 0;
    // Without an escape the text between the quotes is the key.
    if ((member[a + 1] ?? 0) - left === length + 2 && (member[b + 1] ?? 0) - right === length + 2) {
      for (let k = 1; k <= length; k++) {
        const difference = (out[left + k] ?? 0) - (out[right + k] ?? 0);
        if (difference !== 0) return difference;
      }
      return 0;
    }
    const x = new JsonKeyCursor(out),
      y = new JsonKeyCursor(out);
    x.reset(left, member[a + 1] ?? 0);
    y.reset(right, member[b + 1] ?? 0);
    for (let k = 0; k < length; k++) {
      const difference = (x.next() ?? 0) - (y.next() ?? 0);
      if (difference !== 0) return difference;
    }
    return 0;
  }

  /**
   * Rewrites the members from `first` in key order; the last of equal keys stays. The free end of
   * the output holds the copy they are read from: false when it is too short.
   */
  #order(first: number): boolean {
    const member = this.#member,
      out = this.#out;
    const start = member[MEMBER * first] ?? 0,
      copy = this.#at;
    if (out.length - copy < copy - start) return false;
    const entries: number[] = [];
    for (let k = first; k < this.#members; k++) entries.push(MEMBER * k);
    entries.sort((a, b) => this.#compare(a, b) || a - b);
    const kept: number[] = [];
    for (const [k, entry] of entries.entries()) {
      const next = entries[k + 1];
      if (next === undefined || this.#compare(entry, next) !== 0) kept.push(entry);
    }
    out.copyWithin(copy, start, copy);
    let at = start;
    for (const entry of kept) {
      if (at > start) {
        out[at++] = 44;
        out[at++] = 32;
      }
      const from = (member[entry] ?? 0) - start + copy,
        to = (member[entry + 2] ?? 0) - start + copy;
      for (let k = from; k < to; k++) out[at++] = out[k] ?? 0;
    }
    this.#at = at;
    return true;
  }

  #string(at: number): number {
    const bytes = this.#bytes,
      end = this.#end,
      out = this.#out;
    let to = this.#at;
    out[to++] = 34;
    const start = to;
    /** Output bytes of escapes past the one byte each decodes to. */
    let escapes = 0;
    at++;
    for (;;) {
      if (at >= end) return DECLINED;
      const c = bytes[at] ?? 0;
      if (c === 34) break;
      if (c >= 32 && c < 128 && c !== 92) {
        out[to++] = c;
        at++;
        continue;
      }
      if (c < 32) return DECLINED;
      if (c >= 128) {
        const n = sequenceLength(bytes, at, end);
        if (n === 0) return DECLINED;
        for (let k = 0; k < n; k++) out[to++] = bytes[at + k] ?? 0;
        at += n;
        continue;
      }
      let code = at + 1 < end ? (bytes[at + 1] ?? 0) : 0;
      at += 2;
      if (code === 117) {
        code = hex4(bytes, at, end);
        at += 4;
        if (code >= 0xd800 && code <= 0xdbff) {
          const low =
            at + 2 <= end && bytes[at] === 92 && bytes[at + 1] === 117
              ? hex4(bytes, at + 2, end)
              : -1;
          if (low < 0xdc00 || low > 0xdfff) return DECLINED;
          at += 6;
          code = 0x10000 + ((code - 0xd800) << 10) + (low - 0xdc00);
        } else if (code <= 0 || (code >= 0xdc00 && code <= 0xdfff)) return DECLINED;
      } else if (code === 98) code = 8;
      else if (code === 102) code = 12;
      else if (code === 110) code = 10;
      else if (code === 114) code = 13;
      else if (code === 116) code = 9;
      else if (code !== 34 && code !== 92 && code !== 47) return DECLINED;
      if (code < 32 || code === 34 || code === 92) {
        const from = to;
        to = writeEscape(out, to, code);
        escapes += to - from - 1;
      } else if (code < 128) out[to++] = code;
      else if (code < 2048) {
        out[to++] = 192 | (code >>> 6);
        out[to++] = 128 | (code & 63);
      } else if (code < 65536) {
        out[to++] = 224 | (code >>> 12);
        out[to++] = 128 | ((code >>> 6) & 63);
        out[to++] = 128 | (code & 63);
      } else {
        out[to++] = 240 | (code >>> 18);
        out[to++] = 128 | ((code >>> 12) & 63);
        out[to++] = 128 | ((code >>> 6) & 63);
        out[to++] = 128 | (code & 63);
      }
    }
    this.#decoded = to - start - escapes;
    out[to++] = 34;
    this.#at = to;
    return at + 1;
  }

  /** NUMERIC text: the digits as written, without the sign of a zero or an exponent. */
  #number(at: number): number {
    const bytes = this.#bytes,
      end = this.#end,
      out = this.#out,
      start = at;
    if (bytes[at] === 45) at++;
    const from = at;
    if (at >= end || !digit(bytes[at] ?? 0)) return DECLINED;
    if (bytes[at] === 48) at++;
    else while (at < end && digit(bytes[at] ?? 0)) at++;
    const dot = at;
    if (at < end && bytes[at] === 46) {
      at++;
      const fraction = at;
      while (at < end && digit(bytes[at] ?? 0)) at++;
      if (at === fraction) return DECLINED;
    }
    const c = at < end ? (bytes[at] ?? 0) : 0;
    if (c === 101 || c === 69) return this.#exponent(start, from, dot, at);
    if (wordByte(c)) return DECLINED;
    let to = this.#at;
    let k = start;
    if (start < from) {
      let zero = true;
      for (let i = from; i < at && zero; i++) zero = bytes[i] === 48 || bytes[i] === 46;
      if (zero) k = from;
    }
    for (; k < at; k++) out[to++] = bytes[k] ?? 0;
    this.#at = to;
    return at;
  }

  /** `digits e exponent` as plain digits (`jsonb-number.ts` is the general form). */
  #exponent(start: number, from: number, dot: number, mark: number): number {
    const bytes = this.#bytes,
      end = this.#end,
      out = this.#out;
    let at = mark + 1;
    const minus = bytes[at] === 45 && at < end;
    if (at < end && (minus || bytes[at] === 43)) at++;
    const first = at;
    let exponent = 0;
    while (at < end && digit(bytes[at] ?? 0)) {
      exponent = exponent * 10 + (bytes[at++] ?? 48) - 48;
      if (exponent > MAX_EXPONENT) return DECLINED;
    }
    if (at === first || (at < end && wordByte(bytes[at] ?? 0))) return DECLINED;
    if (minus) exponent = -exponent;
    const integral = dot - from,
      digits = mark - from - (mark > dot ? 1 : 0),
      scale = Math.max(0, digits - integral - exponent),
      point = integral + exponent;
    // What follows this number still has the room it was promised.
    if (out.length - this.#at < digits + 2 * Math.abs(exponent) + 4 + roomFor(end - at))
      return NO_ROOM;
    const digitAt = (i: number): number =>
      i < 0 || i >= digits ? 48 : (bytes[from + i + (i >= integral ? 1 : 0)] ?? 48);
    let zeros = 0;
    while (zeros < digits && digitAt(zeros) === 48) zeros++;
    let to = this.#at;
    if (start < from && zeros < digits) out[to++] = 45;
    if (zeros === digits || point <= zeros) out[to++] = 48;
    else for (let i = zeros; i < point; i++) out[to++] = digitAt(i);
    if (scale > 0) {
      out[to++] = 46;
      for (let i = point; i < point + scale; i++) out[to++] = digitAt(i);
    }
    this.#at = to;
    return at;
  }
}

/** Writes a control character, quote or backslash as JSON escapes it. At most 6 bytes. */
export function writeEscape(out: Uint8Array, at: number, code: number): number {
  out[at++] = 92;
  const short =
    code === 8
      ? 98
      : code === 9
        ? 116
        : code === 10
          ? 110
          : code === 12
            ? 102
            : code === 13
              ? 114
              : code;
  if (short >= 32) {
    out[at++] = short;
    return at;
  }
  out[at++] = 117;
  out[at++] = 48;
  out[at++] = 48;
  out[at++] = HEX.charCodeAt(code >>> 4);
  out[at++] = HEX.charCodeAt(code & 15);
  return at;
}

/** Fixed scratch for one synchronous call at a time (R23): 32 KiB for the worker. */
let shared: CanonicalWriter | null = null;

/**
 * Writes the canonical JSONB text of `bytes[start … end)` at `out[at]`. Returns the position
 * after it, `NO_ROOM`, or `DECLINED`. Bytes past `at` are unspecified after a refusal.
 */
export function canonicalJsonbSync(
  bytes: Uint8Array,
  start: number,
  end: number,
  out: Uint8Array,
  at: number,
): number {
  return (shared ??= new CanonicalWriter()).write(bytes, start, end, out, at);
}
