/** Streaming JSON validation/navigation: preserve number spellings, duplicate fields and whitespace. */
import { ExecutionError } from "../errors.js";
import type { SlicedJob, Slice } from "../slices.js";

function bad(): never {
  throw new ExecutionError("invalid input syntax for type json", "MINNOW_JSON_INPUT", "22P02");
}
function unicode(): never {
  throw new ExecutionError("unsupported Unicode escape sequence", "MINNOW_JSON_UNICODE", "22P05");
}
const white = (c: number): boolean => c === 32 || c === 9 || c === 10 || c === 13;
const digit = (c: number): boolean => c >= 48 && c <= 57;
const wordByte = (c: number): boolean =>
  digit(c) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c === 95 || c >= 128;
const NUMBER = 256,
  WORD = 257;
const hex = (c: number): number =>
  c >= 48 && c <= 57 ? c - 48 : c >= 65 && c <= 70 ? c - 55 : c >= 97 && c <= 102 ? c - 87 : -1;
export interface JsonBytesSink {
  put(byte: number): void;
}
export interface JsonSpan {
  readonly start: number;
  readonly end: number;
}

/** Cursor checks the worker task clock after bounded byte work, never starts a private task. */
export class JsonScan {
  at = 0;
  #work = 0;
  #tokenStart = 0;
  #tokenEnd = 0;
  constructor(
    readonly bytes: Uint8Array,
    readonly slice: Slice,
    readonly unicodeStrings = false,
    readonly numericValue?: (start: number, end: number) => SlicedJob<void>,
  ) {}
  due(): boolean {
    return (++this.#work & 1023) === 0 && this.slice.due();
  }
  *space(): SlicedJob<void> {
    while (white(this.bytes[this.at] ?? -1)) {
      this.at++;
      if (this.due()) yield;
    }
  }
  *string(): SlicedJob<void> {
    if (this.bytes[this.at++] !== 34) bad();
    while (this.at < this.bytes.length) {
      const c = this.bytes[this.at++] ?? -1;
      if (c === 34) return;
      if (c < 32) bad();
      if (c === 92) {
        const e = this.bytes[this.at++] ?? -1;
        if (e === 117) {
          let cp = 0;
          for (let k = 0; k < 4; k++) {
            const h = hex(this.bytes[this.at++] ?? -1);
            if (h < 0) bad();
            cp = cp * 16 + h;
          }
          // JSONB decodes escapes during lexing, before any later malformed escape/token.
          if (this.unicodeStrings) {
            if (cp === 0) unicode();
            if (cp >= 0xd800 && cp <= 0xdbff) {
              if (this.bytes[this.at++] !== 92 || this.bytes[this.at++] !== 117) bad();
              let low = 0;
              for (let k = 0; k < 4; k++) {
                const h = hex(this.bytes[this.at++] ?? -1);
                if (h < 0) bad();
                low = low * 16 + h;
              }
              if (low < 0xdc00 || low > 0xdfff) bad();
            } else if (cp >= 0xdc00 && cp <= 0xdfff) bad();
          }
        } else if (![34, 92, 47, 98, 102, 110, 114, 116].includes(e)) bad();
      } else if (c >= 128) {
        let n: number, cp: number, minimum: number;
        if (c >= 194 && c <= 223) {
          n = 1;
          cp = c & 31;
          minimum = 128;
        } else if (c >= 224 && c <= 239) {
          n = 2;
          cp = c & 15;
          minimum = 2048;
        } else if (c >= 240 && c <= 244) {
          n = 3;
          cp = c & 7;
          minimum = 65536;
        } else bad();
        for (let k = 0; k < n; k++) {
          const next = this.bytes[this.at++] ?? -1;
          if ((next & 192) !== 128) bad();
          cp = cp * 64 + (next & 63);
        }
        if (cp < minimum || cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff)) bad();
      }
      if (this.due()) yield;
    }
    bad();
  }
  *number(): SlicedJob<void> {
    if (this.bytes[this.at] === 45) this.at++;
    const first = this.bytes[this.at++] ?? -1;
    if (!digit(first)) bad();
    if (first !== 48)
      while (digit(this.bytes[this.at] ?? -1)) {
        this.at++;
        if (this.due()) yield;
      }
    if (this.bytes[this.at] === 46) {
      this.at++;
      if (!digit(this.bytes[this.at] ?? -1)) bad();
      while (digit(this.bytes[this.at] ?? -1)) {
        this.at++;
        if (this.due()) yield;
      }
    }
    const exponent = this.bytes[this.at];
    if (exponent === 101 || exponent === 69) {
      this.at++;
      if (this.bytes[this.at] === 43 || this.bytes[this.at] === 45) this.at++;
      if (!digit(this.bytes[this.at] ?? -1)) bad();
      while (digit(this.bytes[this.at] ?? -1)) {
        this.at++;
        if (this.due()) yield;
      }
    }
    // A numeric prefix followed by an alphanumeric byte is one invalid token, not a
    // valid numeric value. In particular, range conversion must not run on that prefix.
    if (wordByte(this.bytes[this.at] ?? -1)) bad();
  }
  /** Lex exactly one token; scalar semantic actions run only after this lookahead. */
  *token(): SlicedJob<number> {
    yield* this.space();
    const start = this.at,
      c = this.bytes[this.at] ?? -1;
    let token: number;
    if (c === -1) token = 0;
    else if ([123, 125, 91, 93, 44, 58].includes(c)) {
      this.at++;
      token = c;
    } else if (c === 34) {
      yield* this.string();
      token = c;
    } else if (c === 45 || digit(c)) {
      yield* this.number();
      token = NUMBER;
    } else {
      const word = c === 116 ? "true" : c === 102 ? "false" : c === 110 ? "null" : null;
      if (word === null) bad();
      for (let k = 0; k < word.length; k++) if (this.bytes[this.at++] !== word.charCodeAt(k)) bad();
      if (wordByte(this.bytes[this.at] ?? -1)) bad();
      token = WORD;
    }
    this.#tokenStart = start;
    this.#tokenEnd = this.at;
    return token;
  }
  /** Find the maximum nesting first; the caller charges exactly this many stack bytes. */
  *depth(): SlicedJob<number> {
    let depth = 0,
      peak = 0;
    this.at = 0;
    while (this.at < this.bytes.length) {
      const c = this.bytes[this.at];
      if (c === 34) yield* this.string();
      else {
        this.at++;
        if (c === 91 || c === 123) peak = Math.max(peak, ++depth);
        else if (c === 93 || c === 125) depth--;
      }
      if (this.due()) yield;
    }
    this.at = 0;
    return peak + 1;
  }
  /** PostgreSQL's JSON parser lexes one token ahead before numeric semantic actions.
   * Return the measured stack depth without a separate, error-reordering sizing pass. */
  *validate(
    stack: Uint8Array,
    grow?: (previous: Uint8Array, required: number) => SlicedJob<Uint8Array>,
  ): SlicedJob<number> {
    this.at = 0;
    let top = 0,
      peak = 0,
      token = yield* this.token();
    stack[0] = 0;
    for (;;) {
      if (this.due()) yield;
      const state = stack[top];
      if (state === 9) {
        if (token !== 0) bad();
        return peak + 1;
      }
      if (state === 1 || state === 7) {
        if (token === 125 && state === 1) {
          token = yield* this.token();
          top--;
          continue;
        }
        if (token !== 34) bad();
        token = yield* this.token();
        stack[top] = 2;
        continue;
      }
      if (state === 2) {
        if (token !== 58) bad();
        token = yield* this.token();
        stack[top] = 3;
        continue;
      }
      if (state === 4 || state === 6) {
        if (token === (state === 4 ? 125 : 93)) {
          token = yield* this.token();
          top--;
          continue;
        }
        if (token !== 44) bad();
        token = yield* this.token();
        stack[top] = state === 4 ? 7 : 8;
        continue;
      }
      if (state === 5 && token === 93) {
        token = yield* this.token();
        top--;
        continue;
      }
      if (state !== 0 && state !== 3 && state !== 5 && state !== 8) bad();
      stack[top] = state === 0 ? 9 : state === 3 ? 4 : 6;
      if (token === 123 || token === 91) {
        const object = token === 123;
        token = yield* this.token();
        if (++top >= stack.length) {
          if (grow === undefined) bad();
          stack = yield* grow(stack, top + 1);
          if (top >= stack.length) bad();
        }
        peak = Math.max(peak, top);
        stack[top] = object ? 1 : 5;
      } else if (token === NUMBER || token === 34 || token === WORD) {
        const numeric = token === NUMBER,
          start = this.#tokenStart,
          end = this.#tokenEnd;
        token = yield* this.token();
        if (numeric && this.numericValue) yield* this.numericValue(start, end);
      } else bad();
    }
  }
  /** Skip one already-validated value, retaining its original byte range. */
  *valueEnd(): SlicedJob<void> {
    const c = this.bytes[this.at];
    if (c === 34) {
      yield* this.string();
      return;
    }
    if (c === 123 || c === 91) {
      let depth = 0;
      do {
        const b = this.bytes[this.at];
        if (b === 34) yield* this.string();
        else {
          this.at++;
          if (b === 123 || b === 91) depth++;
          else if (b === 125 || b === 93) depth--;
        }
        if (this.due()) yield;
      } while (depth > 0);
    } else
      while (
        this.at < this.bytes.length &&
        !white(this.bytes[this.at] ?? -1) &&
        ![44, 93, 125].includes(this.bytes[this.at] ?? -1)
      ) {
        this.at++;
        if (this.due()) yield;
      }
  }
  *stringBytes(start: number, end: number, sink: JsonBytesSink): SlicedJob<void> {
    for (let p = start + 1; p < end - 1;) {
      let c = this.bytes[p++] ?? 0;
      if (c !== 92) sink.put(c);
      else {
        c = this.bytes[p++] ?? 0;
        if (c !== 117) {
          const v =
            c === 98 ? 8 : c === 102 ? 12 : c === 110 ? 10 : c === 114 ? 13 : c === 116 ? 9 : c;
          sink.put(v);
        } else {
          let cp = 0;
          for (let k = 0; k < 4; k++) cp = cp * 16 + hex(this.bytes[p++] ?? 0);
          if (cp === 0) unicode();
          if (cp >= 0xd800 && cp <= 0xdbff) {
            if (this.bytes[p++] !== 92 || this.bytes[p++] !== 117) bad();
            let low = 0;
            for (let k = 0; k < 4; k++) low = low * 16 + hex(this.bytes[p++] ?? 0);
            if (low < 0xdc00 || low > 0xdfff) bad();
            cp = 0x10000 + (cp - 0xd800) * 1024 + low - 0xdc00;
          } else if (cp >= 0xdc00 && cp <= 0xdfff) bad();
          if (cp < 128) sink.put(cp);
          else if (cp < 2048) {
            sink.put(192 | (cp >>> 6));
            sink.put(128 | (cp & 63));
          } else if (cp < 65536) {
            sink.put(224 | (cp >>> 12));
            sink.put(128 | ((cp >>> 6) & 63));
            sink.put(128 | (cp & 63));
          } else {
            sink.put(240 | (cp >>> 18));
            sink.put(128 | ((cp >>> 12) & 63));
            sink.put(128 | ((cp >>> 6) & 63));
            sink.put(128 | (cp & 63));
          }
        }
      }
      if (this.due()) yield;
    }
  }
  *field(key: Uint8Array | number): SlicedJob<JsonSpan | null> {
    this.at = 0;
    yield* this.space();
    const object = this.bytes[this.at] === 123;
    if (!object && this.bytes[this.at] !== 91) return null;
    if (object !== (typeof key !== "number")) return null;
    const open = this.at++;
    let wanted = typeof key === "number" ? key : -1;
    if (typeof key === "number" && key < 0) {
      let count = 0;
      yield* this.space();
      while (this.bytes[this.at] !== 93) {
        if (this.due()) yield;
        yield* this.valueEnd();
        count++;
        yield* this.space();
        if (this.bytes[this.at] !== 44) break;
        this.at++;
        yield* this.space();
      }
      wanted = count + key;
      this.at = open + 1;
    }
    let result: JsonSpan | null = null,
      index = 0;
    yield* this.space();
    while (this.bytes[this.at] !== (object ? 125 : 93)) {
      if (this.due()) yield;
      let match: boolean;
      if (object && typeof key !== "number") {
        const start = this.at;
        yield* this.string();
        const compared = { at: 0, same: true };
        yield* this.stringBytes(start, this.at, {
          put: (byte) => {
            if (key[compared.at++] !== byte) compared.same = false;
          },
        });
        match = compared.same && compared.at === key.length;
        yield* this.space();
        this.at++;
        yield* this.space();
      } else match = index === wanted;
      const start = this.at;
      yield* this.valueEnd();
      if (match) result = { start, end: this.at };
      index++;
      yield* this.space();
      if (this.bytes[this.at] !== 44) break;
      this.at++;
      yield* this.space();
    }
    return result;
  }
}

/** Synchronous fast-path helpers for small/medium JSON/JSONB values (zero generator allocations). */

export function skipSpaceSync(bytes: Uint8Array, at: number, end: number): number {
  while (at < end) {
    const c = bytes[at] ?? -1;
    if (c !== 32 && c !== 9 && c !== 10 && c !== 13) break;
    at++;
  }
  return at;
}

export function skipStringSync(bytes: Uint8Array, at: number, end: number): number {
  if (at >= end || bytes[at] !== 34) return -1;
  at++;
  while (at < end) {
    const c = bytes[at++] ?? -1;
    if (c === 34) return at;
    if (c === 92) {
      if (at >= end) return -1;
      at++;
    }
  }
  return -1;
}

export function skipValueSync(bytes: Uint8Array, at: number, end: number): number {
  if (at >= end) return -1;
  const c = bytes[at] ?? -1;
  if (c === 34) return skipStringSync(bytes, at, end);
  if (c === 123 || c === 91) {
    let depth = 0;
    do {
      if (at >= end) return -1;
      const b = bytes[at] ?? -1;
      if (b === 34) {
        at = skipStringSync(bytes, at, end);
        if (at < 0) return -1;
      } else {
        at++;
        if (b === 123 || b === 91) depth++;
        else if (b === 125 || b === 93) depth--;
      }
    } while (depth > 0);
    return at;
  }
  const start = at;
  while (at < end) {
    const b = bytes[at] ?? -1;
    if (b === 32 || b === 9 || b === 10 || b === 13 || b === 44 || b === 93 || b === 125) break;
    at++;
  }
  return at > start ? at : -1;
}

function validateStringSync(
  bytes: Uint8Array,
  at: number,
  end: number,
  unicodeStrings: boolean,
): number {
  if (at >= end || bytes[at++] !== 34) bad();
  while (at < end) {
    const c = bytes[at++] ?? -1;
    if (c === 34) return at;
    if (c < 32) bad();
    if (c === 92) {
      const e = at < end ? (bytes[at++] ?? -1) : -1;
      if (e === 117) {
        let cp = 0;
        for (let k = 0; k < 4; k++) {
          const h = at < end ? hex(bytes[at++] ?? -1) : -1;
          if (h < 0) bad();
          cp = (cp << 4) | h;
        }
        if (unicodeStrings) {
          if (cp === 0) unicode();
          if (cp >= 0xd800 && cp <= 0xdbff) {
            if (at + 6 > end || bytes[at++] !== 92 || bytes[at++] !== 117) bad();
            let low = 0;
            for (let k = 0; k < 4; k++) {
              const h = hex(bytes[at++] ?? -1);
              if (h < 0) bad();
              low = (low << 4) | h;
            }
            if (low < 0xdc00 || low > 0xdfff) bad();
          } else if (cp >= 0xdc00 && cp <= 0xdfff) bad();
        }
      } else if (
        e !== 34 &&
        e !== 92 &&
        e !== 47 &&
        e !== 98 &&
        e !== 102 &&
        e !== 110 &&
        e !== 114 &&
        e !== 116
      )
        bad();
    } else if (c >= 128) {
      let n: number, cp: number, minimum: number;
      if (c >= 194 && c <= 223) {
        n = 1;
        cp = c & 31;
        minimum = 128;
      } else if (c >= 224 && c <= 239) {
        n = 2;
        cp = c & 15;
        minimum = 2048;
      } else if (c >= 240 && c <= 244) {
        n = 3;
        cp = c & 7;
        minimum = 65536;
      } else bad();
      for (let k = 0; k < n; k++) {
        const next = at < end ? (bytes[at++] ?? -1) : -1;
        if ((next & 192) !== 128) bad();
        cp = (cp << 6) | (next & 63);
      }
      if (cp < minimum || cp > 0x10ffff || (cp >= 0xd800 && cp <= 0xdfff)) bad();
    }
  }
  bad();
}

function validateNumberSync(bytes: Uint8Array, at: number, end: number): number {
  if (at < end && bytes[at] === 45) at++;
  const first = at < end ? (bytes[at++] ?? -1) : -1;
  if (!digit(first)) bad();
  if (first !== 48) while (at < end && digit(bytes[at] ?? -1)) at++;
  if (at < end && bytes[at] === 46) {
    at++;
    if (at >= end || !digit(bytes[at] ?? -1)) bad();
    while (at < end && digit(bytes[at] ?? -1)) at++;
  }
  const exponent = at < end ? (bytes[at] ?? -1) : -1;
  if (exponent === 101 || exponent === 69) {
    at++;
    if (at < end && (bytes[at] === 43 || bytes[at] === 45)) at++;
    if (at >= end || !digit(bytes[at] ?? -1)) bad();
    while (at < end && digit(bytes[at] ?? -1)) at++;
  }
  if (at < end && wordByte(bytes[at] ?? -1)) bad();
  return at;
}

/**
 * Validates `bytes[start..end)` synchronously using `stack`.
 * Returns `true` if valid, `false` if nesting exceeds `stack.length` (caller should fall back
 * to resumable `JsonScan`), and throws exact PostgreSQL 22P02 / 22P05 errors on malformed input.
 */
export function validateJsonSync(
  bytes: Uint8Array,
  start: number,
  end: number,
  unicodeStrings: boolean,
  stack: Uint8Array,
): boolean {
  let at = start;
  const nextToken = (): number => {
    at = skipSpaceSync(bytes, at, end);
    if (at >= end) return 0;
    const c = bytes[at] ?? -1;
    if (c === 123 || c === 125 || c === 91 || c === 93 || c === 44 || c === 58) {
      at++;
      return c;
    }
    if (c === 34) {
      at = validateStringSync(bytes, at, end, unicodeStrings);
      return 34;
    }
    if (c === 45 || digit(c)) {
      at = validateNumberSync(bytes, at, end);
      return NUMBER;
    }
    if (
      c === 116 &&
      at + 4 <= end &&
      bytes[at + 1] === 114 &&
      bytes[at + 2] === 117 &&
      bytes[at + 3] === 101
    ) {
      at += 4;
      if (at < end && wordByte(bytes[at] ?? -1)) bad();
      return WORD;
    }
    if (
      c === 102 &&
      at + 5 <= end &&
      bytes[at + 1] === 97 &&
      bytes[at + 2] === 108 &&
      bytes[at + 3] === 115 &&
      bytes[at + 4] === 101
    ) {
      at += 5;
      if (at < end && wordByte(bytes[at] ?? -1)) bad();
      return WORD;
    }
    if (
      c === 110 &&
      at + 4 <= end &&
      bytes[at + 1] === 117 &&
      bytes[at + 2] === 108 &&
      bytes[at + 3] === 108
    ) {
      at += 4;
      if (at < end && wordByte(bytes[at] ?? -1)) bad();
      return WORD;
    }
    bad();
  };
  let top = 0;
  let token = nextToken();
  stack[0] = 0;
  for (;;) {
    const state = stack[top];
    if (state === 9) {
      if (token !== 0) bad();
      return true;
    }
    if (state === 1 || state === 7) {
      if (token === 125 && state === 1) {
        token = nextToken();
        top--;
        continue;
      }
      if (token !== 34) bad();
      token = nextToken();
      stack[top] = 2;
      continue;
    }
    if (state === 2) {
      if (token !== 58) bad();
      token = nextToken();
      stack[top] = 3;
      continue;
    }
    if (state === 4 || state === 6) {
      if (token === (state === 4 ? 125 : 93)) {
        token = nextToken();
        top--;
        continue;
      }
      if (token !== 44) bad();
      token = nextToken();
      stack[top] = state === 4 ? 7 : 8;
      continue;
    }
    if (state === 5 && token === 93) {
      token = nextToken();
      top--;
      continue;
    }
    if (state !== 0 && state !== 3 && state !== 5 && state !== 8) bad();
    stack[top] = state === 0 ? 9 : state === 3 ? 4 : 6;
    if (token === 123 || token === 91) {
      const object = token === 123;
      token = nextToken();
      if (++top >= stack.length) return false;
      stack[top] = object ? 1 : 5;
    } else if (token === NUMBER || token === 34 || token === WORD) {
      token = nextToken();
    } else bad();
  }
}

export function matchStringKeySync(
  bytes: Uint8Array,
  start: number,
  end: number,
  key: Uint8Array,
  keyStart: number,
  keyEnd: number,
): boolean {
  const innerStart = start + 1;
  const innerEnd = end - 1;
  // Single-pass fast path: compare raw UTF-8 bytes directly until either a mismatch, end, or `\`.
  let ki = keyStart;
  for (let p = innerStart; p < innerEnd; p++) {
    const c = bytes[p] ?? 0;
    if (c === 92)
      return matchStringKeyEscapedSync(bytes, innerStart, innerEnd, key, keyStart, keyEnd);
    if (ki >= keyEnd || key[ki] !== c) return false;
    ki++;
  }
  return ki === keyEnd;
}

function matchStringKeyEscapedSync(
  bytes: Uint8Array,
  innerStart: number,
  innerEnd: number,
  key: Uint8Array,
  keyStart: number,
  keyEnd: number,
): boolean {
  const state = { ki: keyStart, same: true };
  const checkByte = (b: number): void => {
    if (state.ki >= keyEnd || key[state.ki] !== b) state.same = false;
    state.ki++;
  };
  for (let p = innerStart; p < innerEnd;) {
    let c = bytes[p++] ?? 0;
    if (c !== 92) {
      checkByte(c);
    } else {
      c = bytes[p++] ?? 0;
      if (c !== 117) {
        const v =
          c === 98 ? 8 : c === 102 ? 12 : c === 110 ? 10 : c === 114 ? 13 : c === 116 ? 9 : c;
        checkByte(v);
      } else {
        let cp = 0;
        for (let k = 0; k < 4; k++) {
          const h = hex(bytes[p++] ?? -1);
          if (h < 0) bad();
          cp = (cp << 4) | h;
        }
        if (cp === 0) unicode();
        if (cp >= 0xd800 && cp <= 0xdbff) {
          if (bytes[p++] !== 92 || bytes[p++] !== 117) bad();
          let low = 0;
          for (let k = 0; k < 4; k++) {
            const h = hex(bytes[p++] ?? -1);
            if (h < 0) bad();
            low = (low << 4) | h;
          }
          if (low < 0xdc00 || low > 0xdfff) bad();
          cp = 0x10000 + ((cp - 0xd800) << 10) + (low - 0xdc00);
        } else if (cp >= 0xdc00 && cp <= 0xdfff) bad();
        if (cp < 128) {
          checkByte(cp);
        } else if (cp < 2048) {
          checkByte(192 | (cp >>> 6));
          checkByte(128 | (cp & 63));
        } else if (cp < 65536) {
          checkByte(224 | (cp >>> 12));
          checkByte(128 | ((cp >>> 6) & 63));
          checkByte(128 | (cp & 63));
        } else {
          checkByte(240 | (cp >>> 18));
          checkByte(128 | ((cp >>> 12) & 63));
          checkByte(128 | ((cp >>> 6) & 63));
          checkByte(128 | (cp & 63));
        }
      }
    }
  }
  return state.same && state.ki === keyEnd;
}

/**
 * Extracts a top-level field or array element from a validated JSON/JSONB value `bytes[start..end)`
 * without allocating generators or objects.
 * Returns:
 * - `1` if found (`outSpan[0]` = value start, `outSpan[1]` = value end)
 * - `0` if not found (SQL NULL)
 * - `-1` if unexpected/malformed syntax is encountered (caller must fall back to full validator)
 */
export function extractJsonFieldSync(
  bytes: Uint8Array,
  start: number,
  end: number,
  keyBytes: Uint8Array | null,
  keyStart: number,
  keyEnd: number,
  keyIndex: number,
  isBinary: boolean,
  outSpan: Int32Array,
): -1 | 0 | 1 {
  let at = skipSpaceSync(bytes, start, end);
  if (at >= end) return -1;
  const openChar = bytes[at] ?? -1;
  const isObject = openChar === 123;
  const isArray = openChar === 91;
  if (!isObject && !isArray) {
    // JSONB treats scalars as 1-element arrays for index 0 and -1.
    if (isBinary && keyBytes === null && (keyIndex === 0 || keyIndex === -1)) {
      const valEnd = skipValueSync(bytes, at, end);
      if (valEnd < 0) return -1;
      outSpan[0] = at;
      outSpan[1] = valEnd;
      return 1;
    }
    return 0;
  }
  if (isObject !== (keyBytes !== null)) return 0;
  const openPos = at++;
  if (keyBytes !== null) {
    at = skipSpaceSync(bytes, at, end);
    let found = false;
    while (at < end && bytes[at] !== 125) {
      const kStart = at;
      const kEnd = skipStringSync(bytes, at, end);
      if (kEnd < 0) return -1;
      const matched = matchStringKeySync(bytes, kStart, kEnd, keyBytes, keyStart, keyEnd);
      at = skipSpaceSync(bytes, kEnd, end);
      if (at >= end || bytes[at] !== 58) return -1;
      at = skipSpaceSync(bytes, at + 1, end);
      const vStart = at;
      const vEnd = skipValueSync(bytes, at, end);
      if (vEnd < 0) return -1;
      if (matched) {
        outSpan[0] = vStart;
        outSpan[1] = vEnd;
        found = true;
        // Canonical JSONB has unique keys, so first match is final.
        if (isBinary) return 1;
      }
      at = skipSpaceSync(bytes, vEnd, end);
      if (at < end && bytes[at] === 44) {
        at = skipSpaceSync(bytes, at + 1, end);
      } else if (at < end && bytes[at] === 125) {
        break;
      } else {
        return -1;
      }
    }
    return found ? 1 : 0;
  }
  // Array case.
  let wanted = keyIndex;
  if (wanted < 0) {
    let count = 0;
    at = skipSpaceSync(bytes, at, end);
    while (at < end && bytes[at] !== 93) {
      at = skipValueSync(bytes, at, end);
      if (at < 0) return -1;
      count++;
      at = skipSpaceSync(bytes, at, end);
      if (at < end && bytes[at] === 44) {
        at = skipSpaceSync(bytes, at + 1, end);
      } else if (at < end && bytes[at] === 93) {
        break;
      } else {
        return -1;
      }
    }
    wanted = count + keyIndex;
    if (wanted < 0) return 0;
    at = openPos + 1;
  }
  let index = 0;
  at = skipSpaceSync(bytes, at, end);
  while (at < end && bytes[at] !== 93) {
    const vStart = at;
    const vEnd = skipValueSync(bytes, at, end);
    if (vEnd < 0) return -1;
    if (index === wanted) {
      outSpan[0] = vStart;
      outSpan[1] = vEnd;
      return 1;
    }
    index++;
    at = skipSpaceSync(bytes, vEnd, end);
    if (at < end && bytes[at] === 44) {
      at = skipSpaceSync(bytes, at + 1, end);
    } else if (at < end && bytes[at] === 93) {
      break;
    } else {
      return -1;
    }
  }
  return 0;
}

/**
 * Decodes a JSON string literal `bytes[start..end)` (including quotes) into `out` in a single pass.
 * Returns written byte length `>= 0` inside `out`, or `-1` if decoded output would exceed `out.length`.
 */
export function decodeJsonStringSync(
  bytes: Uint8Array,
  start: number,
  end: number,
  out: Uint8Array,
): number {
  const innerStart = start + 1;
  const innerEnd = end - 1;
  const limit = out.length;
  let pos = 0;
  for (let p = innerStart; p < innerEnd;) {
    let c = bytes[p++] ?? 0;
    if (c !== 92) {
      if (pos >= limit) return -1;
      out[pos++] = c;
    } else {
      c = bytes[p++] ?? 0;
      if (c !== 117) {
        if (pos >= limit) return -1;
        out[pos++] =
          c === 98 ? 8 : c === 102 ? 12 : c === 110 ? 10 : c === 114 ? 13 : c === 116 ? 9 : c;
      } else {
        let cp = 0;
        for (let k = 0; k < 4; k++) {
          const h = hex(bytes[p++] ?? -1);
          if (h < 0) bad();
          cp = (cp << 4) | h;
        }
        if (cp === 0) unicode();
        if (cp >= 0xd800 && cp <= 0xdbff) {
          if (bytes[p++] !== 92 || bytes[p++] !== 117) bad();
          let low = 0;
          for (let k = 0; k < 4; k++) {
            const h = hex(bytes[p++] ?? -1);
            if (h < 0) bad();
            low = (low << 4) | h;
          }
          if (low < 0xdc00 || low > 0xdfff) bad();
          cp = 0x10000 + ((cp - 0xd800) << 10) + (low - 0xdc00);
        } else if (cp >= 0xdc00 && cp <= 0xdfff) bad();
        if (cp < 128) {
          if (pos >= limit) return -1;
          out[pos++] = cp;
        } else if (cp < 2048) {
          if (pos + 2 > limit) return -1;
          out[pos++] = 192 | (cp >>> 6);
          out[pos++] = 128 | (cp & 63);
        } else if (cp < 65536) {
          if (pos + 3 > limit) return -1;
          out[pos++] = 224 | (cp >>> 12);
          out[pos++] = 128 | ((cp >>> 6) & 63);
          out[pos++] = 128 | (cp & 63);
        } else {
          if (pos + 4 > limit) return -1;
          out[pos++] = 240 | (cp >>> 18);
          out[pos++] = 128 | ((cp >>> 12) & 63);
          out[pos++] = 128 | ((cp >>> 6) & 63);
          out[pos++] = 128 | (cp & 63);
        }
      }
    }
  }
  return pos;
}
