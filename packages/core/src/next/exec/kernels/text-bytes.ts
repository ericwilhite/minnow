/**
 * Text functions over UTF-8 bytes, a batch in one pass: no value becomes a JavaScript string.
 * UTF-8 is self-synchronizing, so a search for whole characters is a search for their bytes, and
 * a cut at an ASCII byte is a cut between characters.
 *
 * Every argument but the first must be constant and not NULL. A writer declines a row whose result
 * depends on Unicode's tables (the case of a non-ASCII letter); no writer is made for arguments
 * that raise an error or need those tables. `text.ts` computes both.
 */
import type { Vector } from "../../vector/vector.js";
import { DECLINED, IS_NULL, TextColumn, varlenBound, type JsonRowWriter } from "./json-parts.js";
import { md5Into } from "./md5.js";
import { flatOf, isValidSlot } from "./vectors.js";

/** One function of a text column; `bound` is room for every row's result. */
abstract class BytesWriter implements JsonRowWriter {
  readonly #text: TextColumn;
  constructor(
    vector: Vector,
    readonly bound: number,
  ) {
    this.#text = new TextColumn(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const text = this.#text;
    return text.read(row) ? this.put(text.bytes, text.start, text.end, out, at) : IS_NULL;
  }
  protected abstract put(
    bytes: Uint8Array,
    start: number,
    end: number,
    out: Uint8Array,
    at: number,
  ): number;
}

/** Copies `bytes[start … end)`; a short run costs less in place than a view and a call. */
export function copyRun(
  bytes: Uint8Array,
  start: number,
  end: number,
  out: Uint8Array,
  at: number,
): number {
  if (end - start <= 48) for (let k = start; k < end; k++) out[at++] = bytes[k] ?? 0;
  else {
    out.set(bytes.subarray(start, end), at);
    at += end - start;
  }
  return at;
}
/** The first `part` in `bytes[start … end)`, or −1. `part` is not empty. */
export function indexOfBytes(
  bytes: Uint8Array,
  start: number,
  end: number,
  part: Uint8Array,
): number {
  const first = part[0] ?? 0,
    last = end - part.length;
  for (let at = start; at <= last; at++) {
    if (bytes[at] !== first) continue;
    let k = 1;
    while (k < part.length && bytes[at + k] === part[k]) k++;
    if (k === part.length) return at;
  }
  return -1;
}

class Trim extends BytesWriter {
  constructor(
    vector: Vector,
    bound: number,
    /** Set for the ASCII characters to trim; no other byte is. */
    readonly drop: Uint8Array,
    readonly left: boolean,
    readonly right: boolean,
  ) {
    super(vector, bound);
  }
  put(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    const { drop } = this;
    if (this.left) while (start < end && drop[bytes[start] ?? 0] === 1) start++;
    if (this.right) while (end > start && drop[bytes[end - 1] ?? 0] === 1) end--;
    return copyRun(bytes, start, end, out, at);
  }
}
class SplitPart extends BytesWriter {
  constructor(
    vector: Vector,
    bound: number,
    readonly between: Uint8Array,
    /** From 1, or from −1 for the last. */
    readonly field: number,
  ) {
    super(vector, bound);
  }
  put(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    const { between } = this;
    let skip = this.field - 1;
    if (this.field < 0) {
      // Separators are found from the left, so fields are counted from there too.
      let fields = 1;
      for (let from = start; ; fields++) {
        const next = indexOfBytes(bytes, from, end, between);
        if (next < 0) break;
        from = next + between.length;
      }
      skip = fields + this.field;
      if (skip < 0) return at;
    }
    for (; skip > 0; skip--) {
      const next = indexOfBytes(bytes, start, end, between);
      if (next < 0) return at;
      start = next + between.length;
    }
    const stop = indexOfBytes(bytes, start, end, between);
    return copyRun(bytes, start, stop < 0 ? end : stop, out, at);
  }
}
class Replace extends BytesWriter {
  constructor(
    vector: Vector,
    bound: number,
    readonly from: Uint8Array,
    readonly to: Uint8Array,
  ) {
    super(vector, bound);
  }
  put(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    const { from, to } = this;
    for (;;) {
      const next = indexOfBytes(bytes, start, end, from);
      if (next < 0) return copyRun(bytes, start, end, out, at);
      at = copyRun(bytes, start, next, out, at);
      at = copyRun(to, 0, to.length, out, at);
      start = next + from.length;
    }
  }
}
class Pad extends BytesWriter {
  constructor(
    vector: Vector,
    bound: number,
    readonly length: number,
    /** ASCII, not empty. */
    readonly fill: Uint8Array,
    readonly left: boolean,
  ) {
    super(vector, bound);
  }
  put(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    const { fill, length } = this;
    let characters = 0,
      stop = start;
    // Past `length` characters the rest is cut.
    for (; stop < end; stop++)
      if (((bytes[stop] ?? 0) & 0xc0) !== 0x80 && ++characters > length) break;
    if (!this.left) at = copyRun(bytes, start, stop, out, at);
    for (let k = 0, need = length - Math.min(characters, length); k < need; k++)
      out[at++] = fill[k % fill.length] ?? 0;
    return this.left ? copyRun(bytes, start, stop, out, at) : at;
  }
}
const isUpper = (c: number): boolean => c >= 65 && c <= 90,
  isLower = (c: number): boolean => c >= 97 && c <= 122;
class Case extends BytesWriter {
  constructor(
    vector: Vector,
    bound: number,
    readonly upper: boolean,
  ) {
    super(vector, bound);
  }
  put(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    const from = this.upper ? 97 : 65;
    for (let k = start; k < end; k++) {
      const c = bytes[k] ?? 0;
      if (c >= 128) return DECLINED;
      out[at++] = c >= from && c <= from + 25 ? c ^ 32 : c;
    }
    return at;
  }
}
class Initcap extends BytesWriter {
  put(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    let inWord = false;
    for (let k = start; k < end; k++) {
      const c = bytes[k] ?? 0;
      if (c >= 128) return DECLINED;
      out[at++] = (inWord ? isUpper(c) : isLower(c)) ? c ^ 32 : c;
      inWord = isUpper(c) || isLower(c) || (c >= 48 && c <= 57);
    }
    return at;
  }
}
class Reverse extends BytesWriter {
  put(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    for (let stop = end; stop > start;) {
      let from = stop - 1;
      while (from > start && ((bytes[from] ?? 0) & 0xc0) === 0x80) from--;
      for (let k = from; k < stop; k++) out[at++] = bytes[k] ?? 0;
      stop = from;
    }
    return at;
  }
}
class Repeat extends BytesWriter {
  constructor(
    vector: Vector,
    bound: number,
    readonly times: number,
  ) {
    super(vector, bound);
  }
  put(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    if (start < end) for (let k = 0; k < this.times; k++) at = copyRun(bytes, start, end, out, at);
    return at;
  }
}
class Translate extends BytesWriter {
  constructor(
    vector: Vector,
    bound: number,
    /** What each byte becomes; 255, which no UTF-8 holds, for nothing. */
    readonly map: Uint8Array,
  ) {
    super(vector, bound);
  }
  put(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    const { map } = this;
    for (let k = start; k < end; k++) {
      const c = map[bytes[k] ?? 0] ?? 0;
      if (c !== 255) out[at++] = c;
    }
    return at;
  }
}
class Md5 extends BytesWriter {
  put(bytes: Uint8Array, start: number, end: number, out: Uint8Array, at: number): number {
    return md5Into(bytes, start, end, out, at);
  }
}

const SPACE = Uint8Array.of(32);
const ascii = (bytes: Uint8Array): boolean => bytes.every((byte) => byte < 128);
/** The functions `textWriter` may have a writer for. */
export const TEXT_WRITERS: ReadonlySet<string> = new Set(
  "lower upper btrim ltrim rtrim split_part replace lpad rpad initcap reverse repeat translate md5".split(
    " ",
  ),
);
/** The one-pass writer of `fn` over a batch, or null when only the general kernel computes it. */
export function textWriter(
  fn: string,
  vectors: readonly Vector[],
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  const [text, ...rest] = vectors;
  if (text === undefined || !rest.every((v) => v.form === "constant" && isValidSlot(v, 0)))
    return null;
  const bytesAt = (k: number): Uint8Array | undefined => {
    const vector = rest[k];
    if (vector === undefined) return undefined;
    const column = new TextColumn(vector);
    column.read(0);
    return column.bytes.subarray(column.start, column.end);
  };
  const integerAt = (k: number): number => {
    const vector = rest[k],
      data = vector === undefined ? undefined : flatOf(vector).data;
    if (data?.layout !== "i32") throw new TypeError(`${fn} expects an integer`);
    return data.values[0] ?? 0;
  };
  const total = varlenBound(text, rows, count, 0);
  switch (fn) {
    case "lower":
    case "upper":
      return new Case(text, total, fn === "upper");
    case "btrim":
    case "ltrim":
    case "rtrim": {
      const characters = bytesAt(0) ?? SPACE;
      if (!ascii(characters)) return null;
      const drop = new Uint8Array(256);
      for (const byte of characters) drop[byte] = 1;
      return new Trim(text, total, drop, fn !== "rtrim", fn !== "ltrim");
    }
    case "split_part": {
      const between = bytesAt(0),
        field = integerAt(1);
      return between === undefined || between.length === 0 || field === 0
        ? null
        : new SplitPart(text, total, between, field);
    }
    case "replace": {
      const from = bytesAt(0),
        to = bytesAt(1);
      if (from === undefined || to === undefined || from.length === 0) return null;
      const growth = Math.max(0, to.length - from.length);
      return new Replace(text, total + Math.floor(total / from.length) * growth, from, to);
    }
    case "lpad":
    case "rpad": {
      const length = Math.max(0, integerAt(0)),
        fill = bytesAt(1) ?? SPACE;
      return fill.length === 0 || !ascii(fill)
        ? null
        : new Pad(text, total + count * length, length, fill, fn === "lpad");
    }
    case "initcap":
      return new Initcap(text, total);
    case "reverse":
      return new Reverse(text, total);
    case "repeat": {
      const times = Math.max(0, integerAt(0));
      return new Repeat(text, total * times, times);
    }
    case "translate": {
      const from = bytesAt(0),
        to = bytesAt(1);
      if (from === undefined || to === undefined || !ascii(from) || !ascii(to)) return null;
      const map = Uint8Array.from({ length: 256 }, (_, byte) => byte);
      // The first of a repeated character counts; one without a counterpart is dropped.
      for (let k = from.length - 1; k >= 0; k--) map[from[k] ?? 0] = to[k] ?? 255;
      return new Translate(text, total, map);
    }
    case "md5":
      return new Md5(text, 32 * count);
    default:
      return null;
  }
}
