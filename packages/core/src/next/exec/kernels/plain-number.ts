/**
 * The commonest number text, read from a column's bytes: an optional minus, at most 15 digits, and
 * at most one point with a digit on each side. Its digits are a safe integer. Everything else, a
 * negative zero included, is refused, and the caller reads the text by the type's own input
 * function (numeric-input.ts, types.ts, exec/parameters.ts), which stay the definition of every
 * value and error.
 */
const MINUS = 45;
const POINT = 46;
const ZERO = 48;
const PLAIN_LENGTH = 17;

/** Powers of ten that are exact doubles, for every scale `PlainNumber` reads. */
export const TENS = Float64Array.from({ length: 16 }, (_, k) => 10 ** k);

export class PlainNumber {
  /** The digits, signed: `-12.50` is -1250 at scale 2. Never -0. */
  coefficient = 0;
  scale = 0;
  read(bytes: Uint8Array, start: number, end: number): boolean {
    if (end - start > PLAIN_LENGTH) return false;
    const negative = bytes[start] === MINUS;
    const first = negative ? start + 1 : start;
    let coefficient = 0,
      point = -1;
    for (let at = first; at < end; at++) {
      const digit = (bytes[at] ?? 0) - ZERO;
      if (digit >= 0 && digit <= 9) coefficient = coefficient * 10 + digit;
      else if (digit === POINT - ZERO && point < 0) point = at;
      else return false;
    }
    const digits = end - first - (point < 0 ? 0 : 1);
    if (digits === 0 || digits > 15 || point === first || point === end - 1) return false;
    if (negative && coefficient === 0) return false;
    this.coefficient = negative ? -coefficient : coefficient;
    this.scale = point < 0 ? 0 : end - point - 1;
    return true;
  }
}
