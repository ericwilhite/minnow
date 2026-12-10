/** Representation-neutral PostgreSQL integer input and NUMERIC modifier checks. */
const isSpace = (char: string | undefined) =>
  char === " " || (char !== undefined && char >= "\t" && char <= "\r");
const digitValue = (char: string | undefined, base: bigint): bigint | null => {
  const digit = char === undefined ? NaN : Number.parseInt(char, Number(base));
  return Number.isNaN(digit) ? null : BigInt(digit);
};

/**
 * An integer type's input, as PostgreSQL 16+'s pg_strtoint16/32/64 (numutils.c) scans it: spaces,
 * a sign, then decimal digits, or 0x, 0o or 0b and digits of that base, an underscore only before
 * a digit (in decimal, not before the first), then spaces. Its value, or the code it is refused
 * with, in the order it scans: 22003 as soon as the digits so far overflow (`-27529118041609.88`
 * for a smallint is out of range, not a syntax error), 22P02 at the first character it cannot
 * take, 22003 when the whole value does not fit. Used by SQL type modifiers, constants and binds.
 */
export function integerInput(text: string, bits: 16 | 32 | 64): bigint | "22P02" | "22003" {
  const limit = 1n << BigInt(bits - 1);
  let at = 0;
  while (isSpace(text[at])) at++;
  const negative = text[at] === "-";
  if (negative || text[at] === "+") at++;
  const prefix = text[at] === "0" ? text[at + 1]?.toLowerCase() : undefined;
  const base = prefix === "x" ? 16n : prefix === "o" ? 8n : prefix === "b" ? 2n : 10n;
  if (base !== 10n) at += 2;
  const first = at;
  let value = 0n;
  for (;;) {
    const digit = digitValue(text[at], base);
    if (digit !== null) {
      if (value > limit / base) return "22003";
      value = value * base + digit;
      at++;
    } else if (text[at] === "_") {
      if (base === 10n && at === first) return "22P02";
      at++;
      if (digitValue(text[at], base) === null) return "22P02";
    } else break;
  }
  if (at === first) return "22P02";
  while (isSpace(text[at])) at++;
  if (at !== text.length) return "22P02";
  if (negative ? value > limit : value >= limit) return "22003";
  return negative ? -value : value;
}

/** PostgreSQL's numerictypmodin (numeric.c) checks precision before scale, once both are int4. */
export function numericTypmodError(precision: number | null, scale: number | null): string | null {
  if (precision !== null && !(Number.isInteger(precision) && precision >= 1 && precision <= 1000))
    return `NUMERIC precision ${String(precision)} must be between 1 and 1000`;
  if (scale !== null && !(Number.isInteger(scale) && scale >= -1000 && scale <= 1000))
    return `NUMERIC scale ${String(scale)} must be between -1000 and 1000`;
  return null;
}
