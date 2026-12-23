/**
 * The order of NUMERIC values, as one exact comparison. JSONB values and SQL arrays, whose order
 * PostgreSQL also defines by their members, are in kernels/structural-order.ts.
 */
import type { DecimalKey } from "../keys/key-encoding.js";

/** PostgreSQL NUMERIC total-order class: −Infinity < finite < +Infinity < NaN. */
function decimalSpecialRank(special: DecimalKey["special"]): number {
  if (special === undefined) return 0;
  if (special === "-Infinity") return -1;
  return special === "Infinity" ? 1 : 2;
}

/**
 * NUMERIC total order (PostgreSQL: −Infinity < finite < +Infinity < NaN, with NaN = NaN)
 * without aligning scales (review A1-5 finding 1): every zero is the same value whatever its
 * scale; otherwise sign, then the adjusted exponent (digits − scale: where the decimal point
 * falls), then the digits with trailing zeros dropped. Nothing is multiplied, so
 * `0e1073741823 = 0` costs what `0 = 0` does.
 */
export function compareDecimals(a: DecimalKey, b: DecimalKey): number {
  if (a.special !== undefined || b.special !== undefined) {
    const rankA = decimalSpecialRank(a.special);
    const rankB = decimalSpecialRank(b.special);
    return rankA === rankB ? 0 : rankA < rankB ? -1 : 1;
  }
  const signA = a.coefficient === 0n ? 0 : a.coefficient < 0n ? -1 : 1;
  const signB = b.coefficient === 0n ? 0 : b.coefficient < 0n ? -1 : 1;
  if (signA !== signB) return signA < signB ? -1 : 1;
  if (signA === 0) return 0;
  const digitsA = (signA < 0 ? -a.coefficient : a.coefficient).toString();
  const digitsB = (signB < 0 ? -b.coefficient : b.coefficient).toString();
  const exponentA = digitsA.length - a.scale;
  const exponentB = digitsB.length - b.scale;
  let order: number;
  if (exponentA !== exponentB) order = exponentA < exponentB ? -1 : 1;
  else {
    // Same point position: compare significant digits; a prefix (after trimming) is smaller.
    const x = digitsA.replace(/0+$/u, "");
    const y = digitsB.replace(/0+$/u, "");
    order = x === y ? 0 : x < y ? -1 : 1;
  }
  return signA < 0 && order !== 0 ? -order : order;
}
