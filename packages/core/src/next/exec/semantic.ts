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

const POW10_LIMIT = 64;
const POW10: readonly bigint[] = Array.from(
  { length: POW10_LIMIT + 1 },
  (_, i) => 10n ** BigInt(i),
);
const LOG10_2_LO = 0.301029995;
const LOG10_2_HI = 0.301029996;

/** Exact bit length of a strictly positive BigInt via linear-time base-16 slicing. */
function positiveBitLength(value: bigint): number {
  const hex = value.toString(16);
  const top = parseInt(hex[0] ?? "0", 16);
  return (hex.length - 1) * 4 + (32 - Math.clz32(top));
}

/**
 * NUMERIC total order (PostgreSQL: −Infinity < finite < +Infinity < NaN, with NaN = NaN)
 * without allocating strings in the common equal-scale or bounded-scale-difference cases
 * (review A1-5 finding 1): every zero is the same value whatever its scale; equal scales compare
 * coefficients directly; small scale differences scale by cached powers of ten; huge scale
 * differences compare bit-length exponent bounds first and fall back to index-scanned digits
 * without regex or substring allocation. Nothing multiplies by unbounded scales, so
 * `0e1073741823 = 0` costs what `0 = 0` does.
 */
export function compareDecimals(a: DecimalKey, b: DecimalKey): number {
  if (a.special !== undefined || b.special !== undefined) {
    const rankA = decimalSpecialRank(a.special);
    const rankB = decimalSpecialRank(b.special);
    return rankA === rankB ? 0 : rankA < rankB ? -1 : 1;
  }
  if (a.scale === b.scale) {
    return a.coefficient < b.coefficient ? -1 : a.coefficient > b.coefficient ? 1 : 0;
  }
  const signA = a.coefficient === 0n ? 0 : a.coefficient < 0n ? -1 : 1;
  const signB = b.coefficient === 0n ? 0 : b.coefficient < 0n ? -1 : 1;
  if (signA !== signB) return signA < signB ? -1 : 1;
  if (signA === 0) return 0;
  const diff = a.scale - b.scale;
  const absDiff = diff < 0 ? -diff : diff;
  if (absDiff <= POW10_LIMIT) {
    const factor = POW10[absDiff] ?? 1n;
    const lhs = diff > 0 ? a.coefficient : a.coefficient * factor;
    const rhs = diff > 0 ? b.coefficient * factor : b.coefficient;
    return lhs < rhs ? -1 : lhs > rhs ? 1 : 0;
  }
  const magA = signA < 0 ? -a.coefficient : a.coefficient;
  const magB = signB < 0 ? -b.coefficient : b.coefficient;
  const bitsA = positiveBitLength(magA);
  const bitsB = positiveBitLength(magB);
  const minExpA = Math.floor((bitsA - 1) * LOG10_2_LO) + 1 - a.scale;
  const maxExpA = Math.floor(bitsA * LOG10_2_HI) + 1 - a.scale;
  const minExpB = Math.floor((bitsB - 1) * LOG10_2_LO) + 1 - b.scale;
  const maxExpB = Math.floor(bitsB * LOG10_2_HI) + 1 - b.scale;
  let order: number;
  if (maxExpA < minExpB) order = -1;
  else if (minExpA > maxExpB) order = 1;
  else {
    const digitsA = magA.toString();
    const digitsB = magB.toString();
    const exponentA = digitsA.length - a.scale;
    const exponentB = digitsB.length - b.scale;
    if (exponentA !== exponentB) order = exponentA < exponentB ? -1 : 1;
    else {
      let endA = digitsA.length;
      while (endA > 0 && digitsA.charCodeAt(endA - 1) === 48) endA--;
      let endB = digitsB.length;
      while (endB > 0 && digitsB.charCodeAt(endB - 1) === 48) endB--;
      const common = endA < endB ? endA : endB;
      order = 0;
      for (let i = 0; i < common; i++) {
        const ca = digitsA.charCodeAt(i);
        const cb = digitsB.charCodeAt(i);
        if (ca !== cb) {
          order = ca < cb ? -1 : 1;
          break;
        }
      }
      if (order === 0 && endA !== endB) order = endA < endB ? -1 : 1;
    }
  }
  return signA < 0 && order !== 0 ? -order : order;
}
