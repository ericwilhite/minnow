/** Prebuilt typed dec64 page sums. Callers retain BATCH_ROWS (2048) transition steps;
 * unsigned FOR deltas sum below 2^43 and are always exact in float64, including duplicate
 * selections. Dispatch is outside the row loop. The caller owns validity, selected positions,
 * base*count overflow folding, and scale alignment.
 */
import { DELTA_BLOCK } from "../../page/format.js";
import type { PageRows } from "../../page/consume.js";
import type { PageView } from "../../page/decode.js";

/** Result of summing one dec64 FOR page span: non-null count and exact sum of unsigned deltas. */
export interface DecimalPageDeltas {
  count: number;
  deltaSum: number;
}

/** Shared scratch for synchronous page kernels (never live across a suspension point). */
export const DECIMAL_PAGE_DELTAS: DecimalPageDeltas = { count: 0, deltaSum: 0 };

export function sumDec64For8Page(
  view: PageView,
  rows: PageRows | null,
  from: number,
  to: number,
  firstRow: number,
): DecimalPageDeltas {
  const deltas = view.unsigned as Uint8Array;
  const validity = view.validity;
  // −0, not 0: unboxed float64 accumulators from the start (avoids SMI → HeapNumber transitions).
  let s0 = -0;
  let s1 = -0;
  let s2 = -0;
  let s3 = -0;
  let count = 0;
  if (rows === null) {
    if (validity === null) {
      const end = to <= deltas.length ? to : deltas.length;
      let row = from;
      for (; row + 7 < end; row += 8) {
        s0 += deltas[row] ?? 0;
        s1 += deltas[row + 1] ?? 0;
        s2 += deltas[row + 2] ?? 0;
        s3 += deltas[row + 3] ?? 0;
        s0 += deltas[row + 4] ?? 0;
        s1 += deltas[row + 5] ?? 0;
        s2 += deltas[row + 6] ?? 0;
        s3 += deltas[row + 7] ?? 0;
      }
      for (; row + 3 < end; row += 4) {
        s0 += deltas[row] ?? 0;
        s1 += deltas[row + 1] ?? 0;
        s2 += deltas[row + 2] ?? 0;
        s3 += deltas[row + 3] ?? 0;
      }
      for (; row < end; row++) s0 += deltas[row] ?? 0;
      count = to - from;
    } else {
      let row = from;
      const headEnd = Math.min(to, (row + 31) & ~31);
      for (; row < headEnd; row++) {
        const bit = ((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1;
        s0 += (deltas[row] ?? 0) * bit;
        count += bit;
      }
      const wordEnd = to & ~31;
      for (; row < wordEnd; row += 32) {
        const w = validity[row >>> 5] ?? 0;
        if (w === 0) continue;
        if (w === 0xffff_ffff) {
          for (let r = row; r < row + 32; r += 4) {
            s0 += deltas[r] ?? 0;
            s1 += deltas[r + 1] ?? 0;
            s2 += deltas[r + 2] ?? 0;
            s3 += deltas[r + 3] ?? 0;
          }
          count += 32;
        } else {
          let m = w;
          while (m !== 0) {
            const bit = 31 - Math.clz32(m & -m);
            s0 += deltas[row + bit] ?? 0;
            count++;
            m &= m - 1;
          }
        }
      }
      for (; row < to; row++) {
        const bit = ((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1;
        s0 += (deltas[row] ?? 0) * bit;
        count += bit;
      }
    }
  } else {
    if (validity === null) {
      let k = from;
      for (; k + 3 < to; k += 4) {
        s0 += deltas[(rows[k] ?? 0) - firstRow] ?? 0;
        s1 += deltas[(rows[k + 1] ?? 0) - firstRow] ?? 0;
        s2 += deltas[(rows[k + 2] ?? 0) - firstRow] ?? 0;
        s3 += deltas[(rows[k + 3] ?? 0) - firstRow] ?? 0;
      }
      for (; k < to; k++) s0 += deltas[(rows[k] ?? 0) - firstRow] ?? 0;
      count = to - from;
    } else {
      for (let k = from; k < to; k++) {
        const row = (rows[k] ?? 0) - firstRow;
        const bit = ((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1;
        s0 += (deltas[row] ?? 0) * bit;
        count += bit;
      }
    }
  }
  DECIMAL_PAGE_DELTAS.count = count;
  DECIMAL_PAGE_DELTAS.deltaSum = 0 + (s0 + s1 + (s2 + s3));
  return DECIMAL_PAGE_DELTAS;
}

export function sumDec64For16Page(
  view: PageView,
  rows: PageRows | null,
  from: number,
  to: number,
  firstRow: number,
): DecimalPageDeltas {
  const deltas = view.unsigned as Uint16Array;
  const validity = view.validity;
  let s0 = -0;
  let s1 = -0;
  let s2 = -0;
  let s3 = -0;
  let count = 0;
  if (rows === null) {
    if (validity === null) {
      const end = to <= deltas.length ? to : deltas.length;
      let row = from;
      for (; row + 7 < end; row += 8) {
        s0 += deltas[row] ?? 0;
        s1 += deltas[row + 1] ?? 0;
        s2 += deltas[row + 2] ?? 0;
        s3 += deltas[row + 3] ?? 0;
        s0 += deltas[row + 4] ?? 0;
        s1 += deltas[row + 5] ?? 0;
        s2 += deltas[row + 6] ?? 0;
        s3 += deltas[row + 7] ?? 0;
      }
      for (; row + 3 < end; row += 4) {
        s0 += deltas[row] ?? 0;
        s1 += deltas[row + 1] ?? 0;
        s2 += deltas[row + 2] ?? 0;
        s3 += deltas[row + 3] ?? 0;
      }
      for (; row < end; row++) s0 += deltas[row] ?? 0;
      count = to - from;
    } else {
      let row = from;
      const headEnd = Math.min(to, (row + 31) & ~31);
      for (; row < headEnd; row++) {
        const bit = ((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1;
        s0 += (deltas[row] ?? 0) * bit;
        count += bit;
      }
      const wordEnd = to & ~31;
      for (; row < wordEnd; row += 32) {
        const w = validity[row >>> 5] ?? 0;
        if (w === 0) continue;
        if (w === 0xffff_ffff) {
          for (let r = row; r < row + 32; r += 4) {
            s0 += deltas[r] ?? 0;
            s1 += deltas[r + 1] ?? 0;
            s2 += deltas[r + 2] ?? 0;
            s3 += deltas[r + 3] ?? 0;
          }
          count += 32;
        } else {
          let m = w;
          while (m !== 0) {
            const bit = 31 - Math.clz32(m & -m);
            s0 += deltas[row + bit] ?? 0;
            count++;
            m &= m - 1;
          }
        }
      }
      for (; row < to; row++) {
        const bit = ((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1;
        s0 += (deltas[row] ?? 0) * bit;
        count += bit;
      }
    }
  } else {
    if (validity === null) {
      let k = from;
      for (; k + 3 < to; k += 4) {
        s0 += deltas[(rows[k] ?? 0) - firstRow] ?? 0;
        s1 += deltas[(rows[k + 1] ?? 0) - firstRow] ?? 0;
        s2 += deltas[(rows[k + 2] ?? 0) - firstRow] ?? 0;
        s3 += deltas[(rows[k + 3] ?? 0) - firstRow] ?? 0;
      }
      for (; k < to; k++) s0 += deltas[(rows[k] ?? 0) - firstRow] ?? 0;
      count = to - from;
    } else {
      for (let k = from; k < to; k++) {
        const row = (rows[k] ?? 0) - firstRow;
        const bit = ((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1;
        s0 += (deltas[row] ?? 0) * bit;
        count += bit;
      }
    }
  }
  DECIMAL_PAGE_DELTAS.count = count;
  DECIMAL_PAGE_DELTAS.deltaSum = 0 + (s0 + s1 + (s2 + s3));
  return DECIMAL_PAGE_DELTAS;
}

export function sumDec64For32Page(
  view: PageView,
  rows: PageRows | null,
  from: number,
  to: number,
  firstRow: number,
): DecimalPageDeltas {
  const deltas = view.unsigned as Uint32Array;
  const validity = view.validity;
  let s0 = -0;
  let s1 = -0;
  let s2 = -0;
  let s3 = -0;
  let count = 0;
  if (rows === null) {
    if (validity === null) {
      const end = to <= deltas.length ? to : deltas.length;
      let row = from;
      for (; row + 7 < end; row += 8) {
        s0 += deltas[row] ?? 0;
        s1 += deltas[row + 1] ?? 0;
        s2 += deltas[row + 2] ?? 0;
        s3 += deltas[row + 3] ?? 0;
        s0 += deltas[row + 4] ?? 0;
        s1 += deltas[row + 5] ?? 0;
        s2 += deltas[row + 6] ?? 0;
        s3 += deltas[row + 7] ?? 0;
      }
      for (; row + 3 < end; row += 4) {
        s0 += deltas[row] ?? 0;
        s1 += deltas[row + 1] ?? 0;
        s2 += deltas[row + 2] ?? 0;
        s3 += deltas[row + 3] ?? 0;
      }
      for (; row < end; row++) s0 += deltas[row] ?? 0;
      count = to - from;
    } else {
      let row = from;
      const headEnd = Math.min(to, (row + 31) & ~31);
      for (; row < headEnd; row++) {
        const bit = ((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1;
        s0 += (deltas[row] ?? 0) * bit;
        count += bit;
      }
      const wordEnd = to & ~31;
      for (; row < wordEnd; row += 32) {
        const w = validity[row >>> 5] ?? 0;
        if (w === 0) continue;
        if (w === 0xffff_ffff) {
          for (let r = row; r < row + 32; r += 4) {
            s0 += deltas[r] ?? 0;
            s1 += deltas[r + 1] ?? 0;
            s2 += deltas[r + 2] ?? 0;
            s3 += deltas[r + 3] ?? 0;
          }
          count += 32;
        } else {
          let m = w;
          while (m !== 0) {
            const bit = 31 - Math.clz32(m & -m);
            s0 += deltas[row + bit] ?? 0;
            count++;
            m &= m - 1;
          }
        }
      }
      for (; row < to; row++) {
        const bit = ((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1;
        s0 += (deltas[row] ?? 0) * bit;
        count += bit;
      }
    }
  } else {
    if (validity === null) {
      let k = from;
      for (; k + 3 < to; k += 4) {
        s0 += deltas[(rows[k] ?? 0) - firstRow] ?? 0;
        s1 += deltas[(rows[k + 1] ?? 0) - firstRow] ?? 0;
        s2 += deltas[(rows[k + 2] ?? 0) - firstRow] ?? 0;
        s3 += deltas[(rows[k + 3] ?? 0) - firstRow] ?? 0;
      }
      for (; k < to; k++) s0 += deltas[(rows[k] ?? 0) - firstRow] ?? 0;
      count = to - from;
    } else {
      for (let k = from; k < to; k++) {
        const row = (rows[k] ?? 0) - firstRow;
        const bit = ((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1;
        s0 += (deltas[row] ?? 0) * bit;
        count += bit;
      }
    }
  }
  DECIMAL_PAGE_DELTAS.count = count;
  DECIMAL_PAGE_DELTAS.deltaSum = 0 + (s0 + s1 + (s2 + s3));
  return DECIMAL_PAGE_DELTAS;
}

const TWO32 = 4_294_967_296;
const HALF_LIMIT = 2 ** 51;

/**
 * Delta-encoded safe dec64 page sum (always non-null per parsePage). Every reconstructed value is
 * proven within ±MAX_SAFE by `view.boundSafe`. Folds partials into `onPart` whenever magnitude
 * could approach 2^52, so every addition stays exact without per-row BigInt work.
 */
export function sumDeltaDec64Page(
  view: PageView,
  rows: PageRows | null,
  from: number,
  to: number,
  firstRow: number,
  onPart: (part: number) => void,
): number {
  const checkpoints = view.checkpoints;
  if (checkpoints === null) throw new TypeError("Expected delta checkpoints");
  const base = view.baseNumber;
  const width = view.width;
  const d8 = width === 1 ? (view.unsigned as Uint8Array) : null;
  const d16 = width === 2 ? (view.unsigned as Uint16Array) : null;
  const d32 = width === 4 ? (view.unsigned as Uint32Array) : null;
  let partial = 0;
  let position = -1;
  let blockEnd = 0;
  let value = 0;
  for (let k = from; k < to; k++) {
    const row = rows === null ? k : (rows[k] ?? 0) - firstRow;
    if (position < 0 || row >= blockEnd) {
      const block = Math.floor(row / DELTA_BLOCK);
      position = block * DELTA_BLOCK;
      blockEnd = position + DELTA_BLOCK;
      value = (checkpoints[block * 2 + 1] ?? 0) * TWO32 + ((checkpoints[block * 2] ?? 0) >>> 0);
    }
    while (position < row) {
      position++;
      const step =
        d8 !== null
          ? (d8[position] ?? 0)
          : d16 !== null
            ? (d16[position] ?? 0)
            : d32 !== null
              ? (d32[position] ?? 0)
              : 0;
      value += base + step;
    }
    if (value > HALF_LIMIT || value < -HALF_LIMIT) {
      if (partial !== 0) {
        onPart(partial);
        partial = 0;
      }
      onPart(value);
    } else {
      const next = partial + value;
      if (next > HALF_LIMIT || next < -HALF_LIMIT) {
        onPart(partial);
        partial = value;
      } else partial = next;
    }
  }
  if (partial !== 0) onPart(partial);
  return to - from;
}
