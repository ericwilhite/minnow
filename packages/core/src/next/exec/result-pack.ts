/**
 * Exact-sized, single-pass packing of a result batch slice into wire-ready `WireFlat` columns.
 *
 * Sizes the row count and every column's exact byte length before allocating a single buffer so
 * `ResultSink` never constructs, grows, or discards trial `ColumnStore`s and never carries
 * power-of-two varlen slack onto the wire or into live caches.
 */
import type { PhysicalType } from "../types.js";
import type { FlatVector, Validity, Vector, VectorData } from "../vector/vector.js";
import type { WireFlat } from "./result.js";

const LOOP_COPY_BYTES = 4096;
const SMALL_COPY = 16;

type Varlen = Extract<VectorData, { layout: "varlen" }>;

interface ResolvedColumn {
  /** 0 flat, 1 constant, 2 dictionary. */
  readonly form: 0 | 1 | 2;
  readonly flat: FlatVector;
  readonly validity: Validity | null;
  readonly dictValidity: Validity | null;
  readonly codes: Int32Array | null;
  readonly layout: VectorData["layout"];
  readonly fixedPerRow: number;
  readonly nullable: boolean;
}

export interface PackedFramePlan {
  readonly rows: number;
  readonly payloadBytes: number;
  readonly columns: readonly ResolvedColumn[];
  readonly varlenBytes: Int32Array;
  readonly hasNulls: Uint8Array;
  readonly nullsEmpty: Uint8Array;
}

function fixedRowBytes(data: VectorData): number {
  switch (data.layout) {
    case "bool":
      return 1;
    case "i32":
    case "f32":
      return 4;
    case "f64":
    case "int64":
      return 8;
    case "fixed16":
    case "interval":
      return 16;
    case "varlen":
      return 4;
    case "decimal": {
      if (data.coefficients.repr === "wide") return -1;
      const coeff = data.coefficients.repr === "int128" ? 16 : 8;
      return coeff + (data.scales !== null ? 2 : 0) + (data.specials !== null ? 1 : 0);
    }
  }
}

/** Resolves batch columns once; returns null when any column carries wide decimal BigInts. */
export function resolvePackColumns(columns: readonly Vector[]): ResolvedColumn[] | null {
  const out = new Array<ResolvedColumn>(columns.length);
  for (let c = 0; c < columns.length; c++) {
    const vector = columns[c];
    if (vector === undefined) return null;
    let form: 0 | 1 | 2;
    let flat: FlatVector;
    let validity: Validity | null;
    let dictValidity: Validity | null = null;
    let codes: Int32Array | null = null;
    if (vector.form === "flat") {
      form = 0;
      flat = vector;
      validity = vector.validity;
    } else if (vector.form === "constant") {
      form = 1;
      flat = vector.value;
      validity = vector.value.validity;
    } else {
      form = 2;
      flat = vector.dictionary;
      validity = vector.validity;
      dictValidity = vector.dictionary.validity;
      codes = vector.codes;
    }
    const fixedPerRow = fixedRowBytes(flat.data);
    if (fixedPerRow < 0) return null;
    out[c] = {
      form,
      flat,
      validity,
      dictValidity,
      codes,
      layout: flat.data.layout,
      fixedPerRow,
      nullable: validity !== null || dictValidity !== null,
    };
  }
  return out;
}

function isValidBit(validity: Validity, row: number): boolean {
  return (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0;
}

/** Whether any bit in `[from, from + n)` is clear in `validity`. */
function rangeHasNulls(validity: Validity, from: number, n: number): boolean {
  if (n <= 0) return false;
  const end = from + n;
  const firstWord = from >>> 5;
  const lastWord = (end - 1) >>> 5;
  const firstBit = from & 31;
  const lastBit = end & 31;
  if (firstWord === lastWord) {
    const mask =
      lastBit === 0
        ? (0xffff_ffff << firstBit) >>> 0
        : (((1 << lastBit) - 1) & ~((1 << firstBit) - 1)) >>> 0;
    return ((validity[firstWord] ?? 0) & mask) >>> 0 !== mask;
  }
  if (firstBit !== 0) {
    const mask = (0xffff_ffff << firstBit) >>> 0;
    if (((validity[firstWord] ?? 0) & mask) >>> 0 !== mask) return true;
  } else if ((validity[firstWord] ?? 0) !== 0xffff_ffff) {
    return true;
  }
  for (let w = firstWord + 1; w < lastWord; w++) {
    if ((validity[w] ?? 0) !== 0xffff_ffff) return true;
  }
  if (lastBit !== 0) {
    const mask = ((1 << lastBit) - 1) >>> 0;
    return ((validity[lastWord] ?? 0) & mask) >>> 0 !== mask;
  }
  return (validity[lastWord] ?? 0) !== 0xffff_ffff;
}

function copyValidityRange(src: Validity, from: number, n: number, dst: Uint32Array): void {
  const words = dst.length;
  const bitOffset = from & 31;
  const wordStart = from >>> 5;
  if (bitOffset === 0) {
    for (let w = 0; w < words; w++) dst[w] = src[wordStart + w] ?? 0xffff_ffff;
  } else {
    const inv = 32 - bitOffset;
    for (let w = 0; w < words; w++) {
      const lo = (src[wordStart + w] ?? 0) >>> bitOffset;
      const hi = (src[wordStart + w + 1] ?? 0xffff_ffff) << inv;
      dst[w] = (lo | hi) >>> 0;
    }
  }
  const rem = n & 31;
  if (rem !== 0) {
    const tailMask = (0xffff_ffff << rem) >>> 0;
    dst[words - 1] = ((dst[words - 1] ?? 0) | tailMask) >>> 0;
  }
}

function measureColumn(
  col: ResolvedColumn,
  selection: Uint16Array | null,
  at: number,
  n: number,
): { readonly varlenBytes: number; readonly hasNulls: boolean; readonly nullsEmpty: boolean } {
  const { form, flat, validity, dictValidity, codes, layout } = col;
  if (form === 1) {
    const isNull = validity !== null && !isValidBit(validity, 0);
    if (isNull) return { varlenBytes: 0, hasNulls: true, nullsEmpty: true };
    if (layout !== "varlen") return { varlenBytes: 0, hasNulls: false, nullsEmpty: true };
    const offsets = (flat.data as Varlen).offsets;
    return {
      varlenBytes: n * ((offsets[1] ?? 0) - (offsets[0] ?? 0)),
      hasNulls: false,
      nullsEmpty: true,
    };
  }
  if (form === 0) {
    let hasNulls = false;
    if (validity !== null) {
      if (selection === null) {
        hasNulls = rangeHasNulls(validity, at, n);
      } else {
        for (let i = 0; i < n; i++) {
          if (!isValidBit(validity, selection[at + i] ?? 0)) {
            hasNulls = true;
            break;
          }
        }
      }
    }
    if (layout !== "varlen") return { varlenBytes: 0, hasNulls, nullsEmpty: true };
    const offsets = (flat.data as Varlen).offsets;
    if (!hasNulls || validity === null) {
      if (selection === null) {
        return {
          varlenBytes: (offsets[at + n] ?? 0) - (offsets[at] ?? 0),
          hasNulls: false,
          nullsEmpty: true,
        };
      }
      let bytes = 0;
      for (let i = 0; i < n; i++) {
        const row = selection[at + i] ?? 0;
        bytes += (offsets[row + 1] ?? 0) - (offsets[row] ?? 0);
      }
      return { varlenBytes: bytes, hasNulls: false, nullsEmpty: true };
    }
    let bytes = 0;
    let nullsEmpty = true;
    if (selection === null) {
      const span = (offsets[at + n] ?? 0) - (offsets[at] ?? 0);
      for (let i = 0; i < n; i++) {
        const row = at + i;
        if (isValidBit(validity, row)) {
          bytes += (offsets[row + 1] ?? 0) - (offsets[row] ?? 0);
        }
      }
      nullsEmpty = bytes === span;
    } else {
      for (let i = 0; i < n; i++) {
        const row = selection[at + i] ?? 0;
        if (isValidBit(validity, row)) {
          bytes += (offsets[row + 1] ?? 0) - (offsets[row] ?? 0);
        }
      }
    }
    return { varlenBytes: bytes, hasNulls: true, nullsEmpty };
  }
  // Dictionary source
  const offsets = layout === "varlen" ? (flat.data as Varlen).offsets : null;
  let hasNulls = false;
  let bytes = 0;
  for (let i = 0; i < n; i++) {
    const row = selection === null ? at + i : (selection[at + i] ?? 0);
    if (validity !== null && !isValidBit(validity, row)) {
      hasNulls = true;
      continue;
    }
    const code = codes?.[row] ?? 0;
    if (dictValidity !== null && !isValidBit(dictValidity, code)) {
      hasNulls = true;
      continue;
    }
    if (offsets !== null) bytes += (offsets[code + 1] ?? 0) - (offsets[code] ?? 0);
  }
  return { varlenBytes: bytes, hasNulls, nullsEmpty: false };
}

/**
 * Picks the largest row count `n` in `[1 .. maxRows]` whose packed payload fits `budgetBytes`
 * (always returning at least `1` row even when that single row exceeds `budgetBytes`), together
 * with exact per-column varlen sizes and null flags.
 */
export function planPackedFrame(
  columns: readonly ResolvedColumn[],
  selection: Uint16Array | null,
  at: number,
  maxRows: number,
  budgetBytes: number,
): PackedFramePlan {
  const width = columns.length;
  let fixedPerRow = 0;
  let fixedBase = 0;
  let nullableCount = 0;
  const varlenCols: number[] = [];
  let allFlatDenseVarlen = selection === null;

  for (let c = 0; c < width; c++) {
    const col = columns[c];
    if (col === undefined) continue;
    fixedPerRow += col.fixedPerRow;
    if (col.nullable) nullableCount++;
    if (col.layout === "varlen") {
      fixedBase += 4;
      varlenCols.push(c);
      if (col.form !== 0) allFlatDenseVarlen = false;
    }
  }

  const fixedUpper = (rows: number): number =>
    fixedBase + rows * fixedPerRow + nullableCount * 4 * ((rows + 31) >>> 5);

  let n = maxRows;
  if (budgetBytes <= 0) {
    n = 1;
  } else if (varlenCols.length === 0) {
    if (fixedUpper(n) > budgetBytes) {
      let lo = 1;
      let hi = n;
      while (lo < hi) {
        const mid = (lo + hi + 1) >>> 1;
        if (fixedUpper(mid) <= budgetBytes) lo = mid;
        else hi = mid - 1;
      }
      n = lo;
    }
  } else if (allFlatDenseVarlen) {
    const spanBytes = (rows: number): number => {
      let sum = 0;
      for (const c of varlenCols) {
        const col = columns[c];
        if (col === undefined) continue;
        const offsets = (col.flat.data as Varlen).offsets;
        sum += (offsets[at + rows] ?? 0) - (offsets[at] ?? 0);
      }
      return sum;
    };
    if (fixedUpper(n) + spanBytes(n) > budgetBytes) {
      let lo = 1;
      let hi = n;
      while (lo < hi) {
        const mid = (lo + hi + 1) >>> 1;
        if (fixedUpper(mid) + spanBytes(mid) <= budgetBytes) lo = mid;
        else hi = mid - 1;
      }
      n = lo;
    }
  } else {
    let totalVarlen = 0;
    let fit = 0;
    for (let i = 0; i < maxRows; i++) {
      const row = selection === null ? at + i : (selection[at + i] ?? 0);
      let rowVarlen = 0;
      for (const c of varlenCols) {
        const col = columns[c];
        if (col === undefined) continue;
        const offsets = (col.flat.data as Varlen).offsets;
        if (col.form === 0) {
          if (col.validity === null || isValidBit(col.validity, row)) {
            rowVarlen += (offsets[row + 1] ?? 0) - (offsets[row] ?? 0);
          }
        } else if (col.form === 1) {
          if (col.validity === null || isValidBit(col.validity, 0)) {
            rowVarlen += (offsets[1] ?? 0) - (offsets[0] ?? 0);
          }
        } else if (col.validity === null || isValidBit(col.validity, row)) {
          const code = col.codes?.[row] ?? 0;
          if (col.dictValidity === null || isValidBit(col.dictValidity, code)) {
            rowVarlen += (offsets[code + 1] ?? 0) - (offsets[code] ?? 0);
          }
        }
      }
      if (fit > 0 && fixedUpper(fit + 1) + totalVarlen + rowVarlen > budgetBytes) break;
      totalVarlen += rowVarlen;
      fit++;
      if (fit === 1 && fixedUpper(1) + totalVarlen > budgetBytes) break;
    }
    n = Math.max(1, fit);
  }

  const varlenBytes = new Int32Array(width);
  const hasNulls = new Uint8Array(width);
  const nullsEmpty = new Uint8Array(width);
  const validWordBytes = 4 * ((n + 31) >>> 5);
  let payloadBytes = 0;
  for (let c = 0; c < width; c++) {
    const col = columns[c];
    if (col === undefined) continue;
    const m = measureColumn(col, selection, at, n);
    varlenBytes[c] = m.varlenBytes;
    hasNulls[c] = m.hasNulls ? 1 : 0;
    nullsEmpty[c] = m.nullsEmpty ? 1 : 0;
    payloadBytes +=
      n * col.fixedPerRow +
      (col.layout === "varlen" ? 4 + m.varlenBytes : 0) +
      (m.hasNulls ? validWordBytes : 0);
  }
  return { rows: n, payloadBytes, columns, varlenBytes, hasNulls, nullsEmpty };
}

function packValidity(
  col: ResolvedColumn,
  selection: Uint16Array | null,
  at: number,
  n: number,
  hasNulls: boolean,
): Uint32Array | null {
  if (!hasNulls) return null;
  const words = (n + 31) >>> 5;
  const dst = new Uint32Array(words);
  if (col.form === 1) {
    // Only reached when constant is NULL -> all bits 0.
    return dst;
  }
  if (col.form === 0 && col.validity !== null) {
    if (selection === null) {
      copyValidityRange(col.validity, at, n, dst);
      return dst;
    }
    dst.fill(0xffff_ffff);
    const src = col.validity;
    for (let i = 0; i < n; i++) {
      if (!isValidBit(src, selection[at + i] ?? 0)) {
        dst[i >>> 5] = (dst[i >>> 5] ?? 0) & ~(1 << (i & 31));
      }
    }
    return dst;
  }
  // Dictionary
  dst.fill(0xffff_ffff);
  const { validity, dictValidity, codes } = col;
  for (let i = 0; i < n; i++) {
    const row = selection === null ? at + i : (selection[at + i] ?? 0);
    if (
      (validity !== null && !isValidBit(validity, row)) ||
      (dictValidity !== null && !isValidBit(dictValidity, codes?.[row] ?? 0))
    ) {
      dst[i >>> 5] = (dst[i >>> 5] ?? 0) & ~(1 << (i & 31));
    }
  }
  return dst;
}

function packSlot(
  col: ResolvedColumn,
  selection: Uint16Array | null,
  at: number,
  i: number,
): number {
  if (col.form === 1) return 0;
  const row = selection === null ? at + i : (selection[at + i] ?? 0);
  return col.form === 0 ? row : (col.codes?.[row] ?? 0);
}

/** Allocates exact-sized buffers and copies `plan.rows` rows into wire-ready `WireFlat` columns. */
export function materializePackedFrame(
  plan: PackedFramePlan,
  _types: readonly PhysicalType[],
  selection: Uint16Array | null,
  at: number,
): WireFlat[] {
  const n = plan.rows;
  const width = plan.columns.length;
  const out = new Array<WireFlat>(width);

  for (let c = 0; c < width; c++) {
    const col = plan.columns[c];
    if (col === undefined) continue;
    const hasNulls = (plan.hasNulls[c] ?? 0) !== 0;
    const validity = packValidity(col, selection, at, n, hasNulls);
    const srcData = col.flat.data;
    const flatDense = col.form === 0 && selection === null;
    let data: VectorData;

    switch (srcData.layout) {
      case "bool": {
        const dst = new Uint8Array(n);
        const src = srcData.values;
        if (col.form === 1) {
          if (!hasNulls) dst.fill(src[0] ?? 0);
        } else if (flatDense) {
          if (n <= SMALL_COPY) for (let i = 0; i < n; i++) dst[i] = src[at + i] ?? 0;
          else dst.set(src.subarray(at, at + n), 0);
        } else {
          for (let i = 0; i < n; i++) dst[i] = src[packSlot(col, selection, at, i)] ?? 0;
        }
        data = { layout: "bool", values: dst };
        break;
      }
      case "i32": {
        const dst = new Int32Array(n);
        const src = srcData.values;
        if (col.form === 1) {
          if (!hasNulls) dst.fill(src[0] ?? 0);
        } else if (flatDense) {
          if (n <= SMALL_COPY) for (let i = 0; i < n; i++) dst[i] = src[at + i] ?? 0;
          else dst.set(src.subarray(at, at + n), 0);
        } else {
          for (let i = 0; i < n; i++) dst[i] = src[packSlot(col, selection, at, i)] ?? 0;
        }
        data = { layout: "i32", values: dst };
        break;
      }
      case "f32": {
        const dst = new Float32Array(n);
        const src = srcData.values;
        if (col.form === 1) {
          if (!hasNulls) dst.fill(src[0] ?? 0);
        } else if (flatDense) {
          if (n <= SMALL_COPY) for (let i = 0; i < n; i++) dst[i] = src[at + i] ?? 0;
          else dst.set(src.subarray(at, at + n), 0);
        } else {
          for (let i = 0; i < n; i++) dst[i] = src[packSlot(col, selection, at, i)] ?? 0;
        }
        data = { layout: "f32", values: dst };
        break;
      }
      case "f64": {
        const dst = new Float64Array(n);
        const src = srcData.values;
        if (col.form === 1) {
          if (!hasNulls) dst.fill(src[0] ?? 0);
        } else if (flatDense) {
          if (n <= SMALL_COPY) for (let i = 0; i < n; i++) dst[i] = src[at + i] ?? 0;
          else dst.set(src.subarray(at, at + n), 0);
        } else {
          for (let i = 0; i < n; i++) dst[i] = src[packSlot(col, selection, at, i)] ?? 0;
        }
        data = { layout: "f64", values: dst };
        break;
      }
      case "int64": {
        if (srcData.values.repr === "safe") {
          const dst = new Float64Array(n);
          const src = srcData.values.values;
          if (col.form === 1) {
            if (!hasNulls) dst.fill(src[0] ?? 0);
          } else if (flatDense) {
            if (n <= SMALL_COPY) for (let i = 0; i < n; i++) dst[i] = src[at + i] ?? 0;
            else dst.set(src.subarray(at, at + n), 0);
          } else {
            for (let i = 0; i < n; i++) dst[i] = src[packSlot(col, selection, at, i)] ?? 0;
          }
          data = { layout: "int64", values: { repr: "safe", values: dst } };
        } else {
          const dst = new BigInt64Array(n);
          const src = srcData.values.values;
          if (col.form === 1) {
            if (!hasNulls) dst.fill(src[0] ?? 0n);
          } else if (flatDense) {
            dst.set(src.subarray(at, at + n), 0);
          } else {
            for (let i = 0; i < n; i++) dst[i] = src[packSlot(col, selection, at, i)] ?? 0n;
          }
          data = { layout: "int64", values: { repr: "int64", values: dst } };
        }
        break;
      }
      case "fixed16": {
        const dst = new Uint8Array(n * 16);
        const src = srcData.bytes;
        if (col.form === 1) {
          if (!hasNulls) {
            const one = src.subarray(0, 16);
            for (let i = 0; i < n; i++) dst.set(one, i * 16);
          }
        } else if (flatDense) {
          dst.set(src.subarray(at * 16, (at + n) * 16), 0);
        } else {
          for (let i = 0; i < n; i++) {
            const s = packSlot(col, selection, at, i) * 16;
            const d = i * 16;
            for (let b = 0; b < 16; b++) dst[d + b] = src[s + b] ?? 0;
          }
        }
        data = { layout: "fixed16", bytes: dst };
        break;
      }
      case "interval": {
        const months = new Int32Array(n);
        const days = new Int32Array(n);
        if (srcData.micros.repr === "safe") {
          const micros = new Float64Array(n);
          if (col.form === 1) {
            if (!hasNulls) {
              months.fill(srcData.months[0] ?? 0);
              days.fill(srcData.days[0] ?? 0);
              micros.fill(srcData.micros.values[0] ?? 0);
            }
          } else if (flatDense) {
            months.set(srcData.months.subarray(at, at + n), 0);
            days.set(srcData.days.subarray(at, at + n), 0);
            micros.set(srcData.micros.values.subarray(at, at + n), 0);
          } else {
            for (let i = 0; i < n; i++) {
              const s = packSlot(col, selection, at, i);
              months[i] = srcData.months[s] ?? 0;
              days[i] = srcData.days[s] ?? 0;
              micros[i] = srcData.micros.values[s] ?? 0;
            }
          }
          data = { layout: "interval", months, days, micros: { repr: "safe", values: micros } };
        } else {
          const micros = new BigInt64Array(n);
          if (col.form === 1) {
            if (!hasNulls) {
              months.fill(srcData.months[0] ?? 0);
              days.fill(srcData.days[0] ?? 0);
              micros.fill(srcData.micros.values[0] ?? 0n);
            }
          } else if (flatDense) {
            months.set(srcData.months.subarray(at, at + n), 0);
            days.set(srcData.days.subarray(at, at + n), 0);
            micros.set(srcData.micros.values.subarray(at, at + n), 0);
          } else {
            for (let i = 0; i < n; i++) {
              const s = packSlot(col, selection, at, i);
              months[i] = srcData.months[s] ?? 0;
              days[i] = srcData.days[s] ?? 0;
              micros[i] = srcData.micros.values[s] ?? 0n;
            }
          }
          data = { layout: "interval", months, days, micros: { repr: "int64", values: micros } };
        }
        break;
      }
      case "decimal": {
        const srcDec = srcData;
        const scales = srcDec.scales !== null ? new Uint16Array(n) : null;
        const specials = srcDec.specials !== null ? new Uint8Array(n) : null;
        if (scales !== null && srcDec.scales !== null) {
          if (col.form === 1) {
            if (!hasNulls) scales.fill(srcDec.scales[0] ?? 0);
          } else if (flatDense) scales.set(srcDec.scales.subarray(at, at + n), 0);
          else
            for (let i = 0; i < n; i++)
              scales[i] = srcDec.scales[packSlot(col, selection, at, i)] ?? 0;
        }
        if (specials !== null && srcDec.specials !== null) {
          if (col.form === 1) {
            if (!hasNulls) specials.fill(srcDec.specials[0] ?? 0);
          } else if (flatDense) specials.set(srcDec.specials.subarray(at, at + n), 0);
          else
            for (let i = 0; i < n; i++)
              specials[i] = srcDec.specials[packSlot(col, selection, at, i)] ?? 0;
        }
        const srcC = srcDec.coefficients;
        if (srcC.repr === "safe") {
          const dst = new Float64Array(n);
          const src = srcC.values;
          if (col.form === 1) {
            if (!hasNulls) dst.fill(src[0] ?? 0);
          } else if (flatDense) {
            if (n <= SMALL_COPY) for (let i = 0; i < n; i++) dst[i] = src[at + i] ?? 0;
            else dst.set(src.subarray(at, at + n), 0);
          } else {
            for (let i = 0; i < n; i++) dst[i] = src[packSlot(col, selection, at, i)] ?? 0;
          }
          data = {
            layout: "decimal",
            scale: srcDec.scale,
            scales,
            coefficients: { repr: "safe", values: dst },
            specials,
          };
        } else if (srcC.repr === "int64") {
          const dst = new BigInt64Array(n);
          const src = srcC.values;
          if (col.form === 1) {
            if (!hasNulls) dst.fill(src[0] ?? 0n);
          } else if (flatDense) dst.set(src.subarray(at, at + n), 0);
          else for (let i = 0; i < n; i++) dst[i] = src[packSlot(col, selection, at, i)] ?? 0n;
          data = {
            layout: "decimal",
            scale: srcDec.scale,
            scales,
            coefficients: { repr: "int64", values: dst },
            specials,
          };
        } else if (srcC.repr === "int128") {
          const dst = new Uint32Array(n * 4);
          const src = srcC.limbs;
          if (col.form === 1) {
            if (!hasNulls) {
              const l0 = src[0] ?? 0,
                l1 = src[1] ?? 0,
                l2 = src[2] ?? 0,
                l3 = src[3] ?? 0;
              for (let i = 0; i < n; i++) {
                const d = i * 4;
                dst[d] = l0;
                dst[d + 1] = l1;
                dst[d + 2] = l2;
                dst[d + 3] = l3;
              }
            }
          } else if (flatDense) {
            dst.set(src.subarray(at * 4, (at + n) * 4), 0);
          } else {
            for (let i = 0; i < n; i++) {
              const s = packSlot(col, selection, at, i) * 4;
              const d = i * 4;
              dst[d] = src[s] ?? 0;
              dst[d + 1] = src[s + 1] ?? 0;
              dst[d + 2] = src[s + 2] ?? 0;
              dst[d + 3] = src[s + 3] ?? 0;
            }
          }
          data = {
            layout: "decimal",
            scale: srcDec.scale,
            scales,
            coefficients: { repr: "int128", limbs: dst },
            specials,
          };
        } else {
          throw new TypeError("Wide decimal must use ColumnStore path");
        }
        break;
      }
      case "varlen": {
        const totalBytes = plan.varlenBytes[c] ?? 0;
        const outBytes = new Uint8Array(totalBytes);
        const outOffsets = new Int32Array(n + 1);
        const srcBytes = srcData.bytes;
        const srcOffsets = srcData.offsets;
        if (col.form === 1) {
          if (!hasNulls) {
            const s = srcOffsets[0] ?? 0;
            const e = srcOffsets[1] ?? 0;
            const len = e - s;
            if (len > 0) {
              const slice = srcBytes.subarray(s, e);
              let pos = 0;
              for (let i = 0; i < n; i++) {
                outBytes.set(slice, pos);
                pos += len;
                outOffsets[i + 1] = pos;
              }
            }
          }
        } else if (flatDense && (!hasNulls || (plan.nullsEmpty[c] ?? 0) !== 0)) {
          // Single contiguous memcpy for both non-null and nullable dense varlen with empty NULL spans.
          const base = srcOffsets[at] ?? 0;
          const end = srcOffsets[at + n] ?? 0;
          if (end > base) outBytes.set(srcBytes.subarray(base, end), 0);
          for (let i = 1; i <= n; i++) outOffsets[i] = (srcOffsets[at + i] ?? 0) - base;
        } else {
          let used = 0;
          for (let i = 0; i < n; i++) {
            if (validity !== null && !isValidBit(validity, i)) {
              outOffsets[i + 1] = used;
              continue;
            }
            const slot = packSlot(col, selection, at, i);
            const start = srcOffsets[slot] ?? 0;
            const len = (srcOffsets[slot + 1] ?? 0) - start;
            if (len <= LOOP_COPY_BYTES) {
              for (let b = 0; b < len; b++) outBytes[used + b] = srcBytes[start + b] ?? 0;
            } else {
              outBytes.set(srcBytes.subarray(start, start + len), used);
            }
            used += len;
            outOffsets[i + 1] = used;
          }
        }
        data = { layout: "varlen", bytes: outBytes, offsets: outOffsets };
        break;
      }
    }
    out[c] = { form: "flat", length: n, validity, data };
  }
  return out;
}
