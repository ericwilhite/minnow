/**
 * Packs multi-row pure-literal `VALUES` matrices into columnar `FlatVector` chunks (`ValuesChunk`).
 *
 * Collapses `R × C` single-row `ScalarExpr` literal nodes (~5 objects per cell) into `C` flat
 * vectors per chunk (`<= BATCH_ROWS` rows and `<= VALUES_CHUNK_VARLEN_BYTES` varlen bytes),
 * avoiding per-cell cloning (`copyPlan`), sizing (`retainedBytes`), expression compilation, and
 * 1-row-per-batch pipeline dispatch while preserving exact lowering coercions and errors.
 */
import type { OutputColumn, ScalarExpr, ValuesChunk } from "../ir/ir.js";
import { layoutOf } from "../types.js";
import { int128At, setInt128 } from "../vector/int128.js";
import {
  BATCH_ROWS,
  type FlatVector,
  type Int64Values,
  type VectorData,
} from "../vector/vector.js";

/** Max varlen bytes per packed chunk (always allows at least one row per chunk for wide literals). */
const VALUES_CHUNK_VARLEN_BYTES = 256 * 1024;

function isValid0(v: FlatVector): boolean {
  return v.validity === null || ((v.validity[0] ?? 0) & 1) !== 0;
}

function int64At0(values: Int64Values): bigint {
  return values.repr === "int64" ? (values.values[0] ?? 0n) : BigInt(values.values[0] ?? 0);
}

function packColumn(
  rows: ReadonlyArray<readonly FlatVector[]>,
  start: number,
  length: number,
  colIdx: number,
  output: OutputColumn,
): FlatVector | null {
  const type = output.type;
  const layout = layoutOf(type);
  let hasNull = false;
  for (let i = 0; i < length; i++) {
    const cell = rows[start + i]?.[colIdx];
    if (cell === undefined) return null;
    if (!isValid0(cell)) {
      hasNull = true;
      break;
    }
  }
  let validity: Uint32Array | null = null;
  if (hasNull) {
    validity = new Uint32Array(Math.ceil(length / 32));
    for (let i = 0; i < length; i++) {
      const cell = rows[start + i]?.[colIdx];
      if (cell !== undefined && isValid0(cell)) {
        validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
      }
    }
  }

  let data: VectorData;
  switch (layout) {
    case "bool": {
      const values = new Uint8Array(length);
      for (let i = 0; i < length; i++) {
        const d = rows[start + i]?.[colIdx]?.data;
        if (d?.layout !== "bool") return null;
        values[i] = d.values[0] ?? 0;
      }
      data = { layout: "bool", values };
      break;
    }
    case "i32": {
      const values = new Int32Array(length);
      for (let i = 0; i < length; i++) {
        const d = rows[start + i]?.[colIdx]?.data;
        if (d?.layout !== "i32") return null;
        values[i] = d.values[0] ?? 0;
      }
      data = { layout: "i32", values };
      break;
    }
    case "f32": {
      const values = new Float32Array(length);
      for (let i = 0; i < length; i++) {
        const d = rows[start + i]?.[colIdx]?.data;
        if (d?.layout !== "f32") return null;
        values[i] = d.values[0] ?? 0;
      }
      data = { layout: "f32", values };
      break;
    }
    case "f64": {
      const values = new Float64Array(length);
      for (let i = 0; i < length; i++) {
        const d = rows[start + i]?.[colIdx]?.data;
        if (d?.layout !== "f64") return null;
        values[i] = d.values[0] ?? 0;
      }
      data = { layout: "f64", values };
      break;
    }
    case "int64": {
      let needBig = false;
      for (let i = 0; i < length; i++) {
        const d = rows[start + i]?.[colIdx]?.data;
        if (d?.layout !== "int64") return null;
        if (d.values.repr === "int64") {
          needBig = true;
          break;
        }
      }
      if (needBig) {
        const values = new BigInt64Array(length);
        for (let i = 0; i < length; i++) {
          const cell = rows[start + i]?.[colIdx];
          if (cell?.data.layout !== "int64") return null;
          values[i] = isValid0(cell) ? int64At0(cell.data.values) : 0n;
        }
        data = { layout: "int64", values: { repr: "int64", values } };
      } else {
        const values = new Float64Array(length);
        for (let i = 0; i < length; i++) {
          const d = rows[start + i]?.[colIdx]?.data;
          if (d?.layout !== "int64" || d.values.repr !== "safe") return null;
          values[i] = d.values.values[0] ?? 0;
        }
        data = { layout: "int64", values: { repr: "safe", values } };
      }
      break;
    }
    case "varlen": {
      let totalBytes = 0;
      for (let i = 0; i < length; i++) {
        const cell = rows[start + i]?.[colIdx];
        if (cell?.data.layout !== "varlen") return null;
        if (isValid0(cell)) {
          totalBytes += (cell.data.offsets[1] ?? 0) - (cell.data.offsets[0] ?? 0);
        }
      }
      const offsets = new Int32Array(length + 1);
      const bytes = new Uint8Array(totalBytes);
      let pos = 0;
      offsets[0] = 0;
      for (let i = 0; i < length; i++) {
        const cell = rows[start + i]?.[colIdx];
        if (cell?.data.layout !== "varlen") return null;
        if (isValid0(cell)) {
          const s0 = cell.data.offsets[0] ?? 0;
          const s1 = cell.data.offsets[1] ?? 0;
          const len = s1 - s0;
          if (len > 0) {
            bytes.set(cell.data.bytes.subarray(s0, s1), pos);
            pos += len;
          }
        }
        offsets[i + 1] = pos;
      }
      data = { layout: "varlen", offsets, bytes };
      break;
    }
    case "fixed16": {
      const bytes = new Uint8Array(length * 16);
      for (let i = 0; i < length; i++) {
        const cell = rows[start + i]?.[colIdx];
        if (cell?.data.layout !== "fixed16") return null;
        if (isValid0(cell)) bytes.set(cell.data.bytes.subarray(0, 16), i * 16);
      }
      data = { layout: "fixed16", bytes };
      break;
    }
    case "interval": {
      let needBig = false;
      for (let i = 0; i < length; i++) {
        const d = rows[start + i]?.[colIdx]?.data;
        if (d?.layout !== "interval") return null;
        if (d.micros.repr === "int64") {
          needBig = true;
          break;
        }
      }
      const months = new Int32Array(length);
      const days = new Int32Array(length);
      if (needBig) {
        const micros = new BigInt64Array(length);
        for (let i = 0; i < length; i++) {
          const cell = rows[start + i]?.[colIdx];
          if (cell?.data.layout !== "interval") return null;
          months[i] = cell.data.months[0] ?? 0;
          days[i] = cell.data.days[0] ?? 0;
          micros[i] = isValid0(cell) ? int64At0(cell.data.micros) : 0n;
        }
        data = { layout: "interval", months, days, micros: { repr: "int64", values: micros } };
      } else {
        const micros = new Float64Array(length);
        for (let i = 0; i < length; i++) {
          const cell = rows[start + i]?.[colIdx];
          if (cell?.data.layout !== "interval") return null;
          if (cell.data.micros.repr !== "safe") return null;
          months[i] = cell.data.months[0] ?? 0;
          days[i] = cell.data.days[0] ?? 0;
          micros[i] = cell.data.micros.values[0] ?? 0;
        }
        data = { layout: "interval", months, days, micros: { repr: "safe", values: micros } };
      }
      break;
    }
    case "decimal": {
      let commonScale: number | null = null;
      let mixedScale = false;
      let hasSpecials = false;
      let tier: 0 | 1 | 2 | 3 = 0; // 0: safe, 1: int64, 2: int128, 3: wide
      for (let i = 0; i < length; i++) {
        const cell = rows[start + i]?.[colIdx];
        if (cell?.data.layout !== "decimal") return null;
        if (!isValid0(cell)) continue;
        const d = cell.data;
        const sc = d.scale ?? d.scales?.[0] ?? 0;
        if (commonScale === null) commonScale = sc;
        else if (commonScale !== sc) mixedScale = true;
        if ((d.specials?.[0] ?? 0) !== 0) hasSpecials = true;
        const r = d.coefficients.repr;
        const t = r === "wide" ? 3 : r === "int128" ? 2 : r === "int64" ? 1 : 0;
        if (t > tier) tier = t;
      }
      const scale = mixedScale ? null : (commonScale ?? 0);
      const scales = mixedScale ? new Uint16Array(length) : null;
      const specials = hasSpecials ? new Uint8Array(length) : null;
      const coeffAt0 = (d: Extract<VectorData, { layout: "decimal" }>): bigint => {
        const c = d.coefficients;
        if (c.repr === "wide") return c.values[0] ?? 0n;
        if (c.repr === "int128") return int128At(c.limbs, 0);
        if (c.repr === "int64") return c.values[0] ?? 0n;
        return BigInt(c.values[0] ?? 0);
      };
      if (tier === 0) {
        const values = new Float64Array(length);
        for (let i = 0; i < length; i++) {
          const cell = rows[start + i]?.[colIdx];
          if (cell?.data.layout !== "decimal") return null;
          if (!isValid0(cell)) continue;
          const d = cell.data;
          if (scales !== null) scales[i] = d.scale ?? d.scales?.[0] ?? 0;
          if (specials !== null) specials[i] = d.specials?.[0] ?? 0;
          if (d.coefficients.repr !== "safe") return null;
          values[i] = d.coefficients.values[0] ?? 0;
        }
        data = {
          layout: "decimal",
          scale,
          scales,
          coefficients: { repr: "safe", values },
          specials,
        };
      } else if (tier === 1) {
        const values = new BigInt64Array(length);
        for (let i = 0; i < length; i++) {
          const cell = rows[start + i]?.[colIdx];
          if (cell?.data.layout !== "decimal") return null;
          if (!isValid0(cell)) continue;
          const d = cell.data;
          if (scales !== null) scales[i] = d.scale ?? d.scales?.[0] ?? 0;
          if (specials !== null) specials[i] = d.specials?.[0] ?? 0;
          values[i] = coeffAt0(d);
        }
        data = {
          layout: "decimal",
          scale,
          scales,
          coefficients: { repr: "int64", values },
          specials,
        };
      } else if (tier === 2) {
        const limbs = new Uint32Array(length * 4);
        for (let i = 0; i < length; i++) {
          const cell = rows[start + i]?.[colIdx];
          if (cell?.data.layout !== "decimal") return null;
          if (!isValid0(cell)) continue;
          const d = cell.data;
          if (scales !== null) scales[i] = d.scale ?? d.scales?.[0] ?? 0;
          if (specials !== null) specials[i] = d.specials?.[0] ?? 0;
          setInt128(limbs, i, coeffAt0(d));
        }
        data = {
          layout: "decimal",
          scale,
          scales,
          coefficients: { repr: "int128", limbs },
          specials,
        };
      } else {
        const values = new Array<bigint>(length).fill(0n);
        for (let i = 0; i < length; i++) {
          const cell = rows[start + i]?.[colIdx];
          if (cell?.data.layout !== "decimal") return null;
          if (!isValid0(cell)) continue;
          const d = cell.data;
          if (scales !== null) scales[i] = d.scale ?? d.scales?.[0] ?? 0;
          if (specials !== null) specials[i] = d.specials?.[0] ?? 0;
          values[i] = coeffAt0(d);
        }
        data = {
          layout: "decimal",
          scale,
          scales,
          coefficients: { repr: "wide", values },
          specials,
        };
      }
      break;
    }
  }

  return { form: "flat", type, length, validity, data };
}

/**
 * Packs a multi-row pure-literal `ScalarExpr[][]` matrix into columnar `ValuesChunk`s.
 * Returns `null` if there are fewer than 2 rows, zero columns, or any cell is not a single-row
 * literal matching its output column layout.
 */
export function packLiteralValues(
  rows: ReadonlyArray<readonly ScalarExpr[]>,
  output: readonly OutputColumn[],
): ValuesChunk[] | null {
  const rowCount = rows.length;
  const colCount = output.length;
  if (rowCount < 2 || colCount === 0) return null;

  const layouts = output.map((c) => layoutOf(c.type));
  const literals = new Array<readonly FlatVector[]>(rowCount);
  const rowVarlenBytes = new Int32Array(rowCount);

  for (let r = 0; r < rowCount; r++) {
    const row = rows[r];
    if (row?.length !== colCount) return null;
    const flatRow = new Array<FlatVector>(colCount);
    let bytes = 0;
    for (let c = 0; c < colCount; c++) {
      const expr = row[c];
      if (expr?.op !== "literal" || expr.value.length !== 1) return null;
      const v = expr.value;
      if (v.data.layout !== layouts[c]) return null;
      flatRow[c] = v;
      if (v.data.layout === "varlen" && isValid0(v)) {
        bytes += (v.data.offsets[1] ?? 0) - (v.data.offsets[0] ?? 0);
      }
    }
    literals[r] = flatRow;
    rowVarlenBytes[r] = bytes;
  }

  const chunks: ValuesChunk[] = [];
  let start = 0;
  while (start < rowCount) {
    let len = 1;
    let varlen = rowVarlenBytes[start] ?? 0;
    while (
      start + len < rowCount &&
      len < BATCH_ROWS &&
      varlen + (rowVarlenBytes[start + len] ?? 0) <= VALUES_CHUNK_VARLEN_BYTES
    ) {
      varlen += rowVarlenBytes[start + len] ?? 0;
      len++;
    }
    const columns = new Array<FlatVector>(colCount);
    for (let c = 0; c < colCount; c++) {
      const outCol = output[c];
      if (outCol === undefined) return null;
      const packed = packColumn(literals, start, len, c, outCol);
      if (packed === null) return null;
      columns[c] = packed;
    }
    chunks.push({ length: len, columns });
    start += len;
  }
  return chunks;
}
