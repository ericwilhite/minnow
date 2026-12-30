/** Native column views, with one lazy materialization for constants/dictionaries/concatenation. */
import { layoutOf, type PhysicalType } from "../types.js";
import { allocateData, type VectorData } from "../vector/vector.js";
import type { ColumnView } from "./api.js";
import type { WireFlat } from "./frame.js";
import { bigAt, coefficientAt, required } from "./result-values.js";
export interface Slot {
  readonly flat: WireFlat;
  readonly row: number;
}
export const valid = (flat: WireFlat, row: number): boolean =>
  flat.validity === null || ((required(flat.validity[row >>> 5]) >>> (row & 31)) & 1) !== 0;
export function columnView(type: PhysicalType, flat: WireFlat): ColumnView {
  const validity =
    flat.validity === null
      ? null
      : new Uint8Array(flat.validity.buffer, flat.validity.byteOffset, flat.validity.byteLength);
  const data = flat.data;
  switch (data.layout) {
    case "bool":
      return { kind: "bool", values: data.values, validity };
    case "i32":
      return type.kind === "date"
        ? { kind: "date", unit: "days", epoch: "2000-01-01", values: data.values, validity }
        : {
            kind: "int32",
            bits: type.kind === "int32" ? type.bits : 32,
            values: data.values,
            validity,
          };
    case "f64":
      return { kind: "float64", values: data.values, validity };
    case "f32":
      return { kind: "float32", values: data.values, validity };
    case "int64":
      if (type.kind === "timestamp")
        return {
          kind: "timestamp",
          zoned: type.zoned,
          unit: "microseconds",
          epoch: "2000-01-01T00:00:00Z",
          ...data.values,
          validity,
        };
      if (type.kind === "time")
        return { kind: "time", unit: "microseconds", ...data.values, validity };
      return { kind: "int64", ...data.values, validity };
    case "decimal":
      return {
        kind: "decimal",
        scale: data.scale,
        scales: data.scales,
        coefficients: data.coefficients,
        specials: data.specials,
        validity,
      };
    case "varlen":
      return {
        kind:
          type.kind === "bytes" ||
          type.kind === "array" ||
          type.kind === "json" ||
          type.kind === "enum"
            ? type.kind
            : "text",
        encoding: "plain",
        bytes: data.bytes,
        offsets: data.offsets,
        validity,
      };
    case "fixed16":
      return { kind: "uuid", bytes: data.bytes, validity };
    case "interval":
      return {
        kind: "interval",
        months: data.months,
        days: data.days,
        micros: data.micros,
        validity,
      };
  }
}
type Int64Values = Extract<VectorData, { layout: "int64" }>["values"];
type ValueArray = Uint8Array | Int32Array | Float32Array | Float64Array | BigInt64Array;
/** The one array of a fixed-width column that parts of it can be copied into whole, and its
 * entries per row. Null for a column of several arrays. */
function fixedWidth(data: VectorData): { values: ValueArray; perRow: number } | null {
  switch (data.layout) {
    case "bool":
    case "i32":
    case "f32":
    case "f64":
      return { values: data.values, perRow: 1 };
    case "int64":
      return { values: data.values.values, perRow: 1 };
    case "fixed16":
      return { values: data.bytes, perRow: 16 };
    default:
      return null;
  }
}
const setValid = (validity: Uint32Array, row: number): void => {
  validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
};
/** The parts' first `rows` rows as one column, copied whole. Null when `materialize` must build it
 * row by row, which also reports a malformed part. */
export function concatFlatColumns(
  type: PhysicalType,
  totalLength: number,
  flats: ReadonlyArray<{ readonly flat: WireFlat; readonly rows: number }>,
): WireFlat | null {
  if (flats.length === 0) return null;
  const layout = layoutOf(type);
  let hasValidity = false;
  let totalVarlenBytes = 0;
  let totalRows = 0;
  const first = flats[0]?.flat.data;
  const repr = first?.layout === "int64" ? first.values.repr : "safe";
  for (const { flat, rows } of flats) {
    const src = flat.data;
    if (!Number.isInteger(rows) || rows < 0 || rows > flat.length || src.layout !== layout)
      return null;
    totalRows += rows;
    if (flat.validity !== null) {
      if (rows > flat.validity.length * 32) return null;
      hasValidity = true;
    }
    if (src.layout === "varlen") {
      const { offsets, bytes } = src;
      const base = offsets[0];
      const end = offsets[rows];
      if (base === undefined || end === undefined || base < 0 || end > bytes.length) return null;
      let prev = base;
      for (let i = 1; i <= rows; i++) {
        const cur = offsets[i];
        if (cur === undefined || cur < prev) return null;
        prev = cur;
      }
      totalVarlenBytes += end - base;
    } else {
      const from = fixedWidth(src);
      if (from === null || from.values.length < rows * from.perRow) return null;
      // Numbers beside bigints, or a part whose bigint may be in a row left out: `materialize`
      // finds out whether the column needs bigints.
      if (
        src.layout === "int64" &&
        (src.values.repr !== repr || (repr === "int64" && rows < flat.length))
      )
        return null;
    }
  }
  if (totalRows !== totalLength) return null;
  const data = allocateData(type, totalLength, totalVarlenBytes, repr);
  const to = fixedWidth(data);
  const validity = hasValidity ? new Uint32Array(Math.ceil(totalLength / 32)) : null;
  let allValid = true;
  let rowOffset = 0;
  let byteOffset = 0;
  for (const { flat, rows } of flats) {
    const src = flat.data;
    if (validity !== null)
      for (let i = 0; i < rows; i++)
        if (flat.validity === null || (((flat.validity[i >>> 5] ?? 0) >>> (i & 31)) & 1) !== 0)
          setValid(validity, rowOffset + i);
        else allValid = false;
    const from = fixedWidth(src);
    if (to !== null && from !== null)
      // The same layout, so the same kind of array on both sides.
      (to.values as Uint8Array).set(
        from.values.subarray(0, rows * from.perRow) as Uint8Array,
        rowOffset * from.perRow,
      );
    if (data.layout === "varlen" && src.layout === "varlen") {
      const base = src.offsets[0] ?? 0;
      const end = src.offsets[rows] ?? 0;
      data.bytes.set(src.bytes.subarray(base, end), byteOffset);
      const delta = byteOffset - base;
      for (let i = 0; i <= rows; i++) data.offsets[rowOffset + i] = (src.offsets[i] ?? 0) + delta;
      byteOffset += end - base;
    }
    rowOffset += rows;
  }
  return { form: "flat", length: totalLength, validity: allValid ? null : validity, data };
}

/** 64-bit values as numbers until one needs a bigint, and from then on all as bigints. */
class Int64Column {
  #numbers: Float64Array | null;
  #bigints: BigInt64Array | null = null;
  constructor(length: number) {
    this.#numbers = new Float64Array(length);
  }
  set(at: number, source: Int64Values, row: number): void {
    if (this.#numbers !== null) {
      const value = Number(required(source.values[row]));
      if (Number.isSafeInteger(value)) {
        this.#numbers[at] = value;
        return;
      }
      this.#bigints = BigInt64Array.from(this.#numbers, BigInt);
      this.#numbers = null;
    }
    if (this.#bigints !== null) this.#bigints[at] = bigAt(source, row);
  }
  get values(): Int64Values {
    if (this.#numbers !== null) return { repr: "safe", values: this.#numbers };
    return { repr: "int64", values: this.#bigints ?? new BigInt64Array(0) };
  }
}

/** Materialization belongs to the consuming client, outside the owner's execution grant.
 * NULL storage is uninterpreted, including unsafe int64/decimal garbage. */
export function materialize(
  type: PhysicalType,
  length: number,
  slot: (row: number) => Slot,
): WireFlat {
  const layout = layoutOf(type);
  let bytes = 0;
  if (layout === "varlen")
    for (let i = 0; i < length; i++) {
      const { flat, row } = slot(i);
      if (valid(flat, row) && flat.data.layout === "varlen")
        bytes += required(flat.data.offsets[row + 1]) - required(flat.data.offsets[row]);
    }
  // A decimal column of parts with different scales and coefficient sizes: the form that holds any.
  const scales = new Uint16Array(layout === "decimal" ? length : 0);
  const specials = new Uint8Array(scales.length);
  const wide = Array<bigint>(scales.length).fill(0n);
  const data: VectorData =
    layout === "decimal"
      ? { layout, scale: null, scales, coefficients: { repr: "wide", values: wide }, specials }
      : allocateData(type, layout === "int64" ? 0 : length, bytes, "safe");
  const int64 = new Int64Column(layout === "int64" || layout === "interval" ? length : 0);
  // One number or byte a row, whichever array holds them.
  const plain = "values" in data && data.layout !== "int64" ? (data.values as Float64Array) : null;
  const validity = new Uint32Array(Math.ceil(length / 32));
  let allValid = true,
    offset = 0;
  for (let i = 0; i < length; i++) {
    const { flat, row } = slot(i),
      source = flat.data;
    if (!valid(flat, row)) allValid = false;
    else {
      setValid(validity, i);
      if (plain !== null && source.layout === layout)
        plain[i] = required((source as unknown as { values: Float64Array }).values[row]);
      else if (source.layout === "decimal" && layout === "decimal") {
        specials[i] = source.specials?.[row] ?? 0;
        if (specials[i] === 0) wide[i] = coefficientAt(source, row);
        scales[i] = source.scale ?? required(required(source.scales)[row]);
      } else if (data.layout === "varlen" && source.layout === "varlen") {
        const value = source.bytes.subarray(
          required(source.offsets[row]),
          required(source.offsets[row + 1]),
        );
        data.bytes.set(value, offset);
        offset += value.length;
      } else if (data.layout === "int64" && source.layout === "int64")
        int64.set(i, source.values, row);
      else if (data.layout === "fixed16" && source.layout === "fixed16")
        data.bytes.set(source.bytes.subarray(row * 16, (row + 1) * 16), i * 16);
      else if (data.layout === "interval" && source.layout === "interval") {
        data.months[i] = required(source.months[row]);
        data.days[i] = required(source.days[row]);
        int64.set(i, source.micros, row);
      } else throw new TypeError("Result column layout changed between frames");
    }
    if (data.layout === "varlen") data.offsets[i + 1] = offset;
  }
  const filled: VectorData =
    data.layout === "int64"
      ? { layout: "int64", values: int64.values }
      : data.layout === "interval"
        ? { ...data, micros: int64.values }
        : data;
  return { form: "flat", length, data: filled, validity: allValid ? null : validity };
}
