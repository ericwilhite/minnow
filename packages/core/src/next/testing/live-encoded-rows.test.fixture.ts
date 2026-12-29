/** Result frames as an owner may send them, for rows of small numbers. */
import type { FramePayload, WireFlat, WireVector } from "../owner/frame.js";
import type { StatementSummary, WireColumnMeta } from "../owner/protocol.js";
import type { PhysicalType } from "../types.js";
import type { Int64Values, VectorData } from "../vector/vector.js";
import type { EncodedLiveResult } from "../live/equal.js";

export const SUMMARY: StatementSummary = {
  command: "SELECT",
  rowCount: 0,
  counts: null,
  lsn: 1,
  replayed: false,
  closedEarly: false,
  transaction: "idle",
  catalogVersion: 1,
};
export const TYPES: Readonly<Record<string, PhysicalType>> = {
  bool: { kind: "bool" },
  int32: { kind: "int32", bits: 32 },
  date: { kind: "date" },
  float64: { kind: "float64" },
  int64: { kind: "int64" },
  timestamp: { kind: "timestamp", zoned: true },
  decimal: { kind: "decimal", precision: null, scale: null },
  "wide decimal": { kind: "decimal", precision: 600, scale: null },
  interval: { kind: "interval" },
  uuid: { kind: "uuid" },
  text: { kind: "text" },
  bytes: { kind: "bytes" },
};
export const ENCODINGS = [
  "flat",
  "constant",
  "dictionary",
  "other frame borders",
  "NULL over other bytes",
] as const;
type EncodingState = (typeof ENCODINGS)[number];

/** Values are small numbers (null for NULL); the type gives each its own value. */
export type Cell = number | null;
export type Draw = (n: number) => number;

const int64 = (values: readonly number[], big: boolean): Int64Values =>
  big
    ? { repr: "int64", values: BigInt64Array.from(values, BigInt) }
    : { repr: "safe", values: Float64Array.from(values) };
const textOf = (value: number): string =>
  value < 4 ? "né".repeat(value) : `né, a longer text with the number ${String(value)}`;
function dataOf(type: PhysicalType, values: readonly number[], draw: Draw): VectorData {
  switch (type.kind) {
    case "bool":
      return { layout: "bool", values: Uint8Array.from(values, (value) => value % 2) };
    case "int32":
    case "date":
      return { layout: "i32", values: Int32Array.from(values) };
    case "float64":
      return { layout: "f64", values: Float64Array.from(values, (value) => (value - 2) / 3) };
    case "interval":
      return {
        layout: "interval",
        months: Int32Array.from(values, (value) => value % 2),
        days: Int32Array.from(values, (value) => value >> 1),
        micros: int64(values, draw(2) === 0),
      };
    case "decimal": {
      const perSlot = draw(2) === 0;
      if (type.precision !== null)
        return {
          layout: "decimal",
          scale: perSlot ? null : 2,
          scales: perSlot ? new Uint16Array(values.length).fill(2) : null,
          // 1 to about 300 digits, positive and negative.
          coefficients: { repr: "wide", values: values.map((v) => (-7n) ** BigInt(v * 43)) },
          specials: null,
        };
      return {
        layout: "decimal",
        scale: perSlot ? null : 2,
        scales: perSlot ? new Uint16Array(values.length).fill(2) : null,
        coefficients: int64(values, draw(2) === 0),
        specials: values.includes(3)
          ? Uint8Array.from(values, (value) => (value === 3 ? 1 : 0))
          : null,
      };
    }
    case "uuid":
      return {
        layout: "fixed16",
        bytes: Uint8Array.from(values.flatMap((v) => new Array<number>(16).fill(v))),
      };
    case "text":
    case "bytes": {
      // The values lie in the buffer in any order, with bytes nobody points to between them.
      const texts = values.map((value) => new TextEncoder().encode(textOf(value)));
      const start = draw(5);
      const offsets = new Int32Array(texts.length + 1);
      offsets[0] = start;
      texts.forEach((text, at) => (offsets[at + 1] = (offsets[at] ?? 0) + text.length));
      const bytes = new Uint8Array((offsets.at(-1) ?? 0) + draw(5)).fill(65 + draw(20));
      texts.forEach((text, at) => {
        bytes.set(text, offsets[at]);
      });
      return { layout: "varlen", bytes, offsets };
    }
    default:
      return { layout: "int64", values: int64(values, draw(2) === 0) };
  }
}
function flat(
  type: PhysicalType,
  cells: readonly Cell[],
  draw: Draw,
  reached: (state: EncodingState) => void,
): WireFlat {
  const validity = new Uint32Array(Math.ceil(cells.length / 32));
  cells.forEach((cell, at) => {
    if (cell !== null) validity[at >>> 5] = (validity[at >>> 5] ?? 0) | (1 << (at & 31));
  });
  const nulls = cells.includes(null);
  if (nulls) reached("NULL over other bytes");
  return {
    form: "flat",
    length: cells.length,
    validity: nulls || draw(2) === 0 ? validity : null,
    data: dataOf(
      type,
      cells.map((cell) => cell ?? draw(4)),
      draw,
    ),
  };
}
export function encodedColumn(name: string, type: string, nullable = true): WireColumnMeta {
  return { name, type: TYPES[type] ?? { kind: "text" }, sqlType: type, nullable, render: null };
}
/** One of the many ways to hold these rows in frames. */
export function encodeRows(
  columns: readonly WireColumnMeta[],
  rows: ReadonlyArray<readonly Cell[]>,
  draw: Draw,
  reached: (state: EncodingState) => void = () => undefined,
): EncodedLiveResult {
  const frames: FramePayload[] = [];
  /** Entries each column's stream dictionary has so far, once the column uses one. */
  const known = new Map<number, number[]>();
  for (let from = 0; from < rows.length || from === 0;) {
    const part = rows.slice(from, from + 1 + draw(rows.length + 1));
    if (from > 0) reached("other frame borders");
    const dictionaries: Array<FramePayload["dictionaries"][number]> = [];
    const vectors = columns.map(({ type }, at): WireVector => {
      const cells = part.map((row) => row[at] ?? null);
      const [first] = cells;
      if (first !== undefined && cells.every((cell) => cell === first) && draw(2) === 0) {
        reached("constant");
        return {
          form: "constant",
          length: cells.length,
          value: flat(type, [first], draw, reached),
        };
      }
      if (draw(2) === 0) {
        reached("flat");
        return flat(type, cells, draw, reached);
      }
      reached("dictionary");
      const entries = known.get(at) ?? [];
      known.set(at, entries);
      const size = entries.length;
      const codes = cells.map((cell) => {
        const value = cell ?? 0;
        if (!entries.includes(value)) entries.push(value);
        return entries.indexOf(value);
      });
      if (entries.length > size)
        dictionaries.push({
          id: at,
          from: size,
          values: flat(type, entries.slice(size), draw, reached),
        });
      const { validity } = flat({ kind: "bool" }, cells, draw, reached);
      return {
        form: "dictionary",
        length: cells.length,
        dictionary: at,
        codes: Int32Array.from(codes),
        validity,
      };
    });
    frames.push({ sequence: frames.length, rowCount: part.length, dictionaries, columns: vectors });
    from += part.length;
    if (part.length === 0) break;
  }
  return { columns, frames };
}
