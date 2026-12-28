/**
 * The frames of a live result without the space that their rows do not use.
 *
 * A run cuts a frame where its batch ends, and makes the buffers before it knows how many rows
 * fit: a short frame has buffers for many more. In a stream that is gone with the next frame. A live
 * result keeps all its frames until its page has them, and the page then keeps them as well.
 */
import type { FramePayload, WireFlat, WireVector } from "../owner/frame.js";

interface Frame {
  readonly payload: FramePayload;
  readonly transfer: readonly ArrayBuffer[];
}
type Data = WireFlat["data"];
type Cut = <V extends ArrayBufferView>(view: V, elements: number) => V;

function data(column: Data, rows: number, cut: Cut): Data {
  switch (column.layout) {
    case "bool":
      return { ...column, values: cut(column.values, rows) };
    case "i32":
      return { ...column, values: cut(column.values, rows) };
    case "f32":
      return { ...column, values: cut(column.values, rows) };
    case "f64":
      return { ...column, values: cut(column.values, rows) };
    case "varlen":
      return {
        ...column,
        bytes: cut(column.bytes, column.offsets[rows] ?? Infinity),
        offsets: cut(column.offsets, rows + 1),
      };
    // The others are wide, and few: what is left over in them is small beside their values.
    default:
      return column;
  }
}

/** `frame` itself when little of its buffers is unused, or else a copy with buffers of its own. */
export function tightFrame(frame: Frame): Frame {
  const copies = new Map<ArrayBufferLike, ArrayBufferView>();
  const kept = new Set<ArrayBufferLike>();
  const cut: Cut = (view, elements) => {
    const { buffer } = view,
      each = (view as unknown as Uint8Array).BYTES_PER_ELEMENT,
      copy = copies.get(buffer);
    // Two columns can share a buffer.
    if (copy?.constructor === view.constructor && copy.byteLength === elements * each)
      return copy as typeof view;
    if (copy !== undefined || kept.has(buffer) || elements * each > buffer.byteLength * 0.75) {
      kept.add(buffer);
      return view;
    }
    const used = (view as unknown as Uint8Array).slice(0, elements);
    copies.set(buffer, used);
    return used as unknown as typeof view;
  };
  const columns = frame.payload.columns.map((column): WireVector => {
    if (column.form === "flat") return { ...column, data: data(column.data, column.length, cut) };
    if (column.form === "dictionary") return { ...column, codes: cut(column.codes, column.length) };
    return column;
  });
  if (copies.size === 0) return frame;
  return {
    payload: { ...frame.payload, columns },
    transfer: frame.transfer.flatMap((buffer) => {
      const copy = copies.get(buffer)?.buffer as ArrayBuffer | undefined;
      if (copy === undefined) return [buffer];
      return kept.has(buffer) ? [copy, buffer] : [copy];
    }),
  };
}
