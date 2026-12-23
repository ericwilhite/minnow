/** Values as a table stores them, with the order, equality and keys the executor gives them. */
import { KeyWriter } from "../../keys/key-encoding.js";
import { writeArrayKey, writeJsonbKey } from "../../keys/structural-key.js";
import type { PhysicalType } from "../../types.js";
import { encodeArrayValue, type ArrayValue } from "../../vector/array-value.js";
import { Slice, runToEnd } from "../slices.js";
import { canonicalJsonb } from "./jsonb-canonical.js";
import type { JsonValueSpan } from "./jsonb-walk.js";
import { structuralOrder } from "./structural-order.js";

export interface StoredValue extends JsonValueSpan {
  readonly type: PhysicalType;
}

/** Between two other bytes, as a value lies in a column. */
function stored(type: PhysicalType, value: ArrayLike<number>): StoredValue {
  const bytes = new Uint8Array(value.length + 2).fill(48);
  bytes.set(value, 1);
  return { type, bytes, start: 1, end: value.length + 1 };
}

// eslint-disable-next-line @typescript-eslint/no-empty-function -- nothing to await
const memory = { *take(): Generator<void, void> {}, free: () => undefined };

/** `text::jsonb` as stored; throws where the cast does. */
export function jsonb(text: string): StoredValue {
  const out: number[] = [];
  const sink = { put: (byte: number) => void out.push(byte) };
  runToEnd(canonicalJsonb(new TextEncoder().encode(text), sink, memory, new Slice(Infinity)));
  return stored({ kind: "json", binary: true }, out);
}

export const sqlArray = (element: PhysicalType, value: ArrayValue): StoredValue =>
  stored({ kind: "array", element }, encodeArrayValue(element, value));

/** -1, 0 or 1; the equality the executor uses on its own has to agree. */
export function compareStored(a: StoredValue, b: StoredValue): number {
  const by = structuralOrder(a.type);
  if (by === null) throw new TypeError("The type has no order");
  const order = Math.sign(by.order(a, b));
  if (by.same(a, b) !== (order === 0)) throw new Error("Equality and order disagree");
  return order;
}

/** The value's part of a grouping or hash-join key. */
export function keyOf({ type, bytes, start, end }: StoredValue): Uint8Array {
  const writer = new KeyWriter(64);
  if (type.kind === "array") writeArrayKey(writer, type.element, bytes, start, end);
  else writeJsonbKey(writer, bytes, start, end);
  return writer.view().slice();
}
