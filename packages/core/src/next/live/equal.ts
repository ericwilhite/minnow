/**
 * Whether two results of one live query hold the same values. A commit that changes nothing the
 * query selects can still move a value to another place in the encoded frames, so equal bytes are
 * only the fast answer. Decodes nothing: the owner asks before it sends a result, the page before
 * it decodes one. The answer may be "different" for equal decimals when one of them needed wider
 * storage beside its neighbours: at worst a result is delivered once more.
 */
import type { FramePayload, WireFlat } from "../owner/frame.js";
import type { WireColumnMeta } from "../owner/protocol.js";

type Data = WireFlat["data"];
type Validity = NonNullable<WireFlat["validity"]>;
type Int64Values = Extract<Data, { layout: "int64" }>["values"];
type DecimalData = Extract<Data, { layout: "decimal" }>;

export interface EncodedLiveResult {
  readonly columns: readonly WireColumnMeta[];
  readonly frames: readonly FramePayload[];
}

function bytesEqual(left: ArrayBufferView, right: ArrayBufferView): boolean {
  if (left.constructor !== right.constructor || left.byteLength !== right.byteLength) return false;
  const a =
    left instanceof Uint8Array
      ? left
      : new Uint8Array(left.buffer, left.byteOffset, left.byteLength);
  const b =
    right instanceof Uint8Array
      ? right
      : new Uint8Array(right.buffer, right.byteOffset, right.byteLength);
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

/** The same plain data, field by field. */
function equal(left: unknown, right: unknown): boolean {
  if (Object.is(left, right)) return true;
  if (left === null || right === null || typeof left !== "object" || typeof right !== "object")
    return false;
  if (ArrayBuffer.isView(left)) {
    return ArrayBuffer.isView(right) && bytesEqual(left, right);
  }
  if (ArrayBuffer.isView(right)) return false;
  if (Array.isArray(left)) {
    if (!Array.isArray(right) || left.length !== right.length) return false;
    for (let i = 0; i < left.length; i++) if (!equal(left[i], right[i])) return false;
    return true;
  }
  if (Array.isArray(right)) return false;
  const leftRec = left as Record<string, unknown>;
  const rightRec = right as Record<string, unknown>;
  let leftCount = 0;
  for (const key in leftRec) {
    if (!Object.hasOwn(leftRec, key)) continue;
    leftCount++;
    if (!Object.hasOwn(rightRec, key) || !equal(leftRec[key], rightRec[key])) return false;
  }
  let rightCount = 0;
  for (const key in rightRec) {
    if (Object.hasOwn(rightRec, key)) rightCount++;
  }
  return leftCount === rightCount;
}

const isValid = (validity: Validity | null, row: number): boolean =>
  validity === null || (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0;

/** Reads the cells of one result, fastest for rows near the last one read. */
class CellReader {
  /** The chunks of each stream dictionary in order; codes count over all of them. */
  readonly #dictionaries = new Map<number, WireFlat[]>();
  /** The value at the last `seek`; `flat` is null for NULL. */
  flat: WireFlat | null = null;
  row = 0;
  #frame = 0;
  #start = 0;
  constructor(readonly frames: readonly FramePayload[]) {
    for (const frame of frames)
      for (const { id, values } of frame.dictionaries) {
        const chunks = this.#dictionaries.get(id);
        if (chunks === undefined) this.#dictionaries.set(id, [values]);
        else chunks.push(values);
      }
  }
  /** `row` counts over all frames. */
  seek(column: number, row: number): void {
    while (row < this.#start) this.#start -= this.frames[--this.#frame]?.rowCount ?? 0;
    let frame = this.frames[this.#frame];
    while (frame !== undefined && row - this.#start >= frame.rowCount) {
      this.#start += frame.rowCount;
      frame = this.frames[++this.#frame];
    }
    const vector = frame?.columns[column];
    if (vector === undefined) throw new RangeError("Missing live result cell");
    this.row = row - this.#start;
    if (vector.form === "constant") {
      this.flat = vector.value;
      this.row = 0;
    } else if (vector.form === "flat") this.flat = vector;
    else if (isValid(vector.validity, this.row)) {
      let code = vector.codes[this.row] ?? -1;
      this.flat = null;
      for (const chunk of this.#dictionaries.get(vector.dictionary) ?? []) {
        if (code < chunk.length) {
          this.flat = chunk;
          this.row = code;
          break;
        }
        code -= chunk.length;
      }
      if (this.flat === null) throw new RangeError("Missing live result dictionary entry");
    } else this.flat = null;
    if (this.flat !== null && !isValid(this.flat.validity, this.row)) this.flat = null;
  }
}

const int64At = (values: Int64Values, row: number): number | bigint => {
  const value = values.values[row] ?? 0;
  return typeof value === "number" && !Number.isSafeInteger(value) ? BigInt(value) : value;
};
const sameInt64 = (left: Int64Values, at: number, right: Int64Values, to: number): boolean =>
  // Loose equality compares a number with a bigint by value.
  int64At(left, at) == int64At(right, to);
function sameRange(
  left: Uint8Array,
  start: number,
  end: number,
  right: Uint8Array,
  from: number,
  to: number,
): boolean {
  if (end - start !== to - from) return false;
  for (let at = start, other = from; at < end; at++, other++)
    if (left[at] !== right[other]) return false;
  return true;
}
function sameDecimal(left: DecimalData, at: number, right: DecimalData, to: number): boolean {
  const special = left.specials?.[at] ?? 0;
  if (special !== (right.specials?.[to] ?? 0)) return false;
  if (special !== 0) return true;
  if ((left.scale ?? left.scales?.[at]) !== (right.scale ?? right.scales?.[to])) return false;
  const a = left.coefficients,
    b = right.coefficients;
  if (a.repr === "wide") return b.repr === "wide" && a.values[at] === b.values[to];
  if (a.repr !== "int128")
    return b.repr !== "wide" && b.repr !== "int128" && sameInt64(a, at, b, to);
  if (b.repr !== "int128") return false;
  for (let limb = 0; limb < 4; limb++)
    if (a.limbs[at * 4 + limb] !== b.limbs[to * 4 + limb]) return false;
  return true;
}

function sameCell(left: CellReader, right: CellReader): boolean {
  if (left.flat === null || right.flat === null) return left.flat === right.flat;
  const a = left.flat.data,
    b = right.flat.data,
    at = left.row,
    to = right.row;
  switch (a.layout) {
    case "bool":
    case "i32":
    case "f64":
    case "f32":
      return a.layout === b.layout && Object.is(a.values[at], b.values[to]);
    case "int64":
      return b.layout === "int64" && sameInt64(a.values, at, b.values, to);
    case "interval":
      return (
        b.layout === "interval" &&
        a.months[at] === b.months[to] &&
        a.days[at] === b.days[to] &&
        sameInt64(a.micros, at, b.micros, to)
      );
    case "fixed16":
      return (
        b.layout === "fixed16" &&
        sameRange(a.bytes, at * 16, at * 16 + 16, b.bytes, to * 16, to * 16 + 16)
      );
    case "decimal":
      return b.layout === "decimal" && sameDecimal(a, at, b, to);
    case "varlen":
      return (
        b.layout === "varlen" &&
        sameRange(
          a.bytes,
          a.offsets[at] ?? 0,
          a.offsets[at + 1] ?? 0,
          b.bytes,
          b.offsets[to] ?? 0,
          b.offsets[to + 1] ?? 0,
        )
      );
  }
}

/** Compares single rows of two results that have the same columns (`sameLiveColumns`). */
export class LiveRowComparer {
  readonly #left: CellReader;
  readonly #right: CellReader;
  constructor(left: EncodedLiveResult, right: EncodedLiveResult) {
    this.#left = new CellReader(left.frames);
    this.#right = new CellReader(right.frames);
  }
  sameCell(column: number, left: number, right: number): boolean {
    this.#left.seek(column, left);
    this.#right.seek(column, right);
    return sameCell(this.#left, this.#right);
  }
  sameRow(columns: readonly number[], left: number, right: number): boolean {
    for (const column of columns) if (!this.sameCell(column, left, right)) return false;
    return true;
  }
}

export const sameLiveColumns = (left: EncodedLiveResult, right: EncodedLiveResult): boolean =>
  equal(left.columns, right.columns);

export function sameLiveResult(left: EncodedLiveResult, right: EncodedLiveResult): boolean {
  if (!sameLiveColumns(left, right)) return false;
  if (equal(left.frames, right.frames)) return true;
  const count = (frames: readonly FramePayload[]) =>
    frames.reduce((rows, frame) => rows + frame.rowCount, 0);
  const rows = count(left.frames);
  if (rows !== count(right.frames)) return false;
  const cells = new LiveRowComparer(left, right);
  for (let column = 0; column < left.columns.length; column++)
    for (let row = 0; row < rows; row++) if (!cells.sameCell(column, row, row)) return false;
  return true;
}
