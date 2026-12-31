/**
 * Whether two results of one live query hold the same values. A commit that changes nothing the
 * query selects can still move a value to another place in the encoded frames or narrow a decimal
 * coefficient tier, so values are compared, not bytes. Decodes nothing: the page asks before it
 * decodes a result.
 */
import type { FramePayload, WireFlat, WireVector } from "../owner/frame.js";
import type { WireColumnMeta } from "../owner/protocol.js";
import { sameLiveValue } from "./rows.js";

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
  const len = left.byteLength;
  if (len === 0) return true;
  if (len >= 16 && (left.byteOffset & 3) === 0 && (right.byteOffset & 3) === 0) {
    const words = len >>> 2;
    const la = new Uint32Array(left.buffer, left.byteOffset, words);
    const rb = new Uint32Array(right.buffer, right.byteOffset, words);
    for (let i = 0; i < words; i++) if (la[i] !== rb[i]) return false;
    const tail = words << 2;
    if (tail === len) return true;
    const a = new Uint8Array(left.buffer, left.byteOffset + tail, len - tail);
    const b = new Uint8Array(right.buffer, right.byteOffset + tail, len - tail);
    for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
    return true;
  }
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

function sameInt64Array(a: Int64Values, b: Int64Values): boolean {
  return a.repr === b.repr && bytesEqual(a.values, b.values);
}

function sameWireFlat(a: WireFlat, b: WireFlat): boolean {
  if (a.length !== b.length) return false;
  if (a.validity === null || b.validity === null) {
    if (a.validity !== b.validity) return false;
  } else if (!bytesEqual(a.validity, b.validity)) {
    return false;
  }
  const ad = a.data;
  const bd = b.data;
  if (ad.layout !== bd.layout) return false;
  switch (ad.layout) {
    case "bool":
    case "i32":
    case "f32":
    case "f64":
      return bytesEqual(ad.values, (bd as typeof ad).values);
    case "int64":
      return sameInt64Array(ad.values, (bd as typeof ad).values);
    case "fixed16":
      return bytesEqual(ad.bytes, (bd as typeof ad).bytes);
    case "varlen": {
      const bv = bd as typeof ad;
      return bytesEqual(ad.offsets, bv.offsets) && bytesEqual(ad.bytes, bv.bytes);
    }
    case "interval": {
      const bi = bd as typeof ad;
      return (
        bytesEqual(ad.months, bi.months) &&
        bytesEqual(ad.days, bi.days) &&
        sameInt64Array(ad.micros, bi.micros)
      );
    }
    case "decimal": {
      const bdec = bd as typeof ad;
      if (ad.scale !== bdec.scale) return false;
      if (ad.scales === null || bdec.scales === null) {
        if (ad.scales !== bdec.scales) return false;
      } else if (!bytesEqual(ad.scales, bdec.scales)) {
        return false;
      }
      if (ad.specials === null || bdec.specials === null) {
        if (ad.specials !== bdec.specials) return false;
      } else if (!bytesEqual(ad.specials, bdec.specials)) {
        return false;
      }
      const ac = ad.coefficients;
      const bc = bdec.coefficients;
      if (ac.repr !== bc.repr) return false;
      if (ac.repr === "wide") {
        const bv = (bc as typeof ac).values;
        if (ac.values.length !== bv.length) return false;
        for (let i = 0; i < ac.values.length; i++) if (ac.values[i] !== bv[i]) return false;
        return true;
      }
      if (ac.repr === "int128") return bytesEqual(ac.limbs, (bc as typeof ac).limbs);
      return bytesEqual(ac.values, (bc as typeof ac).values);
    }
  }
}

function sameSelfContainedVector(a: WireVector, b: WireVector): boolean {
  if (a.form !== b.form || a.form === "dictionary") return false;
  if (a.form === "constant") return sameWireFlat(a.value, (b as typeof a).value);
  return sameWireFlat(a, b as typeof a);
}

/** Whether two self-contained (non-dictionary) frames hold byte-identical values. */
function sameSelfContainedFrame(left: FramePayload, right: FramePayload): boolean {
  if (
    left.rowCount !== right.rowCount ||
    left.dictionaries.length !== 0 ||
    right.dictionaries.length !== 0 ||
    left.columns.length !== right.columns.length
  )
    return false;
  for (let c = 0; c < left.columns.length; c++) {
    const a = left.columns[c];
    const b = right.columns[c];
    if (a === undefined || b === undefined || !sameSelfContainedVector(a, b)) return false;
  }
  return true;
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
  /** Positions the cursor at the frame containing `row` and returns that frame. */
  seekFrame(row: number): FramePayload {
    while (row < this.#start) this.#start -= this.frames[--this.#frame]?.rowCount ?? 0;
    let frame = this.frames[this.#frame];
    while (frame !== undefined && row - this.#start >= frame.rowCount) {
      this.#start += frame.rowCount;
      frame = this.frames[++this.#frame];
    }
    if (frame === undefined) throw new RangeError("Missing live result cell");
    this.row = row - this.#start;
    return frame;
  }
  /** Reads `column` at the current frame/row positioned by `seekFrame`. */
  readInFrame(frame: FramePayload, column: number, rowInFrame: number): void {
    const vector = frame.columns[column];
    if (vector === undefined) throw new RangeError("Missing live result cell");
    this.row = rowInFrame;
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
  /** `row` counts over all frames. */
  seek(column: number, row: number): void {
    const frame = this.seekFrame(row);
    this.readInFrame(frame, column, this.row);
  }
  get frameIndex(): number {
    return this.#frame;
  }
  get frameStart(): number {
    return this.#start;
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
  const len = end - start;
  if (len !== to - from) return false;
  let i = 0;
  for (; i + 4 <= len; i += 4) {
    if (
      left[start + i] !== right[from + i] ||
      left[start + i + 1] !== right[from + i + 1] ||
      left[start + i + 2] !== right[from + i + 2] ||
      left[start + i + 3] !== right[from + i + 3]
    )
      return false;
  }
  for (; i < len; i++) if (left[start + i] !== right[from + i]) return false;
  return true;
}
function int128At(limbs: Uint32Array, index: number): bigint {
  const base = index * 4;
  const unsigned =
    BigInt(limbs[base] ?? 0) |
    (BigInt(limbs[base + 1] ?? 0) << 32n) |
    (BigInt(limbs[base + 2] ?? 0) << 64n) |
    (BigInt(limbs[base + 3] ?? 0) << 96n);
  return BigInt.asIntN(128, unsigned);
}

function decimalCoeffBigInt(c: DecimalData["coefficients"], at: number): bigint {
  if (c.repr === "wide") return c.values[at] ?? 0n;
  if (c.repr === "int128") return int128At(c.limbs, at);
  const v = c.values[at] ?? 0;
  return typeof v === "bigint" ? v : BigInt(v);
}

function sameDecimal(left: DecimalData, at: number, right: DecimalData, to: number): boolean {
  const special = left.specials?.[at] ?? 0;
  if (special !== (right.specials?.[to] ?? 0)) return false;
  if (special !== 0) return true;
  if ((left.scale ?? left.scales?.[at]) !== (right.scale ?? right.scales?.[to])) return false;
  const a = left.coefficients,
    b = right.coefficients;
  if (a.repr === b.repr) {
    if (a.repr === "wide") return a.values[at] === (b as typeof a).values[to];
    if (a.repr === "int128") {
      const bl = (b as typeof a).limbs;
      for (let limb = 0; limb < 4; limb++)
        if (a.limbs[at * 4 + limb] !== bl[to * 4 + limb]) return false;
      return true;
    }
    return sameInt64(a, at, b as typeof a, to);
  }
  if ((a.repr === "safe" || a.repr === "int64") && (b.repr === "safe" || b.repr === "int64"))
    return sameInt64(a, at, b, to);
  return decimalCoeffBigInt(a, at) === decimalCoeffBigInt(b, to);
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
  /** Lazily cached frame-pair equality for aligned non-dictionary frames: 0 unknown, 1 same, -1 diff. */
  readonly #frameMatch: Int8Array;
  constructor(left: EncodedLiveResult, right: EncodedLiveResult) {
    this.#left = new CellReader(left.frames);
    this.#right = new CellReader(right.frames);
    this.#frameMatch = new Int8Array(Math.min(left.frames.length, right.frames.length));
  }
  #alignedFramesEqual(leftFrame: FramePayload, rightFrame: FramePayload): boolean {
    const fi = this.#left.frameIndex;
    if (
      fi !== this.#right.frameIndex ||
      this.#left.frameStart !== this.#right.frameStart ||
      fi >= this.#frameMatch.length
    )
      return false;
    const cached = this.#frameMatch[fi] ?? 0;
    if (cached !== 0) return cached === 1;
    const same = sameSelfContainedFrame(leftFrame, rightFrame);
    this.#frameMatch[fi] = same ? 1 : -1;
    return same;
  }
  sameCell(column: number, left: number, right: number): boolean {
    const lf = this.#left.seekFrame(left);
    const lRow = this.#left.row;
    const rf = this.#right.seekFrame(right);
    const rRow = this.#right.row;
    if (left === right && this.#alignedFramesEqual(lf, rf)) return true;
    this.#left.readInFrame(lf, column, lRow);
    this.#right.readInFrame(rf, column, rRow);
    return sameCell(this.#left, this.#right);
  }
  sameRow(columns: readonly number[], left: number, right: number): boolean {
    const lf = this.#left.seekFrame(left);
    const lRow = this.#left.row;
    const rf = this.#right.seekFrame(right);
    const rRow = this.#right.row;
    if (left === right && this.#alignedFramesEqual(lf, rf)) return true;
    for (const column of columns) {
      this.#left.readInFrame(lf, column, lRow);
      this.#right.readInFrame(rf, column, rRow);
      if (!sameCell(this.#left, this.#right)) return false;
    }
    return true;
  }
}

export const sameLiveColumns = (left: EncodedLiveResult, right: EncodedLiveResult): boolean =>
  sameLiveValue(left.columns, right.columns);

export function sameLiveResult(left: EncodedLiveResult, right: EncodedLiveResult): boolean {
  if (!sameLiveColumns(left, right)) return false;
  const count = (frames: readonly FramePayload[]) =>
    frames.reduce((rows, frame) => rows + frame.rowCount, 0);
  const rows = count(left.frames);
  if (rows !== count(right.frames)) return false;
  // Skip aligned self-contained frames whose bytes match identically before cell comparison.
  let rowStart = 0;
  const minFrames = Math.min(left.frames.length, right.frames.length);
  let matchedFrames = 0;
  for (let f = 0; f < minFrames; f++) {
    const lf = left.frames[f];
    const rf = right.frames[f];
    if (lf === undefined || rf === undefined || !sameSelfContainedFrame(lf, rf)) break;
    rowStart += lf.rowCount;
    matchedFrames++;
  }
  if (
    matchedFrames === left.frames.length &&
    matchedFrames === right.frames.length &&
    rowStart === rows
  )
    return true;
  const width = left.columns.length;
  const columns = Array.from({ length: width }, (_, i) => i);
  const cells = new LiveRowComparer(left, right);
  for (let row = rowStart; row < rows; row++) {
    if (!cells.sameRow(columns, row, row)) return false;
  }
  return true;
}
