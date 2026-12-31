/**
 * Neighbouring small frames of a live result as one.
 *
 * When memory is short a run makes many small frames, and each has its own objects and buffers: the
 * same rows then take several times as much, here and in the page. The rows, their order and every
 * value stay as they were; only where one frame ends and the next begins changes.
 */
import { sharedError } from "../errors.js";
import type { FramePayload, WireFlat, WireVector } from "../owner/frame.js";
import { frameDataBytes, JOINED_BYTES, LIVE_FRAME_BYTES, valueBytes } from "./result-size.js";
import type { Frame } from "./tight-frame.js";

type Data = WireFlat["data"];
type Values =
  Uint8Array | Uint16Array | Uint32Array | Int32Array | Float32Array | Float64Array | BigInt64Array;
type Layout<L extends Data["layout"]> = Extract<Data, { layout: L }>;

/** Thrown inside for columns that no array can hold together; the frames then stay as they are. */
const apart = sharedError(() => new Error("These frames cannot be one"));

function there<T>(value: T | null | undefined): T {
  if (value === null || value === undefined) throw apart();
  return value;
}
/** The values of `parts`, all of the kind of the first, or none of them. */
function same<T, K extends keyof T>(parts: readonly T[], key: K): T[K] {
  const value = (parts[0] as T)[key];
  if (parts.some((part) => part[key] !== value)) throw apart();
  return value;
}

class Joined {
  readonly #counts: readonly number[];
  readonly rows: number;
  readonly buffers = new Set<ArrayBuffer>();
  /** What was made of a buffer: two columns can share one. */
  readonly #made: Array<{ readonly from: readonly Values[]; readonly to: Values }> = [];
  constructor(frames: readonly Frame[]) {
    this.#counts = frames.map(({ payload }) => payload.rowCount);
    this.rows = this.#counts.reduce((sum, count) => sum + count, 0);
  }

  #new<T extends Values>(of: T, length: number): T {
    const made = new (of.constructor as new (length: number) => T)(length);
    this.buffers.add(made.buffer as ArrayBuffer);
    return made;
  }
  #once<T extends Values>(from: readonly T[], make: () => T): T {
    const known = this.#made.find(
      ({ from: made }) =>
        made[0]?.constructor === from[0]?.constructor &&
        from.every((part, at) => part.buffer === made[at]?.buffer),
    );
    if (known !== undefined) return known.to as T;
    const to = make();
    this.#made.push({ from, to });
    return to;
  }
  /** `each` values a row. */
  values<T extends Values>(parts: readonly T[], each = 1): T {
    return this.#once(parts, () => {
      const all = this.#new(there(parts[0]), this.rows * each);
      let at = 0;
      for (const [index, part] of parts.entries()) {
        const length = (this.#counts[index] ?? 0) * each;
        all.set(part.subarray(0, length) as never, at);
        at += length;
      }
      return all;
    });
  }
  valid(parts: ReadonlyArray<Uint32Array | null>): Uint32Array | null {
    if (parts.every((part) => part === null)) return null;
    const all = this.#new(new Uint32Array(0), Math.ceil(this.rows / 32));
    let row = 0;
    for (const [index, part] of parts.entries())
      for (let from = 0; from < (this.#counts[index] ?? 0); from++, row++)
        if (part === null || (((part[from >>> 5] ?? 0) >>> (from & 31)) & 1) !== 0)
          all[row >>> 5] = (all[row >>> 5] ?? 0) | (1 << (row & 31));
    return all;
  }
  #text(parts: ReadonlyArray<Layout<"varlen">>): Data {
    const ends = parts.map(({ offsets }, at) => offsets[this.#counts[at] ?? 0] ?? 0),
      starts = parts.map(({ offsets }) => offsets[0] ?? 0);
    const offsets = this.#once(
      parts.map((part) => part.offsets),
      () => {
        const all = this.#new(new Int32Array(0), this.rows + 1);
        let row = 0,
          byte = 0;
        for (const [index, part] of parts.entries()) {
          const start = starts[index] ?? 0;
          for (let from = 1; from <= (this.#counts[index] ?? 0); from++)
            all[++row] = byte + (part.offsets[from] ?? 0) - start;
          byte = all[row] ?? 0;
        }
        return all;
      },
    );
    const bytes = this.#once(
      parts.map((part) => part.bytes),
      () => {
        const all = this.#new(new Uint8Array(0), offsets[this.rows] ?? 0);
        let at = 0;
        for (const [index, part] of parts.entries()) {
          const used = part.bytes.subarray(starts[index], ends[index]);
          all.set(used, at);
          at += used.length;
        }
        return all;
      },
    );
    return { layout: "varlen", offsets, bytes };
  }
  #big<T extends { readonly repr: string; readonly values: Values }>(parts: readonly T[]): T {
    return {
      repr: same(parts, "repr"),
      values: this.values(parts.map((part) => part.values)),
    } as T;
  }
  #data(parts: readonly Data[]): Data {
    const layout = same(parts, "layout");
    switch (layout) {
      case "bool":
      case "i32":
      case "f32":
      case "f64":
        return {
          layout,
          values: this.values((parts as ReadonlyArray<Layout<"f64">>).map((part) => part.values)),
        } as Data;
      case "int64":
        return {
          layout,
          values: this.#big((parts as ReadonlyArray<Layout<"int64">>).map((part) => part.values)),
        };
      case "decimal": {
        const decimals = parts as ReadonlyArray<Layout<"decimal">>,
          scale = same(decimals, "scale"),
          coefficients = decimals.map((part) => part.coefficients),
          repr = same(coefficients, "repr");
        if (repr === "wide") throw apart();
        return {
          layout,
          scale,
          scales: scale === null ? this.values(decimals.map((part) => there(part.scales))) : null,
          coefficients:
            repr === "int128"
              ? {
                  repr,
                  limbs: this.values(
                    coefficients.map((part) => (part as { limbs: Uint32Array }).limbs),
                    4,
                  ),
                }
              : (this.#big(coefficients as never) as Layout<"decimal">["coefficients"]),
          specials: decimals.every((part) => part.specials === null)
            ? null
            : this.values(
                decimals.map((part, at) => part.specials ?? new Uint8Array(this.#counts[at] ?? 0)),
              ),
        };
      }
      case "varlen":
        return this.#text(parts as ReadonlyArray<Layout<"varlen">>);
      case "fixed16":
        return {
          layout,
          bytes: this.values(
            (parts as ReadonlyArray<Layout<"fixed16">>).map((part) => part.bytes),
            16,
          ),
        };
      case "interval": {
        const intervals = parts as ReadonlyArray<Layout<"interval">>;
        return {
          layout,
          months: this.values(intervals.map((part) => part.months)),
          days: this.values(intervals.map((part) => part.days)),
          micros: this.#big(intervals.map((part) => part.micros)),
        };
      }
    }
  }
  column(parts: readonly WireVector[]): WireVector {
    const form = same(parts, "form"),
      length = this.rows;
    if (form === "constant") throw apart();
    const validity = this.valid(
      (parts as ReadonlyArray<Exclude<WireVector, { form: "constant" }>>).map(
        (part) => part.validity,
      ),
    );
    if (form === "flat")
      return {
        form,
        length,
        validity,
        data: this.#data((parts as readonly WireFlat[]).map((part) => part.data)),
      };
    const codes = parts as ReadonlyArray<Extract<WireVector, { form: "dictionary" }>>;
    return {
      form,
      length,
      validity,
      codes: this.values(codes.map((part) => part.codes)),
      dictionary: same(codes, "dictionary"),
    };
  }
}

/**
 * `frames` as one frame, or null when a column of theirs cannot be one: they came in different
 * forms. The frame has buffers of its own, and the dictionary entries that all of them brought.
 */
export function joinFrames(frames: readonly Frame[]): Frame | null {
  const first = frames[0];
  if (first === undefined) return null;
  const joined = new Joined(frames);
  try {
    const columns = first.payload.columns.map((_, at) =>
      joined.column(frames.map(({ payload }) => there(payload.columns[at]))),
    );
    const dictionaries: FramePayload["dictionaries"] = frames.flatMap(({ payload }) => [
      ...payload.dictionaries,
    ]);
    const entries = new Set<unknown>();
    for (const { values } of dictionaries) {
      if (values.validity !== null) entries.add(values.validity.buffer);
      if (values.data.layout === "varlen")
        entries.add(values.data.bytes.buffer).add(values.data.offsets.buffer);
    }
    return {
      payload: { sequence: first.payload.sequence, rowCount: joined.rows, columns, dictionaries },
      transfer: [
        ...joined.buffers,
        ...frames.flatMap(({ transfer }) => transfer.filter((buffer) => entries.has(buffer))),
      ],
    };
  } catch (error) {
    if (error === apart()) return null;
    throw error;
  }
}

interface PendingGroup {
  from: number;
  readonly count: number;
  readonly counted: number;
  readonly data: number;
  readonly rows: number;
  readonly cols: number;
  readonly around: number;
  readonly dictBytes: number;
}

/** About what the single joined frame takes while the input frames still exist. */
function groupJoining(group: {
  readonly data: number;
  readonly rows: number;
  readonly cols: number;
  readonly around: number;
  readonly dictBytes: number;
}): number {
  const validity = (Math.ceil(group.rows / 32) * 4 + 128) * group.cols;
  return Math.ceil(group.data + group.around + group.dictBytes + validity);
}

/** The frames of a result as they come, small ones grouped into bounded frames to join. */
export class KeptFrames {
  readonly #frames: Frame[] = [];
  /** Closed groups awaiting scratch memory to join, oldest first. */
  readonly #pending: PendingGroup[] = [];
  /** The small ones at the end: from here on, and what they take with and without their objects. */
  #from = 0;
  #counted = 0;
  #data = 0;
  #rows = 0;
  #cols = 0;
  #around = 0;
  #dictBytes = 0;
  /** `counted`: what the frame takes (`valueBytes`). True when there is work for `join()`. */
  add(frame: Frame, counted: number): boolean {
    const { data, rowData, sentinel } = frameDataBytes(frame);
    // A single oversized row stays apart; close any preceding small frames so they still join.
    if (data > LIVE_FRAME_BYTES) {
      this.#closeOpen();
      this.#frames.push(frame);
      this.#resetOpen();
      return this.#pending.length > 0;
    }
    this.#frames.push(frame);
    if (this.#frames.length - this.#from === 1 && data >= JOINED_BYTES) {
      this.#resetOpen();
      return this.#pending.length > 0;
    }
    this.#counted += counted;
    this.#data += rowData;
    this.#rows += frame.payload.rowCount;
    this.#cols = Math.max(this.#cols, frame.payload.columns.length);
    this.#around = Math.max(this.#around, counted - data + sentinel);
    if (frame.payload.dictionaries.length > 0)
      this.#dictBytes += valueBytes(frame.payload.dictionaries);
    if (this.#data >= JOINED_BYTES) {
      this.#closeOpen();
      return this.#pending.length > 0;
    }
    // Many tiny wide-column frames accumulate wrapper overhead long before reaching JOINED_BYTES:
    // compact the open group in place once enough frames have accumulated and counted size is large.
    return (
      this.#pending.length > 0 ||
      (this.#frames.length - this.#from >= 8 && this.#counted >= 4 * LIVE_FRAME_BYTES)
    );
  }
  /** True while at least one closed group has not yet been joined. */
  get pending(): boolean {
    return this.#pending.length > 0;
  }
  /** What the next joined copy takes at most while the small frames still exist, or 0 if none. */
  get joining(): number {
    const next = this.#pending[0];
    if (next !== undefined) return groupJoining(next);
    if (this.#frames.length - this.#from < 2) return 0;
    return groupJoining({
      data: this.#data,
      rows: this.#rows,
      cols: this.#cols,
      around: this.#around,
      dictBytes: this.#dictBytes,
    });
  }
  /** Joins the oldest pending group (or the open tail) and returns how much less it takes now. */
  join(): number {
    const group = this.#pending.shift();
    if (group !== undefined) {
      const small = this.#frames.slice(group.from, group.from + group.count),
        joined = joinFrames(small),
        counted = joined === null ? group.counted : valueBytes(joined.payload),
        less = Math.max(0, group.counted - counted);
      if (joined !== null && less > 0) {
        this.#frames.splice(group.from, group.count, joined);
        const removed = group.count - 1;
        for (const later of this.#pending) later.from -= removed;
        this.#from -= removed;
      }
      return less;
    }
    const small = this.#frames.slice(this.#from),
      joined = small.length < 2 ? null : joinFrames(small),
      counted = joined === null ? this.#counted : valueBytes(joined.payload),
      less = Math.max(0, this.#counted - counted);
    if (joined !== null && less > 0) {
      const { data, sentinel } = frameDataBytes(joined);
      this.#frames.splice(this.#from, small.length, joined);
      this.#counted = counted;
      this.#around = Math.max(0, counted - data + sentinel);
      this.#dictBytes =
        joined.payload.dictionaries.length > 0 ? valueBytes(joined.payload.dictionaries) : 0;
    }
    // One that is still small goes on with those that follow.
    if (small.length > 1 && less === 0) this.#resetOpen();
    return less;
  }
  #closeOpen(): void {
    const count = this.#frames.length - this.#from;
    if (count >= 2) {
      this.#pending.push({
        from: this.#from,
        count,
        counted: this.#counted,
        data: this.#data,
        rows: this.#rows,
        cols: this.#cols,
        around: this.#around,
        dictBytes: this.#dictBytes,
      });
    }
    this.#resetOpen();
  }
  #resetOpen(): void {
    this.#from = this.#frames.length;
    this.#counted = this.#data = this.#rows = this.#cols = this.#around = this.#dictBytes = 0;
  }
  clear(): void {
    this.#frames.length = 0;
    this.#pending.length = 0;
    this.#resetOpen();
  }
  /** What is sent: the frames in order, and the buffers that move with them. */
  result(): { readonly frames: FramePayload[]; readonly transfer: ArrayBuffer[] } {
    return {
      frames: this.#frames.map(({ payload }, sequence) => ({ ...payload, sequence })),
      transfer: this.#frames.flatMap(({ transfer }) => transfer),
    };
  }
}
