/**
 * The undo record of one step's deletions (≤ a chunk of rows of one table): the rows' ids, where
 * their marks are, and the index keys the log carries for them. One record a step, whatever its
 * rows: a record, a key list and a copied key for every row were most of a bulk DELETE's time and
 * garbage.
 */
import type { RekeyEffect, RekeyReset } from "../access/changes.js";
import type { GroupDeletes } from "./state.js";
import type { Memtable } from "./memtable.js";
import { copyRange } from "./bytes.js";
import type { ByteWindow } from "./window.js";

const EMPTY = new Uint8Array(0);

/** Bytes of a varuint. */
export function uintLength(value: number): number {
  if (value < 128) return 1;
  if (value < 16_384) return 2;
  let bytes = 3;
  value = Math.floor(value / 16_384);
  while (value >= 128) {
    bytes++;
    value = Math.floor(value / 128);
  }
  return bytes;
}

/**
 * One index's keys of consecutive rows; a row whose key holds a NULL has an empty one. Each append
 * makes one buffer of exactly its keys, so what a step holds is what it was charged.
 */
export class PackedKeys {
  /** Where each row's key ends, counted over all the buffers together. */
  readonly #ends: Int32Array;
  readonly #pieces: Uint8Array[] = [];
  /** Each buffer's first byte in that count. */
  readonly #starts: number[] = [];
  #rows = 0;
  /** Accumulated varuint length bytes of every appended/skipped key length (`loggedBytes()`). */
  #varuintBytes = 0;
  /** The buffer the last key was in: keys are read in order, nearly always. */
  #at = 0;

  constructor(rows: number) {
    this.#ends = new Int32Array(rows);
  }

  /** What it holds, `#ends` included. */
  get bytes(): number {
    let bytes = this.#ends.byteLength;
    for (const piece of this.#pieces) bytes += piece.byteLength;
    return bytes;
  }

  /** The next `count` rows' keys, `source[at[k] … at[k + 1]]` of row `k`; `isNull` rows have none. */
  append(source: Uint8Array, at: Int32Array, count: number, isNull?: (k: number) => boolean): void {
    const base = this.#end(this.#rows);
    const first = at[0] ?? 0;
    if (isNull === undefined) {
      for (let k = 0; k < count; k++) {
        const len = (at[k + 1] ?? 0) - (at[k] ?? 0);
        this.#varuintBytes += uintLength(len);
        this.#ends[this.#rows++] = base + (at[k + 1] ?? 0) - first;
      }
      if (count > 0) this.#add(source.slice(first, at[count] ?? 0), base);
      return;
    }
    const from = this.#rows;
    let end = base;
    for (let k = 0; k < count; k++) {
      if (!isNull(k)) {
        const len = (at[k + 1] ?? 0) - (at[k] ?? 0);
        end += len;
        this.#varuintBytes += uintLength(len);
      } else {
        this.#varuintBytes += 1;
      }
      this.#ends[this.#rows++] = end;
    }
    const piece = new Uint8Array(end - base);
    for (let k = 0; k < count; k++) {
      const start = this.#end(from + k) - base;
      const length = this.#end(from + k + 1) - base - start;
      const key = at[k] ?? 0;
      copyRange(piece, start, source, key, key + length);
    }
    this.#add(piece, base);
  }

  /** The next `rows` rows have no key. */
  skip(rows: number): void {
    const base = this.#end(this.#rows);
    for (let k = 0; k < rows; k++) this.#ends[this.#rows++] = base;
    this.#varuintBytes += rows;
  }

  length(row: number): number {
    return this.#end(row + 1) - this.#end(row);
  }

  /** Row `row`'s key: a view. */
  key(row: number): Uint8Array {
    const [piece, from] = this.#find(row);
    return piece.subarray(from, from + this.length(row));
  }

  /** Writes row `row`'s key as the log has it: its length, then its bytes. */
  write(row: number, writer: ByteWindow): void {
    const length = this.length(row);
    writer.varuint(length);
    if (length === 0) return;
    if (!writer.intersects(length)) {
      writer.skip(length);
      return;
    }
    const start = this.#end(row);
    const at = this.#piece(start);
    const from = start - (this.#starts[at] ?? 0);
    writer.rawRange(this.#pieces[at] ?? EMPTY, from, from + length);
  }

  /** What the log takes for them: each key's length and bytes. O(1). */
  loggedBytes(): number {
    return this.#end(this.#rows) + this.#varuintBytes;
  }

  #end(rows: number): number {
    return rows === 0 ? 0 : (this.#ends[rows - 1] ?? 0);
  }

  #add(piece: Uint8Array, base: number): void {
    if (piece.length === 0) return;
    this.#pieces.push(piece);
    this.#starts.push(base);
  }

  #find(row: number): readonly [Uint8Array, number] {
    if (this.length(row) === 0) return [EMPTY, 0];
    const start = this.#end(row);
    const at = this.#piece(start);
    return [this.#pieces[at] ?? EMPTY, start - (this.#starts[at] ?? 0)];
  }

  #piece(byte: number): number {
    const starts = this.#starts;
    let at = this.#at;
    if (byte < (starts[at] ?? 0)) at = 0;
    while (at + 1 < starts.length && (starts[at + 1] ?? 0) <= byte) at++;
    this.#at = at;
    return at;
  }
}

/** Rows `from … to − 1` of a record are marked in one memtable, or in one durable group. */
export type DeletedRun =
  | { readonly memtable: Memtable; readonly from: number; to: number }
  | {
      readonly memtable: null;
      readonly deletes: GroupDeletes;
      readonly groupId: number;
      readonly from: number;
      to: number;
    };

/** What a live subscriber learns of each row (access/changes.ts), or that all of it is unknown. */
export type RowRekeys = RekeyReset | ReadonlyArray<RekeyEffect | RekeyReset | null>;

export interface DeletedRows {
  readonly kind: "deletes";
  readonly statement: number;
  readonly tableId: number;
  readonly schemaVersion: number;
  readonly indexIds: readonly number[];
  readonly rowIds: readonly number[];
  /** Each row's position in its memtable or group. */
  readonly positions: Uint16Array;
  /** The marks set so far, in row order: `markRows` adds them as it goes, so a refused mark leaves
   * a record of exactly those before it. */
  readonly runs: DeletedRun[];
  /** Per index of `indexIds`, the rows' keys. */
  readonly keys: readonly PackedKeys[];
  /** What the log takes for the rows' keys, every index's together. */
  readonly keyBytes: number;
  /** Whether the row ids ascend. */
  readonly ascending: boolean;
  /** Absent when no change feed is open. */
  liveRekeys?: RowRekeys | null;
}

/** The log bytes of `rows` rows' key lists: each its count, then its keys. */
export function loggedKeyBytes(keys: readonly PackedKeys[], rows: number): number {
  let bytes = rows * uintLength(keys.length);
  for (const index of keys) bytes += index.loggedBytes();
  return bytes;
}

/** Sets `seq` on every mark of `record` (a commit's LSN). Never allocates. */
export function restampRows(record: DeletedRows, seq: number): void {
  const { positions } = record;
  for (const run of record.runs) {
    if (run.memtable !== null) {
      const marks = run.memtable.deletions;
      if (!marks.restampFew(positions, run.from, run.to, seq)) marks.restampAllPending(seq);
    } else {
      run.deletes.restampRun(run.groupId, positions, run.from, run.to, seq);
    }
  }
}

/** Takes `record`'s marks out again. Never allocates. */
export function unmarkRows(record: DeletedRows): void {
  const { positions, runs } = record;
  for (let r = runs.length - 1; r >= 0; r--) {
    const run = runs[r];
    if (run === undefined) continue;
    for (let k = run.to - 1; k >= run.from; k--) {
      const position = positions[k] ?? 0;
      if (run.memtable !== null) run.memtable.deletions.delete(position);
      else run.deletes.remove(run.groupId, position);
    }
  }
}
