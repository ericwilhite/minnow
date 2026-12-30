/**
 * The output of kernels whose result is mostly their input's own bytes: each row is a list of
 * spans of the argument buffers, constants and a small scratch buffer. The output buffer is
 * charged at its exact size once every row is known, and each byte is copied once.
 */
import type { PhysicalType } from "../../types.js";
import type { FlatVector, Selection } from "../../vector/vector.js";
import { ExecutionError } from "../errors.js";
import { writeSelectedVarlenOffsets } from "./text.js";
import { countIn, rowsIn, type OutputArena } from "./vectors.js";

const EMPTY = new Uint8Array(0);
/** A span's charge: its bounds and the reference to its source. */
const SPAN_BYTES = 16;

export class SpanOut {
  readonly #arena: OutputArena;
  readonly #validity: Uint32Array;
  readonly #offsets: Int32Array;
  /** Per row: the span after its last one. */
  readonly #ends: Int32Array;
  readonly #data: { layout: "varlen"; bytes: Uint8Array; offsets: Int32Array };
  readonly #out: FlatVector;
  #bounds = new Int32Array(0);
  #sources: Array<Uint8Array | null> = [];
  #spans = 0;
  #total = 0;
  #scratch: Uint8Array = EMPTY;
  #scratchUsed = 0;
  #bytes: Uint8Array = EMPTY;

  constructor(
    readonly type: PhysicalType,
    arena: OutputArena,
  ) {
    this.#arena = arena;
    const { capacity } = arena;
    this.#validity = arena.validity();
    arena.take(4 * (2 * capacity + 1));
    this.#offsets = new Int32Array(capacity + 1);
    this.#ends = new Int32Array(capacity);
    this.#data = { layout: "varlen", bytes: EMPTY, offsets: this.#offsets };
    this.#out = { form: "flat", type, length: 0, validity: this.#validity, data: this.#data };
    arena.onVarlenRetire(() => {
      const held = this.#bytes.length + this.#scratch.length + SPAN_BYTES * this.#sources.length;
      this.#bytes = this.#data.bytes = this.#scratch = EMPTY;
      this.#bounds = new Int32Array(0);
      this.#sources = [];
      if (held > 0) arena.giveVarlen(held);
    });
  }

  /** Appends `source[start..end)` to the current row. */
  add(source: Uint8Array, start = 0, end = source.length): void {
    this.#push(source, start, end);
  }

  /**
   * Room for `size` bytes of the kernel's own; the caller fills it, then `addScratch` appends the
   * part it used.
   */
  scratch(size: number): Uint8Array {
    const needed = this.#scratchUsed + size;
    if (this.#scratch.length < needed) {
      const grown = Math.max(needed, 2 * this.#scratch.length);
      this.#arena.takeVarlen(grown);
      const next = new Uint8Array(grown);
      next.set(this.#scratch.subarray(0, this.#scratchUsed));
      if (this.#scratch.length > 0) this.#arena.giveVarlen(this.#scratch.length);
      this.#scratch = next;
    }
    return this.#scratch.subarray(this.#scratchUsed, needed);
  }

  addScratch(used: number): void {
    // By position: growing the scratch buffer replaces it.
    this.#push(null, this.#scratchUsed, this.#scratchUsed + used);
    this.#scratchUsed += used;
  }

  #push(source: Uint8Array | null, start: number, end: number): void {
    if (end <= start) return;
    const at = this.#spans;
    if (at === this.#sources.length) {
      const grown = Math.max(64, 2 * at);
      this.#arena.takeVarlen(SPAN_BYTES * (grown - at));
      const bounds = new Int32Array(2 * grown);
      bounds.set(this.#bounds);
      this.#bounds = bounds;
      const sources = new Array<Uint8Array | null>(grown).fill(null);
      for (let k = 0; k < at; k++) sources[k] = this.#sources[k] ?? null;
      this.#sources = sources;
    }
    this.#sources[at] = source;
    this.#bounds[2 * at] = start;
    this.#bounds[2 * at + 1] = end;
    this.#spans = at + 1;
    this.#total += end - start;
    if (this.#total > 0x7fffffff)
      throw new ExecutionError("result exceeds maximum allowed size", "MINNOW_TEXT_SIZE", "54000");
  }

  /** Runs `write(row)` for each selected row, in order; false makes the row NULL. */
  build(length: number, selection: Selection | null, write: (row: number) => boolean): FlatVector {
    const rows = rowsIn(selection);
    const count = countIn(selection, length);
    const validity = this.#validity;
    validity.fill(0);
    this.#spans = this.#total = this.#scratchUsed = 0;
    try {
      for (let k = 0; k < count; k++) {
        const row = rows[k] ?? 0;
        if (write(row)) validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
        this.#ends[row] = this.#spans;
      }
      if (this.#bytes.length < this.#total) {
        const size = this.#arena.exactVarlenGrowth
          ? this.#total
          : Math.max(this.#total, 2 * this.#bytes.length);
        this.#arena.takeVarlen(size);
        if (this.#bytes.length > 0) this.#arena.giveVarlen(this.#bytes.length);
        this.#bytes = this.#data.bytes = new Uint8Array(size);
      }
      const bytes = this.#bytes;
      let span = 0;
      writeSelectedVarlenOffsets(this.#offsets, length, rows, count, (row, at) => {
        for (const last = this.#ends[row] ?? 0; span < last; span++) {
          const source = this.#sources[span] ?? this.#scratch;
          const start = this.#bounds[2 * span] ?? 0,
            end = this.#bounds[2 * span + 1] ?? 0;
          if (end - start < 32) for (let k = start; k < end; k++) bytes[at++] = source[k] ?? 0;
          else {
            bytes.set(source.subarray(start, end), at);
            at += end - start;
          }
        }
        return at;
      });
    } finally {
      // The sources are the arguments' buffers, which live for this batch only.
      this.#sources.fill(null, 0, this.#spans);
    }
    this.#out.length = length;
    return this.#out;
  }
}
