/**
 * The members of one open JSONB object that come next in key order. A scan of the object offers
 * every member after the last one written; the window keeps the least of them, sorted, so one scan
 * serves as many members as it has room for instead of one. An object that fits is scanned once.
 * PostgreSQL's order: shorter decoded UTF-8 first, then bytes; the last of equal keys stays.
 */
import type { Slice, SlicedJob } from "../slices.js";
import { JsonKeyCursor } from "./json-key.js";
import type { JsonMemory } from "./json.js";

/** Fewer members than this are selected by scanning. */
export const WINDOW_LEAST = 16;
/** A megabyte of slots: past it an object takes another scan for each half of them. */
const WINDOW_MOST = 1 << 15;
/** Key start, key end, value start (input positions) and the key's decoded length. */
const ENTRY = 4;
const SLOT_BYTES = 4 * (ENTRY + 2);
const WINDOW_BYTES = 256;
/** Key bytes compared or measured without a deadline check. */
const QUICK_KEY = 4096;

export class KeyWindow {
  readonly #slots: number;
  readonly #entry: Int32Array;
  /** Slots: the `#count` held members (sorted by `settle`), then the free ones. */
  readonly #order: Int32Array;
  readonly #merged: Int32Array;
  #count = 0;
  #read = 0;
  /** The greatest member kept when the window filled: what is past it waits for another scan. */
  #bound = -1;
  #more = true;

  /** A window for `members` members, or as large as there is room for now; null when too small. */
  static open(
    members: number,
    bytes: Uint8Array,
    memory: JsonMemory,
    slice: Slice,
  ): KeyWindow | null {
    for (let slots = Math.min(members, WINDOW_MOST); slots >= WINDOW_LEAST; slots >>>= 2) {
      const size = WINDOW_BYTES + SLOT_BYTES * slots;
      if (memory.tryTake?.(size) === true) return new KeyWindow(size, slots, bytes, slice);
    }
    return null;
  }
  private constructor(
    /** What it took; the owner frees it. */
    readonly bytes: number,
    slots: number,
    readonly input: Uint8Array,
    readonly slice: Slice,
  ) {
    this.#slots = slots;
    this.#entry = new Int32Array(ENTRY * slots);
    this.#order = new Int32Array(slots);
    this.#merged = new Int32Array(slots);
    for (let k = 0; k < slots; k++) this.#order[k] = k;
  }

  /** Whether another scan is due: before the first, or when members were passed over. */
  get more(): boolean {
    return this.#more;
  }
  /** The next member's slot, or −1: `start`, `end` and `value` read it. */
  next(): number {
    return this.#read < this.#count ? (this.#order[this.#read++] ?? 0) : -1;
  }
  start(slot: number): number {
    return this.#entry[ENTRY * slot] ?? 0;
  }
  end(slot: number): number {
    return this.#entry[ENTRY * slot + 1] ?? 0;
  }
  value(slot: number): number {
    return this.#entry[ENTRY * slot + 2] ?? 0;
  }

  /** Before a scan. */
  begin(): void {
    this.#count = this.#read = 0;
    this.#bound = -1;
    this.#more = false;
  }
  /** Offers a member; a scan ends with `settle(false)`. */
  *offer(start: number, end: number, value: number): SlicedJob<void> {
    if (this.#count === this.#slots) yield* this.settle(true);
    const slot = this.#order[this.#count] ?? 0,
      at = ENTRY * slot;
    this.#entry[at] = start;
    this.#entry[at + 1] = end;
    this.#entry[at + 2] = value;
    this.#entry[at + 3] =
      end - start <= QUICK_KEY
        ? decodedLength(this.input, start, end)
        : yield* longLength(this.input, start, end, this.slice);
    if (this.#bound >= 0) {
      const difference = this.#quick(slot, this.#bound) ?? (yield* this.#long(slot, this.#bound));
      if (difference > 0) {
        this.#more = true;
        return;
      }
    }
    this.#count++;
  }
  /** Sorts what the window holds and drops all but the last of equal keys; `half` frees slots. */
  *settle(half: boolean): SlicedJob<void> {
    yield* this.#sort();
    const order = this.#order,
      merged = this.#merged,
      count = this.#count;
    let kept = 0,
      dropped = count;
    for (let k = 0; k < count; k++) {
      const slot = order[k] ?? 0,
        after = order[k + 1] ?? 0;
      const last =
        k + 1 === count || (this.#quick(slot, after) ?? (yield* this.#long(slot, after))) !== 0;
      if (last) merged[kept++] = slot;
      else merged[--dropped] = slot;
      if (this.slice.tick()) yield;
    }
    order.set(merged.subarray(0, count));
    this.#count = kept;
    if (half && kept > this.#slots >>> 1) {
      this.#count = this.#slots >>> 1;
      this.#more = true;
    } else if (this.#bound < 0) return;
    // The key of the old bound may live on in a later member's slot.
    this.#bound = order[this.#count - 1] ?? 0;
  }

  /** Merge sort by key, then by position. */
  *#sort(): SlicedJob<void> {
    const count = this.#count;
    let from = this.#order,
      to = this.#merged;
    for (let width = 1; width < count; width *= 2) {
      for (let low = 0; low < count; low += 2 * width) {
        const middle = Math.min(low + width, count),
          high = Math.min(low + 2 * width, count);
        let left = low,
          right = middle;
        for (let at = low; at < high; at++) {
          let takesLeft = right >= high;
          if (left < middle && right < high) {
            const a = from[left] ?? 0,
              b = from[right] ?? 0;
            const difference = this.#quick(a, b) ?? (yield* this.#long(a, b));
            takesLeft = difference < 0 || (difference === 0 && this.start(a) < this.start(b));
            if (this.slice.tick()) yield;
          }
          to[at] = from[takesLeft ? left++ : right++] ?? 0;
        }
      }
      [from, to] = [to, from];
    }
    if (from !== this.#order) this.#order.set(from.subarray(0, count));
  }

  /** The order of two keys, or null for equally long ones that need a deadline or a decoder. */
  #quick(a: number, b: number): number | null {
    const entry = this.#entry,
      input = this.input,
      length = entry[ENTRY * a + 3] ?? 0,
      difference = length - (entry[ENTRY * b + 3] ?? 0);
    if (difference !== 0) return difference;
    const left = this.start(a),
      right = this.start(b);
    if (
      length > QUICK_KEY ||
      this.end(a) - left !== length + 2 ||
      this.end(b) - right !== length + 2
    )
      return null;
    for (let k = 1; k <= length; k++) {
      const byte = (input[left + k] ?? 0) - (input[right + k] ?? 0);
      if (byte !== 0) return byte;
    }
    return 0;
  }
  *#long(a: number, b: number): SlicedJob<number> {
    const x = new JsonKeyCursor(this.input),
      y = new JsonKeyCursor(this.input),
      length = this.#entry[ENTRY * a + 3] ?? 0;
    x.reset(this.start(a), this.end(a));
    y.reset(this.start(b), this.end(b));
    for (let k = 0; k < length; k++) {
      const difference = (x.next() ?? 0) - (y.next() ?? 0);
      if (difference !== 0) return difference;
      if ((k & 1023) === 1023 && this.slice.due()) yield;
    }
    return 0;
  }
}

function decodedLength(input: Uint8Array, start: number, end: number): number {
  for (let k = start + 1; k < end - 1; k++)
    if (input[k] === 92) {
      const cursor = new JsonKeyCursor(input);
      cursor.reset(start, end);
      let length = 0;
      while (cursor.next() !== null) length++;
      return length;
    }
  return end - start - 2;
}
function* longLength(
  input: Uint8Array,
  start: number,
  end: number,
  slice: Slice,
): SlicedJob<number> {
  const cursor = new JsonKeyCursor(input);
  cursor.reset(start, end);
  let length = 0;
  while (cursor.next() !== null) if ((++length & 1023) === 0 && slice.due()) yield;
  return length;
}
