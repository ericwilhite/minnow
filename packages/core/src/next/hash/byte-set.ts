import { xxHash32 } from "./xxhash32.js";

/** At most this many values are compared one after another. */
const FEW = 4;

/**
 * Byte strings to find a value among, such as the texts of an IN list: a lookup costs about the
 * same whatever their number.
 */
export class ByteSet {
  readonly #items: readonly Uint8Array[];
  /** Bit `length & 31` for each item's length: most values are told apart by it. */
  #lengths = 0;
  /** Open addressing: an item's position + 1, or 0; null for a few items. */
  readonly #slots: Int32Array | null = null;

  constructor(items: readonly Uint8Array[]) {
    this.#items = items;
    for (const item of items) this.#lengths |= 1 << (item.length & 31);
    if (items.length <= FEW) return;
    const slots = new Int32Array(2 ** Math.ceil(Math.log2(items.length * 2)));
    for (const [position, item] of items.entries()) {
      let slot = xxHash32(item) & (slots.length - 1);
      while (slots[slot] !== 0) slot = (slot + 1) & (slots.length - 1);
      slots[slot] = position + 1;
    }
    this.#slots = slots;
  }

  /** Whether `bytes[start, end)` is one of the values. */
  has(bytes: Uint8Array, start: number, end: number): boolean {
    if (((this.#lengths >>> ((end - start) & 31)) & 1) === 0) return false;
    const items = this.#items;
    const slots = this.#slots;
    if (slots === null) {
      for (const item of items) if (same(item, bytes, start, end)) return true;
      return false;
    }
    const mask = slots.length - 1;
    for (let slot = xxHash32(bytes, 0, start, end) & mask; ; slot = (slot + 1) & mask) {
      const position = slots[slot] ?? 0;
      if (position === 0) return false;
      const item = items[position - 1];
      if (item !== undefined && same(item, bytes, start, end)) return true;
    }
  }
}

function same(item: Uint8Array, bytes: Uint8Array, start: number, end: number): boolean {
  if (item.length !== end - start) return false;
  for (let i = 0; i < item.length; i++) if (item[i] !== bytes[start + i]) return false;
  return true;
}
