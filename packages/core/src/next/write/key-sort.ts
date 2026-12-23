/**
 * Sorts key slots by their keys' bytes with no comparator call for most of them: four bytes at a
 * time go into a double beside the slot, the doubles sort natively, and only the slots whose four
 * bytes tie are looked at again (the next four bytes, or, for a few, the whole keys). A
 * comparator sort of a memtable of random text keys (an index build's) held the event loop for
 * 45 ms, most of the build's time.
 */
import { compareBytes } from "../vector/varlen.js";

/** Bits of a double's 53 a slot takes beside its four key bytes. */
const SLOT_BITS = 21;
const SLOTS = 2 ** SLOT_BITS;
/** Ties sorted by comparing whole keys: fewer than this cost less than another pass. */
const SMALL_RUN = 16;

/** What `sortKeySlots` needs beside `order`, in bytes. */
export function keySortBytes(count: number): number {
  return count <= SLOTS ? 8 * count : 0;
}

/**
 * Sorts `order` (key slots, below `order.length`) by the keys `arena[starts[s] … ends[s]]`, which
 * are distinct. `scratch` holds `order.length` doubles (`keySortBytes`), or null past the slots a
 * double has room for, where a comparator sorts.
 */
export function sortKeySlots(
  order: Int32Array,
  scratch: Float64Array | null,
  arena: Uint8Array,
  starts: Int32Array,
  ends: Int32Array,
): void {
  const compare = (a: number, b: number): number =>
    compareBytes(arena, starts[a] ?? 0, ends[a] ?? 0, arena, starts[b] ?? 0, ends[b] ?? 0);
  if (scratch === null || order.length > SLOTS) {
    order.sort(compare);
    return;
  }
  // Ranges still to sort: from, to, and the bytes known equal in every key of them.
  const work = [0, order.length, 0];
  while (work.length > 0) {
    const depth = work.pop() ?? 0;
    const to = work.pop() ?? 0;
    const from = work.pop() ?? 0;
    if (to - from <= SMALL_RUN) {
      for (let k = from + 1; k < to; k++) {
        const slot = order[k] ?? 0;
        let at = k;
        for (; at > from && compare(order[at - 1] ?? 0, slot) > 0; at--)
          order[at] = order[at - 1] ?? 0;
        order[at] = slot;
      }
      continue;
    }
    let longer = false;
    for (let k = from; k < to; k++) {
      const slot = order[k] ?? 0;
      const end = ends[slot] ?? 0;
      let at = (starts[slot] ?? 0) + depth;
      if (at < end) longer = true;
      // Past a key's end the bytes are zeros: it ties with a key that has zeros there, and ties
      // are told apart by their lengths below.
      const high = at < end ? (arena[at] ?? 0) : 0;
      const second = ++at < end ? (arena[at] ?? 0) : 0;
      const third = ++at < end ? (arena[at] ?? 0) : 0;
      const low = ++at < end ? (arena[at] ?? 0) : 0;
      scratch[k] = (high * 0x100_0000 + ((second << 16) | (third << 8) | low)) * SLOTS + slot;
    }
    if (!longer) {
      // Every byte is read: they differ in trailing zeros alone.
      order.subarray(from, to).sort(compare);
      continue;
    }
    scratch.subarray(from, to).sort();
    let runFrom = from;
    let runKey = -1;
    for (let k = from; k < to; k++) {
      const packed = scratch[k] ?? 0;
      const key = Math.floor(packed / SLOTS);
      order[k] = packed - key * SLOTS;
      if (key === runKey) continue;
      if (k - runFrom > 1) work.push(runFrom, k, depth + 4);
      runFrom = k;
      runKey = key;
    }
    if (to - runFrom > 1) work.push(runFrom, to, depth + 4);
  }
}
