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

/** Doubles sorted by one native call: about a millisecond, and more are merged in slices. */
const NATIVE_SORT = 16 * 1024;
/** Slots a loop below visits between two slice points. */
const SLICE = 4096;

/** What sorting `count` slots in slices needs beside `order`, in bytes (`keySortScratch`). */
export function keySortBytes(count: number): number {
  return count <= SLOTS ? 8 * count * (count > NATIVE_SORT ? 2 : 1) : 0;
}

/** The scratch of `keySortBytes(count)`, or null past the slots a double has room for. */
export function keySortScratch(count: number): Float64Array | null {
  const bytes = keySortBytes(count);
  return bytes === 0 ? null : new Float64Array(bytes / 8);
}

/** `sortKeySlotsInSlices` in one go. */
export function sortKeySlots(
  order: Int32Array,
  scratch: Float64Array | null,
  arena: Uint8Array,
  starts: Int32Array,
  ends: Int32Array,
): void {
  const work = sortKeySlotsInSlices(order, scratch, arena, starts, ends);
  while (work.next().done !== true);
}

/**
 * Sorts `order` (key slots, below `order.length`) by the keys `arena[starts[s] … ends[s]]`, which
 * are distinct. Each step it yields is a slice point: the caller may give up its task there.
 * `scratch` is `keySortScratch`'s (with room for `order.length` doubles only, each range is one
 * native sort), or null past the slots a double has room for, where a comparator sorts.
 */
export function* sortKeySlotsInSlices(
  order: Int32Array,
  scratch: Float64Array | null,
  arena: Uint8Array,
  starts: Int32Array,
  ends: Int32Array,
): Generator<undefined, void, undefined> {
  const compare = (a: number, b: number): number =>
    compareBytes(arena, starts[a] ?? 0, ends[a] ?? 0, arena, starts[b] ?? 0, ends[b] ?? 0);
  if (scratch === null || order.length > SLOTS) {
    order.sort(compare);
    return;
  }
  // Ranges still to sort: from, to, and the bytes known equal in every key of them.
  const work = [0, order.length, 0];
  let visited = 0;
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
      if ((visited += to - from) >= SLICE) {
        visited = 0;
        yield;
      }
      continue;
    }
    let longer = false;
    for (let k = from; k < to; k++) {
      if (((k - from) & (SLICE - 1)) === SLICE - 1) yield;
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
    const sorted = yield* sortDoubles(scratch, from, to, order.length);
    let runFrom = from;
    let runKey = -1;
    for (let k = from; k < to; k++) {
      if (((k - from) & (SLICE - 1)) === SLICE - 1) yield;
      const packed = sorted[k] ?? 0;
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

/**
 * Sorts `scratch[from … to)`, its second half (from `half`) the merges' other side, and returns the
 * side that holds the result at the same positions.
 */
function* sortDoubles(
  scratch: Float64Array,
  from: number,
  to: number,
  half: number,
): Generator<undefined, Float64Array, undefined> {
  if (to - from <= NATIVE_SORT || scratch.length < 2 * half) {
    scratch.subarray(from, to).sort();
    yield;
    return scratch;
  }
  for (let at = from; at < to; at += NATIVE_SORT) {
    scratch.subarray(at, Math.min(at + NATIVE_SORT, to)).sort();
    yield;
  }
  let source = scratch.subarray(0, half),
    target = scratch.subarray(half, 2 * half);
  for (let width = NATIVE_SORT; width < to - from; width *= 2) {
    for (let start = from; start < to; start += 2 * width) {
      const middle = Math.min(start + width, to),
        end = Math.min(start + 2 * width, to);
      let left = start,
        right = middle;
      for (let out = start; out < end;) {
        const until = Math.min(end, out + SLICE);
        for (; out < until; out++) {
          const a = left < middle ? (source[left] ?? 0) : Infinity,
            b = right < end ? (source[right] ?? 0) : Infinity;
          if (a <= b) {
            target[out] = a;
            left++;
          } else {
            target[out] = b;
            right++;
          }
        }
        yield;
      }
    }
    [source, target] = [target, source];
  }
  return source;
}
