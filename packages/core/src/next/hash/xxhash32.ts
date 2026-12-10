/**
 * xxHash32 (Yann Collet's XXH32, spec: https://github.com/Cyan4973/xxHash/blob/dev/doc/xxhash_spec.md).
 *
 * The one checksum of the new core: log frames, header slots, root slots, page references and
 * spill pages all use it. It is not a cryptographic hash and is never used as one.
 *
 * Contract: `xxHash32(bytes, seed, start, end)` equals the reference XXH32 of
 * `bytes.subarray(start, end)` with seed `seed >>> 0`, as an unsigned 32-bit integer, at any
 * alignment and any byteOffset, on any platform byte order.
 *
 * Reading (ruling R15.8): inputs of at least `WORD_READ_BYTES` read their 16-byte stripes a
 * 32-bit word at a time through one `DataView` (explicitly little-endian, unaligned reads are
 * fine); shorter ones read bytes, because creating the view costs more than it saves there
 * (measured: the two meet near 256 bytes; words are ~2.5× faster from 4 KiB). The tail (< 16
 * bytes) always reads bytes. No state is kept between calls, so no buffer outlives its holder.
 */

const PRIME1 = 0x9e3779b1;
const PRIME2 = 0x85ebca77;
const PRIME3 = 0xc2b2ae3d;
const PRIME4 = 0x27d4eb2f;
const PRIME5 = 0x165667b1;

function read32(bytes: Uint8Array, index: number): number {
  return (
    (bytes[index] ?? 0) |
    ((bytes[index + 1] ?? 0) << 8) |
    ((bytes[index + 2] ?? 0) << 16) |
    ((bytes[index + 3] ?? 0) << 24)
  );
}

/** Inputs this long read words (scripts/xxhash-bench.mts picks it; see the contract above). */
export const WORD_READ_BYTES = 256;

function round(accumulator: number, lane: number): number {
  const sum = (accumulator + Math.imul(lane, PRIME2)) | 0;
  return Math.imul((sum << 13) | (sum >>> 19), PRIME1);
}

/** Short ordered keys dominate the 1M write-load profile. Keep dispatch and short kernels
 * separately inlinable; the large stripe routine below retains the reference algorithm.
 * Five bytes is the common ordered INT key: one word and one byte, with no tail loops. */
export function xxHash32(bytes: Uint8Array, seed = 0, start = 0, end = bytes.length): number {
  if (start < 0 || end > bytes.length || start > end)
    throw new RangeError("xxHash32 range is outside the input");
  seed >>>= 0;
  const length = end - start;
  if (length === 5) return hashFive(bytes, seed, start);
  return length < 16 ? hashShort(bytes, seed, start, end) : hashGeneral(bytes, seed, start, end);
}

function hashFive(bytes: Uint8Array, seed: number, start: number): number {
  let hash = (seed + PRIME5 + 5) | 0;
  hash = (hash + Math.imul(read32(bytes, start), PRIME3)) | 0;
  hash = Math.imul((hash << 17) | (hash >>> 15), PRIME4);
  hash = (hash + Math.imul(bytes[start + 4] ?? 0, PRIME5)) | 0;
  hash = Math.imul((hash << 11) | (hash >>> 21), PRIME1);
  hash ^= hash >>> 15;
  hash = Math.imul(hash, PRIME2);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, PRIME3);
  hash ^= hash >>> 16;
  return hash >>> 0;
}

function hashShort(bytes: Uint8Array, seed: number, start: number, end: number): number {
  let hash = (seed + PRIME5) | 0;
  hash = (hash + (end - start)) | 0;
  let index = start;
  while (index + 4 <= end) {
    hash = (hash + Math.imul(read32(bytes, index), PRIME3)) | 0;
    hash = Math.imul((hash << 17) | (hash >>> 15), PRIME4);
    index += 4;
  }
  while (index < end) {
    hash = (hash + Math.imul(bytes[index] ?? 0, PRIME5)) | 0;
    hash = Math.imul((hash << 11) | (hash >>> 21), PRIME1);
    index += 1;
  }
  hash ^= hash >>> 15;
  hash = Math.imul(hash, PRIME2);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, PRIME3);
  hash ^= hash >>> 16;
  return hash >>> 0;
}

function hashGeneral(bytes: Uint8Array, seed: number, start: number, end: number): number {
  const length = end - start;
  let index = start;
  let hash: number;
  if (length >= 16) {
    let v1 = (seed + PRIME1 + PRIME2) | 0;
    let v2 = (seed + PRIME2) | 0;
    let v3 = seed | 0;
    let v4 = (seed - PRIME1) | 0;
    const limit = end - 16;
    if (length >= WORD_READ_BYTES) {
      const view = new DataView(bytes.buffer, bytes.byteOffset + start, length);
      const stripes = length - 16;
      let at = 0;
      // Keep the bulk stripe rounds explicit. Mixed native-header training can make V8
      // spend its inlining budget on the short byte path and leave round() calls here.
      // scripts/fts-checksum-component.mts reproduces that cliff after real native setup.
      for (; at <= stripes; at += 16) {
        v1 = (v1 + Math.imul(view.getInt32(at, true), PRIME2)) | 0;
        v1 = Math.imul((v1 << 13) | (v1 >>> 19), PRIME1);
        v2 = (v2 + Math.imul(view.getInt32(at + 4, true), PRIME2)) | 0;
        v2 = Math.imul((v2 << 13) | (v2 >>> 19), PRIME1);
        v3 = (v3 + Math.imul(view.getInt32(at + 8, true), PRIME2)) | 0;
        v3 = Math.imul((v3 << 13) | (v3 >>> 19), PRIME1);
        v4 = (v4 + Math.imul(view.getInt32(at + 12, true), PRIME2)) | 0;
        v4 = Math.imul((v4 << 13) | (v4 >>> 19), PRIME1);
      }
      index = start + at;
    } else
      while (index <= limit) {
        v1 = round(v1, read32(bytes, index));
        v2 = round(v2, read32(bytes, index + 4));
        v3 = round(v3, read32(bytes, index + 8));
        v4 = round(v4, read32(bytes, index + 12));
        index += 16;
      }
    hash =
      (((v1 << 1) | (v1 >>> 31)) +
        ((v2 << 7) | (v2 >>> 25)) +
        ((v3 << 12) | (v3 >>> 20)) +
        ((v4 << 18) | (v4 >>> 14))) |
      0;
  } else {
    hash = (seed + PRIME5) | 0;
  }
  // XXH32 adds the total length modulo 2^32.
  hash = (hash + length) | 0;
  while (index + 4 <= end) {
    hash = (hash + Math.imul(read32(bytes, index), PRIME3)) | 0;
    hash = Math.imul((hash << 17) | (hash >>> 15), PRIME4);
    index += 4;
  }
  while (index < end) {
    hash = (hash + Math.imul(bytes[index] ?? 0, PRIME5)) | 0;
    hash = Math.imul((hash << 11) | (hash >>> 21), PRIME1);
    index += 1;
  }
  hash ^= hash >>> 15;
  hash = Math.imul(hash, PRIME2);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, PRIME3);
  hash ^= hash >>> 16;
  return hash >>> 0;
}

/**
 * XXH32 using a caller's existing byte view. Equal to xxHash32 over the view's bytes
 * at integer [start,end) offsets. No view is allocated or retained. Group-key batches
 * already have this view for comparisons, so short keys can use word reads too.
 * The ordinary checksum entry point and its allocation threshold remain unchanged.
 */
export function xxHash32View(view: DataView, seed = 0, start = 0, end = view.byteLength): number {
  if (start < 0 || end > view.byteLength || start > end)
    throw new RangeError("xxHash32 range is outside the input");
  seed >>>= 0;
  const length = end - start;
  let index = start;
  let hash: number;
  if (length >= 16) {
    let v1 = (seed + PRIME1 + PRIME2) | 0;
    let v2 = (seed + PRIME2) | 0;
    let v3 = seed | 0;
    let v4 = (seed - PRIME1) | 0;
    const limit = end - 16;
    while (index <= limit) {
      v1 = (v1 + Math.imul(view.getInt32(index, true), PRIME2)) | 0;
      v1 = Math.imul((v1 << 13) | (v1 >>> 19), PRIME1);
      v2 = (v2 + Math.imul(view.getInt32(index + 4, true), PRIME2)) | 0;
      v2 = Math.imul((v2 << 13) | (v2 >>> 19), PRIME1);
      v3 = (v3 + Math.imul(view.getInt32(index + 8, true), PRIME2)) | 0;
      v3 = Math.imul((v3 << 13) | (v3 >>> 19), PRIME1);
      v4 = (v4 + Math.imul(view.getInt32(index + 12, true), PRIME2)) | 0;
      v4 = Math.imul((v4 << 13) | (v4 >>> 19), PRIME1);
      index += 16;
    }
    hash =
      (((v1 << 1) | (v1 >>> 31)) +
        ((v2 << 7) | (v2 >>> 25)) +
        ((v3 << 12) | (v3 >>> 20)) +
        ((v4 << 18) | (v4 >>> 14))) |
      0;
  } else hash = (seed + PRIME5) | 0;
  hash = (hash + length) | 0;
  while (index + 4 <= end) {
    hash = (hash + Math.imul(view.getInt32(index, true), PRIME3)) | 0;
    hash = Math.imul((hash << 17) | (hash >>> 15), PRIME4);
    index += 4;
  }
  while (index < end) {
    hash = (hash + Math.imul(view.getUint8(index), PRIME5)) | 0;
    hash = Math.imul((hash << 11) | (hash >>> 21), PRIME1);
    index++;
  }
  hash ^= hash >>> 15;
  hash = Math.imul(hash, PRIME2);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, PRIME3);
  hash ^= hash >>> 16;
  return hash >>> 0;
}

/**
 * XXH32 over input given in pieces (the spec's streaming form): `update` any number of ranges,
 * then `digest`, equal to `xxHash32` of their concatenation with the same seed. Hashing a large
 * value in bounded steps (the join's key work, R23.2) keeps four lanes and up to 15 buffered
 * bytes between steps.
 */
export class XxHash32Stream {
  #v1: number;
  #v2: number;
  #v3: number;
  #v4: number;
  readonly #seed: number;
  #length = 0;
  readonly #tail = new Uint8Array(16);
  #tailLength = 0;

  constructor(seed = 0) {
    // The seed is taken as `seed >>> 0`, exactly as `xxHash32` takes it (its contract above).
    this.#seed = seed >>> 0;
    this.#v1 = (this.#seed + PRIME1 + PRIME2) | 0;
    this.#v2 = (this.#seed + PRIME2) | 0;
    this.#v3 = this.#seed | 0;
    this.#v4 = (this.#seed - PRIME1) | 0;
  }

  update(bytes: Uint8Array, start = 0, end = bytes.length): this {
    if (start < 0 || end > bytes.length || start > end)
      throw new RangeError("xxHash32 range is outside the input");
    this.#length += end - start;
    let index = start;
    // Fill a pending stripe first.
    if (this.#tailLength > 0) {
      const take = Math.min(16 - this.#tailLength, end - index);
      this.#tail.set(bytes.subarray(index, index + take), this.#tailLength);
      this.#tailLength += take;
      index += take;
      if (this.#tailLength < 16) return this;
      this.#stripe(this.#tail, 0);
      this.#tailLength = 0;
    }
    const limit = end - 16;
    while (index <= limit) {
      this.#stripe(bytes, index);
      index += 16;
    }
    if (index < end) {
      this.#tail.set(bytes.subarray(index, end), 0);
      this.#tailLength = end - index;
    }
    return this;
  }

  #stripe(bytes: Uint8Array, index: number): void {
    this.#v1 = round(this.#v1, read32(bytes, index));
    this.#v2 = round(this.#v2, read32(bytes, index + 4));
    this.#v3 = round(this.#v3, read32(bytes, index + 8));
    this.#v4 = round(this.#v4, read32(bytes, index + 12));
  }

  /** The hash of everything given so far (the stream may continue afterwards). */
  digest(): number {
    let hash =
      this.#length >= 16
        ? (((this.#v1 << 1) | (this.#v1 >>> 31)) +
            ((this.#v2 << 7) | (this.#v2 >>> 25)) +
            ((this.#v3 << 12) | (this.#v3 >>> 20)) +
            ((this.#v4 << 18) | (this.#v4 >>> 14))) |
          0
        : (this.#seed + PRIME5) | 0;
    hash = (hash + this.#length) | 0;
    const tail = this.#tail;
    let index = 0;
    const end = this.#tailLength;
    while (index + 4 <= end) {
      hash = (hash + Math.imul(read32(tail, index), PRIME3)) | 0;
      hash = Math.imul((hash << 17) | (hash >>> 15), PRIME4);
      index += 4;
    }
    while (index < end) {
      hash = (hash + Math.imul(tail[index] ?? 0, PRIME5)) | 0;
      hash = Math.imul((hash << 11) | (hash >>> 21), PRIME1);
      index += 1;
    }
    hash ^= hash >>> 15;
    hash = Math.imul(hash, PRIME2);
    hash ^= hash >>> 13;
    hash = Math.imul(hash, PRIME3);
    hash ^= hash >>> 16;
    return hash >>> 0;
  }
}
