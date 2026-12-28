/**
 * What the owner keeps of the last result it sent to a live query: 128 bits of it, not the result.
 *
 * Two equal fingerprints mean the same columns and the same encoded frames, so the query's
 * subscriber has nothing to hear. Different ones do not prove a change (one value can be encoded
 * in two ways): the page compares the values (`sameLiveResult`, live/equal.ts) before it tells
 * anyone. The hash is MurmurHash3's 128-bit form for 32-bit machines. It never leaves the owner.
 */
import type { FramePayload } from "../owner/frame.js";
import type { WireColumnMeta } from "../owner/protocol.js";

export type LiveFingerprint = readonly [number, number, number, number];

const FLOAT = new Float64Array(1);
const WORDS = new Uint32Array(FLOAT.buffer);

/** One tag per kind of value, so that values of two kinds never read as one another. */
enum Tag {
  Undefined = 1,
  Null,
  Boolean,
  Number,
  NaN,
  BigInt,
  String,
  View,
  Array,
  Object,
}

function finish(h: number): number {
  h = Math.imul(h ^ (h >>> 16), 0x85ebca6b);
  h = Math.imul(h ^ (h >>> 13), 0xc2b2ae35);
  return (h ^ (h >>> 16)) >>> 0;
}

class Hasher {
  #a = 0x811c9dc5 | 0;
  #b = 0x9e3779b9 | 0;
  #c = 0x243f6a88 | 0;
  #d = 0xb7e15162 | 0;
  #blocks = 0;

  #block(k1: number, k2: number, k3: number, k4: number): void {
    let a = this.#a,
      b = this.#b,
      c = this.#c,
      d = this.#d;
    k1 = Math.imul(k1, 0x239b961b);
    a ^= Math.imul((k1 << 15) | (k1 >>> 17), 0xab0e9789);
    a = (Math.imul(((a << 19) | (a >>> 13)) + b, 5) + 0x561ccd1b) | 0;
    k2 = Math.imul(k2, 0xab0e9789);
    b ^= Math.imul((k2 << 16) | (k2 >>> 16), 0x38b34ae5);
    b = (Math.imul(((b << 17) | (b >>> 15)) + c, 5) + 0x0bcaa747) | 0;
    k3 = Math.imul(k3, 0x38b34ae5);
    c ^= Math.imul((k3 << 17) | (k3 >>> 15), 0xa1e38b93);
    c = (Math.imul(((c << 15) | (c >>> 17)) + d, 5) + 0x96cd1c35) | 0;
    k4 = Math.imul(k4, 0xa1e38b93);
    d ^= Math.imul((k4 << 18) | (k4 >>> 14), 0x239b961b);
    d = (Math.imul(((d << 13) | (d >>> 19)) + a, 5) + 0x32ac3b17) | 0;
    this.#a = a;
    this.#b = b;
    this.#c = c;
    this.#d = d;
    this.#blocks++;
  }

  #string(tag: Tag, value: string): void {
    const length = value.length;
    this.#block(tag, length, 0, 0);
    // Past the end `charCodeAt` is NaN, which counts as 0; the length says where the text ends.
    const pair = (at: number) => value.charCodeAt(at) | (value.charCodeAt(at + 1) << 16);
    for (let i = 0; i < length; i += 8) this.#block(pair(i), pair(i + 2), pair(i + 4), pair(i + 6));
  }

  #bytes(value: ArrayBufferView): void {
    const length = value.byteLength;
    this.#block(Tag.View, length, 0, 0);
    let at = 0;
    if (value.byteOffset % 4 === 0) {
      const words = new Int32Array(value.buffer, value.byteOffset, length >>> 2);
      const whole = words.length & ~3;
      for (let i = 0; i < whole; i += 4)
        this.#block(words[i] ?? 0, words[i + 1] ?? 0, words[i + 2] ?? 0, words[i + 3] ?? 0);
      at = whole * 4;
    }
    const bytes = new Uint8Array(value.buffer, value.byteOffset, length);
    const word = (i: number) =>
      (bytes[i] ?? 0) |
      ((bytes[i + 1] ?? 0) << 8) |
      ((bytes[i + 2] ?? 0) << 16) |
      ((bytes[i + 3] ?? 0) << 24);
    for (; at < length; at += 16) this.#block(word(at), word(at + 4), word(at + 8), word(at + 12));
  }

  value(value: unknown): void {
    if (value === undefined) this.#block(Tag.Undefined, 0, 0, 0);
    else if (value === null) this.#block(Tag.Null, 0, 0, 0);
    else if (typeof value === "boolean") this.#block(Tag.Boolean, Number(value), 0, 0);
    else if (typeof value === "number") {
      // Every NaN is one value; 0 and -0 are two.
      if (Number.isNaN(value)) return this.#block(Tag.NaN, 0, 0, 0);
      FLOAT[0] = value;
      this.#block(Tag.Number, WORDS[0] ?? 0, WORDS[1] ?? 0, 0);
    } else if (typeof value === "bigint") this.#string(Tag.BigInt, value.toString(16));
    else if (typeof value === "string") this.#string(Tag.String, value);
    else if (ArrayBuffer.isView(value)) {
      this.#string(Tag.String, value.constructor.name);
      this.#bytes(value);
    } else if (Array.isArray(value)) {
      this.#block(Tag.Array, value.length, 0, 0);
      for (const item of value) this.value(item);
    } else {
      const keys = Object.keys(value);
      this.#block(Tag.Object, keys.length, 0, 0);
      for (const key of keys) {
        this.#string(Tag.String, key);
        this.value(Reflect.get(value, key));
      }
    }
  }

  digest(): LiveFingerprint {
    let a = this.#a ^ this.#blocks,
      b = this.#b ^ this.#blocks,
      c = this.#c ^ this.#blocks,
      d = this.#d ^ this.#blocks;
    a = (a + b + c + d) | 0;
    b = (b + a) | 0;
    c = (c + a) | 0;
    d = (d + a) | 0;
    a = finish(a);
    b = finish(b);
    c = finish(c);
    d = finish(d);
    a = (a + b + c + d) >>> 0;
    return [a, (b + a) >>> 0, (c + a) >>> 0, (d + a) >>> 0];
  }
}

/** Hashes a result frame by frame, each in the turn that takes it over. */
export class LiveFingerprinter {
  readonly #hasher = new Hasher();
  constructor(columns: readonly WireColumnMeta[]) {
    this.#hasher.value(columns);
  }
  add(frame: FramePayload): void {
    this.#hasher.value(frame);
  }
  digest(): LiveFingerprint {
    return this.#hasher.digest();
  }
}

export function sameFingerprint(left: LiveFingerprint | null, right: LiveFingerprint): boolean {
  return left !== null && right.every((word, i) => word === left[i]);
}
