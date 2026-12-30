/** MD5 (RFC 1321) of raw UTF-8 or BYTEA bytes, written as 32 hexadecimal digits. */
const SHIFTS = Uint8Array.of(7, 12, 17, 22, 5, 9, 14, 20, 4, 11, 16, 23, 6, 10, 15, 21);
const ADDED = Int32Array.from(
  { length: 64 },
  (_, k) => Math.floor(Math.abs(Math.sin(k + 1)) * 0x1_0000_0000) | 0,
);
/** Scratch of one call; nothing survives it. */
const words = new Int32Array(16),
  state = new Int32Array(4);

function block(): void {
  let a = state[0] ?? 0,
    b = state[1] ?? 0,
    c = state[2] ?? 0,
    d = state[3] ?? 0;
  const [a0, b0, c0, d0] = [a, b, c, d];
  for (let round = 0; round < 4; round++) {
    for (let k = 16 * round; k < 16 * round + 16; k++) {
      let mixed: number, word: number;
      if (round === 0) {
        mixed = (b & c) | (~b & d);
        word = k;
      } else if (round === 1) {
        mixed = (d & b) | (~d & c);
        word = 5 * k + 1;
      } else if (round === 2) {
        mixed = b ^ c ^ d;
        word = 3 * k + 5;
      } else {
        mixed = c ^ (b | ~d);
        word = 7 * k;
      }
      const shift = SHIFTS[4 * round + (k & 3)] ?? 0,
        sum = (((a + mixed) | 0) + (((ADDED[k] ?? 0) + (words[word & 15] ?? 0)) | 0)) | 0;
      a = d;
      d = c;
      c = b;
      b = (b + ((sum << shift) | (sum >>> (32 - shift)))) | 0;
    }
  }
  state[0] = a0 + a;
  state[1] = b0 + b;
  state[2] = c0 + c;
  state[3] = d0 + d;
}

/** The digest of `bytes[start … end)` at `out[at … at + 32)`; the position after it. */
export function md5Into(
  bytes: Uint8Array,
  start: number,
  end: number,
  out: Uint8Array,
  at: number,
): number {
  state[0] = 0x67452301;
  state[1] = 0xefcdab89;
  state[2] = 0x98badcfe;
  state[3] = 0x10325476;
  const length = end - start,
    // The bytes, a 0x80, zeros, and the length in bits as 64 bits.
    padded = ((length + 8) >> 6) * 64 + 64;
  for (let from = 0; from < padded; from += 64) {
    if (from + 64 <= length)
      for (let k = 0, p = start + from; k < 16; k++, p += 4)
        words[k] =
          (bytes[p] ?? 0) |
          ((bytes[p + 1] ?? 0) << 8) |
          ((bytes[p + 2] ?? 0) << 16) |
          ((bytes[p + 3] ?? 0) << 24);
    else {
      words.fill(0);
      for (let k = Math.max(0, from); k < length; k++)
        words[(k - from) >> 2] =
          (words[(k - from) >> 2] ?? 0) | ((bytes[start + k] ?? 0) << (8 * (k & 3)));
      if (length >= from)
        words[(length - from) >> 2] =
          (words[(length - from) >> 2] ?? 0) | (0x80 << (8 * (length & 3)));
      if (from + 64 === padded) {
        words[14] = length << 3;
        words[15] = length >>> 29;
      }
    }
    block();
  }
  for (let k = 0; k < 16; k++) {
    const byte = ((state[k >> 2] ?? 0) >>> (8 * (k & 3))) & 255,
      high = byte >> 4,
      low = byte & 15;
    out[at++] = high < 10 ? 48 + high : 87 + high;
    out[at++] = low < 10 ? 48 + low : 87 + low;
  }
  return at;
}
