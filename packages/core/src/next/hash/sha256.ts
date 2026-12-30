/** SHA-256 (FIPS 180-4) of bytes in memory, synchronous: Web Crypto's digest is a Promise. */
const ROUND = new Uint32Array(64);
const INITIAL = new Uint32Array(8);
{
  let found = 0;
  const fraction = (value: number): number => ((value - Math.floor(value)) * 0x1_0000_0000) >>> 0;
  for (let candidate = 2; found < 64; candidate++) {
    let prime = true;
    for (let factor = 2; factor * factor <= candidate; factor++)
      if (candidate % factor === 0) {
        prime = false;
        break;
      }
    if (!prime) continue;
    if (found < 8) INITIAL[found] = fraction(Math.sqrt(candidate));
    ROUND[found++] = fraction(Math.cbrt(candidate));
  }
}

const rotate = (word: number, by: number): number => (word >>> by) | (word << (32 - by));

export function sha256(input: Uint8Array): Uint8Array {
  const blocks = Math.ceil((input.length + 9) / 64);
  const padded = new Uint8Array(blocks * 64);
  padded.set(input);
  padded[input.length] = 0x80;
  const view = new DataView(padded.buffer);
  view.setUint32(padded.length - 8, Math.floor(input.length / 0x2000_0000));
  view.setUint32(padded.length - 4, input.length << 3);
  const state = INITIAL.slice();
  const words = new Uint32Array(64);
  for (let block = 0; block < blocks; block++) {
    for (let k = 0; k < 16; k++) words[k] = view.getUint32(block * 64 + k * 4);
    for (let k = 16; k < 64; k++) {
      const early = words[k - 15] ?? 0;
      const late = words[k - 2] ?? 0;
      words[k] =
        (words[k - 16] ?? 0) +
        (rotate(early, 7) ^ rotate(early, 18) ^ (early >>> 3)) +
        (words[k - 7] ?? 0) +
        (rotate(late, 17) ^ rotate(late, 19) ^ (late >>> 10));
    }
    let [a = 0, b = 0, c = 0, d = 0, e = 0, f = 0, g = 0, h = 0] = state;
    for (let k = 0; k < 64; k++) {
      const first =
        (h +
          (rotate(e, 6) ^ rotate(e, 11) ^ rotate(e, 25)) +
          ((e & f) ^ (~e & g)) +
          (ROUND[k] ?? 0) +
          (words[k] ?? 0)) |
        0;
      const second =
        ((rotate(a, 2) ^ rotate(a, 13) ^ rotate(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))) | 0;
      h = g;
      g = f;
      f = e;
      e = (d + first) | 0;
      d = c;
      c = b;
      b = a;
      a = (first + second) | 0;
    }
    for (const [k, value] of [a, b, c, d, e, f, g, h].entries()) state[k] = (state[k] ?? 0) + value;
  }
  const digest = new Uint8Array(32);
  const out = new DataView(digest.buffer);
  for (let k = 0; k < 8; k++) out.setUint32(k * 4, state[k] ?? 0);
  return digest;
}
