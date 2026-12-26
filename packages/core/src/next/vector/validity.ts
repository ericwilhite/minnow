/**
 * Validity bitmaps (bit set = valid) and selection vectors. Word-at-a-time where it matters;
 * nothing here allocates except the explicit `allocate*` functions.
 */
import type { Selection, Validity } from "./vector.js";

export function allocateValidity(capacity: number): Validity {
  return new Uint32Array((capacity + 31) >>> 5);
}

export function isValid(validity: Validity | null, row: number): boolean {
  return validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
}

export function setValid(validity: Validity, row: number, valid: boolean): void {
  const word = row >>> 5;
  const bit = 1 << (row & 31);
  validity[word] = valid ? (validity[word] ?? 0) | bit : (validity[word] ?? 0) & ~bit;
}

function popcount(word: number): number {
  let value = word - ((word >>> 1) & 0x5555_5555);
  value = (value & 0x3333_3333) + ((value >>> 2) & 0x3333_3333);
  return (Math.imul((value + (value >>> 4)) & 0x0f0f_0f0f, 0x0101_0101) >>> 24) & 0xff;
}

/** Valid slots among rows 0 … length. */
export function countValid(validity: Validity | null, length: number): number {
  if (validity === null) return length;
  const full = length >>> 5;
  let count = 0;
  for (let word = 0; word < full; word++) count += popcount(validity[word] ?? 0);
  const rest = length & 31;
  if (rest !== 0) count += popcount((validity[full] ?? 0) & ((1 << rest) - 1));
  return count;
}

export function allocateSelection(capacity: number): Selection {
  return { rows: new Uint16Array(capacity), count: 0 };
}
