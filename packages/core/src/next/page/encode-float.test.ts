/**
 * Unit tests for `encodeFloatPage` / `encodeScaledFloat` fast paths, 64-row prefix early-exit,
 * fallback correctness, and bit-identical round-trip decoding.
 */
import { describe, expect, it } from "vitest";
import { PageEncoding } from "../format/manifest.js";
import type { FlatVector } from "../vector/vector.js";
import { decodeRange, parsePage } from "./decode.js";
import { encodeFloatPage, PageScratch } from "./encode.js";
import { ValueTag } from "./format.js";
import { DistinctSketch, hashFloat } from "./sketch.js";

function decodeF64(
  bytes: Uint8Array,
  encoded: ReturnType<typeof encodeFloatPage>,
): { values: Float64Array; validity: Uint32Array | null } {
  const copy = bytes.slice();
  const entry = {
    ...encoded,
    firstRow: 0,
    offset: 0,
    length: copy.length,
    checksum: 0,
  };
  const view = parsePage(copy, entry, ValueTag.f64);
  const out = new Float64Array(encoded.rowCount);
  const validity = encoded.nullCount > 0 ? new Uint32Array(Math.ceil(encoded.rowCount / 32)) : null;
  const target: FlatVector = {
    form: "flat",
    type: { kind: "float64" },
    length: encoded.rowCount,
    validity,
    data: { layout: "f64", values: out },
  };
  decodeRange(view, 0, encoded.rowCount, target, 0);
  return { values: out, validity };
}

describe("encodeFloatPage and encodeScaledFloat fast paths", () => {
  it("exits early to plain encoding on non-decimal float64 pages and preserves all 64-bit patterns", () => {
    const n = 2048;
    const values = new Float64Array(n);
    for (let i = 0; i < n; i++) {
      values[i] = Math.sin(i * 0.1234567 + 0.5) * 1e6;
    }
    values[10] = -0;
    values[11] = Number.NaN;
    values[12] = Number.POSITIVE_INFINITY;
    values[13] = Number.MIN_VALUE;

    const sketch = new DistinctSketch();
    const expectedSketch = new DistinctSketch();
    for (let i = 0; i < n; i++) expectedSketch.add(hashFloat(values[i] ?? 0));

    const encoded = encodeFloatPage(values, null, n, sketch, new PageScratch());
    expect(encoded.encoding).toBe(PageEncoding.plain);
    expect(sketch.registers).toEqual(expectedSketch.registers);

    const decoded = decodeF64(encoded.bytes, encoded);
    expect(new BigUint64Array(decoded.values.buffer)).toEqual(new BigUint64Array(values.buffer));
  });

  it("handles integer (exponent=0) and currency (exponent=2) fast paths with exact stats and sketch", () => {
    const n = 2048;
    const ints = Float64Array.from({ length: n }, (_, i) => 1000 + (i % 500));
    const money = Float64Array.from(
      { length: n },
      (_, i) => Math.round((10 + (i % 1000) * 0.37) * 100) / 100,
    );

    for (const [label, values, expectedExp] of [
      ["integers", ints, 0],
      ["currency", money, 2],
    ] as const) {
      const sketch = new DistinctSketch();
      const expectedSketch = new DistinctSketch();
      for (let i = 0; i < n; i++) expectedSketch.add(hashFloat(values[i] ?? 0));

      const encoded = encodeFloatPage(values, null, n, sketch, new PageScratch());
      expect(encoded.encoding, label).toBe(PageEncoding.scaledFloat);
      // aux word in header stores exponent
      const aux = new Uint32Array(encoded.bytes.buffer, encoded.bytes.byteOffset + 8, 1)[0];
      expect(aux, label).toBe(expectedExp);
      expect(sketch.registers, label).toEqual(expectedSketch.registers);

      const decoded = decodeF64(encoded.bytes, encoded);
      expect(new BigUint64Array(decoded.values.buffer), label).toEqual(
        new BigUint64Array(values.buffer),
      );
    }
  });

  it("falls back accurately when a late row breaks the speculative prefix exponent", () => {
    const n = 1024;
    // First 64 rows are integers, row 100 is -0, rest are integers -> still scaledFloat with 1 patch.
    const lateNegZero = Float64Array.from({ length: n }, (_, i) => (i === 100 ? -0 : i % 200));
    const enc1 = encodeFloatPage(lateNegZero, null, n, new DistinctSketch(), new PageScratch());
    expect(enc1.encoding).toBe(PageEncoding.scaledFloat);
    const dec1 = decodeF64(enc1.bytes, enc1);
    expect(new BigUint64Array(dec1.values.buffer)).toEqual(new BigUint64Array(lateNegZero.buffer));

    // Row 0 has exponent 2, remaining 1023 rows have exponent 1 -> smallest valid exponent is 1 (1 patch <= 64).
    const rareExp2 = Float64Array.from({ length: n }, (_, i) =>
      i === 0 ? 1.25 : ((i % 200) * 10 + 1) / 10,
    );
    const enc2 = encodeFloatPage(rareExp2, null, n, new DistinctSketch(), new PageScratch());
    expect(enc2.encoding).toBe(PageEncoding.scaledFloat);
    const aux2 = new Uint32Array(enc2.bytes.buffer, enc2.bytes.byteOffset + 8, 1)[0];
    expect(aux2).toBe(1);
    const dec2 = decodeF64(enc2.bytes, enc2);
    expect(new BigUint64Array(dec2.values.buffer)).toEqual(new BigUint64Array(rareExp2.buffer));

    // Nullable non-decimal page exits early to plain and preserves validity + bits.
    const nullable = new Float64Array(n);
    const validity = new Uint32Array(Math.ceil(n / 32));
    for (let i = 0; i < n; i++) {
      nullable[i] = Math.cos(i * 0.777777) * 1e5;
      if (i % 4 !== 0) validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
    }
    const enc3 = encodeFloatPage(nullable, validity, n, new DistinctSketch(), new PageScratch());
    expect(enc3.encoding).toBe(PageEncoding.plain);
    const dec3 = decodeF64(enc3.bytes, enc3);
    for (let i = 0; i < n; i++) {
      const isValid = (((dec3.validity?.[i >>> 5] ?? 0) >>> (i & 31)) & 1) === 1;
      expect(isValid).toBe(i % 4 !== 0);
      if (isValid) expect(Object.is(dec3.values[i], nullable[i])).toBe(true);
    }
  });
});
