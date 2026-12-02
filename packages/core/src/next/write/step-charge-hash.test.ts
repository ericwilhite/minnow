/**
 * `deltaKeys` buckets a step's keys by a hash of their values (step-charge.ts `valueHash`) and
 * compares within a bucket. #70 round 6: distinct f64 keys past 2^53 or near 0, and int64 keys a
 * multiple of 2^32 apart, shared one hash (it multiplied then truncated a float, or kept the low
 * 32 bits of an integer), so a 2,048-row step compared every pair (118 ms a call). Law: equal
 * keys hash equal (-0 and 0, every NaN), and distinct keys of every value family spread.
 */
import { expect, it } from "vitest";
import type { FlatVector } from "../vector/vector.js";
import { valueHash } from "./step-charge.js";

const f64 = (values: number[]) =>
  ({ layout: "f64", values: Float64Array.from(values) }) as unknown as FlatVector["data"];
const i64 = (values: number[]) =>
  ({
    layout: "int64",
    values: { repr: "safe", values: Float64Array.from(values) },
  }) as unknown as FlatVector["data"];
const big = (values: bigint[]) =>
  ({
    layout: "int64",
    values: { repr: "big", values: BigInt64Array.from(values) },
  }) as unknown as FlatVector["data"];

const spread = (data: FlatVector["data"], count: number) => {
  const hashes = new Set<number>();
  for (let k = 0; k < count; k++) hashes.add(valueHash(data, k) | 0);
  return hashes.size;
};

const keys = Array.from({ length: 2048 }, (_, k) => k + 1);

it("spreads distinct keys of every value family across hashes", () => {
  for (const [name, data] of [
    ["f64 spread", f64(keys.map((k) => k * 1.5))],
    ["f64 past 2^53", f64(keys.map((k) => k * 1e17))],
    ["f64 near 0", f64(keys.map((k) => k * 1e-12))],
    ["int64 spread", i64(keys)],
    ["int64 a multiple of 2^32", i64(keys.map((k) => k * 4294967296))],
    ["int64 (bigint) a multiple of 2^32", big(keys.map((k) => BigInt(k) << 32n))],
  ] as const)
    expect(spread(data, keys.length), name).toBeGreaterThanOrEqual(keys.length - 8);
});

it("hashes equal keys equal: -0 and 0, and every NaN", () => {
  const data = f64([0, -0, NaN, Number.NaN * 2]);
  expect(valueHash(data, 0)).toBe(valueHash(data, 1));
  expect(valueHash(data, 2)).toBe(valueHash(data, 3));
});
