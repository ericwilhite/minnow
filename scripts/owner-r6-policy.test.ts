import { expect, it } from "vitest";
import { QuietHost, maxBaselineLoad1ForCpus, maxLoad1ForCpus } from "./owner-r6-policy.js";

it("refuses absent, invalid or oversubscribed load evidence, without rounding", () => {
  for (const history of [
    [],
    [[]],
    [[NaN]],
    [[Infinity]],
    [[-1]],
    [[1.0000001]],
    [[0.2], [2], [0.1]],
    [[1], [1.1]],
  ]) {
    const host = new QuietHost();
    for (const sample of history) host.observe(sample);
    expect(() => host.assertQuiet()).toThrow("report refused");
  }
});

it("admits a measured quiet history including the exact boundary", () => {
  const host = new QuietHost();
  for (const load of [0, 0.2, 1, 0.9]) host.observe([load, 10, 20]);
  expect(() => host.assertQuiet()).not.toThrow();
  expect(host.samples).toHaveLength(4);
});

it("scales quiet-host baseline and in-flight load bounds cleanly by CPU count without rounding", () => {
  expect(maxBaselineLoad1ForCpus(1)).toBe(1);
  expect(maxLoad1ForCpus(1)).toBe(1);
  expect(maxBaselineLoad1ForCpus(2)).toBe(1);
  expect(maxLoad1ForCpus(2)).toBe(4);
  expect(maxBaselineLoad1ForCpus(12)).toBe(6);
  expect(maxLoad1ForCpus(12)).toBe(9);

  for (const cpus of [1, 2, 4, 12]) {
    const host = new QuietHost(cpus);
    expect(() => host.assertBaselineQuiet([host.maxBaselineLoad1, 0, 0])).not.toThrow();
    expect(() => host.assertBaselineQuiet([host.maxBaselineLoad1 + 1e-7, 0, 0])).toThrow(
      "report refused",
    );
    host.observe([host.maxLoad1, 0, 0]);
    expect(() => host.assertQuiet()).not.toThrow();
    host.observe([host.maxLoad1 + 1e-7, 0, 0]);
    expect(() => host.assertQuiet()).toThrow("report refused");
  }
});
