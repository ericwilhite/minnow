import { describe, expect, it } from "vitest";
import type { TestSpecification, Vitest } from "vitest/node";
import { assignParts, defaultWeight, measuredPeaks, parsePart } from "./test-parts.mjs";
import DurationSequencer, { durations, safeBesideCampaigns } from "./test-shards.ts";

/** A small deterministic generator, so a failure names its case without a seed table. */
function lcg(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (Math.imul(state, 1_664_525) + 1_013_904_223) >>> 0;
    return state / 2 ** 32;
  };
}

function caseFor(seed: number) {
  const random = lcg(seed);
  const n = 1 + Math.floor(random() * 300);
  const keys = Array.from({ length: n }, (_, i) => `file-${String(i)}-${String(seed)}.test.ts`);
  // Mostly fast files and a few very slow ones, the shape of the real suite.
  const weights = keys.map(() => (random() < 0.05 ? random() * 900_000 : random() * 5_000));
  const count = 1 + Math.floor(random() * 16);
  return { keys, weights, count, random };
}

describe("test parts", () => {
  it("puts every file in exactly one part, for any file list and part count", () => {
    for (let seed = 1; seed <= 400; seed++) {
      const { keys, weights, count } = caseFor(seed);
      const parts = assignParts(keys, weights, count);
      expect(parts).toHaveLength(keys.length);
      for (const part of parts) {
        expect(Number.isInteger(part)).toBe(true);
        expect(part).toBeGreaterThanOrEqual(0);
        expect(part).toBeLessThan(count);
      }
    }
  });

  it("assigns the same parts whatever order the files arrive in", () => {
    for (let seed = 1; seed <= 200; seed++) {
      const { keys, weights, count, random } = caseFor(seed);
      const reference = new Map(
        assignParts(keys, weights, count).map((part, i) => [keys[i], part] as const),
      );
      const order = keys
        .map((key, i) => ({ key, weight: weights[i] ?? 0, at: random() }))
        .sort((a, b) => a.at - b.at);
      const shuffled = assignParts(
        order.map((file) => file.key),
        order.map((file) => file.weight),
        count,
      );
      shuffled.forEach((part, j) => {
        expect(part).toBe(reference.get(order[j]?.key ?? ""));
      });
    }
  });

  it("keeps every part within one file's weight of an even share", () => {
    // Longest-first greedy: a part only receives a file while it is the least loaded, so no part
    // ends more than the largest single weight above the average.
    for (let seed = 1; seed <= 400; seed++) {
      const { keys, weights, count } = caseFor(seed);
      const reserved = Array.from({ length: count }, (_, p) => (p === 0 ? (weights[0] ?? 0) : 0));
      const parts = assignParts(keys, weights, count, reserved);
      const load = [...reserved];
      parts.forEach((part, i) => (load[part] = (load[part] ?? 0) + (weights[i] ?? 0)));
      const total = load.reduce((a, b) => a + b, 0);
      const largest = Math.max(...weights, ...reserved);
      for (const sum of load) expect(sum).toBeLessThanOrEqual(total / count + largest + 1e-6);
    }
  });

  it("keeps unsafe files out of every part holding a marked file", () => {
    // The replay campaigns' shape: a few marked files near a quarter of an hour, then everything.
    let checked = 0;
    for (let seed = 1; seed <= 400; seed++) {
      const { keys, weights, count, random } = caseFor(seed);
      const marked = keys.map(() => random() < 0.03);
      marked.forEach((m, i) => {
        if (m) weights[i] = 600_000 + random() * 600_000;
      });
      // Unsafe has nothing to do with weight: a light file can sit near its own limit.
      const unsafe = keys.map(() => random() < 0.1);
      const parts = assignParts(keys, weights, count, [], { marked, unsafe });
      const markedParts = new Set(parts.filter((_, i) => marked[i]));
      if (count > 1)
        parts.forEach((part, i) => {
          if (!marked[i] && unsafe[i]) {
            expect(markedParts.has(part), `seed ${String(seed)}: ${keys[i] ?? ""}`).toBe(false);
            checked++;
          }
        });
      // Every file still in exactly one part, and the split the same in any order.
      expect(parts).toHaveLength(keys.length);
      const order = keys.map((_, i) => i).reverse();
      const reversed = assignParts(
        order.map((i) => keys[i] ?? ""),
        order.map((i) => weights[i] ?? 0),
        count,
        [],
        {
          marked: order.map((i) => marked[i] ?? false),
          unsafe: order.map((i) => unsafe[i] ?? false),
        },
      );
      reversed.forEach((part, j) => expect(part).toBe(parts[order[j] ?? 0]));
    }
    expect(checked).toBeGreaterThan(1000);
  });

  it("keeps a clean part for unsafe work even when marked files would fill every part", () => {
    // Greedy packing spreads 70/60/30/20/20 over all three parts unless one is held back, which
    // left the unsafe 100 beside a marked 20 although [70+30], [60+20+20], [100] fits.
    const keys = ["m70", "m60", "m30", "m20a", "m20b", "u100"];
    const weights = [70, 60, 30, 20, 20, 100];
    const marked = [true, true, true, true, true, false];
    const unsafe = [false, false, false, false, false, true];
    const parts = assignParts(keys, weights, 3, [], { marked, unsafe });
    const unsafePart = parts[5];
    expect(parts.slice(0, 5)).not.toContain(unsafePart);
  });

  it("stacks marked files into as few parts as an even share allows", () => {
    // Eight campaign-like files of 20 minutes and plenty of light work: as many fit in a part as
    // stay within an even share, so they fill ceil(8 / that many) parts, not all seven.
    const keys = Array.from({ length: 408 }, (_, i) => `f${String(i)}`);
    const weights = keys.map((_, i) => (i < 8 ? 1_200_000 : 20_000));
    const marked = keys.map((_, i) => i < 8);
    const parts = assignParts(keys, weights, 7, [], { marked, unsafe: keys.map(() => false) });
    const share = weights.reduce((a, b) => a + b, 0) / 7;
    expect(new Set(parts.slice(0, 8)).size).toBe(Math.ceil(8 / Math.floor(share / 1_200_000)));
  });

  it("runs every file once, with no file unproven beside a replay campaign, in CI's real split", async () => {
    // The committed table drives the repository's own sequencer, as each CI part does.
    const root = "/checkout";
    // Every file the table knows of, measured or not: an unmeasured file must count as unsafe.
    const files = [
      ...new Set([
        ...Object.keys(durations.coverage),
        ...Object.keys(durations.plain),
        ...Object.keys(durations.limits),
      ]),
    ];
    const campaign = (file: string) => /\/replay-admission-generated-\d+\.test\.ts$/u.test(file);
    expect(files.filter(campaign).length).toBeGreaterThan(1);
    for (const coverage of [true, false]) {
      const peaks = coverage ? durations.peaks.coverage : durations.peaks.plain;
      // Independent of safeBesideCampaigns: the whole file under half its shortest test limit.
      const safe = (file: string) => {
        const peak = peaks[file];
        const limit = durations.limits[file];
        return peak !== undefined && limit !== undefined && peak * 2 < limit;
      };
      const specs = files.map(
        (file) =>
          ({
            moduleId: `${root}/${file}`,
            project: { name: "unit", config: { maxWorkers: 4 } },
          }) as unknown as TestSpecification,
      );
      const seen = new Map<string, number>();
      for (let index = 1; index <= 7; index++) {
        const ctx = {
          config: {
            root,
            shard: { index, count: 7 },
            coverage: { enabled: coverage },
            maxWorkers: 4,
          },
        } as unknown as Vitest;
        const mine = (await new DurationSequencer(ctx).shard(specs)).map((spec) =>
          spec.moduleId.slice(root.length + 1),
        );
        for (const file of mine) seen.set(file, (seen.get(file) ?? 0) + 1);
        if (mine.some(campaign))
          expect(
            mine.filter((file) => !campaign(file) && !safe(file)),
            `coverage ${String(coverage)}, part ${String(index)}`,
          ).toEqual([]);
      }
      expect([...seen.values()].every((n) => n === 1)).toBe(true);
      expect(seen.size).toBe(files.length);
    }
  });

  it("counts a file as safe beside campaigns only with a peak under half its limit", () => {
    const limited = Object.keys(durations.limits);
    const unmeasured = limited.find((file) => durations.peaks.coverage[file] === undefined);
    const measured = limited.find(
      (file) => (durations.peaks.coverage[file] ?? Infinity) * 2 < (durations.limits[file] ?? 0),
    );
    expect(unmeasured, "a file with a limit but no measured peak").toBeDefined();
    expect(measured, "a file measured well under its limit").toBeDefined();
    expect(safeBesideCampaigns(unmeasured ?? "", true)).toBe(false);
    expect(safeBesideCampaigns("no/such/file.test.ts", true)).toBe(false);
    expect(safeBesideCampaigns(measured ?? "", true)).toBe(true);
    // A peak of exactly half the limit is not under it.
    const peaks = Object.entries(durations.peaks.coverage);
    const over = peaks.find(([file, peak]) => peak * 2 >= (durations.limits[file] ?? 0));
    expect(over).toBeDefined();
    expect(safeBesideCampaigns(over?.[0] ?? "", true)).toBe(false);
  });

  it("keeps the slowest current sample as a file's peak, whatever came after it", () => {
    // upsert-point-fetch's shape: 31.1 s, then 28.3 s, against a 60 s limit. Only the slower
    // sample shows it is over half its limit; averaging the two would call it safe.
    const file = "a.test.ts";
    const none = new Set<string>();
    const peaks = measuredPeaks([
      { measured: { [file]: 31_139 }, stale: none },
      { measured: { [file]: 28_280 }, stale: none },
    ]);
    expect(peaks[file]).toBe(31_139);
    expect(peaks[file] ?? 0).toBeGreaterThan(60_000 / 2);
    // A run of an older version of the file is no evidence: the newer run's time stands alone,
    // and a file measured only in other versions has no peak.
    const changed = measuredPeaks([
      { measured: { [file]: 108_626, "b.test.ts": 9 }, stale: new Set([file, "b.test.ts"]) },
      { measured: { [file]: 4_709 }, stale: none },
    ]);
    expect(changed).toEqual({ [file]: 4_709 });
  });

  it("refuses duplicate keys and impossible part counts", () => {
    expect(() => assignParts(["a", "a"], [1, 1], 2)).toThrow(/distinct/u);
    expect(() => assignParts(["a"], [1], 0)).toThrow(RangeError);
    expect(() => assignParts(["a"], [1], 1.5)).toThrow(RangeError);
  });

  it("parses one-based parts", () => {
    expect(parsePart(undefined)).toBeNull();
    expect(parsePart(" ")).toBeNull();
    expect(parsePart("2/4")).toEqual({ index: 2, count: 4 });
    for (const bad of ["0/4", "5/4", "1/0", "two/4", "1-4"])
      expect(() => parsePart(bad)).toThrow(/2\/4/u);
  });

  it("weighs unmeasured files at the median of the measured ones", () => {
    expect(defaultWeight({})).toBe(1);
    expect(defaultWeight({ a: 5, b: 1, c: 100 })).toBe(5);
    // The committed table is non-empty and holds only positive millisecond counts.
    for (const profile of [durations.coverage, durations.plain]) {
      const values = Object.values(profile);
      expect(values.length).toBeGreaterThan(0);
      for (const value of values) expect(value).toBeGreaterThanOrEqual(0);
    }
  });
});
