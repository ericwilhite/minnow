import { existsSync, readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import fc from "fast-check";
import { afterEach, describe, expect, it, vi } from "vitest";
import regressions from "../../regression-seeds.json" with { type: "json" };
import { committedSeeds, seededExamples, seedsFor } from "./seeds.js";

const regressionSeeds = regressions as { suites: Record<string, readonly number[]> };

const coreSource = fileURLToPath(new URL("..", import.meta.url));
const repoRoot = fileURLToPath(new URL("../../../..", import.meta.url));

/**
 * Every core test and companion package test, with its text. A `*.test-support.ts` module counts: a
 * campaign split across files draws its seeds there once and runs every one of them across its
 * files (next/write/directory-publication-compat.test-support.ts).
 */
function testFiles(): Array<{ path: string; text: string }> {
  const roots = [
    coreSource,
    ...["react", "kysely", "devtools", "export"].map((name) =>
      join(repoRoot, "packages", name, "src"),
    ),
  ];
  return roots
    .filter((root) => existsSync(root))
    .flatMap((root) =>
      readdirSync(root, { recursive: true, encoding: "utf8" })
        // This file quotes registry keys in its own assertions; it iterates no suite.
        .filter(
          (name) =>
            (name.endsWith(".test.ts") || name.endsWith(".test-support.ts")) &&
            !name.endsWith("seeds.test.ts"),
        )
        .map((name) => ({
          path: join(root, name),
          text: readFileSync(join(root, name), "utf8"),
        })),
    );
}

/** The text of each `fc.assert(...)` call, matched by parentheses outside strings and comments. */
function assertCalls(text: string): string[] {
  const calls: string[] = [];
  for (
    let start = text.indexOf("fc.assert(");
    start >= 0;
    start = text.indexOf("fc.assert(", start + 1)
  ) {
    let depth = 0;
    let quote: string | null = null;
    let lineComment = false;
    let blockComment = false;
    let escaped = false;
    for (let index = start + "fc.assert".length; index < text.length; index += 1) {
      const ch = text[index] ?? "";
      const next = text[index + 1] ?? "";
      if (lineComment) {
        if (ch === "\n") lineComment = false;
        continue;
      }
      if (blockComment) {
        if (ch === "*" && next === "/") {
          blockComment = false;
          index += 1;
        }
        continue;
      }
      if (quote !== null) {
        if (escaped) escaped = false;
        else if (ch === "\\") escaped = true;
        else if (ch === quote) quote = null;
        continue;
      }
      if (ch === "/" && next === "/") {
        lineComment = true;
        index += 1;
        continue;
      }
      if (ch === "/" && next === "*") {
        blockComment = true;
        index += 1;
        continue;
      }
      if (ch === "/") {
        let prev = index - 1;
        while (prev >= start && /\s/u.test(text[prev] ?? "")) prev -= 1;
        const prevCh = text[prev] ?? "";
        if ("(,=:[!&|?;{}\n".includes(prevCh)) {
          let inClass = false;
          let regexEsc = false;
          for (index += 1; index < text.length; index += 1) {
            const rc = text[index] ?? "";
            if (regexEsc) regexEsc = false;
            else if (rc === "\\") regexEsc = true;
            else if (rc === "[") inClass = true;
            else if (rc === "]") inClass = false;
            else if (rc === "/" && !inClass) break;
          }
          continue;
        }
      }
      if (ch === '"' || ch === "'" || ch === "`") {
        quote = ch;
        continue;
      }
      if (ch === "(") depth += 1;
      else if (ch === ")" && --depth === 0) {
        calls.push(text.slice(start, index + 1));
        break;
      }
    }
  }
  return calls;
}

describe("regression seeds", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it("runs a suite's defaults first and then every seed recorded for it", () => {
    vi.stubEnv("MINNOW_SEED", "");
    const recorded = regressionSeeds.suites["next-write-merges"] ?? [];
    // The registry is the fixture here; an empty entry would make the check vacuous.
    expect(recorded.length).toBeGreaterThan(0);
    expect(seedsFor("next-write-merges", [0x7a5c])).toEqual([0x7a5c, ...recorded]);
    expect(seedsFor("never-recorded", [1, 2, 1])).toEqual([1, 2]);
  });

  it("replays exactly the MINNOW_SEED override and refuses a non-numeric one", () => {
    vi.stubEnv("MINNOW_SEED", "123456");
    expect(seedsFor("next-write-merges", [0x7a5c])).toEqual([123456]);
    // A campaign that splits its seeds across files still sees the order it would run them in.
    expect(committedSeeds("never-recorded", [2, 1, 2])).toEqual([2, 1]);
    vi.stubEnv("MINNOW_SEED", "");
    expect(seedsFor("never-recorded", [7])).toEqual([7]);
    vi.stubEnv("MINNOW_SEED", "soon");
    expect(() => seedsFor("never-recorded", [7])).toThrow("MINNOW_SEED must be a number");
  });

  it("executes every recorded seed: each registry key is iterated by exactly one suite", () => {
    // A suite that took only the first seed of the list would list its regressions without ever
    // running them, so every key must be consumed by a call whose whole result is iterated.
    const files = testFiles();
    for (const suite of Object.keys(regressionSeeds.suites)) {
      const call = `seedsFor("${suite}"`;
      const consumers = files.filter(({ text }) => text.includes(call));
      expect(
        consumers.map(({ path }) => path),
        `suite ${suite}`,
      ).toHaveLength(1);
      const text = consumers[0]?.text ?? "";
      const line = text.slice(text.indexOf(call)).split("\n")[0] ?? "";
      expect(line, `suite ${suite} takes a single seed`).not.toMatch(/\)\[0\]|\.at\(0\)/);
    }
  });

  it("runs pinned examples once on the first seed plus randomRuns on every seed", () => {
    const seeds = [0x10, 0x20];
    const ex = [[1], [2], [3]] as const;
    expect(seededExamples(0x10, seeds, 4, ex)).toEqual({
      seed: 0x10,
      numRuns: 7,
      examples: [[1], [2], [3]],
    });
    expect(seededExamples(0x20, seeds, 4, ex)).toEqual({
      seed: 0x20,
      numRuns: 4,
    });
    expect(() => seededExamples(0x10, seeds, 0, ex)).toThrow(RangeError);
  });

  it("seeds every generated property from the registry", () => {
    // fast-check without a seed draws a fresh one on every run, so a CI failure is a flake
    // nobody can replay and the soak runner never explores the property. Every property takes
    // the seed of a `seedsFor` case instead.
    for (const { path, text } of testFiles()) {
      if (!text.includes("fc.assert(")) continue;
      expect(text, `${path} draws its seeds from seedsFor`).toMatch(/seedsFor\("/);
      for (const call of assertCalls(text)) {
        const hasSeed = /[{,]\s*seed\b/u.test(call) || /\bseededExamples\s*\(\s*seed\b/u.test(call);
        expect(hasSeed, `${path}: fc.assert without a seed`).toBe(true);
      }
    }
  });

  it("refuses a property whose pinned examples leave no random run, however they are built", () => {
    const property = fc.property(fc.nat(), () => undefined);
    const examples = Array.from({ length: 3 }, (_, i): [number] => [i]);
    const [seed = 0] = seedsFor("never-recorded", [1]);
    for (const numRuns of [2, 3]) {
      expect(() => fc.assert(property, { seed, numRuns, examples })).toThrow(RangeError);
      expect(() => fc.check(property, { seed, numRuns, examples })).toThrow(RangeError);
    }
    expect(fc.check(property, { seed, numRuns: 4, examples }).numRuns).toBe(4);
    // A replay runs the case its path names.
    fc.assert(property, { seed, numRuns: 1, path: "0", examples });
  });

  it("draws the same random cases on a seed with its examples and without them", () => {
    const seeds = [0x10, 0x20];
    const examples: Array<[number]> = [[-1], [-2], [-3]];
    const drawn = (seed: number, campaign: readonly number[]) => {
      const values: number[] = [];
      fc.assert(
        fc.property(fc.integer({ min: 0 }), (value) => {
          values.push(value);
        }),
        seededExamples(seed, campaign, 5, examples),
      );
      return values;
    };
    // `MINNOW_SEED` makes the second seed the only one, so the replay runs the examples first.
    expect(drawn(0x20, [0x20])).toEqual([-1, -2, -3, ...drawn(0x20, seeds)]);
  });

  it("names every suite the soak runner explores", () => {
    const soak = readFileSync(join(repoRoot, "scripts/soak.mts"), "utf8");
    const suites = [...soak.matchAll(/name: "([^"]+)",\s*file: "([^"]+)"/g)].map((match) => ({
      name: match[1] ?? "",
      file: match[2] ?? "",
    }));
    expect(suites.length).toBeGreaterThan(0);
    const files = testFiles();
    for (const { name, file } of suites) {
      expect(regressionSeeds.suites, `soak suite ${name}`).toHaveProperty(name);
      expect(existsSync(join(repoRoot, file)), `soak file ${file}`).toBe(true);
    }
    // Every seeded suite is explored: a key the soak never varies could only ever hold seeds
    // somebody typed in by hand.
    const soakFiles = new Set(suites.map(({ file }) => join(repoRoot, file)));
    for (const suite of Object.keys(regressionSeeds.suites)) {
      const consumer = files.find(({ text }) => text.includes(`seedsFor("${suite}"`));
      expect(consumer && soakFiles.has(consumer.path), `soak explores ${suite}`).toBe(true);
    }
  });
});
