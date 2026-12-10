import { describe, expect, it } from "vitest";
import {
  DECLARED,
  onlyScriptsChanged,
  opacityOf,
  selectTests,
  orphanedOutputs,
  sourceOf,
  type TestNode,
} from "./lib/affected-tests.mts";
import { REACH_UNIONS } from "../packages/core/src/testing/reach-unions.ts";

const node = (file: string, extra: Partial<TestNode> = {}): TestNode => ({
  file,
  imports: [],
  reads: [],
  opaque: null,
  ...extra,
});

describe("selectTests", () => {
  it("refuses a touched reach campaign whose union is gone", () => {
    const [campaign] = Object.values(REACH_UNIONS);
    if (campaign === undefined) throw new Error("no reach campaign declared");
    const nodes = campaign.files.map((f) => node(f));
    expect(() => selectTests(nodes, [campaign.union])).toThrow(/declares/u);
  });

  it("selects a test whose graph reaches a changed source, and not its neighbour", () => {
    const nodes = [
      node("packages/core/src/a.test.ts", { imports: ["packages/core/src/a.ts"] }),
      node("packages/core/src/b.test.ts", { imports: ["packages/core/src/b.ts"] }),
    ];
    expect(selectTests(nodes, ["packages/core/src/a.ts"]).files).toEqual([
      "packages/core/src/a.test.ts",
    ]);
  });

  it("runs every file of a reach campaign when one member is affected, or deleted", () => {
    const [campaign] = Object.values(REACH_UNIONS);
    if (campaign === undefined) throw new Error("no reach campaign declared");
    const [first, ...rest] = campaign.files;
    if (first === undefined) throw new Error("empty campaign");
    const all = [first, ...rest, campaign.union].sort();
    const nodes = [...all, "x/unrelated.test.ts"].map((f) => node(f));
    expect(selectTests(nodes, [first]).files).toEqual(all);
    // Deleted: the member is in no node, but its union and the rest still run.
    const remaining = nodes.filter((n) => n.file !== first);
    expect(selectTests(remaining, [first]).files).toEqual([...rest, campaign.union].sort());
  });

  it("matches a read directory by path segment, not by string prefix", () => {
    const nodes = [node("t.test.ts", { reads: ["packages/core/fixtures"] })];
    expect(selectTests(nodes, ["packages/core/fixtures-old/x.json"]).files).toEqual([]);
    expect(selectTests(nodes, ["packages/core/fixtures/x.json"]).files).toEqual(["t.test.ts"]);
  });

  it("runs an opaque test on any change, and nothing on no change", () => {
    const nodes = [
      node("reader.test.ts", { opaque: "x.ts reads checkout files" }),
      node("p.test.ts"),
    ];
    expect(selectTests(nodes, ["apps/site/content/docs/other.mdx"]).files).toEqual([
      "reader.test.ts",
    ]);
    expect(selectTests(nodes, []).files).toEqual([]);
  });

  it("runs everything for a global input or a manifest change beyond its scripts", () => {
    const unions = Object.values(REACH_UNIONS).map(({ union }) => node(union));
    const nodes = [node("a.test.ts"), ...unions];
    const all = nodes.map((n) => n.file).sort();
    expect(selectTests(nodes, ["package-lock.json"])).toMatchObject({
      files: all,
      global: "package-lock.json",
    });
    expect(selectTests(nodes, ["packages/react/package.json"]).global).toBe(
      "packages/react/package.json",
    );
    expect(selectTests(nodes, ["package.json"], new Set(["package.json"]))).toMatchObject({
      files: [],
      global: null,
    });
    // Running everything still needs every declared union.
    expect(() => selectTests([node("a.test.ts")], ["package-lock.json"])).toThrow(/declares/u);
  });
});

it("maps built output back to its source, and reports output with none", () => {
  const exists = (path: string) =>
    [
      "packages/core/src/next/exec/run.ts",
      "packages/react/next/src/index.ts",
      "packages/core/src/next/format/root-r25.fixture.json",
    ].includes(path);
  expect(sourceOf("packages/core/dist/next/exec/run.js", exists)).toBe(
    "packages/core/src/next/exec/run.ts",
  );
  expect(sourceOf("packages/react/next/dist/index.d.ts", exists)).toBe(
    "packages/react/next/src/index.ts",
  );
  expect(sourceOf("packages/core/dist/next/format/root-r25.fixture.json", exists)).toBe(
    "packages/core/src/next/format/root-r25.fixture.json",
  );
  expect(sourceOf("packages/core/dist/chunk-abc.js", exists)).toBeNull();
  expect(sourceOf("packages/core/src/index.ts", exists)).toBe("packages/core/src/index.ts");
});

it("finds built output whose source is gone, and nothing else", () => {
  const present = new Set([
    "packages/core/src/engine/table.ts",
    "packages/react/next/src/index.ts",
    "packages/core/src/next/format/root-r25.fixture.json",
  ]);
  const built = [
    "packages/core/dist/engine/table.js",
    "packages/core/dist/engine/table.d.ts",
    "packages/core/dist/.tsbuildinfo",
    "packages/react/next/dist/index.js",
    "packages/core/dist/next/format/root-r25.fixture.json",
    // Another branch's module, and its declaration.
    "packages/core/dist/engine/migration-backfill.js",
    "packages/core/dist/engine/migration-backfill.d.ts",
  ];
  expect(orphanedOutputs(built, (path) => present.has(path))).toEqual([
    "packages/core/dist/engine/migration-backfill.js",
    "packages/core/dist/engine/migration-backfill.d.ts",
  ]);
});

it("treats a manifest as unchanged only when nothing but its scripts moved", () => {
  const before = JSON.stringify({ scripts: { a: "x" }, dependencies: { y: "1" } });
  expect(
    onlyScriptsChanged(before, JSON.stringify({ scripts: { a: "z" }, dependencies: { y: "1" } })),
  ).toBe(true);
  expect(
    onlyScriptsChanged(before, JSON.stringify({ scripts: { a: "x" }, dependencies: { y: "2" } })),
  ).toBe(false);
  expect(onlyScriptsChanged(null, before)).toBe(false);
});

it("finds a module opaque when the graph cannot see its inputs", () => {
  const fs = 'import { readFileSync } from "node:fs";\nimport { x } from "./x.js";\n';
  // Any file system use: a bare relative path is a checkout file too.
  expect(opacityOf(`${fs}readFileSync("fixture.txt");`)).toBe("reads files");
  expect(opacityOf('import { x } from "./x.js";\nx();')).toBeNull();
  expect(opacityOf("const m = await import('./' + name);")).toBe("imports a computed specifier");
  expect(opacityOf("const m = await import(`./${name}.js`);")).toBe("imports a computed specifier");
  expect(opacityOf("const m = await import(`./fixed.js`);")).toBeNull();
  expect(opacityOf('const data = require("./input.json");')).toBe("loads modules with require");
  expect(opacityOf('const p = require.resolve("./input.json");')).toBe(
    "loads modules with require",
  );
  expect(opacityOf("load(require);")).toBe("loads modules with require");
  // A member named require is not the CommonJS binding.
  expect(opacityOf("options.require(x);\nconst o = { require: 1 };")).toBeNull();
  expect(opacityOf('import { createRequire } from "node:module";')).toBe(
    "loads modules with require",
  );
  expect(opacityOf('import { spawn } from "node:child_process";')).not.toBeNull();
  expect(opacityOf('import { build } from "esbuild";')).not.toBeNull();
  expect(opacityOf("const m = await import(path);")).not.toBeNull();
  expect(opacityOf('const m = await import("./literal.js");')).toBeNull();
  // A method named import is not a dynamic import.
  expect(opacityOf("interface O {\n  import(\n    source: X,\n  ): void;\n}")).toBeNull();
  expect(opacityOf("this.operations.import(source);")).toBeNull();
  for (const reason of DECLARED.values()) expect(reason.length).toBeGreaterThan(20);
});
