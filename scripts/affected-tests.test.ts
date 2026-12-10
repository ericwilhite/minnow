import { describe, expect, it } from "vitest";
import {
  CHEAP_READER_MS,
  onlyScriptsChanged,
  readsRepositoryFiles,
  selectTests,
  sourceOf,
  type TestNode,
} from "./lib/affected-tests.mts";
import { REACH_UNIONS } from "../packages/core/src/testing/reach-unions.ts";

const node = (file: string, extra: Partial<TestNode> = {}): TestNode => ({
  file,
  imports: [],
  reads: [],
  readsFiles: false,
  testCode: "",
  ...extra,
});

const cheap = () => CHEAP_READER_MS - 1;
const costly = () => CHEAP_READER_MS * 10;

describe("selectTests", () => {
  it("selects a test whose graph reaches a changed source, and not its neighbour", () => {
    const nodes = [
      node("packages/core/src/a.test.ts", { imports: ["packages/core/src/a.ts"] }),
      node("packages/core/src/b.test.ts", { imports: ["packages/core/src/b.ts"] }),
    ];
    expect(selectTests(nodes, ["packages/core/src/a.ts"], cheap).files).toEqual([
      "packages/core/src/a.test.ts",
    ]);
  });

  it("runs every file of a reach campaign, union check included, when one member is affected", () => {
    const [campaign] = Object.values(REACH_UNIONS);
    if (campaign === undefined) throw new Error("no reach campaign declared");
    const [first, ...rest] = campaign.files;
    if (first === undefined) throw new Error("empty campaign");
    const nodes = [...campaign.files, campaign.union, "x/unrelated.test.ts"].map((f) => node(f));
    const { files } = selectTests(nodes, [first], cheap);
    expect(files).toEqual([first, ...rest, campaign.union].sort());
  });

  it("matches a read directory by path segment, not by string prefix", () => {
    const nodes = [node("t.test.ts", { reads: ["packages/core/fixtures"] })];
    expect(selectTests(nodes, ["packages/core/fixtures-old/x.json"], costly).files).toEqual([]);
    expect(selectTests(nodes, ["packages/core/fixtures/x.json"], costly).files).toEqual([
      "t.test.ts",
    ]);
  });

  it("always runs cheap readers, and costly readers only when their code names the change", () => {
    const nodes = [
      node("reader.test.ts", { readsFiles: true, testCode: 'read("select.mdx")' }),
      node("plain.test.ts"),
    ];
    const change = ["apps/site/content/docs/other.mdx"];
    expect(selectTests(nodes, change, cheap).files).toEqual(["reader.test.ts"]);
    expect(selectTests(nodes, change, costly).files).toEqual([]);
    expect(selectTests(nodes, ["apps/site/content/docs/sql/select.mdx"], costly).files).toEqual([
      "reader.test.ts",
    ]);
  });

  it("runs everything for a global input unless it is marked inert", () => {
    const nodes = [node("a.test.ts"), node("b.test.ts")];
    expect(selectTests(nodes, ["package-lock.json"], cheap)).toMatchObject({
      files: ["a.test.ts", "b.test.ts"],
      global: "package-lock.json",
    });
    expect(selectTests(nodes, ["package.json"], cheap, new Set(["package.json"]))).toMatchObject({
      files: [],
      global: null,
    });
  });
});

it("maps a built file back to the source it was compiled from", () => {
  expect(sourceOf("packages/core/dist/next/exec/run.js")).toBe(
    "packages/core/src/next/exec/run.ts",
  );
  expect(sourceOf("packages/core/dist/index.d.ts")).toBe("packages/core/src/index.ts");
  expect(sourceOf("packages/core/src/index.ts")).toBe("packages/core/src/index.ts");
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

it("counts node:fs as reading the checkout only when the module locates files in it", () => {
  const fs = 'import { readFileSync } from "node:fs";\nimport { x } from "./x.js";\n';
  expect(readsRepositoryFiles(`${fs}readFileSync(join(tmpdir(), "a"));`)).toBe(false);
  expect(readsRepositoryFiles(`${fs}readFileSync(new URL("./data.json", import.meta.url));`)).toBe(
    true,
  );
  expect(readsRepositoryFiles(`${fs}readFileSync("packages/core/x.json");`)).toBe(true);
});
