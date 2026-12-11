import { describe, expect, it } from "vitest";
import {
  DECLARED,
  onlyScriptsChanged,
  opacityOf,
  REACH,
  reachChange,
  selectTests,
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

describe("a constants-only change to the reach constants", () => {
  const before = [
    "export interface Thing { a: string }",
    "export function createReach() {",
    "  return 1;",
    "}",
    "export type Kind = (typeof A_REACH)[number];",
    'export const A_REACH = ["a"] as const;',
    "/** About B. */",
    'export const B_REACH = ["b"] as const;',
    "export const SUM_REACH = [...A_REACH, ...C_REACH];",
    "export const ALIAS_REACH = SUM_REACH;",
    'const C_REACH = ["c"] as const;',
    'export const D_REACH = ["d"] as const;',
  ];
  const after = (edit: (lines: string[]) => void) => {
    const lines = [...before];
    edit(lines);
    return lines.join("\n");
  };
  const was = before.join("\n");

  it("touches the changed constants and every constant built from one, through any chain", () => {
    const names = reachChange(
      was,
      after((l) => (l[10] = 'const C_REACH = ["c", "c2"] as const;')),
    );
    expect(names && [...names].sort()).toEqual(["ALIAS_REACH", "C_REACH", "SUM_REACH"]);
    // A new constant, and a constant whose leading comment changed.
    const added = reachChange(
      was,
      after((l) => {
        l.push('export const E_REACH = ["e"] as const;');
        l[6] = "/** About B, reworded. */";
      }),
    );
    expect(added && [...added].sort()).toEqual(["B_REACH", "E_REACH"]);
  });

  it("touches a constant whose lines were only deleted", () => {
    expect(
      reachChange(
        was,
        after((l) => l.splice(11, 1)),
      ),
    ).toEqual(new Set(["D_REACH"]));
  });

  it("refuses to narrow when a touched constant leaves under another name", () => {
    const withAlso = (extra: string, edit: (lines: string[]) => void) => [
      `${was}\n${extra}`,
      after((l) => {
        edit(l);
        l.push(extra);
      }),
    ];
    const toD = (l: string[]) => (l[11] = 'export const D_REACH = ["d", "d2"] as const;');
    const toB = (l: string[]) => (l[7] = 'export const B_REACH = ["b", "b2"] as const;');
    // A function hands D_REACH to its callers, a re-export renames it: neither caller names it.
    const fn = "export function statesFor() {\n  return D_REACH;\n}";
    expect(reachChange(...(withAlso(fn, toD) as [string, string]))).toBeNull();
    expect(reachChange(...(withAlso(fn, toB) as [string, string]))).toEqual(new Set(["B_REACH"]));
    const alias = "export { D_REACH as OLD_REACH };";
    expect(reachChange(...(withAlso(alias, toD) as [string, string]))).toBeNull();
    // A destructured constant has no single name to select by.
    const destructured = (value: string) =>
      `${was}\nexport const { E_REACH } = { E_REACH: [${value}] };`;
    expect(reachChange(destructured('"e"'), destructured('"e2"'))).toBeNull();
  });

  it("touches a constant a comment swallows, though none of its lines changed", () => {
    const names = reachChange(
      was,
      after((l) => l.splice(7, 1, "/*", 'export const B_REACH = ["b"] as const;', "*/")),
    );
    // B_REACH is gone, SUM_REACH carries the comment, ALIAS_REACH is built from SUM_REACH.
    expect(names && [...names].sort()).toEqual(["ALIAS_REACH", "B_REACH", "SUM_REACH"]);
    // Swallowing a constant others read leaves them reading a name nothing declares: refused.
    expect(
      reachChange(
        was,
        after((l) => l.splice(10, 1, "/*", 'const C_REACH = ["c"] as const;', "*/")),
      ),
    ).toBeNull();
  });

  it("refuses to narrow when a touched constant is computed by a call or a write", () => {
    // LAST_REACH empties A_REACH, which every test of A_REACH reads.
    const pop = after((l) => l.push("export const LAST_REACH = A_REACH.pop();"));
    expect(reachChange(was, pop)).toBeNull();
    const write = after((l) => l.push("export const N_REACH = (A_REACH.length = 0);"));
    expect(reachChange(was, write)).toBeNull();
    // Reading a getter, through an alias, runs the push it holds.
    const hooks = [
      'export const HOOKS = { get extra() { return A_REACH.push("x"); } };',
      "export const VIA = HOOKS;",
    ];
    const read = after((l) => l.push(...hooks, "export const N_REACH = VIA.extra;"));
    expect(reachChange(`${was}\n${hooks.join("\n")}`, read)).toBeNull();
    // A getter another statement defines: a class's, or one `Object.defineProperty` adds.
    const statics = "export class K { static get last() { return A_REACH.pop(); } }";
    const viaClass = after((l) => l.push(statics, "export const N_REACH = K.last;"));
    expect(reachChange(`${was}\n${statics}`, viaClass)).toBeNull();
  });

  it("refuses to narrow a move, which can change a value without changing any text", () => {
    const lines = [
      'export const A_REACH = ["a"];',
      'A_REACH.push("x");',
      "export const B_REACH = [...A_REACH];",
      'export const C_REACH = ["c"];',
    ];
    const moved = [lines[0], lines[2], lines[1], lines[3]].join("\n");
    expect(reachChange(lines.join("\n"), moved)).toBeNull();
    // Constants alone, swapped: refused too. Added between the others: no move.
    const plain = [lines[0], lines[2], lines[3]];
    const swapped = [plain[0], plain[2], plain[1]].join("\n");
    expect(reachChange(plain.join("\n"), swapped)).toBeNull();
    const added = [...plain.slice(0, 2), 'export const N_REACH = ["n"];', plain[2]].join("\n");
    expect(reachChange(plain.join("\n"), added)).toEqual(new Set(["N_REACH"]));
  });

  it("narrows only while the module runs no code a reader cannot see", () => {
    const edit = (l: string[]) => (l[11] = 'export const D_REACH = ["d", "d2"] as const;');
    // The forms reach.ts uses: templates, String, Array.from and array methods with arrows.
    const built = [
      'export const T_REACH = ["x"].flatMap((s) => [`${s} 1`, String(-2)]).filter((s) => s !== "");',
      "export const U_REACH = Array.from({ length: 2 }, (_, n) => `u ${String(n)}`);",
    ];
    expect(
      reachChange(
        `${was}\n${built.join("\n")}`,
        after((l) => (edit(l), l.push(...built))),
      ),
    ).toEqual(new Set(["D_REACH"]));
    // Each of these could change a value no constant names; they refuse on either side.
    for (const hidden of [
      "Array.prototype[Symbol.iterator] = function () { return [][Symbol.iterator](); };",
      'export const HOOK = Object.defineProperty(Array.prototype, "last", { get: () => 1 });',
      "export const LAST = B_REACH.length;",
      "export const S_REACH = B_REACH.slice((x) => x);",
      "export function String() { return 1; }",
      "export const R_REACH = [1].map((Array) => Array);",
      "export const G_REACH = [...globalThis.list];",
      "let L_REACH = [];",
      // A parameter's name means the global again once its arrow ends.
      "export const P_REACH = B_REACH.map((hooks) => 1);\nexport const H_REACH = [...hooks];",
      // A function handed to a call that runs it: String calls an object's toString.
      "export const O_REACH = { toString: createReach };",
      // An instantiation expression reads its name like any identifier.
      "export const I_REACH = [...(hooks<string>)];",
    ]) {
      expect(
        reachChange(
          `${was}\n${hidden}`,
          after((l) => (edit(l), l.push(hidden))),
        ),
      ).toBeNull();
      expect(
        reachChange(
          was,
          after((l) => l.push(hidden)),
        ),
      ).toBeNull();
    }
  });

  it("ignores types, and refuses to narrow a change to anything but constants", () => {
    expect(
      reachChange(
        was,
        after((l) => (l[4] = "export type Kind = string;")),
      ),
    ).toEqual(new Set());
    expect(
      reachChange(
        was,
        after((l) => (l[2] = "  return 2;")),
      ),
    ).toBeNull();
    expect(
      reachChange(
        was,
        after((l) => (l[0] = 'import { thing } from "./elsewhere.js";')),
      ),
    ).toBeNull();
  });

  const texts: Record<string, string> = {
    "names.test.ts": 'import { B_REACH } from "./reach.js";',
    "helper.ts": "createReach(B_REACH);",
    "via-helper.test.ts": 'import "./helper.js";',
    "other.test.ts": 'import { D_REACH } from "./reach.js";',
    "whole.test.ts": 'import * as reaches from "../testing/reach.js";',
    "dynamic.test.ts": 'const { D_REACH } = await import("../../testing/reach.js");',
    "raw.test.ts": 'import source from "../testing/reach.ts?raw";',
    "glob.test.ts": 'const all = import.meta.glob("../testing/*.ts");',
    // Named imports and re-exports name what they read, however they are laid out.
    "named.test.ts": [
      'import type { Reach } from "./reach.js";',
      "import {",
      "  createReach,",
      "  D_REACH,",
      '} from "../testing/reach.js";',
      'export { D_REACH as Ds } from "./reach.js";',
    ].join("\n"),
    // Vitest reads a whole module without importing it: fail closed on any other mention.
    "actual.test.ts": [
      'import { createReach } from "./reach.js";',
      'const all = await vi.importActual<Record<string, unknown>>("./reach.js");',
    ].join("\n"),
    "mocked.test.ts": [
      'import { createReach } from "./reach.js";',
      'vi.mock("./reach.js", async (original) => ({ ...(await original()) }));',
    ].join("\n"),
    "default.test.ts": 'import reaches, * as all from "./reach.js";',
  };
  const nodes = [
    node("names.test.ts", { imports: [REACH] }),
    node("via-helper.test.ts", { imports: ["helper.ts", REACH] }),
    node("other.test.ts", { imports: [REACH] }),
    node("whole.test.ts", { imports: [REACH] }),
    node("dynamic.test.ts", { imports: [REACH] }),
    node("unreadable.test.ts", { imports: [REACH] }),
    node("raw.test.ts", { imports: [REACH] }),
    node("glob.test.ts", { imports: [REACH] }),
    node("named.test.ts", { imports: [REACH] }),
    node("actual.test.ts", { imports: [REACH] }),
    node("mocked.test.ts", { imports: [REACH] }),
    node("default.test.ts", { imports: [REACH] }),
    node("no-reach.test.ts", { imports: ["helper.ts"] }),
  ];
  const narrowing = { names: new Set(["B_REACH"]), text: (file: string) => texts[file] ?? null };

  it("selects only tests whose graph names a changed constant, or may read any of them", () => {
    expect(selectTests(nodes, [REACH], new Set(), narrowing).files).toEqual([
      "actual.test.ts",
      "default.test.ts",
      "dynamic.test.ts",
      "glob.test.ts",
      "mocked.test.ts",
      "names.test.ts",
      "raw.test.ts",
      "unreadable.test.ts",
      "via-helper.test.ts",
      "whole.test.ts",
    ]);
    // Without a narrowing, the reach constants are an ordinary file: every importer runs.
    expect(selectTests(nodes, [REACH]).files).toEqual(
      nodes
        .filter((n) => n.imports.includes(REACH))
        .map((n) => n.file)
        .sort(),
    );
    // Naming no changed constant: one importer still loads the module, the one with the
    // smallest graph.
    const none = { names: new Set(["Z_REACH"]), text: (file: string) => texts[file] ?? "" };
    const named = nodes.filter((n) => /^(names|via-helper|other)\./u.test(n.file));
    expect(selectTests(named, [REACH], new Set(), none).files).toEqual(["names.test.ts"]);
    // Another changed file still selects by import as always.
    expect(selectTests(nodes, [REACH, "helper.ts"], new Set(), narrowing).files).toContain(
      "no-reach.test.ts",
    );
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
