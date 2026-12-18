import { execFileSync } from "node:child_process";
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import {
  compactEmbeddedStyles,
  preparePackage,
  unusedDeclarations,
  unusedRuntimeFiles,
} from "./prepare-package.mjs";

const roots: string[] = [];
function fixture(files: Record<string, string>): string {
  const root = mkdtempSync(join(tmpdir(), "minnow-package-preparation-"));
  roots.push(root);
  for (const [file, contents] of Object.entries(files)) {
    mkdirSync(dirname(join(root, file)), { recursive: true });
    writeFileSync(join(root, file), contents);
  }
  return root;
}
afterEach(() => {
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

const manifest = JSON.stringify({
  name: "package-preparation-fixture",
  version: "1.0.0",
  type: "module",
  files: ["dist"],
  exports: { ".": { types: "./dist/index.d.ts", default: "./dist/index.js" } },
});

describe("declaration publication", () => {
  it("follows public type edges and keeps local output intact while npm excludes unused types", () => {
    const root = fixture({
      "package.json": manifest,
      "dist/index.js": 'export { value } from "./internal.js";',
      "dist/internal.js": "export const value = 1;",
      "dist/index.d.ts": '/// <reference path="./ambient.d.ts" />\nexport * from "./public.js";',
      "dist/public.d.ts": 'export type Value = import("./value.js").Value;',
      "dist/value.d.ts":
        'import type { Value as Cycle } from "./public.js"; export interface Value { next?: Cycle }',
      "dist/ambient.d.ts": "interface FixtureAmbient { value: number }",
      "dist/internal.d.ts": "export declare const value = 1;",
    });
    expect(preparePackage(root)).toEqual(["dist/internal.d.ts"]);
    expect(readFileSync(join(root, "dist/internal.d.ts"), "utf8")).toContain("value = 1");
    const output = execFileSync(
      "npm",
      ["pack", "--ignore-scripts", "--dry-run", "--json", "--cache", join(root, "cache")],
      {
        cwd: root,
        encoding: "utf8",
      },
    );
    const [report] = JSON.parse(output) as Array<{ files: Array<{ path: string }> }>;
    const files = report?.files.map(({ path }) => path);
    expect(files).toEqual(
      expect.arrayContaining([
        "dist/index.d.ts",
        "dist/public.d.ts",
        "dist/value.d.ts",
        "dist/ambient.d.ts",
        "dist/internal.js",
      ]),
    );
    expect(files).not.toContain("dist/internal.d.ts");
    // A formerly internal type can become public on the next build: no stale exclusion survives.
    writeFileSync(join(root, "dist/index.d.ts"), 'export * from "./internal.js";');
    expect(preparePackage(root)).not.toContain("dist/internal.d.ts");
    expect(readFileSync(join(root, "dist/.npmignore"), "utf8")).not.toContain("/internal.d.ts");
  });

  it("includes alternate conditional type entries and refuses missing local dependencies", () => {
    const root = fixture({
      "package.json": JSON.stringify({
        exports: {
          ".": {
            import: { types: "./dist/index.d.mts" },
            require: { types: "./dist/index.d.cts" },
          },
        },
      }),
      "dist/index.d.mts": 'export type Value = import("./shared.js").Value;',
      "dist/index.d.cts": "export declare const value: number;",
      "dist/shared.d.ts": "export type Value = number;",
    });
    expect(unusedDeclarations(root)).toEqual([]);
    writeFileSync(join(root, "dist/shared.d.ts"), 'export * from "./missing.js";');
    expect(() => preparePackage(root)).toThrow("Unresolved declaration import ./missing.js");
  });
});

describe("runtime publication", () => {
  const runtimeManifest = JSON.stringify({
    name: "@fixture/pkg",
    version: "1.0.0",
    type: "module",
    files: ["dist"],
    exports: {
      ".": { types: "./dist/index.d.ts", default: "./dist/index.js" },
      "./worker": { types: "./dist/index.d.ts", import: "./dist/worker.js" },
      "./package.json": "./package.json",
    },
  });

  it("follows every runtime edge from public entries and excludes only unreachable modules", () => {
    const root = fixture({
      "package.json": runtimeManifest,
      "dist/index.d.ts": "export declare const value: number;",
      "dist/index.js": [
        "// entry",
        'import { a } from "./a.js";',
        'export * from "./reexported.js";',
        'const lazy = () => import("./lazy.js");',
        'const url = new URL("./spawned.js", import.meta.url);',
        'const resolved = import.meta.resolve("./resolved.js");',
        'import "@fixture/pkg/worker";',
        'import "node:fs"; import "kysely";',
        "export const value = a;",
      ].join("\n"),
      "dist/a.js": "/** doc */\nexport const a = 1;",
      "dist/reexported.js": "export const r = 1;",
      "dist/lazy.js": "export const l = 1;",
      "dist/spawned.js": "self.onmessage = null;",
      "dist/resolved.js": "export {};",
      "dist/worker.js": 'import "../dist/shared/deep.js";',
      "dist/shared/deep.js": "export {};",
      "dist/types-only.js": "export {};",
      "dist/old/engine.js": 'import("./" + name);',
      "dist/old/helper.js": 'import "./engine.js";',
    });
    expect(unusedRuntimeFiles(root)).toEqual([
      "dist/old/engine.js",
      "dist/old/helper.js",
      "dist/types-only.js",
    ]);
    expect(preparePackage(root, { stripJavaScriptComments: true })).toEqual([
      "dist/old/engine.js",
      "dist/old/helper.js",
      "dist/types-only.js",
    ]);
    const ignore = readFileSync(join(root, "dist/.npmignore"), "utf8");
    expect(ignore).toContain("/old/engine.js");
    expect(ignore).not.toContain("/a.js");
    // Shipped modules are stripped; excluded ones stay as built for local tools.
    expect(readFileSync(join(root, "dist/a.js"), "utf8")).not.toContain("/** doc */");
    expect(readFileSync(join(root, "dist/old/engine.js"), "utf8")).toBe('import("./" + name);');
    const output = execFileSync(
      "npm",
      ["pack", "--ignore-scripts", "--dry-run", "--json", "--cache", join(root, "cache")],
      { cwd: root, encoding: "utf8" },
    );
    const [report] = JSON.parse(output) as Array<{ files: Array<{ path: string }> }>;
    const files = report?.files.map(({ path }) => path) ?? [];
    expect(files).toEqual(
      expect.arrayContaining([
        "dist/index.js",
        "dist/a.js",
        "dist/reexported.js",
        "dist/lazy.js",
        "dist/spawned.js",
        "dist/resolved.js",
        "dist/worker.js",
        "dist/shared/deep.js",
      ]),
    );
    expect(files).not.toContain("dist/old/engine.js");
    expect(files).not.toContain("dist/types-only.js");
  });

  it("refuses an unresolved local edge or a computed import in a shipped module", () => {
    const missing = fixture({
      "package.json": runtimeManifest,
      "dist/index.d.ts": "export {};",
      "dist/index.js": 'export * from "./missing.js";',
      "dist/worker.js": "export {};",
    });
    expect(() => preparePackage(missing)).toThrow("Unresolved runtime import ./missing.js");
    const computed = fixture({
      "package.json": runtimeManifest,
      "dist/index.d.ts": "export {};",
      "dist/index.js": "export const load = (name) => import(name);",
      "dist/worker.js": "export {};",
    });
    expect(() => preparePackage(computed)).toThrow("Computed dynamic import in shipped module");
    const url = fixture({
      "package.json": runtimeManifest,
      "dist/index.d.ts": "export {};",
      "dist/index.js": "export const u = new URL(`./${name}.js`, import.meta.url);",
      "dist/worker.js": "export {};",
    });
    expect(() => preparePackage(url)).toThrow("Computed module URL in shipped module");
    const self = fixture({
      "package.json": runtimeManifest,
      "dist/index.d.ts": "export {};",
      "dist/index.js": 'import "@fixture/pkg/missing";',
      "dist/worker.js": "export {};",
    });
    expect(() => preparePackage(self)).toThrow("Unresolved self-reference @fixture/pkg/missing");
  });

  it("excludes no module from a package without runtime entries", () => {
    const root = fixture({
      "package.json": JSON.stringify({ exports: { ".": { types: "./dist/index.d.ts" } } }),
      "dist/index.d.ts": "export {};",
      "dist/helper.js": "export {};",
    });
    expect(unusedRuntimeFiles(root)).toEqual([]);
  });
});

describe("embedded CSS publication", () => {
  it("preserves significant string, selector, calc, and custom-property whitespace", () => {
    const css =
      '.parent .child { content: "two  words"; --label: "a  b"; width: calc(100% - 2px); background: url("data:text/plain,a b"); }';
    const source = `export const styles = ${JSON.stringify(css)};\nexport const unrelated = "unchanged";\n`;
    const compact = compactEmbeddedStyles(source);
    expect(compact).toContain(".parent .child{");
    expect(compact).toContain("two  words");
    expect(compact).toContain("a  b");
    expect(compact).toContain("calc(100% - 2px)");
    expect(compact).toContain(String.raw`data:text/plain,a\\ b`);
    expect(compact).toContain('export const unrelated = "unchanged";');
    expect(compactEmbeddedStyles(compact)).toBe(compact);
  });

  it("refuses dynamic styles instead of evaluating package code or omitting rules", () => {
    expect(() => compactEmbeddedStyles("export const styles = buildStyles();")).toThrow(
      "static string",
    );
    expect(() => compactEmbeddedStyles("export const styles = `a { color: ${theme} }`;")).toThrow(
      "static string",
    );
  });

  it("refuses directory runtime imports and inspects globalThis.URL and importScripts", () => {
    const root = mkdtempSync(join(tmpdir(), "minnow-prepare-runtime-"));
    try {
      mkdirSync(join(root, "dist", "sub"), { recursive: true });
      writeFileSync(
        join(root, "package.json"),
        JSON.stringify({
          name: "@test/pkg",
          exports: { ".": { default: "./dist/index.js", types: "./dist/index.d.ts" } },
        }),
      );
      writeFileSync(join(root, "dist", "index.d.ts"), "export {};\n");
      writeFileSync(join(root, "dist", "sub", "index.js"), "export const a = 1;\n");
      // Directory specifier must fail closed instead of silently pruning sub/index.js.
      writeFileSync(join(root, "dist", "index.js"), 'import "./sub";\n');
      expect(() => unusedRuntimeFiles(root)).toThrow("Directory runtime import");

      // globalThis.URL and importScripts keep referenced files reachable and fail on computed args.
      writeFileSync(join(root, "dist", "worker.js"), "export const w = 1;\n");
      writeFileSync(join(root, "dist", "helper.js"), "export const h = 1;\n");
      writeFileSync(join(root, "dist", "dead.js"), "export const d = 1;\n");
      writeFileSync(
        join(root, "dist", "index.js"),
        'const u = new globalThis.URL("./worker.js", import.meta.url);\nimportScripts("./helper.js");\nexport { u };\n',
      );
      expect(unusedRuntimeFiles(root)).toEqual(["dist/dead.js", "dist/sub/index.js"]);

      writeFileSync(join(root, "dist", "index.js"), "importScripts(target);\n");
      expect(() => unusedRuntimeFiles(root)).toThrow("Computed importScripts");
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});
