import { existsSync, mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, relative, sep } from "node:path";
import ts from "typescript";
import { afterEach, expect, it } from "vitest";
import { pruneStaleOutputs, sourceFor } from "./lib/stale-output.mts";

const scratch: string[] = [];
afterEach(() => {
  for (const dir of scratch.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function checkout(files: Record<string, string>): string {
  const root = mkdtempSync(join(tmpdir(), "minnow-stale-output-"));
  scratch.push(root);
  for (const [file, text] of Object.entries(files)) {
    mkdirSync(dirname(join(root, file)), { recursive: true });
    writeFileSync(join(root, file), text);
  }
  return root;
}

/** What `pruneStaleOutputs` deleted, relative to `root` and sorted. */
function prune(root: string): string[] {
  return pruneStaleOutputs(root)
    .map((file) => relative(root, file).split(sep).join("/"))
    .sort();
}

/** `tsc -b` on the given projects, in this process. */
function build(root: string, projects: readonly string[]): void {
  const host = ts.createSolutionBuilderHost(ts.sys);
  const builder = ts.createSolutionBuilder(
    host,
    projects.map((project) => join(root, project)),
    {},
  );
  expect(builder.build()).toBe(ts.ExitStatus.Success);
}

it("maps each output to the exact sources that emit it", () => {
  const present = new Set(["a.ts", "b.cts", "c.mts", "fixture.json", "lib/dist/d.ts"]);
  const exists = (path: readonly string[]) => present.has(path.join("/"));
  const source = (output: string) => sourceFor(output.split("/"), exists);
  for (const output of ["a.js", "a.d.ts", "a.js.map", "b.cjs", "b.d.cts", "c.mjs", "c.d.mts"])
    expect(source(output), output).not.toBeNull();
  expect(source("fixture.json")).toEqual(["fixture.json"]);
  // A directory named dist inside the sources is an ordinary directory.
  expect(source("lib/dist/d.js")).toEqual(["lib", "dist", "d.ts"]);
  // A source in another format does not keep an output: b.cts emits no b.js, a.ts no a.cjs.
  expect(source("b.js")).toBeNull();
  expect(source("a.cjs")).toBeNull();
  // Not compiler output: never a candidate.
  for (const other of [".npmignore", ".tsbuildinfo", "README.md"])
    expect(source(other), other).toBeUndefined();
});

it("rebuilds a project whose sources leave and come back (A, then B, then A)", () => {
  const project = {
    "packages/p/tsconfig.json": JSON.stringify({
      compilerOptions: {
        rootDir: "src",
        outDir: "dist",
        tsBuildInfoFile: "dist/.tsbuildinfo",
        composite: true,
        declaration: true,
        module: "nodenext",
        target: "es2022",
        skipLibCheck: true,
        types: [],
      },
      include: ["src/**/*.ts"],
    }),
    "packages/p/src/index.ts": "export const value = 1;\n",
  };
  const root = checkout(project);
  build(root, ["packages/p"]);
  expect(existsSync(join(root, "packages/p/dist/index.js"))).toBe(true);
  // Branch B has no such project: its source and configuration are gone, so nothing builds it.
  rmSync(join(root, "packages/p/src"), { recursive: true });
  rmSync(join(root, "packages/p/tsconfig.json"));
  expect(prune(root)).toEqual([
    "packages/p/dist/.tsbuildinfo",
    "packages/p/dist/index.d.ts",
    "packages/p/dist/index.js",
  ]);
  // Back on A: the same files return, and the build must emit them again.
  for (const [file, text] of Object.entries(project)) {
    mkdirSync(dirname(join(root, file)), { recursive: true });
    writeFileSync(join(root, file), text);
  }
  build(root, ["packages/p"]);
  expect(existsSync(join(root, "packages/p/dist/index.js"))).toBe(true);
  expect(existsSync(join(root, "packages/p/dist/index.d.ts"))).toBe(true);
});

it("keeps packaging metadata and current output, and leaves linked trees alone", () => {
  const root = checkout({
    "packages/p/src/kept.ts": "",
    "packages/p/dist/kept.js": "",
    "packages/p/dist/gone.js": "",
    "packages/p/dist/.npmignore": "*.test.*\n",
    "packages/p/dist/.tsbuildinfo": "{}",
  });
  // Another package's dist/ and a next/ directory reached through links into a separate cache.
  const cache = checkout({ "dist/orphan.js": "", "next/dist/orphan.js": "" });
  mkdirSync(join(root, "packages/q"), { recursive: true });
  symlinkSync(join(cache, "dist"), join(root, "packages/q/dist"));
  symlinkSync(join(cache, "next"), join(root, "packages/p/next"));
  expect(prune(root)).toEqual(["packages/p/dist/.tsbuildinfo", "packages/p/dist/gone.js"]);
  expect(existsSync(join(root, "packages/p/dist/kept.js"))).toBe(true);
  expect(existsSync(join(root, "packages/p/dist/.npmignore"))).toBe(true);
  expect(existsSync(join(cache, "dist/orphan.js"))).toBe(true);
  expect(existsSync(join(cache, "next/dist/orphan.js"))).toBe(true);
});

it.skipIf(process.platform === "win32")(
  "deletes exactly the file it listed, whatever its name holds",
  () => {
    // On POSIX a backslash is an ordinary name character: odd\\name.js is one stale file, and
    // odd/name.js is another file entirely, with a source.
    const root = checkout({
      "packages/p/src/odd/name.ts": "",
      "packages/p/dist/odd/name.js": "",
    });
    writeFileSync(join(root, "packages/p/dist/odd\\name.js"), "");
    expect(prune(root)).toEqual(["packages/p/dist/odd\\name.js"]);
    expect(existsSync(join(root, "packages/p/dist/odd/name.js"))).toBe(true);
    expect(existsSync(join(root, "packages/p/dist/odd\\name.js"))).toBe(false);
  },
);

it("leaves a current tree, its .tsbuildinfo included, untouched", () => {
  const root = checkout({
    "packages/p/src/a.ts": "",
    "packages/p/dist/a.js": "",
    // A source directory named dist emits into dist/…/dist/.
    "packages/p/src/lib/dist/example.ts": "",
    "packages/p/dist/lib/dist/example.js": "",
    "packages/p/dist/lib/dist/example.d.ts": "",
    "packages/p/dist/.tsbuildinfo": "{}",
  });
  expect(prune(root)).toEqual([]);
  expect(existsSync(join(root, "packages/p/dist/.tsbuildinfo"))).toBe(true);
});
