import { execFileSync } from "node:child_process";
import { constants, existsSync, readdirSync, readFileSync } from "node:fs";
import { copyFile, cp, mkdir, mkdtemp, readdir, readFile, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, posix } from "node:path";
import ts from "typescript";
import { describe, expect, it } from "vitest";

const repoRoot = join(import.meta.dirname, "..");
const packagesRoot = join(repoRoot, "packages");
const publicPackages = readdirSync(packagesRoot, { withFileTypes: true })
  .filter((entry) => entry.isDirectory())
  .map((entry) => entry.name)
  .filter((name) => existsSync(join(packagesRoot, name, "package.json")))
  .filter((name) => {
    const manifest = JSON.parse(readFileSync(join(packagesRoot, name, "package.json"), "utf8")) as {
      private?: boolean;
    };
    return manifest.private !== true;
  })
  .sort();

async function filesUnder(directory: string, prefix = ""): Promise<string[]> {
  const files: string[] = [];
  for (const entry of await readdir(directory, { withFileTypes: true })) {
    const relative = join(prefix, entry.name);
    if (entry.isDirectory())
      files.push(...(await filesUnder(join(directory, entry.name), relative)));
    else files.push(relative);
  }
  return files;
}

/** Every module specifier of a file: static and dynamic imports, re-exports, `import()` types and
 * `/// <reference path>`. Parsed, not scanned: `ts.preProcessFile` loses what follows a regular
 * expression that holds a quote or a backtick. */
function specifiersOf(path: string, text: string): string[] {
  const source = ts.createSourceFile(path, text, ts.ScriptTarget.Latest, false);
  const found = source.referencedFiles.map((entry) => entry.fileName);
  const visit = (node: ts.Node): void => {
    let specifier: ts.Node | undefined;
    if (ts.isImportDeclaration(node) || ts.isExportDeclaration(node))
      specifier = node.moduleSpecifier;
    else if (ts.isImportTypeNode(node))
      specifier = ts.isLiteralTypeNode(node.argument) ? node.argument.literal : undefined;
    else if (ts.isCallExpression(node) && node.expression.kind === ts.SyntaxKind.ImportKeyword)
      specifier = node.arguments[0];
    if (specifier !== undefined && ts.isStringLiteralLike(specifier)) found.push(specifier.text);
    ts.forEachChild(node, visit);
  };
  visit(source);
  return found;
}

/**
 * Every relative import of a packed `.js` or `.d.ts` file whose target is not packed. A
 * declaration's `./x.js` needs `x.d.ts`: with only the JavaScript there, its types are lost.
 */
function missingPackedImports(
  packedPaths: readonly string[],
  readSource: (path: string) => string,
): string[] {
  const packed = new Set(packedPaths);
  const missing: string[] = [];
  for (const file of packedPaths) {
    const declaration = file.endsWith(".d.ts");
    if (!declaration && !file.endsWith(".js")) continue;
    for (const specifier of specifiersOf(file, readSource(file))) {
      if (!specifier.startsWith("./") && !specifier.startsWith("../")) continue;
      const resolved = posix.join(posix.dirname(file), specifier);
      const target = declaration ? resolved.replace(/(?<!\.d)\.js$/u, ".d.ts") : resolved;
      if (!packed.has(target)) missing.push(`${file} -> ${specifier} (${target})`);
    }
  }
  return missing;
}

/** Clone every emitted input with bounded I/O, without cp's repeated per-file metadata walk. */
async function cloneBuildTree(source: string, destination: string): Promise<string[]> {
  const files = await filesUnder(source);
  const directories = new Set(files.map((file) => dirname(file)));
  await Promise.all(
    [...directories].map((directory) => mkdir(join(destination, directory), { recursive: true })),
  );
  let next = 0;
  await Promise.all(
    Array.from({ length: Math.min(16, files.length) }, async () => {
      for (;;) {
        const file = files[next++];
        if (file === undefined) return;
        // Copy-on-write when available, ordinary copy otherwise; prepack owns its writes.
        await copyFile(join(source, file), join(destination, file), constants.COPYFILE_FICLONE);
      }
    }),
  );
  return files;
}

describe("published package shape", () => {
  it.each(publicPackages)("ships the declared MIT license in @minnowdb/%s", async (name) => {
    await expect(readFile(join(repoRoot, "packages", name, "LICENSE"), "utf8")).resolves.toMatch(
      /^MIT License\n/u,
    );
  });

  it.each(publicPackages)("keeps development-only output out of @minnowdb/%s", async (name) => {
    const manifest = JSON.parse(
      await readFile(join(repoRoot, "packages", name, "package.json"), "utf8"),
    ) as { files?: string[] };

    // Published packages contain dist, not src. TypeScript's maps point back into that absent
    // source tree and therefore add archive/install bytes without enabling source debugging or
    // declaration navigation. If a package starts shipping src, revisit this assertion together.
    expect(manifest.files).toContain("!dist/**/*.map");
    expect(manifest.files).toContain("!dist/**/*.test.*");
    expect(manifest.files).toContain("!dist/**/*.spec.*");
    expect(manifest.files).toContain("!dist/*.tsbuildinfo");
  });

  it("cleans stale compiler output before every repository build", async () => {
    const manifest = JSON.parse(await readFile(join(repoRoot, "package.json"), "utf8")) as {
      scripts?: Record<string, string>;
    };
    expect(manifest.scripts?.clean).toBe("node scripts/clean-output.mjs");
    expect(manifest.scripts?.build).toMatch(/^pnpm run clean && /u);
  });

  it("has no emitted core JavaScript without a current source file", async () => {
    const outputRoot = join(repoRoot, "packages", "core", "dist");
    const sourceRoot = join(repoRoot, "packages", "core", "src");
    const outputs = (await filesUnder(outputRoot)).filter((file) => file.endsWith(".js"));
    for (const output of outputs) {
      const source = join(sourceRoot, output.replace(/\.js$/u, ".ts"));
      await expect(readFile(source, "utf8"), output).resolves.toBeTypeOf("string");
    }
  });

  it("does not emit map references to source files the packages do not ship", async () => {
    const config = JSON.parse(await readFile(join(repoRoot, "tsconfig.base.json"), "utf8")) as {
      compilerOptions?: { sourceMap?: boolean; declarationMap?: boolean };
    };
    expect(config.compilerOptions?.sourceMap).toBe(false);
    expect(config.compilerOptions?.declarationMap).toBe(false);
  });

  it("keeps the core test fixture helpers out of the tarball", async () => {
    const manifest = JSON.parse(
      await readFile(join(repoRoot, "packages", "core", "package.json"), "utf8"),
    ) as { files?: string[] };
    expect(manifest.files).toContain("!dist/storage/fixture-shape.*");
    expect(manifest.files).toContain("!dist/engine/storage-test-helpers.*");
    expect(manifest.files).toContain("!dist/testing/**");
    expect(manifest.files).toContain("!dist/next/testing/**");
    expect(manifest.files).toContain("!dist/engine/client-audit-harness.*");
    expect(manifest.files).toContain("!dist/storage/indexeddb-audit-helpers.*");
    expect(manifest.files).toContain("!dist/storage/opfs/power-loss-model.*");
    expect(manifest.files).toContain("!dist/storage/opfs/leader-test-helpers.*");
  });

  it("ships the 1.0 engine (src/next) while keeping its test harnesses out of the tarball", async () => {
    const manifest = JSON.parse(
      await readFile(join(repoRoot, "packages", "core", "package.json"), "utf8"),
    ) as { files?: string[]; exports?: Record<string, unknown> };
    expect(manifest.files).toContain("!dist/next/testing/**");
    expect(manifest.files).not.toContain("!dist/next/**");
    expect(Object.keys(manifest.exports ?? {}).filter((path) => path.includes("next"))).toEqual([]);
  });

  it("boots 1.0 browser conformance tests through published package subpaths", async () => {
    const workerEntry = await readFile(
      join(repoRoot, "packages", "core", "browser", "published-worker.ts"),
      "utf8",
    );
    expect(workerEntry).toContain('"@minnowdb/core/worker/auto"');
    for (const file of ["sql-differential-run.ts", "sqllogictest-run.ts"]) {
      const source = await readFile(join(repoRoot, "packages", "core", "browser", file), "utf8");
      expect(source, file).toContain('"@minnowdb/core/client"');
    }
  });

  it("uses a relative application worker wrapper around the published worker entry", async () => {
    const wrapper = await readFile(
      join(repoRoot, "apps", "site", "components", "playground", "minnow-worker.ts"),
      "utf8",
    );
    const consoleSource = await readFile(
      join(repoRoot, "apps", "site", "components", "playground", "console.tsx"),
      "utf8",
    );
    expect(wrapper).toContain('"@minnowdb/core/worker/auto"');
    expect(consoleSource).toContain('new URL("./minnow-worker.ts", import.meta.url)');
    expect(consoleSource).not.toContain('new URL("@minnowdb/core/worker');
  });
});

describe("published core tarball", () => {
  it("ships its JavaScript without comments and stays under the packed-size budget", async () => {
    // The prepack hook strips comments and compacts whitespace in dist/**.js, retaining names
    // and declaration documentation. A dry-run pack runs the hook the way a publish does, so this
    // proves the wiring rather than the script alone.
    const { stripComments } = (await import("./strip-dist-comments.mjs")) as {
      stripComments: (source: string) => string;
    };
    const stripped = stripComments(
      "/** doc */\nexport function f(a) {\n  // note\n  return a + 1; /* trailing */\n}\n",
    );
    expect(stripped).not.toMatch(/\/\*|\/\//u);
    expect(stripped).toMatch(/export/u);
    expect(stripped).toContain("return a+1");
    expect(stripped).toContain("function f(a)");
    expect(stripped).not.toContain("\n  ");
    const module = (await import(`data:text/javascript,${encodeURIComponent(stripped)}`)) as {
      f: (value: number) => number;
    };
    expect(module.f(41)).toBe(42);
    const started = performance.now();
    const reportPhase = (phase: string) => {
      if (process.env.MINNOW_PACKAGE_SHAPE_REPORT)
        console.info(
          JSON.stringify({ phase, milliseconds: Math.round(performance.now() - started) }),
        );
    };
    const coreRoot = join(repoRoot, "packages", "core");
    const manifest = JSON.parse(await readFile(join(coreRoot, "package.json"), "utf8")) as {
      scripts?: Record<string, string>;
      files?: string[];
    };
    expect(manifest.scripts?.prepack).toBe(
      "node ../../scripts/prepare-package.mjs --strip-comments",
    );
    const fixtureRoots = (await readdir(coreRoot, { withFileTypes: true })).filter(
      (entry) => entry.isFile() || entry.name === "dist",
    );
    // Every positive publish input must be in the reduced fixture, including root JSON.
    // A future directory/glob addition must update the fixture rather than pass vacuously.
    expect(
      manifest.files?.filter(
        (path) => !path.startsWith("!") && !fixtureRoots.some((entry) => entry.name === path),
      ),
    ).toEqual([]);
    // npm's prepack hook rewrites JavaScript. Pack an isolated copy so concurrent bundle and
    // declaration tests always read the original build, never partially rewritten files.
    const originalOptimizer = await readFile(
      join(coreRoot, "dist", "engine", "optimizer.js"),
      "utf8",
    );
    const isolatedRoot = await mkdtemp(join(tmpdir(), "minnow-package-shape-"));
    const isolatedCore = join(isolatedRoot, "packages", "core");
    try {
      await mkdir(isolatedCore, { recursive: true });
      // npm publishes root metadata and dist. Keep the ENTIRE dist tree, including every
      // excluded rebuild/test declaration, so all archive-exclusion checks remain real.
      // Source, browser fixtures and SQLLogicTest inputs never participate in prepack.
      let distFiles: string[] = [];
      for (const entry of fixtureRoots) {
        const source = join(coreRoot, entry.name);
        const destination = join(isolatedCore, entry.name);
        if (entry.name === "dist") distFiles = await cloneBuildTree(source, destination);
        else await copyFile(source, destination, constants.COPYFILE_FICLONE);
      }
      expect((await filesUnder(join(isolatedCore, "dist"))).sort()).toEqual(distFiles.sort());
      reportPhase("clone");
      await mkdir(join(isolatedRoot, "scripts"));
      for (const script of ["prepare-package.mjs", "strip-dist-comments.mjs"]) {
        await cp(join(repoRoot, "scripts", script), join(isolatedRoot, "scripts", script));
      }
      await symlink(join(repoRoot, "node_modules"), join(isolatedRoot, "node_modules"), "dir");
      const output = execFileSync("npm", ["pack", "--dry-run", "--json"], {
        cwd: isolatedCore,
        encoding: "utf8",
        stdio: ["ignore", "pipe", "ignore"],
      });
      reportPhase("pack");
      const [report] = JSON.parse(output.slice(output.indexOf("["))) as Array<{
        size: number;
        unpackedSize: number;
        files: Array<{ path: string }>;
      }>;
      const packedPaths = (report?.files ?? []).map(({ path }) => path);
      expect(packedPaths).not.toContain("dist/engine/query-cache.d.ts");
      expect(packedPaths).not.toContain("dist/testing/semantic-corpus.js");
      expect(packedPaths).not.toContain("dist/testing/maintenance-diagnostics.js");
      expect(packedPaths).toContain("dist/next/owner/entries/index.d.ts");
      expect(packedPaths.filter((path) => path.startsWith("dist/next/testing/"))).toEqual([]);
      expect(packedPaths.filter((path) => path.includes(".test-support."))).toEqual([]);
      for (const testOnly of [
        "dist/next/storage/conformance.js",
        "dist/next/storage/conformance.d.ts",
        "dist/next/storage/idb-scenarios.js",
        "dist/next/storage/idb-scenarios.d.ts",
        "dist/next/storage/kit.js",
        "dist/next/storage/kit.d.ts",
        "dist/next/write/directory-compat-api.js",
        "dist/next/write/directory-compat-api.d.ts",
        "dist/next/write/directory-frozen.js",
        "dist/next/write/directory-frozen.d.ts",
      ])
        expect(packedPaths).not.toContain(testOnly);
      // Every packed module and declaration must resolve all of its local imports within the tarball.
      expect(
        missingPackedImports(packedPaths, (path) => readFileSync(join(isolatedCore, path), "utf8")),
      ).toEqual([]);
      // Self-check: a packed file importing an unpacked relative file fails the check, by any kind
      // of import, and a declaration's too when only the JavaScript is packed.
      const sources: Record<string, string> = {
        "dist/a.js":
          'import { x } from "./gone.js"; const r = /`/u; export const y = () => [r, x, import("./late.js")];',
        "dist/a.d.ts": 'export type Y = import("./only-js.js").X; export * from "./gone.js";',
        "dist/only-js.js": "export {};",
      };
      expect(missingPackedImports(Object.keys(sources), (path) => sources[path] ?? "")).toEqual([
        "dist/a.js -> ./gone.js (dist/gone.js)",
        "dist/a.js -> ./late.js (dist/late.js)",
        "dist/a.d.ts -> ./only-js.js (dist/only-js.d.ts)",
        "dist/a.d.ts -> ./gone.js (dist/gone.d.ts)",
      ]);
      // prepare-package.mjs strips only the JavaScript it expects to ship; every shipped file
      // must come out stripped, so a too-wide skip rule fails here.
      const javaScript = (report?.files ?? []).filter(({ path }) => path.endsWith(".js"));
      for (let from = 0; from < javaScript.length; from += 16)
        await Promise.all(
          javaScript.slice(from, from + 16).map(async ({ path }) => {
            const shipped = await readFile(join(isolatedCore, path), "utf8");
            expect(shipped, path).not.toMatch(/^\s*(?:\/\*\*|\/\/)/mu);
          }),
        );
      reportPhase("inspect JavaScript");
      // Minnow 1.0 published tarball budgets (1.0 engine + shared SQL front end + declarations;
      // 0.x storage/worker/client runtimes and all test harnesses excluded).
      expect(report?.size, "packed bytes").toBeLessThanOrEqual(3_100_000);
      expect(report?.unpackedSize, "unpacked bytes").toBeLessThanOrEqual(13_500_000);
      const emitted = await readFile(join(isolatedCore, "dist", "engine", "optimizer.js"), "utf8");
      expect(emitted).not.toContain("/**");
      expect(emitted).not.toMatch(/^\s*\/\//mu);
      expect(await readFile(join(coreRoot, "dist", "engine", "optimizer.js"), "utf8")).toBe(
        originalOptimizer,
      );
    } finally {
      await rm(isolatedRoot, { recursive: true, force: true });
      reportPhase("cleanup");
    }
  }, 180_000);
});
