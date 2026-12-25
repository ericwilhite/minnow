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

/**
 * Returns every local relative import/export/reference inside a packed `.js` or `.d.ts` file whose
 * resolved target is not present in `packed`. Declaration imports written with `.js` resolve to
 * their sibling `.d.ts` (NodeNext convention) or `.js` if present.
 */
function missingPackedImports(
  packedPaths: readonly string[],
  readSource: (path: string) => string,
): string[] {
  const packed = new Set(packedPaths);
  const missing: string[] = [];
  for (const file of packedPaths) {
    const isDecl = file.endsWith(".d.ts");
    const isJs = file.endsWith(".js");
    if (!isDecl && !isJs) continue;
    const info = ts.preProcessFile(readSource(file), true, true);
    const specifiers = [
      ...info.importedFiles.map((entry) => entry.fileName),
      ...info.referencedFiles.map((entry) => entry.fileName),
    ];
    for (const specifier of specifiers) {
      if (!specifier.startsWith("./") && !specifier.startsWith("../")) continue;
      const clean = specifier.split(/[?#]/u)[0] ?? specifier;
      const resolved = posix.normalize(posix.join(posix.dirname(file), clean));
      if (isDecl) {
        const candidates = resolved.endsWith(".js")
          ? [resolved.replace(/\.js$/u, ".d.ts"), resolved]
          : resolved.endsWith(".d.ts")
            ? [resolved]
            : [`${resolved}.d.ts`, resolved];
        if (!candidates.some((candidate) => packed.has(candidate)))
          missing.push(`${file} -> ${specifier} (${candidates[0] ?? resolved})`);
      } else if (!packed.has(resolved)) {
        missing.push(`${file} -> ${specifier} (${resolved})`);
      }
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
      // Self-check: a packed file importing an unpacked relative file fails the check.
      expect(
        missingPackedImports(["dist/a.js", "dist/a.d.ts"], (path) =>
          path.endsWith(".js")
            ? 'import { x } from "./missing.js"; export const y = x;'
            : 'import type { X } from "./missing.js"; export type Y = X;',
        ),
      ).toEqual([
        "dist/a.js -> ./missing.js (dist/missing.js)",
        "dist/a.d.ts -> ./missing.js (dist/missing.d.ts)",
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
      // Existing publication budgets also cover declaration pruning. Raised from 870,000 and
      // 4,300,000 with 0.10.1's coordination and recovery fixes, then to 920,000 and 4,500,000
      // when the interaction-plan simulator joined the published testing entry, then to 955,000
      // with the 0.16.0 audit (951,556 measured), then lowered to 954,000 when shared engine
      // helpers replaced duplicated copies (953,067 measured), and raised to 960,000 for PostgreSQL
      // datetime and interval text (959,373 measured), 961,000 with full-text fold coverage
      // (960,174 measured), 962,000 with UNIQUE builds under writes (961,154 measured), 973,000
      // with the single-row write paths and delta merges (972,128 measured), 978,000 with the
      // storage commit-path costs (977,096 measured), 980,000 with the engine's batch-write
      // paths (979,032 measured), 982,000 with TIMESTAMP columns without time zone (981,457
      // measured), 995,000 with packed segments (994,119 measured), and 1,001,000 with the
      // correctness audit (1,000,105 measured), then 1,005,000 for offline identity APIs
      // (about 1,004,000 measured), 1,007,000 for ordered live aggregate output (1,006,355
      // measured), 1,011,000 when older tabs step aside for a newer build (1,010,358
      // measured), and 1,012,000 when a swept spill owner takes its pages and the conformance kit
      // checks it (1,011,923 measured), then 1,014,000 with typed integer execution
      // (1,013,733 measured), then 1,015,000 when the parser learned to record declared numeric
      // widths for the rebuild core's lowering (1,014,321 measured), then 1,016,500 with the
      // PostgreSQL name-resolution and DISTINCT ON fixes (1,015,868 measured), then 1,017,750 with
      // the transaction-mode grammar and READ ONLY enforcement (1,017,120 measured), then
      // 1,018,250 with PostgreSQL's name, argument and comment errors (1,017,725 measured), then
      // 1,019,500 for the 0.20.0 SQL fixes (1,019,104 measured);
      // ratchets, not targets.
      // Integrated release/lowering front end: 1,021,845 packed bytes; cap raised to 1,022,500.
      // Frame compatibility metadata adds 402 packed bytes (SQL matrix + PostgreSQL profile),
      // taking cd21ba42's 1,022,296 bytes to 1,022,698. Counterfactual packs replacing only
      // those JSON files recover the baseline; no next/ or test files ship. Keep 302 bytes
      // of headroom without changing the unpacked budget or worker/client bundle caps.
      // Timestamp source/precision admission: 1,023,032 packed / 4,434,467 unpacked
      // (+200 / +734 versus JSON_TABLE metadata alone). The packed cap is exceeded by
      // 32 bytes: raise it once by 250 bytes; leave the unpacked cap and isolation checks.
      // Native-only interval/series provenance: 1,023,531 packed / 4,436,274 unpacked
      // (+499 / +1,807 versus eef0ee76). No next/ or test files ship. Raise packed once
      // by 500; keep the unpacked cap and every package-isolation assertion.
      // Native JSON call provenance: 1,024,131 packed bytes. Raise packed cap once by 500;
      // rebuild code/tests stay excluded, and unpacked/isolation limits remain unchanged.
      // Shipped lazy LAG/LEAD offsets and defaults (engine/window-inputs.ts) on top of that:
      // 1,024,395 packed bytes. Raise packed cap once by 500; other limits unchanged.
      // Aggregate/record provenance: 1,024,526 packed bytes (+395). Raise once by 500;
      // unpacked and package-isolation budgets stay unchanged; next/ and tests do not ship.
      // Reviewed record identity: 1,025,206 packed bytes (+680); raise once by 750.
      // Unpacked and isolation budgets stay unchanged; no next/ or test output ships.
      // Rebased onto main92b8e192: 1,025,470 packed / 4,442,940 unpacked bytes.
      // Combined packed cap is +750 over main (1,024,750); no further increase.
      // Keep every unpacked/isolation limit; next/ and tests remain excluded.
      // Shared full-text search leaf (tokenizer/renderer/scorer used by both engines):
      // 1,026,368 packed bytes (+868). Raise once by 1,000; other limits unchanged.
      // Catalog/type/identifier/CTE provenance: 1,027,594 packed / 4,449,807 unpacked.
      // Raise once by 1,500 over main; unpacked/isolation budgets and next/ exclusion stay.
      // Exact native FK provenance, schema-action comparison and matrix classification:
      // 1,028,455 packed bytes. Raise packed once by 500; unpacked/isolation caps stay.
      // Native display-label provenance: 1,028,540 packed bytes (40 over the old cap).
      // Raise packed once by 250; unpacked/isolation caps and next/ exclusion stay.
      // Copy-meter hooks for metered native trigger preparation and linear typing: 1,029,643 packed bytes.
      // Raise packed once by 1,250; unpacked/download/isolation limits stay unchanged.
      // Interaction simulator's listed-gap hook and SQLSTATE judging for the next/ driver
      // (testing/interaction-simulator.ts): 1,030,160 packed bytes (+517 over main
      // 1,029,643). Raise packed once by 1,000; unpacked/isolation limits stay unchanged.
      // #99 shared prefix-minus predicate and cast-postfix probe metadata: 1,031,146 packed bytes.
      // Raise the packed cap by 250; the unpublished engine and all tests remain excluded.
      // #109 one seam for engine-made names: 1,033,902 packed bytes (+2,756 over main 1,031,146),
      // unpacked +9,073: engine/minted-names.d.ts +3,979 (its docs ship), minted-names.js +2,810,
      // query.js +1,146, plan/model.d.ts +418, sql-feature-matrix.json +356, query.d.ts +265,
      // optimizer.js +131, row-locking.js -32. Raise packed once by 2,750 over main's cap;
      // unpacked/isolation limits stay unchanged and next/ does not ship.
      // #110 escape strings read as PostgreSQL does under next/: 1,036,403 packed bytes (+2,501
      // over main 20db82c5's 1,033,902), unpacked +7,465 (stripped, as packed):
      // engine/escape-strings.js +5,764 (new; the one decoder), query.js +1,701 (E'…' and U&'…'
      // routed through it). Raise packed once by 2,500; unpacked/isolation limits stay.
      // #111 foreign-key support and the simulator's dropColumnTakesOwnObjects: 1,036,789 packed
      // bytes (+386 over main a1068192's 1,036,403), unpacked +1,615: the simulator option's
      // docs and code, minted-names (setNativeNames, the support-index kind) and query.js.
      // Raise packed once by 300; unpacked/isolation limits stay.
      // #118 string constants continued across a newline under next/: at most 1,037,113 packed
      // bytes (the head, +324 over main ea9ab8b6's 1,036,789), unpacked +1,001: the continuation
      // scan in escape-strings.js and query.js, and the quote-continuation.js leaf the text
      // classifiers share. Raise packed once by 400; unpacked/isolation limits stay.
      // #156 NUMERIC modifiers and binding order: 1,041,109 packed / 4,495,713 unpacked
      // (+3,996 / +13,377 over b83e5d91). The shared front end accounts for the growth;
      // next/ stays excluded, and the unpacked and isolation limits still fit.
      // DEV-1168 private-mode auto-store fallback and choice-store repair (engine/auto-store.js,
      // storage/opfs/store.js): 1,042,030 packed bytes (+921 over #156; 530 bytes over cap).
      // Raise packed once by 750; unpacked/isolation limits stay and next/ stays excluded.
      // #221 1.0 Schema DSL full parity + #222 1.0 MERGE/DDL recordDeclaredTypes hooks
      // (engine/schema.js, engine/schema-wire.js, engine/database.js, engine/query.js,
      // engine/catalog-ddl-sources.js); next/ stays excluded.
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
