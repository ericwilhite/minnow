/**
 * The dependency rules that keep the storage contract clean, enforced as a test so a stray
 * import fails CI instead of quietly re-coupling the layers:
 *
 * 1. **The contract owes nothing to anyone.** `types.ts`, `snapshot.ts`, and
 *    `snapshot-stream.ts` are the whole
 *    vocabulary between engine and store, with `snapshot-format.ts` as their internal helper for
 *    which snapshot format a record needs; they may reach the block-format utilities and each
 *    other, never an adapter or the toolkit.
 * 2. **The toolkit is built on the contract alone.** `storage/toolkit/` may not import from
 *    any adapter — an adapter uses the toolkit, never the reverse.
 * 3. **The engine sees only the contract surface.** Engine, plan, and transaction sources
 *    import storage only through its public barrels (`storage/index.js`, `storage/types.js`,
 *    `storage/snapshot.js`, `storage/persistence.js`) — never an adapter's internals and never the toolkit. The one
 *    exception is the worker host's descriptor switch — the composition root — which
 *    dynamically imports exactly the three adapter entry modules, so a bundler can split them
 *    into their own chunks and an application ships only the store it opens.
 */
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

const SRC = join(import.meta.dirname, "..");

function sourceFiles(directory: string): string[] {
  const files: string[] = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) files.push(...sourceFiles(path));
    // Test files and test-only helpers (excluded from the published package by
    // `!dist/**/*.test-support.*`) may reach adapters directly; shipped code may not.
    else if (
      entry.name.endsWith(".ts") &&
      !entry.name.endsWith(".test.ts") &&
      !entry.name.endsWith(".test-support.ts")
    )
      files.push(path);
  }
  return files;
}

function importsOf(path: string): string[] {
  const source = readFileSync(path, "utf8");
  return [...source.matchAll(/(?:from|import)\s*\(?\s*"([^"]+)"/g)]
    .map((match) => match[1] ?? "")
    .filter((specifier) => specifier.startsWith("."));
}

describe("storage contract boundaries", () => {
  it("the contract imports nothing from adapters or the toolkit", () => {
    for (const file of ["types.ts", "snapshot.ts", "snapshot-stream.ts", "snapshot-format.ts"].map(
      (name) => join(SRC, "storage", name),
    )) {
      for (const specifier of importsOf(file)) {
        expect(
          [
            "./types.js",
            "./snapshot.js",
            "./snapshot-stream.js",
            "./snapshot-format.js",
            "../block-format/index.js",
            "../block-format/physical.js",
            "../block-format/types.js",
            "../block-format/unicode.js",
            "../date-value.js",
            // Import-free version-1 FTS limit constants shared by both engines.
            "../full-text/limits.js",
          ],
          `${file} imports ${specifier}`,
        ).toContain(specifier);
      }
    }
  });

  it("the shared full-text limits the contract may import stay import-free", () => {
    expect(importsOf(join(SRC, "full-text", "limits.ts"))).toEqual([]);
  });

  it("the toolkit imports only the contract, block-format, and itself", () => {
    for (const file of sourceFiles(join(SRC, "storage", "toolkit"))) {
      for (const specifier of importsOf(file)) {
        const allowed =
          specifier.startsWith("./") ||
          specifier === "../types.js" ||
          specifier === "../snapshot.js" ||
          specifier === "../../block-format/index.js" ||
          specifier === "../../date-value.js";
        expect(allowed, `${file} imports ${specifier}`).toBe(true);
      }
    }
  });

  it("the engine reaches storage only through its public surface", () => {
    // The composition roots are the only modules allowed to name the adapter entry modules: the
    // worker host names all three so its dynamic imports can code-split them, each per-store
    // worker factory names exactly the one adapter its entry bundles, and the auto factory names
    // the two durable adapters its descriptor can resolve to.
    const engine = join(SRC, "engine");
    const compositionRoots = new Map<string, readonly string[]>([
      [
        join(engine, "worker-host.ts"),
        ["storage/indexeddb.js", "storage/memory.js", "storage/opfs/index.js"],
      ],
      [join(engine, "worker-store-indexeddb.ts"), ["storage/indexeddb.js"]],
      [join(engine, "worker-store-memory.ts"), ["storage/memory.js"]],
      [join(engine, "worker-store-opfs.ts"), ["storage/opfs/index.js"]],
      [join(engine, "worker-store-auto.ts"), ["storage/indexeddb.js", "storage/opfs/index.js"]],
    ]);
    const layers = ["engine", "plan", "transactions"].map((name) => join(SRC, name));
    for (const file of layers.flatMap(sourceFiles)) {
      for (const specifier of importsOf(file)) {
        if (!specifier.includes("/storage/")) continue;
        const surface = specifier.replace(/^(\.\.\/)+/, "");
        const allowed = [
          "storage/index.js",
          "storage/types.js",
          "storage/snapshot.js",
          "storage/persistence.js",
        ];
        allowed.push(...(compositionRoots.get(file) ?? []));
        expect(allowed, `${file} imports ${specifier}`).toContain(surface);
      }
    }
  });
});
