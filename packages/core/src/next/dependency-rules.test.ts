/**
 * The module rules of the new core (next/README.md, "Dependency rules"), enforced so a stray
 * import fails CI instead of quietly coupling tracks:
 *
 * 1. Nothing outside `next/` imports `next/` until cut-over, except the test and tool code of
 *    `testing/`, which the package does not ship.
 * 2. Inside `next/`, a module imports only the modules its layer allows (`ALLOWED`).
 * 3. Outside `next/`, non-test sources import the old code only as `import type`, except the
 *    modules that are bridges by design: `lower/` (calls the front end), `owner/` (the composition
 *    root) and `testing/` (the differential adapter).
 */
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join, relative, resolve, sep } from "node:path";
import { describe, expect, it } from "vitest";

const SRC = join(import.meta.dirname, "..");
const NEXT = import.meta.dirname;

/** Module → the next/ modules it may import ("." is the top-level types.ts). */
const ALLOWED: Readonly<Record<string, readonly string[]>> = {
  ".": [],
  hash: [],
  vector: ["."],
  storage: [".", "hash"],
  format: [".", "hash", "storage", "memory"],
  page: [".", "hash", "vector", "keys", "storage", "format", "memory"],
  spill: ["hash", "storage"],
  memory: [".", "vector"],
  keys: [".", "hash", "vector", "memory"],
  ir: [".", "vector"],
  // Storage access contracts (track B3): the write path implements them; the executor, lowering
  // and the owner consume them.
  access: [".", "vector", "keys", "storage", "format", "memory"],
  // Tracks — their layer, fixed now (write and lower are not written yet):
  exec: [".", "hash", "vector", "keys", "ir", "memory", "spill", "access", "page"],
  write: [".", "hash", "vector", "keys", "storage", "format", "memory", "access", "page"],
  lower: [".", "ir", "vector", "access"],
  // B8 is an owner-adjacent consumer; owner references here are contracts only.
  live: [".", "access", "memory", "storage", "owner"],
  owner: [
    "live",
    ".",
    "access",
    "keys",
    "hash",
    "vector",
    "storage",
    "format",
    "page",
    "spill",
    "memory",
    "ir",
    "exec",
    "write",
    "lower",
  ],
  testing: [
    "live",
    ".",
    "access",
    "keys",
    "hash",
    "vector",
    "storage",
    "format",
    "page",
    "spill",
    "memory",
    "ir",
    "exec",
    "write",
    "lower",
    "owner",
  ],
};
// Representation-neutral leaves shared with the front end or the old engine.
const SHARED_LEAVES = new Set([
  join(SRC, "date-value.js"),
  // The base every Minnow error extends; the front end's SqlCompileError is branded with it too.
  join(SRC, "minnow-error.js"),
  // How a message renders an engine-made name; PlanningError uses it without the front end.
  join(SRC, "display-names.js"),
  join(SRC, "numeric-input.js"),
  join(SRC, "numeric-math.js"),
  // The pattern of LIKE and SIMILAR TO with a computed ESCAPE, the same in both engines.
  join(SRC, "like-escape.js"),
  // The one seam for engine-made names (#109): it imports only display-names, so next/'s storage
  // catalog mints the name of a foreign key's support index without loading the SQL front end
  // (#111).
  join(SRC, "engine", "minted-names.js"),
  ...["semantics.js", "limits.js"].map((name) => join(SRC, "full-text", name)),
]);

// What a non-bridge next/ source may import from a shared leaf that exports more: minted-names
// also exports setNativeNames, the 0.x front end's process-wide mode switch (#111 r2 gate F4).
const LEAF_NAMES: ReadonlyMap<string, ReadonlySet<string>> = new Map([
  [join(SRC, "engine", "minted-names.js"), new Set(["mint"])],
]);

const BRIDGES = new Set(["lower", "owner", "testing"]);

function sourceFiles(directory: string): string[] {
  const files: string[] = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isDirectory()) files.push(...sourceFiles(path));
    else if (entry.name.endsWith(".ts")) files.push(path);
  }
  return files;
}

interface ImportEdge {
  readonly target: string;
  readonly typeOnly: boolean;
  /** The names a `{ … }` clause imports; null for any other form (`*`, default, bare). */
  readonly names: readonly string[] | null;
}

function importsOf(path: string): ImportEdge[] {
  const source = readFileSync(path, "utf8");
  return [...source.matchAll(/^(import|export)(\s+type)?[^;]*?["']([^"']+)["']/gmu)]
    .filter((match) => (match[3] ?? "").startsWith("."))
    .map((match) => {
      const clause = /^(?:import|export)(?:\s+type)?\s*\{([^}]*)\}\s*from\s*["']/u.exec(match[0]);
      return {
        target: resolve(dirname(path), match[3] ?? ""),
        typeOnly: match[2] !== undefined,
        names:
          clause === null
            ? null
            : (clause[1] ?? "")
                .split(",")
                .map((name) => name.trim().split(/\s+as\s+/u)[0] ?? "")
                .filter((name) => name !== ""),
      };
    });
}

function moduleOf(path: string): string {
  const parts = relative(NEXT, path).split(sep);
  return parts.length === 1 ? "." : (parts[0] ?? ".");
}

const inNext = (path: string) => path.startsWith(NEXT + sep);

describe("next/ dependency rules", () => {
  it("no shipped module outside next/ imports it", () => {
    const testing = join(SRC, "testing") + sep;
    const shipped = sourceFiles(SRC).filter((path) => !inNext(path) && !path.startsWith(testing));
    for (const file of shipped)
      for (const edge of importsOf(file))
        expect(inNext(edge.target), `${relative(SRC, file)} imports next/`).toBe(false);
  });

  it("every next/ module imports only what its layer allows", () => {
    for (const file of sourceFiles(NEXT)) {
      const module = moduleOf(file);
      const allowed = ALLOWED[module];
      expect(allowed, `next/${module} has no declared layer`).toBeDefined();
      for (const edge of importsOf(file).filter((candidate) => inNext(candidate.target))) {
        const target = moduleOf(edge.target);
        if (target === module) continue;
        if (module === "live" && target === "owner")
          expect(edge.typeOnly, "live may depend only on owner contracts").toBe(true);
        // R23.5 owns the worker scheduler here. The write path also raises the executor's
        // `ExecutionError` (exec/errors.ts imports nothing of next/): a value past the stored
        // limit is refused as 54000 (write/columns.ts `valueTooLarge`). No other write -> exec edge.
        if (
          module === "write" &&
          (edge.target === join(NEXT, "exec/pipeline.js") ||
            edge.target === join(NEXT, "exec/errors.js"))
        )
          continue;
        expect(allowed, `${relative(SRC, file)} imports next/${target}`).toContain(target);
      }
    }
  });

  it("shared leaves have only neutral transitive dependencies", () => {
    const allowed = new Set([...SHARED_LEAVES, join(SRC, "block-format/unicode.js")]);
    for (const target of allowed) {
      const file = target.replace(/\.js$/, ".ts");
      for (const edge of importsOf(file))
        expect(allowed.has(edge.target), `${file} imports ${edge.target}`).toBe(true);
    }
  });

  it("non-bridge next/ sources use the old code only as types", () => {
    for (const file of sourceFiles(NEXT)) {
      if (BRIDGES.has(moduleOf(file)) || file.endsWith(".test.ts")) continue;
      for (const edge of importsOf(file).filter(
        (candidate) => !inNext(candidate.target) && !SHARED_LEAVES.has(candidate.target),
      ))
        expect(edge.typeOnly, `${relative(SRC, file)} imports ${relative(SRC, edge.target)}`).toBe(
          true,
        );
      for (const edge of importsOf(file)) {
        const allowed = LEAF_NAMES.get(edge.target);
        if (allowed === undefined || edge.typeOnly) continue;
        const what = `${relative(SRC, file)} imports ${String(edge.names ?? "*")} from ${relative(SRC, edge.target)}`;
        expect(edge.names, what).not.toBeNull();
        for (const name of edge.names ?? []) expect(allowed.has(name), what).toBe(true);
      }
    }
  });
});
