/**
 * Deletes compiler output in the packages' `dist/` trees whose source is gone, such as a deleted
 * module's output or another branch's. An incremental `tsc -b` never removes it, so tests and
 * packing would load code the checkout lacks.
 *
 * Only files the compiler writes are candidates, each matched to its source by TypeScript's exact
 * emit mapping; anything else in `dist/` (packaging metadata such as `.npmignore`) stays. A tree
 * reached through a symbolic link is left alone. Deleting any output also deletes its project's
 * `.tsbuildinfo`: kept, it would tell the next build every output is current, so a project whose
 * sources come back (switching back to a branch) would never emit them again.
 */
import { existsSync, lstatSync, readdirSync, rmSync } from "node:fs";
import { join, relative, sep } from "node:path";

/** Output suffix → the source suffixes that emit it (`.d.ts` before `.ts`: longest first). */
const EMITS: ReadonlyArray<readonly [string, readonly string[]]> = [
  [".d.mts", [".mts"]],
  [".d.cts", [".cts"]],
  [".d.ts", [".ts", ".tsx"]],
  [".mjs", [".mts"]],
  [".cjs", [".cts"]],
  [".js", [".ts", ".tsx"]],
  // Copied as is (`resolveJsonModule` fixtures named in a tsconfig's include).
  [".json", [".json"]],
];

/**
 * The source an output was emitted from, both as path segments relative to their roots (`dist/`
 * and the `src/` beside it), or null when none exists. Undefined when the file is not compiler
 * output at all, so it is never a deletion candidate.
 */
export function sourceFor(
  output: readonly string[],
  exists: (source: readonly string[]) => boolean,
): readonly string[] | null | undefined {
  const name = output.at(-1) ?? "";
  const base = name.endsWith(".map") ? name.slice(0, -4) : name;
  const rule = EMITS.find(([suffix]) => base.endsWith(suffix));
  if (rule === undefined) return undefined;
  const [suffix, sources] = rule;
  const stem = base.slice(0, -suffix.length);
  return (
    sources
      .map((source) => [...output.slice(0, -1), `${stem}${source}`])
      .find((path) => exists(path)) ?? null
  );
}

/** Whether `path`, or any directory between `root` and it, is a symbolic link. */
function linked(root: string, parts: readonly string[]): boolean {
  let at = root;
  for (const part of parts) {
    at = join(at, part);
    if (lstatSync(at, { throwIfNoEntry: false })?.isSymbolicLink() === true) return true;
  }
  return false;
}

/**
 * Prunes every package's `dist/` and `next/dist/` under `root` (see the header); returns the
 * absolute paths it deleted, each pruned project's `.tsbuildinfo` included.
 */
export function pruneStaleOutputs(root: string): string[] {
  const removed: string[] = [];
  const packages = join(root, "packages");
  if (!existsSync(packages) || linked(root, ["packages"])) return removed;
  for (const name of readdirSync(packages)) {
    for (const project of [[name], [name, "next"]]) {
      const parts = ["packages", ...project];
      const dist = join(root, ...parts, "dist");
      const src = join(root, ...parts, "src");
      if (!existsSync(dist) || linked(root, [...parts, "dist"])) continue;
      // Recursive listing does not descend into linked directories; linked files are skipped.
      // Each file keeps its own absolute path for deletion; segments only locate its source.
      const stale = readdirSync(dist, { recursive: true, withFileTypes: true })
        .filter((entry) => entry.isFile())
        .map((entry) => join(entry.parentPath, entry.name))
        .filter(
          (file) =>
            sourceFor(relative(dist, file).split(sep), (source) =>
              existsSync(join(src, ...source)),
            ) === null,
        );
      if (stale.length === 0) continue;
      const buildInfo = join(dist, ".tsbuildinfo");
      if (existsSync(buildInfo)) {
        rmSync(buildInfo);
        removed.push(buildInfo);
      }
      for (const file of stale) rmSync(file);
      removed.push(...stale);
    }
  }
  return removed;
}
