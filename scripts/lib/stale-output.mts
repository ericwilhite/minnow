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
import { join } from "node:path";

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
 * The source a compiler output in `dist/` was emitted from, or null when none exists. Undefined
 * when the file is not compiler output at all, so it is never a deletion candidate.
 */
export function sourceFor(
  file: string,
  exists: (path: string) => boolean,
): string | null | undefined {
  const at = file.lastIndexOf("/dist/");
  if (at < 0) return undefined;
  const rest = `${file.slice(0, at)}/src/${file.slice(at + 6)}`;
  const map = rest.endsWith(".map") ? rest.slice(0, -4) : rest;
  const rule = EMITS.find(([output]) => map.endsWith(output));
  if (rule === undefined) return undefined;
  const [output, sources] = rule;
  const stem = map.slice(0, -output.length);
  return sources.map((source) => `${stem}${source}`).find(exists) ?? null;
}

/** Repository-relative outputs among `files` whose source is gone. */
export function staleOutputs(
  files: readonly string[],
  exists: (path: string) => boolean,
): string[] {
  return files.filter((file) => sourceFor(file, exists) === null);
}

/** Whether `path`, or any directory between `root` and it, is a symbolic link. */
function linked(root: string, path: string): boolean {
  let at = root;
  for (const part of path.split("/")) {
    at = join(at, part);
    if (lstatSync(at, { throwIfNoEntry: false })?.isSymbolicLink() === true) return true;
  }
  return false;
}

/**
 * Prunes every package's `dist/` and `next/dist/` under `root` (see the header); returns the
 * repository-relative files it deleted, each project's `.tsbuildinfo` included.
 */
export function pruneStaleOutputs(root: string): string[] {
  const exists = (path: string) => existsSync(join(root, path));
  const removed: string[] = [];
  const packages = join(root, "packages");
  if (!existsSync(packages) || linked(root, "packages")) return removed;
  for (const name of readdirSync(packages)) {
    for (const dist of [`packages/${name}/dist`, `packages/${name}/next/dist`]) {
      if (!exists(dist) || linked(root, dist)) continue;
      // Recursive listing does not descend into linked directories; linked files are skipped.
      const files = readdirSync(join(root, dist), { recursive: true, withFileTypes: true })
        .filter((entry) => entry.isFile())
        .map((entry) =>
          `${entry.parentPath}/${entry.name}`
            .slice(root.length + 1)
            .split("\\")
            .join("/"),
        );
      const stale = staleOutputs(files, exists);
      if (stale.length === 0) continue;
      const buildInfo = `${dist}/.tsbuildinfo`;
      if (exists(buildInfo)) {
        rmSync(join(root, buildInfo));
        removed.push(buildInfo);
      }
      for (const file of stale) rmSync(join(root, file));
      removed.push(...stale);
    }
  }
  return removed;
}
