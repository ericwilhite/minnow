/**
 * Chooses the unit test files a change can affect, for `npm run check:fast` and CI's fast lane
 * (scripts/fast-check.mts).
 *
 * A test file is affected when any of these holds:
 *
 * - the file itself changed;
 * - its import graph reaches a changed file. The graph is the one Vite builds to run the test,
 *   followed through the packages' built `dist/` entry points back to the `src/` file each was
 *   compiled from, and through `new URL("./x.ts", import.meta.url)` workers;
 * - one of its modules names a changed path with `new URL(path, import.meta.url)` (a fixture, a
 *   docs directory);
 * - it reads files with `node:fs` and is cheap (under `CHEAP_READER_MS` on the plain profile), so
 *   any file it might read is covered without guessing which;
 * - it reads files and its own test code names a changed file's base name;
 * - it shares a reach campaign with an affected file (packages/core/src/testing/reach-unions.ts):
 *   a union check needs every file of its campaign.
 *
 * A change to a global input (dependencies, compiler or test configuration, test setup) affects
 * every file. Selection only narrows what runs before merge; main runs the whole suite after.
 */
import { existsSync, readFileSync, statSync } from "node:fs";
import { basename, dirname, join, relative, resolve } from "node:path";
import type { TestProject, Vitest } from "vitest/node";
import { REACH_UNIONS } from "../../packages/core/src/testing/reach-unions.ts";

/** Changes to these affect every test file. */
export const GLOBAL_INPUTS: readonly RegExp[] = [
  /^package(-lock)?\.json$/u,
  /^(packages|apps)\/[^/]+\/package\.json$/u,
  /(^|\/)tsconfig[^/]*\.json$/u,
  /^vitest[^/]*\.config\.ts$/u,
  /^scripts\/(test-shards\.ts|test-parts\.mjs|reach-directory\.ts|pglite-snapshot(\.client)?\.ts|[^/]+\.setup\.ts|ci-install\.sh)$/u,
  /^\.github\/actions\//u,
];

/** File-reading tests under this many milliseconds (plain profile) always run. */
export const CHEAP_READER_MS = 10_000;

/** What selection needs to know about one test file. */
export interface TestNode {
  /** Repository-relative path. */
  readonly file: string;
  /** Repository-relative files its import graph reaches, `dist/` mapped to `src/`. */
  readonly imports: readonly string[];
  /** Repository-relative files or directories its modules name with `new URL(…, import.meta.url)`. */
  readonly reads: readonly string[];
  /**
   * Whether a source module in its graph imports `node:fs` and locates files in the checkout
   * (`readsRepositoryFiles`). `node:fs` on temporary directories alone does not count.
   */
  readonly readsFiles: boolean;
  /** The text of the file and of those modules, searched for changed files' base names. */
  readonly testCode: string;
}

export interface Selection {
  /** Repository-relative test files to run, sorted. */
  readonly files: readonly string[];
  /** Why each selected file runs. */
  readonly reasons: ReadonlyMap<string, string>;
  /** The changed global input that made every file run, if any. */
  readonly global: string | null;
}

const MODULE = /\.(c|m)?(t|j)sx?$|\.json$/u;

/**
 * A manifest whose only change is to `scripts` changes nothing a test imports or installs; any
 * other change to it (dependencies, workspaces, exports) is global. `before` and `after` are its
 * text at the base and now, `null` when absent.
 */
export function onlyScriptsChanged(before: string | null, after: string | null): boolean {
  if (before === null || after === null) return false;
  const strip = (text: string) => {
    const manifest = JSON.parse(text) as Record<string, unknown>;
    delete manifest.scripts;
    return JSON.stringify(manifest);
  };
  try {
    return strip(before) === strip(after);
  } catch {
    return false;
  }
}

export function selectTests(
  nodes: readonly TestNode[],
  changed: readonly string[],
  weight: (file: string) => number,
  /** Changed files that match a global input but provably change nothing tests see. */
  inert: ReadonlySet<string> = new Set(),
): Selection {
  const reasons = new Map<string, string>();
  const global =
    changed.find((file) => !inert.has(file) && GLOBAL_INPUTS.some((input) => input.test(file))) ??
    null;
  if (global !== null) {
    for (const node of nodes) reasons.set(node.file, `global input ${global}`);
    return { files: [...reasons.keys()].sort(), reasons, global };
  }
  const changedSet = new Set(changed);
  // Base names of changed files a module graph cannot see (fixtures, docs, data).
  const named = changed.filter((file) => !MODULE.test(file)).map((file) => basename(file));
  for (const node of nodes) {
    const reason = ((): string | undefined => {
      if (changedSet.has(node.file)) return "changed";
      const imported = node.imports.find((file) => changedSet.has(file));
      if (imported !== undefined) return `imports ${imported}`;
      for (const read of node.reads) {
        const hit = changed.find((file) => file === read || file.startsWith(`${read}/`));
        if (hit !== undefined) return `reads ${hit}`;
      }
      if (!node.readsFiles) return undefined;
      if (weight(node.file) < CHEAP_READER_MS) return "reads files (cheap, always runs)";
      const name = named.find((n) => node.testCode.includes(n));
      return name === undefined ? undefined : `names ${name}`;
    })();
    if (reason !== undefined) reasons.set(node.file, reason);
  }
  const present = new Set(nodes.map((node) => node.file));
  for (const [campaign, { files, union }] of Object.entries(REACH_UNIONS)) {
    const members = [...files, union];
    if (!members.some((file) => reasons.has(file))) continue;
    for (const file of members)
      if (present.has(file) && !reasons.has(file)) reasons.set(file, `reach campaign ${campaign}`);
  }
  return { files: [...reasons.keys()].sort(), reasons, global };
}

/** `packages/x/dist/a/b.js` (or `.d.ts`) → `packages/x/src/a/b.ts`; anything else unchanged. */
export function sourceOf(file: string): string {
  const match = /^(packages\/[^/]+)\/dist\/(.+?)(\.d)?\.(m?js|ts)$/u.exec(file);
  return match === null ? file : `${match[1] ?? ""}/src/${match[2] ?? ""}.ts`;
}

const URL_REFERENCE = /new URL\(\s*(["'`])([^"'`$]+)\1\s*,\s*import\.meta\.url\s*\)/gu;
const READS_FILES = /from\s+["']node:fs(\/promises)?["']/u;
/**
 * How a module finds files in the checkout, once its import statements are removed: relative to
 * itself, the working directory, or a repository path. A module that uses `node:fs` only on
 * temporary directories has none of these.
 */
const LOCATES_REPOSITORY_FILES =
  /import\.meta\.(url|dirname|filename)|process\.cwd\(\)|__dirname|["'`](\.\.?\/|packages\/|apps\/|scripts\/)/u;
const IMPORTS =
  /^\s*(import|export)\b[^;]*?from\s*["'][^"']+["'];?|import\(\s*["'][^"']+["']\s*\)/gmsu;

/** Whether a module's text reads files from the checkout (see `TestNode.readsFiles`). */
export function readsRepositoryFiles(text: string): boolean {
  return READS_FILES.test(text) && LOCATES_REPOSITORY_FILES.test(text.replace(IMPORTS, ""));
}
/**
 * Modules that import `node:fs` but read only what the run itself writes, never repository files:
 * the reach campaigns' per-run directory.
 */
const RUN_STATE_ONLY = new Set(["packages/core/src/testing/reach-union.ts"]);

/**
 * Builds a `TestNode` for every test file of every project in a Vitest instance, from the module
 * graph Vite builds to run them. Run after the packages are built: tests import them through
 * `dist/`.
 */
export async function testNodes(vitest: Vitest): Promise<TestNode[]> {
  const root = vitest.config.root;
  const repo = (path: string) => relative(root, path).split("\\").join("/");
  const specs = await vitest.globTestSpecifications();
  const text = new Map<string, string>();
  const read = (path: string) => {
    let value = text.get(path);
    if (value === undefined) {
      value = existsSync(path) && statSync(path).isFile() ? readFileSync(path, "utf8") : "";
      text.set(path, value);
    }
    return value;
  };
  // One walk per project; a module's own edges are the same for every test that reaches it.
  const edges = new Map<string, Promise<{ imports: string[]; reads: string[] }>>();
  const edgesOf = (project: TestProject, path: string) => {
    const key = `${project.name}\0${path}`;
    let found = edges.get(key);
    if (found === undefined) {
      found = (async () => {
        const environment = project.vite.environments.ssr;
        const transformed =
          environment.moduleGraph.getModuleById(path)?.transformResult ??
          (await environment.transformRequest(path));
        const imports = [...(transformed?.deps ?? []), ...(transformed?.dynamicDeps ?? [])].map(
          (dep) => (dep.startsWith("/@fs/") ? dep.slice(4) : join(root, dep)),
        );
        const reads: string[] = [];
        const runState = RUN_STATE_ONLY.has(repo(path));
        for (const [, , target] of runState ? [] : read(path).matchAll(URL_REFERENCE)) {
          if (target === undefined || target.startsWith("node:") || !target.startsWith("."))
            continue;
          const resolved = resolve(dirname(path), target);
          if (MODULE.test(resolved) && existsSync(resolved)) imports.push(resolved);
          // The repository root names a base for other paths, not a read of everything; a
          // module that reads under it imports `node:fs` and is a reader below.
          else if (repo(resolved) !== "") reads.push(resolved.replace(/\/$/u, ""));
        }
        return {
          imports: imports.filter((dep) => !dep.includes("node_modules") && existsSync(dep)),
          reads,
        };
      })();
      edges.set(key, found);
    }
    return found;
  };
  return Promise.all(
    specs.map(async (spec) => {
      const seen = new Set<string>();
      const reads = new Set<string>();
      const visit = async (path: string): Promise<void> => {
        if (seen.has(path)) return;
        seen.add(path);
        const { imports, reads: named } = await edgesOf(spec.project, path);
        for (const target of named) reads.add(repo(target));
        await Promise.all(imports.map(visit));
      };
      await visit(spec.moduleId);
      const file = repo(spec.moduleId);
      // Source modules in its graph that read files off disk (built `dist/` never does).
      const readers = [...seen].filter(
        (path) =>
          !repo(path).includes("/dist/") &&
          !RUN_STATE_ONLY.has(repo(path)) &&
          readsRepositoryFiles(read(path)),
      );
      return {
        file,
        imports: [...new Set([...seen].map((path) => sourceOf(repo(path))))].filter(
          (path) => path !== file,
        ),
        reads: [...reads],
        readsFiles: readers.length > 0,
        testCode: [spec.moduleId, ...readers].map(read).join("\n"),
      };
    }),
  );
}
