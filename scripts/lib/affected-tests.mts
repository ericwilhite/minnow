/**
 * Chooses the unit test files a change can affect, for `npm run check:fast` and CI's
 * affected-test lane (scripts/fast-check.mts). It fails closed: a test whose inputs it cannot
 * see runs on every change.
 *
 * A test file is affected when any of these holds:
 *
 * - the file itself changed;
 * - its import graph reaches a changed file. The graph is the one Vite builds to run the test,
 *   with query suffixes (`?raw`) stripped, followed through the packages' built `dist/` back to
 *   the `src/` file each was compiled or copied from, through the run's setup files, and through
 *   modules named by `new URL("./x.ts", import.meta.url)` (workers, bundle entries);
 * - one of its modules names a changed path with `new URL(path, import.meta.url)`;
 * - it is opaque: a module in its graph reads checkout files with `node:fs`, starts processes or
 *   workers, runs a bundler or compiler, imports a computed specifier, or is built output with no
 *   source beside it, and is not declared in `DECLARED`. Its inputs are unknown, so it runs;
 * - it shares a reach campaign with an affected or changed file
 *   (packages/core/src/testing/reach-unions.ts): a union check needs every file of its campaign.
 *
 * A change to a global input (dependencies, compiler or test configuration) affects every file.
 * Selection only narrows what runs before merge; main runs the whole suite after.
 */
import { existsSync, readFileSync, statSync } from "node:fs";
import { dirname, join, relative, resolve } from "node:path";
import type { TestProject, Vitest } from "vitest/node";
import { REACH_UNIONS } from "../../packages/core/src/testing/reach-unions.ts";

/** Changes to these affect every test file. */
export const GLOBAL_INPUTS: readonly RegExp[] = [
  /^package-lock\.json$/u,
  /(^|\/)tsconfig[^/]*\.json$/u,
  /^vitest[^/]*\.config\.ts$/u,
  /^scripts\/(test-shards\.ts|test-parts\.mjs|reach-directory\.ts|pglite-snapshot(\.client)?\.ts|[^/]+\.setup\.ts|ci-install\.sh)$/u,
  /^\.github\/actions\//u,
];

/** A manifest change other than to `scripts` is global (dependencies, workspaces, exports). */
const MANIFEST = /^((packages|apps)\/[^/]+\/)?package\.json$/u;

/**
 * Modules that look opaque but whose every input the graph already sees. Each entry says why.
 * Add one only with that reason; an undeclared opaque module makes its tests run on every change.
 */
export const DECLARED: ReadonlyMap<string, string> = new Map([
  [
    "packages/core/src/testing/reach-union.ts",
    "reads and writes only the run's own reach directory, never checkout files",
  ],
  [
    "packages/core/src/next/write/directory-frozen.ts",
    "reads only ./fixtures/directory/ (named by new URL) and imports the frozen bundle it checks",
  ],
  [
    "packages/core/src/next/write/directory-current.test-support.ts",
    "bundles ./directory-compat-api.ts (named by new URL, so its graph is walked) and imports that bundle",
  ],
]);

/** What selection needs to know about one test file. */
export interface TestNode {
  /** Repository-relative path. */
  readonly file: string;
  /** Repository-relative files its import graph reaches, `dist/` mapped to `src/`. */
  readonly imports: readonly string[];
  /** Repository-relative files or directories its modules name with `new URL(…, import.meta.url)`. */
  readonly reads: readonly string[];
  /** The first undeclared opaque module in its graph and why, or null. */
  readonly opaque: string | null;
}

export interface Selection {
  /** Repository-relative test files to run, sorted. */
  readonly files: readonly string[];
  /** Why each selected file runs. */
  readonly reasons: ReadonlyMap<string, string>;
  /** The changed global input that made every file run, if any. */
  readonly global: string | null;
}

/**
 * A manifest whose only change is to `scripts` changes nothing a test imports or installs; any
 * other change to it is global. `before` and `after` are its text at the base and now, `null`
 * when absent. Tests that read a manifest are opaque and still run.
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
  /** Manifests whose only change is to `scripts` (`onlyScriptsChanged`). */
  inert: ReadonlySet<string> = new Set(),
): Selection {
  const reasons = new Map<string, string>();
  const global =
    changed.find(
      (file) =>
        GLOBAL_INPUTS.some((input) => input.test(file)) ||
        (MANIFEST.test(file) && !inert.has(file)),
    ) ?? null;
  if (global !== null) {
    for (const node of nodes) reasons.set(node.file, `global input ${global}`);
    return { files: [...reasons.keys()].sort(), reasons, global };
  }
  const changedSet = new Set(changed);
  for (const node of nodes) {
    const reason = ((): string | undefined => {
      if (changedSet.has(node.file)) return "changed";
      const imported = node.imports.find((file) => changedSet.has(file));
      if (imported !== undefined) return `imports ${imported}`;
      for (const read of node.reads) {
        const hit = changed.find((file) => file === read || file.startsWith(`${read}/`));
        if (hit !== undefined) return `reads ${hit}`;
      }
      if (node.opaque !== null && changed.length > 0) return `opaque: ${node.opaque}`;
      return undefined;
    })();
    if (reason !== undefined) reasons.set(node.file, reason);
  }
  const present = new Set(nodes.map((node) => node.file));
  for (const [campaign, { files, union }] of Object.entries(REACH_UNIONS)) {
    const members = [...files, union];
    // A changed member counts too: a deleted one is in no node, but its union must still run.
    if (!members.some((file) => reasons.has(file) || changedSet.has(file))) continue;
    for (const file of members)
      if (present.has(file) && !reasons.has(file)) reasons.set(file, `reach campaign ${campaign}`);
  }
  return { files: [...reasons.keys()].sort(), reasons, global };
}

/**
 * Built output → the file it was compiled or copied from: the same path with the last `dist/`
 * replaced by `src/`, as `.ts`, `.tsx`, `.mts`, or the same name (a copied JSON fixture). Null when
 * no such file exists, so the caller can treat it as opaque. Anything not under `dist/` is itself.
 */
export function sourceOf(file: string, exists: (path: string) => boolean): string | null {
  const at = file.lastIndexOf("/dist/");
  if (at < 0) return file;
  const rest = `${file.slice(0, at)}/src/${file.slice(at + 6)}`;
  const stem = rest.replace(/(\.d)?\.(m|c)?(j|t)s$/u, "");
  const candidates =
    stem === rest ? [rest] : [`${stem}.ts`, `${stem}.tsx`, `${stem}.mts`, `${stem}.js`];
  return candidates.find(exists) ?? null;
}

const URL_REFERENCE = /new URL\(\s*(["'`])([^"'`$]+)\1\s*,\s*import\.meta\.url\s*\)/gu;
const IMPORTS =
  /^\s*(import|export)\b[^;]*?from\s*["'][^"']+["'];?|import\(\s*["'][^"']+["']\s*\)/gmsu;
const FS = /from\s+["']node:fs(\/promises)?["']/u;
/** How a module finds checkout files once its imports are removed. */
const LOCATES_REPOSITORY_FILES =
  /import\.meta\.(url|dirname|filename)|process\.cwd\(\)|__dirname|["'`](\.\.?\/|packages\/|apps\/|scripts\/)/u;
const PROCESSES = /from\s+["']node:(child_process|worker_threads)["']/u;
const BUNDLERS = /from\s+["'](esbuild|rollup|vite|typescript)["']/u;
/** `import(` in expression position with a specifier that is not a string literal. */
const COMPUTED_IMPORT = /(?<=(?:\bawait|\breturn|=>|[=(,])\s*)import\(\s*(?!["'`])/u;

/** Whether a module's text reads files from the checkout. */
export function readsRepositoryFiles(text: string): boolean {
  return FS.test(text) && LOCATES_REPOSITORY_FILES.test(text.replace(IMPORTS, ""));
}

/** Why a module's inputs are invisible to the graph, or null. */
export function opacityOf(text: string): string | null {
  if (readsRepositoryFiles(text)) return "reads checkout files";
  if (PROCESSES.test(text)) return "starts processes or workers";
  if (BUNDLERS.test(text)) return "runs a bundler or compiler";
  if (COMPUTED_IMPORT.test(text)) return "imports a computed specifier";
  return null;
}

/**
 * Builds a `TestNode` for every test file of every project in a Vitest instance, from the module
 * graph Vite builds to run them. The packages must be built first: tests import their `dist/`.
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
        const transformed = /\.(c|m)?(t|j)sx?$/u.test(path)
          ? (environment.moduleGraph.getModuleById(path)?.transformResult ??
            (await environment.transformRequest(path)))
          : null;
        const imports = [...(transformed?.deps ?? []), ...(transformed?.dynamicDeps ?? [])].map(
          // The file, not the module ID: `./x.txt?raw` is x.txt.
          (dep) => (dep.startsWith("/@fs/") ? dep.slice(4) : join(root, dep)).replace(/\?.*$/u, ""),
        );
        const reads: string[] = [];
        for (const [, , target] of read(path).matchAll(URL_REFERENCE)) {
          if (target === undefined || !target.startsWith(".")) continue;
          const resolved = resolve(dirname(path), target);
          if (/\.(c|m)?(t|j)sx?$/u.test(resolved) && existsSync(resolved)) imports.push(resolved);
          // The repository root is a base for other paths; its readers are opaque.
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
  const walk = async (project: TestProject, start: readonly string[]) => {
    const seen = new Set<string>();
    const reads = new Set<string>();
    const visit = async (path: string): Promise<void> => {
      if (seen.has(path)) return;
      seen.add(path);
      const { imports, reads: named } = await edgesOf(project, path);
      for (const target of named) reads.add(repo(target));
      await Promise.all(imports.map(visit));
    };
    await Promise.all(start.map(visit));
    return { seen, reads };
  };
  const setup = new Map<string, Promise<{ seen: Set<string>; reads: Set<string> }>>();
  const setupOf = (project: TestProject) => {
    let found = setup.get(project.name);
    if (found === undefined) {
      const files = [...project.config.setupFiles, ...project.config.globalSetup].map((file) =>
        resolve(root, file),
      );
      found = walk(project, files);
      setup.set(project.name, found);
    }
    return found;
  };
  const exists = (path: string) => existsSync(join(root, path));
  return Promise.all(
    specs.map(async (spec) => {
      const own = await walk(spec.project, [spec.moduleId]);
      const shared = await setupOf(spec.project);
      const seen = new Set([...own.seen, ...shared.seen]);
      const file = repo(spec.moduleId);
      const imports = new Set<string>();
      let opaque: string | null = null;
      for (const path of seen) {
        const relativePath = repo(path);
        const source = sourceOf(relativePath, exists);
        if (source === null) opaque ??= `${relativePath}: built output with no source`;
        else if (source !== file) imports.add(source);
        if (
          !relativePath.includes("/dist/") &&
          !DECLARED.has(relativePath) &&
          !relativePath.endsWith(".json")
        ) {
          const why = opacityOf(read(path));
          if (why !== null) opaque ??= `${relativePath} ${why}`;
        }
      }
      return {
        file,
        imports: [...imports],
        reads: [...new Set([...own.reads, ...shared.reads])],
        opaque,
      };
    }),
  );
}
