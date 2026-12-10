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
 * - it is opaque: a module in its graph (for built output, its source) imports the file system,
 *   starts processes or workers, runs a bundler or compiler, imports or requires a specifier that
 *   is not a string literal, or is built output with no source beside it, and is not declared in
 *   `DECLARED`. Its inputs are unknown, so it runs;
 * - it shares a reach campaign with an affected or changed file
 *   (packages/core/src/testing/reach-unions.ts): a union check needs every file of its campaign.
 *
 * A change to a global input (dependencies, compiler or test configuration) affects every file.
 * Selection only narrows what runs before merge; main runs the whole suite after.
 */
import { existsSync, readFileSync, statSync } from "node:fs";
import { dirname, join, relative, resolve } from "node:path";
import ts from "typescript";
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
    "scripts/reach-directory.ts",
    "global setup (a global input): creates and removes the run's temporary reach directory",
  ],
  [
    "scripts/pglite-snapshot.ts",
    "global setup (a global input): dumps a fresh PGlite data directory to a temporary file",
  ],
  [
    "scripts/pglite-snapshot.client.ts",
    "a global input; reads the run's PGlite snapshot, a temporary file unless " +
      "MINNOW_PGLITE_SNAPSHOT names one, which makes its consumers opaque in testNodes",
  ],
  [
    "packages/core/src/next/testing/replay-admission.test-support.ts",
    "uses node:fs only to append to MINNOW_HEAP_SUMMARY, an opt-in output file it never reads",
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

/** Whether a changed file affects every test (`inert`: manifests whose only change is `scripts`). */
export function isGlobalInput(file: string, inert: ReadonlySet<string> = new Set()): boolean {
  return (
    GLOBAL_INPUTS.some((input) => input.test(file)) || (MANIFEST.test(file) && !inert.has(file))
  );
}

export function selectTests(
  nodes: readonly TestNode[],
  changed: readonly string[],
  /** Manifests whose only change is to `scripts` (`onlyScriptsChanged`). */
  inert: ReadonlySet<string> = new Set(),
): Selection {
  const reasons = new Map<string, string>();
  const global = changed.find((file) => isGlobalInput(file, inert)) ?? null;
  const present = new Set(nodes.map((node) => node.file));
  // Without its union, a campaign's files would pass with nothing checking what they reached.
  const requireUnion = (campaign: string, union: string) => {
    if (!present.has(union))
      throw new Error(
        `reach campaign ${campaign} declares ${union}, which is not a test file here; ` +
          "update packages/core/src/testing/reach-unions.ts with the campaign",
      );
  };
  if (global !== null) {
    for (const node of nodes) reasons.set(node.file, `global input ${global}`);
    for (const [campaign, { union }] of Object.entries(REACH_UNIONS)) requireUnion(campaign, union);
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
  for (const [campaign, { files, union }] of Object.entries(REACH_UNIONS)) {
    const members = [...files, union];
    // A changed member counts too: a deleted one is in no node, but its union must still run.
    if (!members.some((file) => reasons.has(file) || changedSet.has(file))) continue;
    requireUnion(campaign, union);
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

/**
 * Built files whose source is gone, such as a deleted module's output or another branch's: an
 * incremental build never removes them, so tests and packing would load code the checkout lacks.
 * Every package's `dist/` is compiled from the `src/` beside it; `.tsbuildinfo` is the build's own.
 */
export function orphanedOutputs(
  files: readonly string[],
  exists: (path: string) => boolean,
): string[] {
  return files.filter(
    (file) =>
      file.includes("/dist/") && !file.endsWith(".tsbuildinfo") && sourceOf(file, exists) === null,
  );
}

const URL_REFERENCE = /new URL\(\s*(["'`])([^"'`$]+)\1\s*,\s*import\.meta\.url\s*\)/gu;
const FILES = new Set(["node:fs", "node:fs/promises", "fs", "fs/promises"]);
const PROCESSES = new Set([
  "node:child_process",
  "node:worker_threads",
  "child_process",
  "worker_threads",
]);
const BUNDLERS = new Set(["esbuild", "rollup", "vite", "typescript"]);
/** CommonJS loaders: Vite's graph has no edge for what `require` loads. */
const LOADERS = new Set(["node:module", "module"]);

/** Whether an identifier names a member (`x.require`, `{ require: … }`) rather than a binding. */
function isMemberName(node: ts.Identifier): boolean {
  const parent = node.parent;
  return (
    (ts.isPropertyAccessExpression(parent) ||
      ts.isPropertyAssignment(parent) ||
      ts.isPropertyDeclaration(parent) ||
      ts.isPropertySignature(parent) ||
      ts.isMethodDeclaration(parent) ||
      ts.isMethodSignature(parent)) &&
    parent.name === node
  );
}

/**
 * Why a module's inputs are invisible to the graph, or null, read from its syntax: it imports
 * the file system (any path it reads, relative to anything, may be a checkout file), starts
 * processes or workers, runs a bundler or compiler, or imports or requires a specifier that is not
 * a plain string literal.
 */
export function opacityOf(text: string, fileName = "module.ts"): string | null {
  const source = ts.createSourceFile(fileName, text, ts.ScriptTarget.Latest, true);
  const found = new Set<string>();
  const specifier = (name: string) => {
    if (FILES.has(name)) found.add("reads files");
    else if (PROCESSES.has(name)) found.add("starts processes or workers");
    else if (BUNDLERS.has(name)) found.add("runs a bundler or compiler");
    else if (LOADERS.has(name)) found.add("loads modules with require");
  };
  const literal = (node: ts.Node | undefined) =>
    node !== undefined && (ts.isStringLiteral(node) || ts.isNoSubstitutionTemplateLiteral(node));
  const visit = (node: ts.Node): void => {
    if (
      (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) &&
      node.moduleSpecifier !== undefined &&
      ts.isStringLiteral(node.moduleSpecifier)
    )
      specifier(node.moduleSpecifier.text);
    else if (ts.isIdentifier(node) && node.text === "require" && !isMemberName(node))
      // Any value use: `require(...)`, `require.resolve(...)`, or `require` passed along.
      found.add("loads modules with require");
    else if (ts.isCallExpression(node)) {
      if (node.expression.kind === ts.SyntaxKind.ImportKeyword) {
        const [first] = node.arguments;
        if (!literal(first)) found.add("imports a computed specifier");
        else if (first !== undefined) specifier((first as ts.StringLiteral).text);
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(source);
  for (const why of [
    "reads files",
    "starts processes or workers",
    "runs a bundler or compiler",
    "imports a computed specifier",
    "loads modules with require",
  ])
    if (found.has(why)) return why;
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
  // A snapshot path set by hand can reach any file, through links too; its consumers always run.
  const snapshot = (process.env.MINNOW_PGLITE_SNAPSHOT ?? "").trim();
  const snapshotOverride = snapshot !== "" && snapshot !== "off";
  const opacity = new Map<string, string | null>();
  const opacityOfSource = (source: string) => {
    let why = opacity.get(source);
    if (why === undefined) {
      why = opacityOf(read(join(root, source)), source);
      opacity.set(source, why);
    }
    return why;
  };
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
        if (source === null) {
          opaque ??= `${relativePath}: built output with no source`;
          continue;
        }
        if (source !== file) imports.add(source);
        // Built output runs its source's code: judge the source.
        if (!DECLARED.has(source) && !source.endsWith(".json")) {
          const why = opacityOfSource(source);
          if (why !== null) opaque ??= `${source} ${why}`;
        }
      }
      if (snapshotOverride && imports.has("scripts/pglite-snapshot.client.ts"))
        opaque ??= "reads the snapshot MINNOW_PGLITE_SNAPSHOT names";
      const reads = new Set([...own.reads, ...shared.reads]);
      return {
        file,
        imports: [...imports],
        reads: [...reads],
        opaque,
      };
    }),
  );
}
