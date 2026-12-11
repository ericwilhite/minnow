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
 * `REACH` (testing/reach.ts) is a list of constants that almost every test imports and most changes
 * add to. When a change to it touches only top-level constants (`reachChange`), it affects only the
 * tests whose graph names one of them (`selectTests`' `reach`); any other change to it affects
 * every test that imports it, as for any other file.
 *
 * A change to a global input (dependencies, compiler or test configuration) affects every file.
 * Selection only narrows what runs before merge; main runs the whole suite after.
 */
import { existsSync, readFileSync, statSync } from "node:fs";
import { dirname, join, relative, resolve } from "node:path";
import ts from "typescript";
import type { TestProject, Vitest } from "vitest/node";
import { REACH_UNIONS } from "../../packages/core/src/testing/reach-unions.ts";

/** The declared reach constants (`reachChange`). */
export const REACH = "packages/core/src/testing/reach.ts";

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

/** How a constants-only change to `REACH` narrows selection (`reachChange`). */
export interface ReachChange {
  /** The changed constants, with every constant whose value is built from one of them. */
  readonly names: ReadonlySet<string>;
  /** A graph file's text as it is now; null when it cannot be read, which counts as naming all. */
  readonly text: (file: string) => string | null;
}

/** A specifier naming the reach module, up to its closing quote or query. */
const REACH_SPECIFIER = "[\"'`][^\"'`]*/reach(?:\\.js|\\.ts)?";
/** Imports or re-exports of named reach constants, which the name lookup sees. */
const NAMED_REACH = new RegExp(
  "(?:import|export)\\s+(?:type\\s+)?\\{[^}]*\\}\\s*from\\s*" + REACH_SPECIFIER + "[\"'`]",
  "gu",
);
const ANY_REACH = new RegExp(REACH_SPECIFIER + "[\"'`?]", "u");

/**
 * Whether a module could read `REACH`'s constants without naming them. It fails closed: any mention
 * of the module other than a named import or re-export counts (`import * as`, `export *`,
 * `import(`, `vi.importActual`, `vi.mock` with its original, a `?raw` query), as does a glob. A
 * test with one in its graph counts as naming every constant.
 */
function readsReachWhole(text: string): boolean {
  return /import\.meta\.glob/u.test(text) || ANY_REACH.test(text.replace(NAMED_REACH, ""));
}

export function selectTests(
  nodes: readonly TestNode[],
  changed: readonly string[],
  /** Manifests whose only change is to `scripts` (`onlyScriptsChanged`). */
  inert: ReadonlySet<string> = new Set(),
  /** Set when `REACH` changed only in its constants: it then affects only tests that name one. */
  reach: ReachChange | null = null,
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
  const narrow = reach !== null && changedSet.has(REACH);
  const importsReach = new Set(
    nodes.filter((node) => node.imports.includes(REACH)).map((node) => node.file),
  );
  /** The first changed reach constant a file names, or `*` when it may read any of them. */
  const namedIn = new Map<string, string | undefined>();
  const named = (file: string): string | undefined => {
    if (namedIn.has(file)) return namedIn.get(file);
    const name = nameIn(file);
    namedIn.set(file, name);
    return name;
  };
  const nameIn = (file: string): string | undefined => {
    if (reach === null || file === REACH) return undefined;
    const text = reach.text(file);
    if (text === null || readsReachWhole(text)) return "*";
    for (const name of reach.names) if (text.includes(name)) return name;
    return undefined;
  };
  for (const node of nodes) {
    const reason = ((): string | undefined => {
      if (changedSet.has(node.file)) return "changed";
      const imported = node.imports.find(
        (file) => changedSet.has(file) && !(narrow && file === REACH),
      );
      if (imported !== undefined) return `imports ${imported}`;
      if (narrow && importsReach.has(node.file))
        for (const file of [node.file, ...node.imports]) {
          const name = named(file);
          if (name !== undefined)
            return name === "*"
              ? `imports ${REACH} whole (${file})`
              : `names ${name} from ${REACH} (${file})`;
        }
      for (const read of node.reads) {
        const hit = changed.find((file) => file === read || file.startsWith(`${read}/`));
        if (hit !== undefined) return `reads ${hit}`;
      }
      if (node.opaque !== null && changed.length > 0) return `opaque: ${node.opaque}`;
      return undefined;
    })();
    if (reason !== undefined) reasons.set(node.file, reason);
  }
  // A change can break the module's own evaluation, which fails every importer; with no selected
  // test loading it, nothing would see that. Load it in the importer with the smallest graph.
  if (narrow && ![...reasons.keys()].some((file) => importsReach.has(file))) {
    const loader = nodes
      .filter((node) => importsReach.has(node.file))
      .sort((a, b) => a.imports.length - b.imports.length || a.file.localeCompare(b.file))[0];
    if (loader !== undefined)
      reasons.set(loader.file, `loads ${REACH}: no selected test names a changed constant`);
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
 * The constants a change to `REACH` touched, given its text before and after; null when the change
 * touches anything else (a function, a class, an import), so `REACH` affects every test importing
 * it. A constant is touched when its statement's text, leading comments included, differs between
 * the sides or exists on one side only (a comment can swallow a statement whose own lines never
 * changed); and so is every constant whose value refers to a touched one, through any chain. Type
 * declarations change no test's behaviour (the typecheck sees them) and touch nothing.
 */
export function reachChange(before: string, after: string): Set<string> | null {
  const collect = (node: ts.Node, into: Set<string>) => {
    if (ts.isIdentifier(node)) into.add(node.text);
    ts.forEachChild(node, (child) => {
      collect(child, into);
    });
  };
  const sides: Array<{
    /**
     * Each constant's statement text, the identifiers its value reads, and whether computing it
     * could change another value (`A.pop()`).
     */
    constants: Map<string, { text: string; refs: Set<string>; effects: boolean }>;
    /** The text of every statement that is neither a constant nor a type, sorted. */
    others: string[];
    /** Identifiers those statements read: a function, a re-export. */
    elsewhere: Set<string>;
    /** Each statement in file order, by its constants' names or its text. */
    order: string[];
  }> = [];
  for (const text of [before, after]) {
    const file = ts.createSourceFile(REACH, text, ts.ScriptTarget.Latest, true);
    if (!loadsWithoutHiddenCode(file)) return null;
    const side = {
      constants: new Map(),
      others: [] as string[],
      elsewhere: new Set<string>(),
      order: [] as string[],
    };
    for (const statement of file.statements) {
      if (ts.isInterfaceDeclaration(statement) || ts.isTypeAliasDeclaration(statement)) continue;
      if (!ts.isVariableStatement(statement)) {
        side.others.push(statement.getFullText());
        side.order.push(`text ${statement.getFullText()}`);
        collect(statement, side.elsewhere);
        continue;
      }
      side.order.push(
        `const ${statement.declarationList.declarations.map((d) => d.name.getText()).join(",")}`,
      );
      for (const declaration of statement.declarationList.declarations) {
        // A destructured constant has no single name to select by.
        if (!ts.isIdentifier(declaration.name)) return null;
        const refs = new Set<string>();
        if (declaration.initializer) collect(declaration.initializer, refs);
        side.constants.set(declaration.name.text, {
          text: statement.getFullText(),
          refs,
          effects: declaration.initializer !== undefined && hasEffects(declaration.initializer),
        });
      }
    }
    side.others.sort();
    sides.push(side);
  }
  const [was, now] = sides as [(typeof sides)[0], (typeof sides)[0]];
  if (was.others.join("\0") !== now.others.join("\0")) return null;
  // A move can change a value without changing any text (`A.push(x)` moved past a constant that
  // copies A), so the statements on both sides must keep their order.
  const kept = (order: string[], other: string[]) => {
    const both = new Set(other);
    return order.filter((key) => both.has(key));
  };
  if (kept(was.order, now.order).join("\0") !== kept(now.order, was.order).join("\0")) return null;
  const touched = new Set<string>();
  for (const name of new Set([...was.constants.keys(), ...now.constants.keys()]))
    if (was.constants.get(name)?.text !== now.constants.get(name)?.text) touched.add(name);
  // Built from a touched constant: touched too.
  for (let grew = true; grew;) {
    grew = false;
    for (const { constants } of sides)
      for (const [name, { refs }] of constants)
        if (!touched.has(name) && [...refs].some((ref) => touched.has(ref))) {
          touched.add(name);
          grew = true;
        }
  }
  // Its value is computed by a call or a write, which could change a constant it reads (`B =
  // A.pop()` changes A while A's text stays), or it reads a constant holding one (a getter, an
  // iterator, a `toString`), through any chain: no name to select by. A name another statement
  // mentions may hold one too (a class's static getter, `Object.defineProperty`).
  for (const { constants, elsewhere } of sides) {
    const effects = new Set([
      ...elsewhere,
      ...[...constants].filter(([, c]) => c.effects).map(([name]) => name),
    ]);
    for (let grew = true; grew;) {
      grew = false;
      for (const [name, { refs }] of constants)
        if (!effects.has(name) && [...refs].some((ref) => effects.has(ref))) {
          effects.add(name);
          grew = true;
        }
    }
    if ([...touched].some((name) => effects.has(name))) return null;
  }
  // A function or re-export that reads a touched constant hands it out under another name (a
  // caller of `statesFor("a")`, an importer of `OLD_REACH`): no name to select by.
  if ([...touched].some((name) => was.elsewhere.has(name) || now.elsewhere.has(name))) return null;
  return touched;
}

/**
 * Whether loading the reach module runs only code a reader can see: its statements are `const`
 * constants, types and function declarations (which run nothing at load), and its constants are
 * built from literals, spreads, arrow functions, operators and a few calls. Nothing left can
 * install a getter or change a built-in, so a constant that does not read a touched one cannot
 * observe the change. Anything else counts as hidden code: an allow-list, since a list of
 * dangerous forms can always miss one (`Array.prototype[Symbol.iterator] = …`).
 */
function loadsWithoutHiddenCode(file: ts.SourceFile): boolean {
  const BUILT_INS = new Set(["String", "Array", "undefined"]);
  /** Top-level constants: a function's name is not one, since an allowed call could run it. */
  const declared = new Set<string>();
  const functions = new Set<string>();
  for (const statement of file.statements) {
    if (ts.isVariableStatement(statement)) {
      if (!(statement.declarationList.flags & ts.NodeFlags.Const)) return false;
      for (const { name } of statement.declarationList.declarations)
        if (ts.isIdentifier(name)) declared.add(name.text);
    } else if (ts.isFunctionDeclaration(statement)) {
      if (statement.name) functions.add(statement.name.text);
    } else if (!ts.isInterfaceDeclaration(statement) && !ts.isTypeAliasDeclaration(statement))
      return false;
  }
  // A declaration named after a built-in would run in its place.
  if ([...BUILT_INS].some((name) => declared.has(name) || functions.has(name))) return false;
  /** The parameters of the arrow functions around the node being checked. */
  let parameters = new Set<string>();
  const ARRAY_METHODS = new Set(["map", "flatMap", "filter"]);
  const safe = (node: ts.Node): boolean => {
    // `f<T>` is a value too: an instantiation expression, which TypeScript counts as a type node.
    if (ts.isTypeNode(node) && !ts.isExpressionWithTypeArguments(node)) return true;
    if (ts.isIdentifier(node))
      return declared.has(node.text) || parameters.has(node.text) || BUILT_INS.has(node.text);
    if (ts.isCallExpression(node)) {
      const callee = node.expression;
      const args = node.arguments;
      // `String(x)`, `Array.from(x, (…) => …)`, `x.map((…) => …)` and the like.
      if (ts.isIdentifier(callee) && callee.text === "String") return args.every(safe);
      if (!ts.isPropertyAccessExpression(callee) || !ts.isIdentifier(callee.name)) return false;
      const method = callee.name.text;
      if (ts.isIdentifier(callee.expression) && callee.expression.text === "Array")
        return (
          method === "from" &&
          args.every((arg, i) => (i === 0 || ts.isArrowFunction(arg)) && safe(arg))
        );
      return (
        ARRAY_METHODS.has(method) &&
        safe(callee.expression) &&
        args.every((arg) => ts.isArrowFunction(arg) && safe(arg))
      );
    }
    if (ts.isArrowFunction(node)) {
      const outside = parameters;
      parameters = new Set(parameters);
      for (const parameter of node.parameters) {
        if (!ts.isIdentifier(parameter.name) || BUILT_INS.has(parameter.name.text)) return false;
        parameters.add(parameter.name.text);
      }
      const body =
        node.parameters.every((p) => !p.initializer || safe(p.initializer)) && safe(node.body);
      parameters = outside;
      return body;
    }
    if (ts.isPropertyAssignment(node))
      return (
        (ts.isIdentifier(node.name) || ts.isStringLiteral(node.name)) && safe(node.initializer)
      );
    if (ts.isBinaryExpression(node))
      return (
        !(
          node.operatorToken.kind >= ts.SyntaxKind.FirstAssignment &&
          node.operatorToken.kind <= ts.SyntaxKind.LastAssignment
        ) &&
        safe(node.left) &&
        safe(node.right)
      );
    if (ts.isPrefixUnaryExpression(node))
      return node.operator === ts.SyntaxKind.MinusToken && safe(node.operand);
    const allowed =
      ts.isStringLiteral(node) ||
      ts.isNumericLiteral(node) ||
      ts.isNoSubstitutionTemplateLiteral(node) ||
      ts.isTemplateExpression(node) ||
      ts.isTemplateSpan(node) ||
      ts.isTemplateHead(node) ||
      ts.isTemplateMiddle(node) ||
      ts.isTemplateTail(node) ||
      ts.isArrayLiteralExpression(node) ||
      ts.isObjectLiteralExpression(node) ||
      ts.isSpreadElement(node) ||
      ts.isParenthesizedExpression(node) ||
      ts.isAsExpression(node) ||
      ts.isSatisfiesExpression(node);
    // Stops at, and so returns true for, the first child that is not safe.
    return allowed && !ts.forEachChild(node, (child) => (safe(child) ? undefined : true));
  };
  return file.statements.every(
    (statement) =>
      !ts.isVariableStatement(statement) ||
      statement.declarationList.declarations.every((d) => !d.initializer || safe(d.initializer)),
  );
}

/** Whether evaluating an expression could change some other value: a call, a write, `new`. */
function hasEffects(node: ts.Node): boolean {
  if (
    ts.isCallExpression(node) ||
    ts.isNewExpression(node) ||
    ts.isTaggedTemplateExpression(node) ||
    ts.isDeleteExpression(node) ||
    ((ts.isPrefixUnaryExpression(node) || ts.isPostfixUnaryExpression(node)) &&
      (node.operator === ts.SyntaxKind.PlusPlusToken ||
        node.operator === ts.SyntaxKind.MinusMinusToken)) ||
    (ts.isBinaryExpression(node) &&
      node.operatorToken.kind >= ts.SyntaxKind.FirstAssignment &&
      node.operatorToken.kind <= ts.SyntaxKind.LastAssignment)
  )
    return true;
  return ts.forEachChild(node, hasEffects) ?? false;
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
