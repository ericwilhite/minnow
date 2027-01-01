/**
 * Vite plugin for `@minnowdb/core/worker/split`. It runs in Node, during the build, and
 *
 * - builds workers as ES modules, which may have more than one file;
 * - says whether the engine's file has code of the app, which compile-cache.ts has to know;
 * - lets each HTML page that uses the database fetch the worker's files while it loads its own.
 */

/** A Vite plugin (`Plugin` of Vite 5 to 8), as far as this one is one. */
export interface MinnowVitePlugin {
  readonly name: string;
  config(): { worker: { format: "es"; plugins: () => MinnowWorkerPlugin[] } };
  configResolved(config: ResolvedViteConfig): void;
  readonly transformIndexHtml: {
    readonly order: "post";
    handler(html: string, page: BuiltPage): PrefetchTag[];
  };
}
/** The part of the plugin that runs in the builds of the app's workers. */
export interface MinnowWorkerPlugin {
  readonly name: string;
  renderChunk(
    code: string,
    chunk: object,
    options: object,
    meta: { readonly chunks: object },
  ): { code: string; map: null } | null;
  generateBundle(options: object, bundle: object): void;
}
/** What the plugin reads of a page that Vite has built. */
export interface BuiltPage {
  readonly path: string;
  readonly bundle?: object;
  readonly chunk?: object;
}
/** What the plugin reads of Vite's resolved configuration. */
export interface ResolvedViteConfig {
  readonly base: string;
  readonly experimental?: { readonly renderBuiltUrl?: unknown };
}
/** One `<link rel="prefetch">` in the page's head. */
export interface PrefetchTag {
  readonly tag: "link";
  readonly attrs: Readonly<Record<string, string | boolean>>;
  readonly injectTo: "head";
}
interface Chunk {
  readonly fileName: string;
  readonly code?: string;
  readonly imports?: readonly string[];
  readonly isEntry?: boolean;
  readonly dynamicImports?: readonly string[];
  readonly moduleIds?: readonly string[];
}

type Bundle = Readonly<Record<string, Chunk | undefined>>;

const ENGINE = /[\\/]next[\\/]owner[\\/]split-engine\.js$/u;
/** What entries/worker/split.ts says of the engine's file, and what becomes of it: equally long. */
const SHARED = "minnow-engine:shared";
const ALONE = "minnow-engine:single";

const engineOf = (bundle: Bundle) =>
  Object.values(bundle).find((file) => file?.moduleIds?.some((id) => ENGINE.test(id)));

/** Whether `chunk` and all it imports statically have only modules that `ours` is true for. */
function consistsOf(
  ours: (id: string) => boolean,
  chunk: Chunk | undefined,
  bundle: Bundle,
  seen = new Set<Chunk>(),
): boolean {
  if (chunk === undefined) return false;
  if (seen.has(chunk)) return true;
  seen.add(chunk);
  return (
    (chunk.moduleIds ?? []).every(ours) &&
    (chunk.imports ?? []).every((name) => consistsOf(ours, bundle[name], bundle, seen))
  );
}

/** Whether compile-cache.ts may run its own file and the engine's a second time. */
function isAlone(bundle: Bundle): boolean {
  const engine = engineOf(bundle);
  const engineId = engine?.moduleIds?.find((id) => ENGINE.test(id)) ?? "";
  const core = engineId.replace(/next[\\/]owner[\\/]split-engine\.js$/u, "");
  const ours = (id: string) => id.startsWith(core) || id.startsWith("\0rolldown/");
  const cache = Object.values(bundle).find((file) =>
    file?.moduleIds?.includes(engineId.replace(/split-engine\.js$/u, "compile-cache.js")),
  );
  return cache !== engine && consistsOf(ours, engine, bundle) && consistsOf(ours, cache, bundle);
}

/** Whether the page runs `worker` without loading more code first: `chunk` or its imports name it. */
function names(
  worker: string,
  base: string,
  chunk: Chunk,
  bundle: Bundle,
  seen = new Set<Chunk>(),
): boolean {
  if (seen.has(chunk)) return false;
  seen.add(chunk);
  const address = isRelative(base) ? relative(chunk.fileName, worker) : `${base}${worker}`;
  return (
    ['"', "'", "`"].some((quote) => chunk.code?.includes(quote + address + quote)) ||
    (chunk.imports ?? []).some((name) => {
      const next = bundle[name];
      return next !== undefined && names(worker, base, next, bundle, seen);
    })
  );
}

const isRelative = (base: string) => base === "" || base === "./";
/** The address of the file `to` in the file `from`, both relative to the same folder. */
function relative(from: string, to: string): string {
  const folders = from.replace(/^\//u, "").split("/").slice(0, -1);
  const rest = to.split("/");
  while (folders.length > 0 && folders[0] === rest[0]) {
    folders.shift();
    rest.shift();
  }
  return "../".repeat(folders.length) + rest.join("/");
}

/** Add it to `plugins` in your Vite configuration. */
export function minnow(): MinnowVitePlugin {
  /** The files that each worker file of the database needs to start. */
  const needs = new Map<string, readonly string[]>();
  let base: string | null = "/";
  return {
    name: "minnowdb",
    config: () => ({
      worker: {
        format: "es",
        plugins: () => [
          {
            name: "minnowdb:worker",
            renderChunk: (code, _chunk, _options, { chunks }) =>
              code.includes(SHARED) && isAlone(chunks as Bundle)
                ? { code: code.replaceAll(SHARED, ALONE), map: null }
                : null,
            generateBundle(_options, bundle) {
              const engine = engineOf(bundle as Bundle);
              if (engine === undefined) return;
              const { fileName, imports = [] } = engine;
              for (const chunk of Object.values(bundle as Bundle))
                if (chunk?.isEntry === true && chunk.dynamicImports?.includes(fileName) === true)
                  needs.set(chunk.fileName, [
                    chunk.fileName,
                    ...(chunk.imports ?? []),
                    fileName,
                    ...imports,
                  ]);
            },
          },
        ],
      },
    }),
    configResolved(config) {
      // An app that names its files' addresses itself has to write the links itself too.
      base = config.experimental?.renderBuiltUrl === undefined ? config.base : null;
    },
    transformIndexHtml: {
      order: "post",
      handler(_html, { path, bundle, chunk }) {
        if (bundle === undefined || chunk === undefined || base === null) return [];
        const root = base;
        const files = [...needs]
          .filter(([worker]) => names(worker, root, chunk as Chunk, bundle as Bundle))
          .flatMap(([, needed]) => needed);
        // `prefetch`, not `preload`: Safari would download a preloaded file twice, and Chromium
        // would then not keep its compiled code at once. Both take the page's own files first.
        return [...new Set(files)].map((file) => ({
          tag: "link",
          attrs: {
            rel: "prefetch",
            as: "script",
            crossorigin: true,
            href: isRelative(root) ? relative(path, file) : `${root}${file}`,
          },
          injectTo: "head",
        }));
      },
    },
  };
}
