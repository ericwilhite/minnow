/**
 * Vite plugin for `@minnowdb/core/worker/split`. It runs in Node, during the build, and
 *
 * - builds workers as ES modules, which may have more than one file;
 * - lets each HTML page that uses the database fetch the worker's files while it loads its own.
 */

/** What `minnow()` takes. */
export interface MinnowViteOptions {
  /** Whether pages that start the database get prefetch links for the worker's files. Default: true. */
  readonly prefetch?: boolean;
}
/** A plugin for the `plugins` of Vite 5 to 8. Its hooks are for Vite alone. */
export interface MinnowVitePlugin {
  readonly name: string;
}

/** What the plugin uses of Vite's types, which are not the same in all these versions. */
interface Hooks extends MinnowVitePlugin {
  config(): { worker: { format: "es"; plugins: () => WorkerHooks[] } };
  configResolved(config: {
    readonly base: string;
    readonly experimental?: { readonly renderBuiltUrl?: unknown };
  }): void;
  readonly transformIndexHtml: {
    readonly order: "post";
    handler(
      html: string,
      page: { readonly path: string; readonly bundle?: object; readonly chunk?: object },
    ): PrefetchTag[];
  };
}
/** The part of the plugin that runs in the builds of the app's workers. */
interface WorkerHooks {
  readonly name: string;
  generateBundle(options: object, bundle: object): void;
}
interface PrefetchTag {
  readonly tag: "link";
  readonly attrs: Readonly<Record<string, string | boolean>>;
  readonly injectTo: "head";
}
interface Chunk {
  readonly fileName: string;
  readonly code?: string;
  readonly imports?: readonly string[];
  readonly isEntry?: boolean;
  readonly facadeModuleId?: string | null;
  readonly dynamicImports?: readonly string[];
  readonly moduleIds?: readonly string[];
}

type Bundle = Readonly<Record<string, Chunk | undefined>>;

const ENGINE = /[\\/]next[\\/]owner[\\/]split-engine\.js$/u;

const engineOf = (bundle: Bundle) =>
  Object.values(bundle).find((file) => file?.moduleIds?.some((id) => ENGINE.test(id)));

/** Adds the file `name` and all it imports statically, however indirectly, to `found`. */
function collect(name: string, bundle: Bundle, found: Set<string>): Set<string> {
  const chunk = bundle[name];
  // What the app leaves out of the bundle, such as code from a CDN, is no file of it.
  if (chunk === undefined || found.has(name)) return found;
  found.add(name);
  for (const next of chunk.imports ?? []) collect(next, bundle, found);
  return found;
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
export function minnow(options: MinnowViteOptions = {}): MinnowVitePlugin {
  const { prefetch = true } = options;
  /**
   * The files that each worker of the database needs to start, its own first, by the worker's
   * module. So `vite build --watch` replaces them when it builds a worker again. It does not when
   * only the page changed: clearing this at each build would lose the links.
   */
  const needs = new Map<string, readonly string[]>();
  let base: string | null = "/";
  const hooks: Hooks = {
    name: "minnowdb",
    config: () => ({
      worker: {
        format: "es",
        plugins: () => [
          {
            name: "minnowdb:worker",
            generateBundle(_options, bundle) {
              const files = bundle as Bundle;
              const engine = engineOf(files)?.fileName ?? "";
              for (const chunk of Object.values(files)) {
                if (chunk?.isEntry !== true) continue;
                const worker = chunk.facadeModuleId ?? chunk.fileName;
                const own = collect(chunk.fileName, files, new Set());
                if ([...own].some((name) => files[name]?.dynamicImports?.includes(engine)))
                  needs.set(worker, [...collect(engine, files, own)]);
                else needs.delete(worker);
              }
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
        if (!prefetch || bundle === undefined || chunk === undefined || base === null) return [];
        const root = base;
        const files = [...needs.values()]
          .filter(([worker = ""]) => names(worker, root, chunk as Chunk, bundle as Bundle))
          .flat();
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
  return hooks;
}
