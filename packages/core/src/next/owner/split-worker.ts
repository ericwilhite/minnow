/**
 * The small file of an owner worker whose engine is a file of its own (`@minnowdb/core/worker/split`).
 * It asks for the engine at once and keeps the page's messages until that runs.
 *
 * Why two files: Chromium keeps the compiled code of a file that a worker loads with `import()`,
 * but not that of the worker's own file, nor of anything that file imports statically. So a return
 * visit does not compile the engine again. compile-cache.ts, a third file, puts more into that cache.
 *
 * Every other import here is `import type`: code shared with the engine would become one more
 * file, or move into this one.
 */
import type { OwnerHostInit, OwnerHostStatus } from "./host.js";
import type { OwnerWorkerScope } from "./native-worker.js";

export type SplitEngine = typeof import("./split-engine.js");
type Install = SplitEngine["installOwnerWorker"];

/** compile-cache.ts loads so long after the owner is ready: not before the page's first queries. */
const FILL_DELAY_MS = 100;
/** Only Chromium keeps compiled code of workers, and only Chromium has this. */
const keepsCode = () => "userAgentData" in navigator && typeof Worker === "function";
/** In GB, where the browser tells. Less than that: compiled code is better left out of memory. */
const littleMemory = () => ((navigator as { deviceMemory?: number }).deviceMemory ?? 8) < 4;

/** A message of the page (host.ts), which may hand over ports. */
interface PageMessage extends Partial<Pick<OwnerHostInit, "clientPort" | "brokerPort">> {
  readonly t?: unknown;
}

/**
 * `installOwnerWorker` of the engine that `load` brings with `import()`. `loadCompileCache` brings
 * compile-cache.ts, and `engineFile` is what that needs to know of how the app was built. `here` is
 * the address of the file that has `load`: a `blob:` worker may have imported it from elsewhere.
 */
export function installSplitWorker(
  load: () => Promise<SplitEngine>,
  loadCompileCache: () => Promise<typeof import("./compile-cache.js")>,
  engineFile: string,
  here: string,
  scope: OwnerWorkerScope,
  ...[backendFor, options, deps]: Parameters<Install> extends [unknown, ...infer Rest]
    ? Rest
    : never
): ReturnType<Install> {
  const waiting: Array<{ readonly data: unknown }> = [];
  const post = (status: OwnerHostStatus) => {
    scope.postMessage(status);
  };
  const previous = scope.onmessage;
  const keep = (event: { readonly data: unknown }) => {
    waiting.push(event);
    // The page watches this download then, as it does that of the worker's own file.
    if ((event.data as PageMessage | null)?.t === "minnow:host")
      post({ t: "minnow:loading", url: importedUrl(load, here) });
  };
  scope.onmessage = keep;
  let installed: ReturnType<Install> | null = null;
  let closed = false;
  /** Ends the wait for the engine without one. */
  let fail: (error: Error) => void = () => undefined;
  const ready = new Promise<Awaited<ReturnType<Install>["ready"]>>((resolve, reject) => {
    fail = (error) => {
      closed = true;
      if (scope.onmessage === keep) scope.onmessage = previous;
      for (const { data } of waiting.splice(0)) {
        const { clientPort, brokerPort } = (data ?? {}) as PageMessage;
        clientPort?.close();
        brokerPort?.close();
      }
      reject(error);
    };
    load().then(
      (engine) => {
        if (closed) return;
        scope.onmessage = previous;
        installed = engine.installOwnerWorker(scope, backendFor, options, deps);
        installed.ready.then(resolve, reject);
        installed.ready.then(
          () => {
            if (!keepsCode() || littleMemory()) return;
            setTimeout(() => {
              loadCompileCache()
                .then((cache) => cache.fillCompileCache(engineFile, () => closed))
                // Later visits then compile more themselves: no reason to trouble the app.
                .catch(() => undefined);
            }, FILL_DELAY_MS);
          },
          () => undefined,
        );
        for (const event of waiting.splice(0)) scope.onmessage?.(event);
      },
      (error: unknown) => {
        if (closed) return;
        fail(error as Error);
        const inlined = whyInlined(here);
        if (inlined === null) {
          // Uncaught, as when the worker's own file does not load: the page treats both the same.
          // A rejection would not reach it.
          setTimeout(() => {
            throw error;
          });
          return;
        }
        // The page tries again for a while before its calls fail: say it at once, too.
        console.error(inlined);
        post({ t: "minnow:failed", error: { name: "Error", message: inlined } });
      },
    );
  });
  // An app that does not use `ready` hears of a failure from the page.
  ready.catch(() => undefined);
  return {
    ready,
    close: () => {
      closed = true;
      if (installed !== null) return installed.close();
      fail(new Error("The owner worker was closed before its engine had loaded"));
      return Promise.resolve();
    },
  };
}

/**
 * The address of the file that `load` imports, which only a bundler knows and writes into it,
 * relative to `here`; null if it loads files in another way (webpack).
 */
function importedUrl(load: () => unknown, here: string): string | null {
  const name = /\bimport\(\s*["'`]([^"'`]+)["'`]/u.exec(String(load))?.[1];
  try {
    return name === undefined ? null : new URL(name, here).href;
  } catch {
    return null;
  }
}

/** What to do about a worker without an address of its own, whose engine file cannot be found. */
function whyInlined(here: string): string | null {
  if (!/^(blob|data):/u.test(here)) return null;
  return (
    "The engine file of @minnowdb/core/worker/split could not be loaded, because this worker is " +
    "inlined and has no address. Import from @minnowdb/core/worker/auto in an inlined worker"
  );
}
