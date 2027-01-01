/**
 * What fills the browser's compile cache (compile-cache.ts) must end before a browser gets to
 * write that cache, so in the task it began in, and its statements must be ones the engine runs.
 * It must leave the app alone, and not be repeated at every visit.
 */
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { Worker } from "node:worker_threads";
import { build } from "esbuild";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";

let directory: string;
beforeAll(async () => {
  directory = await realpath(await mkdtemp(join(tmpdir(), "minnow-compile-cache-")));
});
afterAll(async () => {
  await rm(directory, { recursive: true, force: true });
});
/** Bundles modules of this folder and returns the folder of the bundles. */
async function bundle(name: string, modules: readonly string[], url?: string): Promise<string> {
  const outdir = join(directory, name);
  await build({
    entryPoints: modules.map((module) => fileURLToPath(new URL(`./${module}.ts`, import.meta.url))),
    bundle: true,
    platform: "browser",
    format: "esm",
    splitting: true,
    outdir,
    outExtension: { ".js": ".mjs" },
    ...(url === undefined ? {} : { define: { "import.meta.url": JSON.stringify(url) } }),
  });
  return outdir;
}

/** In a browser's worker there is no `setImmediate`: without it Node's yields are the same. */
const SOURCE = `
const { parentPort, workerData } = require("node:worker_threads");
const later = setImmediate;
delete globalThis.setImmediate;
void import(workerData[0]).then(async (cache) => {
  cache.replaceTasks();
  const engine = await import(workerData[1]);
  let tasks = 0;
  const count = () => { tasks++; later(count); };
  later(count);
  cache.useEngine(engine).then(
    () => parentPort.postMessage({ tasks }),
    (error) => parentPort.postMessage({ tasks, error: String(error?.stack ?? error) }),
  );
});`;

it("runs its statements without waiting for a later task", async () => {
  const folder = await bundle("run", ["compile-cache", "split-engine"]);
  const workerData = ["compile-cache", "split-engine"].map(
    (module) => pathToFileURL(join(folder, `${module}.mjs`)).href,
  );
  const worker = new Worker(SOURCE, { eval: true, workerData });
  try {
    const answer = await new Promise((resolve, reject) => {
      worker.once("message", resolve);
      worker.once("error", reject);
    });
    expect(answer).toEqual({ tasks: 0 });
  } finally {
    await worker.terminate();
  }
}, 60_000);

/** As a browser starts the second worker. */
const SECOND = `
const { parentPort, workerData } = require("node:worker_threads");
delete globalThis.setImmediate;
globalThis.name = "minnow-compile-cache";
globalThis.location = { href: workerData };
globalThis.postMessage = (said) => parentPort.postMessage(said);
void import(workerData);`;

it("uses the engine as soon as it is started as a worker", async () => {
  const folder = await bundle("second", ["compile-cache", "split-engine"]);
  const workerData = pathToFileURL(join(folder, "compile-cache.mjs")).href;
  const worker = new Worker(SECOND, { eval: true, workerData });
  try {
    const answer = await new Promise((resolve, reject) => {
      worker.once("message", resolve);
      worker.once("error", reject);
    });
    expect(answer).toBe("minnow-compile-cache");
  } finally {
    await worker.terminate();
  }
}, 20_000);

describe("the owner worker", () => {
  const HERE = "https://app.test/assets/compile-cache.js";
  type Module = typeof import("./compile-cache.js");
  let module: Module;
  beforeAll(async () => {
    const folder = await bundle("owner", ["compile-cache"], HERE);
    module = (await import(pathToFileURL(join(folder, "compile-cache.mjs")).href)) as Module;
  }, 60_000);

  interface Started {
    readonly url: string;
    readonly name: string;
    readonly terminate: ReturnType<typeof vi.fn>;
    onmessage: (() => void) | null;
    onerror: ((event: { preventDefault(): void }) => void) | null;
  }
  let started: Started[];
  let cached: Set<string>;
  /** What the server lets the browser do with its files. */
  let keeps: "for a year" | "but asks each time" | "nothing";
  let entries: Array<Partial<PerformanceResourceTiming> & { readonly name: string }>;
  /** Whether a service worker answers for the app's files. */
  let serviceWorker: boolean;
  let remembered: Map<string, Set<string>>;
  /** Requests a file, which the browser's performance timeline then tells of. */
  const request = (name: string) => {
    const known = cached.has(name);
    const headers = known && keeps === "for a year" ? 0 : 300;
    const encodedBodySize = 3_000;
    const transferSize = serviceWorker ? 0 : headers + (known ? 0 : 3_000);
    entries.push({ name, encodedBodySize, transferSize, workerStart: serviceWorker ? 5 : 0 });
    if (keeps !== "nothing") cached.add(name);
  };
  beforeEach(() => {
    vi.useFakeTimers();
    started = [];
    cached = new Set();
    keeps = "for a year";
    serviceWorker = false;
    remembered = new Map();
    vi.stubGlobal("caches", {
      open: (name: string) => {
        const files = remembered.get(name) ?? new Set();
        remembered.set(name, files);
        return Promise.resolve({
          match: (url: string) => Promise.resolve(files.has(url) ? {} : undefined),
          put: (url: string) => Promise.resolve(void files.add(url)),
          keys: () => Promise.resolve([...files]),
          delete: (url: string) => Promise.resolve(files.delete(url)),
        });
      },
    });
    vi.stubGlobal("location", { href: "https://app.test/assets/worker.js" });
    vi.spyOn(performance, "getEntriesByName").mockImplementation(
      (name) => entries.filter((entry) => entry.name === name) as unknown as PerformanceEntry[],
    );
    vi.stubGlobal("fetch", (name: string) => {
      request(name);
      return Promise.resolve({ text: () => Promise.resolve("") });
    });
    vi.stubGlobal(
      "Worker",
      class implements Started {
        onmessage: Started["onmessage"] = null;
        onerror: Started["onerror"] = null;
        readonly terminate = vi.fn();
        readonly name: string;
        constructor(
          readonly url: string,
          options: { readonly name: string },
        ) {
          this.name = options.name;
          started.push(this);
        }
      },
    );
  });
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });
  const fill = (file = "minnow-engine:single", stopped = false) => {
    entries = [];
    request(HERE);
    return module.fillCompileCache(file, () => stopped);
  };
  /** A visit whose owner is idle once it has started. */
  const visit = async (file?: string) => {
    const filled = fill(file);
    await vi.advanceTimersByTimeAsync(300);
    await filled;
  };

  it.each(["for a year", "but asks each time"] as const)(
    "starts the work at the first visit only, where the server's files are kept %s",
    async (how) => {
      keeps = how;
      for (let i = 0; i < 3; i++) await visit();
      expect(started).toMatchObject([{ url: HERE, name: "minnow-compile-cache" }]);
      // As after a deploy, which gives the file another name.
      cached.clear();
      for (let i = 0; i < 3; i++) await visit();
      expect(started).toHaveLength(2);
    },
  );

  it("never starts it where the browser may not keep the files", async () => {
    keeps = "nothing";
    for (let i = 0; i < 3; i++) await visit();
    expect(started).toHaveLength(0);
  });

  it("never starts it where the engine's file may have code of the app", async () => {
    await visit("minnow-engine:shared");
    expect(started).toHaveLength(0);
  });

  it("starts it once for a build that a service worker serves, and remembers few builds", async () => {
    // As it was before the service worker took over: the browser keeps other compiled code then.
    await visit();
    serviceWorker = true;
    for (let i = 0; i < 3; i++) await visit();
    expect(started).toHaveLength(2);
    const files = [...(remembered.get("minnow-compile-cache") ?? [])];
    // A service worker asks all caches for the file itself: it must not get this empty entry.
    const mark = `https://app.test/minnow-compile-cache/${encodeURIComponent(HERE)}`;
    expect(files).toEqual([mark]);
    for (let i = 0; i < 9; i++)
      remembered.get("minnow-compile-cache")?.add(`https://app.test/${String(i)}.js`);
    remembered.get("minnow-compile-cache")?.delete(mark);
    await visit();
    expect(remembered.get("minnow-compile-cache")?.size).toBe(8);
    expect(remembered.get("minnow-compile-cache")).toContain(mark);
  });

  /** Lets `checks` timers of an owner run, each `late` ms late, and returns what it then started. */
  async function late(ms: number, checks: number): Promise<number> {
    let now = 0;
    const clock = performance.now.bind(performance);
    vi.spyOn(performance, "now").mockImplementation(() => clock() + now);
    void fill();
    for (let i = 0; i < checks; i++) {
      now += ms;
      await vi.advanceTimersByTimeAsync(100);
    }
    return started.length;
  }

  it("waits while the database is busy, and gives up after a minute", async () => {
    expect(await late(60, 600)).toBe(0);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(started).toHaveLength(0);
  });

  it("starts on an idle device that delays timers to save power", async () => {
    expect(await late(12, 2)).toBe(1);
  });

  it("does not start it once the owner is closed, and leaves it to the next visit", async () => {
    serviceWorker = true;
    void fill("minnow-engine:single", true);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(started).toHaveLength(0);
    await visit();
    expect(started).toHaveLength(1);
  });

  it("ends the worker once it is done", async () => {
    await visit();
    started[0]?.onmessage?.();
    expect(started[0]?.terminate).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1_000);
    expect(started[0]?.terminate).toHaveBeenCalledOnce();
  });

  it("ends the worker if it fails, without an error in the app", async () => {
    await visit();
    const preventDefault = vi.fn();
    started[0]?.onerror?.({ preventDefault });
    expect(preventDefault).toHaveBeenCalledOnce();
    expect(started[0]?.terminate).toHaveBeenCalledOnce();
  });

  it("ends the worker if it takes too long", async () => {
    await visit();
    await vi.advanceTimersByTimeAsync(19_000);
    expect(started[0]?.terminate).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(1_000);
    expect(started[0]?.terminate).toHaveBeenCalledOnce();
  });
});
