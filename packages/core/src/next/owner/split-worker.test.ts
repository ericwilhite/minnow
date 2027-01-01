/**
 * The worker whose engine is a file of its own (split-worker.ts): it must serve as the one-file
 * worker does, whenever its engine arrives, and tell the page when that takes long or fails.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { workerOwner } from "./connector.js";
import type { OwnerHostInit, OwnerHostStatus } from "./host.js";
import type { OwnerWorkerScope } from "./native-worker.js";
import { installSplitWorker, type SplitEngine } from "./split-worker.js";

type CompileCache = typeof import("./compile-cache.js");

const port = () => ({ postMessage: vi.fn(), close: vi.fn() });
const init = () => ({
  t: "minnow:host",
  database: "d",
  build: "",
  clientPort: port(),
  brokerPort: port(),
  settings: {},
});

/** A split worker whose engine arrives when the test says so. */
function split(file = "/engine.js", here = "https://app.test/worker.js") {
  let arrive!: () => void;
  let refuse!: (error: unknown) => void;
  const posted: OwnerHostStatus[] = [];
  const scope: OwnerWorkerScope = {
    onmessage: null,
    postMessage: (status) => void posted.push(status),
  };
  const heard: unknown[] = [];
  const close = vi.fn(() => Promise.resolve());
  const fillCompileCache = vi.fn<CompileCache["fillCompileCache"]>(() => Promise.resolve());
  const installOwnerWorker = vi.fn((into: OwnerWorkerScope) => {
    into.onmessage = ({ data }) => void heard.push(data);
    return { ready: new Promise(() => undefined), close };
  });
  const engine = {
    installOwnerWorker,
  } as unknown as SplitEngine;
  const loading = new Promise<SplitEngine>((resolve, reject) => {
    arrive = () => {
      resolve(engine);
    };
    refuse = reject;
  });
  const load = () => loading;
  // As a bundler leaves it: the address is only in the code.
  load.toString = () => `()=>import(${file})`;
  const owner = installSplitWorker(
    load,
    () => Promise.resolve({ fillCompileCache } as unknown as CompileCache),
    "the engine's file",
    here,
    scope,
    () => {
      throw new Error("not opened here");
    },
    {},
    { locks: { request: () => Promise.resolve() } },
  );
  const send = (data: unknown) => scope.onmessage?.({ data });
  const mocks = { installOwnerWorker, fillCompileCache, close };
  return { scope, posted, heard, owner, send, arrive, refuse, ...mocks };
}

beforeEach(() => {
  vi.useFakeTimers();
  // As in a worker from a CDN: a small `blob:` worker of the app imports the real file.
  vi.stubGlobal("location", { protocol: "blob:", href: "blob:https://app.test/1" });
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

describe("a worker whose engine is a file of its own", () => {
  it("gives the engine what the page sent before it arrived, in order, and all later messages", async () => {
    const worker = split();
    const first = init();
    worker.send(first);
    worker.send({ t: "minnow:lifecycle", event: "hidden" });
    expect(worker.installOwnerWorker).not.toHaveBeenCalled();
    worker.arrive();
    await vi.advanceTimersByTimeAsync(0);
    worker.send({ t: "minnow:stepDown" });
    expect(worker.heard).toEqual([
      first,
      { t: "minnow:lifecycle", event: "hidden" },
      { t: "minnow:stepDown" },
    ]);
  });

  it.each([
    ['"https://app.test/assets/engine.js"', "https://app.test/assets/engine.js"],
    ["`./engine.js?v=1`", "https://app.test/engine.js?v=1"],
    // How webpack loads it.
    ["123", null],
  ])("tells the page which file it waits for: %s", (file, url) => {
    const worker = split(file);
    worker.send({ t: "minnow:lifecycle", event: "hidden" });
    expect(worker.posted).toEqual([]);
    worker.send(init());
    expect(worker.posted).toEqual([{ t: "minnow:loading", url }]);
  });

  it("fails like a worker whose own file is missing", async () => {
    const worker = split();
    worker.send(init());
    const missing = new TypeError("Failed to fetch dynamically imported module");
    worker.refuse(missing);
    await expect(vi.advanceTimersByTimeAsync(0)).rejects.toBe(missing);
    await expect(worker.owner.ready).rejects.toBe(missing);
    expect(worker.posted).toHaveLength(1);
  });

  it.each(["blob:", "data:"])("says what is wrong in an inlined worker (%s)", async (protocol) => {
    const logged = vi.spyOn(console, "error").mockImplementation(() => undefined);
    const worker = split("/engine.js", `${protocol}x`);
    worker.send(init());
    worker.refuse(new TypeError("Failed to resolve module specifier"));
    await vi.advanceTimersByTimeAsync(0);
    expect(worker.posted).toMatchObject([
      { t: "minnow:loading" },
      {
        t: "minnow:failed",
        error: { message: expect.stringMatching(/inlined.*worker\/auto/u) as string },
      },
    ]);
    expect(logged).toHaveBeenCalledOnce();
    logged.mockRestore();
  });

  it.each(["is closed before the engine arrives", "gets no engine"])(
    "lets go of the page's ports if it %s",
    async (how) => {
      const worker = split("/engine.js", "blob:https://app.test/1");
      const first = init();
      const another = { t: "minnow:client", clientPort: port() };
      const again = { t: "minnow:broker", brokerPort: port() };
      for (const message of [first, another, again]) worker.send(message);
      if (how === "gets no engine") {
        vi.spyOn(console, "error").mockImplementationOnce(() => undefined);
        worker.refuse(new TypeError("Failed to fetch"));
        await vi.advanceTimersByTimeAsync(0);
      } else await worker.owner.close();
      for (const { close } of [
        first.clientPort,
        first.brokerPort,
        another.clientPort,
        again.brokerPort,
      ])
        expect(close).toHaveBeenCalledOnce();
      expect(worker.scope.onmessage).toBeNull();
      worker.arrive();
      await vi.advanceTimersByTimeAsync(0);
      expect(worker.installOwnerWorker).not.toHaveBeenCalled();
    },
  );

  it("closes the engine once that runs", async () => {
    const worker = split();
    worker.arrive();
    await vi.advanceTimersByTimeAsync(0);
    await worker.owner.close();
    expect(worker.close).toHaveBeenCalledOnce();
  });
});

describe("the page of a worker that still loads its engine", () => {
  const start = () => {
    const worker = {
      onmessage: null as ((event: { data: OwnerHostStatus }) => void) | null,
      onerror: null as (() => void) | null,
      postMessage: vi.fn(),
      terminate: vi.fn(),
    };
    const own = workerOwner(() => worker as unknown as Worker, { mobile: false });
    const begin = (hangs = false) => own(init() as unknown as OwnerHostInit, hangs);
    return { worker, handle: begin(), next: () => begin(true) };
  };
  const url = "https://app.test/engine.js";

  it("takes its failure for a file that could not be loaded", async () => {
    const { worker, handle } = start();
    worker.onmessage?.({ data: { t: "minnow:loading", url } });
    worker.onerror?.();
    await expect(handle.ready).rejects.toThrow("could not be loaded");
  });

  it.each([{ t: "telemetry:ready" }, { t: 7 }, "hello", null, undefined])(
    "takes nothing of it from what the app's own code says: %j",
    async (said) => {
      const { worker, handle } = start();
      worker.onmessage?.({ data: said as unknown as OwnerHostStatus });
      worker.onmessage?.({ data: { t: "minnow:loading", url } });
      worker.onerror?.();
      await expect(handle.ready).rejects.toThrow("could not be loaded");
    },
  );

  it("takes a failure after that for one of the owner", async () => {
    const { worker, handle } = start();
    worker.onmessage?.({ data: { t: "minnow:loading", url } });
    worker.onmessage?.({ data: { t: "minnow:progress", phase: "worker started" } });
    worker.onerror?.();
    await expect(handle.ready).rejects.toThrow("The owner worker failed");
  });

  it("watches that file, and requests it anew for the next worker if it hangs", async () => {
    const requests = vi.fn<typeof fetch>(() => Promise.resolve(new Response("the engine")));
    vi.stubGlobal("fetch", requests);
    const { worker, handle, next } = start();
    worker.onmessage?.({ data: { t: "minnow:loading", url } });
    expect(await handle.file?.(new AbortController().signal, 1_000, 1_000)).toBe(true);
    next();
    expect(requests.mock.calls).toEqual([
      [url, expect.not.objectContaining({ cache: "reload" })],
      [url, expect.objectContaining({ cache: "reload" })],
    ]);
  });
});

describe("filling the compile cache", () => {
  /** An owner that is ready after `startMs`, in a browser with these facts. */
  async function started(startMs: number, facts: object = { userAgentData: {} }) {
    vi.stubGlobal("navigator", facts);
    vi.stubGlobal("Worker", vi.fn());
    const worker = split();
    worker.installOwnerWorker.mockReturnValue({
      ready: new Promise((resolve) => setTimeout(resolve, startMs)),
      close: worker.close,
    });
    worker.arrive();
    await vi.advanceTimersByTimeAsync(startMs);
    return worker;
  }

  it("is asked for soon after the start, with what it needs to decide", async () => {
    const worker = await started(70);
    expect(worker.fillCompileCache).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(100);
    expect(worker.fillCompileCache).toHaveBeenCalledExactlyOnceWith(
      "the engine's file",
      expect.any(Function),
    );
    const [, stopped] = worker.fillCompileCache.mock.calls[0] ?? [];
    expect(stopped?.()).toBe(false);
    await worker.owner.close();
    expect(stopped?.()).toBe(true);
  });

  it("does not happen without such a cache (Firefox, Safari)", async () => {
    const worker = await started(70, {});
    await vi.advanceTimersByTimeAsync(5_000);
    expect(worker.fillCompileCache).not.toHaveBeenCalled();
  });

  it("does not happen on a device with little memory", async () => {
    const worker = await started(70, { userAgentData: {}, deviceMemory: 2 });
    await vi.advanceTimersByTimeAsync(5_000);
    expect(worker.fillCompileCache).not.toHaveBeenCalled();
  });

  it("is given up if its file does not arrive", async () => {
    // An unhandled rejection would fail this run.
    const worker = await started(70);
    worker.fillCompileCache.mockRejectedValue(new TypeError("Failed to fetch"));
    await vi.advanceTimersByTimeAsync(5_000);
    expect(worker.posted).toEqual([]);
  });
});
