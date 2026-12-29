/**
 * What a page learns about the file of its owner worker while the worker says nothing.
 *
 * Law (docs, engine/workers.mdx "Slow networks"; connector.ts `OwnerHandle.file`): a file that still
 * comes is waited for, one of which no byte came for a while is not. A `Worker` does not tell its
 * URL, and the page's own `Worker` class is as it was once the worker is made.
 */
import { afterEach, expect, it, vi } from "vitest";
import { sleep } from "../async.test-support.js";
import { workerOwner } from "../owner/connector.js";

afterEach(() => {
  vi.unstubAllGlobals();
});
/** A worker that never says anything. */
const silent = () =>
  ({ postMessage: () => undefined, terminate: () => undefined }) as unknown as Worker;
const init = () => ({
  ...{ database: "db", build: "", brokerPort: null, settings: {} },
  clientPort: new MessageChannel().port2,
});

/** A response with a byte after each of `waits`. As in a browser, its `signal` ends its body too. */
const pieces = (signal: AbortSignal, ...waits: readonly number[]) =>
  new Response(
    new ReadableStream({
      async start(body) {
        signal.throwIfAborted();
        signal.addEventListener("abort", () => {
          body.error(signal.reason);
        });
        for (const ms of waits) {
          await sleep(ms);
          if (signal.aborted) return;
          body.enqueue(new Uint8Array(1));
        }
        body.close();
      },
    }),
  );
/** The browser's class. */
class Native {
  constructor(readonly url: string | URL) {
    Object.assign(this, silent());
  }
}
/** A page at `baseURI`. */
const at = (baseURI: string) => {
  vi.stubGlobal("document", { baseURI });
};
const FIRST_MS = 480;
const plain: PropertyDescriptor = {
  value: Native,
  configurable: true,
  enumerable: false,
  writable: true,
};
/** The handle of a worker that `create` makes where the page's `Worker` is the property `own`. */
const started = (
  create: () => Worker,
  response: (signal: AbortSignal) => Promise<Response>,
  own: PropertyDescriptor = plain,
) => {
  at("https://app.example/");
  vi.stubGlobal("Worker", Native);
  Object.defineProperty(globalThis, "Worker", own);
  const asked: string[] = [];
  const modes: Array<RequestCache | undefined> = [];
  vi.stubGlobal("fetch", (url: string, init: RequestInit & { signal: AbortSignal }) => {
    asked.push(url);
    modes.push(init.cache);
    return response(init.signal);
  });
  const handle = workerOwner(create, { mobile: false })(init());
  expect(Object.getOwnPropertyDescriptor(globalThis, "Worker")).toEqual(own);
  return {
    asked,
    modes,
    file: (enough = new AbortController().signal) => handle.file?.(enough, 60, FIRST_MS),
  };
};
const URL_OF_FILE = "https://app.example/worker.js";
const create = () => new Worker(new URL(URL_OF_FILE));
const loads = (signal: AbortSignal) => Promise.resolve(pieces(signal, 1));

it("is there once the last byte came, if none took too long", async () => {
  const { asked, file } = started(create, (signal) =>
    Promise.resolve(pieces(signal, 40, 40, 40, 40)),
  );
  expect(await file()).toBe(true);
  expect(asked).toEqual([URL_OF_FILE]);
});

it("does not come any more once no byte came for a while", async () => {
  const { file } = started(create, (signal) => Promise.resolve(pieces(signal, 10, 1_000)));
  expect(await Promise.race([file(), sleep(400)])).toBe(false);
});

it("may wait longer for its first byte: a browser may hold the request back", async () => {
  const { file } = started(create, (signal) => sleep(200).then(() => pieces(signal, 10)));
  expect(await file()).toBe(true);
});

it("is fetched in the default cache mode: in WebKit no-store leaves a download that hangs", async () => {
  const { modes, file } = started(create, loads);
  await file();
  expect(modes).toEqual([undefined]);
});

it("never came if there was no first byte in time", async () => {
  const { file } = started(create, () => sleep(2_000).then(() => new Response("")));
  // A `fetch` that was aborted rejects.
  const { fetch } = globalThis;
  vi.stubGlobal("fetch", (url: string, init: { signal: AbortSignal }) =>
    Promise.race([
      fetch(url, init),
      new Promise((_, reject) => {
        init.signal.addEventListener("abort", () => reject(init.signal.reason as Error));
      }),
    ]),
  );
  expect(await Promise.race([file(), sleep(1_500)])).toBe(null);
});

it("is the one that the page's address named when the worker was made", async () => {
  const { asked, file } = started(() => {
    at("https://app.example/orders/");
    return new Worker("./worker.js");
  }, loads);
  at("https://app.example/customers/7/");
  await file();
  expect(asked).toEqual(["https://app.example/orders/worker.js"]);
});

it("is not fetched any longer once that is enough", async () => {
  const enough = new AbortController();
  let given: AbortSignal | null = null;
  const { file } = started(create, (signal) => {
    given = signal;
    return new Promise((_, reject) => {
      signal.addEventListener("abort", () => reject(signal.reason as Error));
    });
  });
  const answer = file(enough.signal);
  enough.abort();
  expect(await Promise.race([answer, sleep(400)])).toBe(false);
  expect((given as AbortSignal | null)?.aborted).toBe(true);
});

it.each([
  ["a page that may not fetch it", create, 1],
  ["a worker made some other way", silent, 0],
  ["a blob", () => new Worker("blob:https://app.example/1"), 0],
  ["a data URL", () => new Worker("DATA:text/javascript,0"), 0],
] as const)("is unknown to %s", async (_, make, requests) => {
  const { asked, file } = started(make, () => Promise.reject(new TypeError("Failed to fetch")));
  expect(await file()).toBe(false);
  expect(asked.length).toBe(requests);
});

it("belongs to the worker that the app returns, not to another one it makes", async () => {
  const { asked, file } = started(() => {
    create();
    return silent();
  }, loads);
  expect(await file()).toBe(false);
  expect(asked).toEqual([]);
});

it.each([
  [
    "an accessor",
    { get: () => Native, configurable: true, enumerable: false, set: () => undefined },
  ],
  ["read-only", { ...plain, writable: false }],
])("is unknown where the page's Worker is %s, which stays", async (_, own) => {
  let seen: unknown = null;
  const { asked, file } = started(
    () => {
      seen = globalThis.Worker;
      return create();
    },
    loads,
    own,
  );
  expect(seen).toBe(Native);
  expect(await file()).toBe(false);
  expect(asked).toEqual([]);
});

it("is unknown where the page inherits its Worker, and the page gets none of its own", () => {
  vi.stubGlobal("Worker", undefined);
  Reflect.deleteProperty(globalThis, "Worker");
  const above = Object.getPrototypeOf(globalThis) as object;
  Object.defineProperty(above, "Worker", plain);
  try {
    let seen: unknown = null;
    workerOwner(
      () => {
        seen = globalThis.Worker;
        return create();
      },
      { mobile: false },
    )(init());
    expect(seen).toBe(Native);
    expect(Object.hasOwn(globalThis, "Worker")).toBe(false);
  } finally {
    Reflect.deleteProperty(above, "Worker");
  }
});

it("leaves the app a worker of the browser's class, and of a class of its own", () => {
  const made: Worker[] = [];
  let own: unknown = null;
  started(() => {
    class Own extends Worker {}
    own = Own;
    const worker = create();
    made.push(worker, new Own(URL_OF_FILE));
    expect(worker).toBeInstanceOf(Worker);
    return worker;
  }, loads);
  expect(made[0]?.constructor).toBe(Native);
  expect(made[1]).toBeInstanceOf(Native);
  expect(made[1]?.constructor).toBe(own);
});

it("is known where the page has wrapped its Worker", async () => {
  class Wrapped extends Native {
    readonly wrapped = true;
  }
  let made: Worker | null = null;
  const { asked, file } = started(() => (made = create()), loads, { ...plain, value: Wrapped });
  expect(made).toMatchObject({ wrapped: true });
  expect(made).toBeInstanceOf(Wrapped);
  expect(await file()).toBe(true);
  expect(asked).toEqual([URL_OF_FILE]);
});

it("is the right one for two databases, also if one opens while the other is made", async () => {
  const urls = ["https://app.example/1.js", "https://app.example/2.js"] as const;
  const make = (n: 0 | 1) => () => new Worker(urls[n]);
  const start = (make: () => Worker) => workerOwner(make, { mobile: false })(init());
  const { asked } = started(create, loads);
  const enough = new AbortController().signal;
  for (const handle of [start(make(0)), start(make(1))]) await handle.file?.(enough, 60, FIRST_MS);
  expect(asked).toEqual(urls);
  let inner: ReturnType<typeof start> | null = null;
  const outer = start(() => {
    inner = start(make(0));
    return make(1)();
  });
  expect(globalThis.Worker).toBe(Native);
  for (const handle of [inner as ReturnType<typeof start> | null, outer])
    await handle?.file?.(enough, 60, FIRST_MS);
  expect(asked).toEqual([...urls, ...urls]);
});

it.each([
  [
    "throws",
    () => {
      create();
      throw new Error("no worker");
    },
  ],
  [
    "returns a promise",
    async () => {
      await Promise.resolve(create());
      return create();
    },
  ],
])("leaves the page's Worker as it was if the app's function %s", async (_, make) => {
  const { asked } = started(silent, loads);
  expect(() => workerOwner(make as unknown as () => Worker, { mobile: false })(init())).toThrow();
  expect(globalThis.Worker).toBe(Native);
  await sleep(20);
  expect(globalThis.Worker).toBe(Native);
  expect(asked).toEqual([]);
});

/** Two starts of one page; the file of the first worker hangs. What the page did, in order. */
const startedAgain = (make: () => Worker, answer: (signal: AbortSignal) => Promise<Response>) => {
  at("https://app.example/");
  vi.stubGlobal("Worker", Native);
  const did: string[] = [];
  let signal: AbortSignal | null = null;
  vi.stubGlobal("fetch", (url: string, init: RequestInit & { signal: AbortSignal }) => {
    did.push(`${String(init.cache)} ${url}`);
    signal = init.signal;
    return answer(init.signal);
  });
  let worker = null as Worker | null;
  const start = workerOwner(
    () => {
      did.push("worker");
      return (worker = make());
    },
    { mobile: false },
  );
  start(init()).terminate();
  const again = () => start(init(), true);
  return { did, again, signal: () => signal, worker: () => worker };
};
const never = () => new Promise<Response>(() => undefined);

it("is requested anew before the next worker is made if it hangs, as far as its first byte", async () => {
  let ended = false;
  const body = new ReadableStream({
    cancel: () => {
      ended = true;
    },
  });
  const { did, again } = startedAgain(create, () => Promise.resolve(new Response(body)));
  again();
  expect(did).toEqual(["worker", `reload ${URL_OF_FILE}`, "worker"]);
  await sleep(1);
  expect(ended).toBe(true);
});

it.each([
  ["a blob", () => new Worker("blob:https://app.example/1")],
  ["a worker made some other way", silent],
] as const)("is not requested anew for %s", (_, make) => {
  const { did, again } = startedAgain(make, never);
  again();
  expect(did).toEqual(["worker", "worker"]);
});

it("starts the next worker though the page may not request it anew", async () => {
  const { did, again } = startedAgain(create, () => Promise.reject(new TypeError("refused")));
  again();
  await sleep(1);
  expect(did.length).toBe(3);
});

it.each([
  [
    "its worker speaks",
    (_: { terminate(): void }, worker: Worker | null) => {
      worker?.onmessage?.({ data: { t: "minnow:progress", phase: "" } } as MessageEvent);
    },
  ],
  ["its worker is ended", (handle: { terminate(): void }) => handle.terminate()],
])("is not requested anew any longer once %s", async (_, happens) => {
  const { again, signal, worker } = startedAgain(create, never);
  const handle = again();
  await sleep(1);
  expect(signal()?.aborted).toBe(false);
  happens(handle, worker());
  await sleep(1);
  expect(signal()?.aborted).toBe(true);
});

it("is not requested anew any longer if the next worker cannot be made", () => {
  let fails = false;
  const { again, signal } = startedAgain(() => {
    if (fails) throw new Error("no worker");
    return create();
  }, never);
  fails = true;
  expect(again).toThrow("no worker");
  expect(signal()?.aborted).toBe(true);
});
