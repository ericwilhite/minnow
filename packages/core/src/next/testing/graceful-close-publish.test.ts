/**
 * Closing the page that owns the database while the store is slow only to publish a root. The rows
 * are durable in the log before the close starts, so the release may not fail, and the next owner
 * has every row.
 */
import { afterEach, expect, it, vi } from "vitest";
import { MemoryBackend } from "../storage/memory-store.js";
import { connectNativeWorkerClient } from "../owner/client-worker-connect.js";
import { installNativeOwnerWorker, type NativeWorkerScope } from "../owner/native-worker.js";
import { FakeLockRegistry } from "./fake-locks.js";

afterEach(() => {
  vi.restoreAllMocks();
});

const ROWS = 3_000;
const nothing = () => Promise.resolve();

/** `backend` whose sessions run `before` ahead of every call that writes table data or a root. */
function intercepted(
  backend: MemoryBackend,
  before: (call: string) => Promise<void>,
): MemoryBackend {
  const open = backend.open.bind(backend);
  backend.open = async (lease) => {
    const session = await open(lease);
    return new Proxy(session, {
      get(target, name) {
        const value: unknown = Reflect.get(target, name, target);
        if (typeof value !== "function") return value;
        const call = (value as (...args: unknown[]) => unknown).bind(target);
        if (name !== "writeData" && name !== "publish") return call;
        return async (...args: unknown[]) => {
          await before(name);
          return call(...args);
        };
      },
    });
  };
  return backend;
}

/** A page that hosts the database itself, its worker running in this thread. */
function connect(backend: MemoryBackend, registry: FakeLockRegistry) {
  return connectNativeWorkerClient({
    database: "closing",
    locks: registry.context(),
    context: () => ({
      kind: "page",
      visible: true,
      platform: { mobile: false },
      superseded: false,
    }),
    platform: { mobile: false },
    lifecycleTarget: null,
    announcements: false,
    openBroker: null,
    createOwnerWorker: () => {
      const worker = {
        onmessage: null as ((event: MessageEvent) => void) | null,
        onerror: null,
        postMessage: (data: unknown) => {
          queueMicrotask(() => scope.onmessage?.({ data }));
        },
        terminate: () => undefined,
      };
      const scope: NativeWorkerScope = {
        onmessage: null,
        postMessage: (data) => {
          queueMicrotask(() => worker.onmessage?.({ data } as MessageEvent));
        },
      };
      installNativeOwnerWorker(scope, () => backend, {}, { locks: registry.context() });
      return worker as unknown as Worker;
    },
  });
}

it("releases cleanly when one publication outlasts the close drain", async () => {
  const errors = vi.spyOn(console, "error").mockImplementation(() => undefined);
  let stuck = false;
  let closing = false;
  const backend = intercepted(new MemoryBackend(), (call) => {
    if (!closing || stuck || call !== "publish") return nothing();
    stuck = true;
    return new Promise((resolve) => setTimeout(resolve, 700));
  });
  const registry = new FakeLockRegistry();
  const page = connect(backend, registry);
  await page.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
  const ids = Array.from({ length: ROWS }, (_, id) => id);
  await page.insert("t", { columns: { id: ids, v: ids.map(() => "x".repeat(1_000)) } });
  closing = true;
  await page.close();
  expect(errors.mock.calls).toEqual([]);

  const next = connect(backend, registry);
  const count = await next.query("SELECT COUNT(*) AS n FROM t");
  expect(count.rows()).toEqual([{ n: ROWS }]);
  await next.close();
});
