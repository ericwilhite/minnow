/** How often a page creates its owner worker: each one is a multi-megabyte script to compile. */
import { afterEach, expect, it, vi } from "vitest";
import { connectNativeWorkerClient } from "../owner/client-worker-connect.js";
import { hostLockName } from "../owner/election.js";
import { webLocks, type WebLockManager } from "../owner/web-locks.js";
import { FakeLockRegistry } from "./fake-locks.js";

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
});
const settle = () => new Promise((resolve) => setTimeout(resolve, 50));

/** A page whose broker says nothing, or that no owner exists. */
function page(options: { readonly locks?: WebLockManager; readonly noOwner?: boolean }) {
  const workers: Worker[] = [];
  const locks = options.locks ?? new FakeLockRegistry().context();
  const client = connectNativeWorkerClient({
    database: "count",
    locks,
    context: () => ({
      kind: "page",
      visible: true,
      platform: { mobile: false },
      superseded: false,
    }),
    platform: { mobile: false },
    lifecycleTarget: null,
    announcements: false,
    openBroker: () => {
      const { port1, port2 } = new MessageChannel();
      port1.onmessage = (event: MessageEvent) => {
        const message = event.data as { readonly t: string; readonly nonce: number };
        if (message.t === "connect" && options.noOwner === true)
          port1.postMessage({ t: "noOwner", nonce: message.nonce });
      };
      cleanups.push(() => {
        port1.close();
        port2.close();
      });
      return port2;
    },
    createOwnerWorker: () => {
      const worker = {
        onmessage: null,
        onerror: null,
        postMessage: () => undefined,
        terminate: () => undefined,
      };
      workers.push(worker as unknown as Worker);
      return worker as unknown as Worker;
    },
  });
  cleanups.push(() => {
    void client.close().catch(() => undefined);
  });
  return { client, workers };
}

it("creates none while another tab owns the database", async () => {
  const registry = new FakeLockRegistry();
  await webLocks(registry.context()).request(hostLockName("count"), {});
  const { client, workers } = page({ locks: registry.context() });
  void client.ready().catch(() => undefined);
  await settle();
  expect(workers).toHaveLength(0);
});

it("asks the broker when the browser refuses to say whether the lock is free", async () => {
  const own = new FakeLockRegistry().context();
  const locks: WebLockManager = {
    request: (name, options, callback) =>
      options.ifAvailable === true
        ? Promise.reject(new DOMException("No locks here", "SecurityError"))
        : own.request(name, options, callback),
  };
  const { client, workers } = page({ locks, noOwner: true });
  void client.ready().catch(() => undefined);
  await vi.waitFor(() => {
    expect(workers).toHaveLength(1);
  });
});

it("creates one, however late and often the app calls ready()", async () => {
  const { client, workers } = page({ noOwner: true });
  void client.query("SELECT 1 AS a").catch(() => undefined);
  await vi.waitFor(() => {
    expect(workers).toHaveLength(1);
  });
  await settle();
  void client.ready().catch(() => undefined);
  void client.ready().catch(() => undefined);
  await settle();
  expect(workers).toHaveLength(1);
});

it("creates none for ready() on a closed client", async () => {
  const { client, workers } = page({ noOwner: true });
  void client.query("SELECT 1 AS a").catch(() => undefined);
  await settle();
  void client.close().catch(() => undefined);
  await settle();
  const created = workers.length;
  await expect(client.ready()).rejects.toThrow();
  await settle();
  expect(workers).toHaveLength(created);
});
