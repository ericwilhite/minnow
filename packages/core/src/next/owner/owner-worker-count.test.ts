/** How often a page creates its owner worker: each one is a multi-megabyte script to compile. */
import { afterEach, expect, it, vi } from "vitest";
import { connectNativeWorkerClient } from "./client-worker-connect.js";
import { hostLockName } from "./election.js";
import type { WebLockManager } from "./web-locks.js";

const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0).reverse()) cleanup();
});
const settle = () => new Promise((resolve) => setTimeout(resolve, 50));

/** A page whose broker says nothing, or that no owner exists; `held` lists the locks others hold. */
function page(options: { readonly held?: readonly string[]; readonly noOwner?: boolean }) {
  const workers: Worker[] = [];
  const locks: WebLockManager = {
    query: async () => ({
      held: (options.held ?? []).map((name) => ({ name, clientId: "other" })),
      pending: [],
    }),
    request: async (_name: string, ...rest: unknown[]) =>
      (rest.at(-1) as (lock: unknown) => unknown)({}),
  };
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
  const { client, workers } = page({ held: [hostLockName("count")] });
  void client.ready().catch(() => undefined);
  await settle();
  expect(workers).toHaveLength(0);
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
