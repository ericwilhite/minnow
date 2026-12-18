"use client";
/**
 * Connects a real Minnow 1.0 `MinnowDatabaseClient` with owner-worker lifecycle tracking,
 * SharedWorker broker routing, and an explicit abrupt-crash trigger (`terminateActiveOwnerWorker`)
 * for resiliency testing.
 */
import type { ClientStatus, MinnowDatabaseClient } from "@minnowdb/core/client";
import type { ConcurrencyDurability, ConcurrencyStorage } from "./protocol";

export interface TrackedMinnowClient {
  readonly client: MinnowDatabaseClient;
  readonly usesBroker: boolean;
  readonly isHostingOwner: () => boolean;
  readonly ownerBootCount: () => number;
  /** Abruptly kills the live owner Web Worker without graceful step-down or flush. */
  readonly terminateActiveOwnerWorker: () => boolean;
  readonly close: () => Promise<void>;
}

function createOwnerWorkerFor(storage: ConcurrencyStorage): Worker {
  switch (storage) {
    case "opfs":
      return new Worker(new URL("./worker-opfs.ts", import.meta.url), { type: "module" });
    case "indexeddb":
      return new Worker(new URL("./worker-idb.ts", import.meta.url), { type: "module" });
    case "auto":
      return new Worker(new URL("./worker-auto.ts", import.meta.url), { type: "module" });
  }
}

export async function connectTrackedMinnowClient(options: {
  database: string;
  storage: ConcurrencyStorage;
  durability?: ConcurrencyDurability;
  onStatusChange?: (status: ClientStatus) => void;
  onOwnerStateChange?: (state: { hostingOwner: boolean; ownerBoots: number }) => void;
}): Promise<TrackedMinnowClient> {
  const { connectNativeWorkerClient } = await import("@minnowdb/core/client");
  const usesBroker = typeof SharedWorker === "function";
  let activeWorker: Worker | null = null;
  let activeWorkerReady = false;
  let ownerBoots = 0;

  const notifyOwner = () => {
    options.onOwnerStateChange?.({
      hostingOwner: activeWorker !== null,
      ownerBoots,
    });
  };

  const openBroker = usesBroker
    ? () =>
        new SharedWorker(new URL("./broker.ts", import.meta.url), {
          type: "module",
        }).port
    : null;

  const client = connectNativeWorkerClient({
    database: options.database,
    locks: navigator.locks,
    openBroker,
    ...(options.durability === undefined
      ? {}
      : {
          settings: {
            durability: options.durability,
            indexeddb: { durability: options.durability },
          },
        }),
    createOwnerWorker: () => {
      const worker = createOwnerWorkerFor(options.storage);
      activeWorker = worker;
      activeWorkerReady = false;
      ownerBoots += 1;
      worker.addEventListener("message", (event: MessageEvent) => {
        const data = event.data as { t?: unknown } | null;
        if (activeWorker === worker && data?.t === "minnow:ready") {
          activeWorkerReady = true;
        }
      });
      // Mirror graceful or error termination so UI host badges stay accurate.
      const originalTerminate = worker.terminate.bind(worker);
      worker.terminate = () => {
        if (activeWorker === worker) {
          activeWorker = null;
          activeWorkerReady = false;
          notifyOwner();
        }
        originalTerminate();
      };
      worker.addEventListener("error", () => {
        if (activeWorker === worker) {
          activeWorker = null;
          activeWorkerReady = false;
          notifyOwner();
        }
      });
      notifyOwner();
      return worker;
    },
    context: () => ({
      kind: "page",
      visible: document.visibilityState !== "hidden",
      platform: { mobile: false },
      superseded: false,
    }),
    platform: { mobile: false },
    ...(options.onStatusChange === undefined ? {} : { onStatusChange: options.onStatusChange }),
  });

  return {
    client,
    usesBroker,
    isHostingOwner: () => activeWorker !== null,
    ownerBootCount: () => ownerBoots,
    terminateActiveOwnerWorker: () => {
      const target = activeWorker;
      if (target === null) return false;
      const wasReady = activeWorkerReady;
      activeWorker = null;
      activeWorkerReady = false;
      notifyOwner();
      target.terminate();
      // When killed mid-startup (before the worker stole the host Web Lock and posted
      // `minnow:ready`), DOM `Worker.terminate()` suppresses `error` events even though a real
      // worker process crash fires `onerror`. Dispatching `error` in that boot window lets the
      // host release its startup lock immediately; once ready, keep silent termination so real
      // Web Lock release + silence detection drives failover.
      if (!wasReady) {
        target.dispatchEvent(
          new ErrorEvent("error", { message: "Abrupt owner worker crash during startup" }),
        );
      }
      return true;
    },
    close: async () => {
      activeWorker = null;
      activeWorkerReady = false;
      await client.close();
    },
  };
}
