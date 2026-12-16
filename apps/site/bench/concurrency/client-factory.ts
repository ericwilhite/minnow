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
      ownerBoots += 1;
      // Mirror graceful or error termination so UI host badges stay accurate.
      const originalTerminate = worker.terminate.bind(worker);
      worker.terminate = () => {
        if (activeWorker === worker) {
          activeWorker = null;
          notifyOwner();
        }
        originalTerminate();
      };
      worker.addEventListener("error", () => {
        if (activeWorker === worker) {
          activeWorker = null;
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
      activeWorker = null;
      notifyOwner();
      target.terminate();
      return true;
    },
    close: async () => {
      activeWorker = null;
      await client.close();
    },
  };
}
