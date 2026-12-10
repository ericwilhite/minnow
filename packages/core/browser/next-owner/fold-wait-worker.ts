/**
 * Owner worker of the gated fold-wait measurement (browser-tests/next-owner-fold-wait.spec.ts):
 * the shipped native owner over the real backend choice, plus a timeline of the idle fold (F8).
 * Each fold's freeze (`maintenance.idleFolds`) and each flush's durable root switch
 * (`maintenance.flushes`) is posted on the BroadcastChannel `fold-wait:<database>` with its
 * absolute time, so the page can tell which of its operations arrived while a fold ran.
 * The database name picks the store: `opfs-…` or `indexeddb-…`.
 */
import {
  chooseBackend,
  installNativeOwnerWorker,
  type NativeWorkerScope,
  type StoragePlatform,
} from "../../src/next/owner/entries/worker/auto.js";
import { WritePathImpl } from "../../src/next/write/engine.js";

export interface FoldEvent {
  readonly t: number;
  readonly key: "idleFolds" | "flushes";
}

const now = () => performance.timeOrigin + performance.now();
const channels = new Map<string, BroadcastChannel>();
let database = "";
interface Instrumented {
  maintenance: Record<string, number>;
}
const proto = WritePathImpl.prototype as unknown as {
  startInitialMaintenance: (this: Instrumented) => void;
};
const start = proto.startInitialMaintenance;
proto.startInitialMaintenance = function (this: Instrumented) {
  const channel = channels.get(database);
  this.maintenance = new Proxy(this.maintenance, {
    set(target, key, value: number) {
      if (key === "idleFolds" || key === "flushes")
        channel?.postMessage({ t: now(), key } satisfies FoldEvent);
      target[key as string] = value;
      return true;
    },
  });
  start.call(this);
};

installNativeOwnerWorker(
  self as unknown as NativeWorkerScope,
  async (name) => {
    database = name;
    if (!channels.has(name)) channels.set(name, new BroadcastChannel(`fold-wait:${name}`));
    const store = name.startsWith("opfs-") ? "opfs" : "indexeddb";
    const platform: StoragePlatform =
      store === "opfs"
        ? globalThis
        : { indexedDB: self.indexedDB, navigator: { locks: navigator.locks } };
    const chosen = await chooseBackend(name, platform);
    if (chosen.kind !== store)
      throw new Error(`Asked for ${store}, the backend choice gave ${chosen.kind}`);
    return chosen.backend;
  },
  { memoryLimitBytes: 256 << 20 },
  { locks: navigator.locks },
);
