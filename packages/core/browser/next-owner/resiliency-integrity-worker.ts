/**
 * Owner worker for the real-browser resiliency, corruption self-healing, `checkIntegrity()`, and
 * `reindex()` suite (`browser-tests/next-owner-resiliency-integrity.spec.ts`).
 *
 * Deliberately omits `memoryLimitBytes` so the worker exercises `DEFAULT_MEMORY_LIMIT_BYTES`
 * (128 MiB) end-to-end unless the client explicitly supplies an override.
 */
import {
  chooseBackend,
  installNativeOwnerWorker,
  type NativeWorkerScope,
  type StoragePlatform,
} from "../../dist/next/owner/entries/worker/auto.js";

const store = new URL(self.location.href).searchParams.get("store");
if (store !== "opfs" && store !== "indexeddb") throw new Error(`Unknown store ${String(store)}`);
const platform: StoragePlatform =
  store === "opfs"
    ? globalThis
    : { indexedDB: self.indexedDB, navigator: { locks: navigator.locks } };

installNativeOwnerWorker(
  self as unknown as NativeWorkerScope,
  async (database) => {
    const chosen = await chooseBackend(database, platform);
    if (chosen.kind !== store) throw new Error(`Asked for ${store}, got ${chosen.kind}`);
    return chosen.backend;
  },
  {},
  { locks: navigator.locks },
);
