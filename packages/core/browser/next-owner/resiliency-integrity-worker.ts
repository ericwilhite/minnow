/**
 * Owner worker for the real-browser resiliency, corruption self-healing, `checkIntegrity()`, and
 * `reindex()` suite (`browser-tests/next-owner-resiliency-integrity.spec.ts`).
 *
 * Deliberately omits `memoryLimitBytes` so the worker exercises `DEFAULT_MEMORY_LIMIT_BYTES`
 * (256 MiB) end-to-end unless the client explicitly supplies an override.
 */
import {
  chooseBackend,
  installOwnerWorker,
  type OwnerWorkerScope,
  type StoragePlatform,
} from "../../dist/next/owner/entries/worker/auto.js";

const store = new URL(self.location.href).searchParams.get("store");
if (store !== "opfs" && store !== "indexeddb") throw new Error(`Unknown store ${String(store)}`);
const platform: StoragePlatform =
  store === "opfs"
    ? globalThis
    : { indexedDB: self.indexedDB, navigator: { locks: navigator.locks } };

installOwnerWorker(
  self as unknown as OwnerWorkerScope,
  async (database) => {
    const chosen = await chooseBackend(database, platform);
    if (chosen.kind !== store) throw new Error(`Asked for ${store}, got ${chosen.kind}`);
    return chosen.backend;
  },
  {},
  { locks: navigator.locks },
);
