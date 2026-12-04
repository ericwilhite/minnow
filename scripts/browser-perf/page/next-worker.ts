/**
 * The 1.0 rebuild's owner worker, built from its cutover entry `owner/entries/worker/auto`: the
 * shipped backend choice (`chooseBackend`) and worker installation, nothing test-only.
 * `?store=indexeddb` hides OPFS from the choice, so it takes the IndexedDB branch a platform
 * without OPFS takes; `?store=opfs` passes the real platform. Either way the chosen kind is
 * checked, so a variant never silently measures the other adapter.
 */
import {
  chooseBackend,
  installNativeOwnerWorker,
  type NativeWorkerScope,
  type StoragePlatform,
} from "../../../packages/core/src/next/owner/entries/worker/auto.ts";
import type { WebLockManager } from "../../../packages/core/src/next/owner/web-locks.ts";
import { NEXT_MEMORY_LIMIT_BYTES } from "../catalogue.ts";

const store = new URL(self.location.href).searchParams.get("store");
if (store !== "opfs" && store !== "indexeddb")
  throw new Error(`Unknown next/ store ${String(store)}`);
const platform: StoragePlatform =
  store === "opfs"
    ? globalThis
    : { indexedDB: self.indexedDB, navigator: { locks: navigator.locks } };

installNativeOwnerWorker(
  self as unknown as NativeWorkerScope,
  async (database) => {
    const chosen = await chooseBackend(database, platform);
    if (chosen.kind !== store)
      throw new Error(`Asked for ${store}, the backend choice gave ${chosen.kind}`);
    return chosen.backend;
  },
  // The page always sends its cap in the settings; this is only the worker's fallback.
  { memoryLimitBytes: NEXT_MEMORY_LIMIT_BYTES },
  { locks: navigator.locks as unknown as WebLockManager },
);
