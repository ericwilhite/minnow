/** Dedicated owner worker forcing IndexedDB storage for concurrency benchmarks. */
import {
  chooseBackend,
  installOwnerWorker,
  type OwnerWorkerScope,
} from "@minnowdb/core/worker/auto";

installOwnerWorker(
  self as unknown as OwnerWorkerScope,
  async (database, options) => {
    const chosen = await chooseBackend(
      database,
      {
        navigator: { locks: globalThis.navigator.locks },
        indexedDB: globalThis.indexedDB,
      },
      undefined,
      options,
    );
    if (chosen.kind !== "indexeddb") {
      throw new Error("IndexedDB storage is not available in this browser.");
    }
    return chosen.backend;
  },
  {},
  { locks: navigator.locks },
);
