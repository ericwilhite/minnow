/** Dedicated owner worker forcing IndexedDB storage for concurrency benchmarks. */
import {
  chooseBackend,
  installNativeOwnerWorker,
  type NativeWorkerScope,
} from "@minnowdb/core/worker/auto";

installNativeOwnerWorker(
  self as unknown as NativeWorkerScope,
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
