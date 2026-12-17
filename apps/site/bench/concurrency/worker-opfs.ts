/** Dedicated owner worker forcing OPFS storage for concurrency benchmarks. */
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
        navigator: globalThis.navigator,
        FileSystemFileHandle: globalThis.FileSystemFileHandle,
      },
      undefined,
      options,
    );
    if (chosen.kind !== "opfs") {
      throw new Error(
        `OPFS sync access handles are not available in this browser (${chosen.opfsRefused ?? chosen.kind}).`,
      );
    }
    return chosen.backend;
  },
  {},
  { locks: navigator.locks },
);
