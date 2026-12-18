/** Dedicated owner worker forcing OPFS storage for concurrency benchmarks. */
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
