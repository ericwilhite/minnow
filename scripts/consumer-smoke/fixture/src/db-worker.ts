import {
  chooseBackend,
  installOwnerWorker,
  type OwnerWorkerScope,
} from "@minnowdb/core/worker/auto";

installOwnerWorker(
  self as unknown as OwnerWorkerScope,
  async (database) => {
    if (database.startsWith("minnow-consumer-idb-")) {
      const chosen = await chooseBackend(database, {
        navigator: { locks: globalThis.navigator.locks },
        indexedDB: globalThis.indexedDB,
      });
      if (chosen.kind !== "indexeddb") throw new Error("IndexedDB storage is not available");
      return chosen.backend;
    }
    if (database.startsWith("minnow-consumer-opfs-")) {
      const chosen = await chooseBackend(database, {
        navigator: globalThis.navigator,
        FileSystemFileHandle: globalThis.FileSystemFileHandle,
      });
      if (chosen.kind !== "opfs") {
        throw new Error(`OPFS storage is not available (${chosen.opfsRefused ?? chosen.kind})`);
      }
      return chosen.backend;
    }
    return (await chooseBackend(database, globalThis)).backend;
  },
  {},
  { locks: navigator.locks },
);
