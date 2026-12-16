// This indirection makes the browser suites resolve the same package export applications use.
// Importing the source entry directly would let a stale or missing `./worker/auto` export go unnoticed.
import {
  chooseBackend,
  installNativeOwnerWorker,
  type NativeWorkerScope,
} from "@minnowdb/core/worker/auto";
import { MemoryBackend } from "@minnowdb/core/storage/memory";

const searchParams = new URL(self.location.href).searchParams;
const requestedStore = searchParams.get("store");
const requestedMemoryMiB = Number(searchParams.get("memoryMiB"));
const memoryLimitBytes =
  Number.isSafeInteger(requestedMemoryMiB) && requestedMemoryMiB > 0
    ? requestedMemoryMiB * 1024 * 1024
    : undefined;

installNativeOwnerWorker(
  self as unknown as NativeWorkerScope,
  async (database) => {
    if (requestedStore === "memory") {
      return new MemoryBackend({ name: `minnow:${database}` });
    }
    if (requestedStore === "opfs") {
      const chosen = await chooseBackend(database, {
        navigator: globalThis.navigator,
        FileSystemFileHandle: globalThis.FileSystemFileHandle,
      });
      if (chosen.kind !== "opfs") {
        throw new Error(
          `OPFS sync access handles are not available (${chosen.opfsRefused ?? chosen.kind})`,
        );
      }
      return chosen.backend;
    }
    if (requestedStore === "indexeddb") {
      const chosen = await chooseBackend(database, {
        navigator: { locks: globalThis.navigator.locks },
        indexedDB: globalThis.indexedDB,
      });
      if (chosen.kind !== "indexeddb") {
        throw new Error("IndexedDB storage is not available");
      }
      return chosen.backend;
    }
    return (await chooseBackend(database, globalThis)).backend;
  },
  memoryLimitBytes === undefined ? {} : { memoryLimitBytes },
  { locks: navigator.locks },
);
