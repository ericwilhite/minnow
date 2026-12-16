/** Dedicated owner worker (auto backend: OPFS with IndexedDB fallback) for concurrency demos & benchmarks. */
import {
  chooseBackend,
  installNativeOwnerWorker,
  type NativeWorkerScope,
} from "@minnowdb/core/worker/auto";

installNativeOwnerWorker(
  self as unknown as NativeWorkerScope,
  async (database, options) =>
    (await chooseBackend(database, globalThis, undefined, options)).backend,
  {},
  { locks: navigator.locks },
);
