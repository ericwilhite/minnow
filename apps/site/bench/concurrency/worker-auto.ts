/** Dedicated owner worker (auto backend: OPFS with IndexedDB fallback) for concurrency demos & benchmarks. */
import {
  chooseBackend,
  installOwnerWorker,
  type OwnerWorkerScope,
} from "@minnowdb/core/worker/auto";

installOwnerWorker(
  self as unknown as OwnerWorkerScope,
  async (database, options) =>
    (await chooseBackend(database, globalThis, undefined, options)).backend,
  {},
  { locks: navigator.locks },
);
