/** Dedicated worker hosting the 1.0 Minnow engine for the interactive home-page console. */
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
