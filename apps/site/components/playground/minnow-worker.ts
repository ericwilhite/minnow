/** Dedicated worker hosting the 1.0 Minnow engine for the interactive home-page console. */
import {
  chooseBackend,
  installNativeOwnerWorker,
  type NativeWorkerScope,
} from "@minnowdb/core/worker/auto";

installNativeOwnerWorker(
  self as unknown as NativeWorkerScope,
  async (database) => (await chooseBackend(database, globalThis)).backend,
  {},
  { locks: navigator.locks },
);
