/**
 * Worker recipe like `@minnowdb/core/worker/auto`, with the engine in a file of its own, which
 * Chromium keeps compiled: a return visit starts faster. The worker must be built as an ES module
 * (Vite: `worker: { format: "es" }`) and served from a URL, not inlined. Importing installs nothing.
 */
import { installSplitWorker, type SplitEngine } from "../../split-worker.js";

/** The Vite plugin (entries/vite.ts) writes another word here if it finds no code of the app there. */
const ENGINE_FILE = "minnow-engine:shared";

/** Loads the engine, once: every later call gets the same module. */
const load = (): Promise<SplitEngine> => import("../../split-engine.js");

/** As in `@minnowdb/core/worker/auto`; the engine loads as soon as this is called. */
export const installOwnerWorker: SplitEngine["installOwnerWorker"] = (...args) =>
  installSplitWorker(
    load,
    () => import("../../compile-cache.js"),
    ENGINE_FILE,
    import.meta.url,
    ...args,
  );

/** As in `@minnowdb/core/worker/auto`. */
export const chooseBackend: SplitEngine["chooseBackend"] = async (...args) =>
  (await load()).chooseBackend(...args);

export { LegacyDataError, StoreConflictError, StoreLockedError } from "../../../storage-errors.js";
export type { OwnerWorkerScope } from "../../native-worker.js";
export type { OwnerBootOptions } from "../../native-boot.js";
export type { ChooseBackendOptions, ChosenBackend, StoragePlatform } from "../storage/auto.js";
