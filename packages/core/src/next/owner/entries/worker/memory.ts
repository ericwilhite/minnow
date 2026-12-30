/** Worker recipe: `installOwnerWorker` over an in-memory store. Importing installs nothing. */
export { installOwnerWorker } from "../../native-worker.js";
export type { OwnerWorkerScope } from "../../native-worker.js";
export type { OwnerBootOptions } from "../../native-boot.js";
export { MemoryBackend } from "../storage/memory.js";
