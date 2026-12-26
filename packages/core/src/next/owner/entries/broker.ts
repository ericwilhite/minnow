/**
 * Multi-tab SharedWorker broker entry: call `installBroker(self, navigator.locks)` from your
 * SharedWorker module, and pass `openBroker: () => new SharedWorker(url, { type: "module", name }).port`
 * to the client. Importing installs nothing.
 */
export { serveBroker as installBroker } from "../broker.js";
export type { LockQuery } from "../broker.js";
