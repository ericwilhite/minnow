/**
 * Internal broker recipe: an application's SharedWorker module calls
 * `installNativeBroker(self, navigator.locks)`, and the page passes
 * `openBroker: () => new SharedWorker(url, { type: "module", name }).port` to the client. Without a
 * broker, a tab reaches only an owner it starts itself (election.ts "Reaching the owner").
 * Importing installs nothing.
 */
export { serveBroker as installNativeBroker } from "../broker.js";
export type { LockQuery } from "../broker.js";
