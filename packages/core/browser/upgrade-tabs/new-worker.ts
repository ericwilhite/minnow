/** The owner worker of `new-page.ts`; its name says which storage to use. */
import {
  chooseBackend,
  installOwnerWorker,
  type OwnerWorkerScope,
} from "@minnowdb/core/worker/auto";
import { MemoryBackend } from "@minnowdb/core/worker/memory";

installOwnerWorker(
  self as unknown as OwnerWorkerScope,
  async (database, options) => {
    if (self.name === "memory") return new MemoryBackend();
    const platform =
      self.name === "indexeddb"
        ? { navigator: { locks: navigator.locks }, indexedDB: globalThis.indexedDB }
        : globalThis;
    const chosen = await chooseBackend(database, platform, undefined, options);
    if (chosen.kind !== self.name)
      throw new Error(`asked for ${self.name}, got ${chosen.kind} (${String(chosen.opfsRefused)})`);
    return chosen.backend;
  },
  {},
  { locks: navigator.locks },
);
