// An IndexedDB worker whose store gives up after twelve seconds of silence instead of thirty, so a
// browser test can hold the database and watch initialization report the stall.
import { IndexedDbBlockStore } from "../src/storage/indexeddb.js";
import { attachDatabaseWorker, singleStoreFactory } from "../src/engine/worker-host.js";

attachDatabaseWorker(self, {
  createStore: singleStoreFactory("indexeddb", (descriptor) =>
    IndexedDbBlockStore.open({ name: descriptor.name, unresponsiveAfterMs: 12_000 }),
  ),
});
