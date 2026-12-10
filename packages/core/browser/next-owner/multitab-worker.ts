/**
 * The multi-tab lane's owner worker (browser-tests/next-owner-multitab.spec.ts): the real
 * native owner through the 1.0 cutover entry (`owner/entries/worker/auto`), not the stand-ins.
 * `?store=opfs|indexeddb` picks the adapter; the chosen kind is checked.
 */
import {
  chooseBackend,
  installNativeOwnerWorker,
  type NativeWorkerScope,
  type StoragePlatform,
} from "../../dist/next/owner/entries/worker/auto.js";

const store = new URL(self.location.href).searchParams.get("store");
if (store !== "opfs" && store !== "indexeddb") throw new Error(`Unknown store ${String(store)}`);
const platform: StoragePlatform =
  store === "opfs"
    ? globalThis
    : { indexedDB: self.indexedDB, navigator: { locks: navigator.locks } };

// Test knob: `{ ms }` on `minnow-multitab:hang` blocks this worker's thread, the way a frozen or
// starved owner looks to its clients (locks held, nothing answered).
const hang = new BroadcastChannel("minnow-multitab:hang");
hang.onmessage = (event: MessageEvent<{ ms: number }>) => {
  const until = Date.now() + event.data.ms;
  while (Date.now() < until) {
    /* spin */
  }
};

installNativeOwnerWorker(
  self as unknown as NativeWorkerScope,
  async (database) => {
    const chosen = await chooseBackend(database, platform);
    if (chosen.kind !== store) throw new Error(`Asked for ${store}, got ${chosen.kind}`);
    return chosen.backend;
  },
  { memoryLimitBytes: 256 * 1024 * 1024 },
  { locks: navigator.locks },
);
