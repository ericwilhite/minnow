import {
  createOpfsBackend,
  installNativeOwnerWorker,
  type NativeWorkerScope,
} from "../../dist/next/owner/entries/worker/opfs.js";
import { Governor, type NativeGrantGroupOptions } from "../../dist/next/memory/governor.js";
import { webLocks } from "../../dist/next/storage/opfs.js";

// Let the second tab send after the first reaches its metadata request. Do not delay or
// change admission: main must remain stalled, and the fix must be free to refuse at once.
// eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
const admitGroup = Governor.prototype.admitGroup;
Governor.prototype.admitGroup = function (this: Governor, options: NativeGrantGroupOptions) {
  if (options.label === "complete grow write path metadata" && options.holdings !== undefined)
    self.postMessage({ t: "statement-metadata-admission" });
  if (options.label === "write path memtable") self.postMessage({ t: "memtable-admission" });
  return admitGroup.call(this, options);
};

installNativeOwnerWorker(
  self as unknown as NativeWorkerScope,
  async (name) => {
    const root = await navigator.storage.getDirectory();
    const directory = await root.getDirectoryHandle(name, { create: true });
    return createOpfsBackend({ name, directory, locks: webLocks(navigator.locks) });
  },
  // The page picks the cap (`?capMiB=`); 40 MiB by default.
  { memoryLimitBytes: Number(new URL(self.location.href).searchParams.get("capMiB") ?? 40) << 20 },
  { locks: navigator.locks },
);
