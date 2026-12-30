/**
 * The resiliency owner worker on a disk the page can fill (`browser-tests/
 * next-owner-full-storage.spec.ts`): where the browser's real quota cannot be lowered, its OPFS
 * file handles refuse to grow, with the error the platform throws for a full origin.
 *
 * The `disk` query parameter names the BroadcastChannel on which the page says whether it is full.
 */
import "./resiliency-integrity-worker.js";

const name = new URL(self.location.href).searchParams.get("disk");
if (name === null) throw new Error("No disk channel named");
let full = false;
new BroadcastChannel(name).onmessage = (event: MessageEvent) => {
  full = event.data === true;
};
const handle = FileSystemSyncAccessHandle.prototype;
// eslint-disable-next-line @typescript-eslint/unbound-method -- called with its handle below.
const write = handle.write;
handle.write = function (this: FileSystemSyncAccessHandle, data, options) {
  if (full && (options?.at ?? 0) + data.byteLength > this.getSize())
    throw new DOMException("The quota has been exceeded.", "QuotaExceededError");
  return write.call(this, data, options);
};
