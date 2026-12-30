/**
 * The resiliency owner worker on an IndexedDB the page can silence (`browser-tests/
 * next-owner-silent-storage.spec.ts`), as WebKit does now and then for a whole browser session:
 * the platform goes on, but its events do not arrive. Or on storage that is only slow, OPFS too.
 *
 * Query parameters: `channel` names the BroadcastChannel on which the page changes the mode, `mode`
 * is the mode now, and `silentMs` shortens the time the engine waits.
 */
import "./resiliency-integrity-worker.js";
import { silenceTiming } from "../../dist/next/silence.js";

/**
 * `all`: no event arrives. `commits`: only those that say a write of the log completed do not, so
 * the commit is stored and nobody hears of it. A number: each transaction completes so many ms late,
 * and each OPFS flush takes so many ms longer.
 */
export type Silence = "none" | "all" | "commits" | number;

const parameters = new URL(self.location.href).searchParams;
const first = parameters.get("mode") ?? "none";
let mode = (/^\d+$/u.test(first) ? Number(first) : first) as Silence;
new BroadcastChannel(parameters.get("channel") ?? "").onmessage = (event: MessageEvent) => {
  mode = event.data as Silence;
};
const silentMs = parameters.get("silentMs");
if (silentMs !== null)
  Object.assign(silenceTiming, { tickMs: 100, pauseMs: 1_000, silentMs: Number(silentMs) });

const writesLog = (target: object): boolean =>
  target instanceof IDBTransaction &&
  target.mode === "readwrite" &&
  target.objectStoreNames.contains("log");

/** Handlers of `name` set on `prototype` from now on hear only what the mode lets through. */
function filter(prototype: object, name: string, commits: boolean): void {
  const property = Object.getOwnPropertyDescriptor(prototype, name);
  if (property?.set === undefined) throw new Error(`No ${name} to silence`);
  Object.defineProperty(prototype, name, {
    ...property,
    set(this: object, handler: ((event: Event) => unknown) | null) {
      property.set?.call(
        this,
        handler === null
          ? null
          : (event: Event) => {
              if (mode === "all" || (mode === "commits" && commits && writesLog(this))) return;
              if (commits && typeof mode === "number")
                setTimeout(() => handler.call(this, event), mode);
              else handler.call(this, event);
            },
      );
    },
  });
}
filter(IDBTransaction.prototype, "oncomplete", true);
filter(IDBTransaction.prototype, "onabort", true);
filter(IDBRequest.prototype, "onsuccess", false);
filter(IDBRequest.prototype, "onerror", false);

const handle = FileSystemSyncAccessHandle.prototype;
// eslint-disable-next-line @typescript-eslint/unbound-method -- called with its handle below.
const flush = handle.flush;
handle.flush = function (this: FileSystemSyncAccessHandle) {
  const until = performance.now() + (typeof mode === "number" ? mode : 0);
  while (performance.now() < until);
  flush.call(this);
};
