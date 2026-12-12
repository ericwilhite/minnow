/**
 * The worker half of `scripts/live-wide-bench.mts`: a 1.0 Minnow owner worker on one port, and
 * this isolate's allocation profiler on another. Run by Node directly (type stripping), so it
 * imports the built packages, exactly as an application's worker would.
 */
import { Session } from "node:inspector/promises";
import { parentPort, workerData } from "node:worker_threads";
import type { MessagePort } from "node:worker_threads";
import {
  installNativeOwnerWorker,
  MemoryBackend,
  type NativeWorkerScope,
} from "@minnowdb/core/worker/memory";
import { startAllocationSampling } from "./allocation-sampling.mts";

const { database, control } = workerData as { database: MessagePort; control: MessagePort };
const scope: NativeWorkerScope = {
  onmessage: null,
  postMessage: (message: unknown, transfer?: Transferable[]) => {
    database.postMessage(message, transfer as never);
  },
};
database.on("message", (data: unknown) => {
  scope.onmessage?.({ data, ports: [] } as unknown as MessageEvent);
});
const fakeLocks: LockManager = {
  request: async (_name: string, optsOrCb: unknown, maybeCb?: unknown) => {
    const cb = (typeof optsOrCb === "function" ? optsOrCb : maybeCb) as (
      lock: Lock,
    ) => Promise<unknown>;
    return cb({ name: _name, mode: "exclusive" });
  },
  query: async () => ({ held: [], pending: [] }),
};
installNativeOwnerWorker(scope, () => new MemoryBackend(), {}, { locks: fakeLocks });
database.start();

const session = new Session();
session.connect();
let stop: (() => Promise<unknown>) | undefined;
control.on("message", (command: "start" | "stop") => {
  void (async () => {
    if (command === "start") {
      stop = await startAllocationSampling(session);
      control.postMessage({ started: true });
    } else {
      const report = await stop?.();
      stop = undefined;
      control.postMessage(report);
    }
  })();
});
parentPort?.postMessage("ready");
