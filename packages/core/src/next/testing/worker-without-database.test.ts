/**
 * A page of a newer build that shares no protocol with the open tabs starts its own worker without
 * a database first (connector.ts `#loads`): they leave only for a worker that runs. So every way to
 * install an owner worker must answer that at once, with a refusal, and open no storage.
 */
import { expect, it } from "vitest";
import { FakeLockRegistry } from "./fake-locks.js";
import { sleep } from "../async.test-support.js";
import { workerOwner } from "../owner/connector.js";
import { serveOwnerWorker, type OwnerEngineFactory } from "../owner/host.js";
import { installOwnerWorker, type OwnerWorkerScope } from "../owner/native-worker.js";

const locks = new FakeLockRegistry().context();
let opened = 0;
const open = (): never => {
  opened++;
  throw new Error("asked for storage");
};

it.each([
  [
    "installOwnerWorker",
    (scope: OwnerWorkerScope): void => {
      installOwnerWorker(scope, open, {}, { locks });
    },
  ],
  [
    "serveOwnerWorker",
    (scope: OwnerWorkerScope): void => {
      const factory = { openFence: open, open, closeFence: open } as OwnerEngineFactory<unknown>;
      serveOwnerWorker(scope as Parameters<typeof serveOwnerWorker>[0], factory, locks);
    },
  ],
] as const)("%s refuses a start without a database, and says so", async (_name, install) => {
  opened = 0;
  let listener: ((event: { data: unknown }) => void) | null = null;
  const scope: OwnerWorkerScope = {
    onmessage: null,
    postMessage: (data) => {
      queueMicrotask(() => listener?.({ data }));
    },
  };
  install(scope);
  const start = workerOwner(
    () =>
      ({
        set onmessage(value: typeof listener) {
          listener = value;
        },
        onerror: null,
        postMessage(data: unknown, transfer: Transferable[] = []) {
          const copy: unknown = structuredClone(data, { transfer });
          queueMicrotask(() => scope.onmessage?.({ data: copy }));
        },
        terminate: () => undefined,
      }) as unknown as Worker,
    { mobile: false },
  );
  const { port1, port2 } = new MessageChannel();
  const { ready } = start({
    database: "",
    build: "",
    settings: {},
    clientPort: port2,
    brokerPort: null,
  });
  const answer = await Promise.race([
    ready.then(
      () => "ready",
      (error: unknown) => (error as Error).name,
    ),
    sleep(2_000).then(() => "no answer"),
  ]);
  port1.close();
  expect(answer).toBe("InvalidStoreNameError");
  expect(opened).toBe(0);
});
