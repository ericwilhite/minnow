/**
 * Several tabs opening one database at the same moment (a restored browser session). One hosts it;
 * the others must hear about that owner from the broker and connect, not wait for it to go away.
 * The hosting tab may start before its broker has loaded, and the broker may never load.
 */
import { expect, it } from "vitest";
import { Broker } from "../owner/broker.js";
import { connectNativeWorkerClient } from "../owner/client-worker-connect.js";
import { installNativeOwnerWorker, type NativeWorkerScope } from "../owner/native-worker.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { FakeLockRegistry } from "./fake-locks.js";

it.each([
  { tabs: 2, deadPorts: 0 },
  { tabs: 3, deadPorts: 0 },
  // The first tab's broker script fails to load: its owner cannot register, and must make way.
  { tabs: 2, deadPorts: 1 },
])(
  "connects $tabs tabs that open together ($deadPorts dead broker ports)",
  async ({ tabs, deadPorts }) => {
    const registry = new FakeLockRegistry();
    const backend = new MemoryBackend();
    const broker = new Broker(registry.context());
    const ports: MessagePort[] = [];
    const clients = Array.from({ length: tabs }, () => {
      const locks = registry.context();
      return connectNativeWorkerClient({
        database: "together",
        locks,
        context: () => ({
          kind: "page",
          visible: true,
          platform: { mobile: false },
          superseded: false,
        }),
        platform: { mobile: false },
        lifecycleTarget: null,
        openBroker: () => {
          const { port1, port2 } = new MessageChannel();
          ports.push(port1, port2);
          if (ports.length > 2 * deadPorts) broker.accept(port1);
          return port2;
        },
        createOwnerWorker: () => {
          const worker = {
            onmessage: null as ((event: MessageEvent) => void) | null,
            onerror: null,
            postMessage: (data: unknown, transfer: Transferable[] = []) => {
              const copied: unknown = structuredClone(data, { transfer });
              queueMicrotask(() => scope.onmessage?.({ data: copied }));
            },
            terminate: () => undefined,
          };
          const scope: NativeWorkerScope = {
            onmessage: null,
            postMessage: (data) => {
              queueMicrotask(() => worker.onmessage?.({ data } as MessageEvent));
            },
          };
          installNativeOwnerWorker(scope, () => backend, {}, { locks, registrationBoundMs: 300 });
          return worker as unknown as Worker;
        },
      });
    });
    try {
      const answers = await Promise.race([
        Promise.all(clients.map(async (tab) => (await tab.query("SELECT 1 AS a")).rows())),
        new Promise<string>((resolve) => setTimeout(resolve, 5_000, "a tab got no answer in 5 s")),
      ]);
      expect(answers).toEqual(clients.map(() => [{ a: 1 }]));
    } finally {
      await Promise.allSettled(clients.map((tab) => tab.close()));
      for (const port of ports) port.close();
    }
  },
  20_000,
);
