/**
 * Several tabs opening one database at the same moment (a restored browser session). One hosts it;
 * the others must hear about that owner from the broker and connect, not wait for it to go away.
 * The hosting tab may start before its broker has loaded, and the broker may never load.
 */
import { expect, it } from "vitest";
import { Broker } from "../owner/broker.js";
import { connectWorkerClient } from "../owner/client-worker-connect.js";
import { installOwnerWorker, type OwnerWorkerScope } from "../owner/native-worker.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { FakeLockRegistry } from "./fake-locks.js";

it.each([
  { tabs: 2, deadPort: "none" as const },
  { tabs: 3, deadPort: "none" as const },
  // The page's first broker port is dead: the owner keeps serving its open transaction without
  // restarting, and another tab connects over BroadcastChannel.
  { tabs: 2, deadPort: "page" as const },
  // The page's broker port is live, but the owner's attached broker port (2nd open) is dead:
  // after `registrationBoundMs`, the owner detaches the dead port without stepping down so other
  // tabs fall back to BroadcastChannel and the owner's open transaction commits with 1 worker.
  { tabs: 2, deadPort: "owner" as const },
])(
  "connects $tabs tabs that open together (deadPort: $deadPort)",
  async ({ tabs, deadPort }) => {
    const registry = new FakeLockRegistry();
    const backend = new MemoryBackend();
    const broker = new Broker(registry.context());
    const ports: MessagePort[] = [];
    let opens = 0;
    let workerStarts = 0;
    const clients = Array.from({ length: tabs }, (_, tabIndex) => {
      const locks = registry.context();
      let tabOpens = 0;
      return connectWorkerClient({
        database: `together-${deadPort}-${String(tabs)}`,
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
          opens++;
          tabOpens++;
          const { port1, port2 } = new MessageChannel();
          ports.push(port1, port2);
          const drop =
            (deadPort === "page" && opens === 1) ||
            (deadPort === "owner" && tabIndex === 0 && tabOpens === 2);
          if (!drop) broker.accept(port1);
          return port2;
        },
        createOwnerWorker: () => {
          workerStarts++;
          const worker = {
            onmessage: null as ((event: MessageEvent) => void) | null,
            onerror: null,
            postMessage: (data: unknown, transfer: Transferable[] = []) => {
              const copied: unknown = structuredClone(data, { transfer });
              queueMicrotask(() => scope.onmessage?.({ data: copied }));
            },
            terminate: () => undefined,
          };
          const scope: OwnerWorkerScope = {
            onmessage: null,
            postMessage: (data) => {
              queueMicrotask(() => worker.onmessage?.({ data } as MessageEvent));
            },
          };
          installOwnerWorker(scope, () => backend, {}, { locks, registrationBoundMs: 300 });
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
      // Keep an open transaction past registrationBoundMs (300 ms) to verify a dead broker port
      // does not kill a healthy owner or trigger a second worker start.
      const hostClient = clients[0];
      expect(hostClient).toBeDefined();
      if (hostClient === undefined) throw new Error("missing host client");
      await hostClient.transaction(async (tx) => {
        await tx.execute("CREATE TABLE IF NOT EXISTS keep_open (id INT PRIMARY KEY)");
        await new Promise((resolve) => setTimeout(resolve, 450));
        await tx.execute("INSERT INTO keep_open VALUES (1) ON CONFLICT DO NOTHING");
      });
      expect(workerStarts).toBe(1);
    } finally {
      await Promise.allSettled(clients.map((tab) => tab.close()));
      for (const port of ports) port.close();
    }
  },
  20_000,
);
