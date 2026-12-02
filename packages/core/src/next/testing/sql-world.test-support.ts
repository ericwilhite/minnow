/**
 * A real owner over the memory store at a small cap, with protocol clients: the SQL sessions of
 * the R* tests (`rstar-sessions-generated`, `drop-under-pressure`).
 */
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";

export const MiB = 1 << 20;

export interface SqlWorld {
  readonly h: Harness;
  readonly governor: Governor;
  readonly clients: readonly ProtocolClient[];
  close(): Promise<void>;
}

/**
 * `tuning`: the write path's test tuning (`Harness`), e.g. a flush held before its publish;
 * `memtableRows`: rows per memtable (default the engine's), so a few rows freeze one and flush.
 */
export async function sqlWorld(
  capMiB: number,
  clientCount = 3,
  tuning: ConstructorParameters<typeof Harness>[4] = {},
  memtableRows?: number,
): Promise<SqlWorld> {
  Governor.stallAfterMs = 5_000;
  const h = new Harness("strict", "memory", memtableRows, undefined, tuning);
  const governor = new Governor(capMiB * MiB);
  Object.defineProperty(h, "governor", { value: governor });
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "rstar", epoch: 1, build: "test" });
  const clients: ProtocolClient[] = [];
  const ports: MessagePort[] = [];
  for (let k = 0; k < clientCount; k++) {
    const { port1, port2 } = new MessageChannel();
    ports.push(port1, port2);
    server.accept(port1);
    const client = new ProtocolClient();
    await client.connect(port2);
    clients.push(client);
  }
  const close = async () => {
    for (const client of clients) client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    for (const port of ports) port.close();
    await engine.close();
    await h.close();
    Governor.stallAfterMs = null;
  };
  return { h, governor, clients, close };
}

/** Until `predicate` holds of the governor's queues (true), or `answer` settles or 5 s pass. */
export async function queuedWhile(
  governor: Governor,
  predicate: (queues: Governor["queueLengths"]) => boolean,
  answer: Promise<unknown>,
  ms = 5_000,
): Promise<boolean> {
  const deadline = Date.now() + ms;
  for (;;) {
    if (predicate(governor.queueLengths)) return true;
    const early = await Promise.race([
      answer.then(() => "settled"),
      new Promise<null>((resolve) => setTimeout(() => resolve(null), 2)),
    ]);
    if (early !== null || Date.now() > deadline) return false;
  }
}
