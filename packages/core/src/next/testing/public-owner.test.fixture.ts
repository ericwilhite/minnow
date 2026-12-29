/** Real native write path and executor behind the owner protocol; no stand-in engine. */
import { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { directChunkReads } from "../exec/scan.js";
import { StorageCore } from "./storage-core.js";

export async function publicOwner(
  options: {
    planCacheBytes?: number;
    capBytes?: number;
    transactionIdleTimeoutMs?: number;
    abandonedStreamMs?: number;
    /** The write path's memtable rows and tuning (write/test-support.ts `Harness`). */
    memtableRows?: number;
    tuning?: ConstructorParameters<typeof StorageCore>[1];
    keyForwarding?: StorageCore["harness"]["keyForwarding"];
    /** A closed core to open again (its store survives a close): the owner after a restart. */
    core?: StorageCore;
  } = {},
) {
  const core = options.core ?? new StorageCore(options.memtableRows, options.tuning);
  if (options.capBytes !== undefined)
    Object.defineProperty(core.harness, "governor", { value: new Governor(options.capBytes) });
  if (options.keyForwarding !== undefined) core.harness.keyForwarding = options.keyForwarding;
  await core.open();
  const engine = composeEngine({
    planner: core.lowerer,
    ...(options.planCacheBytes === undefined ? {} : { planCacheBytes: options.planCacheBytes }),
    writePath: core.harness.path,
    governor: core.harness.governor,
    spill: core.spill,
    reads: directChunkReads,
    ...(core.harness.keyForwarding === null ? {} : { now: core.harness.keyForwarding.now }),
  });
  const server = new OwnerServer(engine, {
    ownerId: "public-owner",
    epoch: 1,
    build: "test",
    ...(options.transactionIdleTimeoutMs === undefined
      ? {}
      : { transactionIdleTimeoutMs: options.transactionIdleTimeoutMs }),
    ...(options.abandonedStreamMs === undefined
      ? {}
      : { abandonedStreamMs: options.abandonedStreamMs }),
  });
  const channel = new MessageChannel();
  const client = new ProtocolClient();
  server.accept(channel.port2);
  let closing: Promise<void> | undefined;
  const close = () =>
    (closing ??= (async () => {
      const drain = server.quiesce("closing");
      try {
        await drain.drained;
        client.close();
        await engine.close();
      } finally {
        await core.close();
        drain.finish();
        channel.port1.close();
        channel.port2.close();
      }
    })());
  try {
    await client.connect(channel.port1);
  } catch (error) {
    await close();
    throw error;
  }
  return { core, engine, server, client, channel, close };
}
