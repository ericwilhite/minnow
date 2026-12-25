/**
 * The in-process owner harness shared by the owner suites: the composed engine over the stand-ins
 * (owner-standins.ts), the protocol server, protocol clients over MessageChannels, and
 * hand-driven raw connections.
 */
import { afterEach } from "vitest";
import type { ChunkReads } from "../exec/scan.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import type { StatementPlanner } from "../owner/planner.js";
import {
  PROTOCOL_VERSION,
  type OwnerMessage,
  type PreparedStatementKind,
  type WireValue,
} from "../owner/protocol.js";
import { OwnerServer, type ServerPort } from "../owner/server.js";
import { createLowerer } from "../lower/create.js";
import { StandinExecutor, StandinWritePath, withTestStatements } from "./owner-standins.js";

export const cleanups: Array<() => void> = [];
afterEach(() => {
  for (const cleanup of cleanups.splice(0)) cleanup();
});

export interface HarnessOptions {
  readonly planner?: StatementPlanner;
  readonly planCacheSize?: number;
  readonly planCacheBytes?: number;
  readonly durability?: "strict" | "relaxed";
  readonly autoFlush?: boolean;
  readonly idleMs?: number;
  readonly abandonedStreamMs?: number;
  readonly liveness?: Map<string, AbortController>;
  /** Results of more rows stream asynchronously in frames of this many rows (window tests). */
  readonly rowsPerFrame?: number;
  /** The owner's `alive` interval (protocol.ts `ALIVE_INTERVAL_MS` when absent). */
  readonly aliveIntervalMs?: number;
  /** The owner's protocol range and capabilities (server.ts defaults when absent). */
  readonly protocol?: number;
  readonly minProtocol?: number;
  readonly capabilities?: readonly string[];
  /** The owner's device clock (`Date.now` when absent). */
  readonly now?: () => number;
}

export function harness(options: HarnessOptions = {}) {
  const writePath = new StandinWritePath({
    durability: options.durability ?? "strict",
    autoFlush: options.autoFlush ?? true,
  });
  const executor = new StandinExecutor(
    options.rowsPerFrame === undefined ? {} : { rowsPerFrame: options.rowsPerFrame },
  );
  // Lowering itself (B6, on main), plus the tests' analytic-load statement.
  const planner = options.planner ?? withTestStatements(createLowerer());
  const governor = new Governor(64 * 1024 * 1024);
  const engine = composeEngine({
    planner,
    executor,
    writePath,
    governor,
    spill: new MemorySpillService(),
    reads: {} as ChunkReads,
    ...(options.planCacheSize === undefined ? {} : { planCacheSize: options.planCacheSize }),
    ...(options.planCacheBytes === undefined ? {} : { planCacheBytes: options.planCacheBytes }),
    ...(options.idleMs === undefined ? {} : { transactionIdleTimeoutMs: options.idleMs }),
  });
  const liveness = options.liveness;
  const server = new OwnerServer(engine, {
    ownerId: "owner-1",
    epoch: 1,
    build: "test",
    ...(options.protocol === undefined ? {} : { protocol: options.protocol }),
    ...(options.minProtocol === undefined ? {} : { minProtocol: options.minProtocol }),
    ...(options.capabilities === undefined ? {} : { capabilities: options.capabilities }),
    ...(options.now === undefined ? {} : { now: options.now }),
    ...(options.aliveIntervalMs === undefined ? {} : { aliveIntervalMs: options.aliveIntervalMs }),
    ...(options.idleMs === undefined ? {} : { transactionIdleTimeoutMs: options.idleMs }),
    ...(options.abandonedStreamMs === undefined
      ? {}
      : { abandonedStreamMs: options.abandonedStreamMs }),
    ...(liveness === undefined
      ? {}
      : {
          watchLiveness: (lock: string) => {
            const controller = new AbortController();
            liveness.set(lock, controller);
            return { gone: controller.signal, stop: () => liveness.delete(lock) };
          },
        }),
  });
  const connect = async (client = new ProtocolClient()): Promise<ProtocolClient> => {
    const { port1, port2 } = new MessageChannel();
    server.accept(port1);
    cleanups.push(() => {
      port1.close();
      port2.close();
    });
    await client.connect(port2);
    cleanups.push(() => {
      client.close();
    });
    return client;
  };
  const reconnect = async (client: ProtocolClient): Promise<void> => {
    const { port1, port2 } = new MessageChannel();
    server.accept(port1);
    cleanups.push(() => {
      port1.close();
      port2.close();
    });
    await client.reconnect(port2);
  };
  return { writePath, executor, planner, governor, engine, server, connect, reconnect };
}

/** A hand-driven connection: messages delivered synchronously, replies recorded in order. */
export function raw(server: OwnerServer, clientId = "0".repeat(31) + "1", generation = 1) {
  const replies: OwnerMessage[] = [];
  const waiters: Array<() => void> = [];
  const port: ServerPort & { posted: number } = {
    posted: 0,
    onmessage: null,
    postMessage(message: unknown) {
      this.posted++;
      replies.push(message as OwnerMessage);
      for (const wake of waiters.splice(0)) wake();
    },
  };
  server.accept(port);
  const deliver = (message: unknown) => {
    port.onmessage?.({ data: structuredClone(message) } as MessageEvent);
  };
  deliver({
    t: "hello",
    databaseId: null,
    protocol: PROTOCOL_VERSION,
    build: "test",
    clientId,
    livenessLock: `client:${clientId}`,
    previousOwnerId: null,
    generation,
  });
  let resolvedThrough = 0;
  const statement = (
    seq: number,
    text: string,
    params: WireValue[] = [],
    extra: Record<string, unknown> = {},
  ) => ({
    t: "statement",
    seq,
    sentAtMs: Date.now(),
    resolvedThrough,
    live: false,
    resendable: true,
    retry: false,
    generation,
    session: 0,
    text,
    prepared: null,
    knownColumnsVersion: -1,
    params,
    result: { windowBytes: 1 << 20, frameRows: null, wantRows: true },
    ...extra,
  });
  const reply = async (seq: number): Promise<OwnerMessage> => {
    for (;;) {
      const found = replies.find(
        (message) =>
          "seq" in message &&
          message.seq === seq &&
          (message.t === "done" ||
            message.t === "error" ||
            message.t === "prepared" ||
            message.t === "value"),
      );
      if (found !== undefined) return found;
      await new Promise<void>((resolve) => waiters.push(resolve));
    }
  };
  return {
    port,
    replies,
    deliver,
    statement,
    reply,
    acknowledge(through: number) {
      resolvedThrough = through;
    },
  };
}

export const flushTasks = () => new Promise<void>((resolve) => setTimeout(resolve, 0));
export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/**
 * Flushes the write path until `promise` settles: a request that reaches the write path after one
 * flush (a loaded machine) still gets its commit durable, without depending on timing.
 */
export async function flushUntil<T>(writePath: StandinWritePath, promise: Promise<T>): Promise<T> {
  const state = { settled: false };
  const watched = promise.finally(() => {
    state.settled = true;
  });
  watched.catch(() => undefined);
  for (let round = 0; round < 5_000 && !state.settled; round++) {
    await writePath.flush();
    await new Promise<void>((resolve) => setTimeout(resolve, 1));
  }
  return watched;
}

export async function seed(client: ProtocolClient, rows = 3): Promise<void> {
  await client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, name TEXT)");
  for (let id = 1; id <= rows; id++)
    await client.query("INSERT INTO t VALUES ($1, $2, $3)", [id, 0, `row ${String(id)}`]);
}

/** A fake owner port: welcomes every hello, records what the client sends, replies on demand. */
export function fakeOwner() {
  const sent: Array<Record<string, unknown>> = [];
  const port = {
    onmessage: null as ((event: { data: unknown }) => void) | null,
    close: () => undefined,
    postMessage(message: Record<string, unknown>) {
      sent.push(message);
      if (message.t === "hello")
        queueMicrotask(() =>
          port.onmessage?.({
            data: { t: "welcome", databaseId: 1n, ownerId: "o", protocol: PROTOCOL_VERSION },
          }),
        );
    },
  };
  const reply = (data: unknown) => {
    port.onmessage?.({ data });
  };
  const lastSeq = () => sent.at(-1)?.seq as number;
  const done = (seq: number, command: string, transaction: string) => {
    reply({
      t: "done",
      seq,
      columns: [],
      frames: [],
      summary: {
        command,
        rowCount: null,
        counts: null,
        lsn: null,
        replayed: false,
        closedEarly: false,
        transaction,
        catalogVersion: 1,
      },
    });
  };
  const doneFrames = (seq: number, frames: unknown[]) => {
    reply({
      t: "done",
      seq,
      columns: [],
      frames,
      summary: {
        command: "SELECT",
        rowCount: 1,
        counts: null,
        lsn: null,
        replayed: false,
        closedEarly: false,
        transaction: "idle",
        catalogVersion: 1,
      },
    });
  };
  const prepared = (seq: number, id: number, statementKind: PreparedStatementKind) => {
    reply({
      t: "prepared",
      seq,
      id,
      columns: [],
      parameters: [],
      catalogVersion: 1,
      controlsTransaction: statementKind !== "other",
      statementKind,
      readOnly: false,
    });
  };
  return {
    port: port as unknown as MessagePort,
    sent,
    reply,
    lastSeq,
    done,
    doneFrames,
    prepared,
  };
}
