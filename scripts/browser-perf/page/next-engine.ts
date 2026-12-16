/**
 * The `minnow` engine as the 1.0 rebuild: the cutover's client entry (`owner/entries/client`)
 * electing and starting `next-worker.ts`, coordinated through `next-broker.ts` (SharedWorker)
 * so cross-tab and multi-connection point cells reach the single owner. Loads use native
 * columnar `db.insert(table, { columns })`.
 */
import {
  connectNativeWorkerClient,
  type MinnowDatabaseClient,
  type Param,
  type Result,
} from "../../../packages/core/src/next/owner/entries/client.ts";
import { deleteDatabase } from "../../../packages/core/src/next/owner/entries/storage/auto.ts";
import type { WebLockManager } from "../../../packages/core/src/next/owner/web-locks.ts";
import { NEXT_MEMORY_LIMIT_BYTES, type MinnowVariant } from "../catalogue.ts";
import type { OpenRequest } from "../protocol.ts";
import type { Engine } from "./app.ts";
import type { ResultView } from "./canonical.ts";

type NextStore = "opfs" | "indexeddb";

/** Variants share one browser profile locally: their stores must never meet (the backend choice
 * refuses an OPFS store that would hide an IndexedDB one, and 0.x data under the same name). */
const storeName = (variant: MinnowVariant, db: string): string => `${variant}-${db}`;

/** Deletes a store cleanly through the 1.0 deletion path with Web Lock coordination. */
async function deleteStore(store: NextStore, name: string): Promise<void> {
  const platform =
    store === "opfs"
      ? globalThis
      : { indexedDB: self.indexedDB, navigator: { locks: navigator.locks } };
  await deleteDatabase(name, platform);
}

/** Decode only when an untimed consumer asks for values; preserve exact decimal text. */
function nextResultView(result: Pick<Result, "columns" | "values" | "rowCount">): ResultView {
  const columns: Array<ReturnType<Result["values"]> | undefined> = [];
  return {
    get names() {
      return result.columns.map((column) => column.name);
    },
    rows: result.rowCount,
    columns: result.columns.length,
    sqlType: (c) => result.columns[c]?.sqlType,
    get: (row, column) => (columns[column] ??= result.values(column))[row],
  };
}

export async function openNext(
  variant: Exclude<MinnowVariant, "legacy">,
  request: OpenRequest,
  reportWorkerFault: (message: string) => void,
  watchWorker: (worker: Worker) => void,
): Promise<Engine> {
  const store: NextStore = variant === "next-idb" ? "indexeddb" : "opfs";
  const name = storeName(variant, request.db);
  if (request.fresh === true) await deleteStore(store, name);
  const connections = Math.max(1, request.connections ?? 1);
  const cap = request.minnowOptions?.executionMemoryBudgetBytes;
  if (cap === null) throw new Error("next/ has no unbounded memory setting");
  const memoryLimitBytes = cap ?? NEXT_MEMORY_LIMIT_BYTES;
  const durability = request.durability ?? "strict";
  const workers: Worker[] = [];
  const clients: MinnowDatabaseClient[] = [];
  const ownerErrors: string[] = [];
  const openBroker =
    typeof SharedWorker === "function"
      ? () => new SharedWorker("/next-broker.js", { type: "module" }).port
      : null;

  const closeAll = async (): Promise<void> => {
    const followers = clients.slice(1);
    const primaryClient = clients[0];
    await Promise.race([
      (async () => {
        if (followers.length > 0) {
          await Promise.all(followers.map((c) => c.close().catch(() => undefined)));
        }
        if (primaryClient !== undefined) {
          await primaryClient.close().catch(() => undefined);
        }
      })(),
      new Promise((resolve) => setTimeout(resolve, 20_000)),
    ]);
    for (const worker of workers) worker.terminate();
  };

  try {
    for (let index = 0; index < connections; index++) {
      const client: MinnowDatabaseClient = connectNativeWorkerClient({
        database: name,
        locks: navigator.locks as unknown as WebLockManager,
        openBroker,
        context: () => ({
          kind: "page",
          visible: true,
          platform: { mobile: false },
          superseded: false,
        }),
        platform: { mobile: false },
        createOwnerWorker: () => {
          const worker = new Worker(`/next-worker.js?store=${store}`, { type: "module" });
          watchWorker(worker);
          workers.push(worker);
          return worker;
        },
        settings: { memoryLimitBytes, durability },
        onOwnerError: (event) => {
          const message = `${event.kind} ${event.context}: ${event.error.name}: ${event.error.message}`;
          reportWorkerFault(message);
          ownerErrors.push(message.slice(0, 500));
          console.log(`minnow-worker-error ${message.slice(0, 300)}`);
        },
      });
      clients.push(client);
      await client.ready();
    }
  } catch (error) {
    await closeAll();
    throw error;
  }

  const primary = clients[0];
  if (primary === undefined) throw new Error("no 1.0 Minnow connection opened");
  const pick = (connection = 0): MinnowDatabaseClient =>
    clients[connection % clients.length] ?? primary;

  return {
    kind: "minnow",
    connections,
    config: {
      variant,
      store,
      database: name,
      durability,
      connections,
      memoryLimitBytes,
      memoryLimitProvisional: cap === undefined,
      ownerErrors,
    },
    async exec(sql) {
      await primary.execute(sql);
    },
    async query(sql) {
      return nextResultView(await primary.query(sql));
    },
    async *exportViews(sql) {
      for await (const frame of primary.cursor(sql)) yield nextResultView(frame);
    },
    async write(sql, params, connection) {
      await pick(connection).execute(sql, params);
    },
    async read(sql, params, connection) {
      return (await pick(connection).query(sql, params)).rowCount;
    },
    async insertColumns(table, columns) {
      await primary.insert(table, {
        columns: columns as Record<string, readonly Param[]>,
      });
    },
    async createTable(tableName, columns, primaryKey) {
      const list = columns.map(
        (c) => `${c.name} ${c.sql}${c.name === primaryKey ? " PRIMARY KEY" : ""}`,
      );
      await primary.execute(`CREATE TABLE ${tableName} (${list.join(", ")})`);
    },
    async storageStats() {
      return primary.storageStats();
    },
    async close() {
      await closeAll();
    },
    kill() {
      for (const worker of workers) worker.terminate();
      for (const client of clients) void client.close().catch(() => undefined);
    },
  };
}
