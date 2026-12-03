/**
 * The `minnow` engine as the 1.0 rebuild: the cutover's client entry (`owner/entries/client`)
 * electing and starting `next-worker.ts` in this page, with real Web Locks and no broker. The
 * same SQL as every other engine; loads are parameterized multi-row INSERTs (`insertColumns`).
 */
import {
  connectNativeWorkerClient,
  type MinnowDatabaseClient,
  type Param,
  type Result,
} from "../../../packages/core/src/next/owner/entries/client.ts";
import type { WebLockManager } from "../../../packages/core/src/next/owner/web-locks.ts";
import {
  INDEXEDDB_PREFIX,
  OPFS_NAMESPACE,
} from "../../../packages/core/src/next/storage/select.ts";
import { encodeStoreName } from "../../../packages/core/src/next/store-name.ts";
import { NEXT_MEMORY_LIMIT_BYTES, type MinnowVariant } from "../catalogue.ts";
import type { OpenRequest } from "../protocol.ts";
import type { Engine } from "./app.ts";
import type { ResultView, ValueKind } from "./canonical.ts";
import { consumeWideExport } from "./wide-check.ts";

type NextStore = "opfs" | "indexeddb";

/** Parameters per load statement: next/ takes at most 4,096 parameters and 16,384 tokens. */
const INSERT_PARAMETERS = 4_000;

/** Variants share one browser profile locally: their stores must never meet (the backend choice
 * refuses an OPFS store that would hide an IndexedDB one, and 0.x data under the same name). */
const storeName = (variant: MinnowVariant, db: string): string => `${variant}-${db}`;

/** Deletes a store while nothing has it open, so a load starts empty. */
async function deleteStore(store: NextStore, name: string): Promise<void> {
  if (store === "indexeddb") {
    await new Promise<void>((resolve, reject) => {
      const request = indexedDB.deleteDatabase(`${INDEXEDDB_PREFIX}${name}`);
      request.onsuccess = () => resolve();
      request.onerror = () => reject(request.error ?? new Error("deleteDatabase failed"));
      request.onblocked = () => reject(new Error(`IndexedDB ${name} is still open`));
    });
    return;
  }
  const root = await navigator.storage.getDirectory();
  const namespace = await root.getDirectoryHandle(OPFS_NAMESPACE, { create: true });
  await namespace
    .removeEntry(encodeStoreName(name), { recursive: true })
    .catch((error: unknown) => {
      if (!(error instanceof DOMException && error.name === "NotFoundError")) throw error;
    });
}

const resultKind: Partial<Record<Result["columns"][number]["type"]["kind"], ValueKind>> = {
  int32: "integer",
  int64: "integer",
  float32: "float",
  float64: "float",
  decimal: "decimal",
  bool: "boolean",
  date: "date",
  text: "text",
};

/** Decode only when an untimed consumer asks for values; preserve exact decimal text. */
export function nextResultView(
  result: Pick<Result, "columns" | "values" | "rowCount">,
): ResultView {
  const columns: Array<ReturnType<Result["values"]> | undefined> = [];
  return {
    get names() {
      return result.columns.map((column) => column.name);
    },
    rows: result.rowCount,
    columns: result.columns.length,
    kind: (c) => {
      const type = result.columns[c]?.type;
      if (type?.kind === "timestamp") return type.zoned ? "timestamptz" : "timestamp";
      return type === undefined ? undefined : resultKind[type.kind];
    },
    get: (row, column) => (columns[column] ??= result.values(column))[row],
  };
}

export async function openNext(
  variant: Exclude<MinnowVariant, "legacy">,
  request: OpenRequest,
): Promise<Engine> {
  const store: NextStore = variant === "next-idb" ? "indexeddb" : "opfs";
  const name = storeName(variant, request.db);
  if (request.fresh === true) await deleteStore(store, name);
  const cap = request.minnowOptions?.executionMemoryBudgetBytes;
  if (cap === null) throw new Error("next/ has no unbounded memory setting");
  const memoryLimitBytes = cap ?? NEXT_MEMORY_LIMIT_BYTES;
  const durability = request.durability ?? "strict";
  const connections = Math.max(1, request.connections ?? 1);
  const workers: Worker[] = [];
  const ownerErrors: string[] = [];
  const connect = () =>
    connectNativeWorkerClient({
      database: name,
      locks: navigator.locks as unknown as WebLockManager,
      // Web Locks elect the owner, but only the broker can give a follower its port.
      openBroker:
        connections > 1 || request.sharedOwner === true
          ? () =>
              new SharedWorker("/next-broker.js", { type: "module", name: "minnow-next-broker" })
                .port
          : null,
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      platform: { mobile: false },
      createOwnerWorker: () => {
        const worker = new Worker(`/next-worker.js?store=${store}`, { type: "module" });
        workers.push(worker);
        return worker;
      },
      settings: { memoryLimitBytes, durability },
      onOwnerError: (event) => {
        const message = `${event.kind} ${event.context}: ${event.error.name}: ${event.error.message}`;
        ownerErrors.push(message.slice(0, 500));
        console.log(`minnow-worker-error ${message.slice(0, 300)}`);
      },
    });
  const db = connect();
  const clients: MinnowDatabaseClient[] = [db];
  const kill = () => {
    for (const worker of workers) worker.terminate();
  };
  const close = async () => {
    // Close followers before the owner, so they do not try to elect a successor on teardown.
    await Promise.race([
      Promise.allSettled(clients.slice(1).map((client) => client.close())).then(() =>
        db.close().catch(() => undefined),
      ),
      new Promise((resolve) => setTimeout(resolve, 20_000)),
    ]);
    kill();
  };
  try {
    await db.ready();
    // Let the first connection elect the owner, then attach independent follower clients.
    for (let i = 1; i < connections; i++) {
      const client = connect();
      clients.push(client);
      await client.ready();
    }
  } catch (error) {
    await close();
    throw error;
  }
  const pick = (connection = 0) => clients[connection % clients.length] ?? db;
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
      await db.execute(sql);
    },
    async query(sql) {
      return nextResultView(await db.query(sql));
    },
    exportAll(sql, wide) {
      const batches = async function* () {
        for await (const frame of db.cursor(sql)) yield nextResultView(frame);
      };
      return consumeWideExport(batches(), wide);
    },
    async write(sql, params, connection) {
      await pick(connection).execute(sql, params);
    },
    async read(sql, params, connection) {
      return (await pick(connection).query(sql, params)).rowCount;
    },
    async insertColumns(table, columns) {
      // The client's batch `insert` is not wired in the native owner yet ("IR request 3"), so a
      // load is what an application can do today: parameterized multi-row INSERTs, one
      // transaction per batch. Every statement of a batch but the last has the same text.
      const names = Object.keys(columns);
      const count = columns[names[0] ?? ""]?.length ?? 0;
      const perStatement = Math.max(1, Math.floor(INSERT_PARAMETERS / names.length));
      const text = (rows: number): string => {
        const tuples: string[] = [];
        for (let r = 0; r < rows; r++)
          tuples.push(
            `(${names.map((_, c) => `$${String(r * names.length + c + 1)}`).join(", ")})`,
          );
        return `INSERT INTO ${table} (${names.join(", ")}) VALUES ${tuples.join(", ")}`;
      };
      await db.transaction(async (tx) => {
        for (let start = 0; start < count; start += perStatement) {
          const rows = Math.min(perStatement, count - start);
          const params: Param[] = [];
          for (let r = start; r < start + rows; r++)
            for (const name of names) params.push((columns[name]?.[r] ?? null) as Param);
          await tx.execute(text(rows), params);
        }
      });
    },
    async createTable(name, columns, primaryKey) {
      const list = columns.map(
        (c) => `${c.name} ${c.sql}${c.name === primaryKey ? " PRIMARY KEY" : ""}`,
      );
      await db.execute(`CREATE TABLE ${name} (${list.join(", ")})`);
    },
    close,
    kill,
  };
}
