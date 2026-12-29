/**
 * Shared 1.0 test drivers over MemoryBackend, fake-indexeddb, and MemoryOpfs.
 *
 * Used by the interaction-plan simulator tests (`interaction-simulator*.test.ts`), the CLI
 * interaction simulator (`scripts/simulate-interactions.mts`), and the cross-store differential
 * harness (`differential-harness.test.ts`, `differential-sources.ts`, `scripts/differential-corpus.mts`).
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import type { Param } from "../next/owner/api.js";
import { ProtocolClient } from "../next/owner/client.js";
import { MinnowDatabase } from "../next/owner/database.js";
import { MinnowDatabaseClient } from "../next/owner/database-client.js";
import { createLocalChannel, type LocalPort } from "../next/owner/local-channel.js";
import { openOwner, type Owner } from "../next/owner/native-boot.js";
import type { StorageBackend, StoreSession } from "../next/storage/contract.js";
import { openIndexedDb } from "../next/storage/idb-like.js";
import { createIndexedDbBackend } from "../next/storage/indexeddb.js";
import { MemoryBackend } from "../next/storage/memory-store.js";
import { createOpfsBackend } from "../next/storage/opfs.js";
import { SimLocks } from "../next/storage/sim-disk.js";
import type {
  EngineFactory,
  EngineResult,
  SchemaDefinitionInput,
  StoreKind,
} from "./differential-harness.js";
import type {
  FaultPointName,
  SimulatedConnection,
  SimulatedFaults,
  SimulationDriver,
} from "./interaction-simulator.js";
import { MemoryOpfs } from "./opfs-shim.js";
import { positionalToNumbered } from "./oracle.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

type InjectedFaultPoint = Exclude<FaultPointName, "crash">;

/**
 * fake-indexeddb keeps every transaction of a database and looks through all of them for each new
 * one: a long plan spends most of its time there. Drops those that finished, which it skips.
 */
function forgetFinishedTransactions(factory: IDBFactory, name: string): void {
  const { transactions } = (factory as unknown as FakeDatabases)._databases.get(name) ?? {};
  if (transactions === undefined) throw new TypeError("fake-indexeddb keeps its state elsewhere");
  const push = Array.prototype.push.bind(transactions);
  transactions.push = (...added) => {
    if (transactions.length >= 64)
      push(...transactions.splice(0).filter(({ _state }) => _state !== "finished"));
    return push(...added);
  };
}
interface FakeDatabases {
  readonly _databases: ReadonlyMap<
    string,
    { readonly transactions: Array<{ readonly _state: string }> }
  >;
}

/** Creates an isolated 1.0 storage backend for Node tests (memory, fake-indexeddb, or MemoryOpfs). */
export async function createNextBackend(kind: StoreKind): Promise<StorageBackend> {
  const name = `test-${crypto.randomUUID()}`;
  const locks = new SimLocks();
  if (kind === "memory") return new MemoryBackend({ name });
  if (kind === "indexeddb") {
    const factory = new IDBFactory();
    return createIndexedDbBackend({
      name,
      database: async () => {
        const database = await openIndexedDb(factory, name);
        forgetFinishedTransactions(factory, name);
        return database;
      },
      locks,
    });
  }
  const shim = new MemoryOpfs();
  const directory = await shim.root.getDirectoryHandle(name, { create: true });
  return createOpfsBackend({ name, directory, locks });
}

/** How long a crash step waits for its write's log flush (ms). */
const CRASH_FLUSH_WAIT_MS = 1_000;

function wrapFaultyBackend(inner: StorageBackend): {
  backend: StorageBackend;
  faults: SimulatedFaults;
  lastError(): Error | undefined;
  noteOwnerStopped(): void;
  /** Resolves when a log flush starts, before it reaches the store. */
  nextFlush(): Promise<void>;
} {
  let armed: { point: InjectedFaultPoint; remaining: number } | null = null;
  let didFire = false;
  let ownerStopped = false;
  let fired: () => void = () => undefined;
  let whenFired = new Promise<void>(() => undefined);
  const flushWaiters: Array<() => void> = [];
  let lastInjected: Error | undefined;
  const trigger = (point: InjectedFaultPoint): void => {
    if (armed?.point !== point) return;
    armed.remaining -= 1;
    if (armed.remaining === 0) {
      const firedPoint = armed.point;
      armed = null;
      didFire = true;
      fired();
      lastInjected = new Error(`injected ${firedPoint} #1`);
      throw lastInjected;
    }
  };
  const wrapSession = (session: StoreSession): StoreSession =>
    new Proxy(session, {
      get(target, prop, receiver) {
        if (prop === "appendLog") {
          return async (bytes: Uint8Array) => {
            trigger("beforeBlockWrite");
            const offset = await target.appendLog(bytes);
            trigger("afterBlockWrite");
            return offset;
          };
        }
        if (prop === "writeData") {
          return async (
            offset: number,
            bytes: Uint8Array,
            options?: Parameters<StoreSession["writeData"]>[2],
          ) => {
            trigger("beforeBlockWrite");
            await target.writeData(offset, bytes, options);
            trigger("afterBlockWrite");
          };
        }
        if (prop === "flushLog") {
          return async () => {
            for (const flushing of flushWaiters.splice(0)) flushing();
            trigger("beforeTransactionCommit");
            await target.flushLog();
            trigger("afterTransactionCommit");
          };
        }
        if (prop === "publish") {
          return async (root: Uint8Array) => {
            trigger("beforeTransactionCommit");
            await target.publish(root);
            trigger("afterTransactionCommit");
          };
        }
        const value: unknown = Reflect.get(target, prop, receiver);
        return typeof value === "function"
          ? (value as (...args: unknown[]) => unknown).bind(target)
          : value;
      },
    });
  const backend: StorageBackend = {
    fence: inner.fence,
    acquire: (options) => inner.acquire(options),
    open: async (lease) => wrapSession(await inner.open(lease)),
    scratch: (lease) => inner.scratch(lease),
  };
  const faults: SimulatedFaults = {
    arm(point, occurrence) {
      armed = { point, remaining: occurrence };
      didFire = false;
      ownerStopped = false;
      whenFired = new Promise<void>((resolve) => {
        fired = resolve;
      });
      lastInjected = undefined;
    },
    disarm() {
      armed = null;
    },
    fired() {
      return didFire;
    },
    whenFired() {
      return whenFired;
    },
    ownerStopped() {
      return ownerStopped;
    },
  };
  return {
    backend,
    faults,
    lastError: () => lastInjected,
    noteOwnerStopped: () => {
      ownerStopped = true;
    },
    nextFlush: () => new Promise((resolve) => flushWaiters.push(resolve)),
  };
}

interface ClientSlot {
  protocol: ProtocolClient;
  db: MinnowDatabaseClient;
  port1: LocalPort;
  port2: LocalPort;
}

export interface NextInteractionDriverOptions {
  readonly transactionIdleTimeoutMs?: number;
  readonly memoryLimitBytes?: number;
  readonly faults?: boolean;
  /**
   * Whether crash steps close the owner while the write is under way: in turn before it reads the
   * write, and while the write's log flush runs, so that it is stored and never answered. Default
   * false: crash steps are skipped.
   */
  readonly crashes?: boolean;
}

/**
 * Multi-connection 1.0 interaction-plan driver backed by a real `Owner` over `MemoryBackend`,
 * `IndexedDbBackend` (`fake-indexeddb`), or `OpfsBackend` (`MemoryOpfs`).
 *
 * `reopen()` closes the active owner and boots a fresh owner over the same durable backend so
 * every reopen and post-fault check proves real storage recovery.
 */
export async function createNextInteractionDriver(
  kind: StoreKind,
  options: NextInteractionDriverOptions = {},
): Promise<SimulationDriver & { close(): Promise<void> }> {
  const rawBackend = await createNextBackend(kind);
  const faulty = options.faults === false ? null : wrapFaultyBackend(rawBackend);
  const backend = faulty === null ? rawBackend : faulty.backend;
  const bootOptions = {
    backend,
    transactionIdleTimeoutMs: options.transactionIdleTimeoutMs ?? 2_000,
    ...(options.memoryLimitBytes === undefined
      ? {}
      : { memoryLimitBytes: options.memoryLimitBytes }),
  };

  let owner: Owner = await openOwner(bootOptions);
  const slots = new Set<ClientSlot>();
  const connectionMap = new Map<number, ClientSlot>();
  let crashes = 0;

  const attach = async (): Promise<ClientSlot> => {
    const channel = createLocalChannel();
    const protocol = new ProtocolClient();
    protocol.onStepDown = (reason) => {
      faulty?.noteOwnerStopped();
      protocol.giveUp(`The local native owner stopped (${reason})`, faulty?.lastError());
    };
    owner.accept(channel.port2);
    await protocol.connect(channel.port1);
    const db = new MinnowDatabaseClient(protocol, { ready: Promise.resolve() });
    const slot: ClientSlot = { protocol, db, port1: channel.port1, port2: channel.port2 };
    slots.add(slot);
    return slot;
  };

  const detach = async (slot: ClientSlot): Promise<void> => {
    slots.delete(slot);
    await slot.db.close().catch(() => undefined);
    slot.protocol.close();
    slot.port1.close();
    slot.port2.close();
  };

  const restartOwner = async (): Promise<void> => {
    faulty?.faults.disarm();
    const entries = [...connectionMap.entries()];
    await Promise.all(entries.map(([, slot]) => detach(slot)));
    await owner.close().catch(() => undefined);
    owner = await openOwner(bootOptions);
    for (const [id] of entries) {
      connectionMap.set(id, await attach());
    }
  };

  const currentDb = (id: number): MinnowDatabaseClient => {
    const slot = connectionMap.get(id);
    if (slot === undefined) throw new Error(`Connection ${String(id)} is closed`);
    return slot.db;
  };

  return {
    keyForwarding: false,
    dropColumnTakesOwnObjects: true,
    ...(faulty === null ? {} : { faults: faulty.faults }),
    open: async (id: number): Promise<SimulatedConnection> => {
      const slot = await attach();
      connectionMap.set(id, slot);
      return {
        execute: async (sql, params) => {
          const result = await currentDb(id).execute(positionalToNumbered(sql), params ?? []);
          return { kind: result.command.toLowerCase(), rowCount: result.affectedRows ?? 0 };
        },
        query: async (sql, params) => {
          const result = await currentDb(id).query(positionalToNumbered(sql), params ?? []);
          return {
            columns: result.columns.map((column) => column.name),
            rows: result.rows(),
          };
        },
        reopen: async () => {
          await restartOwner();
        },
        ...(options.crashes !== true || faulty === null
          ? {}
          : {
              crash: async () => {
                // A write that changes nothing flushes nothing: the owner then closes after it.
                if (crashes++ % 2 === 1)
                  await Promise.race([
                    faulty.nextFlush(),
                    new Promise((resolve) => setTimeout(resolve, CRASH_FLUSH_WAIT_MS)),
                  ]);
                await owner.close();
              },
            }),
        maintain: async (table) => {
          const db = currentDb(id);
          await db.compact();
          const integrity = await db.checkIntegrity();
          if (!integrity.ok) {
            throw new Error(
              `checkIntegrity failed after maintain(${table}): ${JSON.stringify(integrity)}`,
            );
          }
        },
        compact: async () => {
          const db = currentDb(id);
          await db.compact();
          const integrity = await db.checkIntegrity();
          if (!integrity.ok) {
            throw new Error(`checkIntegrity failed after compact: ${JSON.stringify(integrity)}`);
          }
        },
        explain: async (sql) => {
          const db = currentDb(id);
          const [desc, catalog] = await Promise.all([
            db.explain(positionalToNumbered(sql)),
            db.describeCatalog(),
          ]);
          const secondaryIds = new Set<number>();
          for (const table of catalog.tables) {
            for (const idx of table.indexes) {
              if (idx.role !== "primary") secondaryIds.add(idx.id);
            }
          }
          const matches = [
            ...desc.text.matchAll(/\b(?:keyLookup|indexRange)\b[^\n]*\bindex=(\d+)/gu),
          ];
          const usesSecondary = matches.some((m) => secondaryIds.has(Number(m[1])));
          return usesSecondary ? `${desc.text}\nsecondary index` : desc.text;
        },
      };
    },
    close: async () => {
      faulty?.faults.disarm();
      for (const slot of [...slots]) await detach(slot);
      connectionMap.clear();
      await owner.close().catch(() => undefined);
    },
  };
}

function sqlTypeForColumn(column: SchemaDefinitionInput["columns"][number]): string {
  switch (column.type) {
    case "number":
      return "DOUBLE PRECISION";
    case "string":
      return "TEXT";
    case "boolean":
      return "BOOLEAN";
    case "datetime":
      return "TIMESTAMPTZ";
  }
}

function createTableDdl(schema: SchemaDefinitionInput): string {
  const quote = (id: string) => `"${id.replaceAll('"', '""')}"`;
  const cols = schema.columns.map((col) => {
    const pk = col.name === schema.uniqueKey ? " PRIMARY KEY" : "";
    const nullable = col.nullable === false && pk === "" ? " NOT NULL" : "";
    return `${quote(col.name)} ${sqlTypeForColumn(col)}${pk}${nullable}`;
  });
  return `CREATE TABLE ${quote(schema.name)} (${cols.join(", ")})`;
}

/** 1.0 `EngineFactory` for the cross-store differential harness. */
export const nextDifferentialEngine: EngineFactory = async (kind) => {
  const backend = await createNextBackend(kind);
  let database = await MinnowDatabase.open({ backend });
  const primaryKeys = new Map<string, string>();
  return {
    async run(operation): Promise<EngineResult> {
      switch (operation.kind) {
        case "reopen": {
          await database.close();
          database = await MinnowDatabase.open({ backend });
          return { kind: "reopen" };
        }
        case "schema": {
          if (operation.schema.uniqueKey !== undefined) {
            primaryKeys.set(operation.schema.name, operation.schema.uniqueKey);
          }
          await database.execute(createTableDdl(operation.schema));
          return { kind: "schema" };
        }
        case "insertBatch":
        case "upsertBatch": {
          const res =
            operation.kind === "insertBatch"
              ? await database.insert(operation.table, operation.rows)
              : await database.upsert(operation.table, operation.rows);
          return { kind: operation.kind, counts: { rowCount: res.affectedRows ?? 0 } };
        }
        case "deleteBatch": {
          const pk = primaryKeys.get(operation.table) ?? "id";
          const res = await database.delete(
            operation.table,
            operation.keys.map((key) => ({ [pk]: key })),
          );
          return { kind: "deleteBatch", counts: { rowCount: res.affectedRows ?? 0 } };
        }
        case "sql": {
          const sql = positionalToNumbered(operation.sql);
          const params = (operation.params ?? []) as readonly Param[];
          const result = await database.execute(sql, params);
          const command = result.command.toLowerCase();
          const kindName =
            command === "begin" || command === "commit" || command === "rollback"
              ? "transaction"
              : command;
          const seen = new Map<string, number>();
          const columns = result.columns.map((c, idx) => {
            const count = seen.get(c.name) ?? 0;
            seen.set(c.name, count + 1);
            return count === 0 ? c.name : `${c.name}#${String(idx)}`;
          });
          const hasRows = columns.length > 0;
          const rows = hasRows
            ? result.tuples().map((tuple) => {
                const row: Record<string, unknown> = {};
                for (let i = 0; i < columns.length; i++) {
                  const name = columns[i];
                  if (name !== undefined) row[name] = tuple[i] ?? null;
                }
                return row;
              })
            : [];
          const isQuery = command === "select" || command === "values";
          if (isQuery) {
            return {
              kind: "rows",
              columns,
              rows,
              domains: result.columns.map((c) => c.sqlType),
            };
          }
          return {
            kind: kindName,
            ...(hasRows ? { columns, rows, domains: result.columns.map((c) => c.sqlType) } : {}),
            ...(typeof result.affectedRows === "number"
              ? { counts: { rowCount: result.affectedRows } }
              : {}),
          };
        }
      }
    },
    async close() {
      await database.close();
    },
  };
};
