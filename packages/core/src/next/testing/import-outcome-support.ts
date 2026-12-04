/**
 * Shared set-up for the snapshot-import outcome tests (`import-publication-outcomes.test.ts`): a
 * native owner over a real store adapter (OPFS over `MemoryOpfs`, or IndexedDB over
 * `fake-indexeddb`) behind the owner protocol, sessions whose calls a test can replace, and fresh
 * opens that read which database is live.
 */
import { IDBFactory } from "fake-indexeddb";
import { expect } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { createLowerer } from "../lower/create.js";
import { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { openNativeOwnerEngine } from "../owner/native.js";
import { OwnerServer } from "../owner/server.js";
import type { StorageBackend, StoreSession } from "../storage/contract.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { SimLocks } from "../storage/sim-disk.js";
import { snapshotOwner } from "./snapshot-owner-support.js";

export const MIB = 2 ** 20;
export type StoreKind = "OPFS" | "IndexedDB";
export const STORES: readonly StoreKind[] = ["OPFS", "IndexedDB"];

export const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

/** Aborts `stop` with `reason`, then lets its listeners and the drains they start run. */
export async function abortAndSettle(stop: AbortController, reason: Error): Promise<void> {
  stop.abort(reason);
  for (let i = 0; i < 8; i++) await turn();
}

const archives = new Map<string, Uint8Array>();
/** A snapshot of `t(v)` holding `row`, with `extraTables` more tables (a large root). */
export async function archive(row: number, extraTables = 0): Promise<Uint8Array> {
  const key = `${String(row)}/${String(extraTables)}`;
  const known = archives.get(key);
  if (known !== undefined) return known;
  const source = await snapshotOwner("OPFS", "source");
  try {
    const client = await source.current.connect();
    await client.query("CREATE TABLE t(v INT)");
    await client.query("INSERT INTO t VALUES ($1)", [row]);
    for (let i = 0; i < extraTables; i++)
      await client.query(`CREATE TABLE extra_${String(i)}(id INT)`);
    const bytes = await client.exportSnapshot();
    archives.set(key, bytes);
    return bytes;
  } finally {
    await source.close();
  }
}

export function backendFor(store: StoreKind): StorageBackend {
  const locks = new SimLocks();
  if (store === "IndexedDB") {
    const factory = new IDBFactory();
    return createIndexedDbBackend({
      name: "target",
      locks,
      database: () => openIndexedDb(factory, "target"),
    });
  }
  return createOpfsBackend({ name: "target", locks, directory: new MemoryOpfs().root });
}

export interface OpenOwner {
  readonly g: Governor;
  readonly client: ProtocolClient;
  close(): Promise<void>;
}

/** A native owner of `backend` under a `capMiB` cap, reached over the owner protocol. */
export async function openOwner(
  backend: StorageBackend,
  capMiB: number,
  now = Date.now,
): Promise<OpenOwner> {
  const g = new Governor(capMiB * MIB);
  const lease = await backend.acquire();
  const engine = await openNativeOwnerEngine({
    backend,
    lease,
    governor: g,
    planner: createLowerer(),
  });
  const server = new OwnerServer(engine, {
    ownerId: "import-outcomes",
    epoch: lease.epoch,
    build: "test",
    abandonedStreamMs: 150_000,
    now,
  });
  const pair = new MessageChannel();
  const client = new ProtocolClient();
  server.accept(pair.port1);
  await client.connect(pair.port2);
  return {
    g,
    client,
    close: async () => {
      client.close();
      const end = server.quiesce("closing");
      await end.drained;
      end.finish();
      pair.port1.close();
      pair.port2.close();
      await engine.close();
      await lease.release();
      expect(g.usedBytes).toBe(0);
    },
  };
}

/** The old database: `t` holding -1. */
export async function seedOld(backend: StorageBackend): Promise<void> {
  const owner = await openOwner(backend, 64);
  try {
    await owner.client.query("CREATE TABLE t(v INT)");
    await owner.client.query("INSERT INTO t VALUES (-1)");
  } finally {
    await owner.close();
  }
}

/** What a fresh open of `backend` reads from `t`: which database is live. */
export async function freshRows(backend: StorageBackend, capMiB: number): Promise<unknown[][]> {
  const owner = await openOwner(backend, capMiB);
  try {
    return (await owner.client.query("SELECT v FROM t")).rows();
  } finally {
    await owner.close();
  }
}

/**
 * Every session `backend` opens from now on answers `key` with what `override` returns for it
 * (undefined: the session's own member).
 */
export function wrapSessions(
  backend: StorageBackend,
  override: (session: StoreSession, key: PropertyKey) => unknown,
): void {
  const realOpen = backend.open.bind(backend);
  backend.open = async (lease: Parameters<StorageBackend["open"]>[0]) => {
    const session = await realOpen(lease);
    return new Proxy(session, {
      get(target, key) {
        const replaced = override(target, key);
        const value: unknown = replaced ?? Reflect.get(target, key, target);
        return typeof value === "function" && replaced === undefined
          ? (value as (...a: unknown[]) => unknown).bind(target)
          : value;
      },
    });
  };
}

/** An import's answer: "ok", or what it rejected with. */
export type Outcome = "ok" | (Error & { sqlState?: string; cause?: unknown });

export function outcome(promise: Promise<void>): Promise<Outcome> {
  return promise.then(
    () => "ok" as const,
    (error: unknown) => error as Outcome,
  );
}
