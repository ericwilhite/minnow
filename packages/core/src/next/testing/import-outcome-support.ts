/**
 * Shared set-up for the snapshot-import outcome tests (`import-publication-outcomes.test.ts`): a
 * native owner over a real store adapter (OPFS over `MemoryOpfs`, or IndexedDB over
 * `fake-indexeddb`) behind the owner protocol, sessions whose calls a test can replace, and fresh
 * opens that read which database is live.
 */
import { IDBFactory } from "fake-indexeddb";
import { expect } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import type { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { openOwner as openNativeOwner } from "../owner/native-boot.js";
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

const archives = new Map<number, Uint8Array>();
/** A snapshot of `t(v)` holding `row`. */
export async function archive(row: number): Promise<Uint8Array> {
  const known = archives.get(row);
  if (known !== undefined) return known;
  const source = await snapshotOwner("OPFS", "source");
  try {
    const client = await source.current.connect();
    await client.query("CREATE TABLE t(v INT)");
    await client.query("INSERT INTO t VALUES ($1)", [row]);
    const bytes = await client.exportSnapshot();
    archives.set(row, bytes);
    return bytes;
  } finally {
    await source.close();
  }
}

export function backendFor(store: StoreKind): StorageBackend {
  const locks = new SimLocks();
  const real =
    store === "IndexedDB"
      ? (() => {
          const factory = new IDBFactory();
          return createIndexedDbBackend({
            name: "target",
            locks,
            database: () => openIndexedDb(factory, "target"),
          });
        })()
      : createOpfsBackend({ name: "target", locks, directory: new MemoryOpfs().root });
  const backend: StorageBackend = {
    fence: real.fence,
    acquire: (options) => real.acquire(options),
    open: (lease) => real.open(lease),
    scratch: (lease) => real.scratch(lease),
  };
  return backend;
}

export interface OpenOwner {
  readonly g: Governor;
  readonly client: ProtocolClient;
  close(): Promise<void>;
}

/** A native owner of `backend` under a `capMiB` cap, reached over the owner protocol. */
export async function openOwner(backend: StorageBackend, capMiB: number): Promise<OpenOwner> {
  const owner = await openNativeOwner({ backend, memoryLimitBytes: capMiB * MIB });
  owner.onReopenDue(() => undefined);
  const pair = new MessageChannel();
  const client = new ProtocolClient();
  owner.accept(pair.port1);
  await client.connect(pair.port2);
  return {
    g: owner.governor,
    client,
    close: async () => {
      client.close();
      try {
        await owner.close();
      } finally {
        pair.port1.close();
        pair.port2.close();
      }
      expect(owner.governor.usedBytes).toBe(0);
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
 * (undefined: the session's own member). Intercepts both `backend.open` and the accounting opener.
 */
export function wrapSessions(
  backend: StorageBackend,
  override: (session: StoreSession, key: PropertyKey) => unknown,
): void {
  const wrap = (session: StoreSession): StoreSession =>
    new Proxy(session, {
      get(target, key) {
        const base: unknown = Reflect.get(target, key, target);
        if (typeof base === "function") {
          return (...args: unknown[]) => {
            const replaced = override(target, key);
            if (typeof replaced === "function")
              return (replaced as (...a: unknown[]) => unknown).apply(target, args);
            return (base as (...a: unknown[]) => unknown).apply(target, args);
          };
        }
        const replaced = override(target, key);
        return replaced ?? base;
      },
    });
  const realOpen = backend.open.bind(backend);
  backend.open = async (lease) => wrap(await realOpen(lease));
}

/** An import's answer: "ok", or what it rejected with. */
export type Outcome = "ok" | (Error & { sqlState?: string; cause?: unknown });

export function outcome(promise: Promise<void>): Promise<Outcome> {
  return promise.then(
    () => "ok" as const,
    (error: unknown) => error as Outcome,
  );
}
