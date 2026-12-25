/**
 * One browser profile under a byte quota, for the full-storage suites: its simulated disk, the
 * processes that use it (storage locks, Web Locks, broker), and databases opened in it, in the
 * page or as tabs whose owner a "worker" hosts (in this process, over the real host).
 */
import { Broker } from "../owner/broker.js";
import { connectClient, type ClientConnectionOptions } from "../owner/client-connect.js";
import type { StartOwner } from "../owner/connector.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabase } from "../owner/database.js";
import { fromWireError, ownerErrorRegistry } from "../owner/errors.js";
import type { OwnerHost, OwnerHostStatus } from "../owner/host.js";
import { startNativeOwnerHost, type OwnerBootOptions } from "../owner/native-boot.js";
import type { StepDown } from "../owner/protocol.js";
import type { WebLockManager } from "../owner/web-locks.js";
import { StoreQuotaError, type StorageBackend } from "../storage/contract.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { QuotaDisk } from "../storage/quota-disk.test-support.js";
import { SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { FakeLockRegistry } from "./fake-locks.js";

export interface Deferred<T = void> {
  readonly promise: Promise<T>;
  resolve(value: T): void;
  reject(error: unknown): void;
}

export function deferred<T = void>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}

export interface FullStorageWorldOptions {
  readonly store: "OPFS" | "IndexedDB";
  readonly durability: "strict" | "relaxed";
  readonly seed?: number;
  /** A refused file write leaves the part that fits. A refused IndexedDB transaction never does. */
  readonly tear?: boolean;
}

/** A tab, and the owners it has hosted so far. */
export interface Tab {
  readonly db: MinnowDatabaseClient;
  readonly hosts: OwnerHost[];
  /** Owner starts this tab asked for, also those that failed. */
  starts: number;
}

export class FullStorageWorld {
  readonly disk: QuotaDisk;
  locks = new SimLocks();
  registry = new FakeLockRegistry();
  broker = this.#broker();
  /** Wraps every backend opened from now on. */
  wrap: (backend: StorageBackend) => StorageBackend = (backend) => backend;
  readonly #options: FullStorageWorldOptions;

  constructor(options: FullStorageWorldOptions) {
    this.#options = options;
    this.disk = new QuotaDisk({
      seed: options.seed ?? 1,
      ...(options.store === "IndexedDB"
        ? { refusal: () => new StoreQuotaError("IndexedDB refused space (QuotaExceededError)") }
        : { tear: options.tear ?? true }),
    });
  }

  get #settings() {
    return { memoryLimitBytes: 32 * 1024 * 1024, durability: this.#options.durability };
  }

  #broker(): Broker {
    const registry = this.registry;
    return new Broker({ query: () => Promise.resolve(registry.query()) });
  }

  backend(locks = this.locks): StorageBackend {
    const disk = () => {
      // A process that lost power reaches nothing any more.
      if (locks !== this.locks) throw new Error("This process lost power");
      return this.disk;
    };
    return this.wrap(
      this.#options.store === "OPFS"
        ? createOpfsBackend({
            name: "db",
            locks,
            directory: {
              getFileHandle: async (name) => ({
                createSyncAccessHandle: async () => disk().open(name, true),
              }),
            },
          })
        : createIndexedDbBackend({
            name: "db",
            locks,
            database: async () => simIndexedDb(disk()),
          }),
    );
  }

  /** The database in this page (`MinnowDatabase.open`). */
  page(options: Partial<OwnerBootOptions> = {}): Promise<MinnowDatabase> {
    return MinnowDatabase.open({ backend: this.backend(), ...this.#settings, ...options });
  }

  /** A tab: a client that finds an owner through the broker, or hosts one. */
  tab(options: Partial<ClientConnectionOptions> = {}): Tab {
    const locks = this.registry.context();
    const tab: { -readonly [K in keyof Tab]: Tab[K] } = { db: null as never, hosts: [], starts: 0 };
    tab.db = connectClient({
      database: "db",
      locks,
      openBroker: () => {
        const { port1, port2 } = new MessageChannel();
        this.broker.accept(port1);
        return port2;
      },
      startOwner: this.#host(tab, locks),
      announcements: false,
      lifecycleTarget: null,
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      ...options,
    });
    return tab;
  }

  /** The page's side of an owner worker (connector.ts `workerOwner`), the host in this process. */
  #host(tab: Tab, context: WebLockManager): StartOwner {
    const locks = this.locks;
    return (init) => {
      tab.starts++;
      const ready = deferred<string>();
      const stopped = deferred<StepDown["reason"]>();
      ready.promise.catch(() => undefined);
      let lost: Error | null = null;
      const host = startNativeOwnerHost(
        { ...init, t: "minnow:host" },
        () => this.backend(locks),
        this.#settings,
        {
          locks: context,
          post: (status: OwnerHostStatus) => {
            if (status.t === "minnow:ready") ready.resolve(status.ownerId);
            else if (status.t === "minnow:stopped") {
              if (status.commitsLost !== undefined)
                lost = fromWireError(status.commitsLost, ownerErrorRegistry);
              stopped.resolve(status.reason);
            } else if (status.t === "minnow:failed")
              ready.reject(fromWireError(status.error, ownerErrorRegistry));
          },
        },
      );
      host.then(
        (started) => tab.hosts.push(started),
        (error: unknown) => {
          ready.reject(error);
          stopped.resolve("closing"); // As the worker's handle does for a start that failed.
        },
      );
      return {
        ready: ready.promise,
        stopped: stopped.promise,
        lifecycle: () => undefined, // Tests relay events to `Tab.hosts` themselves.
        attachClient: (port) => void host.then((owner) => owner.server.accept(port)),
        stepDown: async (reason) => {
          await host.then(
            (owner) => owner.stop(reason, true),
            () => undefined,
          );
          if (lost !== null) throw lost;
        },
        terminate: () =>
          void host.then((owner) => owner.stop("closing", false)).catch(() => undefined),
      };
    };
  }

  /** Power is lost: every process of the profile is gone. */
  powerLoss(): void {
    this.disk.powerLoss();
    this.#restart();
  }

  /** Every process of the profile is killed; the machine goes on, and so does what they wrote. */
  kill(): void {
    this.disk.kill();
    this.#restart();
  }

  #restart(): void {
    this.locks = new SimLocks();
    this.registry = new FakeLockRegistry();
    this.broker = this.#broker();
  }
}
