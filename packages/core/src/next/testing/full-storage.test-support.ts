/**
 * One browser profile under a byte quota, for the full-storage suites: its simulated disk, the
 * processes that use it (storage locks, Web Locks, broker), and databases opened in it, in the
 * page or as tabs whose owner a "worker" hosts (in this process, over the real host).
 */
import { sleep } from "../async.test-support.js";
import { Broker } from "../owner/broker.js";
import { connectClient, type ClientConnectionOptions } from "../owner/client-connect.js";
import type { ProtocolClientOptions } from "../owner/client.js";
import { workerOwner, type OwnerHandle, type StartOwner } from "../owner/connector.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabase } from "../owner/database.js";
import type { OwnerHost } from "../owner/host.js";
import type { OwnerBootOptions } from "../owner/native-boot.js";
import { installOwnerWorker, type OwnerWorkerScope } from "../owner/native-worker.js";
import type { WebLockManager } from "../web-locks.js";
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
  /** The database, "db" if absent. Worlds that live at the same time share its BroadcastChannel. */
  readonly name?: string;
}

/** Connection options; `protocolOptions` also sets the versions that the page claims to have. */
export interface TabOptions extends Partial<Omit<ClientConnectionOptions, "protocolOptions">> {
  readonly protocolOptions?: ProtocolClientOptions;
  /** The page's end of its broker port. Its worker, which runs on its own, has a port as it is. */
  readonly pagePort?: (port: MessagePort) => MessagePort;
}

/** A tab, and the owners it has hosted so far. */
export interface Tab {
  readonly db: MinnowDatabaseClient;
  readonly hosts: OwnerHost[];
  /** Owner starts this tab asked for, also those that failed. */
  starts: number;
  /** Ends the worker of this tab, started or starting, without a word to the page. */
  kill: () => void;
  /** The server has this tab's worker file no more: each start from now on fails to load it. */
  unloaded: boolean;
  /** For each of those starts, whether the last worker did not get its file (`StartOwner`). */
  readonly fileHangs: boolean[];
  /** How long the browser loads the worker file of this tab's next starts. */
  loadMs: number;
  /** How many workers of this tab the browser runs, or loads. */
  running: number;
  /** What this tab learns when it fetches that file itself. */
  file: OwnerHandle["file"];
  /** Why the worker of this tab, which runs, says from now on that it cannot start. */
  fails: Error | null;
}

export class FullStorageWorld {
  readonly disk: QuotaDisk;
  locks = new SimLocks();
  registry = new FakeLockRegistry();
  broker = this.#broker();
  /** Wraps every backend opened from now on. */
  wrap: (backend: StorageBackend, terminated: AbortSignal) => StorageBackend = (backend) => backend;
  readonly name: string;
  readonly #options: FullStorageWorldOptions;

  constructor(options: FullStorageWorldOptions) {
    this.#options = options;
    this.name = options.name ?? "db";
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

  /** `terminated` aborts when the worker that uses it is. */
  backend(locks = this.locks, terminated = new AbortController().signal): StorageBackend {
    const disk = () => {
      // A process that lost power reaches nothing any more.
      if (locks !== this.locks) throw new Error("This process lost power");
      return this.disk;
    };
    return this.wrap(
      this.#options.store === "OPFS"
        ? createOpfsBackend({
            name: this.name,
            locks,
            directory: {
              getFileHandle: async (name) => ({
                createSyncAccessHandle: async () => disk().open(name, true),
              }),
            },
          })
        : createIndexedDbBackend({
            name: this.name,
            locks,
            database: async () => simIndexedDb(disk()),
          }),
      terminated,
    );
  }

  /** The database in this page (`MinnowDatabase.open`). */
  page(options: Partial<OwnerBootOptions> = {}): Promise<MinnowDatabase> {
    return MinnowDatabase.open({ backend: this.backend(), ...this.#settings, ...options });
  }

  /** A tab: a client that finds an owner through the broker, or hosts one. */
  tab(options: TabOptions = {}): Tab {
    const locks = this.registry.context();
    const tab: { -readonly [K in keyof Tab]: Tab[K] } = {
      db: null as never,
      hosts: [],
      starts: 0,
      fileHangs: [],
      kill: () => undefined,
      unloaded: false,
      loadMs: 0,
      running: 0,
      file: undefined,
      fails: null,
    };
    const { pagePort, ...connection } = options;
    const openBroker = () => {
      const { port1, port2 } = new MessageChannel();
      this.broker.accept(port1);
      return port2;
    };
    const start = this.#host(tab, locks);
    const ownPort = (port: MessagePort) => {
      port.close();
      return openBroker();
    };
    tab.db = connectClient({
      database: this.name,
      locks,
      openBroker: () => pagePort?.(openBroker()) ?? openBroker(),
      startOwner: (init, fileHangs) => {
        if (pagePort === undefined) return start(init, fileHangs);
        const { brokerPort } = init;
        const own = { ...init, brokerPort: brokerPort && ownPort(brokerPort) };
        const handle = start(own, fileHangs);
        return { ...handle, reattachBroker: (port) => handle.reattachBroker?.(ownPort(port)) };
      },
      announcements: false,
      lifecycleTarget: null,
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      ...connection,
    });
    return tab;
  }

  /** The page's side of an owner worker, as in a browser; the worker's side in this process. */
  #host(tab: Tab, context: WebLockManager): StartOwner {
    const start = workerOwner(() => this.#worker(tab, context), { mobile: false });
    return (init, fileHangs = false) => {
      tab.starts++;
      tab.fileHangs.push(fileHangs);
      // Tests relay lifecycle events to `Tab.hosts` themselves.
      const { file } = tab;
      return { ...start(init, fileHangs), lifecycle: () => undefined, ...(file && { file }) };
    };
  }

  #worker(tab: Tab, context: WebLockManager): Worker {
    if (tab.unloaded) {
      const worker = {
        onerror: null as (() => void) | null,
        postMessage: () => undefined,
        terminate: () => undefined,
      };
      setTimeout(() => worker.onerror?.(), 0);
      return worker as unknown as Worker;
    }
    const locks = this.locks;
    const life = new AbortController();
    const loaded = tab.loadMs === 0 ? null : sleep(tab.loadMs);
    // In the order they were posted, as in a browser, also when several wait for the file.
    const later = (deliver: () => void, wanted: () => boolean) => {
      const post = () =>
        setTimeout(() => {
          if (wanted()) deliver();
        }, 0);
      if (loaded === null) post();
      else void loaded.then(post);
    };
    let left = false;
    tab.running++;
    const end = () => {
      if (life.signal.aborted) return;
      life.abort();
      tab.running--;
      void host.then((owner) => owner.stop("closing", false)).catch(() => undefined);
    };
    const scope: OwnerWorkerScope = {
      onmessage: null,
      // What it said before it ended arrives, unless the page itself ended it.
      postMessage: (status) => {
        if (!life.signal.aborted)
          later(
            () => worker.onmessage?.({ data: status }),
            () => !left,
          );
      },
    };
    const backend = () => {
      if (tab.fails !== null) throw tab.fails;
      return this.backend(locks, life.signal);
    };
    const host = installOwnerWorker(scope, backend, this.#settings, { locks: context }).ready;
    host.then(
      (started) => tab.hosts.push(started),
      () => undefined,
    );
    const worker = {
      onmessage: null as ((event: { readonly data: unknown }) => void) | null,
      onerror: null,
      postMessage: (message: unknown) => {
        later(
          () => scope.onmessage?.({ data: message }),
          () => !life.signal.aborted,
        );
      },
      terminate: () => {
        left = true;
        end();
      },
    };
    tab.kill = end;
    return worker as unknown as Worker;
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
