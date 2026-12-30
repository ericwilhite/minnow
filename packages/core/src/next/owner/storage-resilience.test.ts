import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it, vi } from "vitest";
import { SpaceFailedError, StoreLockedError as RootStoreLockedError } from "../storage-errors.js";
import { StoreLockedError as ContractStoreLockedError } from "../storage/contract.js";
import { openIndexedDb } from "../storage/idb-like.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { createOpfsBackend, type OpfsDirectoryLike } from "../storage/opfs.js";
import { installOwnerWorker, type OwnerWorkerScope } from "./native-worker.js";
import type { ClientStatus } from "./api.js";
import { ProtocolClient } from "./client.js";
import { connectClient } from "./client-connect.js";
import { OwnerConnector, workerOwner, type OwnerHandle, type StartOwner } from "./connector.js";
import {
  OwnerUnreachableError,
  StoreLockedError,
  SupersededError,
  fromWireError,
  ownerErrorRegistry,
  toWireError,
} from "./errors.js";
import type { OwnerHost, OwnerHostInit, OwnerHostStatus } from "./host.js";
import { startNativeOwnerHost } from "./native-boot.js";
import { PROTOCOL_VERSION, type StepDown } from "./protocol.js";
import { webLocks, type WebLockManager } from "../web-locks.js";

/** Minimal FIFO WebLockManager with `steal`, `signal`, and `query` for deterministic tests. */
function makeLocks(): WebLockManager {
  const held = new Map<string, { readonly clientId: string; reject: (error: Error) => void }>();
  const queues = new Map<string, Array<() => void>>();
  let nextId = 0;

  return {
    async query() {
      return {
        held: [...held.entries()].map(([name, entry]) => ({ name, clientId: entry.clientId })),
        pending: [],
      };
    },
    request<T>(
      name: string,
      optionsOrCallback:
        | { readonly steal?: boolean; readonly signal?: AbortSignal }
        | ((lock: { readonly name: string } | null) => Promise<T> | T),
      maybeCallback?: (lock: { readonly name: string } | null) => Promise<T> | T,
    ): Promise<T> {
      const options = typeof optionsOrCallback === "function" ? {} : optionsOrCallback;
      const callback = typeof optionsOrCallback === "function" ? optionsOrCallback : maybeCallback;
      if (callback === undefined) throw new TypeError("Missing lock callback");
      return new Promise<T>((resolve, reject) => {
        if (options.signal?.aborted) {
          reject(new DOMException("aborted", "AbortError"));
          return;
        }
        const grant = () => {
          const entry = { clientId: `c-${String(++nextId)}`, reject };
          held.set(name, entry);
          const release = () => {
            if (held.get(name) !== entry) return;
            held.delete(name);
            queues.get(name)?.shift()?.();
          };
          void Promise.resolve()
            .then(() => callback({ name }))
            .then(
              (value) => {
                release();
                resolve(value);
              },
              (error: unknown) => {
                release();
                reject(error instanceof Error ? error : new Error(String(error)));
              },
            );
        };
        if (options.steal === true) {
          const previous = held.get(name);
          if (previous !== undefined) {
            held.delete(name);
            previous.reject(new DOMException("stolen", "AbortError"));
          }
          grant();
          return;
        }
        if (!held.has(name)) {
          grant();
          return;
        }
        const queue = queues.get(name) ?? [];
        queues.set(name, queue);
        queue.push(grant);
        options.signal?.addEventListener(
          "abort",
          () => {
            const at = queue.indexOf(grant);
            if (at >= 0) queue.splice(at, 1);
            reject(new DOMException("aborted", "AbortError"));
          },
          { once: true },
        );
      });
    },
  };
}

class FakeWorker {
  onmessage: ((event: MessageEvent) => void) | null = null;
  onerror: ((event: ErrorEvent) => void) | null = null;
  terminated = false;
  readonly #ports: MessagePort[] = [];

  postMessage(_message: unknown, transfer?: Transferable[]): void {
    if (transfer !== undefined) {
      for (const item of transfer) {
        if (item instanceof MessagePort) this.#ports.push(item);
      }
    }
  }

  emitStatus(status: OwnerHostStatus): void {
    this.onmessage?.({ data: status } as MessageEvent);
  }

  terminate(): void {
    this.terminated = true;
    for (const port of this.#ports.splice(0)) port.close();
  }
}

describe("StoreLockedError identity, wire rehydration, and terminal startup handling", () => {
  it("shares one class identity across storage-errors, contract, and owner/errors, and round-trips over the wire", () => {
    expect(StoreLockedError).toBe(RootStoreLockedError);
    expect(StoreLockedError).toBe(ContractStoreLockedError);

    const cause = new DOMException("Access handle is already open", "NoModificationAllowedError");
    const original = new StoreLockedError("orders", 15_000, { cause });
    const wire = toWireError(original);
    const rehydrated = fromWireError(wire, ownerErrorRegistry);

    expect(rehydrated).toBeInstanceOf(StoreLockedError);
    expect(rehydrated).toBeInstanceOf(RootStoreLockedError);
    expect(rehydrated).toBeInstanceOf(ContractStoreLockedError);
    expect(rehydrated).toMatchObject({
      name: "StoreLockedError",
      code: "MINNOW_STORE_LOCKED",
      storeName: "orders",
      waitedMs: 15_000,
    });
    expect(rehydrated.cause).toBeInstanceOf(DOMException);
    expect((rehydrated.cause as DOMException).name).toBe("NoModificationAllowedError");
  });

  it("rehydrates across workerOwner and fails OwnerConnector.start() immediately without retrying", async () => {
    const locks = makeLocks();
    let spawns = 0;
    const startOwner = workerOwner(
      () => {
        spawns += 1;
        const worker = new FakeWorker();
        queueMicrotask(() => {
          worker.emitStatus({
            t: "minnow:failed",
            error: toWireError(
              new StoreLockedError("locked-db", 5_000, {
                cause: new DOMException("busy", "NoModificationAllowedError"),
              }),
            ),
          });
        });
        return worker as unknown as Worker;
      },
      { mobile: false },
    );

    const client = new ProtocolClient();
    const unreachable = vi.fn();
    const connector = new OwnerConnector({
      database: "locked-db",
      client,
      locks,
      openBroker: null,
      startOwner,
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      brokerBoundMs: 2_000,
      unresponsiveAfterMs: 5_000,
      onUnreachable: unreachable,
      announcements: false,
    });

    const pending = client.send({
      t: "statement",
      session: 0,
      text: "SELECT 1",
      prepared: null,
      knownColumnsVersion: -1,
      params: [],
      queryOnly: true,
      result: { windowBytes: 64 * 1024, frameRows: null, wantRows: true, buffered: true },
    });

    let caught: unknown;
    try {
      await connector.start();
    } catch (error) {
      caught = error;
    }
    expect(caught).toBeInstanceOf(StoreLockedError);
    expect(caught).toMatchObject({
      code: "MINNOW_STORE_LOCKED",
      storeName: "locked-db",
      waitedMs: 5_000,
    });
    expect(spawns).toBe(1);
    expect(unreachable).toHaveBeenCalledTimes(1);
    expect(client.gaveUp).toBe(true);
    await expect(pending.promise).rejects.toThrow(OwnerUnreachableError);
    connector.close();
  });
});

describe("startNativeOwnerHost indexeddb durability option", () => {
  const makeInit = (
    database: string,
    settings: Readonly<Record<string, unknown>> = {},
  ): { readonly init: OwnerHostInit; readonly close: () => void } => {
    const { port1, port2 } = new MessageChannel();
    return {
      init: {
        t: "minnow:host",
        database,
        build: "test",
        clientPort: port1,
        brokerPort: null,
        settings,
      },
      close: () => {
        port1.close();
        port2.close();
      },
    };
  };

  it("threads indexeddb.durability from options and init.settings to backendFor, and keeps 1-arg call when omitted", async () => {
    const locks = makeLocks();
    const seen: Array<{ readonly database: string; readonly args: unknown[] }> = [];
    const backendFor = (
      database: string,
      opts?: { readonly indexeddb?: { readonly durability?: "strict" | "relaxed" } },
    ) => {
      seen.push({ database, args: opts === undefined ? [database] : [database, opts] });
      return new MemoryBackend({ locks: webLocks(locks), name: `mem:${database}` });
    };

    const plain = makeInit("plain-db");
    const host1 = await startNativeOwnerHost(
      plain.init,
      backendFor,
      {},
      {
        locks,
        post: () => undefined,
      },
    );
    await host1.stop("closing", true);
    plain.close();

    const fromOptions = makeInit("opt-db");
    const host2 = await startNativeOwnerHost(
      fromOptions.init,
      backendFor,
      { indexeddb: { durability: "relaxed" } },
      { locks, post: () => undefined },
    );
    await host2.stop("closing", true);
    fromOptions.close();

    const fromSettings = makeInit("settings-db", { indexeddb: { durability: "strict" } });
    const host3 = await startNativeOwnerHost(
      fromSettings.init,
      backendFor,
      { indexeddb: { durability: "relaxed" } },
      { locks, post: () => undefined },
    );
    await host3.stop("closing", true);
    fromSettings.close();

    expect(seen).toEqual([
      { database: "plain-db", args: ["plain-db"] },
      { database: "opt-db", args: ["opt-db", { indexeddb: { durability: "relaxed" } }] },
      { database: "settings-db", args: ["settings-db", { indexeddb: { durability: "strict" } }] },
    ]);
  });

  it("rejects invalid indexeddb or indexeddb.durability before calling backendFor", async () => {
    const locks = makeLocks();
    const backendFor = vi.fn(() => new MemoryBackend({ locks: webLocks(locks), name: "never" }));
    for (const bad of ["relaxed", 42, [], { durability: "default" }]) {
      const { init, close } = makeInit("bad-idb-opt", { indexeddb: bad });
      try {
        await expect(
          startNativeOwnerHost(init, backendFor, {}, { locks, post: () => undefined }),
        ).rejects.toThrow(TypeError);
      } finally {
        close();
      }
    }
    expect(backendFor).not.toHaveBeenCalled();
  });
});

describe("client status subscription (onStatusChange)", () => {
  function inProcessStartOwner(locks: WebLockManager, hosts: OwnerHost[]): StartOwner {
    // One shared backend across restarts so the successor opens the same durable databaseId.
    const sharedBackend = new MemoryBackend({ locks: webLocks(locks), name: "mem:status-shared" });
    return (init) => {
      let resolveStopped: (reason: StepDown["reason"]) => void = () => undefined;
      const stopped = new Promise<StepDown["reason"]>((resolve) => {
        resolveStopped = resolve;
      });
      let activeHost: OwnerHost | null = null;
      const ready = startNativeOwnerHost(
        { ...init, t: "minnow:host" },
        () => sharedBackend,
        {},
        {
          locks,
          post: (status) => {
            if (status.t === "minnow:stopped") resolveStopped(status.reason);
          },
        },
      ).then((host) => {
        activeHost = host;
        hosts.push(host);
        return host.ownerId;
      });
      return {
        ready,
        stopped,
        lifecycle: () => undefined,
        terminate: () => {
          void activeHost?.stop("closing", false);
        },
        stepDown: async (reason) => {
          await activeHost?.stop(reason, true);
        },
      };
    };
  }

  it("emits deduplicated connecting -> ready -> reconnecting -> ready -> closed transitions, isolates errors, and supports unsubscribe", async () => {
    const locks = makeLocks();
    const hosts: OwnerHost[] = [];
    const optionEvents: ClientStatus[] = [];
    const subEvents: ClientStatus[] = [];
    const unsubEvents: ClientStatus[] = [];

    const client = connectClient({
      database: "status-transitions",
      locks,
      openBroker: null,
      startOwner: inProcessStartOwner(locks, hosts),
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      lifecycleTarget: null,
      announcements: false,
      onStatusChange: (next) => {
        optionEvents.push(next);
      },
    });

    // A listener that throws is reported, and disturbs neither the client nor other listeners.
    const reported: unknown[] = [];
    vi.stubGlobal("reportError", (error: unknown) => reported.push(error));
    client.onStatusChange(() => {
      throw new Error("boom in subscriber");
    });
    client.onStatusChange((next) => {
      subEvents.push(next);
    });
    const unsubscribe = client.onStatusChange((next) => {
      unsubEvents.push(next);
    });

    expect(client.status).toBe("connecting");
    expect(optionEvents).toEqual([]);

    await client.ready();
    expect(client.status).toBe("ready");
    expect(optionEvents).toEqual(["ready"]);
    expect(subEvents).toEqual(["ready"]);
    expect(unsubEvents).toEqual(["ready"]);

    // Unsubscribe before reconnect so unsubEvents receives nothing further.
    unsubscribe();

    // Stop the first owner so the client transitions to reconnecting, then elects a fresh owner -> ready.
    const firstHost = hosts[0];
    if (firstHost === undefined) throw new Error("expected first host");
    await firstHost.stop("closing", true);

    // Wait for automatic reconnect to settle back to "ready".
    await vi.waitFor(() => {
      expect(client.status).toBe("ready");
      expect(hosts.length).toBeGreaterThanOrEqual(2);
    });

    expect(optionEvents).toEqual(["ready", "reconnecting", "ready"]);
    expect(subEvents).toEqual(["ready", "reconnecting", "ready"]);
    expect(unsubEvents).toEqual(["ready"]);

    await client.close();
    expect(client.status).toBe("closed");
    expect(optionEvents).toEqual(["ready", "reconnecting", "ready", "closed"]);
    expect(subEvents).toEqual(["ready", "reconnecting", "ready", "closed"]);

    // Repeated close() does not emit a duplicate "closed".
    await client.close();
    expect(optionEvents).toEqual(["ready", "reconnecting", "ready", "closed"]);
    expect(reported).toEqual(optionEvents.map(() => new Error("boom in subscriber")));
    vi.unstubAllGlobals();
  });

  it("emits unresponsive on terminal StoreLockedError startup failure and on unresponsiveAfterMs timeout", async () => {
    // Case 1: terminal StoreLockedError
    const terminalEvents: ClientStatus[] = [];
    const terminalClient = connectClient({
      database: "status-terminal",
      locks: makeLocks(),
      openBroker: null,
      startOwner: () => ({
        ready: Promise.reject(new StoreLockedError("status-terminal", 100)),
        stopped: Promise.resolve("closing"),
        lifecycle: () => undefined,
        terminate: () => undefined,
      }),
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      lifecycleTarget: null,
      announcements: false,
      onStatusChange: (next) => terminalEvents.push(next),
    });

    await expect(terminalClient.ready()).rejects.toBeInstanceOf(StoreLockedError);
    expect(terminalClient.status).toBe("unresponsive");
    expect(terminalEvents).toEqual(["unresponsive"]);
    await terminalClient.close();
    expect(terminalEvents).toEqual(["unresponsive", "closed"]);

    // Case 2: unresponsiveAfterMs timeout (non-hosting context with no broker)
    const timeoutEvents: ClientStatus[] = [];
    const timeoutClient = connectClient({
      database: "status-timeout",
      locks: makeLocks(),
      openBroker: null,
      startOwner: null,
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      lifecycleTarget: null,
      announcements: false,
      unresponsiveAfterMs: 25,
      onStatusChange: (next) => timeoutEvents.push(next),
    });

    await expect(timeoutClient.ready()).rejects.toThrow(OwnerUnreachableError);
    await vi.waitFor(() => {
      expect(timeoutClient.status).toBe("unresponsive");
    });
    expect(timeoutEvents).toEqual(["unresponsive"]);
    await timeoutClient.close();
    expect(timeoutEvents).toEqual(["unresponsive", "closed"]);
  });

  it("emits superseded when an owner refuses the handshake for a newer protocol", async () => {
    const events: ClientStatus[] = [];
    const client = connectClient({
      database: "status-superseded",
      locks: makeLocks(),
      openBroker: null,
      startOwner: (init): OwnerHandle => {
        let resolveStopped: (reason: StepDown["reason"]) => void = () => undefined;
        const stopped = new Promise<StepDown["reason"]>((resolve) => {
          resolveStopped = resolve;
        });
        init.clientPort.onmessage = () => {
          init.clientPort.postMessage({
            t: "refused",
            reason: "version",
            ownerProtocol: PROTOCOL_VERSION + 1,
          });
        };
        return {
          ready: Promise.resolve("newer-owner"),
          stopped,
          lifecycle: () => undefined,
          terminate: () => {
            init.clientPort.close();
            resolveStopped("closing");
          },
        };
      },
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      lifecycleTarget: null,
      announcements: false,
      onStatusChange: (next) => events.push(next),
    });

    await expect(client.ready()).rejects.toThrow(SupersededError);
    expect(client.status).toBe("superseded");
    expect(events).toEqual(["superseded"]);
    await client.close();
    expect(events).toEqual(["superseded", "closed"]);
  });

  it("surfaces StoreLockedError (not OwnerUnresponsiveError) through startNativeOwnerHost even when backendFor is slow", async () => {
    const locks = makeLocks();
    const { port1: clientPort, port2: pagePort } = new MessageChannel();
    const statuses: OwnerHostStatus[] = [];
    const busyDirectory: OpfsDirectoryLike = {
      async getFileHandle(fileName: string) {
        return {
          async createSyncAccessHandle() {
            if (fileName === "data") {
              throw new DOMException("Access handle already open", "NoModificationAllowedError");
            }
            return {
              getSize: () => 0,
              read: () => 0,
              write: (buf: ArrayBufferView) => buf.byteLength,
              truncate: () => undefined,
              flush: () => undefined,
              close: () => undefined,
            };
          },
          async getFile() {
            return new Blob();
          },
        };
      },
    };

    let caught: unknown;
    try {
      await startNativeOwnerHost(
        {
          t: "minnow:host",
          database: "my-locked-db",
          build: "b1",
          clientPort,
          brokerPort: null,
          settings: {},
        },
        async (database) => {
          // Simulate a slow chooseBackend() probe before backend.acquire() runs.
          await new Promise((resolve) => setTimeout(resolve, 120));
          return createOpfsBackend({
            directory: busyDirectory,
            name: database,
            locks: webLocks(locks),
          });
        },
        {},
        {
          locks,
          acquireTimeoutMs: 350,
          post: (status) => statuses.push(status),
        },
      );
    } catch (error) {
      caught = error;
    } finally {
      clientPort.close();
      pagePort.close();
    }

    expect(caught).toBeInstanceOf(StoreLockedError);
    expect((caught as StoreLockedError).storeName).toBe("my-locked-db");
    const failed = statuses.find((s) => s.t === "minnow:failed");
    expect(failed?.t).toBe("minnow:failed");
    if (failed?.t === "minnow:failed") {
      const rehydrated = fromWireError(failed.error, ownerErrorRegistry);
      expect(rehydrated).toBeInstanceOf(StoreLockedError);
      expect((rehydrated as StoreLockedError).storeName).toBe("my-locked-db");
    }
  });

  it("installOwnerWorker forwards indexeddb.durability options to backendFor", async () => {
    const locks = makeLocks();
    const { port1: clientPort, port2: pagePort } = new MessageChannel();
    const received: Array<{
      readonly database: string;
      readonly options?: { readonly indexeddb?: { readonly durability?: "strict" | "relaxed" } };
    }> = [];
    const scope: OwnerWorkerScope = {
      onmessage: null,
      postMessage: () => undefined,
    };
    const worker = installOwnerWorker(
      scope,
      async (database, options) => {
        received.push({ database, ...(options === undefined ? {} : { options }) });
        return new MemoryBackend({ locks: webLocks(locks), name: database });
      },
      { indexeddb: { durability: "relaxed" } },
      { locks },
    );

    scope.onmessage?.({
      data: {
        t: "minnow:host",
        database: "worker-durability-db",
        build: "b1",
        clientPort,
        brokerPort: null,
        settings: {},
      } satisfies OwnerHostInit,
    });

    await worker.ready;
    expect(received).toEqual([
      { database: "worker-durability-db", options: { indexeddb: { durability: "relaxed" } } },
    ]);
    await worker.close();
    clientPort.close();
    pagePort.close();
  });
});

describe("IndexedDB unexpected close / versionchange read-only recovery", () => {
  (globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

  function createSpyIdbFactory(): {
    readonly factory: IDBFactory;
    readonly opened: IDBDatabase[];
  } {
    const inner = new IDBFactory();
    const opened: IDBDatabase[] = [];
    const factory: IDBFactory = {
      open(name: string, version?: number) {
        const req = version === undefined ? inner.open(name) : inner.open(name, version);
        req.addEventListener("success", () => {
          opened.push(req.result);
        });
        return req;
      },
      deleteDatabase: (name: string) => inner.deleteDatabase(name),
      cmp: (first: unknown, second: unknown) => inner.cmp(first, second),
      databases: () => inner.databases(),
    };
    return { factory, opened };
  }

  it.each(["onclose", "onversionchange", "silent-close"] as const)(
    "steps down and reopens cleanly on read-only SELECT after force-closed IDB connection (%s)",
    async (mode) => {
      const locks = makeLocks();
      const { factory, opened } = createSpyIdbFactory();
      const dbName = `idb-force-close-${mode}`;
      const hosts: OwnerHost[] = [];

      const startOwner: StartOwner = (init) => {
        let resolveStopped: (reason: StepDown["reason"]) => void = () => undefined;
        const stopped = new Promise<StepDown["reason"]>((resolve) => {
          resolveStopped = resolve;
        });
        let activeHost: OwnerHost | null = null;
        const ready = startNativeOwnerHost(
          { ...init, t: "minnow:host" },
          (database) =>
            createIndexedDbBackend({
              database: () => openIndexedDb(factory, `minnow-core:${database}`),
              name: database,
              locks: webLocks(locks),
            }),
          {},
          {
            locks,
            post: (status) => {
              if (status.t === "minnow:stopped") resolveStopped(status.reason);
            },
          },
        ).then((host) => {
          activeHost = host;
          hosts.push(host);
          return host.ownerId;
        });
        return {
          ready,
          stopped,
          lifecycle: () => undefined,
          terminate: () => {
            void activeHost?.stop("closing", false);
          },
          stepDown: async (reason) => {
            await activeHost?.stop(reason, true);
          },
        };
      };

      const openClient = () =>
        connectClient({
          database: dbName,
          locks,
          openBroker: null,
          startOwner,
          context: () => ({
            kind: "page",
            visible: true,
            platform: { mobile: false },
            superseded: false,
          }),
          lifecycleTarget: null,
          announcements: false,
        });

      // Seed durable data into IndexedDB extents, then close the seeding client cleanly so the
      // test client starts with a cold PageCache and must read IndexedDB on SELECT.
      const seeder = openClient();
      try {
        await seeder.ready();
        await seeder.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)");
        await seeder.execute("INSERT INTO items VALUES (1, $1), (2, $2)", [
          "alpha-" + "x".repeat(4096),
          "beta-" + "y".repeat(4096),
        ]);
        const snapshot = await seeder.exportSnapshot();
        await seeder.importSnapshot(snapshot);
      } finally {
        await seeder.close();
      }
      await vi.waitFor(async () => {
        const state = await locks.query?.();
        expect(state?.held ?? []).toEqual([]);
      });

      const client = openClient();
      try {
        await client.ready();

        // Force-close the active owner's IDBDatabase handle before issuing read-only SELECTs.
        const activeDb = opened.at(-1);
        if (activeDb === undefined) throw new Error("expected active IDBDatabase handle");
        if (mode === "onclose") {
          activeDb.close();
          activeDb.onclose?.(new Event("close"));
        } else if (mode === "onversionchange") {
          activeDb.onversionchange?.({
            oldVersion: activeDb.version,
            newVersion: null,
          } as IDBVersionChangeEvent);
        } else {
          activeDb.close();
        }

        const ownersBeforeRead = hosts.length;

        // First read-only SELECT hits the dead IDB connection: it must surface a typed
        // SpaceFailedError (or transparently retry after step-down) and trigger owner step-down.
        let firstSelectResult: ReadonlyArray<{ id: number; payload: string }> | null = null;
        try {
          const res = await client.query<{ id: number; payload: string }>(
            "SELECT id, payload FROM items ORDER BY id",
          );
          firstSelectResult = res.rows();
        } catch (error) {
          expect(error).toBeInstanceOf(SpaceFailedError);
        }

        // Wait for the dead owner to step down and a fresh owner to take over with a new IDB handle.
        await vi.waitFor(
          () => {
            expect(hosts.length).toBeGreaterThan(ownersBeforeRead);
            expect(client.status).toBe("ready");
          },
          { timeout: 10_000 },
        );

        // Subsequent read-only SELECTs must succeed cleanly and return intact durable rows.
        const recovered = (
          await client.query<{ id: number; payload: string }>(
            "SELECT id, payload FROM items ORDER BY id",
          )
        ).rows();
        expect(recovered).toEqual([
          { id: 1, payload: "alpha-" + "x".repeat(4096) },
          { id: 2, payload: "beta-" + "y".repeat(4096) },
        ]);
        if (firstSelectResult !== null) {
          expect(firstSelectResult).toEqual(recovered);
        }
      } finally {
        await client.close();
      }
    },
    30_000,
  );
});
