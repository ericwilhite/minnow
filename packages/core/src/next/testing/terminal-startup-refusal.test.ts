/**
 * Verifies that deterministic startup refusals (`LegacyDataError`, `StoreCorruptionError`,
 * `StoreConflictError`, `StoreLockedError`, `LogCorruptionError`, `ManifestCorruptionError`,
 * `DurableFormatError` and its `UnsupportedCatalogError` / `UnsupportedEncodingError`,
 * `StoreQuotaError`, `DatabaseIdentityExhaustedError`, `InvalidStoreNameError`, and an over-cap
 * `MemoryAdmissionError`) rehydrate with exact class identity across `workerOwner`'s
 * `minnow:failed` wire channel, reject `OwnerConnector.start()` on the first failure (one spawn,
 * the host lock released) without retrying for the discovery bound or wrapping the refusal in
 * `OwnerUnreachableError`, immediately fail queued client requests via `ProtocolClient.giveUp()`
 * instead of waiting for `unresponsiveAfterMs`, and still let an explicit `start()` connect once
 * the condition changed.
 */
import { describe, expect, it } from "vitest";
import { UnsupportedCatalogError } from "../access/catalog-capabilities.js";
import { DatabaseIdentityExhaustedError, OriginPersistenceRequiredError } from "../errors.js";
import { UnsupportedEncodingError } from "../format/encoding.js";
import { deterministicAdmissionError, MemoryAdmissionError } from "../memory-values.js";
import { InvalidStoreNameError } from "../store-name.js";
import { cleanups, harness } from "./owner-harness.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { ProtocolClient } from "../owner/client.js";
import { OwnerConnector, workerOwner, type OwnerHandle } from "../owner/connector.js";
import { hostLockName } from "../owner/election.js";
import {
  DurableFormatError,
  LegacyDataError,
  LogCorruptionError,
  ManifestCorruptionError,
  OwnerUnreachableError,
  StoreConflictError,
  StoreCorruptionError,
  StoreLockedError,
  StoreQuotaError,
  toWireError,
} from "../owner/errors.js";
import { StoreConflictError as StorageStoreConflictError } from "../storage/select.js";
import { StoreConflictError as AutoStoreConflictError } from "../owner/entries/storage/auto.js";
import type { OwnerHostInit, OwnerHostStatus } from "../owner/host.js";

class FakeWorker {
  onmessage: ((event: MessageEvent) => void) | null = null;
  onerror: ((event: ErrorEvent) => void) | null = null;
  terminated = false;
  readonly posted: unknown[] = [];
  readonly #ports: MessagePort[] = [];

  postMessage(message: unknown, transfer?: Transferable[]): void {
    this.posted.push(message);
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

function makeInit(database: string): { readonly init: OwnerHostInit; readonly close: () => void } {
  const { port1, port2 } = new MessageChannel();
  return {
    init: {
      t: "minnow:host",
      database,
      build: "test",
      clientPort: port1,
      brokerPort: null,
      settings: {},
    },
    close: () => {
      port1.close();
      port2.close();
    },
  };
}

describe("terminal owner startup error propagation", () => {
  it.each([
    {
      label: "LegacyDataError (opfs)",
      make: () => new LegacyDataError("opfs", "minnowdb/legacy-app"),
      ctor: LegacyDataError,
      code: "MINNOW_LEGACY_DATA",
    },
    {
      label: "LegacyDataError (indexeddb)",
      make: () => new LegacyDataError("indexeddb", "legacy-idb"),
      ctor: LegacyDataError,
      code: "MINNOW_LEGACY_DATA",
    },
    {
      label: "StoreCorruptionError",
      make: () => new StoreCorruptionError("Both root slots are corrupt"),
      ctor: StoreCorruptionError,
      code: "MINNOW_STORE_CORRUPT",
    },
    {
      label: "StoreConflictError (wire)",
      make: () => new StoreConflictError("minnow-core:conflict-app"),
      ctor: StoreConflictError,
      code: "MINNOW_STORE_CONFLICT",
    },
    {
      label: "StoreConflictError (storage/select)",
      make: () => new StorageStoreConflictError("minnow-core:conflict-storage"),
      ctor: StoreConflictError,
      code: "MINNOW_STORE_CONFLICT",
    },
    {
      label: "LogCorruptionError",
      make: () => new LogCorruptionError("Corrupt log header"),
      ctor: LogCorruptionError,
      code: "MINNOW_LOG_CORRUPT",
    },
    {
      label: "ManifestCorruptionError",
      make: () => new ManifestCorruptionError("Corrupt manifest"),
      ctor: ManifestCorruptionError,
      code: "MINNOW_MANIFEST_CORRUPT",
    },
    {
      label: "DurableFormatError",
      make: () => new DurableFormatError("Unsupported future root format"),
      ctor: DurableFormatError,
      code: "MINNOW_FORMAT_UNSUPPORTED",
    },
    {
      label: "UnsupportedCatalogError",
      make: () => new UnsupportedCatalogError("future-catalog-feature"),
      ctor: UnsupportedCatalogError,
      code: "MINNOW_CATALOG_UNSUPPORTED",
    },
    {
      label: "UnsupportedEncodingError",
      make: () => new UnsupportedEncodingError("run", 9, [1, 2]),
      ctor: UnsupportedEncodingError,
      code: "MINNOW_UNSUPPORTED_ENCODING",
    },
    {
      label: "StoreQuotaError",
      make: () => new StoreQuotaError(),
      ctor: StoreQuotaError,
      code: "MINNOW_STORE_QUOTA",
    },
    {
      label: "DatabaseIdentityExhaustedError",
      make: () => new DatabaseIdentityExhaustedError(),
      ctor: DatabaseIdentityExhaustedError,
      code: "MINNOW_DATABASE_ID_EXHAUSTED",
    },
    {
      label: "OriginPersistenceRequiredError",
      make: () => new OriginPersistenceRequiredError("Persistent origin storage denied"),
      ctor: OriginPersistenceRequiredError,
      code: "MINNOW_ORIGIN_PERSISTENCE_REQUIRED",
    },
    {
      label: "MemoryAdmissionError (over the cap)",
      make: () => new MemoryAdmissionError("write owner minimum", 4096, 1024),
      ctor: MemoryAdmissionError,
      code: "MINNOW_MEMORY_ADMISSION",
    },
    {
      // Within the cap, but beside memory held for good: as deterministic (`overCap`).
      label: "MemoryAdmissionError (beside memory held for good)",
      make: () =>
        deterministicAdmissionError(
          "write owner minimum",
          1024,
          512,
          "needs memory held for good beside it",
        ),
      ctor: MemoryAdmissionError,
      code: "MINNOW_MEMORY_ADMISSION",
    },
    {
      label: "InvalidStoreNameError",
      make: () => new InvalidStoreNameError(),
      ctor: InvalidStoreNameError,
      code: "MINNOW_INVALID_STORE_NAME",
    },
  ])(
    "workerOwner rehydrates $label on minnow:failed, terminates worker, and resolves stopped",
    async ({ make, ctor, code }) => {
      const worker = new FakeWorker();
      const start = workerOwner(() => worker as unknown as Worker, { mobile: false });
      const { init, close } = makeInit("worker-fail-db");
      const handle = start(init);
      const original = make();

      worker.emitStatus({ t: "minnow:failed", error: structuredClone(toWireError(original)) });

      let caught: unknown = null;
      try {
        await handle.ready;
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(ctor);
      // Exact class identity: rebuilt on the class itself, not on a base it extends.
      expect(Object.getPrototypeOf(caught)).toBe(ctor.prototype);
      expect((caught as { code?: string }).code).toBe(code);
      if (original instanceof LegacyDataError && caught instanceof LegacyDataError) {
        expect(caught.store).toBe(original.store);
        expect(caught.location).toBe(original.location);
      }
      if (caught instanceof StoreConflictError) {
        expect(StoreConflictError).toBe(StorageStoreConflictError);
        expect(StoreConflictError).toBe(AutoStoreConflictError);
        expect(caught).toBeInstanceOf(StorageStoreConflictError);
        expect(caught).toBeInstanceOf(AutoStoreConflictError);
        expect(caught.location).toBe((original as { location?: string }).location);
      }
      expect(worker.terminated).toBe(true);
      expect(await handle.stopped).toBe("closing");
      close();
    },
  );

  it("workerOwner does not terminate prematurely on post-ready minnow:failed before minnow:stopped", async () => {
    const worker = new FakeWorker();
    const start = workerOwner(() => worker as unknown as Worker, { mobile: false });
    const { init, close } = makeInit("worker-post-ready-fail-db");
    const handle = start(init);

    worker.emitStatus({ t: "minnow:ready", ownerId: "owner-1", durability: "strict" });
    expect(await handle.ready).toBe("owner-1");

    // A live owner that later fails broker re-registration posts minnow:failed and then calls
    // stop("closing", true); workerOwner must wait for minnow:stopped before terminating it so
    // IndexedDB/OPFS transactions drain cleanly.
    worker.emitStatus({
      t: "minnow:failed",
      error: structuredClone(toWireError(new OwnerUnreachableError("broker registration timeout"))),
    });
    expect(worker.terminated).toBe(false);

    worker.emitStatus({ t: "minnow:stopped", reason: "closing", stepDownMs: 12 });
    expect(await handle.stopped).toBe("closing");
    expect(worker.terminated).toBe(true);
    close();
  });

  it("OwnerConnector.start() surfaces LegacyDataError, StoreCorruptionError, and StoreConflictError on first failure without retrying or leaking hostLock", async () => {
    for (const [db, errorFactory, expectedClass] of [
      [
        "legacy-fast-fail",
        () => new LegacyDataError("indexeddb", "legacy-fast-fail"),
        LegacyDataError,
      ],
      [
        "corrupt-fast-fail",
        () => new StoreCorruptionError("Both root slots are corrupt"),
        StoreCorruptionError,
      ],
      [
        "conflict-fast-fail",
        () => new StorageStoreConflictError("minnow-core:conflict-fast-fail"),
        StoreConflictError,
      ],
    ] as const) {
      const registry = new FakeLockRegistry();
      const client = new ProtocolClient();
      let spawns = 0;
      let unreachableCalls = 0;

      const connector = new OwnerConnector({
        database: db,
        client,
        locks: registry.context(),
        openBroker: null,
        brokerBoundMs: 5_000,
        unresponsiveAfterMs: 60_000,
        announcements: false,
        context: () => ({
          kind: "page",
          visible: true,
          platform: { mobile: false },
          superseded: false,
        }),
        onUnreachable: () => {
          unreachableCalls++;
        },
        startOwner: (init) => {
          spawns++;
          const worker = new FakeWorker();
          const handle: OwnerHandle = workerOwner(() => worker as unknown as Worker, {
            mobile: false,
          })(init);
          queueMicrotask(() => {
            worker.emitStatus({
              t: "minnow:failed",
              error: structuredClone(toWireError(errorFactory())),
            });
          });
          return handle;
        },
      });

      try {
        const startedAt = Date.now();
        let caught: unknown = null;
        try {
          await connector.start();
        } catch (error) {
          caught = error;
        }
        const elapsedMs = Date.now() - startedAt;

        expect(caught).toBeInstanceOf(expectedClass);
        expect(caught).not.toBeInstanceOf(OwnerUnreachableError);
        expect(spawns).toBe(1);
        expect(unreachableCalls).toBe(1);
        expect(elapsedMs).toBeLessThan(1_000);
        // Host lock must be released promptly once the failed worker terminates.
        await Promise.resolve();
        await Promise.resolve();
        expect(registry.held(hostLockName(db))).toBe(false);
      } finally {
        connector.close();
        client.close();
      }
    }
  });

  it.each([
    ["a plain Error", () => new Error("transient I/O hiccup")],
    [
      "a MemoryAdmissionError under pressure (not over the cap)",
      () =>
        new MemoryAdmissionError(
          "write path row read",
          4096,
          1024,
          "was refused memory for its read: retry once memory is free",
        ),
    ],
  ])(
    "OwnerConnector.start() still retries %s at startup instead of failing fast",
    async (_label, transient) => {
      const registry = new FakeLockRegistry();
      const client = new ProtocolClient();
      let spawns = 0;

      const connector = new OwnerConnector({
        database: "transient-retry",
        client,
        locks: registry.context(),
        openBroker: null,
        brokerBoundMs: 250,
        unresponsiveAfterMs: 60_000,
        announcements: false,
        context: () => ({
          kind: "page",
          visible: true,
          platform: { mobile: false },
          superseded: false,
        }),
        startOwner: (init) => {
          spawns++;
          const worker = new FakeWorker();
          const handle: OwnerHandle = workerOwner(() => worker as unknown as Worker, {
            mobile: false,
          })(init);
          queueMicrotask(() => {
            worker.emitStatus({
              t: "minnow:failed",
              error: structuredClone(toWireError(transient())),
            });
          });
          return handle;
        },
      });

      try {
        let caught: unknown = null;
        try {
          await connector.start();
        } catch (error) {
          caught = error;
        }
        expect(caught).toBeInstanceOf(OwnerUnreachableError);
        expect(spawns).toBeGreaterThanOrEqual(2);
      } finally {
        connector.close();
        client.close();
      }
    },
  );

  it("fails a client request queued without awaiting connector.start() immediately on LegacyDataError instead of waiting for unresponsiveAfterMs", async () => {
    const registry = new FakeLockRegistry();
    const client = new ProtocolClient();
    const legacy = new LegacyDataError("indexeddb", "legacy-queued-request");
    let spawns = 0;
    let unreachableCalls = 0;

    const connector = new OwnerConnector({
      database: "legacy-queued-request",
      client,
      locks: registry.context(),
      openBroker: null,
      brokerBoundMs: 5_000,
      unresponsiveAfterMs: 2_000,
      announcements: false,
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      onUnreachable: () => {
        unreachableCalls++;
      },
      startOwner: (init) => {
        spawns++;
        const worker = new FakeWorker();
        const handle: OwnerHandle = workerOwner(() => worker as unknown as Worker, {
          mobile: false,
        })(init);
        queueMicrotask(() => {
          worker.emitStatus({
            t: "minnow:failed",
            error: structuredClone(toWireError(legacy)),
          });
        });
        return handle;
      },
    });

    try {
      const startedAt = Date.now();
      // Queue read and mutation requests on the client without awaiting connector.start().
      const queuedRead = client.query("SELECT 1");
      const queuedWrite = client.query("INSERT INTO t VALUES (1)", [], { mutation: true });
      const startPromise = connector.start();

      const [readOutcome, writeOutcome, startOutcome] = await Promise.allSettled([
        queuedRead,
        queuedWrite,
        startPromise,
      ]);
      const elapsedMs = Date.now() - startedAt;

      expect(elapsedMs).toBeLessThan(1_000);
      expect(startOutcome.status).toBe("rejected");
      if (startOutcome.status === "rejected") {
        expect(startOutcome.reason).toBeInstanceOf(LegacyDataError);
      }

      expect(readOutcome.status).toBe("rejected");
      if (readOutcome.status === "rejected") {
        expect(readOutcome.reason).toBeInstanceOf(OwnerUnreachableError);
        const err = readOutcome.reason as OwnerUnreachableError;
        expect(err.detail).toBe(legacy.message);
        expect(err.effect).toBe("none");
      }

      expect(writeOutcome.status).toBe("rejected");
      if (writeOutcome.status === "rejected") {
        expect(writeOutcome.reason).toBeInstanceOf(OwnerUnreachableError);
        const err = writeOutcome.reason as OwnerUnreachableError;
        expect(err.detail).toBe(legacy.message);
        expect(err.effect).toBe("none");
      }

      // Follow-up requests after terminal failure must fail immediately without respawning the worker.
      await expect(client.query("SELECT 2")).rejects.toBeInstanceOf(OwnerUnreachableError);
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(client.gaveUp).toBe(true);
      expect(spawns).toBe(1);
      expect(unreachableCalls).toBe(1);
      expect(registry.held(hostLockName("legacy-queued-request"))).toBe(false);
    } finally {
      connector.close();
      client.close();
    }
  });
});

describe("every deterministic startup refusal through OwnerConnector", () => {
  const page = () => ({
    kind: "page" as const,
    visible: true,
    platform: { mobile: false },
    superseded: false,
  });

  it.each([
    ["LegacyDataError", () => new LegacyDataError("indexeddb", "legacy"), LegacyDataError],
    ["StoreCorruptionError", () => new StoreCorruptionError("both roots"), StoreCorruptionError],
    [
      "StoreConflictError",
      () => new StorageStoreConflictError("minnow-core:conflict"),
      StoreConflictError,
    ],
    ["StoreLockedError", () => new StoreLockedError("terminal-every", 250), StoreLockedError],
    ["LogCorruptionError", () => new LogCorruptionError("log header"), LogCorruptionError],
    [
      "ManifestCorruptionError",
      () => new ManifestCorruptionError("bad root"),
      ManifestCorruptionError,
    ],
    ["DurableFormatError", () => new DurableFormatError("future root"), DurableFormatError],
    [
      "UnsupportedCatalogError",
      () => new UnsupportedCatalogError("future-feature"),
      UnsupportedCatalogError,
    ],
    [
      "UnsupportedEncodingError",
      () => new UnsupportedEncodingError("run", 9, [1, 2]),
      UnsupportedEncodingError,
    ],
    ["StoreQuotaError", () => new StoreQuotaError(), StoreQuotaError],
    [
      "DatabaseIdentityExhaustedError",
      () => new DatabaseIdentityExhaustedError(),
      DatabaseIdentityExhaustedError,
    ],
    ["InvalidStoreNameError", () => new InvalidStoreNameError(), InvalidStoreNameError],
    [
      "MemoryAdmissionError over the cap",
      () => new MemoryAdmissionError("write owner minimum", 4096, 1024),
      MemoryAdmissionError,
    ],
    [
      "MemoryAdmissionError beside what its statement keeps",
      () =>
        deterministicAdmissionError(
          "write owner minimum",
          1024,
          512,
          "needs memory its own statement keeps beside it: plan smaller batches",
        ),
      MemoryAdmissionError,
    ],
  ] as const)(
    "%s: one spawn, its own class, the host lock released, no automatic retry, and an explicit start() connects once the condition changed",
    async (_label, refusal, ctor) => {
      const database = "terminal-every";
      const registry = new FakeLockRegistry();
      const client = new ProtocolClient();
      const { server } = harness();
      let spawns = 0;
      let unreachable = 0;
      /** The condition (full origin, a small cap, a newer store...) holds until changed. */
      let refusing = true;
      const workers: FakeWorker[] = [];
      const connector = new OwnerConnector({
        database,
        client,
        locks: registry.context(),
        openBroker: null,
        brokerBoundMs: 5_000,
        unresponsiveAfterMs: 60_000,
        announcements: false,
        context: page,
        onUnreachable: () => {
          unreachable++;
        },
        startOwner: (init) => {
          spawns++;
          if (refusing) {
            const worker = new FakeWorker();
            workers.push(worker);
            const handle = workerOwner(() => worker as unknown as Worker, { mobile: false })(init);
            queueMicrotask(() => {
              worker.emitStatus({
                t: "minnow:failed",
                error: structuredClone(toWireError(refusal())),
              });
            });
            return handle;
          }
          // The condition changed: this owner starts and serves the page's client.
          server.accept(init.clientPort);
          const stopped = new Promise<never>(() => undefined);
          return {
            ready: Promise.resolve("owner-1"),
            stopped,
            lifecycle: () => undefined,
            terminate: () => undefined,
            stepDown: () => Promise.resolve(),
          } satisfies OwnerHandle;
        },
      });
      cleanups.push(() => {
        connector.close();
        client.close();
      });

      const caught = await connector.start().then(
        () => null,
        (error: unknown) => error,
      );
      // The refusal itself, on its own class (not a base it extends), on the first failure.
      expect(caught).toBeInstanceOf(ctor);
      expect(Object.getPrototypeOf(caught)).toBe(ctor.prototype);
      expect(caught).not.toBeInstanceOf(OwnerUnreachableError);
      expect(spawns).toBe(1);
      expect(unreachable).toBe(1);
      expect(connector.status).toBe("unreachable");
      expect(workers[0]?.terminated).toBe(true);
      await Promise.resolve();
      await Promise.resolve();
      expect(registry.held(hostLockName(database))).toBe(false);
      // No automatic retry: a new request fails at once with the refusal's detail, and nothing
      // is spawned again, however long the page waits. Full storage keeps its own name (docs,
      // storage, "When storage is full"): its start is tried again, but only for a request and
      // not this soon after the refusal.
      const request = await client.query("SELECT 1").then(
        () => null,
        (error: unknown) => error,
      );
      if (ctor === StoreQuotaError) {
        expect(request).toBeInstanceOf(StoreQuotaError);
        expect((request as Error).message).toBe((caught as Error).message);
      } else {
        expect(request).toBeInstanceOf(OwnerUnreachableError);
        expect((request as OwnerUnreachableError).detail).toBe((caught as Error).message);
      }
      await new Promise((resolve) => setTimeout(resolve, 30));
      expect(spawns).toBe(1);

      // The condition changed (space freed, a larger cap, the newer build's tabs closed): an
      // explicit start() elects this page again, and the client is usable.
      refusing = false;
      await connector.start();
      expect(connector.status).toBe("connected");
      expect(spawns).toBe(2);
      expect(client.gaveUp).toBe(false);
      expect(await client.query("SELECT 1")).toBeDefined();
    },
  );
});
