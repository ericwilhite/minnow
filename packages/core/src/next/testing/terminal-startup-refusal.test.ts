/**
 * Verifies that non-retryable storage/format startup refusals (`LegacyDataError`,
 * `StoreCorruptionError`, `StoreConflictError`, `LogCorruptionError`, `ManifestCorruptionError`,
 * `DurableFormatError`) rehydrate with exact class identity across `workerOwner`'s `minnow:failed`
 * wire channel, reject `OwnerConnector.start()` immediately without retrying for the discovery
 * bound or wrapping the refusal in `OwnerUnreachableError`, and immediately fail queued client
 * requests via `ProtocolClient.giveUp()` instead of waiting for `unresponsiveAfterMs`.
 */
import { describe, expect, it } from "vitest";
import { UnsupportedCatalogError } from "../access/catalog-capabilities.js";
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
      label: "UnsupportedCatalogError (rehydrates as DurableFormatError)",
      make: () => new UnsupportedCatalogError("future-catalog-feature"),
      ctor: DurableFormatError,
      code: "MINNOW_CATALOG_UNSUPPORTED",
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

    worker.emitStatus({ t: "minnow:ready", ownerId: "owner-1" });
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

  it("OwnerConnector.start() still retries transient non-terminal startup errors instead of failing fast", async () => {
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
            error: structuredClone(toWireError(new Error("transient I/O hiccup"))),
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
  });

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
