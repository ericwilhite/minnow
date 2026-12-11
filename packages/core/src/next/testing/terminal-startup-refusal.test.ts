/**
 * Verifies that non-retryable storage/format startup refusals (`LegacyDataError`,
 * `StoreCorruptionError`, `LogCorruptionError`, `ManifestCorruptionError`, `DurableFormatError`)
 * rehydrate with exact class identity across `workerOwner`'s `minnow:failed` wire channel and
 * reject `OwnerConnector.start()` immediately without retrying for the discovery bound or wrapping
 * the refusal in `OwnerUnreachableError`.
 */
import { describe, expect, it } from "vitest";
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
  StoreCorruptionError,
  toWireError,
} from "../owner/errors.js";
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

  it("OwnerConnector.start() surfaces LegacyDataError and StoreCorruptionError on first failure without retrying or leaking hostLock", async () => {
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
});
