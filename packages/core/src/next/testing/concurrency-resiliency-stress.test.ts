/**
 * Concurrency & self-healing resiliency tests:
 * 1. Multi-client concurrent read storm during sustained write bursts, flushes, index merges, and
 *    log recycles (zero read errors, snapshot consistency, bounded latency).
 * 2. Wire fidelity for all 9 storage/write/corruption/quota error classes over `ownerErrorRegistry`.
 * 3. Automatic owner step-down and fresh-owner recovery on foreground `WritePathFailedError`, and
 *    after full storage has room again, allowing subsequent `DELETE` / reads / writes to succeed
 *    transparently.
 * 4. Automatic owner step-down and `maintenance` diagnostic emission on background flush/publish
 *    `StoreQuotaError` / `SpaceFailedError` without wedging `ping`.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { DurableFormatError } from "../durable-format.js";
import { ManifestCorruptionError } from "../format/bytes.js";
import { LogCorruptionError } from "../format/log-frame.js";
import { WritePathFailedError } from "../access/write-path.js";
import { connectClient } from "../owner/client-connect.js";
import { ProtocolClient } from "../owner/client.js";
import type { OwnerHandle, StartOwner } from "../owner/connector.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { HostContext } from "../owner/election.js";
import {
  LegacyDataError as WireLegacyDataError,
  SpaceFailedError as WireSpaceFailedError,
  SpillQuotaError as WireSpillQuotaError,
  StoreCorruptionError as WireStoreCorruptionError,
  StoreQuotaError as WireStoreQuotaError,
  fromWireError,
  ownerErrorRegistry,
  toWireError,
} from "../owner/errors.js";
import { QUOTA_RESTART_MS, type OwnerHost } from "../owner/host.js";
import * as writeEngine from "../write/engine.js";
import { INT, autocommit, column, tableInput } from "../write/test-support.js";
import { openOwner, startNativeOwnerHost } from "../owner/native-boot.js";
import type { StepDown } from "../owner/protocol.js";
import { SpillQuotaError } from "../spill/contract.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import {
  StoreCorruptionError,
  StoreQuotaError,
  type StorageBackend,
  type StoreSession,
} from "../storage/contract.js";
import { SpaceFailedError } from "../storage/extents.js";
import { LegacyDataError } from "../storage/legacy-data.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { FakeLockRegistry } from "./fake-locks.js";

function deferred<T>() {
  let resolve: (value: T) => void = () => undefined;
  let reject: (reason: unknown) => void = () => undefined;
  const promise = new Promise<T>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  promise.catch(() => undefined);
  return { promise, resolve, reject };
}

const pageContext = (): HostContext => ({
  kind: "page",
  visible: true,
  platform: { mobile: false },
  superseded: false,
});

interface FaultControl {
  failAppendLog: Error | null;
  failFlushLog: Error | null;
  failPublish: Error | null;
  failWriteData: Error | null;
  oneShotPublish: Error | null;
  oneShotFlushLog: Error | null;
  publishCount: number;
}

function faultableBackend(inner: StorageBackend, control: FaultControl): StorageBackend {
  return {
    fence: inner.fence,
    acquire: (options) => inner.acquire(options),
    scratch: (lease) => inner.scratch(lease),
    async open(lease) {
      const session = await inner.open(lease);
      return new Proxy(session, {
        get(target, prop) {
          const value: unknown = Reflect.get(target, prop, target);
          if (typeof value !== "function") return value;
          const fn = value as (...args: unknown[]) => unknown;
          if (prop === "appendLog") {
            return (...args: unknown[]) => {
              if (control.failAppendLog !== null) return Promise.reject(control.failAppendLog);
              return fn.apply(target, args);
            };
          }
          if (prop === "flushLog") {
            return (...args: unknown[]) => {
              if (control.oneShotFlushLog !== null) {
                const err = control.oneShotFlushLog;
                control.oneShotFlushLog = null;
                return Promise.reject(err);
              }
              if (control.failFlushLog !== null) return Promise.reject(control.failFlushLog);
              return fn.apply(target, args);
            };
          }
          if (prop === "writeData") {
            return (...args: unknown[]) => {
              if (control.failWriteData !== null) return Promise.reject(control.failWriteData);
              return fn.apply(target, args);
            };
          }
          if (prop === "publish") {
            return (...args: unknown[]) => {
              control.publishCount++;
              if (control.oneShotPublish !== null) {
                const err = control.oneShotPublish;
                control.oneShotPublish = null;
                return Promise.reject(err);
              }
              if (control.failPublish !== null) return Promise.reject(control.failPublish);
              return fn.apply(target, args);
            };
          }
          return (...args: unknown[]) => fn.apply(target, args);
        },
      });
    },
  };
}

function makeNativeHosts(registry: FakeLockRegistry, backend: StorageBackend) {
  const started: Array<Promise<OwnerHost>> = [];
  const handles: OwnerHandle[] = [];
  const startOwner: StartOwner = (init) => {
    const ready = deferred<string>();
    const stopped = deferred<StepDown["reason"]>();
    const host = startNativeOwnerHost(
      { ...init, t: "minnow:host" },
      () => backend,
      { memoryLimitBytes: 32 << 20 },
      {
        locks: registry.context(),
        post(status) {
          if (status.t === "minnow:ready") ready.resolve(status.ownerId);
          else if (status.t === "minnow:stopped") stopped.resolve(status.reason);
          else if (status.t === "minnow:failed") ready.reject(status.error);
        },
      },
    );
    host.catch((error: unknown) => {
      ready.reject(error);
      stopped.reject(error);
    });
    started.push(host);
    const handle: OwnerHandle = {
      ready: ready.promise,
      stopped: stopped.promise,
      lifecycle: (event) => void host.then((owner) => owner.lifecycle(event, { mobile: false })),
      stepDown: async (reason) => (await host).stop(reason, true),
      terminate: () => void host.then((owner) => owner.stop("closing", false)),
    };
    handles.push(handle);
    return handle;
  };
  return { startOwner, started, handles };
}

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const fn of cleanups.splice(0).reverse()) await fn();
});

describe("ownerErrorRegistry wire fidelity for storage, write, quota, and corruption errors", () => {
  it("rehydrates all 9 storage/write/corruption/quota error classes with exact identity, code, fields, and causes", () => {
    const quotaCause = new StoreQuotaError("origin storage full");
    const cases: ReadonlyArray<{
      readonly error: Error;
      readonly wireClass: new (...args: never[]) => Error;
      readonly code: string;
      readonly name: string;
    }> = [
      {
        error: new WritePathFailedError({ cause: quotaCause }),
        wireClass: WritePathFailedError,
        code: "MINNOW_WRITE_PATH_FAILED",
        name: "WritePathFailedError",
      },
      {
        error: new SpaceFailedError(quotaCause),
        wireClass: WireSpaceFailedError,
        code: "MINNOW_SPACE_FAILED",
        name: "SpaceFailedError",
      },
      {
        error: new StoreQuotaError("quota exceeded"),
        wireClass: WireStoreQuotaError,
        code: "MINNOW_STORE_QUOTA",
        name: "StoreQuotaError",
      },
      {
        error: new SpillQuotaError("spill full"),
        wireClass: WireSpillQuotaError,
        code: "MINNOW_SPILL_QUOTA",
        name: "SpillQuotaError",
      },
      {
        error: new StoreCorruptionError("checksum mismatch"),
        wireClass: WireStoreCorruptionError,
        code: "MINNOW_STORE_CORRUPT",
        name: "StoreCorruptionError",
      },
      {
        error: new LogCorruptionError("bad log chain"),
        wireClass: LogCorruptionError,
        code: "MINNOW_LOG_CORRUPT",
        name: "LogCorruptionError",
      },
      {
        error: new ManifestCorruptionError("bad manifest"),
        wireClass: ManifestCorruptionError,
        code: "MINNOW_MANIFEST_CORRUPT",
        name: "ManifestCorruptionError",
      },
      {
        error: new DurableFormatError("unsupported reader version"),
        wireClass: DurableFormatError,
        code: "MINNOW_FORMAT_UNSUPPORTED",
        name: "DurableFormatError",
      },
      {
        error: new LegacyDataError("indexeddb", "app-db"),
        wireClass: WireLegacyDataError,
        code: "MINNOW_LEGACY_DATA",
        name: "LegacyDataError",
      },
    ];

    for (const entry of cases) {
      const rehydrated = fromWireError(
        structuredClone(toWireError(entry.error)),
        ownerErrorRegistry,
      );
      expect(rehydrated, entry.name).toBeInstanceOf(entry.wireClass);
      expect(rehydrated.name).toBe(entry.name);
      expect((rehydrated as { code?: unknown }).code).toBe(entry.code);
      expect(rehydrated.message).toBe(entry.error.message);
    }

    // Verify nested cause rehydration too (WritePathFailedError -> StoreQuotaError).
    const nested = fromWireError(
      structuredClone(toWireError(new WritePathFailedError({ cause: quotaCause }))),
      ownerErrorRegistry,
    );
    expect(nested).toBeInstanceOf(WritePathFailedError);
    expect(nested.cause).toBeInstanceOf(WireStoreQuotaError);
    expect((nested.cause as { code?: unknown }).code).toBe("MINNOW_STORE_QUOTA");

    // Verify LegacyDataError custom fields survive structured clone.
    const legacy = fromWireError(
      structuredClone(toWireError(new LegacyDataError("opfs", "orders"))),
      ownerErrorRegistry,
    );
    expect(legacy).toBeInstanceOf(WireLegacyDataError);
    expect((legacy as WireLegacyDataError).store).toBe("opfs");
    expect((legacy as WireLegacyDataError).location).toBe("orders");
  });
});

describe("multi-client concurrent read storm during sustained write bursts", () => {
  it("serves concurrent same-client and multi-client reads with zero errors, snapshot consistency, and bounded latency", async () => {
    const backend = new MemoryBackend();
    const owner = await openOwner({ backend, memoryLimitBytes: 128 << 20 });
    cleanups.push(() => owner.close());

    const clients: MinnowDatabaseClient[] = [];
    for (let i = 0; i < 4; i++) {
      const channel = new MessageChannel();
      const protocol = new ProtocolClient();
      owner.server.accept(channel.port2);
      await protocol.connect(channel.port1);
      const db = new MinnowDatabaseClient(protocol, {
        ready: Promise.resolve(),
        close: async () => {
          protocol.close();
          channel.port1.close();
          channel.port2.close();
        },
      });
      clients.push(db);
      cleanups.push(() => db.close());
    }

    const writer = clients[0];
    if (writer === undefined) throw new Error("Missing writer client");
    await writer.execute(
      "CREATE TABLE accounts (id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, bal INTEGER NOT NULL, payload TEXT NOT NULL)",
    );
    await writer.execute("CREATE INDEX accounts_grp_idx ON accounts (grp)");
    // Seed 200 rows split into 2 balanced groups (sum of bal = 0 across every committed pair).
    await writer.execute(
      "INSERT INTO accounts SELECT g, g % 10, CASE WHEN g % 2 = 0 THEN 100 ELSE -100 END, $1 FROM generate_series(1, 200) g",
      ["x".repeat(120)],
    );

    let writing = true;
    let totalReads = 0;
    let maxReadMs = 0;

    // Sustained write burst: balanced atomic transfers + bulk inserts/deletes to drive flushes & merges.
    const writeTask = (async () => {
      for (let round = 0; round < 25; round++) {
        const a = ((round * 2) % 200) + 1;
        const b = a + 1 <= 200 ? a + 1 : 1;
        await writer.transaction(async (tx) => {
          await tx.execute("UPDATE accounts SET bal = bal + 5 WHERE id = $1", [a]);
          await tx.execute("UPDATE accounts SET bal = bal - 5 WHERE id = $1", [b]);
        });
        // Add and delete a burst of rows with indexed payloads to exercise memtables/flushes.
        const base = 1000 + round * 100;
        await writer.execute(
          `INSERT INTO accounts SELECT g, g % 10, 0, $1 FROM generate_series(${String(base)}, ${String(base + 39)}) g`,
          ["p".repeat(200)],
        );
        if (round > 0 && round % 5 === 0) {
          await writer.execute("DELETE FROM accounts WHERE id >= $1 AND id < $2", [
            base - 400,
            base - 200,
          ]);
        }
      }
      writing = false;
    })();

    // Concurrent read storm across all 4 clients (including same-client Promise.all fan-outs!).
    const readTasks = clients.map(async (client, idx) => {
      let lastRowCount = 0;
      while (writing || totalReads < 80) {
        const started = performance.now();
        const [sumRes, pointRes, rangeRes] = await Promise.all([
          client.query("SELECT sum(bal) AS total, count(*) AS cnt FROM accounts"),
          client.query("SELECT id, bal FROM accounts WHERE id = $1", [(idx % 10) + 1]),
          client.query("SELECT count(*) AS n FROM accounts WHERE grp = $1", [idx % 10]),
        ]);
        const elapsed = performance.now() - started;
        if (elapsed > maxReadMs) maxReadMs = elapsed;
        totalReads += 3;
        // Snapshot invariant: every balanced transaction preserves sum(bal) === 0!
        const row = sumRes.rows()[0] as { total: unknown; cnt: unknown };
        expect(Number(row.total)).toBe(0);
        expect(Number(row.cnt)).toBeGreaterThanOrEqual(200);
        expect(pointRes.rows()).toHaveLength(1);
        expect(Number((rangeRes.rows()[0] as { n: unknown }).n)).toBeGreaterThanOrEqual(20);
        lastRowCount = Number(row.cnt);
        if (!writing && totalReads >= 80) break;
      }
      expect(lastRowCount).toBeGreaterThanOrEqual(200);
    });

    await Promise.all([writeTask, ...readTasks]);
    expect(totalReads).toBeGreaterThanOrEqual(80);
    // Bounded read latency: reads should never stall for seconds behind writers.
    expect(maxReadMs).toBeLessThan(5_000);
  });
});

describe("owner self-healing on quota and transient IO failures", () => {
  it("answers reads while a write is refused space, and replaces the owner once there is room so DELETE and later writes succeed", async () => {
    const inner = new MemoryBackend();
    const control: FaultControl = {
      failAppendLog: null,
      failFlushLog: null,
      failPublish: null,
      failWriteData: null,
      oneShotPublish: null,
      oneShotFlushLog: null,
      publishCount: 0,
    };
    const backend = faultableBackend(inner, control);
    const registry = new FakeLockRegistry();
    const owners = makeNativeHosts(registry, backend);
    const db = connectClient({
      database: "selfheal-quota-fg",
      locks: registry.context(),
      openBroker: null,
      startOwner: owners.startOwner,
      context: pageContext,
      announcements: false,
      lifecycleTarget: null,
    });
    cleanups.push(() => db.close());

    await db.ready();
    await db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, body TEXT)");
    await db.execute("INSERT INTO items VALUES (1, 'keep'), (2, 'delete-me')");
    expect(owners.started).toHaveLength(1);

    // The origin is full (docs, storage, "When storage is full"): the refused row is known not to
    // be stored, the owner stays for the reads, and every write names the cause.
    control.failAppendLog = new StoreQuotaError("QuotaExceededError: disk full");
    const refused = () =>
      db.execute("INSERT INTO items VALUES (3, 'too-big')").then(
        () => null,
        (error: unknown) => error,
      );
    const committed = async () => (await db.query("SELECT id FROM items ORDER BY id")).rows();
    for (let k = 0; k < 3; k++) {
      expect(await refused()).toBeInstanceOf(WireStoreQuotaError);
      expect(await committed()).toEqual([{ id: 1 }, { id: 2 }]);
    }
    expect(owners.started).toHaveLength(1);

    // Room again: the owner that stopped writing gives way to one that can, on its own.
    control.failAppendLog = null;
    const firstHandle = owners.handles[0];
    if (firstHandle === undefined) throw new Error("Missing initial owner handle");
    expect(await firstHandle.stopped).toBe("closing");

    await db.execute("DELETE FROM items WHERE id = 2");
    await db.execute("INSERT INTO items VALUES (4, 'recovered')");
    const rows = (await db.query("SELECT id, body FROM items ORDER BY id")).rows();
    expect(rows).toEqual([
      { id: 1, body: "keep" },
      { id: 4, body: "recovered" },
    ]);
    expect(owners.started.length).toBeGreaterThanOrEqual(2);
  });

  it("emits a maintenance diagnostic and automatically recovers after a background flush publish StoreQuotaError", async () => {
    const inner = new MemoryBackend();
    const control: FaultControl = {
      failAppendLog: null,
      failFlushLog: null,
      failPublish: null,
      failWriteData: null,
      oneShotPublish: null,
      oneShotFlushLog: null,
      publishCount: 0,
    };
    const backend = faultableBackend(inner, control);
    const registry = new FakeLockRegistry();
    const owners = makeNativeHosts(registry, backend);
    const diagnostics: Array<{ kind: string; context: string; error: Error }> = [];
    const db = connectClient({
      database: "selfheal-bg-flush",
      locks: registry.context(),
      openBroker: null,
      startOwner: owners.startOwner,
      context: pageContext,
      announcements: false,
      lifecycleTarget: null,
      onOwnerError: (event) => {
        diagnostics.push(event);
      },
    });
    cleanups.push(() => db.close());

    await db.ready();
    await db.execute("CREATE TABLE blobs (id INTEGER PRIMARY KEY, payload TEXT)");
    await db.execute("INSERT INTO blobs VALUES (1, 'seed')");
    const firstStarted = owners.started[0];
    const firstHandle = owners.handles[0];
    if (firstStarted === undefined || firstHandle === undefined)
      throw new Error("Missing initial owner");
    const firstHost = await firstStarted;
    // Trigger a background flush publish failure (one-shot StoreQuotaError) by writing enough rows
    // to freeze a memtable and schedule a background flush.
    control.oneShotPublish = new StoreQuotaError("QuotaExceededError: flush publish full");
    const publishTripped = () => control.oneShotPublish === null;
    const big = "z".repeat(400_000);
    for (let i = 2; i <= 26; i++) {
      try {
        await db.execute("INSERT INTO blobs VALUES ($1, $2)", [i, big]);
      } catch {
        // If the background failure already tripped mid-loop, break and verify recovery.
        break;
      }
      if (publishTripped()) break;
    }
    // Wait for the background failure to step down the first owner automatically (without sending
    // any further writes!). A full origin holds a new owner for QUOTA_RESTART_MS after it was ready.
    const stopReason = await Promise.race([
      firstHandle.stopped,
      new Promise<string>((resolve) =>
        setTimeout(() => resolve("timeout"), QUOTA_RESTART_MS + 2_000),
      ),
    ]);
    expect(stopReason).toBe("closing");
    expect(firstHost.server.steppingDown).toBe("closing");
    // A maintenance diagnostic must have been emitted on the background failure.
    expect(diagnostics.some((d) => d.kind === "maintenance")).toBe(true);

    // Subsequent reads and writes must transparently reconnect to a fresh owner and succeed.
    await db.execute("INSERT INTO blobs VALUES (100, 'after-recovery')");
    const count = Number(
      ((await db.query("SELECT count(*) AS n FROM blobs")).rows()[0] as { n: unknown }).n,
    );
    expect(count).toBeGreaterThanOrEqual(2);
    expect((await db.query("SELECT payload FROM blobs WHERE id = 100")).rows()).toEqual([
      { payload: "after-recovery" },
    ]);
    expect(owners.started.length).toBeGreaterThanOrEqual(2);
  });

  it("automatically recovers after a transient IO error on flushLog without losing prior committed rows", async () => {
    const inner = new MemoryBackend();
    const control: FaultControl = {
      failAppendLog: null,
      failFlushLog: null,
      failPublish: null,
      failWriteData: null,
      oneShotPublish: null,
      oneShotFlushLog: null,
      publishCount: 0,
    };
    const backend = faultableBackend(inner, control);
    const registry = new FakeLockRegistry();
    const owners = makeNativeHosts(registry, backend);
    const db = connectClient({
      database: "selfheal-transient-io",
      locks: registry.context(),
      openBroker: null,
      startOwner: owners.startOwner,
      context: pageContext,
      announcements: false,
      lifecycleTarget: null,
    });
    cleanups.push(() => db.close());

    await db.ready();
    await db.execute("CREATE TABLE log_test (id INTEGER PRIMARY KEY, label TEXT)");
    await db.execute("INSERT INTO log_test VALUES (1, 'durable-before-io-err')");

    // Inject one transient IO error on flushLog.
    control.oneShotFlushLog = new Error("EIO: transient storage error");
    await expect(
      db.execute("INSERT INTO log_test VALUES (2, 'hit-transient-io')"),
    ).rejects.toBeInstanceOf(WritePathFailedError);

    // First owner steps down cleanly.
    const firstHandle = owners.handles[0];
    if (firstHandle === undefined) throw new Error("Missing initial owner handle");
    expect(await firstHandle.stopped).toBe("closing");

    // Next write and read recover transparently via a fresh owner.
    await db.execute("INSERT INTO log_test VALUES (3, 'after-transient-io')");
    const rows = (await db.query("SELECT id, label FROM log_test ORDER BY id")).rows();
    expect(rows.some((r) => (r as { id: number }).id === 1)).toBe(true);
    expect(rows.some((r) => (r as { id: number }).id === 3)).toBe(true);
    expect(owners.started.length).toBeGreaterThanOrEqual(2);
  });

  it("openOwner handles a pre-existing failure at subscription time without TDZ crash and releases its lease", async () => {
    const inner = new MemoryBackend();
    const control: FaultControl = {
      failAppendLog: null,
      failFlushLog: null,
      failPublish: null,
      failWriteData: null,
      oneShotPublish: null,
      oneShotFlushLog: null,
      publishCount: 0,
    };
    const fb = faultableBackend(inner, control);
    let leaseReleased = false;
    const watched: { session: StoreSession | null } = { session: null };
    let capturedPath: Awaited<ReturnType<typeof writeEngine.openWritePath>> | null = null;
    const origOpenWritePath = writeEngine.openWritePath;
    vi.spyOn(writeEngine, "openWritePath").mockImplementation(async (input) => {
      watched.session = input.session;
      const path = await origOpenWritePath(input);
      capturedPath = path;
      return path;
    });
    const origSweep = Reflect.get(MemorySpillService.prototype, "sweep");
    vi.spyOn(MemorySpillService.prototype, "sweep").mockImplementation(async function (
      this: MemorySpillService,
    ) {
      // By spill.sweep(), openResources has already assigned `path = openedPath`, while no
      // failureListener has subscribed yet. Force a real write-path failure here and let the 0 ms
      // scheduleHealthCheck timer fire with failureListeners.size === 0; notifyIfFailed must NOT
      // set notified = true before openOwner subscribes via resources.onFailure().
      if (capturedPath !== null) {
        const path = capturedPath;
        capturedPath = null;
        control.failFlushLog = new Error("EIO: open-window failure");
        await autocommit(path, (s) =>
          s.changeCatalog({
            kind: "createTable",
            table: tableInput("pre_sub_fail", [column("id", INT, false)]),
          }),
        ).catch(() => undefined);
        expect(path.failure).toBeInstanceOf(WritePathFailedError);
        await new Promise((resolve) => setTimeout(resolve, 15));
      }
      return origSweep.call(this);
    });

    const backend: StorageBackend = {
      fence: fb.fence,
      async acquire() {
        const lease = await fb.acquire();
        const origRelease = lease.release.bind(lease);
        lease.release = async () => {
          leaseReleased = true;
          return origRelease();
        };
        return lease;
      },
      open: (lease) => fb.open(lease),
      scratch: (lease) => fb.scratch(lease),
    };

    try {
      const owner = await openOwner({ backend, memoryLimitBytes: 64 << 20 });
      // Also verify watchSession caches non-mutating method bindings (no per-access closure).
      expect(watched.session).not.toBeNull();
      if (watched.session !== null) {
        expect(Reflect.get(watched.session, "readData")).toBe(
          Reflect.get(watched.session, "readData"),
        );
      }
      // Pre-existing failure must have been delivered on subscription without ReferenceError,
      // triggering automatic close() and releasing the owner lease.
      const isReleased = () => leaseReleased;
      const deadline = Date.now() + 2000;
      while (!isReleased() && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      expect(leaseReleased).toBe(true);
      await owner.close();
    } finally {
      vi.restoreAllMocks();
    }
  });
});
