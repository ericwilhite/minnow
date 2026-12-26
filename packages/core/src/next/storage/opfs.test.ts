/**
 * The OPFS backend's own code (opfs.ts) in Node: the storage kit (conformance + the physical
 * crash sweep, two wrong-store mutants included by the kit) over simulated sync handles, quota
 * mapping, epochs, and the Web Locks adapter. Real browsers run it in
 * browser-tests/next-storage.spec.ts.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { runStorageKit } from "./kit.js";
import {
  LOG_HEADER_SLOT_BYTES,
  OwnerUnresponsiveError,
  OwnershipLostError,
  StoreCorruptionError,
  StoreLockedError,
  StoreQuotaError,
  type StorageBackend,
  type SyncFile,
} from "./contract.js";
import {
  EPOCH_SLOT_BYTES,
  OPFS_TRANSIENT_RETRY_DELAYS_MS,
  createOpfsBackend,
  encodeEpochSlot,
  type OpfsDirectoryLike,
} from "./opfs.js";
import { createIndexedDbBackend } from "./indexeddb.js";
import { SimDisk, SimLocks, SimulatedCrash } from "./sim-disk.js";
import { simIndexedDb } from "./sim-idb.js";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import {
  DURABLE_FORMATS,
  DURABLE_READER_VERSION,
  DURABLE_WRITER_VERSION,
} from "../durable-format.js";
import { quotaRefusal } from "../storage-errors.js";
import { xxHash32 } from "../hash/xxhash32.js";
import {
  EMPTY_IDENTITY,
  encodeOwnerIdentity,
  identityFromNames,
  identityOwnerName,
} from "./owner-identity.js";
import { encodeRootSlot } from "./root-slot.js";
import { webLocks, type WebLockManager } from "../web-locks.js";

/** An OPFS directory whose files are the simulated disk's (exclusive opens, crash model). */
function simDirectory(
  disk: SimDisk,
  wrap: (name: string, file: SyncFile) => SyncFile = (_, file) => file,
): OpfsDirectoryLike {
  return {
    getFileHandle: async (name) => ({
      createSyncAccessHandle: async () => wrap(name, disk.open(name, true)),
    }),
  };
}

const backendOver = (disk: SimDisk) =>
  createOpfsBackend({ directory: simDirectory(disk), name: "db", locks: new SimLocks() });

describe("OPFS backend over simulated handles", () => {
  it("passes the storage kit (conformance + physical durability sweep)", async () => {
    await runStorageKit(backendOver);
  });

  it("passes the kit with WebKit's busy error name", async () => {
    // WebKit reports a contended handle as InvalidStateError (bug 326135).
    const webkitDirectory = (disk: SimDisk): OpfsDirectoryLike => ({
      getFileHandle: async (name) => ({
        createSyncAccessHandle: async () => {
          try {
            return disk.open(name, true);
          } catch (error) {
            // A DOMException's name is read-only: WebKit throws its own.
            if (error instanceof Error && error.name === "NoModificationAllowedError")
              throw new DOMException(error.message, "InvalidStateError");
            throw error;
          }
        },
      }),
    });
    await runStorageKit((disk) =>
      createOpfsBackend({ directory: webkitDirectory(disk), name: "db", locks: new SimLocks() }),
    );
  });

  it("increases the epoch across acquisitions, and refuses a fenced owner's scratch", async () => {
    const disk = new SimDisk();
    const backend = backendOver(disk);
    const first = await backend.acquire();
    await first.release();
    const second = await backend.acquire({ steal: true });
    expect(second.epoch).toBe(first.epoch + 1);
    const scratch = backend.scratch(second);
    if (scratch === null) throw new Error("no scratch");
    await scratch.write(0, new Uint8Array([1, 2]));
    const third = await backend.acquire({ steal: true, timeoutMs: 2_000 });
    expect(third.epoch).toBe(second.epoch + 1);
    await expect(scratch.write(0, new Uint8Array([3]))).rejects.toThrow(OwnershipLostError);
    await third.release();
  });

  it("maps space refused as late as a flush, and calls a root it may have stored unknown", async () => {
    const disk = new SimDisk();
    let late: string | null = null;
    const backend = createOpfsBackend({
      name: "db",
      locks: new SimLocks(),
      directory: simDirectory(disk, (name, file) => ({
        read: (buffer, options) => file.read(buffer, options),
        write: (buffer, options) => file.write(buffer, options),
        truncate: (size) => {
          file.truncate(size);
        },
        getSize: () => file.getSize(),
        flush: () => {
          if (late !== null && name.startsWith(late))
            throw Object.assign(new Error("no room"), { name: "QuotaExceededError" });
          file.flush();
        },
        close: () => {
          file.close();
        },
      })),
    });
    const lease = await backend.acquire();
    const session = await backend.open(lease);
    await session.resetLog();
    await session.publish(new Uint8Array([1]));
    await session.appendLog(new Uint8Array(10));
    late = "log";
    await expect(session.flushLog()).rejects.toThrow(StoreQuotaError);
    // Before the root's own slot is written: refused, the old root stays.
    late = "data";
    await expect(session.publish(new Uint8Array([2]))).rejects.toThrow(StoreQuotaError);
    late = null;
    expect(await session.readRoot()).toEqual(new Uint8Array([1]));
    // After it: a reopen may find the new root, so no error may say that it was not stored.
    late = "root";
    const error = await session.publish(new Uint8Array([3])).then(
      () => null,
      (thrown: unknown) => thrown,
    );
    expect(error).toBeInstanceOf(Error);
    expect(quotaRefusal(error)).toBeNull();
    late = null;
    expect(await session.readRoot()).toEqual(new Uint8Array([3]));
    await session.close();
    await lease.release();
  });

  it("maps quota signals to StoreQuotaError by name, and a closed handle's error after loss", async () => {
    const failing = (name: string) => () => {
      const error = new Error(name);
      error.name = name;
      throw error;
    };
    const disk = new SimDisk();
    let mode: string | null = null;
    /** A count the handle reports instead of what it wrote (it writes half). */
    let reported: number | null = null;
    const backend = createOpfsBackend({
      name: "db",
      locks: new SimLocks(),
      directory: simDirectory(disk, (name, file) =>
        name === "data"
          ? {
              read: (buffer, options) => file.read(buffer, options),
              write: (buffer, options) => {
                if (mode !== null) return failing(mode)();
                if (reported === null) return file.write(buffer, options);
                file.write(buffer.subarray(0, buffer.length >>> 1), options);
                return reported;
              },
              truncate: (size) =>
                mode === "QuotaExceededError" ? failing(mode)() : file.truncate(size),
              getSize: () => file.getSize(),
              flush: () => file.flush(),
              close: () => file.close(),
            }
          : file,
      ),
    });
    const lease = await backend.acquire();
    const session = await backend.open(lease);
    mode = "QuotaExceededError";
    await expect(session.writeData(0, new Uint8Array(1))).rejects.toThrow(StoreQuotaError);
    mode = "InvalidStateError";
    await expect(session.writeData(0, new Uint8Array(1))).rejects.toThrow(StoreQuotaError);
    mode = "NotReadableError";
    await expect(session.writeData(0, new Uint8Array(1))).rejects.toThrow("NotReadableError");
    // Chromium reports a write the quota cut short with a count (2^32 − 8), not an exception.
    for (const count of [2 ** 32 - 8, 2048, 0]) {
      mode = null;
      reported = count;
      await expect(session.writeData(0, new Uint8Array(4096))).rejects.toThrow(StoreQuotaError);
    }
    reported = null;
    await session.writeData(0, new Uint8Array(4096));
    await lease.release();
    mode = "InvalidStateError";
    await expect(session.writeData(0, new Uint8Array(1))).rejects.toThrow(OwnershipLostError);
  });
});

/** The Web Locks API as the platform defines it: FIFO, steal rejects the holder with AbortError. */
function fakeNavigatorLocks(): WebLockManager {
  const queues = new Map<string, Array<() => void>>();
  const holders = new Map<string, { reject: (error: Error) => void } | null>();
  return {
    request(name, options, callback) {
      return new Promise<unknown>((resolve, reject) => {
        const run = () => {
          const holder = { reject };
          holders.set(name, holder);
          void Promise.resolve(callback(null)).then((value) => {
            if (holders.get(name) !== holder) return;
            holders.set(name, null);
            queues.get(name)?.shift()?.();
            resolve(value);
          }, reject);
        };
        if (options.steal === true) {
          const error = new Error("stolen");
          error.name = "AbortError";
          holders.get(name)?.reject(error);
          run();
          return;
        }
        if (holders.get(name) == null) {
          run();
          return;
        }
        const queue = queues.get(name) ?? [];
        queues.set(name, queue);
        queue.push(run);
        options.signal?.addEventListener("abort", () => {
          queue.splice(queue.indexOf(run), 1);
          const error = new Error("aborted");
          error.name = "AbortError";
          reject(error);
        });
      });
    },
  };
}

describe("Web Locks adapter", () => {
  it("holds until release, queues, cancels a wait, and reports a steal as lost", async () => {
    const locks = webLocks(fakeNavigatorLocks());
    const first = await locks.request("db", {});
    const cancel = new AbortController();
    const waiting = locks.request("db", { signal: cancel.signal });
    cancel.abort();
    await expect(waiting).rejects.toThrow("aborted");
    const queued = locks.request("db", {});
    first.release();
    const second = await queued;
    expect(second.lost.aborted).toBe(false);
    const thief = await locks.request("db", { steal: true });
    await Promise.resolve();
    await Promise.resolve();
    expect(second.lost.aborted).toBe(true);
    expect(thief.lost.aborted).toBe(false);
    thief.release();
  });
});

describe("backends created without locks", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });
  const backends: ReadonlyArray<readonly [string, () => StorageBackend]> = [
    ["opfs", () => createOpfsBackend({ directory: simDirectory(new SimDisk()), name: "db" })],
    [
      "indexeddb",
      () => createIndexedDbBackend({ database: () => simIndexedDb(new SimDisk()), name: "db" }),
    ],
  ];

  it.each(backends)("%s takes the context's navigator.locks", async (_, create) => {
    const locks = fakeNavigatorLocks();
    const held: string[] = [];
    vi.stubGlobal("navigator", {
      locks: {
        request: (...args: Parameters<WebLockManager["request"]>) => {
          held.push(args[0]);
          return locks.request(...args);
        },
      },
    });
    const lease = await create().acquire();
    expect(held.some((name) => name.startsWith("minnow-owner:"))).toBe(true);
    await lease.release();
  });

  it.each(backends)("%s refuses a context that has no locks", (kind, create) => {
    vi.stubGlobal("navigator", {});
    expect(create).toThrow(`Persistent ${kind} storage requires Web Locks`);
  });
});

/** Each probe of review B1-p2b (9ae988c), kept as a test. */
describe("review B1-p2b: acquisition cleanup and the epoch counter", () => {
  const named = (name: string) => Object.assign(new Error(name), { name });
  /** Wraps one file's handle; `fail` decides whether its writes throw `QuotaExceededError`. */
  const failingEpoch = (disk: SimDisk, fail: () => boolean, closeThrows = false) =>
    createOpfsBackend({
      name: "db",
      locks: new SimLocks(),
      directory: simDirectory(disk, (name, file) =>
        name === "epoch"
          ? {
              read: (buffer, options) => file.read(buffer, options),
              write: (buffer, options) => {
                if (fail()) throw named("QuotaExceededError");
                return file.write(buffer, options);
              },
              truncate: (size) => file.truncate(size),
              getSize: () => file.getSize(),
              flush: () => file.flush(),
              close: () => {
                file.close();
                if (closeThrows) throw named("InvalidStateError");
              },
            }
          : file,
      ),
    });
  const openHandles = (disk: SimDisk) =>
    [...disk.files.values()].reduce((count, state) => count + state.handles.size, 0);

  it("1: an epoch write refused for quota is StoreQuotaError, leaks no handle, and a retry works", async () => {
    const disk = new SimDisk();
    let full = true;
    const backend = failingEpoch(disk, () => full, true);
    await expect(backend.acquire({ timeoutMs: 200 })).rejects.toThrow(StoreQuotaError);
    expect(openHandles(disk)).toBe(0);
    full = false;
    const lease = await backend.acquire({ timeoutMs: 200 });
    expect(lease.epoch).toBe(1);
    await lease.release();
  });

  it("2: an epoch handed to an owner never repeats after a power loss (every seed)", async () => {
    for (let seed = 1; seed <= 40; seed++) {
      const disk = new SimDisk({ seed });
      const first = await backendOver(disk).acquire();
      disk.powerLoss();
      const second = await backendOver(disk).acquire();
      expect(second.epoch, `seed ${String(seed)}`).toBeGreaterThan(first.epoch);
      await second.release();
    }
  });

  it("2: a crash at any step of acquisition never repeats an epoch an owner held", async () => {
    const run = async (disk: SimDisk, held: number[]) => {
      for (let round = 0; round < 4; round++) {
        const lease = await backendOver(disk).acquire();
        held.push(lease.epoch);
        await lease.release();
      }
    };
    const clean = new SimDisk();
    await run(clean, []);
    for (let step = 0; step <= clean.steps; step++)
      for (let seed = 1; seed <= 8; seed++) {
        const disk = new SimDisk({ crashAtStep: step, seed: seed * 977 + step });
        const held: number[] = [];
        try {
          await run(disk, held);
          disk.powerLoss();
        } catch (error) {
          if (!(error instanceof SimulatedCrash)) throw error;
        }
        const next = await backendOver(disk).acquire();
        expect(next.epoch, `step ${String(step)} seed ${String(seed)}`).toBeGreaterThan(
          Math.max(0, ...held),
        );
        await next.release();
      }
  });

  it("2: refuses an exhausted counter and a malformed one in a used store; a short read is no reset", async () => {
    const exhausted = new SimDisk();
    const epochFile = exhausted.open("epoch", true);
    epochFile.write(encodeEpochSlot(Number.MAX_SAFE_INTEGER), { at: 0 });
    epochFile.close();
    await expect(backendOver(exhausted).acquire({ timeoutMs: 200 })).rejects.toThrow(/exhausted/u);

    const malformed = new SimDisk();
    const used = await backendOver(malformed).acquire();
    await used.release();
    const garbage = malformed.open("data", true);
    garbage.write(new Uint8Array([1]), { at: 0 });
    garbage.close();
    const file = malformed.open("epoch", true);
    file.write(new Uint8Array(EPOCH_SLOT_BYTES + 16).fill(0x5a), { at: 0 });
    file.close();
    await expect(backendOver(malformed).acquire({ timeoutMs: 200 })).rejects.toThrow(
      StoreCorruptionError,
    );

    // A handle that returns at most three bytes per read still reads the whole counter.
    const short = new SimDisk();
    const trickle = () =>
      createOpfsBackend({
        name: "db",
        locks: new SimLocks(),
        directory: simDirectory(short, (_name, handle) => ({
          read: (buffer, options) => handle.read(buffer.subarray(0, 3), options),
          write: (buffer, options) => handle.write(buffer, options),
          truncate: (size) => handle.truncate(size),
          getSize: () => handle.getSize(),
          flush: () => handle.flush(),
          close: () => handle.close(),
        })),
      });
    for (let expected = 1; expected <= 4; expected++) {
      const lease = await trickle().acquire();
      expect(lease.epoch).toBe(expected);
      await lease.release();
    }
  });
});

describe("OPFS StoreLockedError vs OwnerUnresponsiveError", () => {
  it("throws StoreLockedError when no Minnow lock is held but a file handle stays busy past timeout", async () => {
    const disk = new SimDisk();
    const locks = new SimLocks();
    const backend = createOpfsBackend({
      name: "locked-app",
      locks,
      directory: simDirectory(disk),
    });
    // Initialize the store once, then simulate an orphan OS/browser file lock on `data`
    // while NO Minnow Web Lock is held.
    const initial = await backend.acquire();
    await initial.release();
    const orphanHandle = disk.open("data", true);
    try {
      let caught: unknown;
      try {
        await backend.acquire({ timeoutMs: 35 });
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(StoreLockedError);
      expect(caught).toMatchObject({
        name: "StoreLockedError",
        code: "MINNOW_STORE_LOCKED",
        storeName: "locked-app",
        waitedMs: 35,
      });
      expect((caught as Error).cause).toMatchObject({ name: "NoModificationAllowedError" });
      expect(await locks.query()).toEqual([]);
    } finally {
      orphanHandle.close();
    }
    // Once the orphan handle closes, acquisition succeeds again.
    const recovered = await backend.acquire({ timeoutMs: 200 });
    expect(recovered.epoch).toBe(initial.epoch + 1);
    await recovered.release();
  });

  it("throws StoreLockedError when epoch itself is browser-locked with no Minnow lock held", async () => {
    const disk = new SimDisk();
    const locks = new SimLocks();
    const backend = createOpfsBackend({
      name: "locked-epoch",
      locks,
      directory: simDirectory(disk),
    });
    const initial = await backend.acquire();
    await initial.release();
    const orphanEpoch = disk.open("epoch", true);
    try {
      let caught: unknown;
      try {
        await backend.acquire({ timeoutMs: 35 });
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(StoreLockedError);
      expect(caught).toMatchObject({
        code: "MINNOW_STORE_LOCKED",
        storeName: "locked-epoch",
        waitedMs: 35,
      });
      expect(await locks.query()).toEqual([]);
    } finally {
      orphanEpoch.close();
    }
  });

  it("still throws OwnerUnresponsiveError when a live peer owner holds the lock", async () => {
    const disk = new SimDisk();
    const locks = new SimLocks();
    const backend = createOpfsBackend({
      name: "contended-app",
      locks,
      directory: simDirectory(disk),
    });
    const live = await backend.acquire();
    try {
      await expect(backend.acquire({ timeoutMs: 35 })).rejects.toThrow(OwnerUnresponsiveError);
    } finally {
      await live.release();
    }
  });

  it("pre-allocates epoch to 2 * EPOCH_SLOT_BYTES at initial creation so reopens near quota never grow it", async () => {
    const disk = new SimDisk();
    const locks = new SimLocks();
    let forbidGrowth = false;
    const backend = createOpfsBackend({
      name: "prealloc-epoch",
      locks,
      directory: simDirectory(disk, (name, file) =>
        name === "epoch"
          ? {
              read: (buffer, options) => file.read(buffer, options),
              write: (buffer, options) => {
                if (forbidGrowth && options.at + buffer.length > file.getSize())
                  throw Object.assign(new Error("QuotaExceededError"), {
                    name: "QuotaExceededError",
                  });
                return file.write(buffer, options);
              },
              truncate: (size) => {
                if (forbidGrowth && size > file.getSize())
                  throw Object.assign(new Error("QuotaExceededError"), {
                    name: "QuotaExceededError",
                  });
                file.truncate(size);
              },
              getSize: () => file.getSize(),
              flush: () => file.flush(),
              close: () => file.close(),
            }
          : file,
      ),
    });
    const first = await backend.acquire();
    await first.release();
    expect(disk.files.get("epoch")?.durable.length).toBe(2 * EPOCH_SLOT_BYTES);

    // Near-quota reopen: any attempt to grow `epoch` throws QuotaExceededError; overwrite succeeds.
    forbidGrowth = true;
    const second = await backend.acquire();
    expect(second.epoch).toBe(first.epoch + 1);
    await second.release();
  });
});

describe("OPFS acquisition I/O (mobile flash: every platform call is a round trip)", () => {
  /**
   * A database directory over the OPFS shim (Blob snapshots, `NotFoundError`, exclusive sync
   * handles) that counts `getFile` snapshots and how many `createSyncAccessHandle` calls are in
   * flight at once, and can fail chosen opens.
   */
  const instrumented = async (fail: (name: string) => Error | null = () => null) => {
    const shim = new MemoryOpfs();
    const namespace = await shim.root.getDirectoryHandle("minnow-core", { create: true });
    const dir = await namespace.getDirectoryHandle("db", { create: true });
    const stats = { getFile: 0, inFlight: 0, maxInFlight: 0 };
    const directory: OpfsDirectoryLike = {
      keys: () => (dir as unknown as { keys(): AsyncIterableIterator<string> }).keys(),
      getFileHandle: async (name, options) => {
        const handle = await dir.getFileHandle(name, options);
        return {
          getFile: async () => {
            stats.getFile++;
            return handle.getFile();
          },
          createSyncAccessHandle: async () => {
            stats.inFlight++;
            stats.maxInFlight = Math.max(stats.maxInFlight, stats.inFlight);
            try {
              // A platform round trip: every sibling open started meanwhile overlaps this one.
              await new Promise<void>((resolve) => {
                setTimeout(resolve, 1);
              });
              const failure = fail(name);
              if (failure !== null) throw failure;
              return await handle.createSyncAccessHandle();
            } finally {
              stats.inFlight--;
            }
          },
        };
      },
    };
    const backend = createOpfsBackend({ directory, name: "db", locks: new SimLocks() });
    return { backend, stats };
  };

  it("reopens with one Blob snapshot per checked file and the sync handles opened together", async () => {
    const { backend, stats } = await instrumented();
    const first = await backend.acquire();
    await first.release();
    stats.getFile = 0;
    stats.maxInFlight = 0;
    const second = await backend.acquire();
    expect(second.epoch).toBe(first.epoch + 1);
    // root-0, root-1, log, epoch and data, each read once: one pre-fence inspection, not two
    // (which also re-read epoch and every unused-check file: 18 snapshots).
    expect(stats.getFile).toBe(5);
    // All nine existing files' handles in flight together, not one after another.
    expect(stats.maxInFlight).toBe(9);
    await second.release();
  });

  it("retries WebKit's transient UnknownError while opening handles, and propagates a persistent one", async () => {
    let failures = 0;
    const { backend } = await instrumented((name) => {
      if (name !== "data" || failures === 0) return null;
      failures--;
      return Object.assign(new Error("The operation failed for an unknown transient reason"), {
        name: "UnknownError",
      });
    });
    const first = await backend.acquire({ timeoutMs: 2_000 });
    await first.release();
    // Two transient failures on an existing store: both retried, every handle closed between.
    failures = 2;
    const second = await backend.acquire({ timeoutMs: 2_000 });
    expect(second.epoch).toBe(first.epoch + 1);
    expect(failures).toBe(0);
    await second.release();
    // Past the retry budget the error propagates, and a leaked handle would block the next open.
    failures = OPFS_TRANSIENT_RETRY_DELAYS_MS.length + 1;
    await expect(backend.acquire({ timeoutMs: 2_000 })).rejects.toThrow("unknown transient");
    failures = 0;
    const third = await backend.acquire({ timeoutMs: 200 });
    expect(third.epoch).toBe(second.epoch + 1);
    await third.release();
  });

  it("a failed open closes every handle that opened beside it, and throws the first in file order", async () => {
    let failing: ReadonlySet<string> = new Set();
    const { backend } = await instrumented((name) =>
      failing.has(name) ? new Error(`open ${name} failed`) : null,
    );
    // Fresh store: the missing files' creation fails part-way.
    failing = new Set(["spill-meta"]);
    await expect(backend.acquire({ timeoutMs: 200 })).rejects.toThrow("open spill-meta failed");
    failing = new Set();
    const first = await backend.acquire({ timeoutMs: 200 });
    await first.release();
    // Existing store: two opens fail; the one a sequential open meets first is the one thrown.
    failing = new Set(["space-meta", "data"]);
    await expect(backend.acquire({ timeoutMs: 200 })).rejects.toThrow("open data failed");
    failing = new Set();
    // A leaked handle would keep its file busy until this short timeout.
    const second = await backend.acquire({ timeoutMs: 200 });
    expect(second.epoch).toBeGreaterThan(first.epoch);
    await second.release();
  });
});

/**
 * A newer Minnow may add files to a store's directory. A build that meets one must refuse the
 * store as a newer format (`MINNOW_FORMAT_UNSUPPORTED`), not as damage, so the precedence is:
 * 0.x data, then another version's format in `root-0`/`root-1`/`log`/`epoch`, then entries this
 * build does not know. Each case runs pre-lock (the Blob preflight sees the change) and in-lock
 * (a newer build changes the store after the preflight passed, before the owner lock is granted:
 * only the checks under the handles see it), and neither writes nor creates anything.
 */
describe("OPFS refusal precedence: 0.x data, then another version's format, then unknown entries", () => {
  type Future = "root-0" | "root-1" | "log" | "epoch";
  const FUTURES: readonly Future[] = ["root-0", "root-1", "log", "epoch"];

  /** A checksummed 52-byte MNLH header (format/log-frame.ts layout; storage may not import it). */
  function logHeader(version: number): Uint8Array {
    const bytes = new Uint8Array(52),
      view = new DataView(bytes.buffer);
    view.setUint32(0, DURABLE_FORMATS.logHeader.magic, true);
    view.setUint32(4, version, true);
    view.setUint32(8, 7, true); // salt
    view.setUint32(12, 1, true); // generation
    view.setUint32(28, 7, true); // acknowledgement chain
    view.setUint32(40, 1, true); // root sequence
    view.setUint32(48, xxHash32(bytes, 0, 0, 48), true);
    return bytes;
  }

  /** The checksum-valid bytes of `file` as a newer writer would leave them. */
  function future(file: Future): Uint8Array {
    if (file === "log") {
      return logHeader(2); // MNLH version 2
    }
    if (file === "epoch") {
      const bytes = new Uint8Array(2 * EPOCH_SLOT_BYTES);
      bytes.set(
        encodeOwnerIdentity({
          epoch: 9,
          generation: 9,
          reader: DURABLE_READER_VERSION + 1,
          writer: DURABLE_WRITER_VERSION,
        }),
      );
      return bytes;
    }
    const bytes = encodeRootSlot(5, new Uint8Array(32)),
      view = new DataView(bytes.buffer);
    view.setUint32(16, DURABLE_READER_VERSION + 1, true); // minimum reader
    view.setUint32(bytes.length - 4, xxHash32(bytes, 0, 0, bytes.length - 4), true);
    return bytes;
  }

  /** A store this build wrote and released: all nine native files. */
  async function currentStore(): Promise<MemoryOpfs> {
    const shim = new MemoryOpfs();
    const lease = await createOpfsBackend({
      name: "db",
      directory: shim.root,
      locks: new SimLocks(),
    }).acquire();
    await lease.release();
    return shim;
  }

  async function image(shim: MemoryOpfs): Promise<Map<string, Uint8Array | undefined>> {
    const files = new Map<string, Uint8Array | undefined>();
    for await (const name of shim.root.keys()) files.set(name, shim.readFileBytes(name));
    return files;
  }

  /**
   * Applies `change` to `shim` (before acquiring, or once the preflight passed and the owner
   * lock is requested), acquires, and returns the refusal after checking that the acquisition
   * wrote and created nothing.
   */
  async function refusal(
    shim: MemoryOpfs,
    change: () => Promise<void>,
    inLock: boolean,
  ): Promise<unknown> {
    let writes = 0;
    let before: Map<string, Uint8Array | undefined> | undefined;
    const changed = async () => {
      await change();
      before = await image(shim);
      shim.setWriteFault(() => {
        writes++;
      });
    };
    if (!inLock) await changed();
    const locks = new SimLocks();
    let ownerLocks = 0;
    let failure: unknown;
    try {
      const lease = await createOpfsBackend({
        name: "db",
        directory: shim.root,
        locks: {
          request: async (...args: Parameters<SimLocks["request"]>) => {
            if (args[0].startsWith("minnow-owner:") && ownerLocks++ === 0 && inLock)
              await changed();
            return locks.request(...args);
          },
        },
      }).acquire({ timeoutMs: 500 });
      await lease.release();
    } catch (error) {
      failure = error;
    } finally {
      shim.setWriteFault(null);
    }
    expect(failure, "the store was refused").toBeInstanceOf(Error);
    // Pre-lock refusals never take the owner lock; in-lock ones met the change under it.
    expect(ownerLocks).toBe(inLock ? 1 : 0);
    expect(writes).toBe(0);
    expect(await image(shim)).toEqual(before);
    return failure;
  }

  for (const inLock of [false, true]) {
    const where = inLock ? "in-lock" : "pre-lock";

    it(`${where}: 0.x data outranks a newer format and unknown entries, wherever it is listed`, async () => {
      for (const file of FUTURES) {
        const shim = await currentStore();
        const failure = await refusal(
          shim,
          async () => {
            shim.writeFileBytes(file, future(file));
            shim.writeFileBytes("journal-v2", new Uint8Array([1])); // Listed before the marker.
            shim.writeFileBytes("format.json", new Uint8Array([123]));
          },
          inLock,
        );
        expect(failure, file).toMatchObject({
          name: "LegacyDataError",
          code: "MINNOW_LEGACY_DATA",
        });
      }
    });

    it(`${where}: a newer format outranks entries this build does not know`, async () => {
      for (const file of FUTURES)
        for (const extra of ["file", "directory"] as const) {
          const shim = await currentStore();
          const failure = await refusal(
            shim,
            async () => {
              shim.writeFileBytes(file, future(file));
              // Not an "upgrade-" name: those were 0.x's.
              if (extra === "file") shim.writeFileBytes("journal-v2", new Uint8Array([1, 2, 3]));
              else await shim.root.getDirectoryHandle("journal", { create: true });
            },
            inLock,
          );
          expect(failure, `${file} beside an unknown ${extra}`).toMatchObject({
            name: "DurableFormatError",
            code: "MINNOW_FORMAT_UNSUPPORTED",
          });
        }
    });

    it(`${where}: a newer format anywhere outranks damage the preflight met first`, async () => {
      // `log` is checked before `epoch`, and epoch slot 0 before slot 1.
      const header = logHeader(DURABLE_FORMATS.logHeader.version);
      const damagedLog = new Uint8Array(2 * LOG_HEADER_SLOT_BYTES);
      for (const slot of [0, 1]) {
        damagedLog.set(header, slot * LOG_HEADER_SLOT_BYTES);
        damagedLog[slot * LOG_HEADER_SLOT_BYTES + 60] = 1; // Nonzero reserved padding.
      }
      const malformed = encodeOwnerIdentity({
        epoch: 3,
        generation: 3,
        reader: DURABLE_READER_VERSION,
        writer: DURABLE_WRITER_VERSION,
      });
      new DataView(malformed.buffer).setUint32(16, 1, true); // generation 1 < epoch 3
      new DataView(malformed.buffer).setUint32(36, xxHash32(malformed, 0, 0, 36), true);
      const epochs = future("epoch");
      epochs.copyWithin(EPOCH_SLOT_BYTES, 0, EPOCH_SLOT_BYTES); // The newer identity in slot 1.
      epochs.fill(0, 0, EPOCH_SLOT_BYTES);
      epochs.set(malformed);
      for (const damage of ["log", "epoch slot 0"] as const) {
        const shim = await currentStore();
        const failure = await refusal(
          shim,
          async () => {
            if (damage === "log") {
              shim.writeFileBytes("log", damagedLog);
              shim.writeFileBytes("epoch", future("epoch"));
            } else shim.writeFileBytes("epoch", epochs);
          },
          inLock,
        );
        expect(failure, damage).toMatchObject({ code: "MINNOW_FORMAT_UNSUPPORTED" });
      }
    });

    it(`${where}: an unknown entry in a store of this version is corruption`, async () => {
      for (const extra of ["file", "directory", "native name directory"] as const) {
        const shim = await currentStore();
        const failure = await refusal(
          shim,
          async () => {
            if (extra === "file") shim.writeFileBytes("journal-v2", new Uint8Array([1]));
            else if (extra === "directory")
              await shim.root.getDirectoryHandle("journal", { create: true });
            else {
              await shim.root.removeEntry("spill-meta");
              await shim.root.getDirectoryHandle("spill-meta", { create: true });
            }
          },
          inLock,
        );
        expect(failure, extra).toMatchObject({
          name: "StoreCorruptionError",
          code: "MINNOW_STORE_CORRUPT",
        });
      }
    });
  }

  it("ignores the uninitialized EMPTY_IDENTITY sentinel lock during fresh-DB acquisition races", async () => {
    const emptyLock = identityOwnerName("fresh", EMPTY_IDENTITY);
    expect(identityFromNames("fresh", [emptyLock])).toEqual(EMPTY_IDENTITY);

    // Two tabs racing to acquire a brand-new OPFS directory: the first holds the EMPTY_IDENTITY
    // lock and an exclusive sync handle on the just-created epoch file before writing its first
    // identity; the second hits the busy path, inspects held lock names via identityFromNames,
    // and must wait/timeout with OwnerUnresponsiveError rather than throwing DurableFormatError.
    const shim = new MemoryOpfs();
    const locks = new SimLocks();
    const held = await locks.request(emptyLock, {});
    const epochHandle = await (
      await shim.root.getFileHandle("epoch", { create: true })
    ).createSyncAccessHandle();
    try {
      const waiter = createOpfsBackend({
        name: "fresh",
        directory: shim.root,
        locks,
      }).acquire({ timeoutMs: 120 });
      await expect(waiter).rejects.toThrow(OwnerUnresponsiveError);
    } finally {
      epochHandle.close();
      held.release();
    }
    const acquired = await createOpfsBackend({
      name: "fresh",
      directory: shim.root,
      locks,
    }).acquire({ timeoutMs: 250 });
    await acquired.release();
  });

  it("reports DurableFormatError when a newer build currently holds the OPFS store open beside an unknown 10th file", async () => {
    const shim = await currentStore();
    const locks = new SimLocks();
    // Simulate a newer build holding the owner lock, a sync handle on epoch, and a 10th file.
    const futureIdentity = {
      epoch: 2,
      generation: 2,
      reader: DURABLE_READER_VERSION + 1,
      writer: DURABLE_WRITER_VERSION + 1,
    };
    const ownerLock = await locks.request(identityOwnerName("db", futureIdentity), {});
    const epochHandle = await (await shim.root.getFileHandle("epoch")).createSyncAccessHandle();
    shim.writeFileBytes("journal-v2", new Uint8Array([1, 2, 3]));
    const before = await image(shim);
    try {
      await expect(
        createOpfsBackend({
          name: "db",
          directory: shim.root,
          locks,
        }).acquire({ timeoutMs: 200 }),
      ).rejects.toMatchObject({
        name: "DurableFormatError",
        code: "MINNOW_FORMAT_UNSUPPORTED",
      });
      expect(await image(shim)).toEqual(before);
    } finally {
      epochHandle.close();
      ownerLock.release();
    }
  });

  it("in-lock: a newer format in one slot outranks a zero-progress read of its sibling, in both slot orders", async () => {
    // A handle that makes no progress inside one slot's bytes: `read` returns 0 there. The
    // simulated directory has no `getFile`, so the pre-lock Blob checks pass the files through
    // ("raw") and only the in-lock handle checks see them.
    const stalled = (disk: SimDisk, file: string, from: number, to: number) =>
      createOpfsBackend({
        name: "db",
        locks: new SimLocks(),
        directory: simDirectory(disk, (name, handle) =>
          name !== file
            ? handle
            : {
                read: (buffer, options) => {
                  const at = options.at;
                  return at >= from && at < to ? 0 : handle.read(buffer, options);
                },
                write: (buffer, options) => handle.write(buffer, options),
                truncate: (size) => handle.truncate(size),
                getSize: () => handle.getSize(),
                flush: () => handle.flush(),
                close: () => handle.close(),
              },
        ),
      });
    const used = async (): Promise<SimDisk> => {
      const disk = new SimDisk();
      await (await backendOver(disk).acquire()).release();
      return disk;
    };
    const write = (disk: SimDisk, name: string, bytes: Uint8Array) => {
      const file = disk.open(name, true);
      file.truncate(0);
      file.write(bytes, { at: 0 });
      file.close();
    };
    const current = logHeader(DURABLE_FORMATS.logHeader.version);
    for (const [futureSlot, stalledSlot] of [
      [1, 0],
      [0, 1],
    ] as const) {
      // Log headers: the newer header in one slot, a current one in the stalled slot.
      const log = await used();
      const bytes = new Uint8Array(2 * LOG_HEADER_SLOT_BYTES + 64);
      bytes.set(future("log"), futureSlot * LOG_HEADER_SLOT_BYTES);
      bytes.set(current, stalledSlot * LOG_HEADER_SLOT_BYTES);
      write(log, "log", bytes);
      const start = stalledSlot * LOG_HEADER_SLOT_BYTES;
      await expect(
        stalled(log, "log", start, start + LOG_HEADER_SLOT_BYTES).acquire({ timeoutMs: 500 }),
        `log: future slot ${String(futureSlot)}, stalled slot ${String(stalledSlot)}`,
      ).rejects.toMatchObject({ name: "DurableFormatError", code: "MINNOW_FORMAT_UNSUPPORTED" });
      // Root slots: the newer root in one file, a stalled read of the other.
      const roots = await used();
      write(roots, `root-${String(futureSlot)}`, future("root-0"));
      write(roots, `root-${String(stalledSlot)}`, encodeRootSlot(4, new Uint8Array(32)));
      await expect(
        stalled(roots, `root-${String(stalledSlot)}`, 0, Infinity).acquire({ timeoutMs: 500 }),
        `root: future slot ${String(futureSlot)}, stalled slot ${String(stalledSlot)}`,
      ).rejects.toMatchObject({ name: "DurableFormatError", code: "MINNOW_FORMAT_UNSUPPORTED" });
      // Without the newer sibling, the stalled read itself is the refusal.
      write(
        log,
        "log",
        (() => {
          const plain = new Uint8Array(2 * LOG_HEADER_SLOT_BYTES + 64);
          plain.set(current, 0);
          plain.set(current, LOG_HEADER_SLOT_BYTES);
          return plain;
        })(),
      );
      await expect(
        stalled(log, "log", start, start + LOG_HEADER_SLOT_BYTES).acquire({ timeoutMs: 500 }),
      ).rejects.toMatchObject({
        name: "StoreCorruptionError",
        message: expect.stringMatching(/no progress/) as string,
      });
    }
  });
});

describe("a published root requires its log", () => {
  const DIRECTORY = "minnow-core/db";
  const HEADER_REGION = 2 * LOG_HEADER_SLOT_BYTES;

  /**
   * A shim-backed store. `raw` hides `getFile` and `keys` (a trusted storage-kit adapter), so the
   * pre-fence snapshots see nothing and only the in-lock checks over the handles can refuse.
   */
  async function store(raw: boolean) {
    const shim = new MemoryOpfs();
    const real = (await (
      await shim.root.getDirectoryHandle("minnow-core", { create: true })
    ).getDirectoryHandle("db", { create: true })) as unknown as OpfsDirectoryLike;
    const directory: OpfsDirectoryLike = raw
      ? {
          getFileHandle: async (name, options) => {
            const handle = await real.getFileHandle(name, options);
            return { createSyncAccessHandle: () => handle.createSyncAccessHandle() };
          },
        }
      : real;
    const locks = new SimLocks();
    const backend = () => createOpfsBackend({ directory, name: "db", locks });
    const image = () =>
      ["log", "data", "root-0", "root-1", "epoch"]
        .map((file) => {
          const bytes = shim.readFileBytes(`${DIRECTORY}/${file}`);
          return `${file}:${bytes === undefined ? "-" : Buffer.from(bytes).toString("hex")}`;
        })
        .join(" ");
    return { shim, backend, image };
  }

  /** The engine's order: reset the log, write data, publish; then commit frames to the log. */
  async function populate(
    backend: () => ReturnType<typeof createOpfsBackend>,
    stage: "wal-before-checkpoint" | "after-recycle",
  ): Promise<void> {
    const opfs = backend();
    const lease = await opfs.acquire({ timeoutMs: 2_000 });
    const session = await opfs.open(lease);
    await session.resetLog();
    await session.writeData(0, new Uint8Array([1, 2, 3]));
    await session.publish(new Uint8Array([4, 5, 6]));
    // Committed rows live only in the log until a checkpoint covers them.
    await session.appendLog(new Uint8Array(300).fill(7));
    await session.writeLogHeader(0, new Uint8Array(52).fill(9));
    await session.flushLog();
    if (stage === "after-recycle") {
      // A checkpoint root covers the log, then the log is recycled to its empty header region.
      await session.publish(new Uint8Array([4, 5, 6, 7]));
      await session.resetLog();
    }
    await session.close();
    await lease.release();
  }

  for (const raw of [false, true])
    for (const stage of ["wal-before-checkpoint", "after-recycle"] as const)
      for (const damage of ["removed", "zero-length", "short header region"] as const)
        it(`refuses a ${damage} log ${stage} (${raw ? "in-lock handles" : "pre-fence snapshots"}) without creating it or advancing the epoch`, async () => {
          const { shim, backend, image } = await store(raw);
          await populate(backend, stage);
          const path = `${DIRECTORY}/log`;
          const log = shim.readFileBytes(path);
          expect(log?.length).toBeGreaterThanOrEqual(HEADER_REGION);
          if (damage === "removed")
            await (
              await (await shim.root.getDirectoryHandle("minnow-core")).getDirectoryHandle("db")
            ).removeEntry("log");
          else
            shim.writeFileBytes(
              path,
              (log ?? new Uint8Array()).slice(0, damage === "zero-length" ? 0 : HEADER_REGION - 1),
            );
          const before = image();
          const opener = backend();
          await expect(opener.acquire({ timeoutMs: 2_000 })).rejects.toThrow(
            expect.objectContaining({
              name: "StoreCorruptionError",
              message: expect.stringMatching(
                damage === "removed" ? /log file is missing/u : /less than its 1024-byte header/u,
              ) as string,
            }),
          );
          // Nothing was created, extended, or fenced: the epoch did not advance.
          expect(image()).toBe(before);
          if (damage === "removed") expect(shim.readFileBytes(path)).toBeUndefined();
          // Restoring the log opens the store again, with its root.
          shim.writeFileBytes(path, log ?? new Uint8Array());
          const lease = await opener.acquire({ timeoutMs: 2_000 });
          const session = await opener.open(lease);
          expect(await session.readRoot()).toEqual(
            new Uint8Array(stage === "after-recycle" ? [4, 5, 6, 7] : [4, 5, 6]),
          );
          await session.close();
          await lease.release();
        });

  it("creates the log's header region before a storage caller's first root", async () => {
    const { shim, backend } = await store(false);
    const opfs = backend();
    const lease = await opfs.acquire({ timeoutMs: 2_000 });
    const session = await opfs.open(lease);
    // No resetLog: publication itself makes the root's log durable first.
    await session.publish(new Uint8Array([1]));
    expect(shim.readFileBytes(`${DIRECTORY}/log`)).toEqual(new Uint8Array(HEADER_REGION));
    await session.close();
    await lease.release();
    const reopened = backend();
    const again = await reopened.acquire({ timeoutMs: 2_000 });
    expect(await (await reopened.open(again)).readRoot()).toEqual(new Uint8Array([1]));
    await again.release();
  });

  it("still opens a store without a root whose log is missing (a fresh or torn-first store)", async () => {
    const { shim, backend } = await store(false);
    const opfs = backend();
    const lease = await opfs.acquire({ timeoutMs: 2_000 });
    await lease.release();
    await (
      await (await shim.root.getDirectoryHandle("minnow-core")).getDirectoryHandle("db")
    ).removeEntry("log");
    const again = await backend().acquire({ timeoutMs: 2_000 });
    await again.release();
    expect(shim.readFileBytes(`${DIRECTORY}/log`)).toEqual(new Uint8Array());
  });
});
