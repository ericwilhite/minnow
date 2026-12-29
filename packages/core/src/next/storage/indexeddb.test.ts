/**
 * The IndexedDB backend (indexeddb.ts) over the simulated IndexedDB (sim-idb.ts): the storage kit
 * (conformance + the physical crash sweep), the epoch fence, the byte-record layout, the spill
 * store, and the simulated database's own crash model. Real browsers run it in
 * browser-tests/next-storage.spec.ts.
 */
import { describe, expect, it } from "vitest";
import { createReach, IDB_WRITE_ORDER_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { expectBytes } from "./space-test-support.js";
import {
  OwnershipLostError,
  StoreCorruptionError,
  type StorageBackend,
  type StoreSession,
} from "./contract.js";
import type { IdbDatabaseLike } from "./idb-like.js";
import { EXPECTED_IDB_OUTCOMES, runIdbScenarios } from "./idb-scenarios.js";
import { runStorageKit } from "./kit.js";
import { IDB_BATCH_BYTES, createIndexedDbBackend } from "./indexeddb.js";
import {
  DURABLE_READER_VERSION,
  DURABLE_WRITER_VERSION,
  DurableFormatError,
} from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { encodeOwnerIdentity } from "./owner-identity.js";
import { SimDisk, SimLocks, SimulatedCrash } from "./sim-disk.js";
import { simIndexedDb } from "./sim-idb.js";

const backendOver = (disk: SimDisk, locks = new SimLocks()): StorageBackend =>
  createIndexedDbBackend({ database: () => simIndexedDb(disk), name: "db", locks });

const bytes = (length: number, seed: number) =>
  Uint8Array.from({ length }, (_, index) => (seed * 17 + index * 3) & 0xff);

describe("IndexedDB backend over the simulated IndexedDB", () => {
  it("passes the storage kit (conformance + physical durability sweep)", async () => {
    await runStorageKit((disk) => backendOver(disk));
  });

  it("fences a stale owner inside every transaction, whatever it staged", async () => {
    const disk = new SimDisk();
    const locks = new SimLocks();
    const backend = backendOver(disk, locks);
    const first = await backend.acquire();
    const session = await backend.open(first);
    await session.writeData(0, bytes(100, 1));
    await session.publish(new Uint8Array([1])); // queued writes reach the store with a barrier
    // A second owner in another tab: its own backend (and Web Lock view) over the same database.
    const other = backendOver(disk, locks);
    const second = await other.acquire({ steal: true });
    expect(second.epoch).toBe(first.epoch + 1);
    const fresh = await other.open(second);
    await fresh.publish(new Uint8Array([2]));
    for (const action of [
      () => session.writeData(0, bytes(10, 9)),
      () => session.publish(new Uint8Array([9])),
      () => session.appendLog(new Uint8Array([9])),
      () => session.flushLog(),
      () => session.releaseData([{ offset: 0, length: 4096 }]),
    ])
      await expect(action()).rejects.toThrow(OwnershipLostError);
    expect(await fresh.readRoot()).toEqual(new Uint8Array([2]));
    const [kept] = await fresh.readData([{ offset: 0, length: 100 }]);
    expect(kept).toEqual(bytes(100, 1));
  });

  it("refuses a stale owner that never heard of its lock loss (Safari drops locks on bfcache)", async () => {
    const disk = new SimDisk();
    // Separate lock managers: the first owner's lock is gone without an AbortError reaching it.
    const first = backendOver(disk, new SimLocks());
    const stale = await first.open(await first.acquire());
    await stale.publish(new Uint8Array([1]));
    const second = backendOver(disk, new SimLocks());
    const owner = await second.open(await second.acquire());
    for (const action of [
      () => stale.publish(new Uint8Array([9])),
      () => stale.writeData(0, bytes(10, 9)),
      () => stale.appendLog(new Uint8Array([9])),
    ])
      await expect(action()).rejects.toThrow(OwnershipLostError);
    expect(await owner.readRoot()).toEqual(new Uint8Array([1]));
    expect(owner.logLength()).toBe(0);
  });

  it("keeps byte records disjoint: overwrites, straddling releases and gaps read back exactly", async () => {
    const backend = backendOver(new SimDisk());
    const session = await backend.open(await backend.acquire());
    const image = new Uint8Array(5 * 4096);
    const write = async (offset: number, data: Uint8Array) => {
      await session.writeData(offset, data);
      image.set(data, offset);
    };
    await write(0, bytes(3 * 4096 + 100, 1));
    await write(4096, bytes(500, 2)); // inside the first record
    await write(2 * 4096, bytes(2 * 4096 + 50, 3)); // straddles its end
    await session.releaseData([{ offset: 4096, length: 4096 }]);
    image.fill(0, 4096, 2 * 4096);
    expect(await session.dataLength()).toBe(4 * 4096 + 50);
    const [all] = await session.readData([{ offset: 0, length: 4 * 4096 + 50 }]);
    expectBytes(all, image.subarray(0, 4 * 4096 + 50));
    const target = new Uint8Array(3000).fill(7);
    await session.readDataInto(4096 + 10, target);
    expect(target.every((byte) => byte === 0)).toBe(true);
    await session.releaseData([{ offset: 2 * 4096, length: 3 * 4096 }]);
    expect(await session.dataLength()).toBe(4096);
  });

  it("queues a transferred whole buffer as it is and copies everything else", async () => {
    const backend = backendOver(new SimDisk());
    const session = await backend.open(await backend.acquire());
    expect(session.keepsWrites).toBe(true);
    // Writes are queued (batched) until the publish. A caller that changes its buffer after the
    // call resolves changes nothing unless it transferred the buffer (which it promised not to do:
    // the change here only shows that no copy was made).
    const copied = bytes(4096, 1);
    const transferred = bytes(4096, 2);
    const view = bytes(2 * 4096, 3).subarray(4096); // not a whole buffer: copied even if offered
    await session.writeData(0, copied);
    await session.writeData(4096, transferred, { transfer: true });
    await session.writeData(2 * 4096, view, { transfer: true });
    copied.fill(9);
    transferred.fill(9);
    view.fill(9);
    await session.publish(new Uint8Array([1]));
    const [first, second, third] = await session.readData([
      { offset: 0, length: 4096 },
      { offset: 4096, length: 4096 },
      { offset: 2 * 4096, length: 4096 },
    ]);
    expectBytes(first, bytes(4096, 1), "copied");
    expectBytes(second, new Uint8Array(4096).fill(9), "transferred");
    expectBytes(third, bytes(2 * 4096, 3).subarray(4096), "view");
  });
});

describe("simulated IndexedDB", () => {
  it("keeps a prefix of committed transactions across a crash: strict ones always", async () => {
    for (let step = 0; step < 40; step++)
      for (let seed = 1; seed <= 6; seed++) {
        const disk = new SimDisk({ crashAtStep: step, seed: seed * 101 + step });
        const committed: Array<{ key: number; strict: boolean }> = [];
        try {
          const db = simIndexedDb(disk);
          for (let key = 1; key <= 12; key++) {
            const strict = key % 3 === 0;
            await db.transaction(["meta"], "readwrite", strict ? "strict" : "relaxed", (tx) => {
              tx.store("meta").put(key, new Uint8Array(200).fill(key).buffer);
            });
            committed.push({ key, strict });
          }
          disk.powerLoss();
        } catch (error) {
          if (!(error instanceof SimulatedCrash)) throw error;
        }
        const keys: number[] = [];
        await simIndexedDb(disk).transaction(["meta"], "readonly", "relaxed", (tx) => {
          tx.store("meta").getAll({}, (values) => {
            for (const value of values as ArrayBuffer[]) keys.push(new Uint8Array(value)[0] ?? 0);
          });
        });
        const label = `step ${String(step)} seed ${String(seed)}`;
        // A prefix: 1, 2, …, n with nothing missing in between.
        expect(keys, label).toEqual(keys.map((_, index) => index + 1));
        const lastStrict = committed.filter((entry) => entry.strict).at(-1)?.key ?? 0;
        expect(keys.length, label).toBeGreaterThanOrEqual(lastStrict);
      }
  });

  it("never replays a dead process's record after a newer process's record at its place", async () => {
    const disk = new SimDisk();
    const put = (key: number, value: number, durability: "strict" | "relaxed" = "relaxed") =>
      simIndexedDb(disk).transaction(["meta"], "readwrite", durability, (tx) => {
        tx.store("meta").put(key, new Uint8Array(64).fill(value).buffer);
      });
    await put(1, 1);
    await put(2, 2);
    await put(3, 3, "strict");
    disk.powerLoss();
    // Record 2 is lost and record 3 survives (a reordered write-back), so a new process keeps 1.
    const wal = disk.files.get("idb-wal");
    if (wal === undefined) throw new Error("no log");
    const recordLength = wal.current.length / 3;
    wal.current = wal.current.slice();
    wal.current.fill(0, recordLength, 2 * recordLength);
    wal.durable = wal.current;
    disk.powerLoss();
    // The same size as the lost record: it ends where old record 3 begins. Strict: flushed.
    await put(2, 22, "strict");
    disk.powerLoss();
    const found: number[] = [];
    await simIndexedDb(disk).transaction(["meta"], "readonly", "relaxed", (tx) => {
      tx.store("meta").getAll({}, (values) => {
        for (const value of values as ArrayBuffer[]) found.push(new Uint8Array(value)[0] ?? 0);
      });
    });
    expect(found).toEqual([1, 22]);
  });

  it("aborts a transaction whole: nothing it put applies", async () => {
    const db = simIndexedDb(new SimDisk());
    await expect(
      db.transaction(["meta"], "readwrite", "strict", (tx) => {
        tx.store("meta").put("a", 1);
        tx.store("meta").get("a", () => {
          tx.abort(new Error("changed my mind"));
        });
      }),
    ).rejects.toThrow("changed my mind");
    let value: unknown = "unset";
    await db.transaction(["meta"], "readonly", "relaxed", (tx) => {
      tx.store("meta").get("a", (found) => {
        value = found;
      });
    });
    expect(value).toBeUndefined();
  });

  it("matches IndexedDB's semantics on the pinned scenarios (order, clones, activity, ranges)", async () => {
    expect(await runIdbScenarios(simIndexedDb(new SimDisk()))).toEqual(EXPECTED_IDB_OUTCOMES);
  });

  it("does not flush a strict transaction that changed nothing", async () => {
    const disk = new SimDisk();
    const db = simIndexedDb(disk);
    const before = disk.steps;
    await db.transaction(["meta"], "readwrite", "strict", (tx) => {
      tx.store("meta").get("nothing", () => undefined);
    });
    expect(disk.steps).toBe(before);
  });
});

describe("IndexedDB epochs, fencing, batching and empty ranges", () => {
  const setEpoch = (disk: SimDisk, value: unknown) =>
    simIndexedDb(disk).transaction(["meta"], "readwrite", "strict", (tx) => {
      tx.store("meta").put("epoch", value);
    });

  it("1: a missing epoch starts at 1; malformed, unsafe or exhausted ones refuse ownership", async () => {
    expect((await backendOver(new SimDisk()).acquire()).epoch).toBe(1);
    for (const value of [Number.MAX_SAFE_INTEGER, 2 ** 53, "7", -1, 0, 1.5, Number.NaN, null]) {
      const disk = new SimDisk();
      await setEpoch(disk, value);
      await expect(backendOver(disk).acquire({ timeoutMs: 200 }), String(value)).rejects.toThrow(
        StoreCorruptionError,
      );
    }
  });

  it("1: refuses an unaware stale owner on every mutation path", async () => {
    type Path = (
      session: StoreSession,
      backend: StorageBackend,
      lease: Awaited<ReturnType<StorageBackend["acquire"]>>,
    ) => Promise<unknown>;
    const barrier = (session: StoreSession) => session.flushLog();
    const paths: Record<string, Path> = {
      publish: (session) => session.publish(new Uint8Array([9])),
      "writeData then a barrier": async (session) => {
        await session.writeData(0, bytes(10, 9));
        await barrier(session);
      },
      "appendLog then a barrier": async (session) => {
        await session.appendLog(new Uint8Array([9]));
        await barrier(session);
      },
      "writeLogHeader then a barrier": async (session) => {
        await session.writeLogHeader(0, new Uint8Array([9]));
        await barrier(session);
      },
      flushLog: (session) => session.flushLog(),
      releaseData: (session) => session.releaseData([{ offset: 0, length: 4096 }]),
      truncateLog: (session) => session.truncateLog(0),
      resetLog: (session) => session.resetLog(),
      "scratch write": (_session, backend, lease) =>
        backend.scratch(lease)?.write(0, bytes(10, 9)) ?? Promise.resolve(),
      "scratch release": (_session, backend, lease) =>
        backend.scratch(lease)?.release([{ offset: 0, length: 4096 }]) ?? Promise.resolve(),
      "scratch truncate": (_session, backend, lease) =>
        backend.scratch(lease)?.truncate(0) ?? Promise.resolve(),
    };
    for (const [name, path] of Object.entries(paths)) {
      const disk = new SimDisk();
      // Separate lock managers: the stale owner never hears that its lock is gone.
      const staleBackend = backendOver(disk, new SimLocks());
      const staleLease = await staleBackend.acquire();
      const stale = await staleBackend.open(staleLease);
      await stale.writeData(0, bytes(100, 1));
      await stale.appendLog(new Uint8Array([1, 2]));
      await stale.publish(new Uint8Array([1]));
      await stale.flushLog();
      const ownerBackend = backendOver(disk, new SimLocks());
      const owner = await ownerBackend.open(await ownerBackend.acquire());
      await expect(path(stale, staleBackend, staleLease), name).rejects.toThrow(OwnershipLostError);
      expect(await owner.readRoot(), name).toEqual(new Uint8Array([1]));
      expect((await owner.readData([{ offset: 0, length: 100 }]))[0], name).toEqual(bytes(100, 1));
      expect(await owner.readLog(0, 2), name).toEqual(new Uint8Array([1, 2]));
    }
  });

  it("6: commits a burst of writes in one transaction, bounds a batch, and keeps call order", async () => {
    const disk = new SimDisk();
    let writes = 0;
    const counted = (): IdbDatabaseLike => {
      const inner = simIndexedDb(disk);
      return {
        transaction: (names, mode, durability, body) => {
          if (mode === "readwrite") writes += 1;
          return inner.transaction(names, mode, durability, body);
        },
        close: () => undefined,
      };
    };
    const backend = createIndexedDbBackend({
      database: counted,
      name: "db",
      locks: new SimLocks(),
    });
    const session = await backend.open(await backend.acquire());
    writes = 0;
    const image = new Uint8Array(64 * 4096);
    for (let index = 0; index < 100; index++) {
      const offset = (index % 50) * 4096;
      const data = bytes(3000 + index, index);
      await session.writeData(offset, data);
      image.set(data, offset);
      await session.appendLog(new Uint8Array([index]));
    }
    await session.flushLog();
    expect(writes).toBe(1); // 200 queued writes and the barrier: one strict transaction
    const length = await session.dataLength();
    const [read] = await session.readData([{ offset: 0, length }]);
    expectBytes(read, image.subarray(0, length));
    expect(await session.readLog(0, 100)).toEqual(Uint8Array.from({ length: 100 }, (_, i) => i));
    writes = 0;
    for (let index = 0; index < 6; index++)
      await session.writeData(index << 20, bytes(1 << 20, index));
    expect(writes).toBeGreaterThanOrEqual(1); // the 4 MiB bound committed without a barrier
    expect(IDB_BATCH_BYTES).toBe(4 << 20);
  });

  it("6b: coalesces relaxed writes arriving across macrotasks while a transaction is in flight", async () => {
    const inner = simIndexedDb(new SimDisk());
    let dataWriteTxs = 0;
    let releaseFirstTx!: () => void;
    let firstTxEntered!: () => void;
    const firstEntered = new Promise<void>((resolve) => {
      firstTxEntered = resolve;
    });
    const firstGate = new Promise<void>((resolve) => {
      releaseFirstTx = resolve;
    });
    const backend = createIndexedDbBackend({
      database: () => ({
        transaction: async (stores, mode, durability, body) => {
          if (mode === "readwrite" && stores.includes("data")) {
            dataWriteTxs += 1;
            if (dataWriteTxs === 1) {
              firstTxEntered();
              await firstGate;
            }
          }
          await inner.transaction(stores, mode, durability, body);
        },
        close: () => undefined,
      }),
      name: "coalesce-in-flight",
      locks: new SimLocks(),
    });
    const session = await backend.open(await backend.acquire());
    // First relaxed write starts TX #1 on the next timer tick.
    await session.writeData(0, bytes(4096, 1));
    await firstEntered;
    // While TX #1 is in flight, 8 more relaxed writes arrive across separate macrotask turns
    // (including an overwrite of offset 0 to prove call order stays exact).
    for (let i = 1; i <= 7; i++) {
      await new Promise((resolve) => setTimeout(resolve, 1));
      await session.writeData(i * 4096, bytes(4096, i + 1));
    }
    await new Promise((resolve) => setTimeout(resolve, 1));
    await session.writeData(0, bytes(4096, 99));
    // Release TX #1 and wait for the single coalesced drain (no barrier needed).
    releaseFirstTx();
    await new Promise((resolve) => setTimeout(resolve, 15));
    expect(dataWriteTxs).toBe(2);
    const [all] = await session.readData([{ offset: 0, length: 8 * 4096 }]);
    expectBytes(all?.subarray(0, 4096), bytes(4096, 99), "overwritten slot 0");
    for (let i = 1; i <= 7; i++)
      expectBytes(all?.subarray(i * 4096, (i + 1) * 4096), bytes(4096, i + 1), `slot ${String(i)}`);
    await session.close();
  });

  // Law (contract.ts guarantee 2): a read returns the bytes last written, so writes that overlap
  // apply in call order, in one batch as across batches.
  const orderReach = createReach("overlapping queued writes", IDB_WRITE_ORDER_REACH);
  it.each(seedsFor("next-idb-write-order", [0x6c01, 0x6c02, 0x6c03, 0x6c04]))(
    "6c: overlapping writes apply in call order, whatever shares their batch (seed %i)",
    async (seed) => {
      orderReach.beginHistory();
      const random = mulberry32(seed);
      const session = await (async () => {
        const backend = backendOver(new SimDisk());
        return backend.open(await backend.acquire());
      })();
      const image = new Uint8Array(48 * 4096);
      let fill = 0;
      let stored = 0;
      for (let batch = 0; batch < 8; batch++) {
        // Half of the batches queue up behind the transaction of a write already issued.
        const before = random() < 0.5 ? session.flushLog() : null;
        if (before !== null) orderReach.reach("queued behind a running transaction");
        const queued: Array<{ start: number; end: number }> = [];
        for (let count = 3 + Math.floor(random() * 20); count > 0; count--) {
          const start = Math.floor(random() * 40) * 4096;
          const end = start + 1 + Math.floor(random() * 6 * 4096);
          const data = new Uint8Array(end - start).fill(1 + (fill++ % 255));
          for (const other of queued) {
            if (start < other.start && end > other.start && end < other.end)
              orderReach.reach("ends inside a write that starts later");
            if (start > other.start && start < other.end)
              orderReach.reach("starts inside a write that starts earlier");
            if (start <= other.start && end >= other.end) orderReach.reach("covers a whole write");
          }
          queued.push({ start, end });
          await session.writeData(start, data);
          image.set(data, start);
          stored = Math.max(stored, end);
        }
        await before;
        await session.flushLog();
        const length = await session.dataLength();
        expect(length).toBe(stored);
        const [all] = await session.readData([{ offset: 0, length }]);
        expectBytes(all, image.subarray(0, length), `seed ${String(seed)}, batch ${String(batch)}`);
        await session.audit?.();
      }
      await session.close();
    },
  );
  it("6c: the histories reached every kind of overlap", () => {
    orderReach.assertReached();
  });

  it("4: flushLog makes appends durable even when their batch already committed (the flush marker)", async () => {
    for (let seed = 1; seed <= 24; seed++) {
      const disk = new SimDisk({ seed });
      const backend = backendOver(disk);
      const session = await backend.open(await backend.acquire());
      await session.appendLog(new Uint8Array([1, 2, 3]));
      // Let the queued append commit on its own (relaxed: written, not flushed).
      await new Promise((resolve) => setTimeout(resolve, 5));
      await session.flushLog();
      disk.powerLoss();
      const reopened = backendOver(disk);
      const after = await reopened.open(await reopened.acquire());
      expect(after.logLength(), `seed ${String(seed)}`).toBeGreaterThanOrEqual(3);
    }
  });

  it("5: empty ranges never reach IndexedDB (the real one refuses them)", async () => {
    const backend = backendOver(new SimDisk());
    const session = await backend.open(await backend.acquire());
    await session.writeData(0, new Uint8Array(0));
    await session.writeData(4096, bytes(10, 1));
    await session.releaseData([{ offset: 0, length: 0 }]);
    expect((await session.readData([{ offset: 4096, length: 0 }]))[0]).toEqual(new Uint8Array(0));
    expect(await session.readLog(0, 0)).toEqual(new Uint8Array(0));
    await session.appendLog(new Uint8Array(0));
    await session.truncateLog(session.logLength());
    await session.publish(new Uint8Array([1]));
    const scratch = backend.scratch(await backend.acquire({ steal: true }));
    void scratch;
  });
});

describe("release drains the connection, then closes it (the WebKit wedge mitigation)", () => {
  it("lets in-flight transactions finish, closes, refuses new ones, and a new lease reopens", async () => {
    const inner = simIndexedDb(new SimDisk());
    const events: string[] = [];
    let connections = 0;
    let publishingNow = false;
    let started!: () => void;
    const nativePublication = new Promise<void>((resolve) => {
      started = resolve;
    });
    const backend = createIndexedDbBackend({
      database: () => {
        connections += 1;
        return {
          transaction: async (stores, mode, durability, body) => {
            await inner.transaction(stores, mode, durability, body);
            if (publishingNow && mode === "readwrite" && stores.includes("roots")) started();
            // A transaction that settles a moment later, as a real one in flight would.
            await new Promise<void>((resolve) => {
              setTimeout(resolve, 20);
            });
            events.push(`settled ${mode}`);
          },
          close: () => {
            events.push("closed");
          },
        };
      },
      name: "drain",
      locks: new SimLocks(),
    });
    const lease = await backend.acquire();
    const session = await backend.open(lease);
    publishingNow = true;
    const publishing = session.publish(new Uint8Array([1]));
    // Wait for the actual strict publication transaction, after identity verification.
    await nativePublication;
    events.length = 0;
    const [, report] = await Promise.all([publishing, lease.release()]);
    expect(report).toEqual({ drained: 1, aborted: 0 });
    // Every transaction that was in flight settled before the connection closed.
    expect(events.at(-1)).toBe("closed");
    expect(events.filter((event) => event === "closed")).toHaveLength(1);
    await expect(session.readRoot()).rejects.toThrow();
    // The next owner opens its own connection and sees what was published.
    const next = await backend.open(await backend.acquire());
    expect(connections).toBe(2);
    expect(await next.readRoot()).toEqual(new Uint8Array([1]));
  });
});

describe("IndexedDB durability option", () => {
  const recordDurabilities = async (durability?: "strict" | "relaxed") => {
    const inner = simIndexedDb(new SimDisk());
    const observed: Array<{
      readonly stores: readonly string[];
      readonly mode: "readonly" | "readwrite";
      readonly durability: "strict" | "relaxed";
    }> = [];
    const backend = createIndexedDbBackend({
      database: () => ({
        transaction: (stores, mode, txDurability, body) => {
          observed.push({ stores: [...stores], mode, durability: txDurability });
          return inner.transaction(stores, mode, txDurability, body);
        },
        close: () => undefined,
      }),
      name: "durability-db",
      locks: new SimLocks(),
      ...(durability === undefined ? {} : { durability }),
    });
    const lease = await backend.acquire();
    const session = await backend.open(lease);
    observed.length = 0; // ignore acquisition epoch transactions
    await session.writeData(0, bytes(16, 1));
    await session.publish(new Uint8Array([1]));
    await session.appendLog(new Uint8Array([2, 3, 4]));
    await session.flushLog();
    await session.truncateLog(1);
    await session.resetLog();
    await session.releaseData([{ offset: 0, length: 4096 }]);
    await session.close();
    await lease.release();
    return observed.filter((entry) => entry.mode === "readwrite");
  };

  it("defaults barrier writes to strict and keeps releaseData relaxed", async () => {
    const writes = await recordDurabilities();
    // publish, flushLog, truncateLog, resetLog are strict; releaseData is relaxed.
    expect(writes.map((entry) => entry.durability)).toEqual([
      "strict",
      "strict",
      "strict",
      "strict",
      "relaxed",
    ]);
  });

  it("passes relaxed to barrier writes when durability is relaxed", async () => {
    const writes = await recordDurabilities("relaxed");
    expect(writes.length).toBeGreaterThanOrEqual(5);
    expect(writes.every((entry) => entry.durability === "relaxed")).toBe(true);
  });

  it("rejects invalid durability values (including null) with TypeError", () => {
    for (const bad of ["default", "STRICT", null, 1]) {
      expect(() =>
        createIndexedDbBackend({
          database: () => simIndexedDb(new SimDisk()),
          name: "bad-durability",
          locks: new SimLocks(),
          durability: bad as never,
        }),
      ).toThrow(TypeError);
    }
  });
});

describe("IndexedDB format-version refusal precedence", () => {
  it("throws DurableFormatError over corrupt root slots when the fence or log header is from a newer build", async () => {
    for (const trigger of ["future-fence", "future-log-header"] as const) {
      for (const inLock of [false, true]) {
        const disk = new SimDisk();
        const db = simIndexedDb(disk);
        const locks = new SimLocks();
        const setupBackend = createIndexedDbBackend({
          database: () => db,
          name: "db",
          locks,
        });
        const lease = await setupBackend.acquire();
        const session = await setupBackend.open(lease);
        await session.publish(new Uint8Array([1, 2, 3]));
        await session.close();
        await lease.release();

        const mutate = async () => {
          await db.transaction(["roots", "meta"], "readwrite", "strict", (tx) => {
            tx.store("roots").put("slot-0", new Uint8Array([0xde, 0xad, 0xbe, 0xef]).buffer);
            tx.store("roots").put("slot-1", new Uint8Array([0xca, 0xfe, 0xba, 0xbe]).buffer);
            if (trigger === "future-fence") {
              tx.store("meta").put(
                "epoch",
                encodeOwnerIdentity({
                  epoch: 9,
                  generation: 9,
                  reader: DURABLE_READER_VERSION + 1,
                  writer: DURABLE_WRITER_VERSION + 1,
                }).buffer,
              );
            } else {
              const futureLog = new Uint8Array(64);
              const view = new DataView(futureLog.buffer);
              view.setUint32(0, 0x484c4e4d, true); // "MNLH"
              view.setUint32(4, 2, true); // future log header version
              view.setUint32(48, xxHash32(futureLog, 0, 0, 48), true);
              tx.store("meta").put("header-0", futureLog.buffer);
            }
          });
        };

        if (!inLock) await mutate();
        let ownerLocks = 0;
        const backend = createIndexedDbBackend({
          database: () => db,
          name: "db",
          locks: {
            request: async (...args: Parameters<SimLocks["request"]>) => {
              if (args[0].startsWith("minnow-owner:") && ownerLocks++ === 0 && inLock)
                await mutate();
              return locks.request(...args);
            },
          },
        });

        await expect(
          backend.acquire({ timeoutMs: 200 }),
          `${trigger}/${inLock ? "in-lock" : "pre-lock"}`,
        ).rejects.toThrow(DurableFormatError);
      }
    }
  });
});
