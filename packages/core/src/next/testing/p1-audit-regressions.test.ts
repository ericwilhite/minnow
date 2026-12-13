/**
 * Regression tests for P1 findings from the 1.0 E2E adversarial audit:
 * - P1-1: SharedWorker Broker successor registration race, throwing locks.query(), dead waiter ports
 * - P1-2: Production IndexedDB backend receives governor accounting and activates IdbMetadataCache
 * - P1-3: Client NativeLiveStore releases excess pre-decode headroom and yields DatabaseReplacedError
 *         on async iterators created after replacement
 * - P1-4: LiveRuntime awaits durability for 0-row results and advances acknowledgedLsn on equal sweeps
 */
import { describe, expect, it, vi } from "vitest";
import { Broker, type LockQuery } from "../owner/broker.js";
import { BROKER_PROTOCOL, hostLockName, type BrokerMessage } from "../owner/election.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { IdbMetadataCache } from "../storage/idb-metadata-cache.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { MinnowDatabase } from "../owner/database.js";
import { openNativeOwner } from "../owner/native-boot.js";
import { ProtocolClient } from "../owner/client.js";
import { NativeLiveStore } from "../owner/live-store.js";
import { DatabaseReplacedError } from "../owner/errors.js";
import { Governor, type EvictableCache } from "../memory/governor.js";
import { snapshotOwner } from "./snapshot-owner-support.js";
import { setup, until } from "./live-runtime.test-support.js";

function waitMessage<T = BrokerMessage>(port: MessagePort): Promise<T> {
  return new Promise((resolve) => {
    const onMessage = (event: MessageEvent) => {
      port.removeEventListener("message", onMessage);
      resolve(event.data as T);
    };
    port.addEventListener("message", onMessage);
    port.start();
  });
}

describe("P1-1: Broker successor registration race and fault isolation", () => {
  it("does not delete a live successor owner registered while locks.query() is in flight", async () => {
    let releaseQuery!: () => void;
    let markQueryStarted!: () => void;
    const queryStarted = new Promise<void>((resolve) => {
      markQueryStarted = resolve;
    });
    let queryCount = 0;
    const locks: LockQuery = {
      query: async () => {
        queryCount++;
        if (queryCount === 1) {
          await new Promise<void>((resolve) => {
            releaseQuery = resolve;
            markQueryStarted();
          });
        }
        return {
          held: [{ name: hostLockName("app"), clientId: "holder-B" }],
        };
      },
    };
    const broker = new Broker(locks);

    const ownerACh = new MessageChannel();
    const ownerBCh = new MessageChannel();
    const clientCh = new MessageChannel();
    try {
      broker.accept(ownerACh.port1);
      broker.accept(ownerBCh.port1);
      broker.accept(clientCh.port1);
      expect((await waitMessage(ownerACh.port2)).t).toBe("instance");
      expect((await waitMessage(ownerBCh.port2)).t).toBe("instance");
      expect((await waitMessage(clientCh.port2)).t).toBe("instance");

      // Register stale ownerA first.
      ownerACh.port2.postMessage({
        v: BROKER_PROTOCOL,
        t: "register",
        db: "app",
        ownerId: "owner-A",
        protocol: 1,
        build: "test",
        lockHolder: "holder-A",
      } satisfies BrokerMessage);
      await waitMessage(ownerACh.port2);
      expect(broker.registrations.get("app")).toBe("owner-A");

      // Client asks to connect; broker snapshots owner-A and awaits locks.query().
      const replyPromise = waitMessage(clientCh.port2);
      clientCh.port2.postMessage({
        v: BROKER_PROTOCOL,
        t: "connect",
        db: "app",
        clientId: "client-1",
        nonce: 1,
      } satisfies BrokerMessage);
      await queryStarted;

      // While locks.query() is in flight, successor owner-B registers with holder-B.
      const ownerBClient = new Promise<BrokerMessage>((resolve) => {
        ownerBCh.port2.addEventListener("message", (event) => {
          const msg = event.data as BrokerMessage;
          if (msg.t === "client") resolve(msg);
        });
        ownerBCh.port2.start();
      });
      ownerBCh.port2.postMessage({
        v: BROKER_PROTOCOL,
        t: "register",
        db: "app",
        ownerId: "owner-B",
        protocol: 1,
        build: "test",
        lockHolder: "holder-B",
      } satisfies BrokerMessage);
      await waitMessage(ownerBCh.port2);
      expect(broker.registrations.get("app")).toBe("owner-B");

      // Now let locks.query() resolve with holder-B.
      releaseQuery();
      const firstReply = await replyPromise;
      const portReply =
        firstReply.t === "registered" ? await waitMessage(clientCh.port2) : firstReply;
      expect(portReply.t).toBe("port");
      if (portReply.t === "port") {
        expect(portReply.ownerId).toBe("owner-B");
        portReply.port.close();
      }
      const handed = await ownerBClient;
      expect(handed.t).toBe("client");
      if (handed.t === "client") handed.port.close();
      // Successor owner-B registration must still be intact!
      expect(broker.registrations.get("app")).toBe("owner-B");
    } finally {
      ownerACh.port1.close();
      ownerACh.port2.close();
      ownerBCh.port1.close();
      ownerBCh.port2.close();
      clientCh.port1.close();
      clientCh.port2.close();
    }
  });

  it("recovers from a throwing locks.query() without leaving the request stuck in pending", async () => {
    let fail = true;
    const locks: LockQuery = {
      query: async () => {
        if (fail) {
          fail = false;
          throw new Error("transient lock query failure");
        }
        return { held: [] };
      },
    };
    const broker = new Broker(locks);
    const ch = new MessageChannel();
    try {
      broker.accept(ch.port1);
      await waitMessage(ch.port2);

      ch.port2.postMessage({
        v: BROKER_PROTOCOL,
        t: "connect",
        db: "app",
        clientId: "c1",
        nonce: 42,
      } satisfies BrokerMessage);
      await new Promise((resolve) => setTimeout(resolve, 20));

      const reply = waitMessage(ch.port2);
      ch.port2.postMessage({
        v: BROKER_PROTOCOL,
        t: "connect",
        db: "app",
        clientId: "c1",
        nonce: 42,
      } satisfies BrokerMessage);
      expect(await reply).toEqual({ t: "noOwner", nonce: 42 });
    } finally {
      ch.port1.close();
      ch.port2.close();
    }
  });
});

describe("P1-2: Production IndexedDB backend receives governor accounting and metadata cache", () => {
  it("activates IdbMetadataCache and accounts session memory through openNativeOwner and MinnowDatabase.open", async () => {
    const disk = new SimDisk();
    const locks = new SimLocks();
    const backend = createIndexedDbBackend({
      name: "p1-2-idb-cache",
      database: () => Promise.resolve(simIndexedDb(disk)),
      locks,
    });

    const registeredCaches: EvictableCache[] = [];
    const origRegisterCache = Object.getOwnPropertyDescriptor(Governor.prototype, "registerCache")
      ?.value as (this: Governor, cache: EvictableCache) => ReturnType<Governor["registerCache"]>;
    const registerSpy = vi.spyOn(Governor.prototype, "registerCache").mockImplementation(function (
      this: Governor,
      cache: EvictableCache,
    ) {
      registeredCaches.push(cache);
      return origRegisterCache.call(this, cache);
    });

    const owner = await openNativeOwner({
      backend,
      memoryLimitBytes: 64 << 20,
    });
    const ch = new MessageChannel();
    const client = new ProtocolClient();
    try {
      const metadataCache = registeredCaches.find(
        (cache): cache is IdbMetadataCache => cache instanceof IdbMetadataCache,
      );
      expect(metadataCache).toBeInstanceOf(IdbMetadataCache);
      if (metadataCache === undefined) throw new Error("IdbMetadataCache was not registered");

      owner.accept(ch.port1);
      await client.connect(ch.port2);
      await client.query("CREATE TABLE items (id INT PRIMARY KEY, body TEXT)");
      for (let i = 1; i <= 40; i++) {
        await client.query("INSERT INTO items VALUES ($1, $2)", [i, `payload-${String(i)}`]);
      }
      const res = await client.query("SELECT COUNT(*)::INT AS c FROM items");
      expect(res.rows()[0]?.[0]).toBe(40);
      // IdbMetadataCache and storage session must hold positive governor-accounted bytes while open.
      expect(metadataCache.residentBytes).toBeGreaterThan(0);
      expect(owner.governor.usedBytes).toBeGreaterThanOrEqual(metadataCache.residentBytes);

      client.close();
      await owner.close();
      // Closing the owner must release all IdbMetadataCache and governor-accounted bytes.
      expect(metadataCache.residentBytes).toBe(0);
      expect(owner.governor.usedBytes).toBe(0);
    } finally {
      registerSpy.mockRestore();
      client.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close().catch(() => undefined);
    }

    const reopened = await MinnowDatabase.open({
      backend,
      memoryLimitBytes: 64 << 20,
    });
    try {
      const rows = await reopened.query("SELECT COUNT(*)::INT AS c FROM items");
      expect(rows.rows()[0]).toEqual({ c: 40 });
    } finally {
      await reopened.close();
    }
  });
});

describe("P1-3: NativeLiveStore decode headroom release and replacement iterator", () => {
  it("releases excess pre-decode headroom so multiple wide live queries fit under client cap", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 128 << 20,
    });
    const stores: Array<NativeLiveStore<Record<string, unknown>>> = [];
    try {
      await db.execute(
        "CREATE TABLE wide (id INT PRIMARY KEY, c1 INT, c2 INT, c3 INT, c4 INT, c5 INT, c6 INT, c7 INT, c8 INT, c9 INT)",
      );
      const rowCount = 2500;
      const cols = {
        id: Array.from({ length: rowCount }, (_, i) => i + 1),
        c1: Array.from({ length: rowCount }, (_, i) => i),
        c2: Array.from({ length: rowCount }, (_, i) => i),
        c3: Array.from({ length: rowCount }, (_, i) => i),
        c4: Array.from({ length: rowCount }, (_, i) => i),
        c5: Array.from({ length: rowCount }, (_, i) => i),
        c6: Array.from({ length: rowCount }, (_, i) => i),
        c7: Array.from({ length: rowCount }, (_, i) => i),
        c8: Array.from({ length: rowCount }, (_, i) => i),
        c9: Array.from({ length: rowCount }, (_, i) => i),
      };
      await db.insert("wide", { columns: cols });

      // Previously, 3 stores × 2,500 rows × 11 cols × 1024 B permanently retained ~84.5 MB > 64 MiB
      // CLIENT_LIVE_CAP and threw MemoryAdmissionError("live client decode").
      const store1 = db.liveQuery<Record<string, unknown>>("SELECT * FROM wide ORDER BY id");
      const store2 = db.liveQuery<Record<string, unknown>>(
        "SELECT * FROM wide WHERE id <= 2500 ORDER BY id",
      );
      const store3 = db.liveQuery<Record<string, unknown>>(
        "SELECT * FROM wide WHERE id >= 1 ORDER BY id",
      );
      stores.push(store1, store2, store3);
      const unsub1 = store1.subscribe(() => undefined);
      const unsub2 = store2.subscribe(() => undefined);
      const unsub3 = store3.subscribe(() => undefined);
      try {
        await until(() => store1.getSnapshot().status !== "loading");
        await until(() => store2.getSnapshot().status !== "loading");
        await until(() => store3.getSnapshot().status !== "loading");
        for (const s of [store1, store2, store3]) {
          const snap = s.getSnapshot();
          expect(snap.status === "error" ? snap.error : snap.status).toBe("ready");
          expect(snap.rows.length).toBe(rowCount);
          // Retained memory must shrink well below the old ~28 MB/store over-charge.
          expect(s.usedBytes).toBeLessThan(12 * 1024 * 1024);
        }
      } finally {
        unsub1();
        unsub2();
        unsub3();
      }
    } finally {
      for (const s of stores) await s.close();
      await db.close();
    }
  }, 30_000);

  it("yields DatabaseReplacedError from async iterator created after snapshot replacement", async () => {
    const source = await snapshotOwner("OPFS", "iter-source");
    const target = await snapshotOwner("OPFS", "iter-target");
    let store: NativeLiveStore<{ id: number }> | undefined;
    try {
      const from = await source.current.connect();
      const into = await target.current.connect();
      const observer = await target.current.connect();
      await from.query("CREATE TABLE t (id INT PRIMARY KEY)");
      await from.query("INSERT INTO t VALUES (1)");
      const bytes = await from.exportSnapshot();
      await into.query("CREATE TABLE t (id INT PRIMARY KEY)");
      await into.query("INSERT INTO t VALUES (2)");

      const liveStore = new NativeLiveStore<{ id: number }>(
        observer,
        "SELECT id FROM t ORDER BY id",
        [],
      );
      store = liveStore;
      const unsub = liveStore.subscribe(() => undefined);
      await until(() => liveStore.getSnapshot().status === "ready");

      await into.importSnapshot(bytes);
      await until(() => {
        const snap = liveStore.getSnapshot();
        return snap.status === "error" && snap.error instanceof DatabaseReplacedError;
      });
      unsub();

      // Creating an async iterator AFTER replacement must yield the DatabaseReplacedError snapshot
      // rather than silently terminating with `{ done: true }`.
      const iterator = liveStore[Symbol.asyncIterator]();
      const first = await iterator.next();
      expect(first.done).toBe(false);
      if (!first.done) {
        expect(first.value.status).toBe("error");
        if (first.value.status === "error") {
          expect(first.value.error).toBeInstanceOf(DatabaseReplacedError);
        }
      }
      await iterator.return?.();
      from.close();
      into.close();
      observer.close();
    } finally {
      await store?.close();
      await source.close();
      await target.close();
    }
  });
});

describe("P1-4: LiveRuntime 0-row durability and unchanged-sweep watermark advancement", () => {
  it("awaits engine durability for snapshotLsn on 0-row results when snapshotLsn advances past probed LSN", async () => {
    const active = await setup();
    const runtime = active.engine.live;
    if (runtime === undefined) throw new Error("Live runtime missing");

    await active.client.query("CREATE TABLE items (id INT PRIMARY KEY, v INT)");
    await active.client.query("INSERT INTO items VALUES (1, 10)");

    const origDurable = active.engine.durable.bind(active.engine);
    let probedIntercepted = false;
    let triggerDeleteAtLsn: number | null = null;
    let holdSnapshotLsn: number | null = null;
    let deleteStarted: Promise<unknown> | null = null;
    const heldWaiters: Array<() => void> = [];
    const durableCalls: number[] = [];

    active.engine.durable = (lsn: number) => {
      durableCalls.push(lsn);
      if (triggerDeleteAtLsn !== null && !probedIntercepted && lsn >= triggerDeleteAtLsn) {
        probedIntercepted = true;
        // Resolve the probed LSN wait ONLY AFTER a second commit (DELETE) lands at snapshotLsn = lsn + 1,
        // while holding engine.durable(lsn + 1). The cohort pins its snapshot AFTER this await, so
        // snapshotLsn > probedLsn and the query returns 0 rows. Only the 0-row snapshotLsn durability
        // check waits for lsn + 1.
        holdSnapshotLsn = lsn + 1;
        return (async () => {
          const base = origDurable(lsn);
          if (base !== null) await base;
          deleteStarted = active.client.query("DELETE FROM items WHERE id = 1");
          // Wait until the DELETE has committed to the feed (lsn + 1 visible to pinSnapshot).
          await until(() => runtime.feed.probe() >= lsn + 1);
        })();
      }
      if (holdSnapshotLsn !== null && lsn >= holdSnapshotLsn) {
        return new Promise<void>((resolve) => {
          heldWaiters.push(resolve);
        });
      }
      return origDurable(lsn);
    };

    const delivered: number[] = [];
    const handle = runtime.subscribe(
      "SELECT id FROM items",
      [],
      (result) => {
        const count = result.frames.reduce((n, f) => n + f.rowCount, 0);
        delivered.push(count);
        handle.ack(result.version);
      },
      () => undefined,
      () => undefined,
    );
    try {
      await until(() => delivered.at(-1) === 1);
      const baseLsn = runtime.feed.probe();
      triggerDeleteAtLsn = baseLsn + 1;

      // Trigger the sweep with an UPDATE at baseLsn + 1; during its probed-LSN durability wait,
      // our interceptor runs DELETE at baseLsn + 2 and holds durability for baseLsn + 2.
      await active.client.query("UPDATE items SET v = 20 WHERE id = 1");
      await until(
        () =>
          holdSnapshotLsn !== null &&
          (durableCalls.includes(holdSnapshotLsn) || delivered.at(-1) === 0),
      );
      await new Promise((resolve) => setTimeout(resolve, 40));

      // Must NOT have delivered the 0-row result yet while durability for snapshotLsn is held.
      expect(delivered.at(-1)).toBe(1);

      // Release snapshotLsn durability — now both DELETE and the 0-row delivery complete.
      holdSnapshotLsn = null;
      for (const resolve of heldWaiters.splice(0)) resolve();
      const pendingDelete = deleteStarted as Promise<unknown> | null;
      if (pendingDelete !== null) await pendingDelete;
      await until(() => delivered.at(-1) === 0);
      expect(delivered.at(-1)).toBe(0);
    } finally {
      holdSnapshotLsn = null;
      for (const resolve of heldWaiters.splice(0)) resolve();
      active.engine.durable = origDurable;
      handle.close();
      await active.close();
    }
  });

  it("advances acknowledgedLsn on equal suppressed sweeps so later sweeps do not re-read old rekey history", async () => {
    const active = await setup();
    const runtime = active.engine.live;
    if (runtime === undefined) throw new Error("Live runtime missing");

    await active.client.query("CREATE TABLE items (id INT PRIMARY KEY, v INT)");
    await active.client.query("INSERT INTO items VALUES (1, 10)");

    const rekeyWindows: Array<{ readonly from: number; readonly to: number }> = [];
    const origRekeysSince = runtime.feed.rekeysSince.bind(runtime.feed);
    runtime.feed.rekeysSince = (from: number, to: number) => {
      rekeyWindows.push({ from, to });
      return origRekeysSince(from, to);
    };

    let deliveries = 0;
    const handle = runtime.subscribe(
      "SELECT id FROM items WHERE id = 1",
      [],
      (result) => {
        deliveries++;
        handle.ack(result.version);
      },
      () => undefined,
      () => undefined,
    );
    try {
      await until(() => deliveries === 1);
      const lsnAfterFirst = runtime.feed.probe();

      // Write an unrelated row in the same table: triggers a sweep whose result is equal to the
      // retained [1] and is therefore suppressed (deliveries stays 1).
      await active.client.query("INSERT INTO items VALUES (2, 20)");
      const lsnAfterSuppressed = runtime.feed.probe();
      expect(lsnAfterSuppressed).toBeGreaterThan(lsnAfterFirst);
      await until(() => rekeyWindows.some((w) => w.to >= lsnAfterSuppressed));
      // Allow the synchronous publish/suppress turn to complete.
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(deliveries).toBe(1);

      // Trigger another sweep: its rekeysSince window MUST start at or after lsnAfterSuppressed
      // (proving acknowledgedLsn advanced during the equal suppressed sweep).
      await active.client.query("INSERT INTO items VALUES (3, 30)");
      const lsnAfterThird = runtime.feed.probe();
      await until(() => rekeyWindows.some((w) => w.to >= lsnAfterThird));
      const latest = [...rekeyWindows].reverse().find((w) => w.to >= lsnAfterThird);
      expect(latest).toBeDefined();
      expect(latest?.from).toBeGreaterThanOrEqual(lsnAfterSuppressed);
      expect(deliveries).toBe(1);
    } finally {
      runtime.feed.rekeysSince = origRekeysSince;
      handle.close();
      await active.close();
    }
  });
});
