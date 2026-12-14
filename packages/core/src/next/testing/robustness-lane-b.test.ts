/**
 * Regression suite for Lane B: multi-tab concurrency, protocol safety, failover, cursor leak,
 * snapshot replacement, and lifecycle invariants.
 */
import { describe, expect, it } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { classifyError } from "../owner/classify-error.js";
import { ProtocolClient } from "../owner/client.js";
import { connectNativeClient } from "../owner/client-connect.js";
import { OwnerConnector, type OwnerHandle } from "../owner/connector.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabase } from "../owner/database.js";
import { hostLockName } from "../owner/election.js";
import {
  ClientClosedError,
  DatabaseReplacedError,
  OutcomeUnknownError,
  OwnerUnreachableError,
  SessionLostError,
  SupersededError,
} from "../owner/errors.js";
import { openNativeOwner } from "../owner/native-boot.js";
import { PROTOCOL_VERSION, type StepDown } from "../owner/protocol.js";
import { isResendable } from "../owner/sequence.js";
import type { WebLockManager } from "../owner/web-locks.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { publicOwner } from "./public-owner.test.fixture.js";

function deferred<T = void>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  promise.catch(() => undefined);
  return { promise, resolve, reject };
}

async function until(predicate: () => boolean, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error(`Timed out after ${String(timeoutMs)} ms`);
    await new Promise<void>((resolve) => setTimeout(resolve, 5));
  }
}

describe("Lane B robustness regressions", () => {
  it("1 [P0]: db.transaction() preserves OutcomeUnknownError on giveUp() during COMMIT without leaking hasPins", async () => {
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const post = owner.channel.port2.postMessage.bind(owner.channel.port2);
    const commitDropped = deferred();
    let dropCommit = true;
    const reconnectWire = new MessageChannel();
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
      owner.channel.port2.postMessage = (
        message: unknown,
        options?: Transferable[] | StructuredSerializeOptions,
      ) => {
        const msg = message as { t?: string; summary?: { command?: string } };
        if (dropCommit && msg.t === "done" && msg.summary?.command === "COMMIT") {
          dropCommit = false;
          commitDropped.resolve();
          return;
        }
        if (Array.isArray(options)) post(message, options);
        else post(message, options);
      };

      const txPromise = db.transaction(async (tx) => {
        await tx.execute("INSERT INTO t VALUES (1)");
      });
      const caught = txPromise.then(
        () => null,
        (error: unknown) => error,
      );

      // Wait until COMMIT actually succeeded on the owner, then lose the owner before reply.
      await commitDropped.promise;
      owner.client.giveUp("owner unresponsive during COMMIT");

      const error = await caught;
      expect(error).toBeInstanceOf(OutcomeUnknownError);
      expect(classifyError(error)).toMatchObject({
        kind: "unknown-outcome",
        retryable: false,
        mayHavePublished: true,
      });

      // Reconnect so the abandoned COMMIT collects its replayed reply and settles cleanly.
      owner.server.accept(reconnectWire.port2);
      await owner.client.reconnect(reconnectWire.port1);
      await until(() => owner.client.pendingCount === 0);

      expect(owner.client.hasPins).toBe(false);
      expect((await db.query("SELECT id FROM t")).rows()).toEqual([{ id: 1 }]);
    } finally {
      owner.channel.port2.postMessage = post;
      await db.close();
      reconnectWire.port1.close();
      reconnectWire.port2.close();
      await owner.close();
    }
  });

  it("2 [P1]: OwnerConnector.#connect() fails fast on platform locks.request() rejection without starving timers", async () => {
    let lockCalls = 0;
    const brokenLocks: WebLockManager = {
      request: () => {
        lockCalls++;
        return Promise.reject(new DOMException("Web Locks unavailable", "SecurityError"));
      },
    };
    const client = new ProtocolClient();
    const connector = new OwnerConnector({
      database: "lock-error-db",
      client,
      locks: brokenLocks,
      openBroker: null,
      startOwner: () => {
        throw new Error("should never start owner when host lock rejects");
      },
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      brokerBoundMs: 5_000,
    });
    try {
      let timerFired = false;
      const timer = new Promise<void>((resolve) => {
        setTimeout(() => {
          timerFired = true;
          resolve();
        }, 10);
      });
      const startError = await connector.start().then(
        () => null,
        (error: unknown) => error,
      );
      await timer;
      expect(timerFired).toBe(true);
      expect(lockCalls).toBe(1);
      expect(startError).toBeInstanceOf(OwnerUnreachableError);
      expect((startError as Error).message).toContain("SecurityError");
      expect(connector.status).toBe("unreachable");
    } finally {
      connector.close();
      client.close();
    }
  });

  it("3 [P1]: db.migrate() and db.reindex() are non-resendable and fail unknown across failover instead of re-running", async () => {
    const idle = { transaction: "idle" as const, unresolvedControl: 0 };
    expect(isResendable({ t: "admin", op: "migrate" }, idle)).toBe(false);
    expect(isResendable({ t: "admin", op: "reindex" }, idle)).toBe(false);

    const sharedBackend = new MemoryBackend();
    const owner1 = await openNativeOwner({ backend: sharedBackend });
    let owner2: Awaited<ReturnType<typeof openNativeOwner>> | null = null;
    const ch1 = new MessageChannel();
    const ch2 = new MessageChannel();
    const client = new ProtocolClient();
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    const origPost = ch1.port2.postMessage.bind(ch1.port2);
    const replyDropped = deferred();
    let dropValue = true;
    try {
      ch1.port2.postMessage = (
        message: unknown,
        options?: Transferable[] | StructuredSerializeOptions,
      ) => {
        const msg = message as { t?: string };
        if (dropValue && msg.t === "value") {
          dropValue = false;
          replyDropped.resolve();
          return;
        }
        if (Array.isArray(options)) origPost(message, options);
        else origPost(message, options);
      };

      owner1.accept(ch1.port2);
      await client.connect(ch1.port1);

      const definition = schema([
        table("items", { id: column.integer(), name: column.text() }, { primaryKey: ["id"] }),
      ]);
      const migrating = db.migrate(definition);
      const migrateOutcome = migrating.then(
        (plan) => ({ ok: true as const, plan }),
        (error: unknown) => ({ ok: false as const, error }),
      );

      // Owner 1 commits migrate(), reply is dropped, Owner 1 closes, and client fails over to Owner 2.
      await replyDropped.promise;
      ch1.port2.close();
      await owner1.close();

      owner2 = await openNativeOwner({ backend: sharedBackend });
      let owner2AdminCalls = 0;
      const origAdmin = owner2.engine.admin.bind(owner2.engine);
      owner2.engine.admin = (op, args, ctx, session) => {
        if (op === "migrate") owner2AdminCalls++;
        return origAdmin(op, args, ctx, session);
      };
      owner2.accept(ch2.port2);
      await client.reconnect(ch2.port1);

      const result = await migrateOutcome;
      expect(result.ok).toBe(false);
      if (!result.ok) {
        expect(result.error).toBeInstanceOf(SessionLostError);
        expect(classifyError(result.error)).toMatchObject({
          kind: "unknown-outcome",
          retryable: false,
          mayHavePublished: true,
        });
      }
      // Owner 2 must NOT have silently re-executed the migration, while Owner 1's committed table exists.
      expect(owner2AdminCalls).toBe(0);
      expect((await db.describeCatalog()).tables.map((t) => t.name)).toEqual(["items"]);
    } finally {
      ch1.port2.postMessage = origPost;
      await db.close();
      ch1.port1.close();
      ch1.port2.close();
      ch2.port1.close();
      ch2.port2.close();
      await owner1.close();
      await owner2?.close();
    }
  });

  it("4 [P1]: MinnowDatabase survives failed/cancelled importSnapshot(), transitions cleanly on valid importSnapshot(), and exposes inPageDatabase marker", async () => {
    const source = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      expect(Symbol.for("minnow.inPageDatabase") in db).toBe(true);
      expect((db as unknown as Record<symbol, unknown>)[Symbol.for("minnow.inPageDatabase")]).toBe(
        true,
      );

      await source.execute("CREATE TABLE items (id INT PRIMARY KEY, v TEXT)");
      await source.execute("INSERT INTO items VALUES (1, 'from-snapshot')");
      const validBytes = await source.exportSnapshot();

      await db.execute("CREATE TABLE orig (id INT PRIMARY KEY)");
      await db.execute("INSERT INTO orig VALUES (99)");

      // Failed importSnapshot() must NOT brick MinnowDatabase.
      const corrupt = validBytes.slice();
      corrupt[corrupt.length - 1] = (corrupt[corrupt.length - 1] ?? 0) ^ 0xff;
      await expect(db.importSnapshot(corrupt)).rejects.toThrow();

      // Subsequent queries must automatically reconnect and succeed on the same db.
      expect((await db.query("SELECT id FROM orig")).rows()).toEqual([{ id: 99 }]);
      await db.ready();
      expect(db.status).toBe("ready");

      // Cancelled importSnapshotStream() must also leave MinnowDatabase usable.
      const abort = new AbortController();
      const entered = deferred();
      const stalled: AsyncIterable<Uint8Array> = {
        [Symbol.asyncIterator]() {
          return {
            next() {
              entered.resolve();
              return new Promise(() => undefined);
            },
          };
        },
      };
      const importing = db.importSnapshotStream(stalled, { signal: abort.signal });
      const importErr = importing.then(
        () => null,
        (error: unknown) => error,
      );
      await entered.promise;
      abort.abort(new Error("user cancelled"));
      expect(((await importErr) as Error).message).toBe("user cancelled");
      expect((await db.query("SELECT id FROM orig")).rows()).toEqual([{ id: 99 }]);
      expect(db.status).toBe("ready");

      // Valid importSnapshot() must transition status cleanly (never stuck "connecting") and
      // reject ready() with DatabaseReplacedError.
      await db.importSnapshot(validBytes);
      await until(() => db.status === "closed");
      expect(db.status).not.toBe("connecting");
      expect(db.status).toBe("closed");
      await expect(db.ready()).rejects.toBeInstanceOf(DatabaseReplacedError);
    } finally {
      await db.close();
      await source.close();
    }
  });

  it("6 [P1]: OwnerConnector.lifecycle('pagehide' | 'freeze') steps down without self-re-electing, then wakes on later activity", async () => {
    for (const event of ["pagehide", "freeze"] as const) {
      const registry = new FakeLockRegistry();
      const sharedBackend = new MemoryBackend();
      const client = new ProtocolClient();
      const servers: Array<Awaited<ReturnType<typeof openNativeOwner>>> = [];
      let startCount = 0;
      const connector = new OwnerConnector({
        database: `lifecycle-${event}`,
        client,
        locks: registry.context(),
        openBroker: null,
        announcements: false,
        context: () => ({
          kind: "page",
          visible: true,
          platform: { mobile: false },
          superseded: false,
        }),
        startOwner: (init): OwnerHandle => {
          startCount++;
          let resolveStopped!: (reason: StepDown["reason"]) => void;
          const stopped = new Promise<StepDown["reason"]>((resolve) => {
            resolveStopped = resolve;
          });
          const ownerReady = openNativeOwner({ backend: sharedBackend }).then((owner) => {
            servers.push(owner);
            owner.accept(init.clientPort);
            return owner;
          });
          let done = false;
          const stop = async (reason: StepDown["reason"]) => {
            if (done) return;
            done = true;
            const owner = await ownerReady;
            owner.server.stepDown(reason);
            await owner.close();
            resolveStopped(reason);
          };
          return {
            ready: ownerReady.then(() => `owner-${String(startCount)}`),
            stopped,
            lifecycle: () => undefined,
            terminate: () => {
              void stop("closing");
            },
            stepDown: (reason) => stop(reason),
          };
        },
      });
      try {
        await connector.start();
        expect(connector.hosting).toBe(true);
        expect(startCount).toBe(1);

        connector.lifecycle(event);
        await new Promise<void>((resolve) => setTimeout(resolve, 30));

        expect(connector.hosting).toBe(false);
        expect(startCount).toBe(1);

        // Later request activity wakes the suspended connector and re-elects cleanly.
        const result = await client.query("SELECT 1 AS n");
        expect(result.rows()).toEqual([[1]]);
        expect(connector.hosting).toBe(true);
        expect(startCount).toBe(2);
      } finally {
        connector.close();
        client.close();
        for (const owner of servers) await owner.close();
      }
    }
  });

  it("7 [P1]: SupersededError is surfaced by ready(), new calls, and active liveQuery stores while preserving unknown-outcome on in-flight writes", async () => {
    const owner = await openNativeOwner({ backend: new MemoryBackend() });
    const registry = new FakeLockRegistry();
    const ownerLocks = registry.context();
    let releaseHostLock!: () => void;
    const hostLockHeld = new Promise<void>((resolve) => {
      void ownerLocks.request(hostLockName("superseded-db"), {}, () => {
        resolve();
        return new Promise<void>((done) => {
          releaseHostLock = done;
        });
      });
    });
    await hostLockHeld;
    let refuseNewer = false;
    const brokerPorts: MessagePort[] = [];
    const ownerPorts: MessagePort[] = [];

    const db = connectNativeClient({
      database: "superseded-db",
      locks: registry.context(),
      lifecycleTarget: null,
      announcements: false,
      startOwner: null,
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      openBroker: () => {
        const ch = new MessageChannel();
        brokerPorts.push(ch.port1, ch.port2);
        ch.port1.onmessage = (event: MessageEvent) => {
          const msg = event.data as { t: string; nonce?: number };
          if (msg.t !== "connect") return;
          const wire = new MessageChannel();
          ownerPorts.push(wire.port1, wire.port2);
          if (!refuseNewer) {
            owner.accept(wire.port2);
          } else {
            wire.port2.onmessage = () => {
              wire.port2.postMessage({
                t: "refused",
                reason: "version",
                ownerProtocol: PROTOCOL_VERSION + 1,
                ownerBuild: "newer-build",
              });
            };
          }
          ch.port1.postMessage(
            {
              t: "port",
              ownerId: refuseNewer ? "newer-owner" : "owner-1",
              nonce: msg.nonce,
              port: wire.port1,
            },
            [wire.port1],
          );
        };
        return ch.port2;
      },
    });

    try {
      await db.ready();
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
      await db.execute("INSERT INTO t VALUES (1)");

      const live = db.liveQuery<{ id: number }>("SELECT id FROM t");
      const unsub = live.subscribe(() => undefined);
      await until(() => live.getSnapshot().status === "ready");
      expect(live.getSnapshot().rows).toEqual([{ id: 1 }]);

      // Now switch broker to point to a newer protocol owner and step down the old owner.
      refuseNewer = true;
      owner.server.stepDown("superseded");

      await until(() => db.status === "superseded");
      await until(() => live.getSnapshot().status === "error");

      const liveSnap = live.getSnapshot();
      expect(liveSnap.status).toBe("error");
      if (liveSnap.status === "error") {
        expect(liveSnap.error).toBeInstanceOf(SupersededError);
        expect(classifyError(liveSnap.error)).toMatchObject({
          kind: "superseded",
          retryable: false,
          mayHavePublished: false,
        });
      }

      await expect(db.ready()).rejects.toBeInstanceOf(SupersededError);
      await expect(db.query("SELECT 1")).rejects.toBeInstanceOf(SupersededError);

      unsub();
      await live.close();
    } finally {
      await db.close();
      releaseHostLock();
      for (const p of brokerPorts) p.close();
      for (const p of ownerPorts) p.close();
      await owner.close();
    }

    // Verify already-sent mutation fails with OutcomeUnknownError (mayHavePublished: true) on markSuperseded().
    const raw = new ProtocolClient();
    const ch = new MessageChannel();
    const silentOwner = await openNativeOwner({ backend: new MemoryBackend() });
    const origPost = ch.port2.postMessage.bind(ch.port2);
    try {
      silentOwner.accept(ch.port2);
      await raw.connect(ch.port1);
      await raw.query("CREATE TABLE m (id INT PRIMARY KEY)");
      // Swallow replies after setup so the write remains sent & unanswered.
      ch.port2.postMessage = () => undefined;
      const write = raw.query("INSERT INTO m VALUES (1)", [], { mutation: true });
      const writeErr = write.then(
        () => null,
        (error: unknown) => error,
      );
      await Promise.resolve();
      raw.markSuperseded(PROTOCOL_VERSION + 1);
      const err = await writeErr;
      expect(err).toBeInstanceOf(OutcomeUnknownError);
      expect(classifyError(err).mayHavePublished).toBe(true);
    } finally {
      ch.port2.postMessage = origPost;
      raw.close();
      ch.port1.close();
      ch.port2.close();
      await silentOwner.close();
    }
  });

  it("8 [P1]: client.close() during in-flight reindex and snapshotImportFinish reports OutcomeUnknownError (mayHavePublished: true)", async () => {
    // 8a: reindex
    const owner1 = await openNativeOwner({ backend: new MemoryBackend() });
    const ch1 = new MessageChannel();
    const raw1 = new ProtocolClient();
    const db1 = new MinnowDatabaseClient(raw1, { ready: Promise.resolve() });
    const origPost1 = ch1.port2.postMessage.bind(ch1.port2);
    try {
      owner1.accept(ch1.port2);
      await raw1.connect(ch1.port1);
      await db1.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
      await db1.execute("CREATE INDEX idx_t_v ON t (v)");
      ch1.port2.postMessage = () => undefined;

      const reindexing = db1.reindex("t", "idx_t_v");
      const caught = reindexing.then(
        () => null,
        (error: unknown) => error,
      );
      await Promise.resolve();
      raw1.close();
      const err = await caught;
      expect(err).toBeInstanceOf(OutcomeUnknownError);
      expect(classifyError(err).mayHavePublished).toBe(true);
    } finally {
      ch1.port2.postMessage = origPost1;
      await db1.close();
      ch1.port1.close();
      ch1.port2.close();
      await owner1.close();
    }

    // 8b: snapshotImportFinish
    const src = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const owner2 = await openNativeOwner({ backend: new MemoryBackend() });
    const ch2 = new MessageChannel();
    const raw2 = new ProtocolClient();
    const origPost2 = ch2.port2.postMessage.bind(ch2.port2);
    const finishIntercepted = deferred();
    try {
      await src.execute("CREATE TABLE s (id INT PRIMARY KEY)");
      await src.execute("INSERT INTO s VALUES (1)");
      const snapBytes = await src.exportSnapshot();

      owner2.accept(ch2.port2);
      await raw2.connect(ch2.port1);
      const origOnMsg = ch2.port2.onmessage;
      ch2.port2.onmessage = (event: MessageEvent) => {
        const msg = event.data as { t?: string; op?: string };
        if (msg.t === "admin" && msg.op === "snapshotImportFinish") {
          finishIntercepted.resolve();
          return; // Hold finish unanswered while client closes.
        }
        origOnMsg?.call(ch2.port2, event);
      };

      const importing = raw2.importSnapshot(snapBytes);
      const caught = importing.then(
        () => null,
        (error: unknown) => error,
      );
      await finishIntercepted.promise;
      raw2.close();
      const err = await caught;
      expect(err).toBeInstanceOf(OutcomeUnknownError);
      expect(classifyError(err).mayHavePublished).toBe(true);
    } finally {
      ch2.port2.postMessage = origPost2;
      raw2.close();
      ch2.port1.close();
      ch2.port2.close();
      await owner2.close();
      await src.close();
    }
  });

  it("9 [P1]: db.close() aborts stalled importSnapshotStream() and does not deadlock on blocked write inside transaction", async () => {
    // 9a: stalled importSnapshotStream
    const db1 = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const entered = deferred();
      const stalled: AsyncIterable<Uint8Array> = {
        [Symbol.asyncIterator]() {
          return {
            next() {
              entered.resolve();
              return new Promise(() => undefined);
            },
          };
        },
      };
      const importing = db1.importSnapshotStream(stalled);
      const importErr = importing.then(
        () => null,
        (error: unknown) => error,
      );
      await entered.promise;
      await db1.close();
      expect(await importErr).toBeInstanceOf(ClientClosedError);
    } finally {
      await db1.close();
    }

    // 9b: blocked write queued behind open write transaction resolves cleanly when db.close()
    // rolls back the open transaction (no deadlock; row 1 rolled back, row 2 committed).
    const backend9b = new MemoryBackend();
    const db2 = await MinnowDatabase.open({ backend: backend9b });
    try {
      await db2.execute("CREATE TABLE t (id INT PRIMARY KEY)");
      let blockedStatus = "pending";
      const txResult = db2
        .transaction(async (tx) => {
          await tx.execute("INSERT INTO t VALUES (1)");
          // Queued behind tx's writer turn on the owner!
          const blocked = db2.execute("INSERT INTO t VALUES (2)").then(
            () => "ok",
            (error: unknown) => (error as Error).name,
          );
          await db2.close();
          blockedStatus = await blocked;
        })
        .then(
          () => null,
          (error: unknown) => error,
        );
      expect(await txResult).toBeInstanceOf(ClientClosedError);
      expect(blockedStatus).toBe("ok");
    } finally {
      await db2.close();
    }
    const verify9b = await MinnowDatabase.open({ backend: backend9b });
    try {
      expect((await verify9b.query("SELECT id FROM t ORDER BY id")).rows()).toEqual([{ id: 2 }]);
    } finally {
      await verify9b.close();
    }

    // 9c (Opus Probe A): db.close() during an open transaction flushes independent in-flight
    // writes and reads cleanly instead of turning them into OutcomeUnknownError.
    for (const readOnly of [true, false] as const) {
      const backendProbeA = new MemoryBackend();
      const db3 = await MinnowDatabase.open({ backend: backendProbeA });
      try {
        await db3.execute("CREATE TABLE u (id INT PRIMARY KEY)");
        const txEntered = deferred();
        const tx = db3
          .transaction(
            async (t) => {
              await t.query("SELECT 1");
              txEntered.resolve();
              await new Promise<void>((resolve) => setTimeout(resolve, 50));
            },
            { readOnly },
          )
          .then(
            () => "committed",
            (error: unknown) => error,
          );
        await txEntered.promise;

        const writeOutcome = db3.execute("INSERT INTO u VALUES (7)").then(
          () => "ok",
          (error: unknown) => error,
        );
        const readOutcome = db3.query<{ n: number }>("SELECT 42 AS n").then(
          (res) => res.rows(),
          (error: unknown) => error,
        );

        await db3.close();
        expect(await writeOutcome).toBe("ok");
        expect(await readOutcome).toEqual([{ n: 42 }]);
        expect(await tx).toBeInstanceOf(ClientClosedError);
      } finally {
        await db3.close();
      }
      const verifyA = await MinnowDatabase.open({ backend: backendProbeA });
      try {
        expect((await verifyA.query("SELECT id FROM u ORDER BY id")).rows()).toEqual([{ id: 7 }]);
      } finally {
        await verifyA.close();
      }
    }
  });

  it("10 [P1]: liveQuery subscribed before connect() receives startup giveUp() error and settles refresh()", async () => {
    const client = new ProtocolClient();
    const db = new MinnowDatabaseClient(client, { ready: new Promise(() => undefined) });
    const silent = new MessageChannel();
    try {
      const store = db.liveQuery("SELECT 1 AS n");
      const unsub = store.subscribe(() => undefined);
      const refreshing = store.refresh();

      // Attempt a connect that bumps #generation from 0 -> 1 and then aborts/gives up.
      const abort = new AbortController();
      const connecting = client.connect(silent.port1, abort.signal).catch(() => undefined);
      abort.abort();
      await connecting;

      client.giveUp("no owner reachable at startup");

      await refreshing;
      const snap = store.getSnapshot();
      expect(snap.status).toBe("error");
      if (snap.status === "error") {
        expect(snap.error).toBeInstanceOf(OwnerUnreachableError);
      }

      unsub();
      await store.close();
    } finally {
      await db.close();
      silent.port1.close();
      silent.port2.close();
    }
  });

  it("11 [P1]: early-closed cursor immediately releases owner-side stream.posted frames (outstandingFrames === 0)", async () => {
    const owner = await openNativeOwner({ backend: new MemoryBackend() });
    const ch = new MessageChannel();
    const client = new ProtocolClient();
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    try {
      owner.accept(ch.port2);
      await client.connect(ch.port1);
      await db.execute("CREATE TABLE big (id INT PRIMARY KEY, pad TEXT)");
      const pad = "x".repeat(4000);
      await db.transaction(async (tx) => {
        for (let i = 1; i <= 40; i++) await tx.execute("INSERT INTO big VALUES ($1, $2)", [i, pad]);
      });

      // 11a: Early close while stream is STILL running on the owner (prefetchBytes < total result)
      // must release stream.posted immediately before await cursor.close() even returns!
      let baselineBytes: number | null = null;
      for (let round = 0; round < 5; round++) {
        const cursor = db.cursor("SELECT id, pad FROM big ORDER BY id", [], {
          frameRows: 2,
          prefetchBytes: 16 * 1024,
        });
        const first = await cursor.next();
        expect(first.done).toBe(false);
        await cursor.close();
        expect(owner.server.stats.outstandingFrames).toBe(0);
        // Capture baseline after round 0 (once query plan is cached) and prove zero growth across rounds.
        if (baselineBytes === null) baselineBytes = owner.governor.usedBytes;
        else expect(owner.governor.usedBytes).toBe(baselineBytes);
      }
      // 11b: Early close after stream already finished prefetching all frames into stream.posted.
      {
        const cursor = db.cursor("SELECT id, pad FROM big ORDER BY id", [], {
          frameRows: 2,
          prefetchBytes: 256 * 1024,
        });
        const first = await cursor.next();
        expect(first.done).toBe(false);
        await cursor.close();
        await db.storageStats(); // Zero-frame FIFO barrier for the cancel signal
        expect(owner.server.stats.outstandingFrames).toBe(0);
      }
      expect(owner.governor.usedBytes).toBe(baselineBytes);
    } finally {
      await db.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }
  });

  it("12 [P1/P2/P3]: Safari ReadableStream fallback, liveEnded defer during slow decode, un-iterated cursor cleanup, cursor replacement error, and ClientClosedError on liveStore", async () => {
    // 12A: Safari/WebKit ReadableStream (has getReader, NO Symbol.asyncIterator)
    const src = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const dst = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await src.execute("CREATE TABLE r (id INT PRIMARY KEY)");
      await src.execute("INSERT INTO r VALUES (7)");
      const bytes = await src.exportSnapshot();

      let lockReleased = false;
      let chunkSent = false;
      const safariStream = {
        getReader() {
          return {
            read() {
              if (!chunkSent) {
                chunkSent = true;
                return Promise.resolve({ done: false as const, value: bytes });
              }
              return Promise.resolve({ done: true as const, value: undefined });
            },
            cancel() {
              return Promise.resolve();
            },
            releaseLock() {
              lockReleased = true;
            },
          };
        },
      } as unknown as AsyncIterable<Uint8Array>;

      await dst.importSnapshotStream(safariStream);
      expect(lockReleased).toBe(true);
    } finally {
      await dst.close();
      await src.close();
    }

    // 12B: liveEnded while state.delivering === true defers resubscribe until decode finishes
    const owner = await openNativeOwner({ backend: new MemoryBackend() });
    const ch = new MessageChannel();
    const client = new ProtocolClient();
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    try {
      owner.accept(ch.port2);
      await client.connect(ch.port1);
      await db.execute("CREATE TABLE lv (id INT PRIMARY KEY)");
      await db.execute("INSERT INTO lv VALUES (1)");

      const origPort1Post = ch.port1.postMessage.bind(ch.port1);
      let subscribeCount = 0;
      let lastSubSeq = -1;
      ch.port1.postMessage = (
        message: unknown,
        options?: Transferable[] | StructuredSerializeOptions,
      ) => {
        const msg = message as { t?: string; seq?: number };
        if (msg.t === "subscribe") {
          subscribeCount++;
          lastSubSeq = msg.seq ?? -1;
        }
        if (Array.isArray(options)) origPort1Post(message, options);
        else origPort1Post(message, options);
      };

      const decodeEntered = deferred();
      const releaseDecode = deferred();
      const store = db.liveQuery("SELECT id FROM lv", [], {
        decode: async (res) => {
          decodeEntered.resolve();
          await releaseDecode.promise;
          return res.rows();
        },
      });
      const unsub = store.subscribe(() => undefined);
      await decodeEntered.promise;
      expect(subscribeCount).toBe(1);

      // Inject liveEnded while decode is still in flight: must NOT spin-resubscribe yet!
      ch.port2.postMessage({ t: "liveEnded", seq: lastSubSeq, reason: "unacknowledged" });
      await new Promise<void>((resolve) => setTimeout(resolve, 25));
      expect(subscribeCount).toBe(1);

      // Once decode completes, it resubscribes cleanly once.
      releaseDecode.resolve();
      await until(() => subscribeCount === 2);
      expect(subscribeCount).toBe(2);

      unsub();
      await store.close();

      // 12E: LiveStore after close() throws ClientClosedError with "Live store is closed"
      let subErr: unknown;
      try {
        store.subscribe(() => undefined);
      } catch (error) {
        subErr = error;
      }
      expect(subErr).toBeInstanceOf(ClientClosedError);
      expect((subErr as Error).message).toBe("Live store is closed");
      expect(classifyError(subErr).kind).toBe("closed");

      await expect(store.refresh()).rejects.toThrow("Live store is closed");
      await expect(store.refresh()).rejects.toBeInstanceOf(ClientClosedError);

      let iterErr: unknown;
      try {
        store[Symbol.asyncIterator]();
      } catch (error) {
        iterErr = error;
      }
      expect(iterErr).toBeInstanceOf(ClientClosedError);
      expect((iterErr as Error).message).toBe("Live store is closed");

      // 12C: Un-iterated cursor abort cleans up without swallowing error on later next()
      const offline = new ProtocolClient();
      const offlineDb = new MinnowDatabaseClient(offline, { ready: new Promise(() => undefined) });
      const abort = new AbortController();
      const reason = new Error("abort-uniterated");
      const cursor = offlineDb.cursor("SELECT id FROM lv", [], { signal: abort.signal });
      abort.abort(reason);
      await until(() => offline.pendingCount === 0);
      await expect(cursor.next()).rejects.toBe(reason);
      await offlineDb.close();
    } finally {
      await db.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }

    // 12D: Cursor interrupted by successful importSnapshot() fails with DatabaseReplacedError
    // (and failed importSnapshot() fails cursor with SessionLostError("cursor"), no "send ROLLBACK")
    const snapSrc = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const targetDb = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await snapSrc.execute("CREATE TABLE t (id INT PRIMARY KEY)");
      await snapSrc.execute("INSERT INTO t VALUES (100)");
      const goodSnap = await snapSrc.exportSnapshot();

      await targetDb.execute("CREATE TABLE big (id INT PRIMARY KEY, v TEXT)");
      for (let i = 1; i <= 20; i++)
        await targetDb.execute("INSERT INTO big VALUES ($1, $2)", [i, "x".repeat(500)]);

      // Failed import: cursor fails with SessionLostError("cursor"), no "send ROLLBACK"
      const c1 = targetDb.cursor("SELECT id, v FROM big ORDER BY id", [], {
        frameRows: 1,
        prefetchBytes: 1024,
      });
      expect((await c1.next()).done).toBe(false);
      const badSnap = goodSnap.slice();
      badSnap[badSnap.length - 1] = (badSnap[badSnap.length - 1] ?? 0) ^ 1;
      await expect(targetDb.importSnapshot(badSnap)).rejects.toThrow();
      let c1Err: unknown;
      try {
        while (!(await c1.next()).done) {
          /* drain buffered prefix */
        }
      } catch (error) {
        c1Err = error;
      }
      expect(c1Err).toBeInstanceOf(SessionLostError);
      expect((c1Err as Error).message).not.toContain("ROLLBACK");
      await c1.close();

      // Wait for MinnowDatabase auto-reconnect after failed import, then test valid import.
      await targetDb.ready();
      const c2 = targetDb.cursor("SELECT id, v FROM big ORDER BY id", [], {
        frameRows: 1,
        prefetchBytes: 1024,
      });
      expect((await c2.next()).done).toBe(false);
      await targetDb.importSnapshot(goodSnap);
      await until(() => targetDb.status === "closed");
      let c2Err: unknown;
      try {
        while (!(await c2.next()).done) {
          /* drain buffered prefix */
        }
      } catch (error) {
        c2Err = error;
      }
      expect(c2Err).toBeInstanceOf(DatabaseReplacedError);
      await c2.close();
    } finally {
      await targetDb.close();
      await snapSrc.close();
    }
  });

  it("13 [P3]: resent snapshotImportFinish with cancelled: true refuses with MINNOW_SNAPSHOT_HANDLE, never false-safe CancelledError", async () => {
    const owner = await openNativeOwner({ backend: new MemoryBackend() });
    const ch = new MessageChannel();
    const replies: Array<{ t: string; seq?: number; error?: { code?: string; name?: string } }> =
      [];
    try {
      owner.accept(ch.port2);
      const clientId = "0123456789abcdef0123456789abcdef";
      const welcomed = deferred();
      const answered = deferred();
      ch.port1.onmessage = (event: MessageEvent) => {
        const msg = event.data as {
          t: string;
          seq?: number;
          error?: { code?: string; name?: string };
        };
        replies.push(msg);
        if (msg.t === "welcome") welcomed.resolve();
        if (msg.t === "error" && msg.seq === 1) answered.resolve();
      };
      ch.port1.postMessage({
        t: "hello",
        databaseId: null,
        protocol: PROTOCOL_VERSION,
        build: "test",
        clientId,
        livenessLock: `client:${clientId}`,
        previousOwnerId: null,
        generation: 2,
      });
      await welcomed.promise;

      // Resend a snapshotImportFinish from generation 1 with retry: true AND cancelled: true.
      ch.port1.postMessage({
        t: "admin",
        op: "snapshotImportFinish",
        args: ["stale-handle"],
        seq: 1,
        sentAtMs: Date.now(),
        resolvedThrough: 0,
        live: false,
        resendable: false,
        retry: true,
        cancelled: true,
        generation: 1,
      });
      await answered.promise;

      const reply = replies.find((m) => m.t === "error" && m.seq === 1);
      expect(reply?.error?.name).toBe("SnapshotHandleError");
      expect(reply?.error?.name).not.toBe("CancelledError");
    } finally {
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }
  });

  it("14 [P3]: retireSession(session, { force: true }) clears hasPins and prevents late non-idle replies from re-pinning", async () => {
    const owner = await publicOwner();
    const post = owner.channel.port2.postMessage.bind(owner.channel.port2);
    const heldMessages: Array<{
      message: unknown;
      options?: Transferable[] | StructuredSerializeOptions;
    }> = [];
    let holdReplies = false;
    try {
      await owner.client.query("CREATE TABLE p (id INT PRIMARY KEY)");
      await owner.client.begin(1);
      expect(owner.client.hasPins).toBe(true);

      // Hold the reply for an in-transaction statement so a non-abandoned pending request exists.
      holdReplies = true;
      owner.channel.port2.postMessage = (
        message: unknown,
        options?: Transferable[] | StructuredSerializeOptions,
      ) => {
        if (holdReplies) {
          heldMessages.push(options === undefined ? { message } : { message, options });
          return;
        }
        if (Array.isArray(options)) post(message, options);
        else post(message, options);
      };

      const stmt = owner.client.query("INSERT INTO p VALUES (1)", [], { session: 1 });
      await until(() => heldMessages.length > 0);

      // Default retireSession still refuses non-abandoned pending requests.
      expect(() => owner.client.retireSession(1)).toThrow(
        "A callback session still has pending requests",
      );

      // Forced error-path retirement clears local session pins immediately and blocks re-insertion.
      owner.client.retireSession(1, { force: true });
      expect(owner.client.hasPins).toBe(false);

      // Deliver the held non-idle reply (`transaction: "open"`): must NOT re-insert session 1!
      holdReplies = false;
      for (const held of heldMessages.splice(0)) {
        if (Array.isArray(held.options)) post(held.message, held.options);
        else post(held.message, held.options);
      }
      await stmt;
      expect(owner.client.hasPins).toBe(false);
    } finally {
      owner.channel.port2.postMessage = post;
      await owner.close();
    }
  });
});
