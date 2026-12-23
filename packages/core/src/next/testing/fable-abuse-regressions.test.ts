/**
 * Regression suite for userland bugs discovered during Round 1 adversarial real-browser QA:
 *
 * - P1-1: Non-string SQL / non-array params rejected immediately with TypeError (never hang or wedge tx).
 * - P1-2: Standalone cursors open lazily, abort stops immediately without draining buffered frames,
 *         and explicit `compact()` fails fast under exhausted cursor memory instead of hanging.
 * - P2-5: Concurrent bursts (>256 non-cursor queries) queue cleanly up to 4096 instead of throwing RangeError.
 * - P2-10: Constraint errors expose human-readable `tableName`, `columnName`, `constraintName`, `indexName`.
 * - P3-11: `TransactionIdleTimeoutError` reports the effective default timeout (30000 ms), never 0 ms.
 */
import { describe, expect, it } from "vitest";
import {
  CheckViolationError,
  ClosedSetViolationError,
  ForeignKeyViolationError,
  NotNullViolationError,
  RestrictViolationError,
  UniqueViolationError,
} from "../access/modify.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import {
  defaultErrorRegistry,
  fromWireError,
  toWireError,
  TransactionIdleTimeoutError,
} from "../owner/errors.js";
import { parseClientMessage, ProtocolError } from "../owner/protocol.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { parkRest } from "./cursor-caller-wait.test-support.js";

describe("Round 1 adversarial userland QA regressions", () => {
  it("P1-1: rejects non-string SQL and non-array params with TypeError without wedging transactions", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL)");

      for (const badSql of [null, undefined, 123, { sql: "SELECT 1" }]) {
        await expect(db.query(badSql as unknown as string)).rejects.toThrow(TypeError);
        await expect(db.execute(badSql as unknown as string)).rejects.toThrow(TypeError);
        await expect(db.prepare(badSql as unknown as string)).rejects.toThrow(TypeError);
        await expect(db.explain(badSql as unknown as string)).rejects.toThrow(TypeError);
        expect(() => db.cursor(badSql as unknown as string)).toThrow(TypeError);
        expect(() => db.liveQuery(badSql as unknown as string)).toThrow(TypeError);
      }

      await expect(db.query("SELECT $1", "not-an-array" as unknown as readonly [])).rejects.toThrow(
        TypeError,
      );
      expect(() => db.cursor("SELECT $1", 42 as unknown as readonly [])).toThrow(TypeError);
      expect(() => db.liveQuery("SELECT $1", {} as unknown as readonly [])).toThrow(TypeError);

      // Inside a transaction, passing null SQL rejects cleanly and never wedges the write lock.
      await db.transaction(async (tx) => {
        await tx.execute("INSERT INTO items VALUES (1, 'before')");
        await expect(tx.execute(null as unknown as string)).rejects.toThrow(TypeError);
        await tx.execute("INSERT INTO items VALUES (2, 'after')");
      });

      const rows = (await db.query("SELECT id, label FROM items ORDER BY id")).rows();
      expect(rows).toEqual([
        { id: 1, label: "before" },
        { id: 2, label: "after" },
      ]);

      // Protocol parser also refuses malformed statement/prepare/subscribe payloads.
      expect(() =>
        parseClientMessage({
          t: "statement",
          seq: 1,
          session: 0,
          text: 123,
          prepared: null,
          knownColumnsVersion: -1,
          params: [],
          result: { windowBytes: 65536, frameRows: null, wantRows: true, buffered: true },
        }),
      ).toThrow(ProtocolError);
      expect(() => parseClientMessage({ t: "prepare", seq: 2, session: 0, text: null })).toThrow(
        ProtocolError,
      );
      expect(() => parseClientMessage({ t: "subscribe", seq: 3, text: 42, params: [] })).toThrow(
        ProtocolError,
      );
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("P1-2: standalone cursors are lazy, abort stops immediately after arrival, and compact fails fast under cursor pressure", async () => {
    const owner = await publicOwner({ capBytes: 32 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE big (id INTEGER PRIMARY KEY, body TEXT NOT NULL)");
      const pad = "x".repeat(4000);
      for (let base = 0; base < 600; base += 100) {
        await db.insert(
          "big",
          Array.from({ length: 100 }, (_, i) => ({
            id: base + i + 1,
            body: `${String(base + i)}-${pad}`,
          })),
        );
      }

      // 50 un-iterated standalone cursors must NOT open server work or exhaust memory.
      const beforeStats = await db.memoryStats();
      const uniterated = Array.from({ length: 50 }, () =>
        db.cursor("SELECT id, body FROM big ORDER BY id"),
      );
      const afterStats = await db.memoryStats();
      expect(afterStats.usedBytes).toBeLessThanOrEqual(beforeStats.usedBytes + 1024 * 1024);
      // Writes & queries work smoothly alongside un-iterated cursors.
      await db.execute("UPDATE big SET body = 'updated' WHERE id = 1");
      expect(uniterated.length).toBe(50);

      // Aborting a cursor after its first frame arrives must NOT deliver already-buffered frames.
      const aborter = new AbortController();
      const streaming = db.cursor("SELECT id, body FROM big ORDER BY id", [], {
        frameRows: 10,
        prefetchBytes: 2 << 20,
        signal: aborter.signal,
      });
      const first = await streaming.next();
      expect(first.done).toBe(false);
      // Give the server a tick to prefetch additional frames into the client queue.
      await new Promise((resolve) => setTimeout(resolve, 30));
      aborter.abort(new DOMException("Stopped by caller", "AbortError"));
      await expect(streaming.next()).rejects.toThrow(/Stopped by caller|AbortError/i);
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("P1-2: explicit compact() fails fast with MemoryAdmissionError instead of hanging when parked cursors exhaust memory", async () => {
    const owner = await publicOwner({ capBytes: 24 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const parkAbort = new AbortController();
    const parked: Array<ReturnType<typeof db.cursor>> = [];
    try {
      await db.execute("CREATE TABLE blobs (id INTEGER PRIMARY KEY, body TEXT NOT NULL)");
      const pad = "z".repeat(16_000);
      for (let base = 0; base < 200; base += 50) {
        await db.insert(
          "blobs",
          Array.from({ length: 50 }, (_, i) => ({
            id: base + i + 1,
            body: `${String(base + i)}-${pad}`,
          })),
        );
      }
      await db.execute("DELETE FROM blobs WHERE id % 2 = 0");

      // Park active sorted cursors until admission refuses so governor headroom is exhausted.
      let hitCap = false;
      for (let i = 0; i < 32; i++) {
        const cur = db.cursor("SELECT id, body FROM blobs ORDER BY body DESC", [], {
          frameRows: 8,
          prefetchBytes: 4 << 20,
          signal: parkAbort.signal,
        });
        try {
          const step = await cur.next();
          if (!step.done) parked.push(cur);
        } catch (error) {
          if (error instanceof MemoryAdmissionError) {
            hitCap = true;
            break;
          }
          throw error;
        }
      }
      expect(hitCap).toBe(true);
      expect(parked.length).toBeGreaterThan(0);

      // Explicit compact() must fail fast with MemoryAdmissionError instead of hanging.
      await expect(db.compact()).rejects.toThrow(MemoryAdmissionError);

      for (const cur of parked.splice(0)) await cur.close();
      // Subsequent write and compact succeed cleanly once parked cursors close.
      await db.execute("UPDATE blobs SET body = 'ok' WHERE id = 1");
      const report = await db.compact();
      expect(report.bytesAfter).toBeGreaterThanOrEqual(0);
    } finally {
      parkAbort.abort();
      for (const cur of parked.splice(0)) await cur.close().catch(() => undefined);
      await db.close();
      await owner.close();
    }
  });

  it("P2-5: Promise.all of 500 concurrent queries queues cleanly without RangeError", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      const results = await Promise.all(
        Array.from({ length: 500 }, (_, i) => db.query<{ n: number }>("SELECT $1::int AS n", [i])),
      );
      expect(results).toHaveLength(500);
      expect(results[0]?.rows()[0]?.n).toBe(0);
      expect(results[499]?.rows()[0]?.n).toBe(499);
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("P2-10: constraint errors include human-readable tableName, columnName, and constraintName", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TYPE mood AS ENUM ('happy', 'sad')");
      await db.execute(`
        CREATE TABLE parents (
          id INTEGER PRIMARY KEY,
          email TEXT NOT NULL CONSTRAINT parents_email_uniq UNIQUE,
          age INTEGER CONSTRAINT parents_age_pos CHECK (age > 0),
          state mood NOT NULL
        )
      `);
      await db.execute(`
        CREATE TABLE children (
          id INTEGER PRIMARY KEY,
          parent_id INTEGER NOT NULL CONSTRAINT children_parent_fk REFERENCES parents(id) ON DELETE RESTRICT
        )
      `);
      await db.execute("INSERT INTO parents VALUES (1, 'a@b.com', 25, 'happy')");
      await db.execute("INSERT INTO children VALUES (10, 1)");

      // Unique violation
      let caught: unknown;
      try {
        await db.execute("INSERT INTO parents VALUES (2, 'a@b.com', 30, 'happy')");
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(UniqueViolationError);
      expect((caught as UniqueViolationError).tableName).toBe("parents");
      expect((caught as UniqueViolationError).indexName).toBe("parents_email_key");
      expect((caught as UniqueViolationError).constraintName).toBe("parents_email_key");
      expect((caught as UniqueViolationError).columnName).toBe("email");
      expect((caught as UniqueViolationError).message).toContain("parents_email_key");
      expect((caught as UniqueViolationError).message).toContain("parents");
      // Wire round-trip preserves all new fields
      const wireUnique = fromWireError(
        toWireError(caught),
        defaultErrorRegistry,
      ) as UniqueViolationError;
      expect(wireUnique.tableName).toBe("parents");
      expect(wireUnique.constraintName).toBe("parents_email_key");

      // Not-null violation
      caught = undefined;
      try {
        await db.execute("INSERT INTO parents VALUES (3, NULL, 30, 'happy')");
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(NotNullViolationError);
      expect((caught as NotNullViolationError).tableName).toBe("parents");
      expect((caught as NotNullViolationError).columnName).toBe("email");
      expect((caught as NotNullViolationError).message).toContain('"email"');
      expect((caught as NotNullViolationError).message).toContain('"parents"');

      // Check violation
      caught = undefined;
      try {
        await db.execute("INSERT INTO parents VALUES (4, 'c@d.com', -5, 'happy')");
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(CheckViolationError);
      expect((caught as CheckViolationError).tableName).toBe("parents");
      expect((caught as CheckViolationError).constraintName).toBe("parents_age_pos");
      expect((caught as CheckViolationError).message).toContain("parents_age_pos");
      expect((caught as CheckViolationError).message).toContain("parents");

      // ClosedSetViolationError names and wire round-trip
      const closedErr = new ClosedSetViolationError(1, 4, 0, {
        tableName: "parents",
        columnName: "state",
      });
      expect(closedErr.tableName).toBe("parents");
      expect(closedErr.columnName).toBe("state");
      expect(closedErr.message).toContain('"state"');
      expect(closedErr.message).toContain('"parents"');
      const wireClosed = fromWireError(
        toWireError(closedErr),
        defaultErrorRegistry,
      ) as ClosedSetViolationError;
      expect(wireClosed).toBeInstanceOf(ClosedSetViolationError);
      expect(wireClosed.tableName).toBe("parents");
      expect(wireClosed.columnName).toBe("state");

      // Foreign key missing parent violation
      caught = undefined;
      try {
        await db.execute("INSERT INTO children VALUES (11, 999)");
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(ForeignKeyViolationError);
      expect((caught as ForeignKeyViolationError).tableName).toBe("children");
      expect((caught as ForeignKeyViolationError).constraintName).toBe("children_parent_fk");
      expect((caught as ForeignKeyViolationError).message).toContain("children_parent_fk");

      // Foreign key RESTRICT violation on parent delete
      caught = undefined;
      try {
        await db.execute("DELETE FROM parents WHERE id = 1");
      } catch (error) {
        caught = error;
      }
      expect(
        caught instanceof RestrictViolationError || caught instanceof ForeignKeyViolationError,
      ).toBe(true);
      const fkErr = caught as RestrictViolationError | ForeignKeyViolationError;
      expect(fkErr.tableName).toBe("parents");
      expect(fkErr.constraintName).toBe("children_parent_fk");
      expect(fkErr.message).toContain("children_parent_fk");
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("P3-11: TransactionIdleTimeoutError reports the effective default 30000 ms timeout instead of 0 ms", async () => {
    const { openOwner } = await import("../owner/native-boot.js");
    const owner = await openOwner({ backend: new MemoryBackend() });
    try {
      const session = owner.engine.openSession("test-client", 0);
      const signal = new AbortController().signal;
      await session.begin(false, signal);
      session.expire();
      const planned = session.plan("SELECT 1");
      const run = session.run(planned, [], {
        signal,
        request: null,
        windowBytes: 65536,
        frameRows: null,
      });
      let caught: unknown;
      try {
        await run.done;
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(TransactionIdleTimeoutError);
      expect((caught as TransactionIdleTimeoutError).timeoutMs).toBe(30_000);
      expect((caught as TransactionIdleTimeoutError).message).toContain("30000 ms");
      expect((caught as TransactionIdleTimeoutError).message).not.toContain("than 0 ms");
      session.close();
    } finally {
      await owner.close();
    }
  });

  it("R2 P1-1: compact() with multi-run indexes fails fast under exhausted parked-cursor memory", async () => {
    const owner = await publicOwner({ capBytes: 24 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const parkAbort = new AbortController();
    const parked: Array<ReturnType<typeof db.cursor>> = [];
    try {
      await db.execute(
        "CREATE TABLE big_idx (id INTEGER PRIMARY KEY, k TEXT NOT NULL, pad TEXT NOT NULL)",
      );
      await db.execute("CREATE INDEX big_idx_k ON big_idx (k)");
      const pad = "q".repeat(2000);
      for (let batch = 0; batch < 10; batch++) {
        await db.insert(
          "big_idx",
          Array.from({ length: 120 }, (_, i) => {
            const id = batch * 120 + i + 1;
            return { id, k: `k-${String(id % 50)}`, pad: `${String(id)}-${pad}` };
          }),
        );
      }

      // Park sorted cursors until admission refuses so governor headroom is exhausted.
      let hitCap = false;
      for (let i = 0; i < 32; i++) {
        const cur = db.cursor("SELECT id, k, pad FROM big_idx ORDER BY pad DESC", [], {
          frameRows: 256,
          prefetchBytes: 4 << 20,
          signal: parkAbort.signal,
        });
        try {
          const step = await cur.next();
          if (!step.done) parked.push(cur);
        } catch (error) {
          if (error instanceof MemoryAdmissionError) {
            hitCap = true;
            break;
          }
          throw error;
        }
      }
      expect(hitCap).toBe(true);
      expect(parked.length).toBeGreaterThan(0);
      // Rows that wait for a flush: opening a cursor may have flushed the ones before.
      for (const cur of parked.splice(1)) await cur.close();
      for (let from = 5000; from < 5400; from += 50)
        await db.insert(
          "big_idx",
          Array.from({ length: 50 }, (_, i) => ({ id: from + i, k: "late", pad })),
        );
      const rest = await parkRest(owner.core.harness.governor);

      await expect(db.compact()).rejects.toThrow(MemoryAdmissionError);
      rest();

      for (const cur of parked.splice(0)) await cur.close();
      await db.execute("UPDATE big_idx SET k = 'done' WHERE id = 1");
      const report = await db.compact();
      expect(report.bytesAfter).toBeGreaterThanOrEqual(0);
    } finally {
      parkAbort.abort();
      for (const cur of parked.splice(0)) await cur.close().catch(() => undefined);
      await db.close();
      await owner.close();
    }
  });

  it("R2 P1-2: concurrent cross-client DDL never surfaces PlanStaleError on reads or writes", async () => {
    const { openOwner } = await import("../owner/native-boot.js");
    const { ProtocolClient } = await import("../owner/client.js");
    const owner = await openOwner({ backend: new MemoryBackend() });
    const ch1 = new MessageChannel();
    const ch2 = new MessageChannel();
    const p1 = new ProtocolClient();
    const p2 = new ProtocolClient();
    owner.accept(ch1.port2);
    owner.accept(ch2.port2);
    await Promise.all([p1.connect(ch1.port1), p2.connect(ch2.port1)]);
    const db = new MinnowDatabaseClient(p1, { ready: Promise.resolve() });
    const ddlDb = new MinnowDatabaseClient(p2, { ready: Promise.resolve() });
    const stop = { done: false };
    let worker: Promise<void> | null = null;
    let prepIns: Awaited<ReturnType<typeof db.prepare>> | null = null;
    let prepSel: Awaited<ReturnType<typeof db.prepare>> | null = null;
    try {
      await db.execute("CREATE TABLE ps (id INTEGER PRIMARY KEY, title TEXT, n INTEGER DEFAULT 0)");
      await db.insert(
        "ps",
        Array.from({ length: 200 }, (_, i) => ({ id: i + 1, title: `t${String(i)}`, n: 0 })),
      );
      prepIns = await db.prepare("INSERT INTO ps (id, title) VALUES ($1, $2)");
      prepSel = await db.prepare("SELECT id, title FROM ps WHERE id = $1");
      const preparedInsert = prepIns;
      const preparedSelect = prepSel;
      let nextId = 10_000;
      const staleErrors: unknown[] = [];

      worker = (async () => {
        let step = 0;
        while (!stop.done) {
          try {
            const k = step++ % 6;
            if (k === 0)
              await db.execute("INSERT INTO ps (id, title) VALUES ($1, $2)", [nextId++, "ins"]);
            else if (k === 1)
              await db.execute("UPDATE ps SET n = n + 1 WHERE id = $1", [(step % 200) + 1]);
            else if (k === 2)
              await db.execute("INSERT INTO ps (id, title) VALUES ($1, 'ret') RETURNING id", [
                nextId++,
              ]);
            else if (k === 3) await preparedInsert.execute([nextId++, "prep"]);
            else if (k === 4) await preparedSelect.query([(step % 200) + 1]);
            else await db.query("SELECT id, title FROM ps WHERE id = $1", [(step % 200) + 1]);
          } catch (error) {
            if (error instanceof Error && error.name === "PlanStaleError") {
              staleErrors.push(error);
            } else {
              throw error;
            }
          }
        }
      })();
      worker.catch(() => undefined);

      for (let i = 0; i < 15; i++) {
        await ddlDb.execute(`CREATE INDEX ps_n_${String(i)} ON ps (n)`);
        await ddlDb.execute(`DROP INDEX ps_n_${String(i)}`);
      }
      stop.done = true;
      await worker;
      worker = null;
      expect(staleErrors).toEqual([]);
      expect((await db.checkIntegrity()).ok).toBe(true);
    } finally {
      stop.done = true;
      if (worker !== null) await worker.catch(() => undefined);
      prepIns?.close();
      prepSel?.close();
      await db.close();
      await ddlDb.close();
      await owner.close();
      ch1.port1.close();
      ch1.port2.close();
      ch2.port1.close();
      ch2.port2.close();
    }
  });

  it("R2 P2-5: abandoned LiveStores are garbage-collected and release CLIENT_LIVE_CAP accounting", async () => {
    const { setFlagsFromString } = await import("node:v8");
    const { runInNewContext } = await import("node:vm");
    const { LiveStore } = await import("../owner/live-store.js");
    setFlagsFromString("--expose_gc");
    const gc = runInNewContext("gc") as () => void;

    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE live_gc (id INTEGER PRIMARY KEY)");
      const spawnAbandoned = async () => {
        for (let i = 0; i < 30; i++) {
          void db.liveQuery("SELECT id FROM live_gc WHERE id = $1", [i]);
        }
        // R3 P2-4: subscribed-then-unsubscribed LiveStores must also be collected (never retained
        // through `#gcToken.abort`'s V8 abort DOMException stack frame).
        const unsubs: Array<() => void> = [];
        for (let i = 30; i < 60; i++) {
          const store = db.liveQuery("SELECT id FROM live_gc WHERE id = $1", [i]);
          unsubs.push(store.subscribe(() => undefined));
        }
        await new Promise((resolve) => setTimeout(resolve, 30));
        for (const unsub of unsubs.splice(0)) unsub();
        // Flush `#scheduleStop()` microtask so `#stop()` runs before GC.
        await new Promise((resolve) => setTimeout(resolve, 10));
      };
      await spawnAbandoned();
      expect(LiveStore.clientUsedBytes(owner.client)).toBeGreaterThan(0);

      // Pump GC + macrotasks so FinalizationRegistry callbacks run.
      for (let round = 0; round < 20; round++) {
        gc();
        await new Promise((resolve) => setTimeout(resolve, 20));
        if (LiveStore.clientUsedBytes(owner.client) === 0) break;
      }
      expect(LiveStore.clientUsedBytes(owner.client)).toBe(0);
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("R2 P2-6: one oversized (>16,384-char) value does not break FTS MATCH or BM25 for other rows", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, body TEXT)");
      await db.insert("docs", [
        { id: 1, title: "normal", body: "espresso grinder copper kettle" },
        { id: 2, title: "oversized", body: `${"word ".repeat(4000)}needleterm` },
        { id: 3, title: "also normal", body: "fresh espresso roast" },
      ]);

      const matched = (
        await db.query<{ id: number }>(
          "SELECT id FROM docs WHERE MATCH(body) AGAINST $1 ORDER BY id",
          ["espresso"],
        )
      ).rows();
      expect(matched).toEqual([{ id: 1 }, { id: 3 }]);

      const scored = (
        await db.query<{ id: number; score: number }>(
          "SELECT id, BM25(body) AGAINST $1 AS score FROM docs WHERE MATCH(body) AGAINST $1 ORDER BY score DESC, id",
          ["espresso"],
        )
      ).rows();
      expect(scored.map((r) => r.id).sort((a, b) => a - b)).toEqual([1, 3]);
      expect(scored.every((r) => Number.isFinite(r.score) && r.score > 0)).toBe(true);
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("R2 P3-7 & P3-19: worker-rehydrated errors are real Error instances and view-dependent RENAME carries SQLSTATE 2BP01", async () => {
    // P3-7: real Error internal slot (survives structuredClone + Error.isError + always has stack)
    const raw = new UniqueViolationError(1, 2, new Uint8Array([1]), {
      tableName: "users",
      indexName: "users_email_key",
    });
    const wire = toWireError(raw);
    delete wire.stack;
    const rehydrated = fromWireError(wire, defaultErrorRegistry);
    expect(rehydrated).toBeInstanceOf(UniqueViolationError);
    expect(rehydrated).toBeInstanceOf(Error);
    expect(typeof rehydrated.stack).toBe("string");
    if ("isError" in Error && typeof (Error as { isError?: unknown }).isError === "function") {
      expect((Error as unknown as { isError(v: unknown): boolean }).isError(rehydrated)).toBe(true);
    }
    const cloned = structuredClone(rehydrated);
    expect(cloned.message).toContain("users_email_key");

    // P3-19: RENAME COLUMN on a column referenced by a view carries SQLSTATE 2BP01
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE base_t (id INTEGER PRIMARY KEY, label TEXT)");
      await db.execute("CREATE VIEW base_v AS SELECT id, label FROM base_t");
      let caught: unknown;
      try {
        await db.execute("ALTER TABLE base_t RENAME COLUMN label TO title");
      } catch (error) {
        caught = error;
      }
      expect(caught).toBeInstanceOf(Error);
      expect((caught as { sqlState?: unknown }).sqlState).toBe("2BP01");
    } finally {
      await db.close();
      await owner.close();
    }
  });

  it("R3 P1-2: SELECT * and RETURNING * under concurrent ADD/DROP COLUMN never throw ProtocolError", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const extra = new MessageChannel();
    owner.server.accept(extra.port1);
    const client2 = new ProtocolClient();
    await client2.connect(extra.port2);
    const db2 = new MinnowDatabaseClient(client2, { ready: Promise.resolve() });
    const stop = { done: false };
    let reader: Promise<void> | null = null;
    let prepStar: Awaited<ReturnType<typeof db.prepare>> | null = null;
    try {
      await db.execute("CREATE TABLE star_ddl (id INTEGER PRIMARY KEY, a TEXT, b INTEGER)");
      await db.insert(
        "star_ddl",
        Array.from({ length: 100 }, (_, i) => ({ id: i + 1, a: `row_${String(i)}`, b: i })),
      );
      prepStar = await db.prepare("SELECT * FROM star_ddl WHERE id = $1");
      const preparedStar = prepStar;
      let nextId = 5_000;
      const errors: unknown[] = [];

      reader = (async () => {
        let step = 0;
        while (!stop.done) {
          try {
            const k = step++ % 6;
            if (k === 0) {
              const res = await db.query("SELECT * FROM star_ddl WHERE id <= 5");
              res.rows();
            } else if (k === 1) {
              const res = await preparedStar.query([(step % 100) + 1]);
              res.rows();
            } else if (k === 2) {
              const id = nextId++;
              const res = await db.execute(
                "INSERT INTO star_ddl (id, a, b) VALUES ($1, $2, $3) RETURNING *",
                [id, "ins", id],
              );
              res.rows();
            } else if (k === 3) {
              const res = await db.execute(
                "UPDATE star_ddl SET b = b + 1 WHERE id = $1 RETURNING *",
                [(step % 50) + 1],
              );
              res.rows();
            } else if (k === 4) {
              const id = nextId++;
              await db.execute("INSERT INTO star_ddl (id, a, b) VALUES ($1, $2, $3)", [
                id,
                "del",
                id,
              ]);
              const res = await db.execute("DELETE FROM star_ddl WHERE id = $1 RETURNING *", [id]);
              res.rows();
            } else {
              const cur = db.cursor("SELECT * FROM star_ddl WHERE id <= 5", [], { frameRows: 2 });
              for await (const chunk of cur) chunk.rows();
            }
          } catch (error) {
            errors.push(error);
          }
        }
      })();
      reader.catch(() => undefined);

      for (let i = 0; i < 12; i++) {
        const col = `extra_${String(i)}`;
        await db2.execute(`ALTER TABLE star_ddl ADD COLUMN ${col} INTEGER DEFAULT 0`);
        await new Promise((resolve) => setTimeout(resolve, 4));
        await db2.execute(`ALTER TABLE star_ddl DROP COLUMN ${col}`);
        await new Promise((resolve) => setTimeout(resolve, 4));
      }
      stop.done = true;
      await reader;
      reader = null;

      expect(errors).toEqual([]);
    } finally {
      stop.done = true;
      if (reader !== null) await reader.catch(() => undefined);
      prepStar?.close();
      await db2.close();
      client2.close();
      extra.port1.close();
      extra.port2.close();
      await db.close();
      await owner.close();
    }
  });
});
