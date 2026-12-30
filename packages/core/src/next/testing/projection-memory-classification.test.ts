/**
 * Memory classification of projections: what fits, what is refused, and with which `overCap`.
 * Law, defects and limits: cursor-caller-wait-memory.test.ts, whose fixtures these share.
 */
import { describe, expect, it } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { Governor } from "../memory/governor.js";
import { classifyError } from "../owner/classify-error.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";
import {
  MiB,
  t,
  TRANSIENT,
  DETERMINISTIC,
  productionOwner,
  fillWide,
  timed,
  parkRest,
  type Db,
  useMemoryWaitHarness,
} from "./cursor-caller-wait.test-support.js";

useMemoryWaitHarness();

describe("projection expression memory classification and warm-cache eviction", () => {
  it("reports zero idle otherWork and classifies the 52..62 MiB band cleanly on an idle 64 MiB owner", async () => {
    // PreparationGovernor forwards permanentBytes, loanedBytes, evictableCacheBytes, and
    // otherWorkHeldBytes, and Governor.otherWorkHeldBytes excludes shared-grant lifetime bytes so
    // idle refusals across 52.5..62 MiB are overCap: true.
    Governor.stallAfterMs = null;
    const opened = await productionOwner(64 * MiB);
    try {
      const ok = await timed(
        "52 MiB repeat",
        opened.db.query(
          `SELECT length(repeat('x', g * ${String(52 * MiB)})) FROM generate_series(1,1) AS g`,
        ),
      );
      expect(ok.error).toBeNull();

      for (const mib of [52.5, 53, 54, 55, 62]) {
        const res = await timed(
          `${String(mib)} MiB repeat`,
          opened.db.query(
            `SELECT length(repeat('x', g * ${String(Math.round(mib * MiB))})) FROM generate_series(1,1) AS g`,
          ),
        );
        expect(res.error, `${String(mib)} MiB`).toMatchObject(DETERMINISTIC);
        expect(classifyError(res.error), `${String(mib)} MiB`).toMatchObject({ retryable: false });
      }
      // After over-cap projections have reclaimed all idle write-path forecasts, an idle owner
      // holds zero bytes of "other work" (only registered lifetime holdings remain).
      expect(opened.governor.otherWorkHeldBytes({ grants: [] })).toBe(0);
    } finally {
      await opened.close();
    }
  });

  it("keeps unflushed-memtable 1 x 1 MiB repeat(body, 30) retryable and lets required 128 KiB upper(body) succeed at 64 MiB", async () => {
    // Right after inserting 1 x 1 MiB at 64 MiB, the unpublished memtable takes a large fallback
    // scan minimum that shrinks once idle flush runs; Attempt 1 must not be labelled overCap: true,
    // and retrying after flush succeeds.
    Governor.stallAfterMs = null;
    {
      const opened = await productionOwner(64 * MiB);
      try {
        await opened.db.migrate(schema([t]));
        await opened.db.insert("t", [{ id: 1, n: 0, body: "a".repeat(1 * MiB) }]);
        const first = await timed(
          "first repeat 30",
          opened.db.query("SELECT length(repeat(body, 30)) AS len FROM t"),
        );
        if (first.error !== null) {
          expect(first.error).toMatchObject(TRANSIENT);
          expect(classifyError(first.error)).toMatchObject({ retryable: true });
        }
        const flushDeadline = performance.now() + 2_000;
        while (
          opened.governor.otherWorkHeldBytes({ grants: [] }) > 0 &&
          performance.now() < flushDeadline
        )
          await new Promise((resolve) => setTimeout(resolve, 25));
        const second = await timed(
          "second repeat 30",
          opened.db.query("SELECT length(repeat(body, 30)) AS len FROM t"),
        );
        expect(second.error).toBeNull();
      } finally {
        await opened.close();
      }
    }
    // Speculative #growthSlack must not block a required 128 KiB single-row projection growth on
    // 160 x 128 KiB at 64 MiB.
    {
      const opened = await productionOwner(64 * MiB);
      try {
        await opened.db.migrate(schema([t]));
        await opened.db.insert(
          "t",
          Array.from({ length: 160 }, (_, i) => ({
            id: i + 1,
            n: 0,
            body: "a".repeat(128 * 1024),
          })),
        );
        const res = await timed(
          "160x128KiB upper",
          opened.db.query("SELECT max(length(upper(body))) AS m FROM t"),
        );
        expect(res.error).toBeNull();
      } finally {
        await opened.close();
      }
    }
  });

  it("serves feasible repeat(body, 25/30) and reports overCap: true on an idle 64 MiB owner with a 20 x 1 MiB table for impossible repeat(body, 50/60)", async () => {
    Governor.stallAfterMs = null;
    const opened = await productionOwner(64 * MiB);
    try {
      await opened.db.migrate(schema([t]));
      for (let id = 1; id <= 20; id++)
        await opened.db.insert("t", [{ id, n: 0, body: "a".repeat(1 * MiB) }]);
      // Let any post-insert memtable flush settle so the database is genuinely idle and durable.
      await timed("warm flush", opened.db.query("SELECT length(repeat(body, 60)) FROM t"));
      const deadline = performance.now() + 2_000;
      while (opened.governor.otherWorkHeldBytes({ grants: [] }) > 0 && performance.now() < deadline)
        await new Promise((resolve) => setTimeout(resolve, 25));
      // With servable-aware single-row sizing, 25/30 MiB fit inside a 64 MiB cap and must succeed,
      // while 50/60 MiB cannot fit and must refuse deterministically (`overCap: true`).
      for (const k of [25, 30]) {
        const res = await opened.db.query(
          `SELECT length(repeat(body, ${String(k)})) AS len FROM t`,
        );
        expect(res.rows().length, `k=${String(k)}`).toBe(20);
      }
      for (const k of [50, 60]) {
        const res = await timed(
          `repeat(body, ${String(k)})`,
          opened.db.query(`SELECT length(repeat(body, ${String(k)})) FROM t`),
        );
        expect(res.error, `k=${String(k)}`).toMatchObject(DETERMINISTIC);
        expect(classifyError(res.error), `k=${String(k)}`).toMatchObject({ retryable: false });
      }
    } finally {
      await opened.close();
    }
  });

  it("reports overCap: true on an idle owner when a finished row does not fit beside its evaluated copy", async () => {
    // Unflushed recent rows in the source make a scan's own need shrink later, never the row's.
    Governor.stallAfterMs = null;
    const opened = await productionOwner(64 * MiB);
    try {
      await opened.db.migrate(schema([t]));
      await opened.db.insert("t", [{ id: 1, n: 0, body: "a" }]);
      for (const mib of [14, 14.5, 15, 20]) {
        const res = await timed(
          `${String(mib)} MiB value`,
          opened.db.query(`SELECT repeat('x', id * ${String(mib * MiB)}) AS r FROM t`),
        );
        expect(res.error, `${String(mib)} MiB`).toMatchObject(DETERMINISTIC);
        expect(classifyError(res.error), `${String(mib)} MiB`).toMatchObject({ retryable: false });
      }
    } finally {
      await opened.close();
    }
  });

  it("reports overCap: true on an idle owner for wide JSON beside a recursion that also builds JSON", async () => {
    // A recursion's own JSON runs inside its levels; it must not take the spooled plan, whose
    // minimum is known before any row is read, from the rest of the statement.
    Governor.stallAfterMs = null;
    const opened = await productionOwner(64 * MiB);
    try {
      await opened.db.migrate(schema([t]));
      for (let id = 1; id <= 4; id++)
        await opened.db.insert("t", [{ id, n: 0, body: "b".repeat(3 * MiB) }]);
      const res = await timed(
        "recursion beside wide JSON",
        opened.db.query(
          `WITH RECURSIVE r(n) AS (
             SELECT 1 UNION ALL
             SELECT n + 1 FROM r WHERE n < 4 AND length((jsonb_build_object('n', n))::text) > 0
           )
           SELECT id, length((jsonb_build_object('a', body))::text) AS l FROM t
           UNION ALL SELECT n, 0 FROM r`,
        ),
      );
      expect(res.error).toMatchObject(DETERMINISTIC);
      expect(classifyError(res.error)).toMatchObject({ retryable: false });
    } finally {
      await opened.close();
    }
  });

  it("reports overCap: false under real parked-cursor contention and evicts warm block cache on repeat scans", async () => {
    // Real cursor contention over 24 x 5 MiB must report overCap: false (retryable) and succeed
    // once the cursors close; warm block cache must be evicted on repeat(body, 4) and repeat(body,
    // 12) instead of blocking optional growth.
    Governor.stallAfterMs = null;
    const opened = await productionOwner();
    try {
      await fillWide(opened.db, 24);
      // Warm-cache eviction across repeat runs (k = 4 and k = 12 both fit on an idle 256 MiB owner).
      for (const k of [4, 12]) {
        for (let round = 0; round < 2; round++) {
          const res = await timed(
            `repeat(body, ${String(k)}) round ${String(round)}`,
            opened.db.query(`SELECT max(length(repeat(body, ${String(k)}))) FROM t`),
          );
          expect(res.error, `k=${String(k)} r=${String(round)}`).toBeNull();
        }
      }
      // A 60 MiB projection (repeat(body, 12)) must be refused as transient (overCap: false) beside
      // parked cursors, and fit once they close. How much a cursor keeps depends on what was free
      // when it opened, so `parkRest` takes what three of them leave.
      const sql = "SELECT max(length(repeat(body, 12))) FROM t";
      const cursors: Array<ReturnType<Db["cursor"]>> = [];
      for (let i = 0; i < 3; i++) {
        const client = (await opened.connect()).db;
        const cur = client.cursor("SELECT id, body FROM t", [], { frameRows: 1 });
        await cur[Symbol.asyncIterator]().next();
        cursors.push(cur);
      }
      const unpark = await parkRest(opened.governor);
      let closed = false;
      try {
        const beside = await timed("beside the cursors", opened.db.query(sql));
        expect(beside.error).toMatchObject(TRANSIENT);
        expect(classifyError(beside.error)).toMatchObject({ retryable: true });
        unpark();
        for (const cur of cursors) await cur.close();
        closed = true;
        expect((await timed("idle after", opened.db.query(sql))).error).toBeNull();
      } finally {
        if (!closed) {
          unpark();
          for (const cur of cursors) await cur.close();
        }
      }
    } finally {
      await opened.close();
    }
  });

  it("reports overCap: true on an idle 256 MiB owner for multi-column 4 x 55 MiB and JOIN + repeat", async () => {
    Governor.stallAfterMs = null;
    const opened = await productionOwner();
    try {
      const n = String(55 * MiB);
      const multi = await timed(
        "4 x 55 MiB",
        opened.db.query(
          `SELECT length(repeat('x', g * ${n})) AS a, length(repeat('y', g * ${n})) AS b, length(repeat('z', g * ${n})) AS c, length(repeat('w', g * ${n})) AS d FROM generate_series(1,1) AS g`,
        ),
      );
      expect(multi.error).toMatchObject(DETERMINISTIC);
      expect(classifyError(multi.error)).toMatchObject({ retryable: false });

      await fillWide(opened.db, 20);
      const joinSql =
        "SELECT max(length(repeat(a.body, 11)) + length(repeat(b.body, 11)) + length(repeat(a.body, 11)) + length(repeat(b.body, 11))) FROM t a JOIN t b ON a.id = b.id";
      // Trigger idle memtable flush quickly without running the expensive JOIN twice.
      await timed(
        "warm join flush",
        opened.db.query(
          `SELECT length(repeat('x', g * ${n})) AS a, length(repeat('y', g * ${n})) AS b, length(repeat('z', g * ${n})) AS c, length(repeat('w', g * ${n})) AS d FROM generate_series(1,1) AS g`,
        ),
      );
      const deadline = performance.now() + 2_000;
      while (opened.governor.otherWorkHeldBytes({ grants: [] }) > 0 && performance.now() < deadline)
        await new Promise((resolve) => setTimeout(resolve, 25));
      const join = await timed("JOIN + repeat", opened.db.query(joinSql));
      expect(join.error).toMatchObject(DETERMINISTIC);
      expect(classifyError(join.error)).toMatchObject({ retryable: false });
    } finally {
      await opened.close();
    }
  });

  it("pre-charged single-copy readRows allocates 0 B on over-cap refusal, bounds 1x2x24 MiB to 48 MiB, is column-order independent, and matches cold/warm at 128 MiB", async () => {
    Governor.stallAfterMs = null;
    const OrigU8 = globalThis.Uint8Array;
    const trackLargeAllocs = async (fn: () => Promise<void>): Promise<number> => {
      let bytes = 0;
      globalThis.Uint8Array = new Proxy(OrigU8, {
        construct(target, args, newTarget) {
          const inst = Reflect.construct(target, args, newTarget) as Uint8Array;
          if (typeof args[0] === "number" && args[0] >= 4 * MiB) bytes += args[0];
          return inst;
        },
      });
      try {
        await fn();
      } finally {
        globalThis.Uint8Array = OrigU8;
      }
      return bytes;
    };

    const multi4 = table(
      "u4",
      {
        id: column.integer(),
        n: column.integer().nullable(),
        a: column.text().nullable(),
        b: column.text().nullable(),
        c: column.text().nullable(),
        d: column.text().nullable(),
      },
      { primaryKey: ["id"] },
    );
    const multi2 = table(
      "u2",
      {
        id: column.integer(),
        n: column.integer().nullable(),
        body: column.text().nullable(),
        extra: column.text().nullable(),
      },
      { primaryKey: ["id"] },
    );

    // 1 row x four 24 MiB @ 64 MiB -> overCap: true with 0 B large alloc.
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 512 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([multi4]));
        await db.insert("u4", [
          {
            id: 1,
            n: 0,
            a: "a".repeat(24 * MiB),
            b: "b".repeat(24 * MiB),
            c: "c".repeat(24 * MiB),
            d: "d".repeat(24 * MiB),
          },
        ]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      owner.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        let error: unknown = null;
        const allocBytes = await trackLargeAllocs(async () => {
          try {
            // Assigning `n` leaves a..d unassigned so TableWriter.#update reads all 4 via readRowColumns.
            await db.execute("UPDATE u4 SET n = 1");
          } catch (e) {
            error = e;
          }
        });
        expect(error).toMatchObject(DETERMINISTIC);
        expect(allocBytes, "over-cap refusal must allocate 0 B of large value buffers").toBe(0);
        // Overwriting all four wide columns skips reading their old values and now succeeds with 0 B
        // of large value buffer allocations.
        const overwriteAllocs = await trackLargeAllocs(async () => {
          await db.execute("UPDATE u4 SET a = NULL, b = NULL, c = NULL, d = NULL");
        });
        expect(
          overwriteAllocs,
          "overwriting wide columns to NULL must allocate 0 B of large value buffers",
        ).toBe(0);
        expect((await db.query("SELECT a, b, c, d FROM u4 WHERE id = 1")).rows()).toEqual([
          { a: null, b: null, c: null, d: null },
        ]);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await owner.close();
      }
    }

    // 1 row x (16 MiB + 8 MiB) @ 64 MiB -> UPDATE SET n = 1 reads both columns once in pre-charged
    // single-copy readRowColumns (24 MiB) and writes one staged memtable copy (16 + 8 = 24 MiB) =
    // 48 MiB total (a double-copy readRows would exceed the 64 MiB cap).
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 512 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([multi2]));
        await db.insert("u2", [
          { id: 1, n: 0, body: "a".repeat(16 * MiB), extra: "b".repeat(8 * MiB) },
        ]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      owner.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const allocBytes = await trackLargeAllocs(async () => {
          await db.execute("UPDATE u2 SET n = 1");
        });
        expect(
          allocBytes,
          "single-copy pre-charged readRowColumns (24 MiB) + staged write (24 MiB) allocates exactly 48 MiB",
        ).toBe(48 * MiB);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await owner.close();
      }
    }

    // Multi-column order independence (22, 6) vs (6, 22) MiB (56 MiB working set) @ 64 MiB beside 5 MiB live.
    for (const [s1, s2] of [
      [22 * MiB, 6 * MiB],
      [6 * MiB, 22 * MiB],
    ] as const) {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 512 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([multi2]));
        await db.insert("u2", [{ id: 1, n: 0, body: "a".repeat(s1), extra: "b".repeat(s2) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch1 = new MessageChannel();
      const ch2 = new MessageChannel();
      owner.accept(ch1.port2);
      owner.accept(ch2.port2);
      const p1 = new ProtocolClient();
      const p2 = new ProtocolClient();
      await p1.connect(ch1.port1);
      await p2.connect(ch2.port1);
      const db = new MinnowDatabaseClient(p1, { ready: Promise.resolve() });
      const liveDb = new MinnowDatabaseClient(p2, { ready: Promise.resolve() });
      const store = liveDb.liveQuery("SELECT length($1) AS l", ["x".repeat(5 * MiB)] as never);
      await new Promise<void>((resolve) => {
        store.subscribe(() => {
          if (store.getSnapshot().status === "ready") resolve();
        });
        if (store.getSnapshot().status === "ready") resolve();
      });
      try {
        let error: unknown = null;
        const allocBytes = await trackLargeAllocs(async () => {
          try {
            await db.execute("UPDATE u2 SET n = 1");
          } catch (e) {
            error = e;
          }
        });
        expect(error).toMatchObject(DETERMINISTIC);
        expect(allocBytes).toBe(0);
      } finally {
        await store.close();
        p1.close();
        p2.close();
        ch1.port1.close();
        ch1.port2.close();
        ch2.port1.close();
        ch2.port2.close();
        await owner.close();
      }
    }

    // Cold and warm cache match at 128 MiB — UPDATE SET n = n + 1 leaves `body` unassigned so
    // readRows holds both the read vector and the staged new copy (2 x 2.5 MiB = 5 MiB/row):
    // feasible 21 rows (105 MiB) succeeds both ways after idle writer forecast reclaim, and
    // over-cap 22 rows (110 MiB) refuses overCap: true both ways.
    const run128 = async (rows: number, warm: boolean): Promise<unknown> => {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 512 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        for (let id = 1; id <= rows; id++)
          await db.insert("t", [{ id, n: 0, body: "x".repeat(Math.round(2.5 * MiB)) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 128 * MiB });
      const ch = new MessageChannel();
      owner.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        if (warm) await db.query("SELECT count(length(body)) FROM t");
        try {
          await db.execute("UPDATE t SET n = n + 1");
          return null;
        } catch (e) {
          return e;
        }
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await owner.close();
      }
    };
    expect(await run128(21, false)).toBeNull();
    expect(await run128(21, true)).toBeNull();
    expect(await run128(22, false)).toMatchObject(DETERMINISTIC);
    expect(await run128(22, true)).toMatchObject(DETERMINISTIC);

    // Overwriting `body` directly on 22 x 5 MiB @ 128 MiB skips reading old `body` and now
    // succeeds both cold and after a warming SELECT.
    for (const warm of [false, true]) {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 512 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        for (let id = 1; id <= 22; id++)
          await db.insert("t", [{ id, n: 0, body: "x".repeat(5 * MiB) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 128 * MiB });
      const ch = new MessageChannel();
      owner.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        if (warm) await db.query("SELECT count(length(body)) FROM t");
        await db.execute("UPDATE t SET body = NULL");
        expect((await db.query("SELECT count(body) AS c, count(*) AS n FROM t")).rows()).toEqual([
          { c: 0, n: 22 },
        ]);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await owner.close();
      }
    }
  });

  it("reports overCap: true when a projection exceeds the cap beside a small unflushed memtable and small cursor", async () => {
    Governor.stallAfterMs = null;
    const other = table("u", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const backend = new MemoryBackend();
    const open = async () => {
      const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      owner.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      return {
        db,
        close: async () => {
          proto.close();
          ch.port1.close();
          ch.port2.close();
          await owner.close();
        },
      };
    };
    let opened = await open();
    try {
      await opened.db.migrate(schema([t, other]));
      await opened.db.insert("u", [
        { id: 1, body: "z" },
        { id: 2, body: "y" },
      ]);
      await opened.close();
      opened = await open();
      await opened.db.insert("t", [{ id: 1, n: 0, body: "a" }]);
      const cursor = opened.db.queryCursor("SELECT id, body FROM u ORDER BY id", [], {
        frameRows: 1,
      });
      await cursor.next();
      try {
        const res = await timed(
          "impossible outer projection beside small unflushed memtable and small cursor",
          opened.db.query(
            `SELECT id, length(x) + length(repeat(body, ${String(40 * MiB)})) AS l
             FROM (SELECT id, body, repeat(body, ${String(20 * MiB)}) AS x FROM t OFFSET 0) q`,
          ),
        );
        expect(res.error).toMatchObject(DETERMINISTIC);
        expect(classifyError(res.error)).toMatchObject({ retryable: false });
      } finally {
        await cursor.close();
      }
    } finally {
      await opened.close();
    }
  });
});
