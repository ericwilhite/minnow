/**
 * Memory of varlen filters, pushed and not, and of the DML and inserts beside them.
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
  QUICK_MS,
  t,
  u,
  TRANSIENT,
  DETERMINISTIC,
  productionOwner,
  timed,
  useMemoryWaitHarness,
} from "./cursor-caller-wait.test-support.js";

useMemoryWaitHarness();

describe("projection expression memory classification and warm-cache eviction", () => {
  it("Round 10: handles varlen filter ExpressionMemoryError cleanly, classifies impossible projections beside tiny live queries as overCap: true, and serves fixed scalar max(length(upper(body))) after unrelated SELECT", async () => {
    Governor.stallAfterMs = null;

    // Fable P1: 2048 x 1 KiB memtable + 300 x 4 KiB durable WHERE lower/upper/trim/replace(body) = 'x'
    {
      const opened = await productionOwner();
      try {
        await opened.db.migrate(schema([t]));
        await opened.db.execute(
          "INSERT INTO t SELECT g, 0, repeat('a', 1024) FROM generate_series(1, 2048) g",
        );
        for (const fn of [
          "lower(body) = 'x'",
          "upper(body) = 'X'",
          "trim(body) = 'x'",
          "replace(body, 'a', 'b') = 'x'",
        ]) {
          const res = await timed(fn, opened.db.query(`SELECT count(*) AS c FROM t WHERE ${fn}`));
          expect(res.error, fn).toBeNull();
        }
        await opened.db.execute(
          "INSERT INTO t SELECT g, 0, repeat('b', 4096) FROM generate_series(3001, 3300) g",
        );
        const mixed = await timed(
          "300x4KiB lower",
          opened.db.query("SELECT count(*) AS c FROM t WHERE lower(body) = 'x'"),
        );
        expect(mixed.error).toBeNull();
      } finally {
        await opened.close();
      }
    }

    // Fable P1 + Astra/Fable/Neon Round 10 P2: durable TableScan filter expressions grow via
    // ReservedGrant.growRequiredExtra when they fit, classify impossible idle filters as
    // deterministic (`overCap: true`), and classify contended filters as transient (`overCap: false`).
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t, u]));
        await db.insert("t", [{ id: 1, n: 0, body: "a".repeat(1 * MiB) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const fit = await db.query("SELECT id FROM t WHERE length(repeat(body, 30)) > 0");
        expect(fit.rows()).toEqual([{ id: 1 }]);

        const impossible = await timed(
          "1 MiB repeat(60) durable filter",
          db.query("SELECT id FROM t WHERE length(repeat(body, 60)) > 0"),
        );
        expect(impossible.error).toMatchObject(DETERMINISTIC);
        expect(classifyError(impossible.error).retryable).toBe(false);

        // Hold ~40 MiB in a parked cursor so repeat(30) is contended (transient, retryable: true),
        // then succeeds once the cursor closes.
        const bigRows = Array.from({ length: 40 }, (_, i) => ({
          id: i + 1,
          v: i,
          note: "x".repeat(1 * MiB),
        }));
        for (let i = 0; i < 40; i += 4) await db.insert("u", bigRows.slice(i, i + 4));
        const cur = db.cursor("SELECT id, note FROM u", [], { frameRows: 10 });
        const it = cur[Symbol.asyncIterator]();
        try {
          await it.next();
          await new Promise((r) => setTimeout(r, 100));
          const contended = await timed(
            "contended 1 MiB repeat(30) filter",
            db.query("SELECT id FROM t WHERE length(repeat(body, 30)) > 0"),
          );
          expect(contended.error).toMatchObject(TRANSIENT);
          expect(classifyError(contended.error).retryable).toBe(true);
        } finally {
          await it.return?.();
        }
        const afterClose = await db.query("SELECT id FROM t WHERE length(repeat(body, 30)) > 0");
        expect(afterClose.rows()).toEqual([{ id: 1 }]);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // Durable 8 MiB filter: repeat(3) fits (24 MiB @ 64 MiB), repeat(5) & repeat(8) are deterministic overCap: true.
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        await db.insert("t", [{ id: 1, n: 0, body: "a".repeat(8 * MiB) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        expect(
          (await db.query("SELECT count(*) AS c FROM t WHERE repeat(body, 3) = 'x'")).rows(),
        ).toEqual([{ c: 0 }]);
        for (const k of [5, 8]) {
          const huge = await timed(
            `8 MiB repeat(${String(k)}) durable filter`,
            db.query(`SELECT count(*) FROM t WHERE repeat(body, ${String(k)}) = 'x'`),
          );
          expect(huge.error, `k=${String(k)}`).toMatchObject(DETERMINISTIC);
          expect(classifyError(huge.error).retryable).toBe(false);
        }
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // Durable 24 MiB filter: lower(body) is deterministic overCap: true at 64 MiB (never retryable).
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 256 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        await db.insert("t", [{ id: 1, n: 0, body: "A".repeat(24 * MiB) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const res = await timed(
          "24 MiB lower(body) durable filter",
          db.query("SELECT id FROM t WHERE lower(body) = 'x'"),
        );
        expect(res.error).toMatchObject(DETERMINISTIC);
        expect(classifyError(res.error).retryable).toBe(false);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // Astra P2 #2 + Fable P3: reopened durable 99 x 512 KiB @ 64 MiB UPDATE SET body = NULL
    // succeeds (multi-row durable pages do not over-report 1 MiB streamingPart in Pass 1).
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        const half = "a".repeat(512 * 1024);
        for (let i = 0; i < 99; i += 10) {
          const batchRows = [];
          for (let j = i; j < Math.min(99, i + 10); j++)
            batchRows.push({ id: j + 1, n: 1, body: half });
          await db.insert("t", batchRows);
        }
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const upd = await db.execute("UPDATE t SET body = NULL");
        expect(upd.affectedRows).toBe(99);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // Fable P2-2: 16 x 1 MiB reopened @ 64 MiB UPDATE succeeds on the very first attempt without
    // requiring a prior unrelated SELECT to flush the WAL-replayed memtable.
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        for (let b = 0; b < 4; b++) {
          const batchRows = [];
          for (let j = 0; j < 4; j++) {
            const id = b * 4 + j + 1;
            batchRows.push({
              id,
              n: 1,
              body: (id % 2 === 0 ? "b" : "a").repeat(1 * MiB),
            });
          }
          await db.insert("t", batchRows);
        }
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const upd = await db.execute("UPDATE t SET n = 3 WHERE upper(body) LIKE 'B%'");
        expect(upd.affectedRows).toBe(8);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // Fable P3: 20 x 2 MiB inserted via two db.insert batches of 10 @ 64 MiB -> 5/5 SELECTs
    // succeed immediately without a transient first-query refusal; and 40 MiB single-row db.insert
    // @ 64 MiB idle refuses deterministically (`overCap: true`, `retryable: false`).
    {
      const opened = await productionOwner(64 * MiB);
      try {
        await opened.db.migrate(schema([t]));
        const two = "a".repeat(2 * MiB);
        await opened.db.insert(
          "t",
          Array.from({ length: 10 }, (_, i) => ({ id: i + 1, n: 1, body: two })),
        );
        await opened.db.insert(
          "t",
          Array.from({ length: 10 }, (_, i) => ({ id: i + 11, n: 1, body: two })),
        );
        for (let k = 0; k < 5; k++) {
          const r = await opened.db.query("SELECT max(length(upper(body))) AS m FROM t");
          expect(r.rows()).toEqual([{ m: 2 * MiB }]);
        }
      } finally {
        await opened.close();
      }
    }
    {
      const opened = await productionOwner(64 * MiB);
      try {
        await opened.db.migrate(schema([t]));
        const tooBig = await timed(
          "40 MiB single-row db.insert @ 64 MiB",
          opened.db.insert("t", [{ id: 1, n: 1, body: "a".repeat(40 * MiB) }]),
        );
        expect(tooBig.error).toMatchObject(DETERMINISTIC);
        expect(classifyError(tooBig.error).retryable).toBe(false);
      } finally {
        await opened.close();
      }
    }

    // Astra P2 #1: 52.5 MiB generate_series & durable 20 x 1 MiB repeat(25..40) beside tiny 19 KiB live query -> overCap: true
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        for (let id = 1; id <= 20; id++)
          await db.insert("t", [{ id, n: 0, body: "a".repeat(1 * MiB) }]);
        await db.execute("CREATE TABLE pad (id INTEGER PRIMARY KEY, body TEXT)");
        for (let id = 1; id <= 4; id++)
          await db.execute(
            `INSERT INTO pad VALUES (${String(id)}, repeat('z', ${String(4 * MiB)}))`,
          );
        await db.execute("DROP TABLE pad");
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
      const store = liveDb.liveQuery("SELECT 1 AS l");
      await new Promise<void>((resolve) => {
        store.subscribe(() => {
          if (store.getSnapshot().status === "ready") resolve();
        });
        if (store.getSnapshot().status === "ready") resolve();
      });
      try {
        const gs = await timed(
          "52.5 MiB generate_series beside 19 KiB live",
          db.query("SELECT length(repeat('x', g * 55050240)) FROM generate_series(1, 1) AS g"),
        );
        expect(gs.error).toMatchObject(DETERMINISTIC);
        for (const k of [25, 30, 40]) {
          const feasible = await db.query(
            `SELECT length(repeat(body, ${String(k)})) AS len FROM t`,
          );
          expect(feasible.rows().length, `k=${String(k)}`).toBe(20);
        }
        for (const k of [50, 60]) {
          const durable = await timed(
            `durable 20x1 repeat(${String(k)}) beside 19 KiB live`,
            db.query(`SELECT length(repeat(body, ${String(k)})) FROM t`),
          );
          expect(durable.error, `k=${String(k)}`).toMatchObject(DETERMINISTIC);
          expect(classifyError(durable.error).retryable, `k=${String(k)}`).toBe(false);
        }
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

    // Fable P2-B: 20 x 2 MiB @ 64 MiB Q1/Q2/Q3 max(length(upper(body))) succeeds before & after unrelated SELECT
    {
      const opened = await productionOwner(64 * MiB);
      try {
        await opened.db.migrate(schema([t]));
        await opened.db.execute(
          `INSERT INTO t SELECT g, 0, repeat('a', ${String(2 * MiB)}) FROM generate_series(1, 20) g`,
        );
        expect(
          (await timed("Q1", opened.db.query("SELECT max(length(upper(body))) AS m FROM t"))).error,
        ).toBeNull();
        expect(
          (
            await timed(
              "Q2",
              opened.db.query("SELECT count(*) AS c FROM t WHERE length(upper(body)) > 5"),
            )
          ).error,
        ).toBeNull();
        expect(
          (await timed("Q3", opened.db.query("SELECT max(length(upper(body))) AS m FROM t"))).error,
        ).toBeNull();
      } finally {
        await opened.close();
      }
    }
  });

  it("Round 12: nested and multi-term pushed filters over memtable and durable rows at 64 MiB", async () => {
    Governor.stallAfterMs = null;
    // Astra P2 #1 + Fable P2-1 Repro A/B: memtable & durable 1 MiB nested/multi-term filters @ 64 MiB
    const backend = new MemoryBackend();
    const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    {
      const ch = new MessageChannel();
      writer.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      await db.migrate(schema([t]));
      await db.insert("t", [{ id: 1, n: 1, body: "a".repeat(1 * MiB) }]);
      expect(
        (
          await db.query(
            "SELECT id FROM t WHERE length(repeat(body, 15)) + length(repeat(body, 16)) > 0",
          )
        ).rows(),
      ).toEqual([{ id: 1 }]);
      expect(
        (
          await db.query(
            "SELECT id FROM t WHERE length(repeat(body, 15)) > 0 AND length(repeat(body, 16)) > 0",
          )
        ).rows(),
      ).toEqual([{ id: 1 }]);
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await writer.close();
    }
    const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    reopened.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      await timed("flush", db.query("SELECT length(repeat(body, 60)) FROM t"));
      expect(
        (await db.query("SELECT id FROM t WHERE length(lower(repeat(body, 3))) > 0")).rows(),
      ).toEqual([{ id: 1 }]);
      expect(
        (
          await db.query(
            "SELECT id FROM t WHERE length(repeat(body, 2)) + length(repeat(body, 3)) > 0",
          )
        ).rows(),
      ).toEqual([{ id: 1 }]);
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await reopened.close();
    }
  });

  it("Round 12: multi-term and additive filters over 20 durable 1 MiB rows at 64 MiB", async () => {
    Governor.stallAfterMs = null;
    // Neon P1 + Fable P3 doubling: durable 20 x 1 MiB multi-term & additive filters @ 64 MiB
    const backend = new MemoryBackend();
    const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    {
      const ch = new MessageChannel();
      writer.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      await db.migrate(schema([t]));
      for (let id = 1; id <= 20; id++)
        await db.insert("t", [{ id, n: 1, body: "a".repeat(1 * MiB) }]);
      await db.execute("CREATE TABLE pad (id INTEGER PRIMARY KEY, body TEXT)");
      for (let id = 1; id <= 4; id++)
        await db.execute(`INSERT INTO pad VALUES (${String(id)}, repeat('z', ${String(4 * MiB)}))`);
      await db.execute("DROP TABLE pad");
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await writer.close();
    }
    const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    reopened.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      for (const where of [
        "length(repeat(body, 11)) + length(repeat(body, 12)) > 0",
        "length(repeat(body, 20)) + length(repeat(body, 5)) > 0",
        "length(repeat(body, 15)) + length(repeat(body, 16)) + length(repeat(body, 4)) > 0",
        "length(repeat(body, 16)) + length(repeat(body, 16)) + length(repeat(body, 4)) > 0",
        "length(repeat(body, 20)) > 0 AND length(repeat(body, 25)) > 0",
      ]) {
        expect(
          (await db.query(`SELECT count(*) AS c FROM t WHERE ${where}`)).rows(),
          where,
        ).toEqual([{ c: 20 }]);
      }
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await reopened.close();
    }
  });

  it("Round 12: FilterOperator HAVING and subquery filters reclaim and classify", async () => {
    Governor.stallAfterMs = null;
    // Neon P2: non-pushed FilterOperator (LIMIT subquery WHERE & HAVING) reclaims and classifies
    const backend = new MemoryBackend();
    const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    {
      const ch = new MessageChannel();
      writer.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      await db.migrate(schema([t]));
      for (let id = 1; id <= 4; id++)
        await db.insert("t", [{ id, n: 1, body: "a".repeat(1 * MiB) }]);
      await db.execute("CREATE TABLE pad (id INTEGER PRIMARY KEY, body TEXT)");
      for (let id = 1; id <= 4; id++)
        await db.execute(`INSERT INTO pad VALUES (${String(id)}, repeat('z', ${String(4 * MiB)}))`);
      await db.execute("DROP TABLE pad");
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await writer.close();
    }
    const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    reopened.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      expect(
        (
          await db.query(
            "SELECT count(*) AS c FROM (SELECT id, body FROM t LIMIT 4) s WHERE length(repeat(body, 25)) > 0",
          )
        ).rows(),
      ).toEqual([{ c: 4 }]);
      expect(
        (
          await db.query("SELECT id FROM t GROUP BY id HAVING length(repeat(max(body), 25)) > 0")
        ).rows().length,
      ).toBe(4);
      for (const [label, sql] of [
        [
          "LIMIT sub 60",
          "SELECT count(*) AS c FROM (SELECT id, body FROM t LIMIT 4) s WHERE length(repeat(body, 60)) > 0",
        ],
        ["HAVING 60", "SELECT id FROM t GROUP BY id HAVING length(repeat(max(body), 60)) > 0"],
      ] as const) {
        const res = await timed(label, db.query(sql));
        expect(res.error, label).toMatchObject(DETERMINISTIC);
        expect(classifyError(res.error).retryable, label).toBe(false);
      }
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await reopened.close();
    }
  });

  it("Round 12: DML with ModifySpool and owned JSON delivery succeeds at the default cap", async () => {
    Governor.stallAfterMs = null;
    // Fable P2-2: DML with ModifySpool + owned JsonPhaseOperator delivery succeeds at default cap
    const opened = await productionOwner();
    try {
      await opened.db.migrate(schema([t, u]));
      const body = "a".repeat(400 * 1024);
      await opened.db.insert("t", [
        { id: 1, n: 1, body },
        { id: 2, n: 2, body },
        { id: 3, n: 3, body },
      ]);
      expect(
        (
          await opened.db.execute(
            "UPDATE t SET n = 5 WHERE length(body || body) + length(body || body || body) > 0",
          )
        ).affectedRows,
      ).toBe(3);
      expect(
        (
          await opened.db.execute(
            "UPDATE t SET n = length(body || body) + length(body || body || body)",
          )
        ).affectedRows,
      ).toBe(3);
      expect(
        (
          await opened.db.execute(
            "INSERT INTO u SELECT id, length(body || body) + length(body || body || body), body FROM t",
          )
        ).affectedRows,
      ).toBe(3);
      expect(
        (
          await opened.db.execute(
            "DELETE FROM t WHERE length(body || body) + length(body || body || body) > 0",
          )
        ).affectedRows,
      ).toBe(3);
    } finally {
      await opened.close();
    }
  });

  it("Round 12: single-row inserts beside a parked cursor classify by whether they can ever fit", async () => {
    Governor.stallAfterMs = null;
    // Astra P2 #2: impossible 32 MiB single-row db.insert @ 64 MiB stays overCap: true beside a
    //    parked cursor, while feasible 16 MiB stays overCap: false and succeeds after cursor close.
    const backend = new MemoryBackend();
    const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    {
      const ch = new MessageChannel();
      writer.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      await db.migrate(schema([t, u]));
      for (let i = 0; i < 40; i += 4) {
        await db.insert(
          "t",
          Array.from({ length: 4 }, (_, j) => ({
            id: i + j + 1,
            n: 1,
            body: "x".repeat(1 * MiB),
          })),
        );
      }
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await writer.close();
    }
    const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    reopened.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      const cur = db.cursor("SELECT id, body FROM t", [], { frameRows: 10 });
      const it = cur[Symbol.asyncIterator]();
      try {
        await it.next();
        await new Promise((r) => setTimeout(r, 100));
        const impossible = await timed(
          "32 MiB insert beside parked cursor",
          db.insert("u", [{ id: 1, v: 1, note: "a".repeat(32 * MiB) }]),
        );
        expect(impossible.error).toMatchObject(DETERMINISTIC);
        expect(classifyError(impossible.error).retryable).toBe(false);

        const feasible = await timed(
          "16 MiB insert beside parked cursor",
          db.insert("u", [{ id: 2, v: 1, note: "a".repeat(16 * MiB) }]),
        );
        expect(feasible.error).toMatchObject(TRANSIENT);
        expect(classifyError(feasible.error).retryable).toBe(true);
      } finally {
        await it.return?.();
      }
      await db.insert("u", [{ id: 2, v: 1, note: "a".repeat(16 * MiB) }]);
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await reopened.close();
    }
  });

  it("Round 13 (Astra P1): FilterOperator evaluates compound nextval() predicates row-by-row so memory growth never advances a sequence twice", async () => {
    const t = table("t", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const backend = new MemoryBackend();
    const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    owner.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      await db.migrate(schema([t]));
      const body = "a".repeat(64 * 1024);
      await db.insert(
        "t",
        Array.from({ length: 8 }, (_, i) => ({ id: i + 1, body })),
      );
      await db.execute("CREATE SEQUENCE s");
      const res = await db.execute(
        "SELECT id FROM (SELECT id, body FROM t LIMIT 8) q WHERE nextval('s') + length(repeat(body, 32)) <= 2097160",
      );
      const rows = [...res];
      expect(rows.map((r) => r.id)).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
      const currRes = await db.query("SELECT currval('s') AS cur");
      expect([...currRes]).toEqual([{ cur: 8n }]);
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }
  });

  it("Round 13 (Astra P2 #1 + Neon P1): fresh memtable pushed filters capture retired varlen bytes and avoid spin loops", async () => {
    const t = table("t", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const backend = new MemoryBackend();
    const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    owner.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      await db.migrate(schema([t]));
      await db.insert("t", [{ id: 1, body: "a".repeat(1 * MiB) }]);
      const runFresh = async (sql: string) => {
        const t0 = performance.now();
        const res = await db.query(sql);
        return { rows: [...res], ms: performance.now() - t0 };
      };
      const asymmetric = await runFresh(
        "SELECT id FROM t WHERE length(repeat(body, 1)) + length(repeat(body, 30)) > 0",
      );
      expect(asymmetric.rows).toEqual([{ id: 1 }]);
      expect(asymmetric.ms).toBeLessThan(QUICK_MS);

      const reverse = await runFresh(
        "SELECT id FROM t WHERE length(repeat(body, 30)) + length(repeat(body, 1)) > 0",
      );
      expect(reverse.rows).toEqual([{ id: 1 }]);
      expect(reverse.ms).toBeLessThan(QUICK_MS);

      const multiTerm = await runFresh(
        "SELECT id FROM t WHERE length(repeat(body, 23)) + length(repeat('b', 675840)) + length(repeat('c', 4096)) > 0",
      );
      expect(multiTerm.rows).toEqual([{ id: 1 }]);
      expect(multiTerm.ms).toBeLessThan(QUICK_MS);
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }
  });
});
